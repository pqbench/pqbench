//! `text-timestamp`: ISO-8601 timestamp text priced as a microsecond `INT64`.
//!
//! The rule reads the text itself: a column is a candidate only when every
//! sampled non-null value is an RFC-3339/ISO-8601 timestamp and nothing else,
//! so a column that merely starts with a date never reaches a rewrite. The
//! control then writes the same instants as `INT64` microseconds, Delta binary
//! packed, against the source's own text encoding and dictionary state.

use std::borrow::Cow;

use parquet::basic::Encoding;

use super::control::{self, Arm, Choice, Measurement};
use super::price::{price, Settings};
use super::{py_string, spark_path, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const TEXT_TIMESTAMP_RULE: &str = "text-timestamp";

/// The finding this column earns when every sampled non-null value parses as a
/// timestamp.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if !sample.byte_array() {
        return None;
    }
    let prefix = sample.prefix_bytes();
    if prefix.is_empty()
        || !prefix
            .iter()
            .all(|bytes| parse_timestamp(bytes.data()).is_some())
    {
        return None;
    }
    if sample.cells().is_empty() {
        return None;
    }
    let mut parsed = 0usize;
    for bytes in sample.cells().iter().flatten() {
        parse_timestamp(bytes.data())?;
        parsed += 1;
    }
    if parsed == 0 {
        return None;
    }
    Some(Finding {
        message: format!("ISO-8601 timestamp text at {:.2} B/value", sample.text_bpv),
        measure,
        detail: Detail::Plain,
    })
}

/// A column type is a per-column change on every target.
pub(super) fn scope(_target: Target, _choice: Choice) -> Option<Scope> {
    Some(Scope::Column)
}

/// The target's setting for a timestamp-text column, when it has one.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let leaf = entries.first()?.leaf;
    Some(match target {
        Target::Spark => format!(
            "CAST({} AS TIMESTAMP) before write, with \
             spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS",
            spark_path(leaf)
        ),
        Target::Delta => format!(
            "rewrite with CAST({} AS TIMESTAMP): Delta does not promote string to \
             timestamp in place",
            spark_path(leaf)
        ),
        Target::Iceberg => format!(
            "rewrite with CAST({leaf} AS TIMESTAMP): Iceberg does not promote string to \
             timestamp in place"
        ),
        Target::Pyarrow => format!(
            "cast column {} to pa.timestamp('us') before write (pc.strptime for text, \
             then Table.set_column)",
            py_string(leaf)
        ),
        Target::ParquetRs => {
            format!("write {leaf} as INT64 TIMESTAMP(MICROS), not UTF-8 text")
        }
        Target::Duckdb => {
            format!("CAST({leaf} AS TIMESTAMP) in the SELECT of COPY ... (FORMAT parquet)")
        }
    })
}

/// Price the same instants as microsecond `INT64` against the source's text,
/// both written by the same writer at the file's codec and level. The integer
/// arm keeps the smaller of Delta binary packing and PLAIN: text with no
/// pattern can still beat its own length prefix, but never by the packed
/// deltas' margin.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let mut micros: Vec<Option<i64>> = Vec::with_capacity(sample.cells().len());
    for cell in sample.cells() {
        match cell {
            Some(bytes) => match parse_timestamp(bytes.data()) {
                Some(value) => micros.push(Some(value)),
                None => return Ok(None),
            },
            None => micros.push(None),
        }
    }
    let baseline = Arm {
        values: sample
            .values()
            .ok_or_else(|| Error::Invalid("the sample's text was not decoded".into()))?,
        settings: sample.source_settings(control::source_encoding(sample.mass)),
    };
    let integers = super::price::Values::Int64(&micros);
    control::measure_arms(sample, |compression| {
        let baseline_bytes = price(baseline.values, compression, baseline.settings)?;
        let mut candidate_bytes = u64::MAX;
        for encoding in [Encoding::DELTA_BINARY_PACKED, Encoding::PLAIN] {
            let bytes = price(integers, compression, Settings::candidate(Some(encoding)))?;
            candidate_bytes = candidate_bytes.min(bytes);
        }
        Ok(Some((baseline_bytes, candidate_bytes)))
    })
}

/// Parse RFC-3339/ISO-8601 timestamp text as microseconds since the Unix epoch.
///
/// The accepted form is `YYYY-MM-DD[T ]HH:MM:SS[.fraction][Z|±HH:MM|±HHMM]`,
/// the shape every engine writes: a `T` or a space between date and time, an
/// optional fraction of up to nine digits, and an optional offset (a value
/// without one is read as UTC). Anything else — a date alone, a number, a
/// timestamp with trailing text — is `None`, so a column is only a candidate
/// when its every value is a timestamp.
fn parse_timestamp(text: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(text).ok()?;
    let date_time = chrono::DateTime::parse_from_rfc3339(&rfc3339(text)?).ok()?;
    // RFC 3339 allows a leap second; chrono reads `:60` as the next minute's
    // first second, which is not the instant the text names.
    (date_time.timestamp_subsec_nanos() < 1_000_000_000).then(|| date_time.timestamp_micros())
}

/// `text` in the RFC 3339 spelling chrono reads: a value without an offset is
/// read as UTC, an offset written `±HHMM` gains its colon, and a fraction of
/// more than nine digits (which chrono would truncate rather than reject) is
/// refused. The date, the clock, and the offset are chrono's to validate.
fn rfc3339(text: &str) -> Option<Cow<'_, str>> {
    if !text.is_ascii() {
        return None;
    }
    let bytes = text.as_bytes();
    // The date-time body is fixed width; the fraction and offset follow it.
    let mut end = 19;
    if bytes.get(19) == Some(&b'.') {
        let digits = bytes[20..]
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        if digits > 9 {
            return None;
        }
        end += 1 + digits;
    }
    match bytes.get(end) {
        // A value without an offset is UTC.
        None => Some(Cow::Owned(format!("{text}Z"))),
        // `±HHMM`: the offset some engines write without its colon.
        Some(b'+' | b'-') if end + 5 == text.len() => {
            let mut coloned = text.to_string();
            coloned.insert(end + 3, ':');
            Some(Cow::Owned(coloned))
        }
        Some(_) => Some(Cow::Borrowed(text)),
    }
}
