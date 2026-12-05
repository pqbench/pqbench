//! `base64-text`: standard or URL-safe Base64 text priced as its decoded
//! bytes.
//!
//! Base64 costs four characters for every three bytes, so a binary payload
//! stored as Base64 text is a third larger than the bytes it carries, and a
//! codec cannot recover that. The rule reads the text itself: a column is a
//! candidate only when nearly every value is a canonical Base64 spelling of
//! binary bytes, so canonical UUIDs, hex digests, and ordinary words never
//! reach a rewrite. The control then writes the same bytes as a `BYTE_ARRAY`
//! under the file's own codec, and the difference is what the rewrite saves.

use base64::engine::{general_purpose, Engine as _, GeneralPurpose};
use parquet::data_type::ByteArray;

use super::control::{self, Arm, Choice, Measurement};
use super::price::{Settings, Values};
use super::{py_string, spark_path, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const BASE64_TEXT_RULE: &str = "base64-text";

/// The shortest Base64 text the rule reads: 24 characters carry 18 raw bytes,
/// the least a length prefix would not swamp.
const MINIMUM_LENGTH: usize = 24;

/// The fewest raw bytes a decoded value must carry.
const MINIMUM_BYTES: usize = 16;

/// The fewest sampled non-null values a column decision rests on.
const MINIMUM_VALUES: usize = 16;

/// The fraction of sampled non-null values that must decode to binary bytes.
const VALID_FRACTION: f64 = 0.99;

/// Above this fraction of printable bytes, a decoded payload is text that
/// happened to be spelled in Base64, not a binary payload: a column of English
/// (or JSON) text encoded in Base64 is a text column to rewrite on its own
/// terms, not a binary one.
const PRINTABLE_FRACTION: f64 = 0.75;

/// The finding this column earns when nearly every sampled non-null value is
/// Base64 text of binary bytes.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if !sample.byte_array() {
        return None;
    }
    let prefix = sample.prefix_bytes();
    if prefix.is_empty() || !prefix.iter().all(|bytes| decode(bytes.data()).is_some()) {
        return None;
    }
    if sample.cells().is_empty() {
        return None;
    }
    let mut counted = 0usize;
    let mut decodable = 0usize;
    for bytes in sample.cells().iter().flatten() {
        counted += 1;
        if decode(bytes.data()).is_some() {
            decodable += 1;
        }
    }
    if counted < MINIMUM_VALUES {
        return None;
    }
    let fraction = decodable as f64 / counted as f64;
    if fraction < VALID_FRACTION {
        return None;
    }
    Some(Finding {
        message: format!(
            "Base64 text at {:.2} B/value ({:.0}% of values decode)",
            sample.text_bpv,
            fraction * 100.0
        ),
        measure,
        detail: Detail::Plain,
    })
}

/// Decoding is a per-column change on every target.
pub(super) fn scope(_target: Target, _choice: Choice) -> Option<Scope> {
    Some(Scope::Column)
}

/// The target's setting for a Base64 column, when it has one.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let leaf = entries.first()?.leaf;
    let quoted = py_string(leaf);
    Some(match target {
        Target::Spark | Target::Delta => {
            format!(
                "CAST(unbase64({}) AS BINARY) before write",
                spark_path(leaf)
            )
        }
        Target::Pyarrow => {
            format!("base64.b64decode the column, then column_types={{{quoted}: pa.binary()}}")
        }
        Target::ParquetRs => {
            "decode the Base64 text to binary: decode it before the writer sees it".to_string()
        }
        Target::Iceberg => "decode the Base64 text to binary at write".to_string(),
        Target::Duckdb => {
            format!("CAST(from_base64(\"{leaf}\") AS BLOB) in the COPY ... SELECT")
        }
    })
}

/// Price the decoded bytes as a `BYTE_ARRAY` against the source's Base64 text,
/// both written by the same writer at the file's codec and level.
///
/// The control needs every value: a column with a stray non-Base64 value is not
/// the same column rewritten, so it stays unmeasured rather than credited with
/// the decodable values' bytes.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let mut raw = Vec::with_capacity(sample.cells().len());
    for cell in sample.cells() {
        match cell {
            Some(bytes) => match decode(bytes.data()) {
                Some(decoded) => raw.push(Some(ByteArray::from(decoded))),
                None => return Ok(None),
            },
            None => raw.push(None),
        }
    }
    let baseline = Arm {
        values: sample
            .values()
            .ok_or_else(|| Error::Invalid("the sample's byte cells were not decoded".into()))?,
        settings: sample.source_settings(control::source_encoding(sample.mass)),
    };
    let candidate = Arm {
        values: Values::Bytes(&raw),
        settings: Settings::candidate(None),
    };
    control::compare(sample, &baseline, &candidate)
}

/// Decode one value's Base64, standard or URL-safe, when it is binary bytes.
///
/// The shape checks reject what merely *looks* like Base64: a canonical UUID
/// (its dashes are URL-safe Base64 characters), a hex digest (its digits are
/// Base64 characters too), and a word (all letters, no digit). The alphabet,
/// the padding, and the trailing bits must be canonical, so a text value that
/// happens to use only Base64 characters is not read as one.
fn decode(text: &[u8]) -> Option<Vec<u8>> {
    if text.len() < MINIMUM_LENGTH || !text.is_ascii() {
        return None;
    }
    if super::uuid::parse_uuid(text).is_some() || text.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    // A word has letters only: no digit, no `+`, `/`, `-`, `_`, and no padding.
    if text.iter().all(u8::is_ascii_alphabetic) {
        return None;
    }
    let raw = ENGINES.iter().find_map(|engine| engine.decode(text).ok())?;
    (raw.len() >= MINIMUM_BYTES && binary(&raw)).then_some(raw)
}

/// The engines that spell one binary payload: the standard and URL-safe
/// alphabets, padded or unpadded. Each refuses a spelling that is not
/// canonical (its padding in the wrong place, its unused trailing bits set),
/// so a value either alphabet reads decodes to the same bytes, and one no
/// engine reads is not Base64 of a payload.
const ENGINES: [&GeneralPurpose; 4] = [
    &general_purpose::STANDARD,
    &general_purpose::STANDARD_NO_PAD,
    &general_purpose::URL_SAFE,
    &general_purpose::URL_SAFE_NO_PAD,
];

/// Whether bytes are a binary payload rather than printable text.
fn binary(raw: &[u8]) -> bool {
    let printable = raw
        .iter()
        .filter(|byte| {
            matches!(**byte, b'\t' | b'\n' | b'\r') || byte.is_ascii_graphic() || **byte == b' '
        })
        .count();
    printable as f64 / raw.len().max(1) as f64 <= PRINTABLE_FRACTION
}
