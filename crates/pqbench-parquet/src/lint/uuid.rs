//! `uuid-text`: canonical UUID text priced as 16-byte binary.

use parquet::data_type::ByteArray;

use super::control::{self, Arm, Measurement};
use super::price::{Settings, Values};
use super::{py_string, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const UUID_TEXT_RULE: &str = "uuid-text";

/// A UUID's binary width, the `FIXED_LEN_BYTE_ARRAY` length the candidate is
/// written as.
const UUID_BYTES: i32 = 16;

/// The finding this column earns when every sampled non-null value is a
/// canonical UUID. The control prices the same values as 16-byte binary.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if !sample.byte_array() {
        return None;
    }
    let prefix = sample.prefix_bytes();
    if prefix.is_empty()
        || !prefix
            .iter()
            .all(|bytes| parse_uuid(bytes.data()).is_some())
    {
        return None;
    }
    let mut annotated = true;
    for bytes in sample.cells().iter().flatten() {
        let uuid = parse_uuid(bytes.data())?;
        if !((1..=8).contains(&(uuid[6] >> 4)) && (8..=11).contains(&(uuid[8] >> 4))) {
            annotated = false;
        }
    }
    Some(Finding {
        message: format!("UUID text at {:.2} B/value", sample.text_bpv),
        measure,
        detail: Detail::Uuid { annotated },
    })
}

/// A column type is a per-column change on every target.
pub(super) fn scope(_target: Target, _choice: super::control::Choice) -> Option<Scope> {
    Some(Scope::Column)
}

/// The target's setting for a UUID column, when it has one.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let entry = entries.first()?;
    let leaf = entry.leaf;
    let annotated = matches!(entry.detail, Detail::Uuid { annotated: true });
    Some(match target {
        Target::Spark | Target::Delta => match annotated {
            true => "store as BINARY(16) with the UUID logical type".to_string(),
            false => "store as BINARY(16)".to_string(),
        },
        Target::Pyarrow => format!(
            "column_types={{{}: pa.uuid()}} (or pa.binary(16))",
            py_string(leaf)
        ),
        Target::ParquetRs => {
            format!("write {leaf} as LogicalType::Uuid over FIXED_LEN_BYTE_ARRAY(16)")
        }
        Target::Iceberg => format!("ALTER TABLE <table> ALTER COLUMN {leaf} TYPE uuid"),
        Target::Duckdb => format!("CAST(\"{leaf}\" AS UUID) in the COPY ... SELECT"),
    })
}

/// Price the text arm against the binary arm, both written by the same writer
/// at the file's codec and level.
///
/// The binary arm is a `FIXED_LEN_BYTE_ARRAY(16)` column: the values are always
/// 16 bytes, so a `BYTE_ARRAY` column would pay a 4-byte length prefix the
/// remedy's `BINARY(16)` type does not.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let mut binary = Vec::with_capacity(sample.cells().len());
    for cell in sample.cells() {
        match cell {
            Some(bytes) => match parse_uuid(bytes.data()) {
                Some(uuid) => binary.push(Some(ByteArray::from(uuid.to_vec()))),
                None => return Ok(None),
            },
            None => binary.push(None),
        }
    }
    let baseline = Arm {
        values: sample
            .values()
            .ok_or_else(|| Error::Invalid("the sample's byte cells were not decoded".into()))?,
        settings: sample.source_settings(control::source_encoding(sample.mass)),
    };
    let candidate = Arm {
        values: Values::FixedLen(UUID_BYTES, &binary),
        settings: Settings::candidate(None),
    };
    control::compare(sample, &baseline, &candidate)
}

/// Parse canonical 36-byte UUID text into its 16 big-endian bytes.
pub(super) fn parse_uuid(bytes: &[u8]) -> Option<[u8; 16]> {
    if bytes.len() != 36 {
        return None;
    }
    let mut out = [0_u8; 16];
    let mut at = 0;
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 8 | 13 | 18 | 23) {
            if *byte != b'-' {
                return None;
            }
            continue;
        }
        let value = (*byte as char).to_digit(16)?;
        if at % 2 == 0 {
            out[at / 2] = (value as u8) << 4;
        } else {
            out[at / 2] |= value as u8;
        }
        at += 1;
    }
    (at == 32).then_some(out)
}
