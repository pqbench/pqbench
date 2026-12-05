//! `decimal-narrow`: a `DECIMAL(precision, scale)` stored in a
//! `FIXED_LEN_BYTE_ARRAY` whose precision fits an integer, priced as `INT32`
//! (precision ≤ 9) or `INT64` (precision 10..=18) against the same
//! `FIXED_LEN_BYTE_ARRAY` values.
//!
//! A decimal's width is its precision: a `DECIMAL(9,2)` needs four bytes, but
//! writers that predate the integer decimal types store it in a 16-byte
//! `FIXED_LEN_BYTE_ARRAY`. Parquet allows a decimal of precision 9 or less on
//! `INT32` and one of precision 18 or less on `INT64`, so the stored integers
//! can move to a narrower physical type without changing a value. The control
//! writes the same two's-complement integers at both widths, at the file's own
//! codec and level, so the saving is the footer's fixed-width declaration
//! removed rather than a guessed ratio.

use parquet::file::properties::WriterVersion;

use super::control::{self, Arm, Choice, Measurement};
use super::price::{Settings, Values};
use super::{py_string, spark_path, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const DECIMAL_NARROW_RULE: &str = "decimal-narrow";

/// The widest precision an `INT32` decimal may declare.
const INT32_PRECISION: u32 = 9;

/// The widest precision an `INT64` decimal may declare.
const INT64_PRECISION: u32 = 18;

/// Whether a `DECIMAL` of this precision is stored on `INT32` or `INT64`.
#[derive(Clone, Copy)]
enum Width {
    Int32,
    Int64,
}

/// The finding this column earns when its leaf is a `FIXED_LEN_BYTE_ARRAY`
/// decimal whose precision fits an integer and whose values fit that integer.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if sample.physical() != "FIXED_LEN_BYTE_ARRAY" {
        return None;
    }
    let (precision, scale) = decimal_type(sample)?;
    let width = narrow_width(precision)?;
    match sample.fixed_bounds() {
        Some((first, last)) => {
            let first_value = decode_decimal(first)?;
            let last_value = decode_decimal(last)?;
            if !fits_width(first_value, width) || !fits_width(last_value, width) {
                return None;
            }
        }
        None => {
            narrowed_values(sample, width)?;
        }
    }
    let physical = match width {
        Width::Int32 => "INT32",
        Width::Int64 => "INT64",
    };
    Some(Finding {
        message: format!(
            "DECIMAL({precision},{scale}) stored at {:.2} B/value fits in {physical}",
            sample.text_bpv
        ),
        measure,
        detail: Detail::Decimal {
            int64: matches!(width, Width::Int64),
        },
    })
}

/// Whether a decimal value fits the integer width the rule narrows to.
fn fits_width(value: i128, width: Width) -> bool {
    match width {
        Width::Int32 => i32::try_from(value).is_ok(),
        Width::Int64 => i64::try_from(value).is_ok(),
    }
}

/// A column type is a per-column change on every target.
pub(super) fn scope(_target: Target, _choice: Choice) -> Option<Scope> {
    Some(Scope::Column)
}

/// The target's setting for a narrow decimal column, when it has one.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let entry = entries.first()?;
    let leaf = entry.leaf;
    let (sql_type, arrow_type) = match entry.detail {
        Detail::Decimal { int64: true } => ("BIGINT", "pa.int64()"),
        _ => ("INT", "pa.int32()"),
    };
    Some(match target {
        Target::Spark | Target::Delta => {
            format!(
                "CAST({} AS {sql_type}) after scaling by its scale",
                spark_path(leaf)
            )
        }
        Target::Pyarrow => format!(
            "column_types={{{}: {arrow_type}}} with a decimal precision of at most 18",
            py_string(leaf)
        ),
        Target::ParquetRs => format!("write {leaf} as an integer decimal"),
        Target::Iceberg => format!("ALTER TABLE <table> ALTER COLUMN {leaf} TYPE {sql_type}"),
        Target::Duckdb => {
            format!("CAST(\"{leaf}\" AS {sql_type}) after scaling by its scale")
        }
    })
}

/// The leaf's `DECIMAL(precision,scale)`, when the footer records one this
/// build reads.
fn decimal_type(sample: &ColumnSample<'_>) -> Option<(u32, u32)> {
    parse_decimal_type(sample.mass.logical_type.as_deref()?)
}

/// `DECIMAL(precision,scale)` as the footer spells it.
fn parse_decimal_type(logical_type: &str) -> Option<(u32, u32)> {
    let (precision, scale) = logical_type
        .strip_prefix("DECIMAL(")?
        .strip_suffix(')')?
        .split_once(',')?;
    Some((precision.parse().ok()?, scale.parse().ok()?))
}

/// The sample's values as integers of `width`, when every one of them fits.
fn narrowed_values(sample: &ColumnSample<'_>, width: Width) -> Option<Narrowed> {
    let mut int32_values: Vec<Option<i32>> = Vec::with_capacity(sample.cells().len());
    let mut int64_values: Vec<Option<i64>> = Vec::with_capacity(sample.cells().len());
    for cell in sample.cells() {
        let value = match cell {
            Some(bytes) => Some(decode_decimal(bytes.data())?),
            None => None,
        };
        match width {
            Width::Int32 => int32_values.push(value.map(i32::try_from).transpose().ok()?),
            Width::Int64 => int64_values.push(value.map(i64::try_from).transpose().ok()?),
        }
    }
    if int32_values.is_empty() && int64_values.is_empty() {
        return None;
    }
    Some(match width {
        Width::Int32 => Narrowed::Int32(int32_values),
        Width::Int64 => Narrowed::Int64(int64_values),
    })
}

/// One integer value per row, at the width the rule narrows to.
enum Narrowed {
    Int32(Vec<Option<i32>>),
    Int64(Vec<Option<i64>>),
}

impl Narrowed {
    /// One pricing arm over these values.
    fn arm(&self, settings: Settings) -> Arm<'_> {
        match self {
            Self::Int32(values) => Arm {
                values: Values::Int32(values),
                settings,
            },
            Self::Int64(values) => Arm {
                values: Values::Int64(values),
                settings,
            },
        }
    }
}

/// Price the narrowed integers against the source's `FIXED_LEN_BYTE_ARRAY`,
/// both written by the same writer at the file's codec and level.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let Some(width) = decimal_width(sample) else {
        return Ok(None);
    };
    let Some(narrow) = narrowed_values(sample, width) else {
        return Ok(None);
    };
    // A `FIXED_LEN_BYTE_ARRAY` dictionary exists only under the 2.0 page
    // version, so both arms write v2 pages when the source had a dictionary.
    let version = match sample.chunk_has_dictionary {
        true => WriterVersion::PARQUET_2_0,
        false => WriterVersion::PARQUET_1_0,
    };
    let settings = Settings {
        version,
        ..sample.source_settings(control::source_encoding(sample.mass))
    };
    let candidate = narrow.arm(settings);
    control::compare(
        sample,
        &Arm {
            values: sample
                .values()
                .ok_or_else(|| Error::Invalid("the sample's bytes were not decoded".into()))?,
            settings,
        },
        &candidate,
    )
}

/// The width the rule narrows to, from the leaf's decimal precision.
fn decimal_width(sample: &ColumnSample<'_>) -> Option<Width> {
    let (precision, _) = decimal_type(sample)?;
    narrow_width(precision)
}

/// The integer a decimal of this precision fits: `INT32` up to nine digits,
/// `INT64` up to eighteen, and nothing wider.
fn narrow_width(precision: u32) -> Option<Width> {
    match precision {
        precision if precision <= INT32_PRECISION => Some(Width::Int32),
        precision if precision <= INT64_PRECISION => Some(Width::Int64),
        _ => None,
    }
}

/// Decode a big-endian two's-complement decimal, wide as it is declared.
fn decode_decimal(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let negative = bytes[0] & 0x80 != 0;
    let mut value: i128 = if negative { -1 } else { 0 };
    for byte in bytes {
        value = (value << 8) | i128::from(*byte);
    }
    Some(value)
}
