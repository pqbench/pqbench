//! `int64-narrow`: an `INT64` column whose whole value range fits `INT32`,
//! priced as `INT32` against the same `INT64` values.
//!
//! Parquet has no `INT16`, and nothing in the format lets an `INT64` declaration
//! cost less than eight bytes a value, so a count, a year, or a shop id stored
//! as `INT64` pays twice what it needs to. The rule reads the sample's values:
//! only a column whose minimum and maximum both fit `INT32` can be narrowed, and
//! only a plain integer is a candidate — a timestamp, a time, a date, or a
//! decimal is an encoded integer, and narrowing it would change what it means.
//! The control writes the same values at both widths, so a dictionary or a
//! Delta encoding that already shrinks the `INT64` column reports no saving and
//! the rule is suppressed.

use super::control::{self, Arm, Choice, Measurement};
use super::price::Values;
use super::{py_string, spark_path, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const INT64_NARROW_RULE: &str = "int64-narrow";

/// The finding this column earns when every sampled `INT64` value fits `INT32`.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if sample.physical() != "INT64" || !plain_integer(sample) {
        return None;
    }
    if let Some((first_value, last_value)) = sample.int64_bounds() {
        if first_value < i64::from(i32::MIN) || last_value > i64::from(i32::MAX) {
            return None;
        }
        return Some(finding(sample, first_value, last_value));
    }
    let (first_value, last_value) = narrowable(sample.int64s()?)?;
    Some(finding(sample, first_value, last_value))
}

/// The finding an `INT64` column earns once its range fits `INT32`.
fn finding(sample: &ColumnSample<'_>, first_value: i64, last_value: i64) -> Finding {
    Finding {
        message: format!(
            "INT64 values between {first_value} and {last_value} at {:.2} B/value \
             fit in INT32",
            sample.text_bpv
        ),
        measure,
        detail: Detail::Plain,
    }
}

/// A column type is a per-column change on every target.
pub(super) fn scope(_target: Target, _choice: Choice) -> Option<Scope> {
    Some(Scope::Column)
}

/// The target's setting for an `INT32`-sized column, when it has one.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let leaf = entries.first()?.leaf;
    Some(match target {
        Target::Spark | Target::Delta => {
            format!("CAST({} AS INT) in the write's SELECT", spark_path(leaf))
        }
        Target::Pyarrow => format!("column_types={{{}: pa.int32()}}", py_string(leaf)),
        Target::ParquetRs => format!("write {leaf} as INT32"),
        Target::Iceberg => format!("ALTER TABLE <table> ALTER COLUMN {leaf} TYPE int"),
        Target::Duckdb => {
            format!("CAST(\"{leaf}\" AS INTEGER) in the COPY ... SELECT")
        }
    })
}

/// Whether the leaf is a plain integer: an omitted logical type, or the
/// integer annotation a writer adds to a narrowed column. A timestamp, time,
/// date, decimal, or UUID is an encoded value, not a count.
fn plain_integer(sample: &ColumnSample<'_>) -> bool {
    matches!(
        sample.mass.logical_type.as_deref(),
        None | Some("INT(64,true)")
            | Some("INT(32,true)")
            | Some("INT(64,false)")
            | Some("INT(32,false)")
    )
}

/// The sample's range, when every non-null value fits `INT32`.
fn narrowable(values: &[Option<i64>]) -> Option<(i64, i64)> {
    let mut first_value = i64::MAX;
    let mut last_value = i64::MIN;
    let mut seen = false;
    for value in values.iter().flatten() {
        first_value = first_value.min(*value);
        last_value = last_value.max(*value);
        seen = true;
    }
    seen.then_some((first_value, last_value))
        .filter(|(first, last)| *first >= i64::from(i32::MIN) && *last <= i64::from(i32::MAX))
}

/// Price the narrowed values against the source's own values, both written by
/// the same writer at the file's codec and level and with its own encoding.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let Some(values) = sample.int64s() else {
        return Ok(None);
    };
    let mut narrowed: Vec<Option<i32>> = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Some(value) => match i32::try_from(*value) {
                Ok(value) => narrowed.push(Some(value)),
                Err(_) => return Ok(None),
            },
            None => narrowed.push(None),
        }
    }
    let settings = sample.source_settings(control::integer_encoding(sample.mass));
    control::compare(
        sample,
        &Arm {
            values: Values::Int64(values),
            settings,
        },
        &Arm {
            values: Values::Int32(&narrowed),
            settings,
        },
    )
}
