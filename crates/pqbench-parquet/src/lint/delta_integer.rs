//! `delta-integer`: dense or monotone `INT32`/`INT64` values written without
//! `DELTA_BINARY_PACKED`, priced against the source's own encoding.
//!
//! Delta binary packing stores the difference between neighbours, so a counter,
//! an identifier, or a timestamp costs a few bits a value where `PLAIN` costs
//! four or eight bytes. The rule only proposes the encoding for values whose
//! neighbours are close: a column of random identifiers has deltas as wide as
//! its values, and the control then prices the change at no saving.

use parquet::basic::Encoding;

use super::control::{self, Arm, Choice, Measurement};
use super::price::Settings;
use super::{py_string, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const DELTA_INTEGER_RULE: &str = "delta-integer";

/// Values are dense when at least this fraction of the sampled non-null values
/// are distinct: a column of a few repeated values belongs to the dictionary
/// rules, not to an encoding for wide ranges.
const DENSE_FRACTION: f64 = 0.5;

/// The mean absolute value must be at least this many times the mean absolute
/// step between neighbours. Sequential ids and timestamps pass by orders of
/// magnitude; random identifiers sit at about one.
const DELTA_MAGNITUDE_DIVISOR: i128 = 16;

/// The finding this column earns when its leaf is an `INT32` or `INT64` whose
/// neighbours are close and whose chunk is not already Delta binary packed.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if !matches!(sample.physical(), "INT32" | "INT64") {
        return None;
    }
    if control::records(sample.mass, Encoding::DELTA_BINARY_PACKED) {
        return None;
    }
    // A dictionary holding too few distinct values cannot be dense: no cell
    // decode or hash is needed to reject it.
    if sample
        .dictionary_distinct_upper_bound()
        .is_some_and(|upper| upper < DENSE_FRACTION)
    {
        return None;
    }
    let values = sample.integers()?;
    if values.iter().filter(|value| value.is_some()).count() < 2
        || sample.distinct_fraction() < DENSE_FRACTION
    {
        return None;
    }
    if !neighbours_are_close(&values) {
        return None;
    }
    Some(Finding {
        message: format!(
            "dense {} values at {:.2} B/value without DELTA_BINARY_PACKED",
            sample.physical(),
            sample.text_bpv
        ),
        measure,
        detail: Detail::Plain,
    })
}

/// pyarrow and parquet-rs name the column's encoding; the others select the
/// 2.0 page version for the whole file.
pub(super) fn scope(target: Target, _choice: Choice) -> Option<Scope> {
    match target {
        Target::Pyarrow | Target::ParquetRs => Some(Scope::Column),
        Target::Spark | Target::Delta | Target::Iceberg | Target::Duckdb => Some(Scope::File),
    }
}

/// The target's setting for Delta binary packing, when it has one.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let leaf = entries.first()?.leaf;
    Some(match target {
        Target::Pyarrow => format!(
            "use_dictionary=False, column_encoding={{{}: 'DELTA_BINARY_PACKED'}}",
            py_string(leaf)
        ),
        Target::ParquetRs => {
            format!("set_column_encoding({leaf:?}, Encoding::DELTA_BINARY_PACKED)")
        }
        Target::Spark => "spark.hadoop.parquet.writer.version=PARQUET_2_0".to_string(),
        Target::Delta => "parquet.writer.version=PARQUET_2_0".to_string(),
        Target::Iceberg => "write.parquet.page-version=v2".to_string(),
        Target::Duckdb => "parquet_version='V2'".to_string(),
    })
}

/// Whether the non-null values' steps are small against their magnitudes.
///
/// Both sums are taken over the same neighbours, so the comparison does not
/// depend on the sample's length. An `i64` magnitude is summed in `i128` so
/// `i64::MIN` cannot overflow.
fn neighbours_are_close(values: &[Option<i64>]) -> bool {
    let mut previous: Option<i64> = None;
    let mut step_total: i128 = 0;
    let mut magnitude_total: i128 = 0;
    let mut steps = 0i128;
    for value in values.iter().flatten() {
        magnitude_total += i128::from(*value).abs();
        if let Some(previous) = previous {
            step_total += (i128::from(*value) - i128::from(previous)).abs();
            steps += 1;
        }
        previous = Some(*value);
    }
    if steps == 0 || magnitude_total == 0 {
        return false;
    }
    // Compare the means without dividing: `step_total / steps` against
    // `magnitude_total / steps / DELTA_MAGNITUDE_DIVISOR`.
    step_total.saturating_mul(DELTA_MAGNITUDE_DIVISOR) <= magnitude_total
}

/// Price `DELTA_BINARY_PACKED` with the dictionary off against the source's own
/// encoding and dictionary state, both written at the file's codec and level.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let Some(values) = sample.values() else {
        return Ok(None);
    };
    let baseline = Arm {
        values,
        // The rule never detects a chunk that already records
        // `DELTA_BINARY_PACKED`, so the source's data pages are PLAIN (or
        // dictionary encoded, which the dictionary arm reproduces).
        settings: sample.source_settings(None),
    };
    let candidate = Arm {
        values,
        settings: Settings::candidate(Some(Encoding::DELTA_BINARY_PACKED)),
    };
    control::compare(sample, &baseline, &candidate)
}
