//! `numeric-text`: canonical integer and decimal text priced as `INT64` or
//! `DOUBLE`.
//!
//! A number stored as text pays a four-byte length prefix and one character per
//! digit, and a codec cannot recover either. The rule reads the text itself: a
//! column is a candidate only when nearly every value is the canonical spelling
//! of an integer or a decimal, so a ZIP code, a padded identifier, or a
//! formatted string never reaches a rewrite. The control then writes the same
//! values at their numeric width, under the file's own codec and level, and the
//! difference is what the rewrite saves.

use parquet::basic::Encoding;

use super::control::{self, Arm, Choice, Measurement};
use super::price::{price, Settings, Values};
use super::{py_string, spark_path, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const NUMERIC_TEXT_RULE: &str = "numeric-text";

/// The fewest sampled non-null values a column decision rests on.
const MINIMUM_VALUES: usize = 16;

/// The fraction of sampled non-null values that must be canonical numbers.
const VALID_FRACTION: f64 = 0.99;

/// What the column's text spells: integers alone, or decimals beside them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Numbers {
    /// Every value is a canonical integer: the rewrite is `INT64`.
    Integers,
    /// At least one value is a canonical decimal: the rewrite is `DOUBLE`.
    Doubles,
}

/// One canonical number as its text spells it.
#[derive(Clone, Copy)]
enum Number {
    Integer(i64),
    Double(f64),
}

/// The finding this column earns when nearly every sampled non-null value is
/// canonical numeric text.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    let (numbers, fraction) = numeric_text(sample)?;
    let spelling = match numbers {
        Numbers::Integers => "integers",
        Numbers::Doubles => "numbers with a decimal point",
    };
    Some(Finding {
        message: format!(
            "numeric text at {:.2} B/value ({:.0}% of values are canonical {spelling})",
            sample.text_bpv,
            fraction * 100.0
        ),
        measure,
        detail: Detail::Numeric {
            doubles: numbers == Numbers::Doubles,
        },
    })
}

/// A column type is a per-column change on every target.
pub(super) fn scope(_target: Target, _choice: Choice) -> Option<Scope> {
    Some(Scope::Column)
}

/// The target's setting for numeric text, when it has one.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let entry = entries.first()?;
    let leaf = entry.leaf;
    let doubles = matches!(entry.detail, Detail::Numeric { doubles: true });
    let (sql_type, arrow_type) = match doubles {
        true => ("DOUBLE", "pa.float64()"),
        false => ("BIGINT", "pa.int64()"),
    };
    Some(match target {
        Target::Spark | Target::Delta => {
            format!(
                "CAST({} AS {sql_type}) in the write's SELECT",
                spark_path(leaf)
            )
        }
        Target::Pyarrow => {
            format!("column_types={{{}: {arrow_type}}}", py_string(leaf))
        }
        Target::ParquetRs => {
            "parse the text with `str::parse` before the writer sees it".to_string()
        }
        Target::Iceberg => format!("CAST({leaf} AS {sql_type}) in the write"),
        Target::Duckdb => {
            format!("CAST(\"{leaf}\" AS {sql_type}) in the COPY ... SELECT")
        }
    })
}

/// What the column's values spell, and the fraction that spells it, when the
/// leaf is a scalar text leaf whose values are nearly all canonical numbers.
fn numeric_text(sample: &ColumnSample<'_>) -> Option<(Numbers, f64)> {
    if !sample.byte_array() || !text_leaf(sample) {
        return None;
    }
    let prefix = sample.prefix_bytes();
    if prefix.is_empty()
        || !prefix
            .iter()
            .all(|bytes| parse_number(bytes.data()).is_some())
    {
        return None;
    }
    let cells = sample.cells();
    if cells.is_empty() {
        return None;
    }
    let mut counted = 0usize;
    let mut integers = 0usize;
    let mut numbers = 0usize;
    for bytes in cells.iter().flatten() {
        counted += 1;
        match parse_number(bytes.data()) {
            Some(Number::Integer(_)) => {
                integers += 1;
                numbers += 1;
            }
            Some(Number::Double(_)) => numbers += 1,
            None => {}
        }
    }
    if counted < MINIMUM_VALUES {
        return None;
    }
    let fraction = numbers as f64 / counted as f64;
    if fraction < VALID_FRACTION {
        return None;
    }
    // A column of integers alone is narrowed to `INT64`; one that holds any
    // decimal is a `DOUBLE` column, so the integers become doubles too.
    let numbers = match integers == numbers {
        true => Numbers::Integers,
        false => Numbers::Doubles,
    };
    Some((numbers, fraction))
}

/// Whether the leaf is a text leaf: a logical type that is not text (JSON, a
/// UUID, a binary payload) spells something other than a number.
fn text_leaf(sample: &ColumnSample<'_>) -> bool {
    matches!(sample.mass.logical_type.as_deref(), None | Some("STRING"))
}

/// Parse one value as a canonical number.
///
/// Every accepted spelling is the one Rust itself writes for the value, so a
/// leading `+`, a leading zero, surrounding whitespace, `-0`, `NaN`, an
/// infinity, or scientific notation is rejected: those are identifiers,
/// formatted strings, or a spelling that would change on the way back out.
fn parse_number(text: &[u8]) -> Option<Number> {
    let text = std::str::from_utf8(text).ok()?;
    let integer = text.parse::<i64>().ok();
    if let Some(integer) = integer {
        if integer.to_string() == text {
            return Some(Number::Integer(integer));
        }
    }
    // A canonical decimal always spells its point: `-0`, `NaN`, and `1e5` are
    // not the form a value round-trips through.
    if !text.contains('.') {
        return None;
    }
    let double = text.parse::<f64>().ok()?;
    if !double.is_finite() {
        return None;
    }
    // Rust renders the shortest round-tripping form, so this is exact.
    (double.to_string() == text).then_some(Number::Double(double))
}

/// Price the numeric arm against the source's text, both written by the same
/// writer at the file's codec and level.
///
/// The control needs every value: a column with a stray non-numeric value is not
/// the same column rewritten, so it stays unmeasured rather than credited with
/// the numeric values' bytes. An integer wider than a `DOUBLE` can hold exactly
/// is not converted either, because the rewrite would change its value.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let Some((numbers, _)) = numeric_text(sample) else {
        return Ok(None);
    };
    let mut integers: Vec<Option<i64>> = Vec::with_capacity(sample.cells().len());
    let mut doubles: Vec<Option<f64>> = Vec::with_capacity(sample.cells().len());
    for cell in sample.cells() {
        let number = match cell {
            Some(bytes) => parse_number(bytes.data()),
            None => None,
        };
        match (cell.is_none(), numbers, number) {
            (true, Numbers::Integers, _) => integers.push(None),
            (true, Numbers::Doubles, _) => doubles.push(None),
            (false, Numbers::Integers, Some(Number::Integer(value))) => integers.push(Some(value)),
            (false, Numbers::Doubles, Some(Number::Integer(value))) => {
                let exact = value as f64;
                if exact as i64 != value {
                    return Ok(None);
                }
                doubles.push(Some(exact));
            }
            (false, Numbers::Doubles, Some(Number::Double(value))) => doubles.push(Some(value)),
            (false, _, _) => return Ok(None),
        }
    }
    let baseline = Arm {
        values: sample
            .values()
            .ok_or_else(|| Error::Invalid("the sample's text was not decoded".into()))?,
        settings: source_settings(sample),
    };
    control::measure_arms(sample, |compression| {
        let baseline_bytes = price(baseline.values, compression, baseline.settings)?;
        let candidate_bytes = match numbers {
            Numbers::Doubles => price(
                Values::Double(&doubles),
                compression,
                Settings {
                    encoding: None,
                    ..source_settings(sample)
                },
            )?,
            Numbers::Integers => {
                let mut bytes = u64::MAX;
                for encoding in [Encoding::DELTA_BINARY_PACKED, Encoding::PLAIN] {
                    bytes = bytes.min(price(
                        Values::Int64(&integers),
                        compression,
                        Settings {
                            encoding: Some(encoding),
                            ..source_settings(sample)
                        },
                    )?);
                }
                bytes
            }
        };
        Ok(Some((baseline_bytes, candidate_bytes)))
    })
}

/// The source's own dictionary state and encoding: the rewrite changes what a
/// value is, not how the column is stored, so both arms keep it.
fn source_settings(sample: &ColumnSample<'_>) -> Settings {
    sample.source_settings(control::source_encoding(sample.mass))
}
