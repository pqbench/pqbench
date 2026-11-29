//! `dictionary-unique`: a dictionary page on nearly-unique values, priced
//! against the same writer with the dictionary off. `dictionary-missing`: the
//! same values written without a dictionary, priced with one on.
//!
//! Both rules cover every physical type a dictionary can pay on — `BYTE_ARRAY`,
//! `FIXED_LEN_BYTE_ARRAY`, `INT32`, `INT64`, `FLOAT`, and `DOUBLE` — because a
//! dictionary is a per-chunk value table whatever the values' width. The
//! pricing arms write each type at its own physical width, so a numeric column
//! is compared as numbers, not as bytes.

use parquet::basic::Encoding;
use parquet::file::properties::WriterVersion;

use super::control::{self, Arm, Choice, Measurement};
use super::price::Values;
use super::{py_string, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const DICTIONARY_UNIQUE_RULE: &str = "dictionary-unique";

/// A dictionary page on values that are nearly unique costs more than it saves.
pub const DICTIONARY_MISSING_RULE: &str = "dictionary-missing";

/// Values are nearly unique when at least this fraction of the sampled
/// non-null values are distinct within the chunk.
const UNIQUE_FRACTION: f64 = 0.5;

/// Values repeat enough for a dictionary when fewer than this fraction of the
/// sampled non-null values are distinct within the chunk.
const REPEATED_FRACTION: f64 = 0.1;

/// The fewest sampled non-null values a dictionary decision rests on. A chunk
/// with a handful of values has no repetition for a dictionary page to
/// amortize over, so the page alone would decide the comparison and every such
/// chunk would earn the same, degenerate finding.
const MINIMUM_VALUES: usize = 32;

/// The finding this column earns when its own chunk carries a dictionary page
/// and the values are nearly unique.
pub(super) fn detect_unique(sample: &ColumnSample<'_>) -> Option<Finding> {
    if !sample.chunk_has_dictionary {
        return None;
    }
    // Every value is a dictionary index, so a dictionary too small to hold
    // enough distinct values settles the question without decoding a cell.
    if sample
        .dictionary_distinct_upper_bound()
        .is_some_and(|upper| upper < UNIQUE_FRACTION)
    {
        return None;
    }
    if !dictionary_leaf(sample) || sample.distinct_fraction() < UNIQUE_FRACTION {
        return None;
    }
    Some(Finding {
        message: format!(
            "a dictionary on nearly-unique {} values at {:.2} B/value",
            sample.physical(),
            sample.text_bpv
        ),
        measure: measure_unique,
        detail: Detail::Plain,
    })
}

/// The finding this column earns when its own chunk has no dictionary page and
/// the values repeat enough for one to pay.
pub(super) fn detect_missing(sample: &ColumnSample<'_>) -> Option<Finding> {
    if !dictionary_leaf(sample) || sample.chunk_has_dictionary {
        return None;
    }
    let fraction = sample.distinct_fraction();
    if fraction >= REPEATED_FRACTION {
        return None;
    }
    Some(Finding {
        message: format!(
            "only {:.1}% of sampled {} values are distinct at {:.2} B/value",
            fraction * 100.0,
            sample.physical(),
            sample.text_bpv
        ),
        measure: measure_missing,
        detail: Detail::Plain,
    })
}

/// Whether the leaf is a physical type a dictionary can pay on, over enough
/// values for the comparison to mean anything. A `BOOLEAN` leaf is not: Parquet
/// has no dictionary for one, and parquet-rs writes `RLE` whatever the settings
/// say.
fn dictionary_leaf(sample: &ColumnSample<'_>) -> bool {
    matches!(
        sample.physical(),
        "BYTE_ARRAY" | "FIXED_LEN_BYTE_ARRAY" | "INT32" | "INT64" | "FLOAT" | "DOUBLE"
    ) && sample.values().is_some()
        && sample.sampled_values() >= MINIMUM_VALUES
}

/// Price the dictionary arm against the same values with the dictionary off,
/// both written by the same writer at the file's codec and level.
fn measure_unique(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let (Some(baseline), Some(candidate)) = (sheet(sample, true), sheet(sample, false)) else {
        return Ok(None);
    };
    control::compare(sample, &baseline, &candidate)
}

/// Price the same values without a dictionary against the same values with
/// one, both written by the same writer at the file's codec and level.
fn measure_missing(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let (Some(baseline), Some(candidate)) = (sheet(sample, false), sheet(sample, true)) else {
        return Ok(None);
    };
    control::compare(sample, &baseline, &candidate)
}

/// A dictionary is a per-column knob on Spark, pyarrow, and parquet-rs, and a
/// table-wide one on Iceberg. Delta and DuckDB have no per-column switch and
/// choose the dictionary themselves.
pub(super) fn unique_scope(target: Target, _choice: Choice) -> Option<Scope> {
    dictionary_scope(target)
}

/// The target's setting that disables one column's dictionary, when it has one.
pub(super) fn unique_setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let leaf = entries.first()?.leaf;
    Some(match target {
        Target::Spark => format!("spark.hadoop.parquet.enable.dictionary#{leaf}=false"),
        Target::Pyarrow => format!(
            "use_dictionary=[<other columns>] (exclude {})",
            py_string(leaf)
        ),
        Target::ParquetRs => format!("set_column_dictionary_enabled({leaf:?}, false)"),
        Target::Iceberg => "write.parquet.dict-size-bytes=8192".to_string(),
        Target::Delta | Target::Duckdb => return None,
    })
}

/// See [`unique_scope`].
pub(super) fn missing_scope(target: Target, _choice: Choice) -> Option<Scope> {
    dictionary_scope(target)
}

/// The target's setting that enables one column's dictionary, when it has one.
pub(super) fn missing_setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let leaf = entries.first()?.leaf;
    Some(match target {
        Target::Spark => format!("spark.hadoop.parquet.enable.dictionary#{leaf}=true"),
        Target::Pyarrow => format!("use_dictionary=[{}]", py_string(leaf)),
        Target::ParquetRs => format!("set_column_dictionary_enabled({leaf:?}, true)"),
        Target::Iceberg => "write.parquet.dict-size-bytes=2097152".to_string(),
        Target::Delta | Target::Duckdb => return None,
    })
}

/// The scope both dictionary rules share.
fn dictionary_scope(target: Target) -> Option<Scope> {
    match target {
        Target::Spark | Target::Pyarrow | Target::ParquetRs => Some(Scope::Column),
        Target::Iceberg => Some(Scope::File),
        Target::Delta | Target::Duckdb => None,
    }
}

/// One arm over the sample's values, with the dictionary on or off.
///
/// A `FIXED_LEN_BYTE_ARRAY` leaf writes both arms under the 2.0 page version:
/// parquet-rs mirrors parquet-mr in having no `FIXED_LEN_BYTE_ARRAY` dictionary
/// under the 1.0 version, so a v1 pair would silently compare PLAIN against
/// PLAIN.
fn sheet<'a>(sample: &'a ColumnSample<'_>, dictionary: bool) -> Option<Arm<'a>> {
    let values = sample.values()?;
    let version = match values {
        Values::FixedLen(..) => WriterVersion::PARQUET_2_0,
        _ => WriterVersion::PARQUET_1_0,
    };
    let encoding = if dictionary {
        None
    } else {
        match (control::source_encoding(sample.mass), version) {
            // A v2 writer chooses DELTA_BYTE_ARRAY for a fixed-length leaf when
            // no encoding is named; the source's PLAIN pages are reproduced
            // explicitly so the pair differs only in the dictionary.
            (None, WriterVersion::PARQUET_2_0) => Some(Encoding::PLAIN),
            (recorded, _) => recorded,
        }
    };
    let mut settings = sample.source_settings(encoding);
    settings.dictionary = dictionary;
    settings.dictionary_page_size_limit = match dictionary {
        true => sample.dictionary_page_size_limit(),
        false => None,
    };
    settings.version = version;
    Some(Arm { values, settings })
}
