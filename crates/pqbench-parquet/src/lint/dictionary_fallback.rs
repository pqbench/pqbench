//! `dictionary-fallback`: a chunk that wrote a dictionary page and then fell
//! back to `PLAIN` data pages, priced three ways at the file's own codec.
//!
//! A dictionary that outgrows its writer's page size limit stops paying: the
//! chunk keeps the dictionary it had built and stores every later value as
//! `PLAIN`, so it pays the dictionary and the full width of most values. Three
//! arms decide which way out is smaller — the current cap reproduced, a cap the
//! values never reach, and the dictionary off — and the smaller one is the
//! saving the rule reports.

use parquet::basic::Encoding;
use parquet::file::properties::WriterVersion;

use super::control::{self, Choice, DictionaryArm, Measurement};
use super::price::{price, Settings, Values};
use super::{py_string, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const DICTIONARY_FALLBACK_RULE: &str = "dictionary-fallback";

/// The finding this column earns when its chunk has a dictionary page and fell
/// back to `PLAIN` data pages.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if !sample.chunk_has_dictionary || !sample.fell_back() {
        return None;
    }
    let dictionary_page_size = sample
        .chunk_dictionary_page_size
        .filter(|bytes| *bytes > 0)?;
    sample.values()?;
    Some(Finding {
        message: format!(
            "a {dictionary_page_size}-byte dictionary page fell back to PLAIN data pages \
             at {:.2} B/value",
            sample.text_bpv
        ),
        measure,
        detail: Detail::DictionaryFallback {
            cap: dictionary_page_size,
        },
    })
}

/// Raising the cap is a per-column knob on parquet-rs and a file-wide one on
/// the others; disabling the dictionary is per-column where a column switch
/// exists, table-wide on Iceberg, and unsupported on DuckDB. Delta has neither.
pub(super) fn scope(target: Target, choice: Choice) -> Option<Scope> {
    if target == Target::Delta {
        return None;
    }
    if target == Target::ParquetRs {
        return Some(Scope::Column);
    }
    match choice {
        Choice::Dictionary(DictionaryArm::Disabled) => match target {
            Target::Spark | Target::Pyarrow => Some(Scope::Column),
            Target::Iceberg => Some(Scope::File),
            _ => None,
        },
        _ => Some(Scope::File),
    }
}

/// The target's setting for the winning arm, using the largest cap across the
/// columns that share a file-wide limit.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let first = entries.first()?;
    let caps: Vec<usize> = entries
        .iter()
        .filter_map(|entry| match entry.choice {
            Choice::Dictionary(DictionaryArm::Raised { cap }) => Some(cap),
            _ => None,
        })
        .collect();
    let Some(cap) = caps.into_iter().max() else {
        return disable_setting(target, first.leaf);
    };
    Some(match target {
        Target::ParquetRs => {
            format!(
                "set_column_dictionary_page_size_limit({:?}, {cap})",
                first.leaf
            )
        }
        Target::Spark => format!("spark.hadoop.parquet.dictionary.page.size={cap}"),
        Target::Pyarrow => format!("dictionary_pagesize_limit={cap}"),
        Target::Iceberg => format!("write.parquet.dict-size-bytes={cap}"),
        Target::Duckdb => format!("dictionary_size_limit={cap}"),
        Target::Delta => return None,
    })
}

/// The setting that turns one column's dictionary off.
fn disable_setting(target: Target, leaf: &str) -> Option<String> {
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

/// Price the three arms — the current cap, a cap the values never reach, and no
/// dictionary — and return the best of the two ways out against the current
/// behavior, all written at the file's codec and levels.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let Some(values) = sample.values() else {
        return Ok(None);
    };
    if sample
        .chunk_dictionary_page_size
        .is_none_or(|bytes| bytes == 0)
    {
        return Ok(None);
    }
    // The source's own fallback encoding: a v2 writer falls back to a Delta
    // encoding, a v1 writer to PLAIN, and the footer's encoding set says which.
    let fallback_encoding = control::source_encoding(sample.mass);
    // A `FIXED_LEN_BYTE_ARRAY` dictionary exists only under the 2.0 page version,
    // so all three arms write v2 pages for such a leaf; otherwise a 1.0-version
    // arm would silently drop the dictionary and compare PLAIN against PLAIN.
    let (version, off_encoding) = match values {
        Values::FixedLen(..) => (
            WriterVersion::PARQUET_2_0,
            fallback_encoding.or(Some(Encoding::PLAIN)),
        ),
        _ => (WriterVersion::PARQUET_1_0, fallback_encoding),
    };
    let current = Settings {
        version,
        ..sample.source_settings(None)
    };
    let raised = Settings {
        dictionary_page_size_limit: Some(usize::MAX),
        ..current
    };
    let off = Settings {
        dictionary: false,
        dictionary_page_size_limit: None,
        encoding: off_encoding,
        ..current
    };
    let Some(cap) = sample.chunk_dictionary_page_size else {
        return Ok(None);
    };
    let mut winner = DictionaryArm::Disabled;
    let measurement = control::measure_arms(sample, |compression| {
        let current_bytes = price(values, compression, current)?;
        let raised_bytes = price(values, compression, raised)?;
        let off_bytes = price(values, compression, off)?;
        winner = match raised_bytes <= off_bytes {
            true => DictionaryArm::Raised { cap },
            false => DictionaryArm::Disabled,
        };
        Ok(Some((current_bytes, raised_bytes.min(off_bytes))))
    })?;
    Ok(measurement.map(|measurement| measurement.choose(Choice::Dictionary(winner))))
}
