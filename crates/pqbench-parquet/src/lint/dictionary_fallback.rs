//! `dictionary-fallback`: a chunk that wrote a dictionary page and then fell
//! back to `PLAIN` data pages, priced three ways at the file's own codec.
//!
//! A dictionary that outgrows its writer's page size limit stops paying: the
//! chunk keeps the dictionary it had built and stores every later value as
//! `PLAIN`, so it pays the dictionary and the full width of most values. Three
//! arms decide which way out is smaller — the current cap reproduced, a cap the
//! values never reach, and the dictionary off — and the smaller one is the
//! saving the rule reports.

use parquet::basic::{Compression, Encoding};
use parquet::file::properties::WriterVersion;

use super::control::{self, Choice, DictionaryArm, Measurement};
use super::price::{price, price_chunk, Settings, Values};
use super::{py_string, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const DICTIONARY_FALLBACK_RULE: &str = "dictionary-fallback";

/// Concrete finite dictionary page size limits benchmarked when trying to keep
/// a fallen-back column dictionary-encoded, in ascending order.
const RAISED_CAPS: &[usize] = &[2 * 1024 * 1024, 4 * 1024 * 1024, 8 * 1024 * 1024];

/// The finding this column earns when its chunk has a dictionary page and fell
/// back to `PLAIN` data pages.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if !sample.chunk_has_dictionary || !sample.fell_back() {
        return None;
    }
    let dictionary_page_size = sample.uncompressed_dictionary_page_size()?;
    sample.values()?;
    Some(Finding {
        message: format!(
            "a {dictionary_page_size}-byte dictionary page fell back to PLAIN data pages \
             at {:.2} B/value",
            sample.text_bpv
        ),
        measure,
        detail: Detail::Plain,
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

/// Price the source cap, concrete raised caps larger than it, and disabling
/// the dictionary — returning the single arm with the best worst-case ratio at
/// the file's codec and levels.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let Some(values) = sample.values() else {
        return Ok(None);
    };
    let Some(current_cap) = sample.uncompressed_dictionary_page_size() else {
        return Ok(None);
    };
    let Some((compressions, levels)) = control::compressions(sample.mass.codec.as_deref()) else {
        return Ok(None);
    };
    let fallback_encoding = control::source_encoding(sample.mass);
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
    let off = Settings {
        dictionary: false,
        dictionary_page_size_limit: None,
        encoding: off_encoding,
        ..current
    };

    let baselines = price_baselines(values, &compressions, current)?;
    if baselines.contains(&0) {
        return Ok(None);
    }

    let mut best = score_arm(
        values,
        &compressions,
        &baselines,
        off,
        DictionaryArm::Disabled,
    )?;
    for cap in RAISED_CAPS.iter().copied().filter(|&cap| cap > current_cap) {
        let raised = Settings {
            dictionary_page_size_limit: Some(cap),
            ..current
        };
        let (candidate, fell_back) = score_raised(values, &compressions, &baselines, raised, cap)?;
        if candidate.beats(&best) {
            best = candidate;
        }
        // Once a finite cap keeps the whole chunk in the dictionary, larger
        // caps produce identical pages.
        if !fell_back {
            break;
        }
    }

    Ok(Some(
        Measurement::new(best.ratio_low, best.ratio_high, levels)
            .choose(Choice::Dictionary(best.arm)),
    ))
}

struct ArmScore {
    arm: DictionaryArm,
    ratio_low: f64,
    ratio_high: f64,
}

impl ArmScore {
    /// Prefer strictly higher worst-case saving; on a tie, keep the earlier
    /// candidate (`Disabled`, then the smallest concrete cap).
    fn beats(&self, other: &Self) -> bool {
        self.ratio_low > other.ratio_low
    }
}

fn price_baselines(
    values: Values<'_>,
    compressions: &[Compression],
    settings: Settings,
) -> Result<Vec<u64>, Error> {
    compressions
        .iter()
        .map(|&compression| price(values, compression, settings))
        .collect()
}

fn score_arm(
    values: Values<'_>,
    compressions: &[Compression],
    baselines: &[u64],
    settings: Settings,
    arm: DictionaryArm,
) -> Result<ArmScore, Error> {
    let mut ratio_low = f64::INFINITY;
    let mut ratio_high = f64::NEG_INFINITY;
    for (&compression, &baseline) in compressions.iter().zip(baselines) {
        let candidate = price(values, compression, settings)?;
        let ratio = (baseline as f64 - candidate as f64) / baseline as f64;
        ratio_low = ratio_low.min(ratio);
        ratio_high = ratio_high.max(ratio);
    }
    Ok(ArmScore {
        arm,
        ratio_low,
        ratio_high,
    })
}

fn score_raised(
    values: Values<'_>,
    compressions: &[Compression],
    baselines: &[u64],
    settings: Settings,
    cap: usize,
) -> Result<(ArmScore, bool), Error> {
    let mut ratio_low = f64::INFINITY;
    let mut ratio_high = f64::NEG_INFINITY;
    let mut fell_back = false;
    for (&compression, &baseline) in compressions.iter().zip(baselines) {
        let (candidate, arm_fell_back) = price_chunk(values, compression, settings)?;
        fell_back |= arm_fell_back;
        let ratio = (baseline as f64 - candidate as f64) / baseline as f64;
        ratio_low = ratio_low.min(ratio);
        ratio_high = ratio_high.max(ratio);
    }
    Ok((
        ArmScore {
            arm: DictionaryArm::Raised { cap },
            ratio_low,
            ratio_high,
        },
        fell_back,
    ))
}
