//! `stats-truncated`: footer `min_value` and `max_value` bounds longer than the
//! 64-byte truncation length, priced by arithmetic on the footer's own bytes.
//!
//! A Parquet footer repeats a chunk's `min_value` and `max_value` so a reader
//! can prune without opening a page. A writer that truncates its statistics at
//! 64 bytes bounds one chunk's bounds; a writer that does not stores the widest
//! value it saw, and a file of long strings carries them in every row group.
//! The bytes are the footer's own, so the saving needs no re-encode: it is the
//! sum of the bytes past the truncation length on both bounds.

use super::control::{Choice, Measurement};
use super::{ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const STATS_TRUNCATED_RULE: &str = "stats-truncated";

/// The smallest footer win worth a suggestion: a bound a few bytes past the
/// truncation length is not worth rewriting a file for.
const MIN_SAVING_BYTES: u64 = 64;

/// The finding this column earns when its chunk records `min_value` and
/// `max_value` bytes past the truncation length.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if !matches!(sample.physical(), "BYTE_ARRAY" | "FIXED_LEN_BYTE_ARRAY") {
        return None;
    }
    let excess = sample.stats_excess_bytes;
    if excess < MIN_SAVING_BYTES || sample.chunk_compressed_bytes == 0 {
        return None;
    }
    let ratio = excess as f64 / sample.chunk_compressed_bytes as f64;
    Some(Finding {
        message: format!(
            "footer min/max hold {excess} bytes above the 64-byte truncation length, \
             {ratio:.2}% of the sample chunk's {} bytes",
            sample.chunk_compressed_bytes
        ),
        measure,
        detail: Detail::Plain,
    })
}

/// parquet-rs truncates one column's statistics; Spark and Iceberg truncate
/// the file's. pyarrow, DuckDB, and Delta have no truncation length.
pub(super) fn scope(target: Target, _choice: Choice) -> Option<Scope> {
    match target {
        Target::ParquetRs => Some(Scope::Column),
        Target::Spark | Target::Iceberg => Some(Scope::File),
        Target::Pyarrow | Target::Delta | Target::Duckdb => None,
    }
}

/// The target's statistics-truncation setting, when it has one.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let leaf = entries.first()?.leaf;
    Some(match target {
        Target::Spark => "spark.hadoop.parquet.statistics.truncate.length=64".to_string(),
        Target::ParquetRs => format!("set_column_statistics_truncate_length({leaf:?}, Some(64))"),
        Target::Iceberg => "write.metadata.metrics.default='truncate(64)'".to_string(),
        Target::Pyarrow | Target::Delta | Target::Duckdb => return None,
    })
}

/// The saving, from the footer's own recorded bounds: the bytes past the
/// truncation length against the sample chunk's compressed bytes.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let excess = sample.stats_excess_bytes;
    let chunk_bytes = sample.chunk_compressed_bytes;
    if excess == 0 || chunk_bytes == 0 {
        return Ok(None);
    }
    let ratio = excess as f64 / chunk_bytes as f64;
    Ok(Some(
        Measurement::new(ratio, ratio, "the footer's recorded bounds").exact(excess),
    ))
}
