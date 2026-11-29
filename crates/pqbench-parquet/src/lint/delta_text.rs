//! `delta-text-encoding`: nearly-unique text written without a dictionary,
//! priced against the source's own encoding with both Delta encodings and the
//! smaller one kept.

use parquet::basic::Encoding;

use super::control::{self, Arm, Choice, Measurement};
use super::price::Settings;
use super::{py_string, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const DELTA_TEXT_ENCODING_RULE: &str = "delta-text-encoding";

/// Text is nearly unique when at least this fraction of the sampled non-null
/// values are distinct within the chunk.
const UNIQUE_FRACTION: f64 = 0.5;

/// The two Delta encodings a text column is priced as. `DELTA_BYTE_ARRAY` also
/// codes the shared prefix each value has with its predecessor, which pays on
/// sorted or dotted text; `DELTA_LENGTH_BYTE_ARRAY` stores each value's length
/// alone, which pays when neighbours share nothing.
const CANDIDATES: [Encoding; 2] = [
    Encoding::DELTA_LENGTH_BYTE_ARRAY,
    Encoding::DELTA_BYTE_ARRAY,
];

/// The finding this column earns when its chunk has no dictionary, its values
/// are nearly unique, and its data pages are not already `DELTA_BYTE_ARRAY`
/// encoded (the encoding that already captures shared prefixes).
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if !sample.byte_array() || sample.chunk_has_dictionary {
        return None;
    }
    if control::records(sample.mass, Encoding::DELTA_BYTE_ARRAY) {
        return None;
    }
    if sample.distinct_fraction() < UNIQUE_FRACTION {
        return None;
    }
    Some(Finding {
        message: format!(
            "nearly-unique text at {:.2} B/value without a dictionary",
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

/// The target's setting for a Delta text encoding, when it has one.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let leaf = entries.first()?.leaf;
    Some(match target {
        Target::Pyarrow => format!(
            "use_dictionary=False with column_encoding={{{}: 'DELTA_BYTE_ARRAY'}} \
             (or 'DELTA_LENGTH_BYTE_ARRAY')",
            py_string(leaf)
        ),
        Target::ParquetRs => format!(
            "set_column_encoding({leaf:?}, Encoding::DELTA_BYTE_ARRAY) (or \
             Encoding::DELTA_LENGTH_BYTE_ARRAY)"
        ),
        Target::Spark => "spark.hadoop.parquet.writer.version=PARQUET_2_0".to_string(),
        Target::Delta => "parquet.writer.version=PARQUET_2_0".to_string(),
        Target::Iceberg => "write.parquet.page-version=v2".to_string(),
        Target::Duckdb => "parquet_version='V2'".to_string(),
    })
}

/// Price both Delta encodings against the source's own encoding and dictionary
/// setting, both written at the file's codec and level, and keep the smaller.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let Some(values) = sample.values() else {
        return Ok(None);
    };
    let baseline = Arm {
        values,
        settings: Settings {
            dictionary: false,
            ..sample.source_settings(control::source_encoding(sample.mass))
        },
    };
    let candidates: Vec<Arm<'_>> = CANDIDATES
        .into_iter()
        .map(|encoding| Arm {
            values,
            settings: Settings::candidate(Some(encoding)),
        })
        .collect();
    control::measure_arms(sample, |compression| {
        let baseline_bytes = super::price::price(baseline.values, compression, baseline.settings)?;
        let mut candidate_bytes = u64::MAX;
        for candidate in &candidates {
            let bytes = super::price::price(candidate.values, compression, candidate.settings)?;
            candidate_bytes = candidate_bytes.min(bytes);
        }
        Ok(Some((baseline_bytes, candidate_bytes)))
    })
}
