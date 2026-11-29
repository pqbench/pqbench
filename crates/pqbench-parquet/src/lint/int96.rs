//! `int96-timestamp`: the deprecated INT96 timestamp, priced as a 12-byte
//! `FIXED_LEN_BYTE_ARRAY` against a microsecond `INT64`.

use parquet::basic::Encoding;
use parquet::column::reader::ColumnReader;
use parquet::data_type::{ByteArray, Int96};
use parquet::file::properties::WriterVersion;

use super::control::{self, Choice, Measurement};
use super::price::{price, Settings, Values};
use super::{ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const INT96_TIMESTAMP_RULE: &str = "int96-timestamp";

/// An INT96 timestamp's physical width: eight nanoseconds bytes plus the
/// four-byte Julian day.
const INT96_BYTES: i32 = 12;

/// The Julian day of the Unix epoch.
const EPOCH_JULIAN_DAY: i64 = 2_440_588;

/// Microseconds in a day.
const MICROSECONDS_PER_DAY: i64 = 86_400_000_000;

/// One timestamp in both shapes: its 12 physical bytes and its microseconds
/// since the Unix epoch.
type TimestampCells = (Vec<Option<ByteArray>>, Vec<Option<i64>>);

/// The finding this column earns when its leaf is an INT96 timestamp. Nothing
/// is decoded: the footer's physical type is the whole check.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    if sample.column.physical_data_type.as_deref() != Some("INT96") {
        return None;
    }
    Some(Finding {
        message: format!("an INT96 timestamp at {:.2} B/value", sample.text_bpv),
        measure,
        detail: Detail::Plain,
    })
}

/// Spark, Delta, and pyarrow write every timestamp as `INT64` with a writer
/// setting; the others change the one column's type.
pub(super) fn scope(target: Target, _choice: Choice) -> Option<Scope> {
    match target {
        Target::Spark | Target::Delta | Target::Pyarrow => Some(Scope::File),
        Target::Iceberg | Target::ParquetRs | Target::Duckdb => Some(Scope::Column),
    }
}

/// The target's setting for microsecond timestamps, when it has one.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let leaf = entries.first()?.leaf;
    Some(match target {
        Target::Spark | Target::Delta => {
            "spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS".to_string()
        }
        Target::Pyarrow => "use_deprecated_int96_timestamps=False".to_string(),
        Target::ParquetRs => {
            format!("write {leaf:?} as INT64 with LogicalType::Timestamp")
        }
        Target::Iceberg => format!("ALTER TABLE <table> ALTER COLUMN {leaf} TYPE timestamptz"),
        Target::Duckdb => format!("CAST({leaf} AS TIMESTAMPTZ)"),
    })
}

/// Decode the sample chunk's INT96 values and price them as microsecond
/// `INT64` against the source's own `FIXED_LEN_BYTE_ARRAY(12)` encoding, at the
/// file's codec and level.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    let Some((int96_cells, micros_cells)) = decode(sample)? else {
        return Ok(None);
    };
    measure_priced(&int96_cells, &micros_cells, sample)
}

/// Price the two physical shapes over the same timestamps.
fn measure_priced(
    int96_cells: &[Option<ByteArray>],
    micros_cells: &[Option<i64>],
    sample: &ColumnSample<'_>,
) -> Result<Option<Measurement>, Error> {
    // The source is a `FIXED_LEN_BYTE_ARRAY(12)` leaf. A dictionary on one
    // exists only under the 2.0 page version, so both arms write v2 pages when
    // the source had a dictionary, and the pair stays like for like.
    let version = if sample.chunk_has_dictionary {
        WriterVersion::PARQUET_2_0
    } else {
        WriterVersion::PARQUET_1_0
    };
    let encoding = match (control::source_encoding(sample.mass), version) {
        (None, WriterVersion::PARQUET_2_0) => Some(Encoding::PLAIN),
        (recorded, _) => recorded,
    };
    let baseline = Settings {
        version,
        ..sample.source_settings(encoding)
    };
    control::measure_arms(sample, |compression| {
        let baseline_bytes = price(
            Values::FixedLen(INT96_BYTES, int96_cells),
            compression,
            baseline,
        )?;
        let mut candidate_bytes = u64::MAX;
        for encoding in [Encoding::PLAIN, Encoding::DELTA_BINARY_PACKED] {
            let bytes = price(
                Values::Int64(micros_cells),
                compression,
                Settings::candidate(Some(encoding)),
            )?;
            candidate_bytes = candidate_bytes.min(bytes);
        }
        Ok(Some((baseline_bytes, candidate_bytes)))
    })
}

/// Decode the sample chunk into its 12-byte INT96 values and their
/// microseconds since the Unix epoch. `None` when the chunk is not INT96.
fn decode(sample: &ColumnSample<'_>) -> Result<Option<TimestampCells>, Error> {
    let Some(ColumnReader::Int96ColumnReader(mut reader)) = sample.column_reader()? else {
        return Ok(None);
    };
    let max_def = sample.column.max_definition_level.unwrap_or(0) as i16;
    let rows = usize::try_from(sample.coverage().row_count).unwrap_or(0);
    let mut int96_cells = Vec::with_capacity(rows);
    let mut micros_cells = Vec::with_capacity(rows);
    let mut remaining = rows;
    let mut values = Vec::new();
    let mut def_levels = Vec::new();
    while remaining > 0 {
        let batch = remaining.min(1024);
        values.clear();
        def_levels.clear();
        let (_, _, levels) = reader.read_records(
            batch,
            (max_def > 0).then_some(&mut def_levels),
            None,
            &mut values,
        )?;
        let consumed = if max_def > 0 { levels } else { values.len() };
        if consumed == 0 {
            break;
        }
        if max_def == 0 {
            for value in &values {
                push_cells(&mut int96_cells, &mut micros_cells, value);
            }
        } else {
            let mut at = 0;
            for &def in &def_levels[..levels] {
                if def == max_def {
                    push_cells(&mut int96_cells, &mut micros_cells, &values[at]);
                    at += 1;
                } else {
                    int96_cells.push(None);
                    micros_cells.push(None);
                }
            }
        }
        remaining = remaining.saturating_sub(consumed);
    }
    Ok(Some((int96_cells, micros_cells)))
}

/// Push one decoded timestamp in both shapes.
fn push_cells(
    int96_cells: &mut Vec<Option<ByteArray>>,
    micros_cells: &mut Vec<Option<i64>>,
    value: &Int96,
) {
    int96_cells.push(Some(int96_bytes(value)));
    micros_cells.push(Some(micros(value)));
}

/// A timestamp's 12 physical bytes: the three little-endian words.
fn int96_bytes(value: &Int96) -> ByteArray {
    let mut bytes = [0_u8; INT96_BYTES as usize];
    for (at, word) in value.data().iter().enumerate() {
        bytes[at * 4..at * 4 + 4].copy_from_slice(&word.to_le_bytes());
    }
    ByteArray::from(bytes.to_vec())
}

/// The timestamp as microseconds since the Unix epoch: the Julian day's offset
/// from the epoch times a day's microseconds, plus the nanoseconds' microseconds.
fn micros(value: &Int96) -> i64 {
    let data = value.data();
    let nanos = ((data[1] as i64) << 32) + data[0] as i64;
    (data[2] as i64 - EPOCH_JULIAN_DAY)
        .wrapping_mul(MICROSECONDS_PER_DAY)
        .wrapping_add(nanos / 1_000)
}
