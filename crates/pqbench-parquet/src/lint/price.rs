//! `price`: encode one column's row group in memory and return its compressed
//! bytes.

use std::sync::Arc;

use parquet::basic::{Compression, Encoding, Repetition, Type as PhysicalType};
use parquet::data_type::{
    ByteArray, ByteArrayType, DataType, DoubleType, FixedLenByteArray, FixedLenByteArrayType,
    FloatType, Int32Type, Int64Type,
};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::file::writer::{SerializedColumnWriter, SerializedFileWriter};
use parquet::schema::types::{ColumnPath, Type};

use crate::footer::Error as ParquetError;

use super::Error;

/// The values one arm writes, in the physical shape it writes them as.
///
/// Every physical type a rule re-encodes has an arm, so a numeric, float, or
/// fixed-length column goes through the same controlled pair as a byte column.
#[derive(Clone, Copy)]
pub(super) enum Values<'a> {
    /// Variable-length `BYTE_ARRAY`: a 4-byte length prefix per value.
    Bytes(&'a [Option<ByteArray>]),
    /// `FIXED_LEN_BYTE_ARRAY` of this many bytes: no length prefix.
    FixedLen(i32, &'a [Option<ByteArray>]),
    /// `INT32` values.
    Int32(&'a [Option<i32>]),
    /// `INT64` values.
    Int64(&'a [Option<i64>]),
    /// `FLOAT` values.
    Float(&'a [Option<f32>]),
    /// `DOUBLE` values.
    Double(&'a [Option<f64>]),
}

impl Values<'_> {
    /// The cells the arm writes, nulls included.
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Bytes(cells) | Self::FixedLen(_, cells) => cells.len(),
            Self::Int32(cells) => cells.len(),
            Self::Int64(cells) => cells.len(),
            Self::Float(cells) => cells.len(),
            Self::Double(cells) => cells.len(),
        }
    }

    /// The arm's schema: one optional column of the arm's physical type.
    fn field(&self) -> Result<Arc<Type>, ParquetError> {
        let (physical, length) = match self {
            Self::Bytes(_) => (PhysicalType::BYTE_ARRAY, None),
            Self::FixedLen(bytes, _) => (PhysicalType::FIXED_LEN_BYTE_ARRAY, Some(*bytes)),
            Self::Int32(_) => (PhysicalType::INT32, None),
            Self::Int64(_) => (PhysicalType::INT64, None),
            Self::Float(_) => (PhysicalType::FLOAT, None),
            Self::Double(_) => (PhysicalType::DOUBLE, None),
        };
        let mut builder =
            Type::primitive_type_builder("value", physical).with_repetition(Repetition::OPTIONAL);
        if let Some(length) = length {
            builder = builder.with_length(length);
        }
        Ok(Arc::new(builder.build()?))
    }

    /// One definition level per cell: 1 for a value, 0 for a null.
    fn definition_levels(&self) -> Vec<i16> {
        let is_null = |present: bool| if present { 1 } else { 0 };
        match self {
            Self::Bytes(cells) | Self::FixedLen(_, cells) => {
                cells.iter().map(|cell| is_null(cell.is_some())).collect()
            }
            Self::Int32(cells) => cells.iter().map(|cell| is_null(cell.is_some())).collect(),
            Self::Int64(cells) => cells.iter().map(|cell| is_null(cell.is_some())).collect(),
            Self::Float(cells) => cells.iter().map(|cell| is_null(cell.is_some())).collect(),
            Self::Double(cells) => cells.iter().map(|cell| is_null(cell.is_some())).collect(),
        }
    }
}

/// One arm's writer settings: everything [`price`] passes to the writer.
#[derive(Clone, Copy)]
pub(super) struct Settings {
    pub(super) dictionary: bool,
    /// `None` keeps parquet-rs's own dictionary page size limit.
    pub(super) dictionary_page_size_limit: Option<usize>,
    /// `None` keeps parquet-rs's own data page size limit.
    pub(super) data_page_size_limit: Option<usize>,
    pub(super) encoding: Option<Encoding>,
    /// The page version the arm writes. A dictionary on a
    /// `FIXED_LEN_BYTE_ARRAY` leaf exists only in the 2.0 page version, so both
    /// arms of such a pair write v2 pages and the comparison stays like for
    /// like.
    pub(super) version: WriterVersion,
}

impl Settings {
    /// A rewrite arm: no dictionary, the given `encoding`, and the 1.0 page
    /// version.
    pub(super) fn candidate(encoding: Option<Encoding>) -> Self {
        Self {
            dictionary: false,
            dictionary_page_size_limit: None,
            data_page_size_limit: None,
            encoding,
            version: WriterVersion::PARQUET_1_0,
        }
    }
}

/// Encode `values` as one row group of a single optional column and return its
/// compressed bytes.
pub(super) fn price(
    values: Values<'_>,
    compression: Compression,
    settings: Settings,
) -> Result<u64, Error> {
    price_chunk(values, compression, settings).map(|(bytes, _)| bytes)
}

/// Encode `values` as one row group of a single optional column and return its
/// compressed bytes together with whether the chunk fell back from a dictionary
/// page to `PLAIN` data pages.
pub(super) fn price_chunk(
    values: Values<'_>,
    compression: Compression,
    settings: Settings,
) -> Result<(u64, bool), Error> {
    if values.len() == 0 {
        return Ok((0, false));
    }
    let levels = values.definition_levels();
    let schema = Arc::new(
        Type::group_type_builder("schema")
            .with_fields(vec![values.field()?])
            .build()?,
    );
    let properties = writer_properties(compression, settings);

    let mut out = Vec::with_capacity(values.len());
    let mut writer = SerializedFileWriter::new(&mut out, schema, properties)?;
    let mut group = writer.next_row_group()?;
    let mut column = group
        .next_column()?
        .ok_or_else(|| ParquetError::Invalid("writer ran out of columns".into()))?;
    write_values(&mut column, values, &levels)?;
    column.close()?;
    group.close()?;
    let meta = writer.close()?;
    let bytes = meta
        .row_groups()
        .iter()
        .map(|group| u64::try_from(group.column(0).compressed_size()).unwrap_or(0))
        .sum();
    let fell_back = meta
        .row_groups()
        .first()
        .and_then(|group| crate::footer::chunk_dictionary(group.column(0)).fell_back)
        .unwrap_or(false);
    Ok((bytes, fell_back))
}

/// Writer properties for one controlled pricing arm, with statistics disabled
/// since only the encoded chunk size is measured.
fn writer_properties(compression: Compression, settings: Settings) -> Arc<WriterProperties> {
    let mut builder = WriterProperties::builder()
        .set_compression(compression)
        .set_writer_version(settings.version)
        .set_dictionary_enabled(settings.dictionary)
        .set_statistics_enabled(EnabledStatistics::None);
    if let Some(limit) = settings.dictionary_page_size_limit {
        builder = builder.set_dictionary_page_size_limit(limit);
    }
    if let Some(limit) = settings.data_page_size_limit {
        builder = builder.set_data_page_size_limit(limit);
    }
    if let Some(encoding) = settings.encoding {
        builder = builder.set_column_encoding(ColumnPath::from("value"), encoding);
    }
    Arc::new(builder.build())
}

/// Write all present values and definition levels of `values` into `column`.
fn write_values(
    column: &mut SerializedColumnWriter<'_>,
    values: Values<'_>,
    levels: &[i16],
) -> Result<(), ParquetError> {
    match values {
        Values::Bytes(cells) => {
            let present: Vec<ByteArray> = cells.iter().flatten().cloned().collect();
            write_batch::<ByteArrayType>(column, &present, levels)
        }
        Values::FixedLen(_, cells) => {
            let present: Vec<FixedLenByteArray> = cells
                .iter()
                .flatten()
                .map(|bytes| FixedLenByteArray::from(bytes.clone()))
                .collect();
            write_batch::<FixedLenByteArrayType>(column, &present, levels)
        }
        Values::Int32(cells) => {
            let present: Vec<i32> = cells.iter().flatten().copied().collect();
            write_batch::<Int32Type>(column, &present, levels)
        }
        Values::Int64(cells) => {
            let present: Vec<i64> = cells.iter().flatten().copied().collect();
            write_batch::<Int64Type>(column, &present, levels)
        }
        Values::Float(cells) => {
            let present: Vec<f32> = cells.iter().flatten().copied().collect();
            write_batch::<FloatType>(column, &present, levels)
        }
        Values::Double(cells) => {
            let present: Vec<f64> = cells.iter().flatten().copied().collect();
            write_batch::<DoubleType>(column, &present, levels)
        }
    }
}

/// Write one batch of a column's values beside their definition levels.
fn write_batch<T: DataType>(
    column: &mut SerializedColumnWriter<'_>,
    values: &[T::T],
    levels: &[i16],
) -> Result<(), ParquetError> {
    column
        .typed::<T>()
        .write_batch(values, Some(levels), None)?;
    Ok(())
}
