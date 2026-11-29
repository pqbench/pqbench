//! Parquet footer metadata: the parsed footer, dictionary facts, and the
//! projections the folder in [`crate::bytemass`] reads.
//!
//! Everything here reads the serialized Thrift footer and nothing else: no page
//! is decoded, so compressed columns are fine. [`parse_file`] opens a local
//! path, [`parse_tail`] takes the object's byte suffix a storage adapter
//! already fetched, and both hand the metadata to the folder. Page indexes are
//! skipped: a mass read does not need them, and reading them would cost another
//! request per file.

use std::path::Path;

use bytes::Bytes;
use parquet::basic::{ConvertedType, Encoding, LogicalType, PageType, TimeType, TimeUnit};
use parquet::file::metadata::{
    ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataOptions,
    ParquetMetaDataReader,
};
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;

/// Errors from the footer layer.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// A file or stream could not be read.
    Io(std::io::Error),
    /// The parquet library failed.
    Parquet(Box<dyn std::error::Error + Send + Sync>),
    /// A caller argument was invalid.
    Invalid(String),
    /// An encoding was not usable for a column kind.
    Encoding(String),
    /// The input used a form this parser does not accept.
    Unsupported(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Io(_) => write!(f, "parquet i/o failed"),
            Error::Parquet(_) => write!(f, "parquet failed"),
            Error::Invalid(message) | Error::Encoding(message) | Error::Unsupported(message) => {
                write!(f, "{message}")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(error) => Some(error),
            Error::Parquet(error) => Some(error.as_ref()),
            Error::Invalid(_) | Error::Encoding(_) | Error::Unsupported(_) => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Error::Io(error)
    }
}

impl From<parquet::errors::ParquetError> for Error {
    fn from(error: parquet::errors::ParquetError) -> Self {
        Error::Parquet(Box::new(error))
    }
}

/// The metadata options every footer read uses.
///
/// The crate's default folds page encoding statistics into a bitmask, but the
/// data page counts need each page type's count, which only the whole list
/// carries. One option set keeps the local and remote reads identical.
fn metadata_options() -> ParquetMetaDataOptions {
    ParquetMetaDataOptions::new().with_encoding_stats_as_mask(false)
}

/// A metadata reader over a complete footer, with the options above.
fn metadata_reader() -> ParquetMetaDataReader {
    ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Skip)
        .with_metadata_options(Some(metadata_options()))
}

/// An in-memory Parquet file's parsed footer (and optional offset index), with
/// the footer's own length.
pub(crate) fn parse_bytes(bytes: &Bytes) -> Result<(ParquetMetaData, u64), Error> {
    let mut reader = metadata_reader();
    reader.try_parse(bytes)?;
    let footer_bytes = reader.metadata_size().unwrap_or(0) as u64;
    let mut metadata = reader.finish()?;
    // A footer whose offset index cannot be read costs page granularity, not
    // the measurement: keep the parsed footer when the index fails.
    let mut indexed = ParquetMetaDataReader::new_with_metadata(metadata.clone())
        .with_offset_index_policy(PageIndexPolicy::Optional);
    if indexed.read_page_indexes(bytes).is_ok() {
        if let Ok(with_index) = indexed.finish() {
            metadata = with_index;
        }
    }
    Ok((metadata, footer_bytes))
}

/// A local file's parsed footer, with the file's size in bytes and the footer's
/// own length (the serialized metadata and its eight-byte trailer).
///
/// Only the footer is read: no page is decoded, so compressed columns are fine,
/// and a large file is never loaded into memory.
pub(crate) fn parse_file(path: &Path) -> Result<(ParquetMetaData, u64, u64), Error> {
    let file = std::fs::File::open(path)?;
    let size_bytes = file.metadata()?.len();
    let mut reader = metadata_reader();
    reader.try_parse(&file)?;
    let footer_bytes = reader.metadata_size().unwrap_or(0) as u64;
    Ok((reader.finish()?, size_bytes, footer_bytes))
}

/// What a suffix read produced.
pub(crate) enum TailMetadata {
    /// The suffix held the whole footer, with the footer's own length.
    Ready(ParquetMetaData, u64),
    /// The suffix is too short: the object's trailing bytes in this count are
    /// needed.
    NeedMore(u64),
}

/// Parse a footer from the last bytes of an object of `size_bytes`.
///
/// `tail` must be the object's byte suffix and must reach the eight-byte
/// trailer. A footer that does not fit asks for a longer suffix rather than
/// failing, so a caller reads the object's tail once and reads it again only
/// when the footer is larger.
pub(crate) fn parse_tail(tail: Vec<u8>, size_bytes: u64) -> Result<TailMetadata, Error> {
    let mut reader = metadata_reader();
    match reader.try_parse_sized(&Bytes::from(tail), size_bytes) {
        Ok(()) => Ok(TailMetadata::Ready(
            reader.finish()?,
            reader.metadata_size().unwrap_or(0) as u64,
        )),
        Err(parquet::errors::ParquetError::NeedMoreData(needed)) => {
            Ok(TailMetadata::NeedMore(needed as u64))
        }
        Err(error) => Err(Error::from(error)),
    }
}

/// What a column chunk's footer records about its dictionary encoding.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ChunkDictionary {
    /// The chunk is dictionary-encoded: a dictionary page offset, dictionary
    /// data pages, or a dictionary encoding in the chunk's encoding set.
    pub(crate) present: bool,
    /// Bytes from the dictionary page offset to the first data page.
    pub(crate) page_size: Option<u64>,
    /// The chunk's data pages include PLAIN beside a dictionary encoding, so
    /// its writer fell back to PLAIN. `None` when the footer records no page
    /// encoding stats.
    pub(crate) fell_back: Option<bool>,
}

/// The data pages a chunk's footer counts, split by how they encode values.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DataPageCounts {
    pub(crate) plain_data_page_count: u64,
    pub(crate) dictionary_data_page_count: u64,
}

/// What a chunk's footer says about its dictionary, in one place.
///
/// A positive dictionary page offset is the direct answer, but `parquet-mr`
/// 1.8.3 omits that field even when the chunk wrote a dictionary page and its
/// data pages use it. The footer still records the dictionary two other ways —
/// a dictionary-encoded data page count and a `PLAIN_DICTIONARY`/
/// `RLE_DICTIONARY` entry in the chunk's encoding set — and either one marks
/// the chunk. The same page counts tell a falling-back writer from one that
/// stayed dictionary-encoded.
pub(crate) fn chunk_dictionary(meta: &ColumnChunkMetaData) -> ChunkDictionary {
    let dictionary_page_offset = meta.dictionary_page_offset().filter(|offset| *offset > 0);
    let data_page_offset = meta.data_page_offset();
    let counts = data_page_counts(meta);
    let encodings: Vec<Encoding> = meta.encodings().collect();
    ChunkDictionary {
        present: dictionary_page_offset.is_some()
            || counts.is_some_and(|counts| counts.dictionary_data_page_count > 0)
            || encodings.iter().any(|encoding| {
                matches!(
                    encoding,
                    Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY
                )
            }),
        page_size: dictionary_page_offset
            .filter(|offset| data_page_offset > *offset)
            .and_then(|offset| u64::try_from(data_page_offset - offset).ok()),
        fell_back: counts.map(|counts| {
            counts.plain_data_page_count > 0 && counts.dictionary_data_page_count > 0
        }),
    }
}

/// The chunk's data pages by encoding, when the footer counts its pages.
///
/// Dictionary pages count as neither: they carry the dictionary, not values.
pub(crate) fn data_page_counts(meta: &ColumnChunkMetaData) -> Option<DataPageCounts> {
    let stats = meta.page_encoding_stats()?;
    let mut counts = DataPageCounts::default();
    for stat in stats {
        if !matches!(stat.page_type, PageType::DATA_PAGE | PageType::DATA_PAGE_V2) {
            continue;
        }
        let count = u64::try_from(stat.count).unwrap_or(0);
        match stat.encoding {
            Encoding::PLAIN => counts.plain_data_page_count += count,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                counts.dictionary_data_page_count += count;
            }
            _ => {}
        }
    }
    Some(counts)
}

/// The encodings the chunk's data pages use, in the footer's order, when the
/// footer counts its pages.
pub(crate) fn data_page_encodings(meta: &ColumnChunkMetaData) -> Option<Vec<String>> {
    let stats = meta.page_encoding_stats()?;
    let mut encodings: Vec<String> = Vec::new();
    for stat in stats {
        if !matches!(stat.page_type, PageType::DATA_PAGE | PageType::DATA_PAGE_V2) {
            continue;
        }
        let encoding = stat.encoding.to_string();
        if !encodings.contains(&encoding) {
            encodings.push(encoding);
        }
    }
    (!encodings.is_empty()).then_some(encodings)
}

/// The leaf column's logical type, as the Parquet spec spells it, falling back
/// to the legacy converted type a pre-2.4.0 writer recorded instead.
pub(crate) fn logical_type_text(descriptor: &ColumnDescriptor) -> Option<String> {
    if let Some(logical) = descriptor.logical_type_ref() {
        return Some(logical_type_name(logical));
    }
    let converted = descriptor.converted_type();
    (converted != ConvertedType::NONE).then(|| converted.to_string())
}

/// `STRING`, `DECIMAL(10,2)`, `TIMESTAMP(MICROS,UTC)`, …, as the spec names them.
fn logical_type_name(logical: &LogicalType) -> String {
    match logical {
        LogicalType::Decimal(decimal) => {
            format!("DECIMAL({},{})", decimal.precision, decimal.scale)
        }
        LogicalType::Time(time) => format!("TIME({})", time_text(time)),
        LogicalType::Timestamp(timestamp) => format!("TIMESTAMP({})", time_text(timestamp)),
        LogicalType::Integer(integer) => {
            format!("INT({},{})", integer.bit_width, integer.is_signed)
        }
        LogicalType::_Unknown { field_id } => format!("UNKNOWN({field_id})"),
        LogicalType::Variant(_) => "VARIANT".to_string(),
        LogicalType::Geometry(_) => "GEOMETRY".to_string(),
        LogicalType::Geography(_) => "GEOGRAPHY".to_string(),
        // Every remaining logical type is a marker with no payload, and the
        // spec's name for it is its own name in upper case (`String` is
        // `STRING`, `Float16` is `FLOAT16`).
        marker => format!("{marker:?}").to_ascii_uppercase(),
    }
}

/// The time unit, and whether the value is adjusted to UTC.
fn time_text(time: &TimeType) -> String {
    let zone = if time.is_adjusted_to_u_t_c {
        "UTC"
    } else {
        "LOCAL"
    };
    format!("{},{zone}", time_unit_text(time.unit))
}

/// The time unit's name as the spec spells it.
fn time_unit_text(unit: TimeUnit) -> &'static str {
    match unit {
        TimeUnit::MILLIS => "MILLIS",
        TimeUnit::MICROS => "MICROS",
        TimeUnit::NANOS => "NANOS",
    }
}

/// The statistics' lower (`min`) or upper bound as text, when it is one.
pub(crate) fn stat_text(stats: &Statistics, min: bool) -> Option<String> {
    match stats {
        Statistics::Boolean(value) => pick(value, min).map(ToString::to_string),
        Statistics::Int32(value) => pick(value, min).map(ToString::to_string),
        Statistics::Int64(value) => pick(value, min).map(ToString::to_string),
        Statistics::Float(value) => pick(value, min).map(ToString::to_string),
        Statistics::Double(value) => pick(value, min).map(ToString::to_string),
        Statistics::ByteArray(value) => pick(value, min).and_then(|value| bytes_text(value.data())),
        Statistics::FixedLenByteArray(value) => {
            pick(value, min).and_then(|value| bytes_text(value.data()))
        }
        Statistics::Int96(_) => None,
    }
}

fn pick<T>(stats: &parquet::file::statistics::ValueStatistics<T>, min: bool) -> Option<&T> {
    if min {
        stats.min_opt()
    } else {
        stats.max_opt()
    }
}

fn bytes_text(value: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(value).ok()?;
    text.chars()
        .all(|ch| !ch.is_control())
        .then(|| text.to_string())
}
