//! Parquet footer metadata: byte masses, dictionary facts, and the sans-IO
//! decoder a local file or a remote range read feeds.
//!
//! Everything here reads the serialized Thrift footer and nothing else: no page
//! is decoded, so compressed columns are fine. [`read_file_masses`] opens a
//! local path, [`read_footer_masses`] takes bytes a storage adapter already
//! fetched, and [`FooterDecoder`] lets either one drive the same
//! `ParquetMetaDataPushDecoder` loop.

use std::io::{Read, Seek};
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::{
    Compression, ConvertedType, Encoding, LogicalType, PageType, TimeType, TimeUnit,
};
use parquet::file::metadata::{
    ColumnChunkMetaData, FooterTail, PageIndexPolicy, ParquetMetaData, ParquetMetaDataOptions,
    ParquetMetaDataPushDecoder, ParquetMetaDataReader,
};
use parquet::file::serialized_reader::{ReadOptions, ReadOptionsBuilder};
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;
use parquet::DecodeResult;

/// The eight-byte trailer that ends every Parquet file.
const FOOTER_TRAILER_BYTES: u64 = 8;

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

/// A metadata reader over a complete footer.
fn footer_reader() -> ParquetMetaDataReader {
    ParquetMetaDataReader::new().with_metadata_options(Some(metadata_options()))
}

/// Read options for a file reader, with the same metadata decode as the footer
/// reads above.
pub(crate) fn read_options() -> ReadOptions {
    let options = metadata_options();
    ReadOptionsBuilder::new()
        .with_encoding_stats_as_mask(options.encoding_stats_as_mask())
        .build()
}

/// One column chunk's byte mass, read from parquet metadata (no page decoding).
#[derive(Debug, Clone, Default)]
pub struct ColumnMass {
    /// Column path in schema form, e.g. `content` or `a.b`.
    pub column: String,
    /// The leaf column's physical type.
    pub physical_data_type: String,
    /// The leaf column's logical type, as the Parquet spec names it (`STRING`,
    /// `DECIMAL(10,2)`, `TIMESTAMP(MICROS,UTC)`, …), when the footer records
    /// one.
    pub logical_type: Option<String>,
    /// The leaf column's maximum definition level.
    pub max_definition_level: u16,
    /// The leaf column's maximum repetition level.
    pub max_repetition_level: u16,
    /// On-disk (compressed) bytes for this column chunk.
    pub compressed_bytes: u64,
    /// Encoded bytes before compression (including page headers).
    pub uncompressed_bytes: u64,
    /// Compression codec recorded in the column chunk metadata.
    pub codec: String,
    /// Encodings listed on the column chunk.
    pub encodings: Vec<String>,
    /// Encodings used by the chunk's data pages, when the writer recorded them.
    pub data_encodings: Option<Vec<String>>,
    /// Values in this chunk (including nulls).
    // aipnaming: allow(aip-141/count-suffix)
    pub num_values: u64,
    /// The chunk is dictionary-encoded: a dictionary page offset, dictionary
    /// data pages, or a dictionary encoding in the chunk's encoding set.
    pub dictionary: bool,
    /// Bytes from the dictionary page offset to the first data page, when the
    /// footer records an offset that locates the page.
    pub dictionary_bytes: Option<u64>,
    /// Data pages the footer counts as `PLAIN`-encoded, when it counts pages.
    pub plain_data_page_count: Option<u64>,
    /// Data pages the footer counts as dictionary-encoded, when it counts pages.
    pub dictionary_data_page_count: Option<u64>,
    /// Every chunk carries a page index (a column index and an offset index).
    pub page_index: bool,
    /// Variable-length value bytes before encoding, when the writer recorded them.
    pub unencoded_bytes: Option<u64>,
    /// Footer `null_count`, when statistics exist.
    pub null_count: Option<u64>,
    /// Footer `distinct_count`, when statistics exist.
    pub distinct_count: Option<u64>,
    /// Footer min, when statistics exist.
    // aipnaming: allow(aip-145/ranges)
    pub min_value: Option<String>,
    /// Footer max, when statistics exist.
    // aipnaming: allow(aip-145/ranges)
    pub max_value: Option<String>,
}

/// A file's byte masses, read purely from metadata: one entry per column chunk,
/// in file order. A consumer that wants one entry per column folds them.
#[derive(Debug, Clone, Default)]
pub struct FileMass {
    /// The file's size in bytes.
    pub size_bytes: u64,
    /// The serialized Thrift footer and its eight-byte trailer, in bytes: the
    /// metadata every column of the file pays for.
    pub footer_bytes: u64,
    /// The file's bytes outside every column chunk: the footer, the page
    /// indexes, bloom filters, key-value metadata (an `ARROW:schema`, say), and
    /// any other object bytes no chunk accounts for.
    pub unaccounted_bytes: u64,
    /// The writer the footer names (`created_by`), when it names one.
    pub writer: Option<String>,
    /// Number of rows in the file.
    pub row_count: u64,
    /// Number of row groups.
    pub row_group_count: usize,
    /// One entry per column chunk (per row group), in file order.
    pub columns: Vec<ColumnMass>,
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
fn data_page_encodings(meta: &ColumnChunkMetaData) -> Option<Vec<String>> {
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

/// Read byte masses from a complete Parquet footer.
///
/// `footer` must contain the serialized Thrift metadata followed by the
/// eight-byte Parquet footer trailer, and `size_bytes` the object's size, so
/// the record prices the metadata (the footer's own bytes) and every byte no
/// column chunk accounts for. Storage adapters that fetch only the end of a
/// Parquet object use this.
///
/// # Errors
/// Returns [`Error`] if `footer` is not a valid Parquet footer.
pub fn read_footer_masses(footer: &[u8], size_bytes: u64) -> Result<FileMass, Error> {
    let footer_bytes = footer_tail(footer)?.metadata_length() as u64 + FOOTER_TRAILER_BYTES;
    let metadata = footer_reader().parse_and_finish(&Bytes::copy_from_slice(footer))?;
    Ok(create_masses(&metadata, size_bytes, footer_bytes))
}

/// Read byte masses from a local file.
///
/// Only the footer is read: no page is decoded, so compressed columns are fine,
/// and large files aren't loaded into memory.
///
/// # Errors
/// Returns [`Error`] if `path` is not a readable parquet file.
pub fn read_file_masses(path: &Path) -> Result<FileMass, Error> {
    let mut file = std::fs::File::open(path).map_err(Error::Io)?;
    let size_bytes = file.metadata().map_err(Error::Io)?.len();
    let mut decoder = FooterDecoder::try_new(size_bytes)?;
    loop {
        match decoder.try_decode()? {
            FooterStep::NeedsData(ranges) => {
                let mut buffers = Vec::with_capacity(ranges.len());
                for range in &ranges {
                    buffers.push(read_range(&mut file, range)?);
                }
                decoder.push_ranges(ranges, buffers)?;
            }
            FooterStep::Mass(mass) => return Ok(mass),
        }
    }
}

/// The eight-byte trailer at the end of `footer`.
fn footer_tail(footer: &[u8]) -> Result<FooterTail, Error> {
    let start = footer
        .len()
        .checked_sub(FOOTER_TRAILER_BYTES as usize)
        .ok_or_else(|| Error::Invalid("a Parquet footer needs an eight-byte trailer".into()))?;
    Ok(FooterTail::try_from(&footer[start..])?)
}

/// Read one range of a local file into a fresh buffer.
fn read_range(file: &mut std::fs::File, range: &Range<u64>) -> Result<Vec<u8>, Error> {
    let length = usize::try_from(range.end.saturating_sub(range.start))
        .map_err(|_| Error::Invalid("a footer range is too large for this machine".into()))?;
    file.seek(std::io::SeekFrom::Start(range.start))
        .map_err(Error::Io)?;
    let mut bytes = vec![0; length];
    file.read_exact(&mut bytes).map_err(Error::Io)?;
    Ok(bytes)
}

/// What a sans-IO footer decode produced.
#[derive(Debug)]
pub enum FooterStep {
    /// The decoder needs these byte ranges before it can go on.
    NeedsData(Vec<Range<u64>>),
    /// The footer was decoded: the file's masses.
    Mass(FileMass),
}

/// A sans-IO footer decoder over `ParquetMetaDataPushDecoder`.
///
/// The caller pushes the bytes it already has (a tail window, a range GET) and
/// answers [`FooterStep::NeedsData`] until the decoder returns
/// [`FooterStep::Mass`]. Page indexes are skipped: a mass read does not need
/// them, and reading them would cost another request per file.
pub struct FooterDecoder {
    decoder: ParquetMetaDataPushDecoder,
    size_bytes: u64,
    footer_bytes: Option<u64>,
}

impl FooterDecoder {
    /// A decoder for an object of `size_bytes`.
    ///
    /// # Errors
    /// Returns [`Error`] when the object is too small to hold a footer.
    pub fn try_new(size_bytes: u64) -> Result<Self, Error> {
        let decoder = ParquetMetaDataPushDecoder::try_new(size_bytes)?
            .with_page_index_policy(PageIndexPolicy::Skip)
            .with_metadata_options(Some(Arc::new(metadata_options())));
        Ok(Self {
            decoder,
            size_bytes,
            footer_bytes: None,
        })
    }

    /// Push one byte range the caller read.
    ///
    /// # Errors
    /// Returns [`Error`] when the range does not match its buffer or the
    /// decoder already finished.
    pub fn push_range(&mut self, range: Range<u64>, bytes: Vec<u8>) -> Result<(), Error> {
        self.observe_trailer(&range, &bytes)?;
        Ok(self.decoder.push_range(range, Bytes::from(bytes))?)
    }

    /// Push the byte ranges a [`FooterStep::NeedsData`] asked for.
    ///
    /// # Errors
    /// Returns [`Error`] when a range and its buffer do not line up or the
    /// decoder already finished.
    pub fn push_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
        buffers: Vec<Vec<u8>>,
    ) -> Result<(), Error> {
        for (range, bytes) in ranges.iter().zip(&buffers) {
            self.observe_trailer(range, bytes)?;
        }
        let buffers = buffers.into_iter().map(Bytes::from).collect();
        Ok(self.decoder.push_ranges(ranges, buffers)?)
    }

    /// Advance the decode: either the ranges still needed, or the masses.
    ///
    /// # Errors
    /// Returns [`Error`] when the footer is corrupt or the decoder was already
    /// finished.
    pub fn try_decode(&mut self) -> Result<FooterStep, Error> {
        match self.decoder.try_decode()? {
            DecodeResult::NeedsData(ranges) => Ok(FooterStep::NeedsData(ranges)),
            DecodeResult::Data(metadata) => Ok(FooterStep::Mass(create_masses(
                &metadata,
                self.size_bytes,
                self.footer_bytes.unwrap_or(0),
            ))),
            DecodeResult::Finished => Err(Error::Invalid(
                "the Parquet footer was already decoded".into(),
            )),
        }
    }

    /// Note the trailer's own length when a pushed range reaches the end of
    /// the object. The trailer is the one place a Parquet file states its
    /// footer's size.
    fn observe_trailer(&mut self, range: &Range<u64>, bytes: &[u8]) -> Result<(), Error> {
        let trailer_start = self.size_bytes.saturating_sub(FOOTER_TRAILER_BYTES);
        if range.start > trailer_start || range.end < self.size_bytes {
            return Ok(());
        }
        let Some(at) = trailer_start.checked_sub(range.start) else {
            return Ok(());
        };
        let Ok(at) = usize::try_from(at) else {
            return Ok(());
        };
        let Some(trailer) = bytes.get(at..at + FOOTER_TRAILER_BYTES as usize) else {
            return Ok(());
        };
        let tail = FooterTail::try_from(trailer)?;
        self.footer_bytes = Some(tail.metadata_length() as u64 + FOOTER_TRAILER_BYTES);
        Ok(())
    }
}

/// Read one `ColumnMass` per column chunk from the parsed footer.
fn create_masses(metadata: &ParquetMetaData, size_bytes: u64, footer_bytes: u64) -> FileMass {
    let mut row_count = 0u64;
    let mut columns = Vec::new();
    for row_group in metadata.row_groups() {
        row_count += u64::try_from(row_group.num_rows()).unwrap_or(0);
        for meta in row_group.columns() {
            let stats = meta.statistics();
            let descriptor = meta.column_descr();
            let dictionary = chunk_dictionary(meta);
            let page_counts = data_page_counts(meta);
            let encodings: Vec<Encoding> = meta.encodings().collect();
            columns.push(ColumnMass {
                column: meta.column_path().string(),
                physical_data_type: descriptor.physical_type().to_string(),
                logical_type: logical_type_text(descriptor),
                max_definition_level: u16::try_from(descriptor.max_def_level()).unwrap_or(0),
                max_repetition_level: u16::try_from(descriptor.max_rep_level()).unwrap_or(0),
                compressed_bytes: u64::try_from(meta.compressed_size()).unwrap_or(0),
                uncompressed_bytes: u64::try_from(meta.uncompressed_size()).unwrap_or(0),
                codec: codec_name(meta.compression()).to_string(),
                encodings: encodings.iter().map(ToString::to_string).collect(),
                data_encodings: data_page_encodings(meta),
                num_values: u64::try_from(meta.num_values()).unwrap_or(0),
                dictionary: dictionary.present,
                dictionary_bytes: dictionary.page_size,
                plain_data_page_count: page_counts.map(|counts| counts.plain_data_page_count),
                dictionary_data_page_count: page_counts
                    .map(|counts| counts.dictionary_data_page_count),
                page_index: meta.column_index_offset().is_some()
                    && meta.offset_index_offset().is_some(),
                unencoded_bytes: meta
                    .unencoded_byte_array_data_bytes()
                    .and_then(|bytes| u64::try_from(bytes).ok()),
                null_count: stats.and_then(Statistics::null_count_opt),
                distinct_count: stats.and_then(Statistics::distinct_count_opt),
                min_value: stats.and_then(|value| stat_text(value, true)),
                max_value: stats.and_then(|value| stat_text(value, false)),
            });
        }
    }
    let accounted_bytes: u64 = columns.iter().map(|column| column.compressed_bytes).sum();
    FileMass {
        size_bytes,
        footer_bytes,
        unaccounted_bytes: size_bytes.saturating_sub(accounted_bytes),
        writer: metadata.file_metadata().created_by().map(str::to_owned),
        row_count,
        row_group_count: metadata.row_groups().len(),
        columns,
    }
}

/// The leaf column's logical type, as the Parquet spec spells it, falling back
/// to the legacy converted type a pre-2.4.0 writer recorded instead.
fn logical_type_text(descriptor: &ColumnDescriptor) -> Option<String> {
    if let Some(logical) = descriptor.logical_type_ref() {
        return Some(logical_type_name(logical));
    }
    let converted = descriptor.converted_type();
    (converted != ConvertedType::NONE).then(|| converted.to_string())
}

/// `STRING`, `DECIMAL(10,2)`, `TIMESTAMP(MICROS,UTC)`, …, as the spec names them.
fn logical_type_name(logical: &LogicalType) -> String {
    match logical {
        LogicalType::String => "STRING".to_string(),
        LogicalType::Map => "MAP".to_string(),
        LogicalType::List => "LIST".to_string(),
        LogicalType::Enum => "ENUM".to_string(),
        LogicalType::Decimal(decimal) => {
            format!("DECIMAL({},{})", decimal.precision, decimal.scale)
        }
        LogicalType::Date => "DATE".to_string(),
        LogicalType::Time(time) => format!("TIME({})", time_text(time)),
        LogicalType::Timestamp(timestamp) => format!("TIMESTAMP({})", time_text(timestamp)),
        LogicalType::Integer(integer) => {
            format!("INT({},{})", integer.bit_width, integer.is_signed)
        }
        LogicalType::Unknown => "UNKNOWN".to_string(),
        LogicalType::Json => "JSON".to_string(),
        LogicalType::Bson => "BSON".to_string(),
        LogicalType::Uuid => "UUID".to_string(),
        LogicalType::Float16 => "FLOAT16".to_string(),
        LogicalType::Variant(_) => "VARIANT".to_string(),
        LogicalType::Geometry(_) => "GEOMETRY".to_string(),
        LogicalType::Geography(_) => "GEOGRAPHY".to_string(),
        LogicalType::_Unknown { field_id } => format!("UNKNOWN({field_id})"),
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

/// The Parquet codec family name without parquet-rs's default level placeholders
/// (Parquet footers do not record compression levels).
fn codec_name(compression: Compression) -> &'static str {
    match compression {
        Compression::UNCOMPRESSED => "UNCOMPRESSED",
        Compression::SNAPPY => "SNAPPY",
        Compression::GZIP(_) => "GZIP",
        Compression::LZO => "LZO",
        Compression::BROTLI(_) => "BROTLI",
        Compression::LZ4 => "LZ4",
        Compression::ZSTD(_) => "ZSTD",
        Compression::LZ4_RAW => "LZ4_RAW",
    }
}

fn stat_text(stats: &Statistics, min: bool) -> Option<String> {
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

/// A footer whose page encoding counts mark a dictionary page and its data
/// pages, for the sharing tests.
#[cfg(test)]
use parquet::file::metadata::PageEncodingStats;

#[cfg(test)]
fn page_stats() -> Vec<PageEncodingStats> {
    vec![
        PageEncodingStats {
            page_type: PageType::DICTIONARY_PAGE,
            encoding: Encoding::PLAIN,
            count: 1,
        },
        PageEncodingStats {
            page_type: PageType::DATA_PAGE_V2,
            encoding: Encoding::RLE_DICTIONARY,
            count: 2,
        },
        PageEncodingStats {
            page_type: PageType::DATA_PAGE,
            encoding: Encoding::PLAIN,
            count: 3,
        },
    ]
}

#[cfg(test)]
mod tests {
    use parquet::basic::{Encoding, LogicalType, Type as PhysicalType};
    use parquet::file::metadata::{
        ColumnChunkMetaData, FileMetaData, PageEncodingStats, ParquetMetaDataWriter,
        RowGroupMetaData,
    };
    use parquet::schema::types::{SchemaDescriptor, Type};

    use super::*;

    /// A footer of one `BYTE_ARRAY` chunk with the requested dictionary page
    /// offset, encoding set, and page encoding counts.
    fn dictionary_footer(
        dictionary_page_offset: Option<i64>,
        encodings: Vec<Encoding>,
        page_stats: Option<Vec<PageEncodingStats>>,
    ) -> Vec<u8> {
        let leaf = Type::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
            .with_logical_type(Some(LogicalType::String))
            .build()
            .expect("a valid leaf column");
        let schema = Type::group_type_builder("schema")
            .with_fields(vec![Arc::new(leaf)])
            .build()
            .expect("a valid schema");
        let schema_descriptor = Arc::new(SchemaDescriptor::new(Arc::new(schema)));
        let mut chunk = ColumnChunkMetaData::builder(schema_descriptor.column(0))
            .set_compression(Compression::UNCOMPRESSED)
            .set_encodings(encodings)
            .set_num_values(400)
            .set_total_compressed_size(1_000)
            .set_total_uncompressed_size(2_000)
            .set_data_page_offset(500);
        if let Some(offset) = dictionary_page_offset {
            chunk = chunk.set_dictionary_page_offset(Some(offset));
        }
        if let Some(stats) = page_stats {
            chunk = chunk.set_page_encoding_stats(stats);
        }
        let chunk = chunk.build().expect("a valid chunk");
        let row_group = RowGroupMetaData::builder(schema_descriptor.clone())
            .set_num_rows(400)
            .set_total_byte_size(1_000)
            .add_column_metadata(chunk)
            .build()
            .expect("a valid row group");
        let file_metadata = FileMetaData::new(
            1,
            400,
            Some("test writer".to_string()),
            None,
            schema_descriptor,
            None,
        );
        let metadata = ParquetMetaData::new(file_metadata, vec![row_group]);
        let mut footer = Vec::new();
        ParquetMetaDataWriter::new(&mut footer, &metadata)
            .finish()
            .expect("a written footer");
        footer
    }

    #[test]
    fn footer_facts_come_from_the_footer_alone() {
        let footer = dictionary_footer(
            Some(0),
            vec![Encoding::PLAIN, Encoding::RLE_DICTIONARY],
            Some(page_stats()),
        );
        let mass = read_footer_masses(&footer, footer.len() as u64).expect("a readable footer");

        assert_eq!(mass.row_count, 400);
        assert_eq!(mass.row_group_count, 1);
        assert_eq!(mass.writer.as_deref(), Some("test writer"));
        assert_eq!(mass.footer_bytes, footer.len() as u64);
        let column = &mass.columns[0];
        assert_eq!(column.column, "s");
        assert_eq!(column.logical_type.as_deref(), Some("STRING"));
        assert_eq!(column.plain_data_page_count, Some(3));
        assert_eq!(column.dictionary_data_page_count, Some(2));
        assert_eq!(
            column.data_encodings,
            Some(vec!["RLE_DICTIONARY".to_string(), "PLAIN".to_string()])
        );
    }

    /// A positive offset locates the dictionary page and its size.
    #[test]
    fn a_dictionary_page_offset_bounds_the_dictionary_page() {
        let footer = dictionary_footer(Some(100), vec![Encoding::PLAIN], None);
        let mass = read_footer_masses(&footer, footer.len() as u64).expect("a readable footer");

        let column = &mass.columns[0];
        assert!(column.dictionary);
        assert_eq!(column.dictionary_bytes, Some(400));
    }

    /// parquet-mr 1.8.3 writes dictionary pages and omits the offset: the page
    /// counts still record them, and a zero offset locates nothing to size.
    #[test]
    fn an_omitted_dictionary_page_offset_with_dictionary_pages_is_a_dictionary_chunk() {
        let footer = dictionary_footer(
            None,
            vec![Encoding::PLAIN, Encoding::RLE_DICTIONARY],
            Some(page_stats()),
        );
        let mass = read_footer_masses(&footer, footer.len() as u64).expect("a readable footer");

        let column = &mass.columns[0];
        assert!(
            column.dictionary,
            "dictionary data pages mark the chunk, offset or not"
        );
        assert!(
            column.dictionary_bytes.is_none(),
            "an omitted offset bounds no dictionary page"
        );
        assert_eq!(column.plain_data_page_count, Some(3));
        assert_eq!(column.dictionary_data_page_count, Some(2));
    }

    /// The chunk's encoding set is the other footer fact that marks a
    /// dictionary-encoded chunk whose page counts are absent.
    #[test]
    fn a_dictionary_encoding_without_an_offset_or_page_counts_is_a_dictionary_chunk() {
        let footer = dictionary_footer(
            None,
            vec![Encoding::PLAIN, Encoding::PLAIN_DICTIONARY],
            None,
        );
        let mass = read_footer_masses(&footer, footer.len() as u64).expect("a readable footer");

        let column = &mass.columns[0];
        assert!(column.dictionary, "PLAIN_DICTIONARY marks the chunk");
        assert!(column.dictionary_bytes.is_none());
    }

    /// A PLAIN-only chunk with no offset and no page counts is not a
    /// dictionary chunk: the fallback detection must not invent one.
    #[test]
    fn a_plain_chunk_is_not_a_dictionary_chunk() {
        let footer = dictionary_footer(None, vec![Encoding::PLAIN], None);
        let mass = read_footer_masses(&footer, footer.len() as u64).expect("a readable footer");

        assert!(!mass.columns[0].dictionary);
    }

    /// A prefetched tail that already holds the whole footer decodes without
    /// asking for another range, with the same facts a footer slice gives.
    #[test]
    fn a_prefetched_footer_decodes_without_another_range() {
        let footer = dictionary_footer(
            Some(100),
            vec![Encoding::PLAIN, Encoding::RLE_DICTIONARY],
            Some(page_stats()),
        );
        let size = 1_000 + footer.len() as u64;
        let mut decoder = FooterDecoder::try_new(size).expect("a decoder");

        decoder
            .push_range(1_000..size, footer.clone())
            .expect("push the tail");
        let FooterStep::Mass(mass) = decoder.try_decode().expect("decode the footer") else {
            panic!("expected the masses");
        };
        assert_eq!(mass.footer_bytes, footer.len() as u64);
        assert_eq!(mass.columns[0].dictionary_bytes, Some(400));
    }

    /// A pushed metadata range is decoded once the trailer named its length.
    #[test]
    fn a_metadata_range_after_the_trailer_is_decoded() {
        let metadata = dictionary_footer(Some(100), vec![Encoding::PLAIN], None);
        let mut footer_tail = [0_u8; 8];
        footer_tail[..4].copy_from_slice(&u32::try_from(metadata.len()).unwrap().to_le_bytes());
        footer_tail[4..].copy_from_slice(b"PAR1");
        let size = metadata.len() as u64 + 8;
        let mut decoder = FooterDecoder::try_new(size).expect("a decoder");
        decoder
            .push_range(metadata.len() as u64..size, footer_tail.to_vec())
            .expect("push the trailer");
        let ranges = match decoder.try_decode().expect("decode the trailer") {
            FooterStep::NeedsData(ranges) => ranges,
            other => panic!("expected the metadata range, got {other:?}"),
        };
        assert_eq!(ranges, vec![0..metadata.len() as u64]);
        decoder
            .push_ranges(ranges, vec![metadata.clone()])
            .expect("push the metadata");
        let FooterStep::Mass(mass) = decoder.try_decode().expect("decode the footer") else {
            panic!("expected the masses");
        };
        assert_eq!(mass.footer_bytes, metadata.len() as u64 + 8);
        assert_eq!(mass.columns[0].dictionary_bytes, Some(400));
    }

    /// A tail that is not a Parquet trailer is rejected when it is pushed.
    #[test]
    fn a_bad_trailer_is_rejected() {
        let mut decoder = FooterDecoder::try_new(100).expect("a decoder");
        let mut tail = vec![0_u8; 8];
        tail[4..].copy_from_slice(b"XXXX");
        assert!(decoder.push_range(92..100, tail).is_err());
    }

    /// The trailer alone is enough for the decoder to ask for the metadata; it
    /// is not enough to decode a file without it.
    #[test]
    fn a_trailer_without_metadata_is_not_a_mass() {
        let mut decoder = FooterDecoder::try_new(100).expect("a decoder");
        let mut tail = [0_u8; 8];
        tail[..4].copy_from_slice(&20_u32.to_le_bytes());
        tail[4..].copy_from_slice(b"PAR1");
        decoder.push_range(92..100, tail.to_vec()).expect("push");
        let ranges = match decoder.try_decode().expect("decode") {
            FooterStep::NeedsData(ranges) => ranges,
            other => panic!("expected metadata, got {other:?}"),
        };
        assert_eq!(ranges, vec![72..92]);
    }

    /// An object shorter than the trailer cannot hold a Parquet footer.
    #[test]
    fn an_object_too_small_to_hold_a_trailer_is_rejected() {
        assert!(FooterDecoder::try_new(7).is_err());
    }
}
