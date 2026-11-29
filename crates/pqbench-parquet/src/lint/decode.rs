//! `lint::decode`: the in-memory Parquet sample behind a lint run.
//!
//! This module parses one in-memory Parquet file's footer and optional offset
//! index once, then reads individual column chunks or raw pages from its
//! representative row group on demand: a chunk's footer facts without touching
//! a page, and its decoded cells only when a rule reads values. It decides
//! nothing about what a column should be: the rules ([`super::RULES`]) and
//! [`super::lint_bytes`] work on the sample this module reports.

use std::collections::HashSet;
use std::hash::{BuildHasherDefault, Hash, Hasher};
use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::reader::{ColumnReader, ColumnReaderImpl};
use parquet::data_type::{ByteArray, DataType, FixedLenByteArrayType};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::properties::ReaderProperties;
use parquet::file::reader::RowGroupReader;
use parquet::file::serialized_reader::SerializedRowGroupReader;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;

use crate::footer::{chunk_dictionary, parse_bytes, ChunkDictionary};

use super::Error;

/// The bytes of a chunk's recorded `min_value` and `max_value` beyond the
/// 64-byte length every writer that truncates statistics uses.
const STATISTICS_TRUNCATE_LENGTH: u64 = 64;

/// The most records one prefix read inspects before it gives up on finding a
/// non-null byte value.
const PREFIX_BATCH_ROWS: usize = 64;

/// What a sample decoded: rows and the whole row groups they came from.
#[derive(Clone, Copy, Default)]
pub(crate) struct Coverage {
    pub(super) row_count: u64,
    pub(super) row_group_count: u64,
}

/// The decoded cells of one chunk, in the leaf's physical shape.
#[derive(Default)]
pub(super) enum DecodedCells {
    /// A leaf no rule re-encodes, or a repeated leaf whose values are nested.
    #[default]
    None,
    Bytes(Vec<Option<ByteArray>>),
    Int32(Vec<Option<i32>>),
    Int64(Vec<Option<i64>>),
    Float(Vec<Option<f32>>),
    Double(Vec<Option<f64>>),
}

impl DecodedCells {
    /// The non-null cells the chunk decoded.
    pub(super) fn non_null(&self) -> usize {
        match self {
            Self::None => 0,
            Self::Bytes(cells) => cells.iter().filter(|cell| cell.is_some()).count(),
            Self::Int32(cells) => cells.iter().filter(|cell| cell.is_some()).count(),
            Self::Int64(cells) => cells.iter().filter(|cell| cell.is_some()).count(),
            Self::Float(cells) => cells.iter().filter(|cell| cell.is_some()).count(),
            Self::Double(cells) => cells.iter().filter(|cell| cell.is_some()).count(),
        }
    }

    /// The fraction of the non-null cells that are distinct.
    pub(super) fn distinct_fraction(&self) -> f64 {
        match self {
            Self::None => 0.0,
            Self::Bytes(cells) => {
                distinct_share(cells.iter().map(|cell| cell.as_ref().map(ByteArray::data)))
            }
            Self::Int32(cells) => distinct_share(cells.iter().map(Option::as_ref)),
            Self::Int64(cells) => distinct_share(cells.iter().map(Option::as_ref)),
            // Two NaNs are one value and `-0.0` equals `0.0` at the physical
            // width, so the bits are what a dictionary would hold.
            Self::Float(cells) => distinct_share(cells.iter().map(|cell| cell.map(f32::to_bits))),
            Self::Double(cells) => distinct_share(cells.iter().map(|cell| cell.map(f64::to_bits))),
        }
    }
}

/// The fraction of non-null values that are distinct.
fn distinct_share<T: Eq + Hash>(values: impl Iterator<Item = Option<T>>) -> f64 {
    let capacity = values.size_hint().0 / 4;
    let mut distinct =
        HashSet::with_capacity_and_hasher(capacity, BuildHasherDefault::<FxHasher>::default());
    let mut total = 0usize;
    for value in values {
        let Some(value) = value else { continue };
        total += 1;
        distinct.insert(value);
    }
    distinct.len() as f64 / total.max(1) as f64
}

/// A fast, non-cryptographic hasher for the distinct-count set: FxHash's
/// multiply-rotate, inlined so a column's values are hashed at memory speed
/// without a dependency.
#[derive(Default)]
struct FxHasher {
    hash: u64,
}

impl FxHasher {
    /// The odd multiplier FxHash uses to spread every word's bits.
    const SEED: u64 = 0x517c_c1b7_2722_0a95;

    /// Fold one 8-byte word into the state.
    fn mix(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(Self::SEED);
    }
}

impl Hasher for FxHasher {
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, remainder) = bytes.as_chunks::<8>();
        for chunk in chunks {
            self.mix(u64::from_le_bytes(*chunk));
        }
        if !remainder.is_empty() {
            let mut word = [0_u8; 8];
            word[..remainder.len()].copy_from_slice(remainder);
            self.mix(u64::from_le_bytes(word));
        }
    }

    fn write_u64(&mut self, i: u64) {
        self.mix(i);
    }

    fn write_i64(&mut self, i: i64) {
        self.mix(i.cast_unsigned());
    }

    fn write_u32(&mut self, i: u32) {
        self.mix(u64::from(i));
    }

    fn write_i32(&mut self, i: i32) {
        self.mix(u64::from(i.cast_unsigned()));
    }

    fn finish(&self) -> u64 {
        let mut h = self.hash;
        h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        h ^ (h >> 31)
    }
}

/// One column's representative row group chunk, as its footer records it.
#[derive(Default)]
pub(super) struct ChunkFacts {
    /// Non-null values in the chunk, from the footer counts.
    pub(super) non_null_value_count: u64,
    /// The footer records the chunk's null count, so `non_null_value_count` is
    /// a non-null count rather than every value.
    pub(super) non_null_recorded: bool,
    /// The chunk's compressed bytes.
    pub(super) compressed_bytes: u64,
    /// Exact `BYTE_ARRAY` min/max values recorded in the footer, when not
    /// truncated.
    pub(super) byte_bounds: Vec<ByteArray>,
    /// The chunk's `INT64` value range, when the footer records one.
    pub(super) int64_bounds: Option<(i64, i64)>,
    /// The chunk's `FIXED_LEN_BYTE_ARRAY` value bounds, when the footer records
    /// them.
    pub(super) fixed_bounds: Option<(Vec<u8>, Vec<u8>)>,
    /// The chunk's dictionary page, as its footer records it.
    pub(super) dictionary: ChunkDictionary,
    /// A `FIXED_LEN_BYTE_ARRAY` leaf's value width.
    pub(super) fixed_len: Option<i32>,
    /// Bytes the chunk's recorded `min_value` and `max_value` hold beyond the
    /// 64-byte truncation length.
    pub(super) stats_excess_bytes: u64,
}

/// One in-memory Parquet file, with its footer and optional offset index parsed
/// once and its representative row group selected.
pub(crate) struct ParquetSample {
    bytes: Arc<Bytes>,
    metadata: ParquetMetaData,
    reader_properties: Arc<ReaderProperties>,
    /// The schema's leaves, in file order: the file's columns.
    leaves: Vec<String>,
    row_group: Option<usize>,
    coverage: Coverage,
}

impl ParquetSample {
    /// Parse `bytes` once and select the representative row group. Returns the
    /// sample and the serialized footer's byte length.
    pub(super) fn new(bytes: Bytes) -> Result<(Self, u64), Error> {
        let (metadata, footer_bytes) = parse_bytes(&bytes)?;
        let leaves: Vec<String> = metadata
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .map(|descr| descr.path().string())
            .collect();
        let row_group = representative_row_group(&metadata);
        let coverage = match row_group {
            Some(at) => Coverage {
                row_count: u64::try_from(metadata.row_group(at).num_rows()).unwrap_or(0),
                row_group_count: 1,
            },
            None => Coverage::default(),
        };
        let reader_properties = Arc::new(ReaderProperties::builder().build());
        Ok((
            Self {
                bytes: Arc::new(bytes),
                metadata,
                reader_properties,
                leaves,
                row_group,
                coverage,
            },
            footer_bytes,
        ))
    }

    pub(super) fn metadata(&self) -> &ParquetMetaData {
        &self.metadata
    }

    pub(super) fn coverage(&self) -> Coverage {
        self.coverage
    }

    /// The schema leaf at `column_index`, as the schema spells it.
    pub(super) fn leaf(&self, column_index: usize) -> Option<&str> {
        self.leaves.get(column_index).map(String::as_str)
    }

    fn row_group_reader(
        &self,
        row_group: usize,
    ) -> Result<SerializedRowGroupReader<'_, Bytes>, Error> {
        SerializedRowGroupReader::new(
            Arc::clone(&self.bytes),
            self.metadata.row_group(row_group),
            self.metadata.page_index_for_row_group(row_group),
            Arc::clone(&self.reader_properties),
        )
        .map_err(Error::from)
    }

    /// One leaf column's chunk facts from the representative row group's
    /// footer.
    pub(super) fn chunk_facts(&self, column_index: usize) -> Result<ChunkFacts, Error> {
        let Some(row_group) = self.row_group else {
            return Ok(ChunkFacts::default());
        };
        let meta = self.metadata.row_group(row_group).column(column_index);
        let descr = self
            .metadata
            .file_metadata()
            .schema_descr()
            .column(column_index);
        Ok(ChunkFacts {
            non_null_value_count: chunk_non_null(meta),
            non_null_recorded: meta
                .statistics()
                .and_then(|statistics| statistics.null_count_opt())
                .is_some(),
            compressed_bytes: u64::try_from(meta.compressed_size()).unwrap_or(0),
            byte_bounds: byte_bounds(meta),
            int64_bounds: int64_bounds(meta),
            fixed_bounds: fixed_bounds(meta),
            dictionary: chunk_dictionary(meta),
            fixed_len: fixed_len(&descr),
            stats_excess_bytes: stats_excess_bytes(meta),
        })
    }

    /// Decode one leaf column's cells from the representative row group.
    ///
    /// A repeated leaf's values are nested and a `BOOLEAN` or `INT96` leaf has
    /// no rule that reads them, so neither is decoded: both report no cells
    /// without opening a page.
    pub(super) fn decode_cells(&self, column_index: usize) -> Result<DecodedCells, Error> {
        let Some(row_group) = self.row_group else {
            return Ok(DecodedCells::None);
        };
        let descr = self
            .metadata
            .file_metadata()
            .schema_descr()
            .column(column_index);
        let decodable = descr.max_rep_level() == 0 && !is_unruled(descr.physical_type());
        if !decodable {
            return Ok(DecodedCells::None);
        }
        let group = self.row_group_reader(row_group)?;
        let rows = usize::try_from(group.metadata().num_rows()).unwrap_or(0);
        decode_values(&group, column_index, &descr, rows)
    }

    /// The sample chunk's pages, read straight from the in-memory bytes without
    /// decoding values.
    pub(crate) fn chunk_pages(&self, column_index: usize) -> Result<Vec<ChunkPage>, Error> {
        let Some(row_group) = self.row_group else {
            return Ok(Vec::new());
        };
        let recorded_bytes = self.chunk_page_compressed_bytes(row_group, column_index);
        let group = self.row_group_reader(row_group)?;
        let mut pages = group.get_column_page_reader(column_index)?;
        let mut read_pages = Vec::new();
        let mut data_at = 0;
        for page in &mut pages {
            let page = page?;
            let data = page.is_data_page();
            // The offset index lists the chunk's data pages only, in file order.
            let compressed_page_size = if data {
                let bytes = recorded_bytes.get(data_at).copied().flatten();
                data_at += 1;
                bytes
            } else {
                None
            };
            read_pages.push(ChunkPage {
                payload: page.buffer().to_vec(),
                compressed_page_size,
                encoding: page.encoding(),
                data,
            });
        }
        Ok(read_pages)
    }

    /// The sample chunk's first `limit` non-null `BYTE_ARRAY` values, read from
    /// one small batch of records at a time so a text rule can reject a column
    /// without decompressing its whole row group.
    pub(super) fn decode_prefix_bytes(
        &self,
        column_index: usize,
        limit: usize,
    ) -> Result<Vec<ByteArray>, Error> {
        let Some(row_group) = self.row_group else {
            return Ok(Vec::new());
        };
        let descr = self
            .metadata
            .file_metadata()
            .schema_descr()
            .column(column_index);
        if descr.physical_type() != PhysicalType::BYTE_ARRAY {
            return Ok(Vec::new());
        }
        let group = self.row_group_reader(row_group)?;
        let ColumnReader::ByteArrayColumnReader(mut reader) =
            group.get_column_reader(column_index)?
        else {
            return Ok(Vec::new());
        };
        let mut prefix = Vec::with_capacity(limit);
        while prefix.len() < limit {
            let cells = read_cells(&mut reader, descr.max_def_level(), PREFIX_BATCH_ROWS)?;
            if cells.is_empty() {
                break;
            }
            prefix.extend(cells.into_iter().flatten());
        }
        prefix.truncate(limit);
        Ok(prefix)
    }

    /// Open a typed column reader on the representative row group.
    pub(crate) fn column_reader(&self, column_index: usize) -> Result<Option<ColumnReader>, Error> {
        let Some(row_group) = self.row_group else {
            return Ok(None);
        };
        let group = self.row_group_reader(row_group)?;
        Ok(Some(group.get_column_reader(column_index)?))
    }

    /// The sample chunk's data pages' on-disk bytes, page header included, as
    /// the parsed offset index records them.
    fn chunk_page_compressed_bytes(
        &self,
        row_group: usize,
        column_index: usize,
    ) -> Vec<Option<u64>> {
        let Some(index) = self
            .metadata
            .page_index()
            .and_then(|pages| pages.offset_index(row_group, column_index))
        else {
            return Vec::new();
        };
        index
            .page_locations()
            .iter()
            .map(|location| u64::try_from(location.compressed_page_size).ok())
            .collect()
    }
}

/// Whether a leaf's physical type has no rule that reads decoded values.
fn is_unruled(physical: PhysicalType) -> bool {
    matches!(physical, PhysicalType::BOOLEAN | PhysicalType::INT96)
}

/// A `FIXED_LEN_BYTE_ARRAY` leaf's value width.
fn fixed_len(descr: &ColumnDescriptor) -> Option<i32> {
    match descr.physical_type() {
        PhysicalType::FIXED_LEN_BYTE_ARRAY => Some(descr.type_length()),
        _ => None,
    }
}

/// The non-null values a chunk's footer records: its value count less the null
/// statistics, when the writer recorded them.
fn chunk_non_null(meta: &ColumnChunkMetaData) -> u64 {
    let values = u64::try_from(meta.num_values()).unwrap_or(0);
    let nulls = meta
        .statistics()
        .and_then(|statistics| statistics.null_count_opt())
        .unwrap_or(0);
    values.saturating_sub(nulls)
}

/// Exact `BYTE_ARRAY` bounds recorded in the footer, when not truncated.
fn byte_bounds(meta: &ColumnChunkMetaData) -> Vec<ByteArray> {
    let Some(Statistics::ByteArray(stats)) = meta.statistics() else {
        return Vec::new();
    };
    let mut bounds = Vec::new();
    if stats.min_is_exact() {
        if let Some(min) = stats.min_bytes_opt() {
            bounds.push(ByteArray::from(min.to_vec()));
        }
    }
    if stats.max_is_exact() {
        if let Some(max) = stats.max_bytes_opt() {
            bounds.push(ByteArray::from(max.to_vec()));
        }
    }
    bounds
}

/// The chunk's recorded `INT64` value range, when the footer holds an exact one.
fn int64_bounds(meta: &ColumnChunkMetaData) -> Option<(i64, i64)> {
    match meta.statistics()? {
        Statistics::Int64(stats) if stats.min_is_exact() && stats.max_is_exact() => {
            stats.min_opt().copied().zip(stats.max_opt().copied())
        }
        _ => None,
    }
}

/// The chunk's recorded `FIXED_LEN_BYTE_ARRAY` bounds, when the footer holds
/// exact ones.
fn fixed_bounds(meta: &ColumnChunkMetaData) -> Option<(Vec<u8>, Vec<u8>)> {
    match meta.statistics()? {
        Statistics::FixedLenByteArray(stats) if stats.min_is_exact() && stats.max_is_exact() => {
            stats
                .min_bytes_opt()
                .zip(stats.max_bytes_opt())
                .map(|(first, last)| (first.to_vec(), last.to_vec()))
        }
        _ => None,
    }
}

/// The bytes a chunk's recorded `min_value` and `max_value` hold beyond the
/// 64-byte length a truncating writer stops at.
fn stats_excess_bytes(meta: &ColumnChunkMetaData) -> u64 {
    let Some(statistics) = meta.statistics() else {
        return 0;
    };
    let bounded = match statistics {
        Statistics::ByteArray(stats) => stats.min_bytes_opt().zip(stats.max_bytes_opt()),
        Statistics::FixedLenByteArray(stats) => stats.min_bytes_opt().zip(stats.max_bytes_opt()),
        _ => None,
    };
    let Some((min, max)) = bounded else {
        return 0;
    };
    excess(min.len()).saturating_add(excess(max.len()))
}

/// The bytes a bound of this length holds beyond the truncation length.
fn excess(len: usize) -> u64 {
    u64::try_from(len)
        .unwrap_or(u64::MAX)
        .saturating_sub(STATISTICS_TRUNCATE_LENGTH)
}

/// The row group whose row count is closest to the file's average, breaking
/// ties by the lowest index.
pub(super) fn representative_row_group(metadata: &ParquetMetaData) -> Option<usize> {
    let group_count = metadata.num_row_groups();
    if group_count == 0 {
        return None;
    }
    let total_rows: i64 = metadata
        .row_groups()
        .iter()
        .map(|group| group.num_rows())
        .sum();
    let average_rows = total_rows as f64 / group_count as f64;
    let mut representative = 0;
    let mut closest = f64::INFINITY;
    for (at, group) in metadata.row_groups().iter().enumerate() {
        let distance = (group.num_rows() as f64 - average_rows).abs();
        if distance < closest {
            representative = at;
            closest = distance;
        }
    }
    Some(representative)
}

/// Decode one chunk's cells into the vector of the leaf's physical type.
fn decode_values(
    group: &dyn RowGroupReader,
    column_index: usize,
    descr: &ColumnDescriptor,
    rows: usize,
) -> Result<DecodedCells, Error> {
    let max_def = descr.max_def_level();
    Ok(match group.get_column_reader(column_index)? {
        ColumnReader::ByteArrayColumnReader(mut reader) => {
            DecodedCells::Bytes(read_cells(&mut reader, max_def, rows)?)
        }
        ColumnReader::FixedLenByteArrayColumnReader(mut reader) => DecodedCells::Bytes(
            read_cells::<FixedLenByteArrayType>(&mut reader, max_def, rows)?
                .into_iter()
                .map(|cell| cell.map(|value| ByteArray::from(value.data().to_vec())))
                .collect(),
        ),
        ColumnReader::Int32ColumnReader(mut reader) => {
            DecodedCells::Int32(read_cells(&mut reader, max_def, rows)?)
        }
        ColumnReader::Int64ColumnReader(mut reader) => {
            DecodedCells::Int64(read_cells(&mut reader, max_def, rows)?)
        }
        ColumnReader::FloatColumnReader(mut reader) => {
            DecodedCells::Float(read_cells(&mut reader, max_def, rows)?)
        }
        ColumnReader::DoubleColumnReader(mut reader) => {
            DecodedCells::Double(read_cells(&mut reader, max_def, rows)?)
        }
        // A boolean leaf has no rule, and an INT96 leaf's rule reads its own
        // timestamps: neither is decoded here.
        ColumnReader::BoolColumnReader(_) | ColumnReader::Int96ColumnReader(_) => {
            DecodedCells::None
        }
    })
}

/// One page of a column chunk, read from the file's bytes: the payload a codec
/// compresses, the encoding its values use, and, when the file records an
/// offset index, the bytes the page occupies on disk.
pub(crate) struct ChunkPage {
    /// The page's uncompressed payload: exactly the bytes a codec compresses.
    pub(crate) payload: Vec<u8>,
    /// The page's on-disk size, page header included; `None` when the file
    /// records no offset index.
    pub(crate) compressed_page_size: Option<u64>,
    /// The encoding the page's values use.
    pub(crate) encoding: Encoding,
    /// The page holds values: a data page, not the chunk's dictionary page.
    pub(crate) data: bool,
}

/// Read one cell per record into a vector: one definition level per value,
/// `None` for a null, and the leaf's physical type in `T`.
fn read_cells<T: DataType>(
    reader: &mut ColumnReaderImpl<T>,
    max_def: i16,
    rows: usize,
) -> Result<Vec<Option<T::T>>, Error> {
    let mut remaining = rows;
    let mut cells = Vec::with_capacity(rows);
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
            cells.extend(values.iter().map(|value| Some(value.clone())));
        } else {
            let mut at = 0;
            for &def in &def_levels[..levels] {
                if def == max_def {
                    cells.push(Some(values[at].clone()));
                    at += 1;
                } else {
                    cells.push(None);
                }
            }
        }
        remaining = remaining.saturating_sub(consumed);
    }
    Ok(cells)
}
