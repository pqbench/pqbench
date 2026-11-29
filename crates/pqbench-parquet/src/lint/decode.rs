//! `lint::decode`: the in-memory Parquet sample behind a lint run.
//!
//! This module parses one in-memory Parquet file's footer and optional offset
//! index once, then decodes individual column chunks or raw pages from its
//! representative row group on demand. It decides nothing about what a column
//! should be: the rules ([`super::RULES`]) and [`super::Linter`] work on the
//! sample this module reports.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::Encoding;
use parquet::column::reader::ColumnReader;
use parquet::data_type::{ByteArray, FixedLenByteArrayType};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::properties::ReaderProperties;
use parquet::file::reader::RowGroupReader;
use parquet::file::serialized_reader::SerializedRowGroupReader;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;

use crate::column::read_cells;
use crate::footer::{chunk_dictionary, parse_bytes, ChunkDictionary};

use super::{ColumnValues, Error};

/// The bytes of a chunk's recorded `min_value` and `max_value` beyond the
/// 64-byte length every writer that truncates statistics uses.
const STATISTICS_TRUNCATE_LENGTH: u64 = 64;

/// What a sample decoded: rows and the whole row groups they came from.
#[derive(Clone, Copy, Default)]
pub(super) struct Coverage {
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
    /// The cells in the shape the rules read.
    pub(super) fn values(&self) -> ColumnValues<'_> {
        match self {
            Self::None => ColumnValues::None,
            Self::Bytes(cells) => ColumnValues::ByteArray(cells),
            Self::Int32(cells) => ColumnValues::Int32(cells),
            Self::Int64(cells) => ColumnValues::Int64(cells),
            Self::Float(cells) => ColumnValues::Float(cells),
            Self::Double(cells) => ColumnValues::Double(cells),
        }
    }

    /// The cells `values` holds, owned: how a rule test builds a sample.
    #[cfg(test)]
    pub(super) fn from_values(values: ColumnValues<'_>) -> Self {
        match values {
            ColumnValues::None => Self::None,
            ColumnValues::ByteArray(cells) => Self::Bytes(cells.to_vec()),
            ColumnValues::Int32(cells) => Self::Int32(cells.to_vec()),
            ColumnValues::Int64(cells) => Self::Int64(cells.to_vec()),
            ColumnValues::Float(cells) => Self::Float(cells.to_vec()),
            ColumnValues::Double(cells) => Self::Double(cells.to_vec()),
        }
    }

    /// The non-null values the decoded cells hold.
    fn non_null(&self) -> Option<u64> {
        match self.values() {
            ColumnValues::None => None,
            values => Some(values.non_null() as u64),
        }
    }
}

/// One column's representative row group chunk.
#[derive(Default)]
pub(super) struct DecodedColumn {
    /// One cell per row of the group, in the leaf's physical shape.
    // aipnaming: allow(aip-140/plural)
    pub(super) cells: DecodedCells,
    /// Non-null values in the chunk, exact when the cells were decoded and
    /// from the footer statistics otherwise.
    pub(super) non_null_value_count: u64,
    /// The chunk's compressed bytes.
    pub(super) compressed_bytes: u64,
    /// The chunk's dictionary page, as its footer records it.
    pub(super) dictionary: ChunkDictionary,
    /// The chunk's leaf index in the file schema.
    pub(super) column_index: usize,
    /// A `FIXED_LEN_BYTE_ARRAY` leaf's value width.
    pub(super) fixed_len: Option<i32>,
    /// Bytes the chunk's recorded `min_value` and `max_value` hold beyond the
    /// 64-byte truncation length.
    pub(super) stats_excess_bytes: u64,
}

impl DecodedColumn {
    /// The decoded cells, in the leaf's physical shape.
    pub(super) fn values(&self) -> ColumnValues<'_> {
        self.cells.values()
    }
}

/// One in-memory Parquet file, with its footer and optional offset index parsed
/// once and its representative row group selected.
pub(crate) struct ParquetSample {
    bytes: Arc<Bytes>,
    metadata: ParquetMetaData,
    reader_properties: Arc<ReaderProperties>,
    leaf_index: HashMap<String, usize>,
    row_group: Option<usize>,
    coverage: Coverage,
}

impl ParquetSample {
    /// Parse `bytes` once and select the representative row group. Returns the
    /// sample and the serialized footer's byte length.
    pub(super) fn new(bytes: Bytes) -> Result<(Self, u64), Error> {
        let (metadata, footer_bytes) = parse_bytes(&bytes)?;
        let schema = metadata.file_metadata().schema_descr();
        let leaf_index: HashMap<String, usize> = schema
            .columns()
            .iter()
            .enumerate()
            .map(|(at, descr)| (descr.path().string(), at))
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
                leaf_index,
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

    /// The schema leaf `leaf` names, spelled as the sample's own map spells
    /// it, so a caller can hold it as long as the sample.
    pub(super) fn leaf(&self, leaf: &str) -> Option<&str> {
        self.leaf_index
            .get_key_value(leaf)
            .map(|(spelled, _)| spelled.as_str())
    }

    /// The schema position of the leaf named `leaf`.
    pub(super) fn column_index(&self, leaf: &str) -> Option<usize> {
        self.leaf_index.get(leaf).copied()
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

    /// Decode one leaf column's chunk from the representative row group.
    ///
    /// When `decode_cells` is `false` or the leaf is repeated, only the chunk's
    /// footer facts are collected and no values are decoded. Returns `None`
    /// when `leaf` is not in the file schema.
    pub(super) fn decode_column(
        &self,
        leaf: &str,
        decode_cells: bool,
    ) -> Result<Option<DecodedColumn>, Error> {
        let Some(col_idx) = self.leaf_index.get(leaf).copied() else {
            return Ok(None);
        };
        let Some(row_group) = self.row_group else {
            return Ok(Some(DecodedColumn::default()));
        };
        let group = self.row_group_reader(row_group)?;
        let row_count = usize::try_from(group.metadata().num_rows()).unwrap_or(0);
        let meta = group.metadata().column(col_idx);
        let descr = self.metadata.file_metadata().schema_descr().column(col_idx);
        let mut column = if decode_cells && descr.max_rep_level() == 0 {
            decode_values(&group, col_idx, &descr, row_count)?
        } else {
            DecodedColumn::default()
        };
        column.non_null_value_count = column
            .cells
            .non_null()
            .unwrap_or_else(|| chunk_non_null(meta));
        column.compressed_bytes = u64::try_from(meta.compressed_size()).unwrap_or(0);
        column.dictionary = chunk_dictionary(meta);
        column.column_index = col_idx;
        column.fixed_len = fixed_len(&descr);
        column.stats_excess_bytes = stats_excess_bytes(meta);
        Ok(Some(column))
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

    /// Open a typed column reader on the representative row group.
    pub(crate) fn column_reader(&self, column_index: usize) -> Result<Option<ColumnReader>, Error> {
        let Some(row_group) = self.row_group else {
            return Ok(None);
        };
        let group = self.row_group_reader(row_group)?;
        Ok(Some(group.get_column_reader(column_index)?))
    }

    /// Whether a chunk's own data pages fell back to `PLAIN` beside a
    /// dictionary, when the footer records no page encoding stats to say so.
    pub(super) fn pages_fell_back(
        &self,
        column_index: usize,
        has_dictionary: bool,
    ) -> Option<bool> {
        if !has_dictionary {
            return Some(false);
        }
        let pages = self.chunk_pages(column_index).ok()?;
        let mut plain = false;
        let mut dictionary = false;
        for page in pages.iter().filter(|page| page.data) {
            match page.encoding {
                Encoding::PLAIN => plain = true,
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => dictionary = true,
                _ => {}
            }
        }
        Some(plain && dictionary)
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

/// A `FIXED_LEN_BYTE_ARRAY` leaf's value width.
fn fixed_len(descr: &ColumnDescriptor) -> Option<i32> {
    match descr.physical_type() {
        parquet::basic::Type::FIXED_LEN_BYTE_ARRAY => Some(descr.type_length()),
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
    col_idx: usize,
    descr: &ColumnDescriptor,
    rows: usize,
) -> Result<DecodedColumn, Error> {
    let max_def = descr.max_def_level();
    let mut column = DecodedColumn::default();
    match group.get_column_reader(col_idx)? {
        ColumnReader::ByteArrayColumnReader(mut reader) => {
            column.cells = DecodedCells::Bytes(read_cells(&mut reader, max_def, rows)?);
        }
        ColumnReader::FixedLenByteArrayColumnReader(mut reader) => {
            column.cells = DecodedCells::Bytes(
                read_cells::<FixedLenByteArrayType>(&mut reader, max_def, rows)?
                    .into_iter()
                    .map(|cell| cell.map(|value| ByteArray::from(value.data().to_vec())))
                    .collect(),
            );
        }
        ColumnReader::Int32ColumnReader(mut reader) => {
            column.cells = DecodedCells::Int32(read_cells(&mut reader, max_def, rows)?);
        }
        ColumnReader::Int64ColumnReader(mut reader) => {
            column.cells = DecodedCells::Int64(read_cells(&mut reader, max_def, rows)?);
        }
        ColumnReader::FloatColumnReader(mut reader) => {
            column.cells = DecodedCells::Float(read_cells(&mut reader, max_def, rows)?);
        }
        ColumnReader::DoubleColumnReader(mut reader) => {
            column.cells = DecodedCells::Double(read_cells(&mut reader, max_def, rows)?);
        }
        // A boolean leaf has no rule, and an INT96 leaf's rule reads its own
        // timestamps: neither is decoded here.
        ColumnReader::BoolColumnReader(_) | ColumnReader::Int96ColumnReader(_) => {}
    }
    Ok(column)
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parquet::file::metadata::{FileMetaData, ParquetMetaData, RowGroupMetaData};
    use parquet::schema::types::{SchemaDescriptor, Type};

    use super::{excess, representative_row_group};

    /// A footer with these row-group row counts and no columns.
    fn metadata(rows_per_group: &[i64]) -> ParquetMetaData {
        let schema = Arc::new(Type::group_type_builder("schema").build().expect("schema"));
        let descr = Arc::new(SchemaDescriptor::new(schema));
        let row_groups = rows_per_group
            .iter()
            .map(|rows| {
                RowGroupMetaData::builder(descr.clone())
                    .set_num_rows(*rows)
                    .build()
                    .expect("row group")
            })
            .collect();
        let file = FileMetaData::new(1, rows_per_group.iter().sum(), None, None, descr, None);
        ParquetMetaData::new(file, row_groups)
    }

    #[test]
    fn the_representative_row_group_is_the_one_closest_to_average() {
        assert_eq!(representative_row_group(&metadata(&[100])), Some(0));
        assert_eq!(representative_row_group(&metadata(&[100, 100, 3])), Some(0));
        assert_eq!(representative_row_group(&metadata(&[3, 100, 100])), Some(1));
        // 25 rows in groups of 10, 10, 5: the full groups stand for the file.
        assert_eq!(representative_row_group(&metadata(&[10, 10, 5])), Some(0));
        assert_eq!(representative_row_group(&metadata(&[])), None);
    }

    /// Equally average groups break the tie by the lowest index.
    #[test]
    fn equal_groups_pick_the_first() {
        assert_eq!(representative_row_group(&metadata(&[7, 7, 7, 7])), Some(0));
    }

    /// A bound within the truncation length is no bloat, and one beyond it
    /// counts only the bytes past the length.
    #[test]
    fn only_the_bytes_beyond_the_truncation_length_are_excess() {
        assert_eq!(excess(0), 0);
        assert_eq!(excess(64), 0);
        assert_eq!(excess(65), 1);
        assert_eq!(excess(1_024), 960);
    }
}
