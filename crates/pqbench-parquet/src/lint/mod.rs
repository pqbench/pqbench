//! `lint`: the storage a column's values do not need.
//!
//! One pass detects and measures every rewrite a file plausibly allows. A rule
//! is one module with a `detect` that reads only the source and a `measure`
//! that runs the controlled pair; the first rule that detects a column and
//! verifies a saving claims it, so a column's bytes are never counted twice.
//! `stats-truncated` is orthogonal: it reads only the footer, so it may price a
//! column another rule already claimed.
//!
//! A rule's knob is a per-column option on most targets and a file- or
//! table-wide one on others: `Target` says which engine will rewrite the file,
//! and therefore which setting a suggestion names. A target with no setting for
//! a rule skips it before a page is read, so an unsupported target costs
//! nothing.
//!
//! The sample is the file's one representative row group: the group whose row
//! count is closest to the file's average. A codec decision is made per column
//! chunk, so one average-sized chunk prices the file without an arbitrary byte
//! or row cap, and a short leading or trailing group never stands in for the
//! rest. A leaf's repetition level decides which rules may read it: a rule that
//! decodes values runs on scalar leaves only, while a rule that reads page
//! headers, raw page bytes, or footer metadata runs on any leaf, repeated ones
//! included. A rule's footer facts are read from metadata; a column's cells are
//! decoded once, and only when a rule actually reads its values.

mod base64;
mod codec;
mod control;
mod decimal_narrow;
mod decode;
mod delta_integer;
mod delta_text;
mod dictionary;
mod dictionary_fallback;
mod int64_narrow;
mod int96;
mod numeric_text;
mod page_size;
mod price;
mod stats;
mod text_timestamp;
mod uuid;

use std::cell::{Cell, OnceCell, RefCell};
use std::fmt;
use std::path::Path;
use std::str::FromStr;

use bytes::Bytes;
use parquet::basic::Encoding;
use parquet::column::reader::ColumnReader;
use parquet::data_type::ByteArray;

use crate::footer::Error as ParquetError;
use crate::v1;

use self::control::{Choice, CodecTiming, Measurement};
use self::decode::{ChunkFacts, ChunkPage, Coverage, DecodedCells, ParquetSample};
use self::price::{Settings, Values};

pub use base64::BASE64_TEXT_RULE;
pub use codec::CODEC_RULE;
pub use decimal_narrow::DECIMAL_NARROW_RULE;
pub use delta_integer::DELTA_INTEGER_RULE;
pub use delta_text::DELTA_TEXT_ENCODING_RULE;
pub use dictionary::{DICTIONARY_MISSING_RULE, DICTIONARY_UNIQUE_RULE};
pub use dictionary_fallback::DICTIONARY_FALLBACK_RULE;
pub use int64_narrow::INT64_NARROW_RULE;
pub use int96::INT96_TIMESTAMP_RULE;
pub use numeric_text::NUMERIC_TEXT_RULE;
pub use page_size::PAGE_SIZE_RULE;
pub use stats::STATS_TRUNCATED_RULE;
pub use text_timestamp::TEXT_TIMESTAMP_RULE;
pub use uuid::UUID_TEXT_RULE;

/// Default byte threshold below which wins are noted as noise and small
/// columns on large files are skipped before decoding.
pub const DEFAULT_NOISE_FLOOR_BYTES: u64 = 64 * 1024;

/// Options controlling one lint pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    /// Engine configuration surface to emit remedies for; `None` infers from
    /// the footer's `created_by`.
    pub target: Option<Target>,
    /// Minimum byte threshold for noise-floor labeling and large-file column
    /// pre-filtering.
    pub noise_floor_bytes: u64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            target: None,
            noise_floor_bytes: DEFAULT_NOISE_FLOOR_BYTES,
        }
    }
}

/// A file at least this large is a real table's file rather than a fixture: it
/// can hold hundreds of columns, so a column that cannot clear the noise floor
/// is skipped before it is decoded.
const LARGE_FILE_BYTES: u64 = 1024 * 1024;

/// The most non-null values a text rule checks before it decodes the whole
/// chunk: a handful of misses are enough to reject a column, and one page holds
/// far more than this.
const PREFIX_VALUES: usize = 32;

/// The engine that will rewrite a file, and therefore the settings a
/// suggestion names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// Apache Spark (parquet-mr).
    Spark,
    /// Delta Lake (Photon or Spark).
    Delta,
    /// Apache Iceberg.
    Iceberg,
    /// Arrow C++ (pyarrow).
    Pyarrow,
    /// Arrow Rust (parquet-rs).
    ParquetRs,
    /// DuckDB.
    Duckdb,
}

impl Target {
    /// The target's lower-case name.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Spark => "spark",
            Self::Delta => "delta",
            Self::Iceberg => "iceberg",
            Self::Pyarrow => "pyarrow",
            Self::ParquetRs => "parquet-rs",
            Self::Duckdb => "duckdb",
        }
    }

    /// The target that matches a footer's `created_by`.
    ///
    /// A writer this build does not classify takes the Iceberg settings: a
    /// type change and a table property are the least engine-specific advice.
    #[must_use]
    pub fn from_writer(created_by: Option<&str>) -> Self {
        let Some(created_by) = created_by else {
            return Self::Iceberg;
        };
        let writer = created_by.to_ascii_lowercase();
        if writer.starts_with("photon") {
            Self::Delta
        } else if writer.starts_with("parquet-mr") || writer.starts_with("parquet-java") {
            Self::Spark
        } else if writer.starts_with("parquet-cpp") {
            Self::Pyarrow
        } else if writer.starts_with("parquet-rs") {
            Self::ParquetRs
        } else if writer.starts_with("duckdb") {
            Self::Duckdb
        } else {
            Self::Iceberg
        }
    }
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Target {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let target = match value.to_ascii_lowercase().as_str() {
            "spark" => Self::Spark,
            "delta" => Self::Delta,
            "iceberg" => Self::Iceberg,
            "pyarrow" => Self::Pyarrow,
            "parquet-rs" => Self::ParquetRs,
            "duckdb" => Self::Duckdb,
            other => {
                return Err(Error::Invalid(format!(
                    "unknown target `{other}`: expected spark, delta, iceberg, pyarrow, \
                     parquet-rs, or duckdb"
                )))
            }
        };
        Ok(target)
    }
}

/// Errors from the lint layer.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The parquet layer failed.
    Parquet(ParquetError),
    /// The input record was invalid or did not match the file.
    Invalid(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parquet(_) => write!(f, "the parquet layer failed"),
            Self::Invalid(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Parquet(error) => Some(error),
            Self::Invalid(_) => None,
        }
    }
}

impl From<ParquetError> for Error {
    fn from(error: ParquetError) -> Self {
        Self::Parquet(error)
    }
}

impl From<parquet::errors::ParquetError> for Error {
    fn from(error: parquet::errors::ParquetError) -> Self {
        Self::Parquet(ParquetError::Parquet(Box::new(error)))
    }
}

impl From<crate::bytemass::Error> for Error {
    fn from(error: crate::bytemass::Error) -> Self {
        Self::Invalid(error.to_string())
    }
}

impl From<crate::codecs::Error> for Error {
    fn from(error: crate::codecs::Error) -> Self {
        Self::Invalid(error.to_string())
    }
}

/// Lint one local Parquet file for the settings `target` would change.
///
/// `target` defaults to the writer the footer's `created_by` names. When
/// `blob_name` is given, emitted suggestions carry that blob name instead of
/// `blobs/file/{path}`.
///
/// # Errors
/// Fails when `path` cannot be read, `blob_name` is not a valid blob name, or
/// the file is not valid Parquet.
pub fn lint(
    path: &Path,
    target: Option<Target>,
    blob_name: Option<&str>,
) -> Result<Vec<v1::Suggestion>, Error> {
    lint_configured(
        path,
        blob_name,
        Options {
            target,
            ..Options::default()
        },
    )
}

/// Lint one local Parquet file with explicit [`Options`].
///
/// # Errors
/// Fails when `path` cannot be read, `blob_name` is not a valid blob name, or
/// the file is not valid Parquet.
pub fn lint_configured(
    path: &Path,
    blob_name: Option<&str>,
    options: Options,
) -> Result<Vec<v1::Suggestion>, Error> {
    let blob = match blob_name {
        Some(name) => name.to_owned(),
        None => {
            let text = path
                .to_str()
                .ok_or_else(|| Error::Invalid(format!("{} is not a UTF-8 path", path.display())))?;
            v1::name::blob_name(text)
        }
    };
    let bytes = Bytes::from(std::fs::read(path).map_err(ParquetError::Io)?);
    lint_bytes_configured(bytes, &blob, options)
}

/// Lint one in-memory Parquet file for the settings `target` would change.
///
/// # Errors
/// Fails when `blob_name` is not a valid blob name or `bytes` is not valid
/// Parquet.
pub fn lint_bytes(
    bytes: Bytes,
    blob_name: &str,
    target: Option<Target>,
) -> Result<Vec<v1::Suggestion>, Error> {
    lint_bytes_configured(
        bytes,
        blob_name,
        Options {
            target,
            ..Options::default()
        },
    )
}

/// Lint one in-memory Parquet file with explicit [`Options`].
///
/// # Errors
/// Fails when `blob_name` is not a valid blob name or `bytes` is not valid
/// Parquet.
pub fn lint_bytes_configured(
    bytes: Bytes,
    blob_name: &str,
    options: Options,
) -> Result<Vec<v1::Suggestion>, Error> {
    let size_bytes = bytes.len() as u64;
    let (parquet, footer_bytes) = ParquetSample::new(bytes)?;
    let mut measured =
        crate::bytemass::measure_metadata(blob_name, size_bytes, footer_bytes, parquet.metadata())?;
    for column in &mut measured.columns {
        column.size_bytes = measured.blob.size_bytes;
    }
    let target = options
        .target
        .unwrap_or_else(|| Target::from_writer(measured.blob.writer.as_deref()));
    let verified = lint_columns(&parquet, &measured, target, options.noise_floor_bytes)?;
    Ok(emit(&verified, target))
}

/// One measured column and its decoded sample: what a rule detects and
/// measures.
pub(crate) struct ColumnSample<'a> {
    blob: &'a v1::Blob,
    leaf: &'a str,
    column: &'a v1::Column,
    mass: &'a v1::Bytemass,
    /// Target engine this lint pass is pricing remedies for.
    target: Target,
    /// The in-memory Parquet sample, so a rule can read raw pages or typed
    /// column readers without touching disk.
    parquet: &'a ParquetSample,
    /// The sample's leaf index in that file's schema.
    column_index: usize,
    /// The representative row group's whole chunk, one cell per row, in the
    /// vector of the leaf's physical type; decoded on the first value rule that
    /// asks, and empty for a leaf no rule re-encodes (`BOOLEAN`, `INT96`).
    // aipnaming: allow(aip-140/plural)
    cells: OnceCell<DecodedCells>,
    /// A Parquet error from the infallible value accessors, surfaced once the
    /// rule that triggered it has run.
    error: RefCell<Option<Error>>,
    /// The first few non-null byte values, read from one small page batch when
    /// a text rule can reject the column without decoding the whole chunk.
    // aipnaming: allow(aip-140/plural)
    prefix_bytes: OnceCell<Vec<ByteArray>>,
    /// The sample chunk's pages, read from the file once and shared by the
    /// codec, page-size, fell-back, and dictionary-cardinality checks.
    // aipnaming: allow(aip-140/plural)
    pages: OnceCell<Vec<ChunkPage>>,
    /// Whether the sample chunk's data pages fell back to PLAIN, once the page
    /// headers have answered for a footer that counts no page encodings.
    fell_back_cache: Cell<Option<bool>>,
    /// The fraction of non-null values that are distinct, hashed once and
    /// reused by the dictionary-like and Delta rules.
    distinct_fraction: Cell<Option<f64>>,
    /// A `FIXED_LEN_BYTE_ARRAY` leaf's value width.
    fixed_len: Option<i32>,
    /// The sample chunk's real on-disk compressed bytes.
    chunk_compressed_bytes: u64,
    /// The sample chunk wrote a dictionary page.
    chunk_has_dictionary: bool,
    /// The sample chunk's non-null value count from the footer.
    chunk_non_null: u64,
    /// The footer records the sample chunk's null count, so `chunk_non_null` is
    /// a non-null count rather than every value.
    non_null_recorded: bool,
    /// Exact `BYTE_ARRAY` min/max values recorded in the footer.
    byte_bounds: Vec<ByteArray>,
    /// The sample chunk's recorded `INT64` value range, when the footer holds
    /// one.
    int64_bounds: Option<(i64, i64)>,
    /// The sample chunk's recorded `FIXED_LEN_BYTE_ARRAY` value bounds, when the
    /// footer holds them.
    fixed_bounds: Option<(Vec<u8>, Vec<u8>)>,
    /// Bytes from the sample chunk's dictionary page offset to its first data
    /// page.
    chunk_dictionary_page_size: Option<usize>,
    /// The sample chunk's data pages include PLAIN beside a dictionary
    /// encoding; `None` when the footer records no page encoding stats.
    chunk_fell_back: Option<bool>,
    /// Bytes the sample chunk's recorded `min_value` and `max_value` hold
    /// beyond the 64-byte truncation length.
    stats_excess_bytes: u64,
    text_bpv: f64,
}

/// The values a byte-array arm writes: variable-length bytes, or fixed-length
/// bytes of the leaf's declared width.
fn bytes_values<'a>(
    cells: &'a [Option<ByteArray>],
    physical: &str,
    fixed_len: Option<i32>,
) -> Option<Values<'a>> {
    if cells.is_empty() {
        return None;
    }
    match physical {
        "BYTE_ARRAY" => Some(Values::Bytes(cells)),
        "FIXED_LEN_BYTE_ARRAY" => fixed_len.map(|width| Values::FixedLen(width, cells)),
        _ => None,
    }
}

impl<'a> ColumnSample<'a> {
    /// The sample `column` decodes to in `parquet`'s sample row group, with its
    /// cells left for the first rule that reads them. `None` when the column
    /// has no leaf in the file, its footer lacks the counts, or the sample has
    /// no non-null value.
    fn read(
        parquet: &'a ParquetSample,
        blob: &'a v1::Blob,
        column: &'a v1::Column,
        column_index: usize,
        target: Target,
    ) -> Result<Option<Self>, Error> {
        let Some(leaf) = parquet.leaf(column_index) else {
            return Ok(None);
        };
        let Some(mass) = column.mass.as_ref() else {
            return Ok(None);
        };
        let chunk = parquet.chunk_facts(column_index)?;
        if chunk.non_null_value_count == 0 {
            return Ok(None);
        }
        let Some(text_bpv) = text_bpv(&chunk, mass) else {
            return Ok(None);
        };
        Ok(Some(Self {
            blob,
            leaf,
            column,
            mass,
            target,
            parquet,
            column_index,
            cells: OnceCell::new(),
            error: RefCell::new(None),
            prefix_bytes: OnceCell::new(),
            pages: OnceCell::new(),
            fell_back_cache: Cell::new(None),
            distinct_fraction: Cell::new(None),
            fixed_len: chunk.fixed_len,
            chunk_compressed_bytes: chunk.compressed_bytes,
            chunk_has_dictionary: chunk.dictionary.present,
            chunk_non_null: chunk.non_null_value_count,
            non_null_recorded: chunk.non_null_recorded,
            byte_bounds: chunk.byte_bounds,
            int64_bounds: chunk.int64_bounds,
            fixed_bounds: chunk.fixed_bounds,
            chunk_dictionary_page_size: chunk
                .dictionary
                .page_size
                .and_then(|bytes| usize::try_from(bytes).ok()),
            chunk_fell_back: chunk.dictionary.fell_back,
            stats_excess_bytes: chunk.stats_excess_bytes,
            text_bpv,
        }))
    }

    /// The sample's cells, decoded once on the first value rule that asks. A
    /// decode error is held for the caller that runs the rule, so the accessor
    /// stays infallible: a rule never sees a corrupt chunk as values.
    fn decoded(&self) -> &DecodedCells {
        self.cells
            .get_or_init(|| match self.parquet.decode_cells(self.column_index) {
                Ok(cells) => cells,
                Err(error) => {
                    let _ = self.error.replace(Some(error));
                    DecodedCells::None
                }
            })
    }

    /// The decode error a value accessor recorded, if any.
    fn take_error(&self) -> Result<(), Error> {
        match self.error.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// The first [`PREFIX_VALUES`] non-null byte values, so a text rule can
    /// reject a column without decoding its whole chunk. Read from the chunk's
    /// first pages when no rule has decoded the cells yet.
    pub(super) fn prefix_bytes(&self) -> &[ByteArray] {
        if !self.byte_bounds.is_empty() && self.cells.get().is_none() {
            return &self.byte_bounds;
        }
        self.prefix_bytes.get_or_init(|| {
            if let Some(DecodedCells::Bytes(cells)) = self.cells.get() {
                return cells
                    .iter()
                    .flatten()
                    .take(PREFIX_VALUES)
                    .cloned()
                    .collect();
            }
            match self
                .parquet
                .decode_prefix_bytes(self.column_index, PREFIX_VALUES)
            {
                Ok(prefix) => prefix,
                Err(error) => {
                    let _ = self.error.replace(Some(error));
                    Vec::new()
                }
            }
        })
    }

    /// Whether the leaf is a `BYTE_ARRAY`, the physical type the text rules
    /// read.
    fn byte_array(&self) -> bool {
        self.column.physical_data_type.as_deref() == Some("BYTE_ARRAY")
    }

    /// The leaf's physical type, as the footer spells it.
    fn physical(&self) -> &str {
        self.column
            .physical_data_type
            .as_deref()
            .unwrap_or_default()
    }

    /// The values one arm writes, in the leaf's physical shape. `None` for a
    /// leaf no rule re-encodes, so a rule that needs values never prices one.
    fn values(&self) -> Option<Values<'_>> {
        match self.decoded() {
            DecodedCells::Bytes(cells) => bytes_values(cells, self.physical(), self.fixed_len),
            DecodedCells::Int32(cells) if !cells.is_empty() => Some(Values::Int32(cells)),
            DecodedCells::Int64(cells) if !cells.is_empty() => Some(Values::Int64(cells)),
            DecodedCells::Float(cells) if !cells.is_empty() => Some(Values::Float(cells)),
            DecodedCells::Double(cells) if !cells.is_empty() => Some(Values::Double(cells)),
            _ => None,
        }
    }

    /// The decoded byte cells: a byte leaf's values, as the text rules read
    /// them.
    fn cells(&self) -> &[Option<ByteArray>] {
        match self.decoded() {
            DecodedCells::Bytes(cells) => cells,
            _ => &[],
        }
    }

    /// The leaf's `INT64` values, as the narrowing rules read them.
    fn int64s(&self) -> Option<&[Option<i64>]> {
        match self.decoded() {
            DecodedCells::Int64(cells) => Some(cells),
            _ => None,
        }
    }

    /// The leaf's values as `i64`, for the integer rules: an `INT32` widens.
    fn integers(&self) -> Option<Vec<Option<i64>>> {
        match self.decoded() {
            DecodedCells::Int32(cells) if !cells.is_empty() => {
                Some(cells.iter().map(|cell| cell.map(i64::from)).collect())
            }
            DecodedCells::Int64(cells) if !cells.is_empty() => Some(cells.to_vec()),
            _ => None,
        }
    }

    /// The non-null values the sample decoded; 0 for a leaf no rule
    /// re-encodes.
    fn sampled_values(&self) -> usize {
        self.decoded().non_null()
    }

    /// The fraction of sampled non-null values that are distinct within the
    /// chunk (Parquet builds one dictionary per row-group column chunk).
    fn distinct_fraction(&self) -> f64 {
        if let Some(fraction) = self.distinct_fraction.get() {
            return fraction;
        }
        let fraction = self.decoded().distinct_fraction();
        self.distinct_fraction.set(Some(fraction));
        fraction
    }

    /// An upper bound on the distinct fraction, when the chunk's data pages are
    /// all dictionary encoded: every value is an index into the one dictionary
    /// page, so its entry count bounds the distinct values without decoding a
    /// cell.
    pub(super) fn dictionary_distinct_upper_bound(&self) -> Option<f64> {
        if !self.chunk_has_dictionary || self.chunk_non_null == 0 || !self.non_null_recorded {
            return None;
        }
        let pages = self.chunk_pages().ok()?;
        let dictionary = pages.iter().find(|page| !page.data)?;
        let mut data_pages = pages.iter().filter(|page| page.data).peekable();
        data_pages.peek()?;
        if !data_pages.all(|page| {
            matches!(
                page.encoding,
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
            )
        }) {
            return None;
        }
        let entry_bytes = match self.physical() {
            "BYTE_ARRAY" | "INT32" | "FLOAT" => 4,
            "INT64" | "DOUBLE" => 8,
            "FIXED_LEN_BYTE_ARRAY" => usize::try_from(self.fixed_len?).ok()?.max(1),
            _ => return None,
        };
        let max_distinct = dictionary.payload.len() / entry_bytes;
        Some(max_distinct as f64 / self.chunk_non_null as f64)
    }

    /// The sample chunk's recorded `INT64` value range, when its footer holds
    /// one.
    fn int64_bounds(&self) -> Option<(i64, i64)> {
        self.int64_bounds
    }

    /// The sample chunk's recorded `FIXED_LEN_BYTE_ARRAY` bounds, when its
    /// footer holds them.
    fn fixed_bounds(&self) -> Option<(&[u8], &[u8])> {
        self.fixed_bounds
            .as_ref()
            .map(|(first, last)| (first.as_slice(), last.as_slice()))
    }

    /// The sample chunk's pages, read from the in-memory Parquet buffer once.
    pub(super) fn chunk_pages(&self) -> Result<&[ChunkPage], Error> {
        if let Some(pages) = self.pages.get() {
            return Ok(pages.as_slice());
        }
        let pages = self.parquet.chunk_pages(self.column_index)?;
        Ok(self.pages.get_or_init(|| pages).as_slice())
    }

    /// Open a typed column reader on the sample chunk.
    pub(super) fn column_reader(&self) -> Result<Option<ColumnReader>, Error> {
        self.parquet.column_reader(self.column_index)
    }

    /// Whether the sample chunk's own data pages fell back to PLAIN beside a
    /// dictionary. The footer's page encoding stats answer without a page read;
    /// a footer that counts no page encodings leaves it to the page headers.
    fn fell_back(&self) -> bool {
        if let Some(fell_back) = self.fell_back_cache.get() {
            return fell_back;
        }
        let fell_back = match self.chunk_fell_back {
            Some(recorded) => recorded,
            None => self.pages_show_fallback(),
        };
        self.fell_back_cache.set(Some(fell_back));
        fell_back
    }

    /// Whether the chunk's own data pages mix PLAIN with a dictionary encoding.
    fn pages_show_fallback(&self) -> bool {
        if !self.chunk_has_dictionary {
            return false;
        }
        let Ok(pages) = self.chunk_pages() else {
            return false;
        };
        let mut plain = false;
        let mut dictionary = false;
        for page in pages.iter().filter(|page| page.data) {
            match page.encoding {
                Encoding::PLAIN => plain = true,
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => dictionary = true,
                _ => {}
            }
        }
        plain && dictionary
    }

    /// The uncompressed dictionary page byte length from the sample chunk's
    /// page headers, falling back to the on-disk dictionary span if pages are
    /// unreadable. `parquet-rs`'s `dictionary_page_size_limit` compares against
    /// uncompressed dictionary bytes.
    pub(super) fn uncompressed_dictionary_page_size(&self) -> Option<usize> {
        self.chunk_pages()
            .ok()
            .and_then(|pages| pages.iter().find(|page| !page.data))
            .map(|page| page.payload.len())
            .filter(|bytes| *bytes > 0)
            .or_else(|| self.chunk_dictionary_page_size.filter(|bytes| *bytes > 0))
    }

    /// The dictionary page size limit that reproduces the sample chunk's own
    /// behavior. A chunk that wrote a dictionary page and never fell back must
    /// not fall back in the control either, or the arms would compare a
    /// dictionary against PLAIN and credit a rewrite with the fallback's loss; a
    /// chunk that did fall back hit its writer's limit, which the uncompressed
    /// dictionary page it had written by then approximates. `None` keeps
    /// parquet-rs's 1 MiB default.
    fn dictionary_page_size_limit(&self) -> Option<usize> {
        match (self.chunk_has_dictionary, self.fell_back()) {
            (true, false) => Some(usize::MAX),
            (true, true) => self.uncompressed_dictionary_page_size(),
            (false, _) => None,
        }
    }

    /// The settings that reproduce this chunk's own storage: its dictionary
    /// state and page limit, the recorded `encoding`, and the 1.0 page version
    /// a footer without one records.
    fn source_settings(&self, encoding: Option<Encoding>) -> Settings {
        Settings {
            dictionary: self.chunk_has_dictionary,
            dictionary_page_size_limit: self.dictionary_page_size_limit(),
            data_page_size_limit: None,
            encoding,
            version: parquet::file::properties::WriterVersion::PARQUET_1_0,
        }
    }

    /// The rows and row groups the sample covers.
    fn coverage(&self) -> Coverage {
        self.parquet.coverage()
    }
}

/// The sample chunk's bytes per non-null value, or per footer value when the
/// representative chunk is empty.
fn text_bpv(chunk: &ChunkFacts, mass: &v1::Bytemass) -> Option<f64> {
    if chunk.compressed_bytes > 0 && chunk.non_null_value_count > 0 {
        return Some(chunk.compressed_bytes as f64 / chunk.non_null_value_count as f64);
    }
    let compressed_bytes = mass.compressed_bytes?;
    let value_count = mass.value_count?;
    let non_null_values = match mass.null_count {
        Some(nulls) => value_count.saturating_sub(nulls),
        None => value_count,
    };
    (non_null_values > 0).then(|| compressed_bytes as f64 / non_null_values as f64)
}

/// What one rule's control proved about one column.
pub(crate) struct Finding {
    pub(crate) message: String,
    pub(crate) measure: Measure,
    /// The rule-specific values its target's setting needs.
    pub(crate) detail: Detail,
}

/// The rule-specific values a target's setting names.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Detail {
    /// The setting needs nothing beyond the leaf name.
    #[default]
    Plain,
    /// Numeric text, and whether any value spells a decimal.
    Numeric { doubles: bool },
    /// A decimal leaf narrowed to an `INT32` or an `INT64`.
    Decimal { int64: bool },
}

/// Where a rule's knob lives for a target.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Scope {
    /// A per-column option: one suggestion per column.
    Column,
    /// A file- or table-wide option: one suggestion for all verified columns.
    File,
}

/// A rule's controlled measurement of its rewrite.
pub(crate) type Measure = fn(&ColumnSample<'_>) -> Result<Option<Measurement>, Error>;

/// A rule: the detection that makes a column a candidate, the control that
/// verifies it, and the settings its rewrite names.
pub(crate) struct Rule {
    pub(crate) id: &'static str,
    /// The rule reads the leaf's decoded values. Such a rule runs on scalar
    /// leaves only, because a repeated leaf's values are nested; a rule that
    /// reads only page headers, raw page bytes, or footer facts runs on any
    /// leaf, repeated ones included.
    pub(crate) values: bool,
    pub(crate) detect: fn(&ColumnSample<'_>) -> Option<Finding>,
    /// Where the rule's knob lives on `target`; `None` when the target has no
    /// setting for it.
    pub(crate) scope: fn(Target, Choice) -> Option<Scope>,
    /// The target's setting for the rule's verified columns: one column for a
    /// per-column knob, the whole group for a file-wide one.
    pub(crate) setting: fn(Target, &[&Verified<'_>]) -> Option<String>,
}

/// A verified saving, ready to become a suggestion.
pub(crate) struct Verified<'a> {
    pub(crate) rule: &'static str,
    pub(crate) blob: &'a v1::Blob,
    pub(crate) leaf: &'a str,
    pub(crate) column: &'a v1::Column,
    pub(crate) coverage: Coverage,
    pub(crate) message: String,
    pub(crate) saving: u64,
    pub(crate) detail: Detail,
    pub(crate) choice: Choice,
    pub(crate) timing: CodecTiming,
}

/// The rules, in priority order. The first that detects a column and verifies
/// a saving claims it, so a column's bytes are priced once and two rules never
/// count the same saving.
///
/// The rules that change a column's type (`uuid-text`, `base64-text`,
/// `text-timestamp`, `int96-timestamp`, `numeric-text`, `int64-narrow`,
/// `decimal-narrow`) outrank `codec`, because a value stored at a width or in a
/// shape it does not need beats any codec. `codec` outranks `page-size`: a
/// weaker codec is the larger win, while a zstd chunk's tiny pages still earn
/// it. `delta-integer` outranks the narrowing rules because packed deltas on a
/// dense column beat a narrower plain width; the narrowing rules outrank the
/// dictionary rules because a dictionary is only what a writer reaches for
/// after the width is decided. `delta-text-encoding` follows the dictionary
/// rules — a dictionary is the writer's own answer to repeated text — and
/// `dictionary-fallback` follows it, since a fallen-back chunk is first a
/// dictionary question. `stats-truncated` is orthogonal: it reads only the
/// footer and claims nothing.
pub(crate) const RULES: &[Rule] = &[
    Rule {
        id: UUID_TEXT_RULE,
        values: true,
        detect: uuid::detect,
        scope: uuid::scope,
        setting: uuid::setting,
    },
    Rule {
        id: BASE64_TEXT_RULE,
        values: true,
        detect: base64::detect,
        scope: base64::scope,
        setting: base64::setting,
    },
    Rule {
        id: TEXT_TIMESTAMP_RULE,
        values: true,
        detect: text_timestamp::detect,
        scope: text_timestamp::scope,
        setting: text_timestamp::setting,
    },
    Rule {
        id: INT96_TIMESTAMP_RULE,
        values: true,
        detect: int96::detect,
        scope: int96::scope,
        setting: int96::setting,
    },
    Rule {
        id: NUMERIC_TEXT_RULE,
        values: true,
        detect: numeric_text::detect,
        scope: numeric_text::scope,
        setting: numeric_text::setting,
    },
    Rule {
        id: INT64_NARROW_RULE,
        values: true,
        detect: int64_narrow::detect,
        scope: int64_narrow::scope,
        setting: int64_narrow::setting,
    },
    Rule {
        id: DECIMAL_NARROW_RULE,
        values: true,
        detect: decimal_narrow::detect,
        scope: decimal_narrow::scope,
        setting: decimal_narrow::setting,
    },
    Rule {
        id: CODEC_RULE,
        values: false,
        detect: codec::detect,
        scope: codec::scope,
        setting: codec::setting,
    },
    Rule {
        id: PAGE_SIZE_RULE,
        values: true,
        detect: page_size::detect,
        scope: page_size::scope,
        setting: page_size::setting,
    },
    Rule {
        id: DELTA_INTEGER_RULE,
        values: true,
        detect: delta_integer::detect,
        scope: delta_integer::scope,
        setting: delta_integer::setting,
    },
    Rule {
        id: DELTA_TEXT_ENCODING_RULE,
        values: true,
        detect: delta_text::detect,
        scope: delta_text::scope,
        setting: delta_text::setting,
    },
    Rule {
        id: DICTIONARY_UNIQUE_RULE,
        values: true,
        detect: dictionary::detect_unique,
        scope: dictionary::unique_scope,
        setting: dictionary::unique_setting,
    },
    Rule {
        id: DICTIONARY_MISSING_RULE,
        values: true,
        detect: dictionary::detect_missing,
        scope: dictionary::missing_scope,
        setting: dictionary::missing_setting,
    },
    Rule {
        id: DICTIONARY_FALLBACK_RULE,
        values: true,
        detect: dictionary_fallback::detect,
        scope: dictionary_fallback::scope,
        setting: dictionary_fallback::setting,
    },
    Rule {
        id: STATS_TRUNCATED_RULE,
        values: false,
        detect: stats::detect,
        scope: stats::scope,
        setting: stats::setting,
    },
];

/// The rule with this id, when this build has it.
fn rule(id: &str) -> Option<&'static Rule> {
    RULES.iter().find(|rule| rule.id == id)
}

/// Detect and measure every rule, in priority order, over the sample's
/// columns.
fn lint_columns<'a>(
    parquet: &'a ParquetSample,
    measured: &'a crate::bytemass::MeasuredFile,
    target: Target,
    noise_floor_bytes: u64,
) -> Result<Vec<Verified<'a>>, Error> {
    let large_file = measured
        .blob
        .size_bytes
        .is_some_and(|bytes| bytes >= LARGE_FILE_BYTES);
    let mut claimed = vec![false; measured.columns.len()];
    let mut verified = Vec::new();

    for (at, column) in measured.columns.iter().enumerate() {
        if large_file && !clears_noise_floor(column, noise_floor_bytes) {
            continue;
        }
        let Some(sample) = ColumnSample::read(parquet, &measured.blob, column, at, target)? else {
            continue;
        };
        let outcomes = [
            first_rule(&sample, target, noise_floor_bytes, &mut claimed[at])?,
            stats_outcome(&sample, target, noise_floor_bytes)?,
        ];
        for outcome in outcomes.into_iter().flatten() {
            verified.push(Verified {
                rule: outcome.rule,
                blob: sample.blob,
                leaf: sample.leaf,
                column: sample.column,
                coverage: sample.coverage(),
                message: outcome.message,
                saving: outcome.saving,
                detail: outcome.detail,
                choice: outcome.choice,
                timing: outcome.timing,
            });
        }
    }

    Ok(verified)
}

/// The first rule that detects `sample` and proves a saving, if any.
fn first_rule(
    sample: &ColumnSample<'_>,
    target: Target,
    noise_floor_bytes: u64,
    claimed: &mut bool,
) -> Result<Option<Outcome>, Error> {
    if *claimed {
        return Ok(None);
    }
    let scalar = sample.column.max_repetition_level == Some(0);
    for rule in RULES.iter().filter(|rule| rule.id != STATS_TRUNCATED_RULE) {
        if rule.values && !scalar {
            continue;
        }
        if (rule.scope)(target, Choice::None).is_none() {
            continue;
        }
        let outcome = measure_rule(rule, sample, target, noise_floor_bytes)?;
        // A value rule may have hit a corrupt chunk while detecting; surface it
        // rather than letting the next rule read an empty sample.
        sample.take_error()?;
        let Some(outcome) = outcome else {
            continue;
        };
        *claimed = true;
        return Ok(Some(outcome));
    }
    sample.take_error()?;
    Ok(None)
}

/// `stats-truncated`, the one rule that does not claim its column.
fn stats_outcome(
    sample: &ColumnSample<'_>,
    target: Target,
    noise_floor_bytes: u64,
) -> Result<Option<Outcome>, Error> {
    let Some(rule) = rule(STATS_TRUNCATED_RULE) else {
        return Ok(None);
    };
    if (rule.scope)(target, Choice::None).is_none() {
        return Ok(None);
    }
    let outcome = measure_rule(rule, sample, target, noise_floor_bytes)?;
    sample.take_error()?;
    Ok(outcome)
}

/// One rule's detection and control over `sample`, when the control proves a
/// saving its target can name.
fn measure_rule(
    rule: &Rule,
    sample: &ColumnSample<'_>,
    target: Target,
    noise_floor_bytes: u64,
) -> Result<Option<Outcome>, Error> {
    let finding = (rule.detect)(sample);
    // Detection is what decodes a column's cells, so a corrupt chunk surfaces
    // here, before the control could measure an empty sample.
    sample.take_error()?;
    let Some(finding) = finding else {
        return Ok(None);
    };
    let Some(measurement) = (finding.measure)(sample)? else {
        return Ok(None);
    };
    // The winning arm is the rule's own choice, and a target with no setting
    // for it has nothing to suggest: the column stays free for the rules below.
    if (rule.scope)(target, measurement.choice).is_none() {
        return Ok(None);
    }
    let Some(saving) = saving(&measurement, compressed_bytes(sample.column)) else {
        return Ok(None);
    };
    Ok(Some(Outcome {
        rule: rule.id,
        message: verdict_message(&finding.message, &measurement, saving, noise_floor_bytes),
        saving,
        detail: finding.detail,
        choice: measurement.choice,
        timing: measurement.timing,
    }))
}

/// One rule's verified win over one column.
struct Outcome {
    rule: &'static str,
    message: String,
    saving: u64,
    detail: Detail,
    choice: Choice,
    timing: CodecTiming,
}

/// The candidate's conservative saving, when the control proves one.
fn saving(measurement: &Measurement, compressed_bytes: u64) -> Option<u64> {
    if let Some(saving) = measurement.exact_saving {
        return (saving > 0).then_some(saving);
    }
    if measurement.ratio_low <= 0.0 {
        return None;
    }
    let saving = (compressed_bytes as f64 * measurement.ratio_low)
        .round()
        .max(0.0) as u64;
    (saving > 0).then_some(saving)
}

/// The detection evidence and the control's verdict, in one line.
fn verdict_message(
    headline: &str,
    measurement: &Measurement,
    saving: u64,
    noise_floor_bytes: u64,
) -> String {
    let low = measurement.ratio_low * 100.0;
    let high = measurement.ratio_high * 100.0;
    let share = if (high - low).abs() < 0.5 {
        format!("{low:.0}%")
    } else {
        format!("{low:.0}%-{high:.0}%")
    };
    let mut message = format!("{headline}; {share} smaller at {}", measurement.levels);
    if noise_floor_bytes > 0 && saving < noise_floor_bytes {
        let floor = if noise_floor_bytes.is_multiple_of(1024) {
            format!("{} KiB", noise_floor_bytes / 1024)
        } else {
            format!("{noise_floor_bytes}-byte")
        };
        message.push_str(&format!(
            "; {saving} bytes is below the {floor} noise floor"
        ));
    }
    message
}

/// Sort the verified columns by saving and turn them into suggestions.
fn emit(verified: &[Verified<'_>], target: Target) -> Vec<v1::Suggestion> {
    let mut suggestions = Vec::new();
    for entry in verified {
        let Some(rule) = rule(entry.rule) else {
            continue;
        };
        if (rule.scope)(target, entry.choice) != Some(Scope::Column) {
            continue;
        }
        if let Some(setting) = (rule.setting)(target, &[entry]) {
            suggestions.push(column_suggestion(entry, setting));
        }
    }
    for rule in RULES {
        let entries: Vec<&Verified<'_>> = verified
            .iter()
            .filter(|entry| {
                entry.rule == rule.id && (rule.scope)(target, entry.choice) == Some(Scope::File)
            })
            .collect();
        if entries.is_empty() {
            continue;
        }
        if let Some(setting) = (rule.setting)(target, &entries) {
            suggestions.push(file_suggestion(rule.id, &entries, setting));
        }
    }
    suggestions.sort_by(|left, right| {
        right
            .savings_bytes
            .cmp(&left.savings_bytes)
            .then_with(|| left.name.cmp(&right.name))
    });
    suggestions
}

/// One per-column suggestion.
fn column_suggestion(entry: &Verified<'_>, remedy: String) -> v1::Suggestion {
    v1::Suggestion {
        name: v1::name::suggestion(&entry.blob.name, entry.leaf, entry.rule),
        rule: entry.rule.to_string(),
        column: entry.leaf.to_string(),
        table: entry.column.table.clone(),
        sample_rate: entry.column.sample_rate,
        size_bytes: entry.column.size_bytes,
        writer: entry.blob.writer.clone(),
        message: entry.message.clone(),
        remedy,
        savings_bytes: Some(entry.saving),
        sample_row_count: Some(entry.coverage.row_count),
        sample_row_group_count: Some(entry.coverage.row_group_count),
        source_compress_megabytes_per_second: entry.timing.source_compress_megabytes_per_second,
        source_decompress_megabytes_per_second: entry.timing.source_decompress_megabytes_per_second,
        target_compress_megabytes_per_second: entry.timing.target_compress_megabytes_per_second,
        target_decompress_megabytes_per_second: entry.timing.target_decompress_megabytes_per_second,
    }
}

/// One file- or table-wide suggestion over every verified column of a rule.
fn file_suggestion(
    rule_id: &'static str,
    entries: &[&Verified<'_>],
    remedy: String,
) -> v1::Suggestion {
    let first = entries[0];
    let saving: u64 = entries.iter().map(|entry| entry.saving).sum();
    let timing = combined_timing(entries);
    let message = match entries.len() {
        1 => format!("{}: {}", first.leaf, first.message),
        count => format!(
            "{count} columns ({}): saves {saving} bytes across file",
            leaf_list(entries)
        ),
    };
    v1::Suggestion {
        name: v1::name::blob_suggestion(&first.blob.name, rule_id),
        rule: rule_id.to_string(),
        column: String::new(),
        table: first.column.table.clone(),
        sample_rate: first.column.sample_rate,
        size_bytes: first.column.size_bytes,
        writer: first.blob.writer.clone(),
        message,
        remedy,
        savings_bytes: Some(saving),
        sample_row_count: Some(first.coverage.row_count),
        sample_row_group_count: Some(first.coverage.row_group_count),
        source_compress_megabytes_per_second: timing.source_compress_megabytes_per_second,
        source_decompress_megabytes_per_second: timing.source_decompress_megabytes_per_second,
        target_compress_megabytes_per_second: timing.target_compress_megabytes_per_second,
        target_decompress_megabytes_per_second: timing.target_decompress_megabytes_per_second,
    }
}

/// Combine per-column codec throughputs into a file-wide byte-weighted harmonic
/// mean (total bytes divided by total time).
fn combined_timing(entries: &[&Verified<'_>]) -> CodecTiming {
    CodecTiming {
        source_compress_megabytes_per_second: weighted_rate(entries, |t| {
            t.source_compress_megabytes_per_second
        }),
        source_decompress_megabytes_per_second: weighted_rate(entries, |t| {
            t.source_decompress_megabytes_per_second
        }),
        target_compress_megabytes_per_second: weighted_rate(entries, |t| {
            t.target_compress_megabytes_per_second
        }),
        target_decompress_megabytes_per_second: weighted_rate(entries, |t| {
            t.target_decompress_megabytes_per_second
        }),
    }
}

fn weighted_rate(
    entries: &[&Verified<'_>],
    pick: impl Fn(&CodecTiming) -> Option<f64>,
) -> Option<f64> {
    let mut total_bytes = 0.0;
    let mut total_seconds = 0.0;
    for entry in entries {
        let Some(rate) = pick(&entry.timing).filter(|rate| *rate > 0.0) else {
            continue;
        };
        let bytes = uncompressed_bytes(entry.column).max(1) as f64;
        total_bytes += bytes;
        total_seconds += bytes / rate;
    }
    (total_seconds > 0.0).then(|| ((total_bytes / total_seconds) * 10.0).round() / 10.0)
}

/// Up to three column names, then `...` when more columns share the setting.
fn leaf_list(entries: &[&Verified<'_>]) -> String {
    let names: Vec<&str> = entries.iter().take(3).map(|entry| entry.leaf).collect();
    let mut list = names.join(", ");
    if entries.len() > names.len() {
        list.push_str(", ...");
    }
    list
}

/// `leaf` as a Python string literal: a pyarrow setting takes its column keys
/// as a dict literal, so a dotted, colon-bearing, or `@` name is quoted, and a
/// backslash or quote inside one is escaped.
pub(crate) fn py_string(leaf: &str) -> String {
    let mut literal = String::with_capacity(leaf.len() + 2);
    literal.push('\'');
    for ch in leaf.chars() {
        if matches!(ch, '\\' | '\'') {
            literal.push('\\');
        }
        literal.push(ch);
    }
    literal.push('\'');
    literal
}

/// Quote a dotted Parquet leaf path for Spark/Delta SQL: each segment in
/// backticks, doubling any literal backtick inside a segment.
pub(crate) fn spark_path(leaf: &str) -> String {
    leaf.split('.')
        .map(|segment| format!("`{}`", segment.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}

/// The column's compressed bytes, as its footer mass records them.
fn compressed_bytes(column: &v1::Column) -> u64 {
    column
        .mass
        .as_ref()
        .and_then(|mass| mass.compressed_bytes)
        .unwrap_or(0)
}

/// The column's uncompressed bytes, as its footer mass records them.
fn uncompressed_bytes(column: &v1::Column) -> u64 {
    column
        .mass
        .as_ref()
        .and_then(|mass| mass.uncompressed_bytes)
        .unwrap_or(0)
}

/// Whether a column's chunk holds at least the noise floor. A column below it
/// cannot earn a win that could be told from noise, so a wide file's null or
/// short leaves never reach a rule.
fn clears_noise_floor(column: &v1::Column, noise_floor_bytes: u64) -> bool {
    column
        .mass
        .as_ref()
        .and_then(|mass| mass.compressed_bytes)
        .is_none_or(|bytes| bytes >= noise_floor_bytes)
}
