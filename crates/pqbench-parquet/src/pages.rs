//! The encoded pages a NONE-compressed Parquet file holds.
//!
//! [`parse_pages`] reads an in-memory Parquet file and copies every page
//! payload out: the bytes a codec compresses, with no value decoding. Only
//! uncompressed input is accepted, because a compressed page's payload is the
//! codec's own output, not the encoded values a sweep compares.

use parquet::basic::Compression;
use parquet::column::page::Page as ParquetPage;
use parquet::column::page::PageReader;
use parquet::file::reader::{FileReader, SerializedFileReader};

use crate::footer::Error;

/// One encoded page: the payload a codec compresses, plus its metadata.
#[derive(Debug, Clone)]
pub struct Page {
    /// The encoded values for this page (uncompressed; NONE input).
    pub payload: Vec<u8>,
    /// Number of values in this page.
    pub value_count: u32,
    /// True for a dictionary page (first page of a dictionary-encoded chunk).
    pub dictionary: bool,
}

/// A column chunk: the pages of one column in one row group.
#[derive(Debug)]
pub struct ColumnChunk {
    /// Column path in schema form, e.g. `content` or `a.b`.
    pub column: String,
    pub pages: Vec<Page>,
}

/// A parsed parquet file: one chunk per column per row group.
#[derive(Debug)]
pub struct ParquetFile {
    pub chunks: Vec<ColumnChunk>,
}

/// Extract the encoded pages of a parquet file from an in-memory buffer.
///
/// # Errors
/// Returns [`Error`] if `bytes` is not a valid parquet file, or if any column
/// is compressed (only NONE input is supported).
pub fn parse_pages(bytes: &[u8]) -> Result<ParquetFile, Error> {
    let reader = SerializedFileReader::new(bytes::Bytes::copy_from_slice(bytes))?;
    let mut file = ParquetFile { chunks: Vec::new() };
    for rg in 0..reader.num_row_groups() {
        let row_group = reader.get_row_group(rg)?;
        for col in 0..row_group.num_columns() {
            let meta = row_group.metadata().column(col);
            let column = meta.column_path().string();
            let compression = meta.compression();
            if compression != Compression::UNCOMPRESSED {
                return Err(Error::Unsupported(format!(
                    "only NONE (uncompressed) parquet is supported; column {column} is {compression}"
                )));
            }
            let pages = collect_pages(row_group.get_column_page_reader(col)?)?;
            file.chunks.push(ColumnChunk { column, pages });
        }
    }
    Ok(file)
}

fn collect_pages(reader: Box<dyn PageReader>) -> Result<Vec<Page>, Error> {
    let mut out = Vec::new();
    for page in reader {
        let page = page?;
        out.push(create_page(page));
    }
    Ok(out)
}

fn create_page(page: ParquetPage) -> Page {
    Page {
        payload: page.buffer().to_vec(),
        value_count: page.num_values(),
        dictionary: page.is_dictionary_page(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A committed Parquet fixture, read by the tests that assert on real page
    /// and footer bytes rather than on bytes this crate wrote itself.
    fn fixture(name: &str) -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name)
    }

    #[test]
    fn parse_none_file_extracts_pages() {
        let path = fixture("small_reddit_none.parquet");
        let buf = std::fs::read(path).expect("missing NONE fixture");

        let file = parse_pages(&buf).unwrap();
        assert!(!file.chunks.is_empty());
        for chunk in &file.chunks {
            assert!(!chunk.pages.is_empty());
            for page in &chunk.pages {
                assert!(!page.payload.is_empty());
            }
        }
        // The dominant text column should produce multi-MB of pages.
        let total: usize = file
            .chunks
            .iter()
            .flat_map(|c| &c.pages)
            .map(|p| p.payload.len())
            .sum();
        assert!(total > 1_000_000, "total payload {total}");
    }

    #[test]
    fn compressed_input_is_rejected_with_clear_error() {
        let path = fixture("small_snappy.parquet");
        let buf = std::fs::read(path).expect("missing snappy fixture");
        let err = parse_pages(&buf).unwrap_err();
        assert!(
            err.to_string().contains("NONE"),
            "expected a clear NONE-only error, got: {err}"
        );
    }
}
