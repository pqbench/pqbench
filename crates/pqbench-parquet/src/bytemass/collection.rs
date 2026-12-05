//! Fold a parsed Parquet footer's column chunks into one record per leaf column.

use std::path::Path;

use parquet::basic::{CompressionCodec, Encoding};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::statistics::Statistics;

use crate::footer::{
    chunk_dictionary, data_page_counts, data_page_encodings, logical_type_text, parse_file,
    parse_tail, stat_text, ChunkDictionary, DataPageCounts, TailMetadata,
};
use crate::v1;

use super::{Error, MeasuredFile};

/// Measure the local file at `path` as the blob `name`.
///
/// # Errors
/// Fails when `name` is not a blob name or the file's footer is not valid
/// Parquet.
pub fn measure_footer(name: &str, path: &Path) -> Result<MeasuredFile, Error> {
    let parts = parse_blob_name(name)?;
    let (metadata, size_bytes, footer_bytes) = parse_file(path)?;
    Ok(fold(name, parts, size_bytes, None, footer_bytes, &metadata))
}

/// Fold an already-parsed Parquet footer into one record per leaf column.
pub(crate) fn measure_metadata(
    name: &str,
    size_bytes: u64,
    footer_bytes: u64,
    metadata: &ParquetMetaData,
) -> Result<MeasuredFile, Error> {
    let parts = parse_blob_name(name)?;
    Ok(fold(name, parts, size_bytes, None, footer_bytes, metadata))
}

/// Measure the local copy at `path` of the remote blob `name`, with the size
/// and storage class the object store reported for that blob.
///
/// # Errors
/// Fails when `name` is not a blob name or the local file's footer is not valid
/// Parquet.
pub fn measure_stat(
    name: &str,
    path: &Path,
    size_bytes: u64,
    storage_class: Option<String>,
) -> Result<MeasuredFile, Error> {
    let parts = parse_blob_name(name)?;
    let (metadata, _, footer_bytes) = parse_file(path)?;
    Ok(fold(
        name,
        parts,
        size_bytes,
        storage_class,
        footer_bytes,
        &metadata,
    ))
}

/// What a suffix read produced.
pub enum TailStep {
    /// The suffix held the whole footer: the blob's measured columns.
    Measured(Box<MeasuredFile>),
    /// The suffix is too short: the object's trailing bytes in this count are
    /// needed.
    NeedTail(u64),
}

/// Measure the blob `name` from the last bytes of an object of `size_bytes`.
///
/// # Errors
/// Fails when `name` is not a blob name or `tail` is not a Parquet footer.
pub fn decode_tail(
    name: &str,
    size_bytes: u64,
    storage_class: Option<String>,
    tail: Vec<u8>,
) -> Result<TailStep, Error> {
    let parts = parse_blob_name(name)?;
    match parse_tail(tail, size_bytes)? {
        TailMetadata::Ready(metadata, footer_bytes) => Ok(TailStep::Measured(Box::new(fold(
            name,
            parts,
            size_bytes,
            storage_class,
            footer_bytes,
            &metadata,
        )))),
        TailMetadata::NeedMore(needed) => Ok(TailStep::NeedTail(needed)),
    }
}

fn parse_blob_name(name: &str) -> Result<(String, String), Error> {
    v1::name::parse_blob(name).ok_or_else(|| Error::Name(format!("{name} is not a blobs/… name")))
}

/// The blob's storage facts and one record per leaf column, in file order.
///
/// The schema's leaves are the file's columns, so the chunks of leaf `index`
/// are the `index`th chunk of every row group.
fn fold(
    name: &str,
    (service, locator): (String, String),
    size_bytes: u64,
    storage_class: Option<String>,
    footer_bytes: u64,
    metadata: &ParquetMetaData,
) -> MeasuredFile {
    let descriptors = metadata.file_metadata().schema_descr().columns();
    let row_group_count = metadata.num_row_groups() as u64;
    let row_count = metadata
        .row_groups()
        .iter()
        .map(|row_group| u64::try_from(row_group.num_rows()).unwrap_or(0))
        .sum();
    let accounted_bytes: u64 = metadata
        .row_groups()
        .iter()
        .flat_map(|row_group| row_group.columns())
        .map(|chunk| u64::try_from(chunk.compressed_size()).unwrap_or(0))
        .sum();
    let unaccounted_bytes = size_bytes.saturating_sub(accounted_bytes);

    let mut columns = Vec::with_capacity(descriptors.len());
    for (index, descriptor) in descriptors.iter().enumerate() {
        let chunks: Vec<&ColumnChunkMetaData> = metadata
            .row_groups()
            .iter()
            .filter_map(|row_group| row_group.columns().get(index))
            .collect();
        columns.push(v1::Column {
            name: v1::name::column(&service, &locator, &descriptor.path().string()),
            position: Some(index as u64),
            physical_data_type: Some(descriptor.physical_type().to_string()),
            max_definition_level: Some(u16::try_from(descriptor.max_def_level()).unwrap_or(0)),
            max_repetition_level: Some(u16::try_from(descriptor.max_rep_level()).unwrap_or(0)),
            row_group_count: Some(row_group_count),
            mass: Some(measure(
                &chunks,
                logical_type_text(descriptor),
                row_count,
                footer_bytes,
                unaccounted_bytes,
            )),
            ..v1::Column::default()
        });
    }
    let blob = v1::Blob {
        name: name.to_string(),
        size_bytes: Some(size_bytes),
        row_count: Some(row_count),
        storage_class,
        writer: metadata.file_metadata().created_by().map(str::to_owned),
        row_group_count: Some(row_group_count),
        column_count: Some(columns.len() as u64),
        ..v1::Blob::default()
    };
    MeasuredFile { blob, columns }
}

/// One column's mass from its chunks. The footer and unaccounted bytes are the
/// file's, so every column of the file carries the same pair.
fn measure(
    chunks: &[&ColumnChunkMetaData],
    logical_type: Option<String>,
    row_count: u64,
    footer_bytes: u64,
    unaccounted_bytes: u64,
) -> v1::Bytemass {
    let compressed_bytes = sum_bytes(chunks, |chunk| chunk.compressed_size());
    let uncompressed_bytes = sum_bytes(chunks, |chunk| chunk.uncompressed_size());
    let value_count = sum_bytes(chunks, |chunk| chunk.num_values());
    let dictionaries: Vec<ChunkDictionary> =
        chunks.iter().map(|chunk| chunk_dictionary(chunk)).collect();
    let page_counts: Vec<Option<DataPageCounts>> =
        chunks.iter().map(|chunk| data_page_counts(chunk)).collect();
    let (distinct_count, first_value, last_value) = single_chunk_facts(chunks);

    let mut mass = v1::Bytemass {
        logical_type,
        compressed_bytes: Some(compressed_bytes),
        uncompressed_bytes: Some(uncompressed_bytes),
        footer_bytes,
        unaccounted_bytes,
        codec: uniform_codec(chunks),
        encodings: encodings(chunks),
        data_encodings: data_encodings(chunks),
        dictionary: dictionaries.iter().any(|dictionary| dictionary.present),
        dictionary_bytes: known_sum(
            dictionaries
                .iter()
                .filter(|dictionary| dictionary.present)
                .map(|dictionary| dictionary.page_size),
        ),
        plain_data_page_count: known_sum(
            page_counts
                .iter()
                .map(|counts| counts.map(|counts| counts.plain_data_page_count)),
        ),
        dictionary_data_page_count: known_sum(
            page_counts
                .iter()
                .map(|counts| counts.map(|counts| counts.dictionary_data_page_count)),
        ),
        page_index: chunks.iter().all(|chunk| {
            chunk.column_index_offset().is_some() && chunk.offset_index_offset().is_some()
        }),
        unencoded_bytes: known_sum(
            chunks
                .iter()
                .map(|chunk| chunk.unencoded_byte_array_data_bytes())
                .map(|bytes| bytes.and_then(|bytes| u64::try_from(bytes).ok())),
        ),
        value_count: Some(value_count),
        null_count: known_sum(
            chunks
                .iter()
                .map(|chunk| chunk.statistics().and_then(Statistics::null_count_opt)),
        ),
        distinct_count,
        first_value,
        last_value,
        ..v1::Bytemass::default()
    };
    mass.bytes_per_value = ratio(mass.compressed_bytes, mass.value_count);
    mass.bytes_per_row = ratio(mass.compressed_bytes, Some(row_count));
    mass.compression_ratio = ratio(mass.uncompressed_bytes, mass.compressed_bytes);
    mass.null_fraction = ratio(mass.null_count, mass.value_count);
    mass.dictionary_fraction = ratio(mass.dictionary_bytes, mass.compressed_bytes);
    mass
}

/// The chunks' byte count of one footer field, non-negative as a `u64`.
fn sum_bytes(chunks: &[&ColumnChunkMetaData], field: impl Fn(&ColumnChunkMetaData) -> i64) -> u64 {
    chunks
        .iter()
        .map(|chunk| u64::try_from(field(chunk)).unwrap_or(0))
        .sum()
}

/// The codec, when every chunk reports the same one.
fn uniform_codec(chunks: &[&ColumnChunkMetaData]) -> Option<String> {
    let first = chunks.first()?;
    let codec = CompressionCodec::from(first.compression());
    chunks
        .iter()
        .all(|chunk| CompressionCodec::from(chunk.compression()) == codec)
        .then(|| codec.to_string())
}

/// The chunks' encoding sets as one set, in first-seen order.
fn encodings(chunks: &[&ColumnChunkMetaData]) -> Vec<String> {
    let mut encodings: Vec<Encoding> = Vec::new();
    for chunk in chunks {
        for encoding in chunk.encodings() {
            if !encodings.contains(&encoding) {
                encodings.push(encoding);
            }
        }
    }
    encodings.iter().map(ToString::to_string).collect()
}

/// The encodings the chunks' data pages use as one set, when every chunk
/// reports them.
fn data_encodings(chunks: &[&ColumnChunkMetaData]) -> Option<Vec<String>> {
    let mut encodings: Vec<String> = Vec::new();
    for chunk in chunks {
        for encoding in data_page_encodings(chunk)? {
            if !encodings.contains(&encoding) {
                encodings.push(encoding);
            }
        }
    }
    (!encodings.is_empty()).then_some(encodings)
}

/// The sum of parts, when every part is known and at least one exists.
fn known_sum(parts: impl IntoIterator<Item = Option<u64>>) -> Option<u64> {
    let mut total: u64 = 0;
    let mut seen = false;
    for part in parts {
        total = total.checked_add(part?)?;
        seen = true;
    }
    seen.then_some(total)
}

/// Distinct, first, and last are file facts only with one chunk: summing
/// distinct counts double-counts values, and the first/last chunk is not the
/// file's bounds unless the data is ordered.
fn single_chunk_facts(
    chunks: &[&ColumnChunkMetaData],
) -> (Option<u64>, Option<String>, Option<String>) {
    let [chunk] = chunks else {
        return (None, None, None);
    };
    let stats = chunk.statistics();
    (
        stats.and_then(Statistics::distinct_count_opt),
        stats.and_then(|stats| stat_text(stats, true)),
        stats.and_then(|stats| stat_text(stats, false)),
    )
}

/// `numerator / denominator`, when the denominator is non-zero.
fn ratio(numerator: Option<u64>, denominator: Option<u64>) -> Option<f64> {
    let denominator = denominator?;
    (denominator > 0).then(|| numerator.unwrap_or(0) as f64 / denominator as f64)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parquet::basic::{
        Compression, ConvertedType, DecimalType, Encoding, IntType, LogicalType, PageType,
        TimeUnit, TimestampType, Type as PhysicalType,
    };
    use parquet::data_type::ByteArray;
    use parquet::file::metadata::{
        ColumnChunkMetaData, ColumnChunkMetaDataBuilder, FileMetaData, PageEncodingStats,
        ParquetMetaDataWriter, RowGroupMetaData,
    };
    use parquet::file::statistics::Statistics;
    use parquet::schema::types::{ColumnDescPtr, SchemaDescriptor, Type};

    use crate::v1;

    use super::*;

    /// A blob name for a footer read; every read here measures the same blob.
    fn name() -> String {
        v1::name::blob_name("/tmp/sample.parquet")
    }

    /// A `BYTE_ARRAY` leaf the spec names `STRING`.
    fn string_leaf() -> Type {
        Type::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
            .with_logical_type(Some(LogicalType::String))
            .build()
            .expect("a valid leaf column")
    }

    /// A chunk of 400 values over `descriptor`, uncompressed, at offset 500.
    fn chunk(descriptor: ColumnDescPtr) -> ColumnChunkMetaDataBuilder {
        ColumnChunkMetaData::builder(descriptor)
            .set_compression(Compression::UNCOMPRESSED)
            .set_encodings(vec![Encoding::PLAIN])
            .set_num_values(400)
            .set_total_compressed_size(1_000)
            .set_total_uncompressed_size(2_000)
            .set_data_page_offset(500)
    }

    /// A footer of `row_group_count` row groups of 400 rows over `leaves`:
    /// `build` makes each leaf's chunk from its descriptor.
    fn write_footer(
        leaves: Vec<Type>,
        row_group_count: usize,
        build: impl Fn(ColumnDescPtr) -> ColumnChunkMetaDataBuilder,
    ) -> Vec<u8> {
        let schema = Type::group_type_builder("schema")
            .with_fields(leaves.into_iter().map(Arc::new).collect())
            .build()
            .expect("a valid schema");
        let descriptor = Arc::new(SchemaDescriptor::new(Arc::new(schema)));
        let row_groups = (0..row_group_count)
            .map(|_| {
                let columns = (0..descriptor.num_columns())
                    .map(|index| {
                        build(descriptor.column(index))
                            .build()
                            .expect("a valid chunk")
                    })
                    .collect();
                RowGroupMetaData::builder(descriptor.clone())
                    .set_num_rows(400)
                    .set_total_byte_size(1_000)
                    .set_column_metadata(columns)
                    .build()
                    .expect("a valid row group")
            })
            .collect();
        let file_metadata = FileMetaData::new(
            1,
            400 * row_group_count as i64,
            Some("test writer".to_string()),
            None,
            descriptor,
            None,
        );
        let metadata = ParquetMetaData::new(file_metadata, row_groups);
        let mut footer = Vec::new();
        ParquetMetaDataWriter::new(&mut footer, &metadata)
            .finish()
            .expect("a written footer");
        footer
    }

    /// The measured file a footer yields when the object is `content_bytes`
    /// long before its footer.
    fn measured(footer: &[u8], content_bytes: u64) -> MeasuredFile {
        let size_bytes = content_bytes + footer.len() as u64;
        match decode_tail(&name(), size_bytes, None, footer.to_vec()).expect("a decoded footer") {
            TailStep::Measured(measured) => *measured,
            TailStep::NeedTail(needed) => panic!("the whole footer is in the tail, not {needed}"),
        }
    }

    /// The one column's mass of a footer of `content_bytes` object bytes.
    fn mass(footer: &[u8], content_bytes: u64) -> v1::Bytemass {
        measured(footer, content_bytes).columns[0]
            .mass
            .clone()
            .expect("a measured mass")
    }

    /// Page encoding counts that mark the chunk's dictionary page and its data
    /// pages: one dictionary page, two dictionary data pages, three plain ones.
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

    /// A footer of one `STRING` chunk with the requested dictionary page
    /// offset, encoding set, and page encoding counts.
    fn dictionary_footer(
        dictionary_page_offset: Option<i64>,
        encodings: Vec<Encoding>,
        page_stats: Option<Vec<PageEncodingStats>>,
    ) -> Vec<u8> {
        write_footer(vec![string_leaf()], 1, |descriptor| {
            let mut chunk = chunk(descriptor)
                .set_encodings(encodings.clone())
                .set_dictionary_page_offset(dictionary_page_offset);
            if let Some(stats) = &page_stats {
                chunk = chunk.set_page_encoding_stats(stats.clone());
            }
            chunk
        })
    }

    #[test]
    fn footer_facts_and_dictionary_cases_come_from_the_footer_alone() {
        let footer = dictionary_footer(
            Some(0),
            vec![Encoding::PLAIN, Encoding::RLE_DICTIONARY],
            Some(page_stats()),
        );
        let measured = measured(&footer, 1_000);
        assert_eq!(measured.blob.name, name());
        assert_eq!(measured.blob.size_bytes, Some(1_000 + footer.len() as u64));
        assert_eq!(measured.blob.row_count, Some(400));
        assert_eq!(measured.blob.row_group_count, Some(1));
        assert_eq!(measured.blob.column_count, Some(1));
        assert_eq!(measured.blob.writer.as_deref(), Some("test writer"));

        let column = &measured.columns[0];
        assert_eq!(v1::Column::parse_name(&column.name).unwrap().2, "s");
        assert_eq!(column.physical_data_type.as_deref(), Some("BYTE_ARRAY"));

        let m = column.mass.as_ref().unwrap();
        assert_eq!(m.logical_type.as_deref(), Some("STRING"));
        assert_eq!(m.codec.as_deref(), Some("UNCOMPRESSED"));
        assert_eq!(m.compressed_bytes, Some(1_000));
        assert_eq!(m.uncompressed_bytes, Some(2_000));
        assert_eq!(m.value_count, Some(400));
        assert_eq!(m.footer_bytes, footer.len() as u64);
        assert_eq!(m.unaccounted_bytes, footer.len() as u64);
        assert_eq!(m.encodings, ["PLAIN", "RLE_DICTIONARY"]);
        assert_eq!(
            m.data_encodings.as_deref(),
            Some(["RLE_DICTIONARY".to_string(), "PLAIN".to_string()].as_slice())
        );
        assert!(m.dictionary);
        assert_eq!(m.dictionary_bytes, None);
        assert_eq!(m.plain_data_page_count, Some(3));
        assert_eq!(m.dictionary_data_page_count, Some(2));
        assert!(!m.page_index);

        let bounded = mass(
            &dictionary_footer(Some(100), vec![Encoding::PLAIN], None),
            1_000,
        );
        assert!(bounded.dictionary);
        assert_eq!(bounded.dictionary_bytes, Some(400));
        assert_eq!(bounded.dictionary_fraction, Some(0.4));

        let enc_only = mass(
            &dictionary_footer(
                None,
                vec![Encoding::PLAIN, Encoding::PLAIN_DICTIONARY],
                None,
            ),
            1_000,
        );
        assert!(enc_only.dictionary);
        assert_eq!(enc_only.dictionary_bytes, None);

        assert!(!mass(&dictionary_footer(None, vec![Encoding::PLAIN], None), 1_000).dictionary);
    }

    #[test]
    fn logical_types_and_legacy_converted_types_reach_the_wire() {
        let leaves = vec![
            string_leaf(),
            Type::primitive_type_builder("d", PhysicalType::INT64)
                .with_scale(2)
                .with_precision(10)
                .with_logical_type(Some(LogicalType::Decimal(DecimalType {
                    scale: 2,
                    precision: 10,
                })))
                .build()
                .unwrap(),
            Type::primitive_type_builder("t", PhysicalType::INT64)
                .with_logical_type(Some(LogicalType::Timestamp(TimestampType {
                    is_adjusted_to_u_t_c: true,
                    unit: TimeUnit::MICROS,
                })))
                .build()
                .unwrap(),
            Type::primitive_type_builder("i", PhysicalType::INT64)
                .with_logical_type(Some(LogicalType::Integer(IntType {
                    bit_width: 64,
                    is_signed: true,
                })))
                .build()
                .unwrap(),
            Type::primitive_type_builder("u", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                .with_length(16)
                .with_logical_type(Some(LogicalType::Uuid))
                .build()
                .unwrap(),
            Type::primitive_type_builder("legacy", PhysicalType::BYTE_ARRAY)
                .with_converted_type(ConvertedType::UTF8)
                .build()
                .unwrap(),
        ];
        let measured = measured(&write_footer(leaves, 1, chunk), 1_000);
        let logical_types: Vec<Option<&str>> = measured
            .columns
            .iter()
            .map(|c| c.mass.as_ref().unwrap().logical_type.as_deref())
            .collect();
        assert_eq!(
            logical_types,
            [
                Some("STRING"),
                Some("DECIMAL(10,2)"),
                Some("TIMESTAMP(MICROS,UTC)"),
                Some("INT(64,true)"),
                Some("UUID"),
                Some("UTF8"),
            ]
        );
    }

    #[test]
    fn stats_page_index_and_multi_chunk_fold() {
        let one = mass(
            &write_footer(vec![string_leaf()], 1, |d| {
                chunk(d)
                    .set_column_index_offset(Some(900))
                    .set_offset_index_offset(Some(950))
                    .set_unencoded_byte_array_data_bytes(Some(1_500))
                    .set_statistics(Statistics::new(
                        Some(ByteArray::from(b"low".to_vec())),
                        Some(ByteArray::from(b"high".to_vec())),
                        Some(7),
                        Some(1),
                        false,
                    ))
            }),
            1_000,
        );
        assert!(one.page_index);
        assert_eq!(one.unencoded_bytes, Some(1_500));
        assert_eq!(one.distinct_count, Some(7));
        assert_eq!(one.null_count, Some(1));
        assert_eq!(one.first_value.as_deref(), Some("low"));
        assert_eq!(one.last_value.as_deref(), Some("high"));

        let two = mass(
            &write_footer(vec![string_leaf()], 2, |d| {
                chunk(d).set_statistics(Statistics::new(
                    Some(ByteArray::from(b"low".to_vec())),
                    Some(ByteArray::from(b"high".to_vec())),
                    Some(7),
                    Some(1),
                    false,
                ))
            }),
            2_000,
        );
        assert_eq!(two.compressed_bytes, Some(2_000));
        assert_eq!(two.value_count, Some(800));
        assert_eq!(two.null_count, Some(2));
        assert_eq!(two.distinct_count, None);
        assert_eq!(two.first_value, None);
        assert_eq!(two.last_value, None);

        let control = mass(
            &write_footer(vec![string_leaf()], 1, |d| {
                chunk(d).set_statistics(Statistics::new(
                    Some(ByteArray::from(b"\x01low".to_vec())),
                    Some(ByteArray::from(b"high".to_vec())),
                    Some(2),
                    Some(0),
                    false,
                ))
            }),
            1_000,
        );
        assert_eq!(control.first_value, None);
        assert_eq!(control.last_value.as_deref(), Some("high"));
    }

    #[test]
    fn tail_decoder_requests_full_footer_and_matches_local_file() {
        let footer = dictionary_footer(Some(100), vec![Encoding::PLAIN], None);
        let size_bytes = 1_000 + footer.len() as u64;
        let trailer = footer[footer.len() - 8..].to_vec();
        let TailStep::NeedTail(needed) = decode_tail(&name(), size_bytes, None, trailer).unwrap()
        else {
            panic!("expected NeedTail");
        };
        assert_eq!(needed, footer.len() as u64);
        let TailStep::Measured(done) = decode_tail(&name(), size_bytes, None, footer).unwrap()
        else {
            panic!("expected Measured");
        };
        assert_eq!(done.columns[0].mass.as_ref().unwrap().footer_bytes, needed);

        assert!(decode_tail(&name(), 100, None, b"\0\0\0\0XXXX".to_vec()).is_err());
        assert!(decode_tail(&name(), 7, None, vec![0; 7]).is_err());
        assert!(matches!(
            decode_tail("sample.parquet", 16, None, vec![0; 16]),
            Err(Error::Name(_))
        ));

        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/small_snappy.parquet");
        let local = measure_footer(&name(), &path).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let TailStep::Measured(remote) =
            decode_tail(&name(), bytes.len() as u64, None, bytes).unwrap()
        else {
            panic!("expected Measured");
        };
        assert_eq!(local.blob, remote.blob);
        assert_eq!(local.columns, remote.columns);
    }
}
