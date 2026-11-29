//! A small Parquet fixture writer for the CLI's blackbox tests.
//!
//! The production crates no longer carry a writer: `pqbench` reads Parquet and
//! never writes one. The tests that need a file of a chosen shape write it here,
//! with the `parquet` crate directly, so the write path stays a test concern.

use std::sync::Arc;

use parquet::basic::{Compression, GzipLevel, ZstdLevel};
use parquet::data_type::{ByteArray, ByteArrayType, Int64Type};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::Type;

/// The physical kind of a fixture column.
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Integer,
    Bytes,
}

/// One typed fixture cell.
pub(crate) enum Value {
    Null,
    Integer(i64),
    Bytes(Vec<u8>),
}

/// A named fixture column and its kind.
pub(crate) struct TypedColumn {
    pub name: String,
    pub kind: Kind,
}

/// How to write a fixture file.
pub(crate) struct WriteOptions {
    /// `uncompressed`, `snappy`, `gzip`, `lz4`, or `zstd`.
    pub compression: String,
    /// Codec level, when the codec takes one.
    pub level: Option<i32>,
    /// Enable dictionary encoding.
    pub dictionary: bool,
    /// Dictionary page size limit, when set.
    pub dictionary_bytes: Option<usize>,
    /// Data page size limit, when set.
    pub page_size: Option<usize>,
    /// The longest `min_value`/`max_value` a column chunk records; `None`
    /// keeps the writer's own default (64 bytes).
    pub stats_truncate_length: Option<usize>,
    /// Rows per row group; 0 writes every row into one group.
    pub row_group_size: usize,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            compression: "zstd".into(),
            level: Some(3),
            dictionary: true,
            dictionary_bytes: None,
            page_size: None,
            stats_truncate_length: None,
            row_group_size: 0,
        }
    }
}

/// Write typed columns and rows to an in-memory Parquet file.
pub(crate) fn write_parquet(
    columns: &[TypedColumn],
    rows: &[Vec<Value>],
    options: &WriteOptions,
) -> Vec<u8> {
    let schema = fixture_schema(columns);
    let mut builder = WriterProperties::builder()
        .set_compression(parse_compression(&options.compression, options.level))
        .set_dictionary_enabled(options.dictionary);
    if let Some(bytes) = options.dictionary_bytes {
        builder = builder.set_dictionary_page_size_limit(bytes);
    }
    if let Some(page_size) = options.page_size {
        builder = builder.set_data_page_size_limit(page_size);
    }
    if let Some(length) = options.stats_truncate_length {
        builder = builder.set_statistics_truncate_length(Some(length));
    }
    let properties = Arc::new(builder.build());
    let group_rows = if options.row_group_size == 0 {
        rows.len().max(1)
    } else {
        options.row_group_size
    };
    let mut out = Vec::new();
    let mut writer =
        SerializedFileWriter::new(&mut out, schema, properties).expect("a parquet writer");
    for chunk in rows.chunks(group_rows) {
        let mut group = writer.next_row_group().expect("a row group");
        for (index, column) in columns.iter().enumerate() {
            let mut writer = group
                .next_column()
                .expect("a column writer")
                .expect("a column");
            let values: Vec<&Value> = chunk
                .iter()
                .map(|row| row.get(index).unwrap_or(&Value::Null))
                .collect();
            write_column(&mut writer, column.kind, &values);
            writer.close().expect("close the column");
        }
        group.close().expect("close the row group");
    }
    writer.close().expect("close the file");
    out
}

/// The Parquet schema for the fixture columns, every one optional.
fn fixture_schema(columns: &[TypedColumn]) -> Arc<Type> {
    let fields = columns
        .iter()
        .map(|column| {
            let physical = match column.kind {
                Kind::Integer => parquet::basic::Type::INT64,
                Kind::Bytes => parquet::basic::Type::BYTE_ARRAY,
            };
            Type::primitive_type_builder(&column.name, physical)
                .with_repetition(parquet::basic::Repetition::OPTIONAL)
                .build()
                .map(Arc::new)
                .expect("a valid fixture column")
        })
        .collect();
    Arc::new(
        Type::group_type_builder("schema")
            .with_fields(fields)
            .build()
            .expect("a valid fixture schema"),
    )
}

/// Parse a codec name and optional level into a Parquet `Compression`.
fn parse_compression(name: &str, level: Option<i32>) -> Compression {
    match name {
        "uncompressed" | "none" => Compression::UNCOMPRESSED,
        "snappy" => Compression::SNAPPY,
        "gzip" => Compression::GZIP(
            GzipLevel::try_new(u32::try_from(level.unwrap_or(6)).expect("a gzip level"))
                .expect("a gzip level"),
        ),
        "lz4" => Compression::LZ4_RAW,
        "zstd" => Compression::ZSTD(ZstdLevel::try_new(level.unwrap_or(3)).expect("a zstd level")),
        other => panic!("unknown fixture codec `{other}`"),
    }
}

/// Write one column's values, marking nulls with definition levels.
fn write_column(
    writer: &mut parquet::file::writer::SerializedColumnWriter<'_>,
    kind: Kind,
    values: &[&Value],
) {
    let def_levels: Vec<i16> = values
        .iter()
        .map(|value| i16::from(!matches!(value, Value::Null)))
        .collect();
    match kind {
        Kind::Integer => {
            let data: Vec<i64> = values
                .iter()
                .filter_map(|value| match value {
                    Value::Integer(number) => Some(*number),
                    _ => None,
                })
                .collect();
            writer
                .typed::<Int64Type>()
                .write_batch(&data, Some(&def_levels), None)
                .expect("write integers");
        }
        Kind::Bytes => {
            let data: Vec<ByteArray> = values
                .iter()
                .filter_map(|value| match value {
                    Value::Bytes(bytes) => Some(ByteArray::from(bytes.as_slice())),
                    _ => None,
                })
                .collect();
            writer
                .typed::<ByteArrayType>()
                .write_batch(&data, Some(&def_levels), None)
                .expect("write bytes");
        }
    }
}
