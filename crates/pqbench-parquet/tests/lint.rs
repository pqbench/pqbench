//! Blackbox tests for [`pqbench_parquet::lint`]: rules fire through the public
//! `lint`/`lint_bytes` entry points, refuted candidates return nothing, and
//! `Target` decides whether a knob is per-column or file-wide.

use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::{Compression, ZstdLevel};
use parquet::data_type::{ByteArray, FixedLenByteArray, Int96};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::{SerializedFileWriter, SerializedRowGroupWriter};
use parquet::schema::parser::parse_message_type;

use pqbench_parquet::lint::{
    lint_bytes, partition_suggestions, Target, BASE64_TEXT_RULE, CODEC_RULE, DECIMAL_NARROW_RULE,
    DELETE_FILES_RULE, DELTA_INTEGER_RULE, DELTA_TEXT_ENCODING_RULE, DICTIONARY_FALLBACK_RULE,
    DICTIONARY_MISSING_RULE, DICTIONARY_UNIQUE_RULE, INT64_NARROW_RULE, INT96_TIMESTAMP_RULE,
    NUMERIC_TEXT_RULE, PAGE_SIZE_RULE, SMALL_FILES_RULE, STATS_TRUNCATED_RULE, TEXT_TIMESTAMP_RULE,
    TOMBSTONES_RULE, UUID_TEXT_RULE,
};
use pqbench_parquet::v1::{Partition, Suggestion};

/// One column's values, in the physical type its schema declares.
enum Data {
    Bytes(Vec<ByteArray>),
    Fixed(Vec<ByteArray>),
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    Int96(Vec<Int96>),
    Double(Vec<f64>),
}

/// `values` as a `BYTE_ARRAY` column.
fn text(values: &[String]) -> Data {
    Data::Bytes(
        values
            .iter()
            .map(|value| ByteArray::from(value.clone().into_bytes()))
            .collect(),
    )
}

/// Write one row group of `columns` under `properties` and return the file's
/// bytes.
fn write(schema: &str, columns: Vec<Data>, properties: WriterProperties) -> Bytes {
    let schema = Arc::new(parse_message_type(schema).expect("a valid schema"));
    let mut out = Vec::new();
    {
        let mut writer = SerializedFileWriter::new(&mut out, schema, Arc::new(properties))
            .expect("a parquet writer");
        let mut group = writer.next_row_group().expect("a row group");
        for data in columns {
            write_column(&mut group, data);
        }
        group.close().expect("close the row group");
        writer.close().expect("close the file");
    }
    Bytes::from(out)
}

/// Write one column of a row group.
fn write_column(group: &mut SerializedRowGroupWriter<'_, &mut Vec<u8>>, data: Data) {
    let mut column = group.next_column().expect("a column").expect("a column");
    match data {
        Data::Bytes(values) => {
            column
                .typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&values, None, None)
                .expect("write bytes");
        }
        Data::Fixed(values) => {
            let values: Vec<FixedLenByteArray> =
                values.into_iter().map(FixedLenByteArray::from).collect();
            column
                .typed::<parquet::data_type::FixedLenByteArrayType>()
                .write_batch(&values, None, None)
                .expect("write fixed bytes");
        }
        Data::Int32(values) => {
            column
                .typed::<parquet::data_type::Int32Type>()
                .write_batch(&values, None, None)
                .expect("write int32");
        }
        Data::Int64(values) => {
            column
                .typed::<parquet::data_type::Int64Type>()
                .write_batch(&values, None, None)
                .expect("write int64");
        }
        Data::Int96(values) => {
            column
                .typed::<parquet::data_type::Int96Type>()
                .write_batch(&values, None, None)
                .expect("write int96");
        }
        Data::Double(values) => {
            column
                .typed::<parquet::data_type::DoubleType>()
                .write_batch(&values, None, None)
                .expect("write double");
        }
    }
    column.close().expect("close the column");
}

/// Lint `bytes` as a local file for `target`.
fn lint(bytes: Bytes, target: Target) -> Vec<Suggestion> {
    lint_bytes(
        bytes,
        &pqbench_parquet::v1::name::blob("s3", "bucket/data.parquet"),
        Some(target),
    )
    .expect("lint the file")
}

/// The suggestion for `rule`, when the file earns it.
fn find<'a>(suggestions: &'a [Suggestion], rule: &str) -> Option<&'a Suggestion> {
    suggestions
        .iter()
        .find(|suggestion| suggestion.rule == rule)
}

/// Assert the file earns `rule` with a measured saving, and return it.
fn earned<'a>(suggestions: &'a [Suggestion], rule: &str) -> &'a Suggestion {
    let suggestion = find(suggestions, rule)
        .unwrap_or_else(|| panic!("no `{rule}` suggestion in {suggestions:#?}"));
    assert!(
        suggestion.savings_bytes.unwrap_or(0) > 0,
        "{}: {}",
        rule,
        suggestion.message
    );
    suggestion
}

/// Deterministic incompressible bytes.
fn noise(index: u64, len: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(len);
    let mut state = 0x9e37_79b9_u32.wrapping_add(index as u32);
    while bytes.len() < len {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        bytes.push((state >> 24) as u8);
    }
    bytes
}

/// A canonical UUID's text.
fn uuid(index: u64) -> String {
    format!("{index:08x}-0000-4000-8000-{index:012x}")
}

fn uncompressed() -> Compression {
    Compression::UNCOMPRESSED
}

fn zstd() -> Compression {
    Compression::ZSTD(ZstdLevel::default())
}

/// Deterministic pseudo-random hex text, so no text-shape rule reads it.
fn hex_text(index: u64, len: usize) -> String {
    noise(index, len)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>()
        .chars()
        .take(len)
        .collect()
}

#[test]
fn uuid_text_is_priced_as_binary() {
    let values: Vec<String> = (0..2_000).map(uuid).collect();
    let bytes = write(
        "message s { REQUIRED BINARY id (STRING); }",
        vec![text(&values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .build(),
    );
    let suggestions = lint(bytes, Target::ParquetRs);
    let suggestion = earned(&suggestions, UUID_TEXT_RULE);
    assert_eq!(suggestion.column, "id");
    assert!(suggestion.remedy.contains("LogicalType::Uuid"));
}

#[test]
fn base64_text_is_priced_as_its_bytes() {
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine as _;

    let values: Vec<String> = (0..2_000)
        .map(|index| STANDARD.encode(noise(index, 96)))
        .collect();
    let bytes = write(
        "message s { REQUIRED BINARY payload (STRING); }",
        vec![text(&values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .build(),
    );
    earned(&lint(bytes, Target::ParquetRs), BASE64_TEXT_RULE);
}

#[test]
fn text_timestamps_are_priced_as_microseconds() {
    let values: Vec<String> = (0..2_000)
        .map(|index| format!("2024-02-29T12:{:02}:{:02}Z", (index / 60) % 60, index % 60))
        .collect();
    let bytes = write(
        "message s { REQUIRED BINARY ts (STRING); }",
        vec![text(&values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .build(),
    );
    earned(&lint(bytes, Target::ParquetRs), TEXT_TIMESTAMP_RULE);
}

#[test]
fn numeric_text_is_priced_at_its_width() {
    let values: Vec<String> = (0..2_000)
        .map(|index| (1_000_001 + index).to_string())
        .collect();
    let bytes = write(
        "message s { REQUIRED BINARY amount (STRING); }",
        vec![text(&values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .build(),
    );
    let suggestions = lint(bytes, Target::ParquetRs);
    let suggestion = earned(&suggestions, NUMERIC_TEXT_RULE);
    assert!(
        suggestion.remedy.contains("str::parse"),
        "{}",
        suggestion.remedy
    );
}

#[test]
fn int64_values_that_fit_int32_are_narrowed() {
    let values: Vec<i64> = (0..4_000).map(|index| 40_000 + index).collect();
    let bytes = write(
        "message s { REQUIRED INT64 count; }",
        vec![Data::Int64(values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .build(),
    );
    earned(&lint(bytes, Target::ParquetRs), INT64_NARROW_RULE);
}

#[test]
fn a_wide_decimal_is_priced_as_an_integer() {
    let values: Vec<ByteArray> = (0..2_000)
        .map(|index| ByteArray::from((1_000 + index as i128).to_be_bytes().to_vec()))
        .collect();
    let bytes = write(
        "message s { REQUIRED FIXED_LEN_BYTE_ARRAY (16) amount (DECIMAL(9,2)); }",
        vec![Data::Fixed(values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .build(),
    );
    let suggestions = lint(bytes, Target::ParquetRs);
    let suggestion = earned(&suggestions, DECIMAL_NARROW_RULE);
    assert!(
        suggestion.remedy.contains("integer decimal"),
        "{}",
        suggestion.remedy
    );
}

#[test]
fn int96_timestamps_are_file_wide_on_spark_and_per_column_on_parquet_rs() {
    let stamps = |base: i64| -> Data {
        Data::Int96(
            (0..2_000)
                .map(|index| {
                    Int96::from(vec![(index * 1_000_000) as u32, 0, (base + index) as u32])
                })
                .collect(),
        )
    };
    let bytes = write(
        "message s { REQUIRED INT96 created_at; REQUIRED INT96 updated_at; }",
        vec![stamps(2_440_588), stamps(2_440_600)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .build(),
    );

    let spark = lint(bytes.clone(), Target::Spark);
    let suggestion = earned(&spark, INT96_TIMESTAMP_RULE);
    assert_eq!(suggestion.column, "");
    assert!(
        suggestion.message.starts_with("2 columns ("),
        "{}",
        suggestion.message
    );
    assert!(suggestion.name.ends_with("/suggestions/int96-timestamp"));

    let parquet_rs = lint(bytes, Target::ParquetRs);
    let columns: Vec<&str> = parquet_rs
        .iter()
        .filter(|suggestion| suggestion.rule == INT96_TIMESTAMP_RULE)
        .map(|suggestion| suggestion.column.as_str())
        .collect();
    assert_eq!(columns, ["created_at", "updated_at"]);
}

#[test]
fn codec_picks_the_smallest_family_and_is_table_wide_on_delta() {
    let values: Vec<String> = (0..2_000).map(|index| hex_text(index, 64)).collect();
    let bytes = write(
        "message s { REQUIRED BINARY a (STRING); REQUIRED BINARY b (STRING); }",
        vec![text(&values), text(&values)],
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_dictionary_enabled(false)
            .build(),
    );

    let spark = lint(bytes.clone(), Target::Spark);
    let suggestion = earned(&spark, CODEC_RULE);
    assert_eq!(suggestion.column, "a");
    assert!(suggestion.remedy.contains("ZSTD"), "{}", suggestion.remedy);
    assert_eq!(
        spark
            .iter()
            .filter(|suggestion| suggestion.rule == CODEC_RULE)
            .count(),
        2
    );

    let delta = lint(bytes, Target::Delta);
    let suggestion = earned(&delta, CODEC_RULE);
    assert_eq!(suggestion.column, "");
    assert!(suggestion
        .remedy
        .contains("delta.parquet.compression.codec"));
    assert_eq!(
        delta
            .iter()
            .filter(|suggestion| suggestion.rule == CODEC_RULE)
            .count(),
        1
    );
}

#[test]
fn codec_prices_a_dictionary_page_and_rolls_up_on_delta() {
    // Every value repeats at random, so the chunk's dictionary page holds most
    // of the bytes and the data page holds high-entropy bit-packed indices: the
    // dictionary page's zstd win is the chunk's, which pricing data pages alone
    // would miss.
    let unique: Vec<String> = (0..2_000)
        .map(|index| format!("{}{index}", "member of a long repeated cohort ".repeat(6)))
        .collect();
    let mut state = 0x9e37_79b9_u32;
    let values: Vec<String> = (0..8_000)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            unique[(state >> 8) as usize % unique.len()].clone()
        })
        .collect();
    let bytes = write(
        "message s { REQUIRED BINARY body (STRING); }",
        vec![text(&values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .build(),
    );

    let parquet_rs = lint(bytes.clone(), Target::ParquetRs);
    let suggestion = earned(&parquet_rs, CODEC_RULE);
    assert_eq!(suggestion.column, "body");
    assert!(
        suggestion.savings_bytes.unwrap_or(0) > 64 * 1024,
        "{}",
        suggestion.message
    );
    assert!(suggestion.remedy.contains("ZSTD"), "{}", suggestion.remedy);

    let delta = lint(bytes, Target::Delta);
    let suggestion = earned(&delta, CODEC_RULE);
    assert_eq!(suggestion.column, "");
    assert_eq!(
        delta
            .iter()
            .filter(|suggestion| suggestion.rule == CODEC_RULE)
            .count(),
        1
    );
}

#[test]
fn an_incompressible_column_earns_no_codec_change() {
    let values: Vec<ByteArray> = (0..2_000)
        .map(|index| ByteArray::from(noise(index, 64)))
        .collect();
    let bytes = write(
        "message s { REQUIRED BINARY payload; }",
        vec![Data::Bytes(values)],
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    assert!(find(&lint(bytes, Target::ParquetRs), CODEC_RULE).is_none());
}

#[test]
fn tiny_data_pages_earn_a_larger_page_size() {
    let values: Vec<String> = (0..20_000).map(|index| hex_text(index, 32)).collect();
    let bytes = write(
        "message s { REQUIRED BINARY body (STRING); }",
        vec![text(&values)],
        WriterProperties::builder()
            .set_compression(zstd())
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(1_024)
            .build(),
    );
    let suggestions = lint(bytes.clone(), Target::ParquetRs);
    let suggestion = earned(&suggestions, PAGE_SIZE_RULE);
    assert_eq!(suggestion.column, "body");
    assert!(suggestion
        .remedy
        .contains("set_column_data_page_size_limit"));

    let duckdb = lint(bytes, Target::Duckdb);
    assert!(find(&duckdb, PAGE_SIZE_RULE).is_none());
}

#[test]
fn dense_integers_earn_delta_binary_packing() {
    let values: Vec<i64> = (0..20).map(|index| 3_000_000_000 + index).collect();
    let bytes = write(
        "message s { REQUIRED INT64 id; }",
        vec![Data::Int64(values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .build(),
    );
    earned(&lint(bytes, Target::ParquetRs), DELTA_INTEGER_RULE);
}

#[test]
fn nearly_unique_text_earns_a_delta_encoding() {
    let values: Vec<String> = (0..10).map(|index| format!("{index:016x}")).collect();
    let bytes = write(
        "message s { REQUIRED BINARY id (STRING); }",
        vec![text(&values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .set_dictionary_enabled(false)
            .build(),
    );
    earned(&lint(bytes, Target::ParquetRs), DELTA_TEXT_ENCODING_RULE);
}

#[test]
fn a_dictionary_on_nearly_unique_values_is_removed() {
    let values: Vec<f64> = (0..4_000)
        .map(|index| {
            // A distinct value per row, spelled from the index's own bits.
            f64::from_bits(0x3ff0_0000_0000_0000 | (index as u64 & 0x000f_ffff))
        })
        .collect();
    let bytes = write(
        "message s { REQUIRED DOUBLE score; }",
        vec![Data::Double(values)],
        WriterProperties::builder().set_compression(zstd()).build(),
    );
    let suggestions = lint(bytes, Target::ParquetRs);
    let suggestion = earned(&suggestions, DICTIONARY_UNIQUE_RULE);
    assert!(suggestion.remedy.contains("set_column_dictionary_enabled"));
}

#[test]
fn repeated_values_without_a_dictionary_earn_one() {
    let values: Vec<i32> = (0..32).map(|index| index % 2).collect();
    let bytes = write(
        "message s { REQUIRED INT32 region; }",
        vec![Data::Int32(values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .set_dictionary_enabled(false)
            .build(),
    );
    let suggestions = lint(bytes, Target::ParquetRs);
    let suggestion = earned(&suggestions, DICTIONARY_MISSING_RULE);
    assert!(suggestion.remedy.contains("set_column_dictionary_enabled"));
}

#[test]
fn a_fallen_back_dictionary_names_a_way_out() {
    let distinct: Vec<ByteArray> = (0..100)
        .map(|index| ByteArray::from(noise(index, 64)))
        .collect();
    let values: Vec<ByteArray> = (0..4_000)
        .map(|index| distinct[(index * 7_919) % 4_000 % 100].clone())
        .collect();
    let bytes = write(
        "message s { REQUIRED BINARY region; }",
        vec![Data::Bytes(values)],
        WriterProperties::builder()
            .set_compression(zstd())
            .set_dictionary_page_size_limit(64)
            .build(),
    );
    let suggestions = lint(bytes, Target::ParquetRs);
    let suggestion = earned(&suggestions, DICTIONARY_FALLBACK_RULE);
    assert!(
        suggestion.remedy.contains("dictionary_page_size_limit")
            || suggestion.remedy.contains("set_column_dictionary_enabled"),
        "{}",
        suggestion.remedy
    );
}

#[test]
fn untruncated_footer_bounds_are_priced_from_the_footer() {
    let values: Vec<String> = (0..2_000)
        .map(|index| format!("{}-{}", "long value ".repeat(16), index % 4))
        .collect();
    let bytes = write(
        "message s { REQUIRED BINARY body (STRING); }",
        vec![text(&values)],
        WriterProperties::builder()
            .set_compression(zstd())
            .set_statistics_truncate_length(None)
            .build(),
    );
    let suggestions = lint(bytes.clone(), Target::ParquetRs);
    let suggestion = earned(&suggestions, STATS_TRUNCATED_RULE);
    assert_eq!(suggestion.column, "body");

    let duckdb = lint(bytes, Target::Duckdb);
    assert!(find(&duckdb, STATS_TRUNCATED_RULE).is_none());
}

#[test]
fn a_refuted_heuristic_returns_no_suggestions() {
    let values: Vec<i32> = (0..10).map(|index| index % 3).collect();
    let bytes = write(
        "message s { REQUIRED INT32 region; }",
        vec![Data::Int32(values)],
        WriterProperties::builder()
            .set_compression(uncompressed())
            .build(),
    );
    assert_eq!(lint(bytes, Target::ParquetRs), Vec::new());
}

#[test]
fn a_repeated_leaf_is_priced_by_its_pages_and_footer() {
    let rows = 2_000u64;
    let mut imp_ids = Vec::with_capacity(rows as usize * 2);
    let mut imp_ext = Vec::with_capacity(rows as usize * 2);
    let mut definition_levels = Vec::with_capacity(rows as usize * 2);
    let mut repetition_levels = Vec::with_capacity(rows as usize * 2);
    for row in 0..rows {
        for place in 0..2 {
            imp_ids.push(ByteArray::from(uuid(row).into_bytes()));
            imp_ext.push(ByteArray::from(
                format!("{}-{}", "ext".repeat(100), row % 8).into_bytes(),
            ));
            definition_levels.push(1);
            repetition_levels.push(i16::from(place > 0));
        }
    }

    let schema = Arc::new(
        parse_message_type(
            "message s {
                REQUIRED INT64 id;
                REPEATED GROUP imp {
                    REQUIRED BINARY id (STRING);
                    REQUIRED BINARY ext (STRING);
                }
            }",
        )
        .expect("a valid schema"),
    );
    let properties = Arc::new(
        WriterProperties::builder()
            .set_compression(uncompressed())
            .set_column_dictionary_enabled(vec!["imp".to_string(), "id".to_string()].into(), false)
            .set_column_compression(vec!["imp".to_string(), "ext".to_string()].into(), zstd())
            .set_statistics_truncate_length(None)
            .build(),
    );
    let mut out = Vec::new();
    {
        let mut writer = SerializedFileWriter::new(&mut out, schema, properties).expect("a writer");
        let mut group = writer.next_row_group().expect("a row group");
        let mut column = group.next_column().unwrap().expect("id");
        let ids: Vec<i64> = (0..rows as i64).collect();
        column
            .typed::<parquet::data_type::Int64Type>()
            .write_batch(&ids, None, None)
            .expect("write id");
        column.close().expect("close id");
        let mut column = group.next_column().unwrap().expect("imp.id");
        column
            .typed::<parquet::data_type::ByteArrayType>()
            .write_batch(&imp_ids, Some(&definition_levels), Some(&repetition_levels))
            .expect("write imp.id");
        column.close().expect("close imp.id");
        let mut column = group.next_column().unwrap().expect("imp.ext");
        column
            .typed::<parquet::data_type::ByteArrayType>()
            .write_batch(&imp_ext, Some(&definition_levels), Some(&repetition_levels))
            .expect("write imp.ext");
        column.close().expect("close imp.ext");
        group.close().expect("close the group");
        writer.close().expect("close the file");
    }

    let suggestions = lint(Bytes::from(out), Target::ParquetRs);
    let codec = suggestions
        .iter()
        .find(|suggestion| suggestion.rule == CODEC_RULE && suggestion.column == "imp.id")
        .unwrap_or_else(|| panic!("no codec on imp.id: {suggestions:#?}"));
    assert!(codec.savings_bytes.unwrap_or(0) > 0, "{}", codec.message);

    let stats = suggestions
        .iter()
        .find(|suggestion| {
            suggestion.rule == STATS_TRUNCATED_RULE && suggestion.column == "imp.ext"
        })
        .unwrap_or_else(|| panic!("no stats-truncated on imp.ext: {suggestions:#?}"));
    assert!(stats.savings_bytes.unwrap_or(0) > 0, "{}", stats.message);
}

#[test]
fn a_target_with_no_setting_skips_the_rule() {
    let values: Vec<String> = (0..20_000).map(|index| hex_text(index, 32)).collect();
    let bytes = write(
        "message s { REQUIRED BINARY body (STRING); }",
        vec![text(&values)],
        WriterProperties::builder()
            .set_compression(zstd())
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(1_024)
            .build(),
    );
    // pyarrow has a page-size setting, DuckDB does not; the other rules that
    // fire are unaffected.
    assert!(find(&lint(bytes.clone(), Target::Pyarrow), PAGE_SIZE_RULE).is_some());
    assert!(find(&lint(bytes, Target::Duckdb), PAGE_SIZE_RULE).is_none());
}

#[test]
fn target_names_round_trip_and_classify_a_writer() {
    for (name, target) in [
        ("spark", Target::Spark),
        ("delta", Target::Delta),
        ("iceberg", Target::Iceberg),
        ("pyarrow", Target::Pyarrow),
        ("parquet-rs", Target::ParquetRs),
        ("duckdb", Target::Duckdb),
    ] {
        assert_eq!(name.parse::<Target>().ok(), Some(target));
        assert_eq!(target.as_str(), name);
        assert_eq!(target.to_string(), name);
    }
    assert!("SPARK".parse::<Target>().is_ok());
    assert!("polars".parse::<Target>().is_err());

    assert_eq!(Target::from_writer(Some("photon version 1")), Target::Delta);
    assert_eq!(
        Target::from_writer(Some("parquet-mr version 1.13")),
        Target::Spark
    );
    assert_eq!(
        Target::from_writer(Some("parquet-java version 1.13")),
        Target::Spark
    );
    assert_eq!(
        Target::from_writer(Some("parquet-cpp-arrow version 21")),
        Target::Pyarrow
    );
    assert_eq!(
        Target::from_writer(Some("parquet-rs version 57")),
        Target::ParquetRs
    );
    assert_eq!(
        Target::from_writer(Some("duckdb version 1")),
        Target::Duckdb
    );
    assert_eq!(Target::from_writer(None), Target::Iceberg);
    assert_eq!(Target::from_writer(Some("something else")), Target::Iceberg);
}

/// A file whose chunk fell back from a tiny dictionary page, where the arm that
/// wins — turning the dictionary off — is one the target has no setting for.
/// DuckDB has no per-column switch and chooses the dictionary itself, so the
/// rule must keep its hands off the column rather than claim it with nothing to
/// say.
#[test]
fn a_winning_arm_the_target_cannot_name_is_no_suggestion() {
    // A chunk that fell back from a tiny dictionary page: 100 distinct 64-byte
    // values hold the dictionary cheap, so the arm that wins is the one that
    // turns the dictionary off.
    let distinct: Vec<ByteArray> = (0..100)
        .map(|index| ByteArray::from(noise(index, 64)))
        .collect();
    let values: Vec<ByteArray> = (0..4_000)
        .map(|index| distinct[(index * 7_919) % 4_000 % 100].clone())
        .collect();
    let bytes = write(
        "message s { REQUIRED BINARY region; }",
        vec![Data::Bytes(values)],
        WriterProperties::builder()
            .set_compression(zstd())
            .set_dictionary_page_size_limit(64)
            .build(),
    );

    // parquet-rs and Spark both name a column's dictionary switch, so the
    // winning arm is a suggestion that disables it.
    let parquet_rs_suggestions = lint(bytes.clone(), Target::ParquetRs);
    let parquet_rs = earned(&parquet_rs_suggestions, DICTIONARY_FALLBACK_RULE);
    assert!(
        parquet_rs.remedy.contains("set_column_dictionary_enabled"),
        "{}",
        parquet_rs.remedy
    );
    let spark_suggestions = lint(bytes.clone(), Target::Spark);
    let spark = earned(&spark_suggestions, DICTIONARY_FALLBACK_RULE);
    assert!(
        spark.remedy.contains("enable.dictionary#region=false"),
        "{}",
        spark.remedy
    );

    // DuckDB has no per-column dictionary switch and no knob for the winning
    // arm; Delta has none for the rule at all. Neither invents a suggestion for
    // the same chunk, and neither claims the column with nothing to say.
    for target in [Target::Duckdb, Target::Delta] {
        let suggestions = lint(bytes.clone(), target);
        assert!(
            find(&suggestions, DICTIONARY_FALLBACK_RULE).is_none(),
            "{target}: {suggestions:#?}"
        );
    }
}

const PARTITION: &str = "catalogs/c/schemas/s/tables/t/partitions/day%3D1";

/// The removed bytes a vacuum is worth on their own.
const TOMBSTONES_BYTES: u64 = 1024 * 1024;

/// The file count from which a partition's small files are a problem.
const SMALL_FILES_COUNT: u64 = 16;

/// The average file size below which a partition's files are small.
const SMALL_FILES_AVERAGE_BYTES: u64 = 16 * 1024 * 1024;

/// The delete file count worth a rewrite on its own.
const DELETE_FILES_COUNT: u64 = 4;

/// The delete bytes worth a rewrite on their own.
const DELETE_FILES_BYTES: u64 = 1024 * 1024;

/// A partition at [`PARTITION`] with these totals and no removed bytes the log
/// reports.
fn partition(file_count: u64, size_bytes: u64) -> Partition {
    Partition {
        name: PARTITION.to_string(),
        file_count,
        size_bytes,
        ..Partition::default()
    }
}

/// A partition whose log reports `removed_file_count` tombstones totalling
/// `removed_size_bytes`.
fn tombstoned(partition: Partition, removed_file_count: u64, removed_size_bytes: u64) -> Partition {
    Partition {
        removed_file_count: Some(removed_file_count),
        removed_size_bytes: Some(removed_size_bytes),
        ..partition
    }
}

/// A partition whose log reports `delete_file_count` merge-on-read delete files
/// totalling `delete_size_bytes`.
fn deleting(partition: Partition, delete_file_count: u64, delete_size_bytes: u64) -> Partition {
    Partition {
        delete_file_count: Some(delete_file_count),
        delete_size_bytes: Some(delete_size_bytes),
        ..partition
    }
}

/// A log's tombstones are a measured saving: large enough on their own, or,
/// below that, at least a tenth of the active bytes.
#[test]
fn tombstones_trigger_on_the_bytes_they_hold() {
    let removed_bytes = 2 * 1024 * 1024;
    let partition = tombstoned(partition(3, 100 * 1024 * 1024), 4, removed_bytes);
    let suggestions = partition_suggestions(&partition);
    let suggestion = find(&suggestions, TOMBSTONES_RULE).expect("a tombstone suggestion");
    assert_eq!(suggestion.savings_bytes, Some(removed_bytes));
    assert_eq!(suggestion.partition.as_deref(), Some(PARTITION));
    assert_eq!(
        suggestion.table.as_deref(),
        Some("catalogs/c/schemas/s/tables/t")
    );
    assert_eq!(
        suggestion.name,
        format!("{PARTITION}/suggestions/{TOMBSTONES_RULE}")
    );
    assert!(suggestion.column.is_empty());
    assert!(
        suggestion.message.contains("2.0 MiB"),
        "{}",
        suggestion.message
    );
    let json = serde_json::to_string(suggestion).expect("a suggestion serializes");
    let read: Suggestion = serde_json::from_str(&json).expect("it parses");
    assert_eq!(&read, suggestion);
}

/// Removed bytes below a mebibyte still trigger when they are a tenth of what
/// the partition keeps.
#[test]
fn tombstones_trigger_on_a_tenth_of_the_active_bytes() {
    let partition = tombstoned(partition(3, 1024 * 1024), 1, 200 * 1024);
    let suggestions = partition_suggestions(&partition);
    let suggestion = find(&suggestions, TOMBSTONES_RULE).expect("a tombstone suggestion");
    assert_eq!(suggestion.savings_bytes, Some(200 * 1024));
}

/// No tombstones, an empty log field, and bytes too small against a large
/// partition are no suggestion.
#[test]
fn tombstones_do_not_trigger_on_small_or_absent_removals() {
    let small = TOMBSTONES_BYTES - 1;
    for partition in [
        partition(3, 100 * 1024 * 1024),
        tombstoned(partition(3, 100 * 1024 * 1024), 0, 0),
        tombstoned(partition(3, 100 * 1024 * 1024), 2, small),
        tombstoned(partition(0, 0), 2, small),
    ] {
        assert!(
            find(&partition_suggestions(&partition), TOMBSTONES_RULE).is_none(),
            "{partition:?}"
        );
    }
}

/// Enough small files is a verdict, with a remedy for each engine that compacts
/// a table; it is not a measured byte saving.
#[test]
fn small_files_trigger_on_enough_small_files() {
    let average = 1024 * 1024;
    let partition = partition(SMALL_FILES_COUNT, SMALL_FILES_COUNT * average);
    let suggestions = partition_suggestions(&partition);
    let suggestion = find(&suggestions, SMALL_FILES_RULE).expect("a small-files suggestion");
    assert_eq!(suggestion.savings_bytes, None);
    assert_eq!(suggestion.partition.as_deref(), Some(PARTITION));
    assert!(
        suggestion.message.contains("16 files") && suggestion.message.contains("1.0 MiB"),
        "{}",
        suggestion.message
    );
}

/// Too few files, or files that are already large, is no suggestion.
#[test]
fn small_files_do_not_trigger_on_few_or_large_files() {
    let average = SMALL_FILES_AVERAGE_BYTES;
    for partition in [
        partition(SMALL_FILES_COUNT - 1, (SMALL_FILES_COUNT - 1) * average),
        partition(SMALL_FILES_COUNT, SMALL_FILES_COUNT * average),
        partition(0, 0),
    ] {
        assert!(
            find(&partition_suggestions(&partition), SMALL_FILES_RULE).is_none(),
            "{partition:?}"
        );
    }
}

/// Delete files are read on every scan, so the count, the bytes, or the share
/// of the data they narrow each earn a rewrite.
#[test]
fn delete_files_trigger_on_the_count_the_bytes_or_the_share() {
    for partition in [
        deleting(partition(1, 1_000_000), DELETE_FILES_COUNT, 4_000),
        deleting(partition(1, 100 * 1024 * 1024), 1, DELETE_FILES_BYTES),
        deleting(partition(1, 1024 * 1024), 1, 64 * 1024),
    ] {
        let suggestions = partition_suggestions(&partition);
        let suggestion = find(&suggestions, DELETE_FILES_RULE).expect("a delete-files suggestion");
        assert_eq!(suggestion.savings_bytes, None);
        assert!(suggestion.remedy.contains("rewrite_position_delete_files"));
    }
}

/// One delete file is a normal write; it earns a rewrite only when it is large,
/// or large next to the data it narrows.
#[test]
fn delete_files_do_not_trigger_on_one_small_file() {
    let small = DELETE_FILES_BYTES - 1;
    for partition in [
        // A partition with no delete files at all: an un-merged table.
        partition(10, 100 * 1024 * 1024),
        deleting(partition(10, 100 * 1024 * 1024), 0, 0),
        deleting(
            partition(10, 100 * 1024 * 1024),
            DELETE_FILES_COUNT - 1,
            small,
        ),
        deleting(partition(0, 0), 1, 1024),
    ] {
        assert!(
            find(&partition_suggestions(&partition), DELETE_FILES_RULE).is_none(),
            "{partition:?}"
        );
    }
}

/// All three rules can trigger on one partition, in rule order, and each names
/// its own rule.
#[test]
fn a_partition_can_earn_every_partition_rule() {
    let partition = deleting(
        tombstoned(partition(20, 20 * 1024 * 1024), 2, 3 * 1024 * 1024),
        2,
        2 * 1024 * 1024,
    );
    let suggestions = partition_suggestions(&partition);
    assert_eq!(suggestions.len(), 3);
    assert_eq!(suggestions[0].rule, TOMBSTONES_RULE);
    assert_eq!(suggestions[1].rule, SMALL_FILES_RULE);
    assert_eq!(suggestions[2].rule, DELETE_FILES_RULE);
    // The rules that predate delete files keep their Delta-first remedy.
    assert_eq!(suggestions[0].remedy, "VACUUM <table> RETAIN 168 HOURS");
    assert_eq!(suggestions[1].remedy, "OPTIMIZE <table>");
}
