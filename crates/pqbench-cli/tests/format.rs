use crate::common;

use std::process::Command;

fn pqbench() -> Command {
    Command::new(env!("CARGO_BIN_EXE_pqbench"))
}

fn parquet_fixture() -> &'static str {
    concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/small_reddit_none.parquet"
    )
}

fn table(args: &[&str]) -> String {
    let output = pqbench().args(args).output().unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    format_stream(&output.stdout)
}

/// `pqbench format` over a record stream.
fn format_stream(records: &[u8]) -> String {
    use std::io::Write as _;
    use std::process::Stdio;

    let mut child = pqbench()
        .arg("format")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(records).unwrap();
    let formatted = child.wait_with_output().unwrap();
    assert!(
        formatted.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&formatted.stderr)
    );
    String::from_utf8(formatted.stdout).unwrap()
}

#[test]
fn lz_table_format_aligns_columns() {
    let stdout = table(&[
        "lz",
        parquet_fixture(),
        "-c",
        "zstd@3",
        "--samples",
        "1",
        "--warmup-iterations",
        "0",
    ]);
    assert!(stdout.contains("codec"), "{stdout}");
    assert!(stdout.contains("compress MB/s"), "{stdout}");
    assert!(stdout.contains("ratio"), "{stdout}");
    assert!(stdout.contains("zstd"), "{stdout}");
    assert!(
        !stdout.contains("{\"kind\""),
        "table must not carry NDJSON: {stdout}"
    );
}

#[test]
fn format_json_forces_ndjson() {
    let output = pqbench()
        .args([
            "lz",
            parquet_fixture(),
            "-c",
            "zstd@3",
            "--samples",
            "1",
            "--warmup-iterations",
            "0",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let first = output.stdout.split(|byte| *byte == b'\n').next().unwrap();
    let record: serde_json::Value = serde_json::from_slice(first).expect("ndjson line");
    assert!(
        record["name"].as_str().unwrap().contains("/codecs/"),
        "{record}"
    );
}

#[test]
fn bytemass_table_format_lists_columns() {
    let measured = common::measured(parquet_fixture());
    assert!(measured.status.success());
    let stdout = format_stream(&measured.stdout);
    assert!(stdout.contains("column"), "{stdout}");
    assert!(stdout.contains("codec"), "{stdout}");
    assert!(stdout.contains("url_encoded"), "{stdout}");
    assert!(
        !stdout.contains("{\"kind\""),
        "table must not carry NDJSON: {stdout}"
    );
}

#[test]
fn suggestions_render_as_one_curated_table() {
    fn row<'a>(table: &'a str, needle: &str) -> Vec<&'a str> {
        table
            .lines()
            .find(|line| line.contains(needle))
            .unwrap_or_else(|| panic!("{needle} row in {table}"))
            .split_whitespace()
            .collect()
    }

    let document = concat!(
        r#"{"name":"blobs/s3/bucket%2Forders.parquet/columns/id/suggestions/uuid-text","rule":"uuid-text","column":"id","message":"36-byte UUID text","remedy":"write it as BINARY(16)","savings_bytes":65536}"#,
        "\n",
        r#"{"name":"blobs/s3/bucket%2Forders.parquet/suggestions/codec","rule":"codec","message":"2 columns (a, b): saves 4096 bytes across file","remedy":"'delta.parquet.compression.codec'='zstd'","savings_bytes":4096}"#,
        "\n",
        r#"{"name":"catalogs/shop/schemas/sales/tables/orders/partitions/day%3D1/suggestions/tombstones","rule":"tombstones","message":"removed files no active file holds","remedy":"VACUUM"}"#,
        "\n",
    );
    let stdout = format_stream(document.as_bytes());
    assert_eq!(
        stdout.matches("COLUMN").count(),
        1,
        "a column, a file-wide, and a partition suggestion are one table: {stdout}"
    );
    for header in ["COLUMN", "RULE", "SAVINGS", "REMEDY", "MESSAGE"] {
        assert!(stdout.contains(header), "{header} header: {stdout}");
    }
    assert!(!stdout.contains("VERIFIED"), "{stdout}");
    assert!(
        !stdout.contains("savings_bytes"),
        "the curated table, not a generic one: {stdout}"
    );
    let column = row(&stdout, "uuid-text");
    assert_eq!(&column[2..4], ["64.0", "KiB"], "{stdout}");
    let file_wide = row(&stdout, "codec");
    assert_eq!(
        file_wide[0], "-",
        "a file-wide suggestion has no column: {stdout}"
    );
    assert_eq!(&file_wide[2..4], ["4.0", "KiB"], "{stdout}");
    let partition = row(&stdout, "tombstones");
    assert_eq!(
        partition[0], "-",
        "a partition suggestion has no column: {stdout}"
    );
    assert_eq!(partition[2], "-", "no measurement, no savings: {stdout}");
}
