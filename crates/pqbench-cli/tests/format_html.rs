use crate::common;
use std::io::Write;

use std::process::{Command, Stdio};

fn pqbench() -> Command {
    Command::new(env!("CARGO_BIN_EXE_pqbench"))
}

fn parquet_fixture() -> &'static str {
    concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/small_reddit_none.parquet"
    )
}

fn pipe(args: &[&str], stdin: &[u8]) -> std::process::Output {
    let mut child = pqbench()
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(stdin).unwrap();
    child.wait_with_output().unwrap()
}

fn report(html: &str) -> serde_json::Value {
    let start = html
        .find("const REPORT = ")
        .expect("the page embeds its report");
    let body = &html[start + "const REPORT = ".len()..];
    let end = body.find(";\n").expect("the report ends");
    serde_json::from_str(&body[..end]).expect("the report is JSON")
}

fn column(blob: &str, name: &str, compressed: u64, uncompressed: u64) -> String {
    let name = format!("{blob}/columns/{}", pqbench::v1::name::encode(name));
    let record = serde_json::json!({
        "name": name,
        "mass": {
            "compressed_bytes": compressed,
            "uncompressed_bytes": uncompressed,
            "value_count": 10,
        },
    });
    format!("{record}\n")
}

#[test]
fn format_html_draws_one_files_bytemass_stream() {
    let measured = common::measured(parquet_fixture());
    assert!(
        measured.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&measured.stderr)
    );
    let expected: u64 = String::from_utf8(measured.stdout.clone())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter_map(|record| record["mass"]["compressed_bytes"].as_u64())
        .sum();

    let output = pipe(&["format", "--html"], &measured.stdout);
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let html = String::from_utf8(output.stdout).unwrap();
    assert!(html.starts_with("<!DOCTYPE html>"));
    assert!(html.contains("d3-hierarchy@3"));
    assert!(html.contains("const REPORT = "));
    assert!(html.contains("url_encoded"), "{html}");
    assert!(html.contains("text"), "{html}");
    assert!(html.contains("B/row"));
    assert!(!html.contains("Catalogs ("));

    let report = report(&html);
    assert_eq!(report["compressed_bytes"], expected);
    assert_eq!(report["columns"].as_array().unwrap().len(), 7);
}

#[test]
fn format_html_accepts_columns_without_a_blob_line() {
    let blob = pqbench::v1::name::blob("file", "/tmp/part-0.parquet");
    let document = format!(
        "{}{}",
        column(&blob, "a", 8, 20),
        column(&blob, "rate%20", 2, 5)
    );
    let output = pipe(&["format", "--html"], document.as_bytes());
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let html = String::from_utf8(output.stdout).unwrap();
    let report = report(&html);
    assert_eq!(report["compressed_bytes"], 10);
    assert_eq!(report["compression_ratio"], 2.5);
    assert_eq!(report["title"], "part-0.parquet");
    assert_eq!(report["columns"][0]["name"], "a");
    assert_eq!(report["columns"][0]["compressed_bytes"], 8);
    assert_eq!(report["columns"][0]["compression_ratio"], 2.5);
    assert_eq!(report["columns"][1]["name"], "rate%20");
}

#[test]
fn format_html_rejects_multiple_files() {
    let first = pqbench::v1::name::blob("file", "/tmp/part-0.parquet");
    let second = pqbench::v1::name::blob("file", "/tmp/part-1.parquet");
    let document = format!(
        "{}{}",
        column(&first, "a", 8, 20),
        column(&second, "b", 2, 5)
    );
    let output = pipe(&["format", "--html"], document.as_bytes());
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("multiple files"), "{stderr}");
}

#[test]
fn format_html_rejects_a_table_file() {
    let document = r#"{"name":"catalogs/local/schemas/local/tables/t/files/p","blob":"blobs/file/%2Ftmp%2Ft"}"#;
    let output = pipe(&["format", "--html"], document.as_bytes());
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("bytemass"), "{stderr}");
}

#[test]
fn format_html_rejects_a_stream_with_no_columns() {
    let blob = pqbench::v1::name::blob("file", "/tmp/part-0.parquet");
    let document = format!(
        "{}\n",
        serde_json::json!({"name": blob, "size_bytes": 40, "row_count": 10})
    );
    let output = pipe(&["format", "--html"], document.as_bytes());
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("no columns"), "{stderr}");
}
