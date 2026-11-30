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

fn read_rows(output: &std::process::Output) -> Vec<serde_json::Value> {
    let text = String::from_utf8(output.stdout.clone()).unwrap();
    text.lines()
        .map(|line| serde_json::from_str(line).expect("a JSON row"))
        .collect()
}

#[test]
fn list_columns_carries_the_file_size() {
    let measured = common::measured(parquet_fixture());
    assert!(measured.status.success());
    let text = String::from_utf8(measured.stdout.clone()).unwrap();
    let columns: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|record: &serde_json::Value| record.get("mass").is_some())
        .collect();
    assert!(!columns.is_empty());
    for column in &columns {
        assert!(column["size_bytes"].as_u64().unwrap_or(0) > 0, "{column}");
    }
}

fn partition(table: &str, partition: &str, fields: serde_json::Value) -> String {
    let mut record = serde_json::json!({
        "name": format!("catalogs/c/schemas/s/tables/{table}/partitions/{partition}"),
    });
    record
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    format!("{record}\n")
}

fn last_file(modification_time: u64) -> serde_json::Value {
    serde_json::json!({"modification_time": modification_time})
}

/// Every partition counts as one and adds up; an unpriced one adds no cost;
/// each catalog comes before its schemas and each schema before its tables.
/// Live records carry `last_file`, store records carry the processed time and
/// cost bounds.
#[test]
fn summarize_partitions_totals_each_level() {
    let input = [
        partition(
            "a",
            "day%3D1",
            serde_json::json!({"last_processed_time": 100, "file_count": 2, "size_bytes": 100,
                "removed_size_bytes": 10, "last_file": last_file(5),
                "lowest_cost_per_month": 1.0, "highest_cost_per_month": 3.0}),
        ),
        partition(
            "a",
            "day%3D2",
            serde_json::json!({"file_count": 1, "size_bytes": 50,
                "last_file": last_file(7)}),
        ),
        partition(
            "b",
            "day%3D1",
            serde_json::json!({"last_processed_time": 200, "file_count": 1, "size_bytes": 20,
                "lowest_cost_per_month": 0.5, "highest_cost_per_month": 0.5}),
        ),
    ]
    .concat();
    let output = pipe(&["summarize", "partitions"], input.as_bytes());
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows = read_rows(&output);
    let names: Vec<&str> = rows
        .iter()
        .map(|row| row["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "catalogs/c/partitionStats",
            "catalogs/c/schemas/s/partitionStats",
            "catalogs/c/schemas/s/tables/a/partitionStats",
            "catalogs/c/schemas/s/tables/b/partitionStats",
        ]
    );
    let table_a = &rows[2];
    assert_eq!(table_a["partition_count"], 2);
    assert_eq!(table_a["file_count"], 3);
    assert_eq!(table_a["size_bytes"], 150);
    assert_eq!(table_a["removed_size_bytes"], 10);
    assert_eq!(table_a["priced_partition_count"], 1);
    assert_eq!(table_a["lowest_cost_per_month"], 1.0);
    assert_eq!(table_a["highest_cost_per_month"], 3.0);
    assert_eq!(table_a["last_modification_time"], 7);
    assert_eq!(table_a["processed_partition_count"], 1);
    let catalog = &rows[0];
    assert_eq!(catalog["partition_count"], 3);
    assert_eq!(catalog["processed_partition_count"], 2);
    assert_eq!(catalog["size_bytes"], 170);
    assert_eq!(catalog["highest_cost_per_month"], 3.5);
    assert_eq!(catalog["lowest_cost_per_month"], 1.5);
    assert!(rows[3].get("last_modification_time").is_none());
}

/// A record that is not a partition fails the run.
#[test]
fn summarize_partitions_refuses_another_record() {
    let output = pipe(
        &["summarize", "partitions"],
        b"{\"name\":\"catalogs/c/schemas/s/tables/a/files/part-0.parquet\"}\n",
    );
    assert!(!output.status.success());
}
