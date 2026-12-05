//! Blackbox tests for `pqbench lint`: the unified detect-and-measure pass, its
//! target-specific settings, and the human table `format` renders.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::Value as Json;

use crate::common::ndjson;
use crate::fixture::{write_parquet, Kind, TypedColumn, Value, WriteOptions};

fn uuid(value: u64) -> String {
    let high = mix(value);
    let low = mix(value ^ 0x9e37_79b9_7f4a_7c15);
    let text = format!("{high:016x}{low:016x}");
    format!(
        "{}-{}-{}-{}-{}",
        &text[0..8],
        &text[8..12],
        &text[12..16],
        &text[16..20],
        &text[20..32]
    )
}

/// A distinct 32-hex-digit string: unique like a UUID, but not UUID text.
fn hex32(value: u64) -> String {
    let high = mix(value);
    let low = mix(value.wrapping_mul(0xbf58_476d_1ce4_e5b9));
    format!("{high:016x}{low:016x}")
}

/// A deterministic 64-bit mixing function, so the fixture's UUIDs are random
/// enough that text and binary compress on their own terms.
fn mix(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn temporary(name: &str) -> PathBuf {
    let directory =
        std::env::temp_dir().join(format!("pqbench-suggestions-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("temporary directory");
    directory
}

fn bytes_column(name: &str) -> TypedColumn {
    TypedColumn {
        name: name.into(),
        kind: Kind::Bytes,
    }
}

fn rows(values: &[String]) -> Vec<Vec<Value>> {
    values
        .iter()
        .map(|value| vec![Value::Bytes(value.as_bytes().to_vec())])
        .collect()
}

/// Write a one-column `id` text file with these writer settings.
fn write_values(path: &Path, values: &[String], dictionary: bool, row_group_size: usize) {
    let options = WriteOptions {
        dictionary,
        row_group_size,
        ..WriteOptions::default()
    };
    std::fs::write(
        path,
        write_parquet(&[bytes_column("id")], &rows(values), &options),
    )
    .expect("write fixture file");
}

/// Write a file whose two columns each earn a different rule: `id` is UUID
/// text and `device` is a dictionary on nearly-unique strings.
fn write_two_rule_file(path: &Path) {
    let ids: Vec<Value> = (0..50_000)
        .map(|index| Value::Bytes(uuid(index).into_bytes()))
        .collect();
    let devices: Vec<Value> = (0..50_000)
        .map(|index| Value::Bytes(hex32(index).into_bytes()))
        .collect();
    let rows: Vec<Vec<Value>> = ids
        .into_iter()
        .zip(devices)
        .map(|(id, device)| vec![id, device])
        .collect();
    let options = WriteOptions {
        row_group_size: 5_000,
        ..WriteOptions::default()
    };
    let columns = [bytes_column("id"), bytes_column("device")];
    std::fs::write(path, write_parquet(&columns, &rows, &options)).expect("write fixture file");
}

/// Run a command with an NDJSON standard input, failing the test when it
/// fails.
fn pqbench(args: &[&str], input: &str) -> std::process::Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pqbench"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run pqbench");
    let _ = child
        .stdin
        .take()
        .expect("stdin")
        .write_all(input.as_bytes());
    let output = child.wait_with_output().expect("wait for pqbench");
    assert!(
        output.status.success(),
        "{} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

/// Run a command and return its NDJSON output.
fn run(args: &[&str], input: &str) -> Vec<Json> {
    pqbench(args, input)
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).expect("ndjson"))
        .collect()
}

/// Lint a file and return its suggestions.
fn lint(path: &Path, extra: &[&str]) -> Vec<Json> {
    let mut args = vec!["lint", path.to_str().expect("utf-8 path")];
    args.extend_from_slice(extra);
    run(&args, "")
}

/// Run a command and return its standard output as text, for the human table.
fn run_text(args: &[&str], input: &str) -> String {
    String::from_utf8_lossy(&pqbench(args, input).stdout).into_owned()
}

#[test]
fn a_local_path_lints_and_formats_as_a_clean_table() {
    let directory = temporary("path");
    let path = directory.join("data.parquet");
    let values: Vec<String> = (0..20_000).map(uuid).collect();
    write_values(&path, &values, false, 0);

    let text = path.to_str().expect("utf-8 path");
    let records = lint(&path, &[]);
    assert!(!records.is_empty(), "{records:?}");
    let finding = &records[0];
    assert_eq!(finding["rule"], "uuid-text", "{records:?}");
    assert_eq!(
        finding["name"],
        format!(
            "{}/columns/id/suggestions/uuid-text",
            pqbench::v1::name::blob_name(text)
        ),
        "{records:?}"
    );
    assert!(finding["savings_bytes"].as_u64().unwrap() >= 64 * 1024);
    assert!(finding.get("verified").is_none(), "{finding}");

    // The measured stream is a single five-column table, with no verdict
    // column left over from the old two-command split.
    let input: Vec<String> = records.iter().map(ToString::to_string).collect();
    let table = run_text(&["format"], &input.join("\n"));
    assert!(table.contains("uuid-text"), "{table}");
    assert!(
        table.contains("64.0 KiB") || table.contains("KiB"),
        "{table}"
    );
    for header in ["COLUMN", "RULE", "SAVINGS", "REMEDY", "MESSAGE"] {
        assert!(table.contains(header), "{header} header: {table}");
    }
    assert!(!table.contains("VERIFIED"), "{table}");

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn a_missing_path_is_reported_and_fails_the_run() {
    let directory = temporary("missing");
    let missing = directory.join("absent.parquet");

    let output = Command::new(env!("CARGO_BIN_EXE_pqbench"))
        .args(["lint"])
        .arg(&missing)
        .stdin(Stdio::null())
        .output()
        .expect("run pqbench");
    assert!(!output.status.success(), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("absent.parquet"), "{stderr}");

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn two_rules_are_detected_and_measured_in_one_pass() {
    let directory = temporary("one-pass");
    let path = directory.join("data.parquet");
    write_two_rule_file(&path);

    let records = lint(&path, &[]);
    let rule = |id: &str| -> &Json {
        records
            .iter()
            .find(|record| record["rule"] == id)
            .unwrap_or_else(|| panic!("{id} in {records:?}"))
    };
    let uuid = rule("uuid-text");
    assert_eq!(uuid["column"], "id", "{uuid}");
    assert!(
        uuid["savings_bytes"].as_u64().unwrap() >= 64 * 1024,
        "{uuid}"
    );
    let dictionary = rule("dictionary-unique");
    assert_eq!(dictionary["column"], "device", "{dictionary}");
    assert!(
        dictionary["savings_bytes"].as_u64().unwrap() >= 64 * 1024,
        "{dictionary}"
    );
    assert!(
        dictionary["remedy"]
            .as_str()
            .unwrap()
            .contains("dictionary"),
        "{dictionary}"
    );

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn repeated_data_that_the_rules_do_not_pay_for_emits_nothing() {
    let directory = temporary("clean");
    let path = directory.join("data.parquet");
    let values: Vec<String> = (0..20_000).map(|value| hex32(value % 100)).collect();
    write_values(&path, &values, true, 5_000);

    assert_eq!(lint(&path, &[]), Vec::<Json>::new());

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn a_target_decides_whether_a_codec_win_is_per_column_or_file_wide() {
    let directory = temporary("targets");
    let path = directory.join("data.parquet");
    let values: Vec<String> = (0..20_000).map(|index| hex32(index).repeat(2)).collect();
    let rows: Vec<Vec<Value>> = values
        .iter()
        .map(|value| {
            let cell = Value::Bytes(value.as_bytes().to_vec());
            vec![Value::Bytes(value.as_bytes().to_vec()), cell]
        })
        .collect();
    let options = WriteOptions {
        compression: "snappy".into(),
        dictionary: false,
        ..WriteOptions::default()
    };
    std::fs::write(
        &path,
        write_parquet(&[bytes_column("a"), bytes_column("b")], &rows, &options),
    )
    .expect("write fixture file");

    let without_flag = lint(&path, &[]);
    let per_column: Vec<&Json> = without_flag
        .iter()
        .filter(|record| record["rule"] == "codec")
        .collect();
    assert_eq!(per_column.len(), 2, "{without_flag:?}");
    assert_eq!(per_column[0]["column"], "a", "{without_flag:?}");
    assert_eq!(per_column[1]["column"], "b", "{without_flag:?}");

    let pyarrow = lint(&path, &["--target", "pyarrow"]);
    let columns: Vec<&str> = pyarrow
        .iter()
        .filter(|record| record["rule"] == "codec")
        .map(|record| record["column"].as_str().unwrap())
        .collect();
    assert_eq!(columns, ["a", "b"], "{pyarrow:?}");

    let delta = lint(&path, &["--target", "delta"]);
    let codec: Vec<&Json> = delta
        .iter()
        .filter(|record| record["rule"] == "codec")
        .collect();
    assert_eq!(codec.len(), 1, "{delta:?}");
    let file_wide = codec[0];
    assert!(
        file_wide.get("column").is_none_or(|column| column == ""),
        "{file_wide}"
    );
    assert!(
        file_wide["name"]
            .as_str()
            .unwrap()
            .ends_with("/suggestions/codec"),
        "{file_wide}"
    );
    assert!(
        file_wide["remedy"]
            .as_str()
            .unwrap()
            .contains("delta.parquet.compression.codec"),
        "{file_wide}"
    );
    let summed: u64 = pyarrow
        .iter()
        .filter(|record| record["rule"] == "codec")
        .map(|record| record["savings_bytes"].as_u64().unwrap())
        .sum();
    assert_eq!(
        file_wide["savings_bytes"].as_u64().unwrap(),
        summed,
        "{file_wide}"
    );

    // Delta has no per-column dictionary setting, so that rule is skipped.
    let unique = directory.join("unique.parquet");
    let devices: Vec<String> = (0..50_000).map(hex32).collect();
    write_values(&unique, &devices, true, 5_000);
    assert_eq!(lint(&unique, &["--target", "delta"]), Vec::<Json>::new());

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn a_sample_is_one_representative_row_group() {
    let directory = temporary("row-groups");
    let path = directory.join("data.parquet");
    // 25 rows in groups of 10, 10, and a 5-row tail: a full group is closest
    // to the average, so the first one is the sample.
    let values: Vec<String> = (0..25).map(uuid).collect();
    write_values(&path, &values, false, 10);

    let records = lint(&path, &[]);
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["sample_row_count"], 10, "{records:?}");
    assert_eq!(records[0]["sample_row_group_count"], 1, "{records:?}");

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn a_small_file_reports_the_rows_it_decoded() {
    let directory = temporary("small");
    let path = directory.join("data.parquet");
    let values: Vec<String> = (0..8).map(uuid).collect();
    write_values(&path, &values, false, 0);

    let records = lint(&path, &[]);
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["sample_row_count"], 8, "{records:?}");
    assert_eq!(records[0]["sample_row_group_count"], 1, "{records:?}");

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn lint_reads_noise_floor_bytes_from_pqbenchrc_and_flag() {
    let directory = temporary("noise-floor");
    let path = directory.join("data.parquet");
    let values: Vec<String> = (0..100).map(uuid).collect();
    write_values(&path, &values, false, 0);

    let rc = directory.join("pqbenchrc");
    std::fs::write(&rc, "[DEFAULT]\nnoise-floor-bytes = 1048576\n").unwrap();

    let from_rc = Command::new(env!("CARGO_BIN_EXE_pqbench"))
        .arg("lint")
        .arg(&path)
        .env("PQB_CONFIG_FILE", &rc)
        .output()
        .expect("run pqbench lint");
    assert!(from_rc.status.success());
    let rows = ndjson(&from_rc.stdout);
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0]["message"]
            .as_str()
            .unwrap()
            .contains("below the 1024 KiB noise floor"),
        "{rows:?}"
    );

    let from_flag = Command::new(env!("CARGO_BIN_EXE_pqbench"))
        .args(["lint", "--noise-floor-bytes", "100"])
        .arg(&path)
        .env("PQB_CONFIG_FILE", &rc)
        .output()
        .expect("run pqbench lint --noise-floor-bytes");
    assert!(from_flag.status.success());
    let rows = ndjson(&from_flag.stdout);
    assert_eq!(rows.len(), 1);
    assert!(
        !rows[0]["message"].as_str().unwrap().contains("noise floor"),
        "{rows:?}"
    );

    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn a_remote_blob_name_is_carried_by_a_local_copy() {
    let directory = temporary("blob");
    let copy = directory.join("copy.parquet");
    let values: Vec<String> = (0..20_000).map(uuid).collect();
    write_values(&copy, &values, false, 0);

    let blob = pqbench::v1::name::blob("s3", "example-bucket/prefix/data.parquet");
    let records = lint(&copy, &["--blob", &blob]);
    assert!(!records.is_empty(), "{records:?}");
    assert!(
        records[0]["name"].as_str().unwrap().starts_with(&blob),
        "{records:?}"
    );
    assert!(records[0]["savings_bytes"].as_u64().unwrap() >= 64 * 1024);

    let _ = std::fs::remove_dir_all(directory);
}

/// A reader that goes away stops the stream instead of failing it: every
/// local filter writes through one sink, so this covers `lint`'s sink too.
/// Enough table files are fed in that the closed pipe is met while writing,
/// not after the last record.
#[test]
fn a_closed_reader_stops_the_stream_without_an_error() {
    let mut input = String::new();
    for at in 0..300 {
        let file = serde_json::json!({
            "name": format!("catalogs/demo/schemas/sales/tables/orders/files/{at}"),
            "size_bytes": 1024 * 1024,
        });
        input.push_str(&format!("{file}\n"));
    }
    let mut child = Command::new(env!("CARGO_BIN_EXE_pqbench"))
        .args(["sample", "files", "--rate", "1"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run pqbench");
    // The reader goes away before it reads a byte.
    drop(child.stdout.take());
    // The writer may see the closed pipe too, once the command has stopped.
    let _ = child
        .stdin
        .take()
        .expect("stdin")
        .write_all(input.as_bytes());
    let output = child.wait_with_output().expect("wait for pqbench");
    assert!(
        output.status.success(),
        "a closed reader failed the command: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
