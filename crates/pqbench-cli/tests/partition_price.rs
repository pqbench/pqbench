#![cfg(feature = "aws")]

use std::io::{Read, Write};
use std::process::{Command, Stdio};

use serde_json::{json, Value};

const GIBIBYTE: f64 = 1_073_741_824.0;

/// An S3 stand-in that answers every HEAD for a key containing a needle with
/// that key's storage class (none for STANDARD, as S3 does), and counts them.
fn head_server(
    objects: &'static [(&'static str, Option<&'static str>)],
) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let heads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = heads.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().take(32) {
            let mut stream = stream.unwrap();
            let mut buffer = [0u8; 4096];
            let read = stream.read(&mut buffer).unwrap_or(0);
            let request = String::from_utf8_lossy(&buffer[..read]);
            let line = request.lines().next().unwrap_or_default();
            let response = match objects.iter().find(|(needle, _)| line.contains(needle)) {
                Some((_, class)) if line.starts_with("HEAD ") => {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let class = class
                        .map(|class| format!("x-amz-storage-class: {class}\r\n"))
                        .unwrap_or_default();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: 1000\r\nETag: \"e\"\r\n{class}Connection: close\r\n\r\n"
                    )
                }
                _ => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string(),
            };
            let _ = stream.write_all(response.as_bytes());
        }
    });
    (address, heads)
}

/// An S3 stand-in that answers every HEAD with the given content length and
/// extra headers, so a test can shape archive state, size, and `Last-Modified`.
fn sized_header_server(content_length: u64, headers: String) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().take(32) {
            let mut stream = stream.unwrap();
            let mut buffer = [0u8; 4096];
            let read = stream.read(&mut buffer).unwrap_or(0);
            let request = String::from_utf8_lossy(&buffer[..read]);
            let response = if request.starts_with("HEAD ") {
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {content_length}\r\nETag: \"e\"\r\n{headers}Connection: close\r\n\r\n"
                )
            } else {
                "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string()
            };
            let _ = stream.write_all(response.as_bytes());
        }
    });
    address
}

/// An S3 stand-in that answers every HEAD with the same extra headers, so a
/// test can shape an archive class and its restore state.
fn header_server(headers: &'static str) -> String {
    sized_header_server(1000, headers.to_string())
}

fn get_partition_price(stdin: &str, endpoint: &str) -> std::process::Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pqbench"))
        .args(["get", "partition-price"])
        .env("AWS_ENDPOINT_URL", endpoint)
        .env("AWS_ENDPOINT", endpoint)
        .env("AWS_ALLOW_HTTP", "true")
        .env("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false")
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env("AWS_REGION", "us-east-1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

fn file(blob: &str) -> Value {
    json!({"path": "x.parquet", "blob": blob})
}

/// A partition of `size_bytes`, with `removed` bytes, whose oldest, sample
/// and newest files are the given blobs.
fn partition(id: &str, blobs: [&str; 3], size_bytes: u64, removed: u64) -> String {
    format!(
        "{}\n",
        json!({
            "name": format!("catalogs/c/schemas/s/tables/t/partitions/{id}"),
            "etag": "00000000000000ab",
            "file_count": 3,
            "size_bytes": size_bytes,
            "smallest_file_size_bytes": 1,
            "largest_file_size_bytes": 1,
            "first_file": file(blobs[0]),
            "sample_file": file(blobs[1]),
            "last_file": file(blobs[2]),
            "removed_file_count": 1,
            "removed_size_bytes": removed,
        })
    )
}

fn records(output: &std::process::Output) -> Vec<Value> {
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).expect("ndjson line"))
        .collect()
}

/// One class on every file prices the partition and its removed bytes at it;
/// a file named twice is HEADed once.
#[test]
fn get_partition_price_prices_the_bytes_at_the_files_class() {
    let (endpoint, heads) =
        head_server(&[("/lake/old.parquet", None), ("/lake/new.parquet", None)]);
    let stdin = partition(
        "day=1",
        [
            "blobs/s3/lake%2Fold.parquet",
            "blobs/s3/lake%2Fnew.parquet",
            "blobs/s3/lake%2Fnew.parquet",
        ],
        10 * GIBIBYTE as u64,
        2 * GIBIBYTE as u64,
    );
    let records = records(&get_partition_price(&stdin, &endpoint));
    assert_eq!(records.len(), 1);
    let price = &records[0];
    assert_eq!(
        price["name"],
        "catalogs/c/schemas/s/tables/t/partitions/day%3D1/price"
    );
    assert_eq!(price["partition_etag"], "00000000000000ab");
    assert_eq!(price["storage_classes"], json!(["STANDARD"]));
    let cost = price["storage_costs"][0]["cost_per_month"]
        .as_f64()
        .unwrap();
    assert!((cost - 10.0 * 0.023).abs() < 1e-9, "{price}");
    let removed = price["removed_storage_costs"][0]["cost_per_month"]
        .as_f64()
        .unwrap();
    assert!((removed - 2.0 * 0.023).abs() < 1e-9, "{price}");
    assert_eq!(heads.load(std::sync::atomic::Ordering::SeqCst), 2);
}

/// An older file in a colder class than a newer one is a lifecycle transition
/// inside the partition: both classes, oldest first, each pricing the bytes.
#[test]
fn get_partition_price_names_a_transition_inside_the_partition() {
    let (endpoint, _) = head_server(&[
        ("/lake/old.parquet", Some("GLACIER_IR")),
        ("/lake/new.parquet", None),
    ]);
    let stdin = partition(
        "day=1",
        [
            "blobs/s3/lake%2Fold.parquet",
            "blobs/s3/lake%2Fnew.parquet",
            "blobs/s3/lake%2Fnew.parquet",
        ],
        GIBIBYTE as u64,
        0,
    );
    let price = &records(&get_partition_price(&stdin, &endpoint))[0];
    assert_eq!(price["storage_classes"], json!(["GLACIER_IR", "STANDARD"]));
    let costs: Vec<f64> = price["storage_costs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|cost| cost["cost_per_month"].as_f64().unwrap())
        .collect();
    assert_eq!(costs.len(), 2);
    assert!((costs[0] - 0.004).abs() < 1e-9 && (costs[1] - 0.023).abs() < 1e-9);
    assert!(price.get("removed_storage_costs").is_none(), "{price}");
}

/// Local files have no storage class: no HEAD, no class, no cost, and the
/// record still says which etag it priced.
#[test]
fn get_partition_price_leaves_local_files_unpriced() {
    let (endpoint, heads) = head_server(&[]);
    let stdin = partition(
        "day=1",
        [
            "blobs/file/%2Ftmp%2Fa.parquet",
            "blobs/file/%2Ftmp%2Fa.parquet",
            "blobs/file/%2Ftmp%2Fa.parquet",
        ],
        100,
        0,
    );
    let price = &records(&get_partition_price(&stdin, &endpoint))[0];
    assert_eq!(price["partition_etag"], "00000000000000ab");
    assert!(price.get("storage_classes").is_none(), "{price}");
    assert!(price.get("storage_costs").is_none(), "{price}");
    assert_eq!(heads.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// A HEAD that fails is reported under the partition; the others still price.
#[test]
fn get_partition_price_keeps_the_partitions_that_price() {
    let (endpoint, _) = head_server(&[("/lake/new.parquet", None)]);
    let stdin = format!(
        "{}{}",
        partition("day=1", ["blobs/s3/lake%2Fgone.parquet"; 3], 1, 0),
        partition("day=2", ["blobs/s3/lake%2Fnew.parquet"; 3], 1, 0)
    );
    let output = get_partition_price(&stdin, &endpoint);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(stderr.contains("partitions/day%3D1"), "stderr: {stderr}");
    let prices: Vec<Value> = output
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    assert_eq!(prices.len(), 1);
    assert!(prices[0]["name"].as_str().unwrap().contains("day%3D2"));
}

/// An archive class makes the price say the files need a restore, without
/// reading them; a completed restore clears the fact.
#[test]
fn get_partition_price_records_whether_a_restore_is_needed() {
    let stdin = partition(
        "day=1",
        [
            "blobs/s3/lake%2Fone.parquet",
            "blobs/s3/lake%2Fone.parquet",
            "blobs/s3/lake%2Fone.parquet",
        ],
        GIBIBYTE as u64,
        0,
    );

    let endpoint = header_server("x-amz-storage-class: GLACIER\r\n");
    let price = &records(&get_partition_price(&stdin, &endpoint))[0];
    assert_eq!(price["restore_required"], true, "{price}");

    let endpoint = header_server(
        "x-amz-storage-class: GLACIER\r\nx-amz-restore: ongoing-request=\"false\", \
         expiry-date=\"Fri, 21 Dec 2012 00:00:00 GMT\"\r\n",
    );
    let price = &records(&get_partition_price(&stdin, &endpoint))[0];
    assert_eq!(price["restore_required"], false, "{price}");
}

/// Intelligent-Tiering pricing narrows using `x-amz-archive-status`, the
/// 128 KiB minimum tiering size, and `Last-Modified` age (`< 30d`, `30–90d`,
/// `>= 90d`), while accessible classes remain readable (`restore_required: false`).
#[test]
fn get_partition_price_narrows_intelligent_tiering_by_archive_size_and_age() {
    let stdin = partition(
        "day=1",
        [
            "blobs/s3/lake%2Fone.parquet",
            "blobs/s3/lake%2Fone.parquet",
            "blobs/s3/lake%2Fone.parquet",
        ],
        GIBIBYTE as u64,
        0,
    );

    let tiers_of = |price: &Value| -> Vec<String> {
        price["storage_costs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["access_tier"].as_str().unwrap().to_string())
            .collect()
    };

    let days_ago =
        |days: i64| -> String { (chrono::Utc::now() - chrono::Duration::days(days)).to_rfc2822() };

    // Async archive tiers pin to their exact price and require restore.
    let endpoint = sized_header_server(
        200_000,
        "x-amz-storage-class: INTELLIGENT_TIERING\r\nx-amz-archive-status: ARCHIVE_ACCESS\r\n"
            .to_string(),
    );
    let price = &records(&get_partition_price(&stdin, &endpoint))[0];
    assert_eq!(price["restore_required"], true, "{price}");
    assert_eq!(tiers_of(price), vec!["ARCHIVE_ACCESS"]);
    assert!(
        (price["storage_costs"][0]["cost_per_month"]
            .as_f64()
            .unwrap()
            - 0.0036)
            .abs()
            < 1e-9
    );

    let endpoint = sized_header_server(
        200_000,
        "x-amz-storage-class: INTELLIGENT_TIERING\r\nx-amz-archive-status: DEEP_ARCHIVE_ACCESS\r\n"
            .to_string(),
    );
    let price = &records(&get_partition_price(&stdin, &endpoint))[0];
    assert_eq!(price["restore_required"], true, "{price}");
    assert_eq!(tiers_of(price), vec!["DEEP_ARCHIVE_ACCESS"]);
    assert!(
        (price["storage_costs"][0]["cost_per_month"]
            .as_f64()
            .unwrap()
            - 0.00099)
            .abs()
            < 1e-9
    );

    // Small objects (< 128 KiB) are never tiered, even when > 90 days old.
    let endpoint = sized_header_server(
        1000,
        format!(
            "x-amz-storage-class: INTELLIGENT_TIERING\r\nLast-Modified: {}\r\n",
            days_ago(120)
        ),
    );
    let price = &records(&get_partition_price(&stdin, &endpoint))[0];
    assert_eq!(price["restore_required"], false, "{price}");
    assert_eq!(tiers_of(price), vec!["FREQUENT_ACCESS"]);

    // Large object (< 30 days) is guaranteed FREQUENT_ACCESS.
    let endpoint = sized_header_server(
        200_000,
        format!(
            "x-amz-storage-class: INTELLIGENT_TIERING\r\nLast-Modified: {}\r\n",
            days_ago(5)
        ),
    );
    let price = &records(&get_partition_price(&stdin, &endpoint))[0];
    assert_eq!(tiers_of(price), vec!["FREQUENT_ACCESS"]);

    // Large object (30–90 days) spans FREQUENT_ACCESS and INFREQUENT_ACCESS.
    let endpoint = sized_header_server(
        200_000,
        format!(
            "x-amz-storage-class: INTELLIGENT_TIERING\r\nLast-Modified: {}\r\n",
            days_ago(45)
        ),
    );
    let price = &records(&get_partition_price(&stdin, &endpoint))[0];
    assert_eq!(
        tiers_of(price),
        vec!["FREQUENT_ACCESS", "INFREQUENT_ACCESS"]
    );

    // Large object (>= 90 days) spans all three online tiers (not Deep Archive).
    let endpoint = sized_header_server(
        200_000,
        format!(
            "x-amz-storage-class: INTELLIGENT_TIERING\r\nLast-Modified: {}\r\n",
            days_ago(120)
        ),
    );
    let price = &records(&get_partition_price(&stdin, &endpoint))[0];
    assert_eq!(
        tiers_of(price),
        vec![
            "FREQUENT_ACCESS",
            "INFREQUENT_ACCESS",
            "ARCHIVE_INSTANT_ACCESS"
        ]
    );
}

/// `bytemass` and `download` refuse S3 `INTELLIGENT_TIERING` objects older
/// than `intelligent-tiering-max-age-days` (default 7, `0` disables reads)
/// before issuing a GET.
#[test]
fn intelligent_tiering_max_age_days_refuses_old_reads_before_get() {
    let file = format!(
        "{}\n",
        json!({
            "name": "catalogs/local/schemas/local/tables/t/files/one.parquet",
            "blob": "blobs/s3/lake%2Fone.parquet",
            "path": "one.parquet",
            "size_bytes": 200_000,
        })
    );
    let run = |args: &[&str], endpoint: &str, config: &str| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pqbench"))
            .args(args)
            .env("PQB_CONFIG_FILE", config)
            .env_remove("PQB_PROFILE")
            .env("AWS_ENDPOINT_URL", endpoint)
            .env("AWS_ENDPOINT", endpoint)
            .env("AWS_ALLOW_HTTP", "true")
            .env("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false")
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env("AWS_REGION", "us-east-1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(file.as_bytes())
            .unwrap();
        child.wait_with_output().unwrap()
    };

    let days_ago = |days: i64| (chrono::Utc::now() - chrono::Duration::days(days)).to_rfc2822();
    let old = sized_header_server(
        200_000,
        format!(
            "x-amz-storage-class: INTELLIGENT_TIERING\r\nLast-Modified: {}\r\n",
            days_ago(15)
        ),
    );
    let temp = tempfile::tempdir().unwrap();
    let dl = temp.path().join("blocked.parquet");

    // Default 7-day cap blocks both bytemass and download before any GET.
    let out = run(&["bytemass"], &old, "/dev/null");
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("intelligent-tiering-max-age-days (7)"));
    let out = run(
        &["download", "--output", dl.to_str().unwrap()],
        &old,
        "/dev/null",
    );
    assert!(!out.status.success());
    assert!(!dl.exists());
    assert!(String::from_utf8_lossy(&out.stderr).contains("intelligent-tiering-max-age-days (7)"));

    // Raising the cap in the config file lets the check pass (and reach the mock's GET 404).
    let wide = temp.path().join("wide.rc");
    std::fs::write(&wide, "[DEFAULT]\nintelligent-tiering-max-age-days = 30\n").unwrap();
    let out = run(&["bytemass"], &old, wide.to_str().unwrap());
    assert!(!String::from_utf8_lossy(&out.stderr).contains("INTELLIGENT_TIERING"));

    // Setting 0 disables Intelligent-Tiering reads even for a fresh object.
    let fresh = sized_header_server(
        200_000,
        format!(
            "x-amz-storage-class: INTELLIGENT_TIERING\r\nLast-Modified: {}\r\n",
            days_ago(1)
        ),
    );
    let zero = temp.path().join("zero.rc");
    std::fs::write(&zero, "[DEFAULT]\nintelligent-tiering-max-age-days = 0\n").unwrap();
    let out = run(&["bytemass"], &fresh, zero.to_str().unwrap());
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("intelligent-tiering-max-age-days (0)"));
}
