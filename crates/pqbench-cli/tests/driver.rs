#![cfg(feature = "delta")]

//! The driver's blackbox tests: the two scripts, the idempotency they give,
//! pruning, the CLI readers, and the manual re-run that fixes a failed
//! partition. No catalog runs here, so every table is local.

use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use serde_json::{json, Value};

fn driver_binary() -> PathBuf {
    Path::new(env!("CARGO_BIN_EXE_pqbench")).with_file_name("pqbench-driver")
}

fn pqbench() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pqbench"));
    command
        .env("PQB_CONFIG_FILE", "/dev/null")
        .env("PQB_ENDPOINT", "http://127.0.0.1:1")
        .env_remove("PQB_PROFILE")
        .env_remove("PQB_DRIVER_STORE");
    command
}

fn driver() -> Command {
    let mut command = Command::new(driver_binary());
    command
        .env("PQB_CONFIG_FILE", "/dev/null")
        .env("PQB_ENDPOINT", "http://127.0.0.1:1")
        .env_remove("PQB_PROFILE")
        .env_remove("PQB_DRIVER_STORE");
    command
}

/// Run the driver once over `tables`, and return its output.
fn run(store: &Path, tables: &Path, flags: &[&str], config: &Path) -> Output {
    let mut command = driver();
    command
        .env("PQB_CONFIG_FILE", config)
        .args(["run", "--store"])
        .arg(store)
        .arg("--pqbench")
        .arg(env!("CARGO_BIN_EXE_pqbench"))
        .arg("--walk-tables")
        .arg(tables)
        .args(flags)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.output().unwrap()
}

fn assert_success(output: &Output, what: &str) {
    assert!(
        output.status.success(),
        "{what}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn commit(root: &Path, version: u64, actions: Vec<Value>) {
    let mut lines: Vec<String> = actions.iter().map(Value::to_string).collect();
    lines.push(json!({"commitInfo": {"timestamp": 1_700_000_000_000i64}}).to_string());
    std::fs::create_dir_all(root.join("_delta_log")).unwrap();
    let temporary = root.join(format!("_delta_log/.{version:020}.json.tmp"));
    std::fs::write(&temporary, lines.join("\n") + "\n").unwrap();
    std::fs::rename(
        &temporary,
        root.join(format!("_delta_log/{version:020}.json")),
    )
    .unwrap();
}

fn add(path: &str, day: &str, size: u64) -> Value {
    json!({"add": {
        "path": path,
        "partitionValues": {"day": day},
        "size": size,
        "modificationTime": 1_700_000_000_000i64,
        "dataChange": true
    }})
}

fn remove(path: &str, day: &str, size: u64) -> Value {
    json!({"remove": {
        "path": path,
        "partitionValues": {"day": day},
        "size": size,
        "deletionTimestamp": 1_700_000_000_000i64,
        "dataChange": true
    }})
}

fn protocol(identifier: &str) -> Vec<Value> {
    vec![
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({"metaData": {
            "id": identifier,
            "format": {"provider": "parquet", "options": {}},
            "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"day\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}",
            "partitionColumns": ["day"],
            "configuration": {},
            "createdTime": 0
        }}),
    ]
}

fn fixture() -> &'static str {
    concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/small_reddit_none.parquet"
    )
}

/// A table whose files are real Parquet (one fixture file per partition), so
/// the scripts have data to read.
fn readable_table(root: &Path, partitions: &[&str]) -> Vec<Value> {
    let size = std::fs::metadata(fixture()).unwrap().len();
    let mut actions = protocol("44444444-4444-4444-4444-444444444444");
    for day in partitions {
        let path = format!("day={day}/part-0.parquet");
        std::fs::create_dir_all(root.join(format!("day={day}"))).unwrap();
        std::fs::copy(fixture(), root.join(&path)).unwrap();
        actions.push(add(&path, day, size));
    }
    actions
}

/// A table whose one partition holds many small fixture copies, so
/// `small-files` triggers and the logging tombstones are worth a vacuum.
fn small_files_table(root: &Path, files: usize) -> Vec<Value> {
    let size = std::fs::metadata(fixture()).unwrap().len();
    let mut actions = protocol("55555555-5555-5555-5555-555555555555");
    for at in 0..files {
        let path = format!("day=1/part-{at}.parquet");
        std::fs::create_dir_all(root.join("day=1")).unwrap();
        std::fs::copy(fixture(), root.join(&path)).unwrap();
        actions.push(add(&path, "1", size));
    }
    actions
}

fn walk(directory: &Path, tables: &[(&str, &Path)]) {
    let lines: String = tables
        .iter()
        .map(|(name, root)| {
            format!(
                "{}\n",
                json!({
                    "name": format!("catalogs/local/schemas/local/tables/{name}"),
                    "uri": root.to_str().unwrap(),
                    "partition_columns": ["day"],
                })
            )
        })
        .collect();
    std::fs::write(directory.join("tables.ndjson"), lines).unwrap();
}

fn versions(store: &Path, args: &[&str]) -> Vec<Value> {
    let mut command = pqbench();
    command
        .env("PQB_DRIVER_STORE", store)
        .args(["list", "partition-versions"])
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = command.output().unwrap();
    assert_success(&output, "list partition-versions");
    lines(&output.stdout)
}

fn version_results(store: &Path, name: &str) -> Vec<Value> {
    let output = pqbench()
        .env("PQB_DRIVER_STORE", store)
        .args(["get", "partition-version", name])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_success(&output, "get partition-version");
    lines(&output.stdout)
}

fn summarize(store: &Path, rows: &[Value]) -> Vec<Value> {
    let input: String = rows
        .iter()
        .map(|row| format!("{row}\n"))
        .collect::<String>();
    let mut child = pqbench()
        .env("PQB_DRIVER_STORE", store)
        .args(["summarize", "partition-versions"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert_success(&output, "summarize partition-versions");
    lines(&output.stdout)
}

fn suggestions(store: &Path, parent: &[&str]) -> Vec<Value> {
    let mut command = driver();
    command
        .args(["list", "suggestions"])
        .args(parent)
        .arg("--store")
        .arg(store)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = command.output().unwrap();
    assert_success(&output, "list suggestions");
    lines(&output.stdout)
}

fn lines(bytes: &[u8]) -> Vec<Value> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect()
}

fn partition(row: &Value) -> &str {
    row["name"]
        .as_str()
        .unwrap()
        .rsplit_once("/versions/")
        .unwrap()
        .0
}

fn etag(row: &Value) -> &str {
    row["name"]
        .as_str()
        .unwrap()
        .rsplit_once("/versions/")
        .unwrap()
        .1
}

fn version_directory(store: &Path, row: &Value) -> PathBuf {
    store.join("results").join(partition(row)).join(etag(row))
}

fn files(directory: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            found.push(path);
        }
    }
    found
}

fn stages(store: &Path) -> Vec<PathBuf> {
    files(&store.join("results"))
        .into_iter()
        .filter(|path| path.to_string_lossy().contains(".stage."))
        .collect()
}

/// A walk writes both scripts, the compressed listing, and each partition's
/// results, markers, and listing — and no copy of the sample file.
#[test]
fn a_run_walks_and_processes_every_partition() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("events");
    commit(&root, 0, readable_table(&root, &["1", "2"]));
    walk(directory.path(), &[("events", &root)]);
    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    let output = run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null"));
    assert_success(&output, "the first run");

    for script in ["walk.sh", "process-partition.sh"] {
        let path = store.join(script);
        assert!(path.is_file(), "{script} is missing");
        assert!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o111 != 0,
            "{script} is not executable"
        );
    }
    let listing = std::fs::read(store.join("partitions.ndjson.zst")).unwrap();
    assert!(listing.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]), "not zstd");

    let rows = versions(&store, &[]);
    assert_eq!(rows.len(), 2);
    for row in &rows {
        let directory = version_directory(&store, row);
        for file in [
            "list-partitions.ndjson",
            "price.ndjson",
            "suggestions.ndjson",
            "bytemass.ndjson",
            "_etag",
            "_last_processed_time",
        ] {
            assert!(directory.join(file).is_file(), "{file} for {row}");
        }
        assert_eq!(
            std::fs::read_to_string(directory.join("_etag"))
                .unwrap()
                .trim(),
            etag(row)
        );
        assert!(row["last_processed_time"].as_u64().is_some(), "{row}");
        assert!(!directory.join("sample.parquet").exists(), "{row}");
    }
    assert!(stages(&store).is_empty(), "{:?}", stages(&store));
}

/// A second run with unchanged etags spawns nothing; a fresh walk period
/// skips the walk itself.
#[test]
fn a_second_run_is_an_instant_no_op() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("events");
    commit(&root, 0, readable_table(&root, &["1", "2"]));
    walk(directory.path(), &[("events", &root)]);
    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the first run",
    );
    let first = versions(&store, &[]);
    let processed: Vec<u64> = first
        .iter()
        .map(|row| row["last_processed_time"].as_u64().unwrap())
        .collect();
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the second run",
    );
    assert_eq!(versions(&store, &[]), first);
    let listing = std::fs::read(store.join("partitions.ndjson.zst")).unwrap();
    let stamp = std::fs::read_to_string(store.join("_last_walk_time")).unwrap();
    assert_eq!(
        versions(&store, &[])
            .iter()
            .map(|row| row["last_processed_time"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        processed
    );

    assert_success(
        &run(
            &store,
            &tables,
            &["--jobs", "1", "--walk-period-seconds", "3600"],
            Path::new("/dev/null"),
        ),
        "the fresh-run skip",
    );
    assert_eq!(
        std::fs::read(store.join("partitions.ndjson.zst")).unwrap(),
        listing,
        "the walk ran inside its period"
    );
    assert_eq!(
        std::fs::read_to_string(store.join("_last_walk_time")).unwrap(),
        stamp
    );
}

/// A changed etag reprocesses only that partition; a table the walk no longer
/// lists has its results pruned.
#[test]
fn a_change_reprocesses_one_partition_and_a_dropped_table_is_pruned() {
    let directory = tempfile::tempdir().unwrap();
    let events = directory.path().join("events");
    let orders = directory.path().join("orders");
    commit(&events, 0, readable_table(&events, &["1", "2"]));
    commit(&orders, 0, readable_table(&orders, &["1"]));
    walk(
        directory.path(),
        &[("events", &events), ("orders", &orders)],
    );
    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the first run",
    );
    let before = versions(&store, &[]);
    assert_eq!(before.len(), 3);
    let old = before
        .iter()
        .find(|row| partition(row).ends_with("tables/events/partitions/day%3D1"))
        .unwrap()
        .clone();
    let untouched: Vec<Value> = before
        .iter()
        .filter(|row| row["name"] != old["name"])
        .cloned()
        .collect();

    let size = std::fs::metadata(events.join("day=1/part-0.parquet"))
        .unwrap()
        .len();
    commit(&events, 1, vec![add("day=1/part-1.parquet", "1", size)]);
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the change run",
    );
    let after = versions(&store, &[]);
    assert_eq!(after.len(), 3);
    let changed = after
        .iter()
        .find(|row| partition(row) == partition(&old))
        .unwrap();
    assert_ne!(etag(changed), etag(&old));
    assert!(!version_directory(&store, &old).exists());
    for row in &untouched {
        assert!(
            after.iter().any(|later| later == row),
            "{row} was reprocessed"
        );
    }

    walk(directory.path(), &[("orders", &orders)]);
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the prune run",
    );
    let remaining = versions(&store, &[]);
    assert_eq!(remaining.len(), 1);
    assert!(remaining[0]["name"]
        .as_str()
        .unwrap()
        .contains("/tables/orders/"));
    assert!(!store
        .join("results/catalogs/local/schemas/local/tables/events")
        .exists());
}

/// A low-network run reads each sample file's footer in place: it has mass and
/// partition suggestions, no copy, and no column lint.
#[test]
fn a_low_network_run_copies_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("events");
    commit(&root, 0, readable_table(&root, &["1"]));
    walk(directory.path(), &[("events", &root)]);
    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    assert_success(
        &run(
            &store,
            &tables,
            &["--jobs", "1", "--low-network"],
            Path::new("/dev/null"),
        ),
        "the low-network run",
    );
    let rows = versions(&store, &[]);
    assert_eq!(rows.len(), 1);
    let directory = version_directory(&store, &rows[0]);
    assert!(directory.join("bytemass.ndjson").is_file());
    assert!(directory.join("suggestions.ndjson").is_file());
    assert!(!directory.join("sample.parquet").exists());
    assert!(!directory.join("list-suggestions.ndjson").exists());
}

/// The CLI readers read the store directly: versions, one version's results,
/// the summary, and the measured suggestions.
#[test]
fn the_cli_readers_read_the_store() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("events");
    let removed = 2 * 1024 * 1024;
    commit(&root, 0, small_files_table(&root, 16));
    commit(&root, 1, vec![remove("day=1/gone-0.parquet", "1", removed)]);
    walk(directory.path(), &[("events", &root)]);
    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the run",
    );
    let rows = versions(&store, &[]);
    assert_eq!(rows.len(), 1);
    let name = rows[0]["name"].as_str().unwrap();

    let results = version_results(&store, name);
    assert!(results.iter().any(|record| record.get("rule").is_some()));
    assert!(results.iter().any(|record| record.get("mass").is_some()));
    assert!(results.iter().any(|record| record.get("etag").is_some()));
    assert_eq!(version_results(&store, partition(&rows[0])), results);

    let stats = summarize(&store, &rows);
    assert_eq!(stats.len(), 3);
    let table = stats
        .iter()
        .find(|row| {
            row["name"]
                .as_str()
                .unwrap()
                .ends_with("/tables/events/partitionStats")
        })
        .unwrap();
    assert_eq!(table["partition_count"], 1);
    assert_eq!(table["processed_partition_count"], 1);

    let listed = suggestions(&store, &[]);
    assert!(listed.iter().any(|record| record["rule"] == "small-files"));
    assert!(listed.iter().any(|record| record["rule"] == "tombstones"));
    let savings: Vec<u64> = listed
        .iter()
        .map(|record| record["savings_bytes"].as_u64().unwrap_or(0))
        .collect();
    assert!(savings.windows(2).all(|pair| pair[0] >= pair[1]));
    assert!(suggestions(&store, &["catalogs/other"]).is_empty());
    assert_eq!(suggestions(&store, &["catalogs/local"]).len(), listed.len());

    // Partition suggestions come from `list partition-suggestions` over the
    // partition's metadata alone, without reading a Parquet file.
    let mut partition_level: Vec<Value> = listed
        .iter()
        .filter(|record| record["partition"].is_string())
        .cloned()
        .collect();
    assert!(!partition_level.is_empty(), "{listed:#?}");
    let listing =
        std::fs::read_to_string(version_directory(&store, &rows[0]).join("list-partitions.ndjson"))
            .unwrap();
    let mut child = pqbench()
        .args(["list", "partition-suggestions"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(listing.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert_success(&output, "list partition-suggestions");
    let mut emitted = lines(&output.stdout);
    partition_level.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
    emitted.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
    assert_eq!(emitted, partition_level);
}

/// A failed partition keeps its files; running the printed script by hand
/// fixes it, and the next driver run is then a no-op.
#[test]
fn a_failed_partition_is_fixed_by_running_its_script_by_hand() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("events");
    commit(&root, 0, readable_table(&root, &["1", "2"]));
    std::fs::remove_file(root.join("day=1/part-0.parquet")).unwrap();
    walk(directory.path(), &[("events", &root)]);
    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    let output = run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null"));
    assert!(!output.status.success(), "a missing file did not fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("rerun by hand: bash -x"), "{stderr}");

    let rows = versions(&store, &[]);
    assert_eq!(
        rows.len(),
        1,
        "the healthy partition did not finish: {rows:#?}"
    );
    let healthy = &rows[0];
    let failed = store
        .join("results/catalogs/local/schemas/local/tables/events/partitions/day%3D1")
        .read_dir()
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.to_string_lossy().ends_with(".failed"))
        .expect("no failed directory");
    assert!(failed.join("partition.ndjson").is_file());
    assert!(failed.join("sample.ndjson").is_file());
    let partition_json: Value = serde_json::from_str(
        std::fs::read_to_string(failed.join("partition.ndjson"))
            .unwrap()
            .trim(),
    )
    .unwrap();
    let etag = partition_json["etag"].as_str().unwrap();
    let version = failed.parent().unwrap().join(etag);

    std::fs::copy(fixture(), root.join("day=1/part-0.parquet")).unwrap();
    let manual = Command::new("bash")
        .arg("-x")
        .arg(store.join("process-partition.sh"))
        .arg(&version)
        .arg(failed.join("partition.ndjson"))
        .arg(failed.join("sample.ndjson"))
        .arg(etag)
        .env("PQB_BIN", env!("CARGO_BIN_EXE_pqbench"))
        .env("PQB_CONFIG_FILE", "/dev/null")
        .env("PQB_ENDPOINT", "http://127.0.0.1:1")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_success(&manual, "the manual re-run");
    assert!(version.join("_etag").is_file());
    assert!(version.join("_last_processed_time").is_file());
    assert!(!failed.exists(), "the manual run kept .failed");
    let processed = std::fs::read_to_string(version.join("_last_processed_time")).unwrap();

    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the no-op run",
    );
    let after = versions(&store, &[]);
    assert_eq!(after.len(), 2);
    assert_eq!(
        std::fs::read_to_string(version.join("_last_processed_time")).unwrap(),
        processed,
        "the driver reprocessed a manually fixed partition"
    );
    assert!(healthy["name"].is_string());
}

/// A step that outlives `step-timeout` is killed with its process group and
/// leaves no stage; a binary unlinked mid-run keeps working through the pinned
/// descriptor.
#[test]
fn a_timed_out_step_is_killed_and_a_pinned_binary_survives_unlinking() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("events");
    commit(&root, 0, readable_table(&root, &["1"]));
    walk(directory.path(), &[("events", &root)]);
    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    let config = directory.path().join("run-control");
    std::fs::write(&config, "[DEFAULT]\nstep-timeout = 1\n").unwrap();
    let binary = directory.path().join("pqbench-wrapper");
    std::fs::write(
        &binary,
        format!(
            "#!/usr/bin/env bash\nset -e\ncase \"$1 $2\" in\n  \"list partitions\") sleep 1; exec \"{}\" \"$@\" ;;\n  \"get partition-price\") sleep 60 ;;\n  *) exec \"{}\" \"$@\" ;;\nesac\n",
            env!("CARGO_BIN_EXE_pqbench"),
            env!("CARGO_BIN_EXE_pqbench")
        ),
    )
    .unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
    let child = driver()
        .env("PQB_CONFIG_FILE", &config)
        .args(["run", "--store"])
        .arg(&store)
        .arg("--pqbench")
        .arg(&binary)
        .arg("--walk-tables")
        .arg(&tables)
        .args(["--jobs", "1"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    std::fs::remove_file(&binary).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(!output.status.success(), "the timeout did not fail the run");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("timed out after"), "{stderr}");
    assert!(store.join("partitions.ndjson.zst").is_file());
    assert!(stages(&store).is_empty(), "{:?}", stages(&store));
    assert!(versions(&store, &[]).is_empty());
}
