#![cfg(feature = "delta")]

//! The driver's blackbox tests: the two scripts, the idempotency they give,
//! the append-only layout, pruning, the CLI readers, and the manual re-run
//! that fixes a failed partition. No catalog runs here, so every table is
//! local.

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

/// Append one real Parquet file to the table's log.
fn append_file(root: &Path, version: u64, path: &str, day: &str) {
    let size = std::fs::metadata(fixture()).unwrap().len();
    let file = root.join(path);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::copy(fixture(), &file).unwrap();
    commit(root, version, vec![add(path, day, size)]);
}

/// A table whose one partition holds several fixture copies.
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

/// `list partitions` over the store, optionally scoped by a parent name.
fn partitions(store: &Path, parent: Option<&str>) -> Vec<Value> {
    let mut command = pqbench();
    command
        .env("PQB_DRIVER_STORE", store)
        .args(["list", "partitions", "--store"])
        .arg(store)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(parent) = parent {
        command.arg(parent);
    }
    let output = command.output().unwrap();
    assert_success(&output, "list partitions");
    lines(&output.stdout)
}

fn partition_results(store: &Path, name: &str) -> Vec<Value> {
    let output = pqbench()
        .args(["get", "partition", name, "--store"])
        .arg(store)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_success(&output, "get partition");
    lines(&output.stdout)
}

/// Pipe `list partitions --store` into `summarize partitions`.
fn summarize(store: &Path, parent: Option<&str>) -> Vec<Value> {
    let mut list = pqbench();
    list.args(["list", "partitions", "--store"])
        .arg(store)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(parent) = parent {
        list.arg(parent);
    }
    let mut list = list.spawn().unwrap();
    let stdout = list.stdout.take().unwrap();
    let output = pqbench()
        .args(["summarize", "partitions"])
        .stdin(Stdio::from(stdout))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(list.wait().unwrap().success(), "list partitions failed");
    assert_success(&output, "summarize partitions");
    lines(&output.stdout)
}

fn prune(store: &Path, config: &Path, flags: &[&str]) -> Output {
    let mut command = pqbench();
    command
        .env("PQB_CONFIG_FILE", config)
        .args(["prune", "--store"])
        .arg(store)
        .args(flags)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.output().unwrap()
}

fn lines(bytes: &[u8]) -> Vec<Value> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect()
}

fn etag(row: &Value) -> &str {
    row["etag"].as_str().unwrap()
}

/// The `{store}/{catalog}/{schema}/{table}/{partition}` directory: each id
/// is one disk segment.
fn partition_directory(store: &Path, row: &Value) -> PathBuf {
    let name = row["name"].as_str().unwrap();
    let segments: Vec<&str> = name.split('/').collect();
    store
        .join(segments[1])
        .join(segments[3])
        .join(segments[5])
        .join(segments[7])
}

fn version_directory(store: &Path, row: &Value) -> PathBuf {
    partition_directory(store, row).join(etag(row))
}

fn child_directories(directory: &Path) -> Vec<PathBuf> {
    let mut found: Vec<PathBuf> = std::fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .filter(|path| {
            !path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with('.'))
        })
        .collect();
    found.sort();
    found
}

/// The partition's finished version directories, oldest first by their
/// recorded processed time then their etag.
fn versions_oldest_first(partition: &Path) -> Vec<PathBuf> {
    let mut found: Vec<(u64, String, PathBuf)> = child_directories(partition)
        .into_iter()
        .filter_map(|path| {
            let name = path.file_name()?.to_str()?.to_string();
            if name.ends_with(".failed") || name.contains(".stage.") {
                return None;
            }
            let recorded = std::fs::read_to_string(path.join("_etag")).ok()?;
            if recorded.trim() != name {
                return None;
            }
            let time = std::fs::read_to_string(path.join("_last_processed_time"))
                .ok()?
                .trim()
                .parse()
                .ok()?;
            Some((time, name, path))
        })
        .collect();
    found.sort_by(|left, right| (left.0, &left.1).cmp(&(right.0, &right.1)));
    found.into_iter().map(|(_, _, path)| path).collect()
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
    files(store)
        .into_iter()
        .filter(|path| path.to_string_lossy().contains(".stage."))
        .collect()
}

fn append_line(path: &Path, line: &str) {
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(line.as_bytes()).unwrap();
    file.write_all(b"\n").unwrap();
}

/// A walk writes both scripts, the compressed listing, and each partition at
/// the five-level layout, with its results and markers — and no copy of the
/// sample file.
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
    assert!(
        !store.join("results").exists(),
        "the old results dir remains"
    );
    assert!(
        !store.join(".jobs").exists(),
        "the transient jobs dir remains"
    );

    let rows = partitions(&store, None);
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
        assert!(
            directory.starts_with(store.join("local/local/events")),
            "{}",
            directory.display()
        );
    }
    assert!(stages(&store).is_empty(), "{:?}", stages(&store));

    // Explicit `--store` reads the store even when stdin is a redirected file.
    let heredoc = tempfile::NamedTempFile::new().unwrap();
    let output = pqbench()
        .args(["list", "partitions", "--store"])
        .arg(&store)
        .stdin(Stdio::from(heredoc.reopen().unwrap()))
        .output()
        .unwrap();
    assert_success(&output, "list partitions --store under a file stdin");
    assert_eq!(lines(&output.stdout), rows);

    // The store is also the fallback when no flag names it.
    let output = pqbench()
        .env("PQB_DRIVER_STORE", &store)
        .args(["list", "partitions"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_success(&output, "list partitions from the environment");
    assert_eq!(lines(&output.stdout), rows);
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
    let first = partitions(&store, None);
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the second run",
    );
    assert_eq!(partitions(&store, None), first);
    let listing = std::fs::read(store.join("partitions.ndjson.zst")).unwrap();
    let stamp = std::fs::read_to_string(store.join("_last_walk_time")).unwrap();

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
    assert_eq!(partitions(&store, None), first);
}

/// A run is append-only: each changed etag leaves a version directory, and a
/// table the walk omits keeps every result it had.
#[test]
fn a_run_keeps_every_version_and_an_omitted_table() {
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
    let before = partitions(&store, None);
    let changed = before
        .iter()
        .find(|row| {
            row["name"]
                .as_str()
                .unwrap()
                .contains("tables/events/partitions/day%3D1")
        })
        .unwrap()
        .clone();
    let partition = partition_directory(&store, &changed);

    for (version, path) in [(1, "day=1/part-1.parquet"), (2, "day=1/part-2.parquet")] {
        append_file(&events, version, path, "1");
        assert_success(
            &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
            "the change run",
        );
    }

    let versions = versions_oldest_first(&partition);
    assert_eq!(versions.len(), 3, "{versions:?}");
    for version in &versions {
        assert!(version.is_dir(), "{} is missing", version.display());
    }
    assert_eq!(child_directories(&partition).len(), 3);

    walk(directory.path(), &[("orders", &orders)]);
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the omitted-table run",
    );
    for version in &versions {
        assert!(version.is_dir(), "{} was pruned", version.display());
    }
    let after = partitions(&store, None);
    assert!(
        after
            .iter()
            .any(|row| row["name"].as_str().unwrap().contains("/tables/events/")),
        "the omitted table was dropped: {after:#?}"
    );
    assert!(
        after
            .iter()
            .any(|row| row["name"].as_str().unwrap().contains("/tables/orders/")),
        "the walked table is missing: {after:#?}"
    );
}

/// A low-network run reads each sample file's footer in place: it has mass, an
/// empty suggestions file, no copy, and no column lint.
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
    let rows = partitions(&store, None);
    assert_eq!(rows.len(), 1);
    let directory = version_directory(&store, &rows[0]);
    assert!(directory.join("bytemass.ndjson").is_file());
    assert!(directory.join("suggestions.ndjson").is_file());
    assert!(!directory.join("sample.parquet").exists());
}

/// The CLI readers read only each partition's newest version, and a parent
/// scope takes either the canonical name or the dotted shorthand.
#[test]
fn the_cli_readers_read_only_the_newest_version() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("events");
    commit(&root, 0, small_files_table(&root, 16));
    walk(directory.path(), &[("events", &root)]);
    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the first run",
    );
    for (version, path) in [(1, "day=1/part-16.parquet"), (2, "day=1/part-17.parquet")] {
        append_file(&root, version, path, "1");
        assert_success(
            &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
            "the change run",
        );
    }

    let rows = partitions(&store, None);
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row["file_count"], 18, "{row}");
    assert!(row["last_processed_time"].as_u64().is_some(), "{row}");
    let partition = partition_directory(&store, row);
    let versions = versions_oldest_first(&partition);
    assert_eq!(versions.len(), 3, "{versions:?}");
    let newest = version_directory(&store, row);
    assert_eq!(versions.last().unwrap(), &newest);

    // Put a marker in each older version's results; the newest-only readers
    // must never show it.
    let marker = r#"{"name":"blobs/file/stale/columns/a/suggestions/stale-marker","rule":"stale-marker","message":"stale","remedy":"none","savings_bytes":999999999}"#;
    for version in &versions[..2] {
        append_line(&version.join("suggestions.ndjson"), marker);
        append_line(&version.join("bytemass.ndjson"), r#"{"stale":true}"#);
    }

    let results = partition_results(&store, row["name"].as_str().unwrap());
    assert!(
        !results.iter().any(|record| record.get("stale").is_some()),
        "a stale result leaked: {results:#?}"
    );
    assert!(
        !results
            .iter()
            .any(|record| record["rule"] == "stale-marker"),
        "a stale suggestion leaked: {results:#?}"
    );
    assert!(results.iter().any(|record| record.get("mass").is_some()));
    assert!(
        results
            .iter()
            .any(|record| record.get("etag").is_some()
                && record.get("last_processed_time").is_some()),
        "the listing record from get partition lacked last_processed_time: {results:#?}"
    );

    assert_eq!(
        partitions(&store, Some("catalogs/local/schemas/local/tables/events")),
        rows
    );
    assert_eq!(partitions(&store, Some("local.local.events")), rows);
    assert!(partitions(&store, Some("catalogs/other")).is_empty());

    let stats = summarize(&store, None);
    let table = stats
        .iter()
        .find(|row| {
            row["name"]
                .as_str()
                .unwrap()
                .ends_with("/tables/events/partitionStats")
        })
        .unwrap();
    assert_eq!(table["partition_count"], 1, "versions were double-counted");
    assert_eq!(table["file_count"], 18);
    assert_eq!(table["processed_partition_count"], 1);
    assert_eq!(
        summarize(&store, Some("local.local.events")),
        stats,
        "the dotted scope differs"
    );
}

/// `prune` deletes only the versions beyond the retained count, and a profile
/// override changes that count.
#[test]
fn prune_keeps_the_retained_versions() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("events");
    commit(&root, 0, readable_table(&root, &["1"]));
    walk(directory.path(), &[("events", &root)]);
    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the first run",
    );
    for (version, path) in [(1, "day=1/part-1.parquet"), (2, "day=1/part-2.parquet")] {
        std::thread::sleep(Duration::from_millis(20));
        append_file(&root, version, path, "1");
        assert_success(
            &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
            "the change run",
        );
    }
    let row = partitions(&store, None).remove(0);
    let partition = partition_directory(&store, &row);
    let versions = versions_oldest_first(&partition);
    assert_eq!(versions.len(), 3, "{versions:?}");
    let (oldest, middle, newest) = (&versions[0], &versions[1], &versions[2]);

    let config = directory.path().join("run-control");
    std::fs::write(
        &config,
        "[DEFAULT]\nretained-version-count = 2\n\n[keep-one]\nretained-version-count = 1\n",
    )
    .unwrap();

    let dry_run = prune(&store, &config, &["--dry-run"]);
    assert_success(&dry_run, "prune --dry-run");
    let printed: Vec<PathBuf> = String::from_utf8(dry_run.stdout)
        .unwrap()
        .lines()
        .map(PathBuf::from)
        .collect();
    assert_eq!(printed, vec![oldest.clone()]);
    for version in &versions {
        assert!(version.is_dir(), "a dry run deleted {}", version.display());
    }

    let profile = prune(&store, &config, &["--dry-run", "--profile", "keep-one"]);
    assert_success(&profile, "prune --dry-run --profile");
    let printed: Vec<PathBuf> = String::from_utf8(profile.stdout)
        .unwrap()
        .lines()
        .map(PathBuf::from)
        .collect();
    assert_eq!(printed, vec![oldest.clone(), middle.clone()]);

    let removed = prune(&store, &config, &[]);
    assert_success(&removed, "prune");
    assert!(removed.stdout.is_empty(), "prune was not silent");
    assert!(!oldest.exists(), "the oldest version remains");
    assert!(middle.is_dir(), "the second version was deleted");
    assert!(newest.is_dir(), "the newest version was deleted");
    assert_eq!(partitions(&store, None), vec![row]);
}

/// `prune` removes orphaned stages, superseded failures, leftover jobs, and
/// empty parent directories, while keeping a failure newer than every finished
/// version.
#[test]
fn prune_removes_stages_failures_and_empty_parents() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("events");
    commit(&root, 0, readable_table(&root, &["1"]));
    walk(directory.path(), &[("events", &root)]);
    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the first run",
    );
    let row = partitions(&store, None).remove(0);
    let partition = partition_directory(&store, &row);
    let first = version_directory(&store, &row);

    let stage = partition.join(format!("{}.stage.999", etag(&row)));
    std::fs::create_dir_all(&stage).unwrap();
    std::fs::write(stage.join("listing.ndjson"), "{}\n").unwrap();

    let superseded = partition.join("00000000000000aa.failed");
    std::fs::create_dir_all(&superseded).unwrap();
    std::fs::write(superseded.join("partition.ndjson"), "{}\n").unwrap();

    std::thread::sleep(Duration::from_millis(30));
    append_file(&root, 1, "day=1/part-1.parquet", "1");
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], Path::new("/dev/null")),
        "the change run",
    );
    let row = partitions(&store, None).remove(0);
    let second = version_directory(&store, &row);
    assert_ne!(first, second);
    assert!(first.is_dir() && second.is_dir());

    let unsuperseded = partition.join("ffffffffffffffff.failed");
    std::fs::create_dir_all(&unsuperseded).unwrap();
    std::fs::write(unsuperseded.join("partition.ndjson"), "{}\n").unwrap();
    let empty_unsuperseded = partition.join("eeeeeeeeeeeeeeee.failed");
    std::fs::create_dir_all(&empty_unsuperseded).unwrap();

    let ghost = store.join("local/local/ghost/day%3D1");
    std::fs::create_dir_all(&ghost).unwrap();
    let jobs = store.join(".jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    std::fs::write(jobs.join("0.partition.ndjson"), "{}\n").unwrap();

    let removed = prune(&store, Path::new("/dev/null"), &[]);
    assert_success(&removed, "prune");
    assert!(!stage.exists(), "the orphaned stage remains");
    assert!(!superseded.exists(), "the superseded failure remains");
    assert!(unsuperseded.is_dir(), "the current failure was deleted");
    assert!(
        empty_unsuperseded.is_dir(),
        "an empty current failure was deleted"
    );
    assert!(!ghost.exists(), "the empty table directory remains");
    assert!(!jobs.exists(), "the leftover jobs directory remains");
    assert!(first.is_dir(), "the first finished version was deleted");
    assert!(second.is_dir(), "the newest finished version was deleted");

    // A non-store directory with deep subdirectories is refused untouched.
    let unrelated = directory.path().join("not-a-store");
    let nested = unrelated.join("a/b/c/d/e");
    std::fs::create_dir_all(&nested).unwrap();
    let refused = prune(&unrelated, Path::new("/dev/null"), &[]);
    assert!(
        !refused.status.success(),
        "prune accepted a non-store directory"
    );
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("is not a pqbench-driver store"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(nested.is_dir(), "prune deleted inside a non-store");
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

    let rows = partitions(&store, None);
    assert_eq!(
        rows.len(),
        1,
        "the healthy partition did not finish: {rows:#?}"
    );
    let healthy = &rows[0];
    let partition = store.join("local/local/events/day%3D1");
    let failed = std::fs::read_dir(&partition)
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
    let after = partitions(&store, None);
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
    let symlink = directory.path().join("pqbench-link");
    std::os::unix::fs::symlink(&binary, &symlink).unwrap();
    std::fs::create_dir_all(&store).unwrap();
    let stale_pin = store.join(".pqbench.999999");
    std::fs::write(&stale_pin, b"stale").unwrap();
    let child = driver()
        .env("PQB_CONFIG_FILE", &config)
        .args(["run", "--store"])
        .arg(&store)
        .arg("--pqbench")
        .arg(&symlink)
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
    std::fs::remove_file(&symlink).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(!output.status.success(), "the timeout did not fail the run");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("timed out after"), "{stderr}");
    assert!(store.join("partitions.ndjson.zst").is_file());
    assert!(stages(&store).is_empty(), "{:?}", stages(&store));
    assert!(partitions(&store, None).is_empty());
    assert!(!stale_pin.exists(), "stale pinned binary was not swept");
    let leftover_pins: Vec<_> = std::fs::read_dir(&store)
        .unwrap()
        .flatten()
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(".pqbench."))
        .collect();
    assert!(leftover_pins.is_empty(), "{leftover_pins:?}");
}

/// `partition-max-age-days` in `~/.pqbenchrc` schedules only partitions whose
/// first file was added within the configured age, leaving older partitions
/// unprocessed while keeping the walk complete.
#[test]
fn partition_max_age_days_skips_older_partitions() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("events");
    let size = std::fs::metadata(fixture()).unwrap().len();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let day_ms = 86_400_000i64;
    let mut actions = protocol("55555555-5555-5555-5555-555555555555");
    for (day, age_days) in [("fresh", 1), ("old", 15)] {
        let path = format!("day={day}/part-0.parquet");
        std::fs::create_dir_all(root.join(format!("day={day}"))).unwrap();
        std::fs::copy(fixture(), root.join(&path)).unwrap();
        actions.push(json!({"add": {
            "path": path,
            "partitionValues": {"day": day},
            "size": size,
            "modificationTime": now_ms - age_days * day_ms,
            "dataChange": true
        }}));
    }
    commit(&root, 0, actions);
    walk(directory.path(), &[("events", &root)]);

    let store = directory.path().join("store");
    let tables = directory.path().join("tables.ndjson");
    let config = directory.path().join("run-control");
    std::fs::write(&config, "[DEFAULT]\npartition-max-age-days = 7\n").unwrap();
    assert_success(
        &run(&store, &tables, &["--jobs", "1"], &config),
        "driver run",
    );

    let processed = partitions(&store, None);
    assert_eq!(processed.len(), 1, "{processed:?}");
    assert!(processed[0]["name"]
        .as_str()
        .unwrap()
        .contains("day%3Dfresh"));
}
