//! The driver's store: five levels of data ids and the two scripts beside them.
//!
//! ```text
//! {store}/walk.sh                    the standalone walk
//! {store}/process-partition.sh       the standalone partition processor
//! {store}/partitions.ndjson.zst      the walk's listing, one Zstandard frame
//! {store}/_last_walk_time            when the walk last finished
//! {store}/.jobs/                     transient per-run job inputs
//! {store}/{catalog}/{schema}/{table}/{partition}/{etag}/  one version's results
//! ```
//!
//! A version's directory holds `list-partitions.ndjson`, `price.ndjson`,
//! `suggestions.ndjson`, `bytemass.ndjson`, `_etag`, and
//! `_last_processed_time`. Every id is one encoded disk segment, and a leading
//! `.` becomes `%2E`, so no data directory can collide with `.jobs`,
//! `.stage.*`, or `.failed`.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::UNIX_EPOCH;

use pqbench_model_v1::{name, Catalog, Partition, PartitionPrice, Schema, Table};
use serde_json::value::RawValue;

pub const STORE_ENV: &str = "PQB_DRIVER_STORE";

pub(crate) const LISTING: &str = "list-partitions.ndjson";
pub(crate) const PRICE: &str = "price.ndjson";
pub(crate) const SUGGESTIONS: &str = "suggestions.ndjson";
pub(crate) const BYTEMASS: &str = "bytemass.ndjson";
pub(crate) const ETAG: &str = "_etag";
pub(crate) const PROCESSED: &str = "_last_processed_time";

const STORE_MARKERS: &[&str] = &[
    "partitions.ndjson.zst",
    "_last_walk_time",
    "walk.sh",
    "process-partition.sh",
];

/// The store `PQB_DRIVER_STORE` names, as an absolute path.
#[must_use]
pub fn env_store() -> Option<PathBuf> {
    std::env::var_os(STORE_ENV).map(|path| absolute(Path::new(&path)))
}

/// `path` resolved against the working directory when relative.
#[must_use]
pub fn absolute(path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|directory| directory.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    }
}

/// One id as a safe disk segment: its name encoding, with a leading `.`
/// replaced by `%2E` so no data directory collides with a dotted one.
fn encode_disk_segment(id: &str) -> String {
    let encoded = name::encode(id);
    match encoded.strip_prefix('.') {
        Some(rest) => format!("%2E{rest}"),
        None => encoded,
    }
}

/// The directory of the ids, one segment each.
fn segments_path(store: &Path, ids: &[String]) -> PathBuf {
    ids.iter().fold(store.to_path_buf(), |path, id| {
        path.join(encode_disk_segment(id))
    })
}

/// The ids of a partition name, in catalog, schema, table and partition order.
fn partition_ids(partition_name: &str) -> Option<Vec<String>> {
    let (catalog, schema, table, partition) = Partition::parse_name(partition_name)?;
    Some(vec![catalog, schema, table, partition])
}

/// The directory of one partition at one etag.
pub(crate) fn version_path(
    store: &Path,
    partition_name: &str,
    etag: &str,
) -> Result<PathBuf, String> {
    let ids = partition_ids(partition_name)
        .ok_or_else(|| format!("{partition_name} is not a partition name"))?;
    if !is_version_name(etag) {
        return Err(format!("invalid etag {etag:?} for {partition_name}"));
    }
    Ok(segments_path(store, &ids).join(etag))
}

/// The target directory a catalog, schema, table, or partition parent names,
/// with its depth below the store root (`0..=4`).
fn scope(store: &Path, parent: Option<&str>) -> Result<(PathBuf, usize), String> {
    let Some(parent) = parent.filter(|parent| !parent.is_empty()) else {
        return Ok((store.to_path_buf(), 0));
    };
    let ids = parse_scope(parent)?;
    let path = segments_path(store, &ids);
    Ok((path, ids.len()))
}

/// The ids a parent name spells, trying the deepest resource first: a bare id
/// is also a catalog id, and `a.b` is also a schema id.
fn parse_scope(parent: &str) -> Result<Vec<String>, String> {
    if let Some((catalog, schema, table, partition)) = Partition::parse_name(parent) {
        return Ok(vec![catalog, schema, table, partition]);
    }
    if let Some((catalog, schema, table)) = Table::parse_name(parent) {
        return Ok(vec![catalog, schema, table]);
    }
    if let Some((catalog, schema)) = Schema::parse_name(parent) {
        return Ok(vec![catalog, schema]);
    }
    if let Some(catalog) = Catalog::parse_name(parent) {
        return Ok(vec![catalog]);
    }
    Err(format!(
        "{parent} is not a catalog, schema, table, or partition name"
    ))
}

/// The level-4 partition directories under `parent` (all when it is absent).
fn partition_directories(store: &Path, parent: Option<&str>) -> Result<Vec<PathBuf>, String> {
    let (target, depth) = scope(store, parent)?;
    if !target.is_dir() {
        return Ok(Vec::new());
    }
    let mut directories = Vec::new();
    collect_partitions(&target, depth, &mut directories)?;
    Ok(directories)
}

fn collect_partitions(
    directory: &Path,
    depth: usize,
    directories: &mut Vec<PathBuf>,
) -> Result<(), String> {
    if depth == 4 {
        directories.push(directory.to_path_buf());
        return Ok(());
    }
    for entry in data_entries(directory)? {
        collect_partitions(&entry.path(), depth + 1, directories)?;
    }
    Ok(())
}

/// The child directories under `directory`, skipping dotted ones.
fn data_entries(directory: &Path) -> Result<Vec<fs::DirEntry>, String> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("cannot read {}: {error}", directory.display())),
    };
    Ok(entries
        .flatten()
        .filter(|entry| entry.file_type().is_ok_and(|file_type| file_type.is_dir()))
        .filter(|entry| !entry_name(entry).starts_with('.'))
        .collect())
}

fn entry_name(entry: &fs::DirEntry) -> String {
    entry.file_name().to_string_lossy().into_owned()
}

/// One finished version directory: its etag and when its script finished.
#[derive(Debug, Clone)]
struct StoredVersion {
    directory: PathBuf,
    etag: String,
    last_processed_time: u64,
}

/// Whether `name` is a safe version directory name: a single plain disk
/// segment, not dotted, not a failure, and not a stage.
fn is_version_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && !name.ends_with(".failed")
        && !name.contains(".stage.")
        && encode_disk_segment(name) == name
}

/// A version directory that finished: its `_etag` matches its name and
/// `_last_processed_time` is a valid number.
fn finished_version(directory: &Path) -> Option<StoredVersion> {
    let etag = directory.file_name()?.to_str()?.to_string();
    if !is_version_name(&etag) {
        return None;
    }
    let recorded = fs::read_to_string(directory.join(ETAG)).ok()?;
    if recorded.trim() != etag {
        return None;
    }
    let last_processed_time = read_milliseconds(&directory.join(PROCESSED))?;
    Some(StoredVersion {
        directory: directory.to_path_buf(),
        etag,
        last_processed_time,
    })
}

fn finished_versions(partition_directory: &Path) -> Result<Vec<StoredVersion>, String> {
    let mut versions = Vec::new();
    for entry in data_entries(partition_directory)? {
        if let Some(version) = finished_version(&entry.path()) {
            versions.push(version);
        }
    }
    Ok(versions)
}

/// The newest finished version of a partition, by processed time then etag.
fn newest_finished(partition_directory: &Path) -> Result<Option<StoredVersion>, String> {
    Ok(finished_versions(partition_directory)?
        .into_iter()
        .max_by_key(|version| (version.last_processed_time, version.etag.clone())))
}

fn read_milliseconds(path: &Path) -> Option<u64> {
    fs::read_to_string(path)
        .ok()
        .and_then(|text| text.trim().parse().ok())
}

/// Whether the version at `directory` already finished at `etag`: the script's
/// instant no-op.
pub(crate) fn is_processed(directory: &Path, etag: &str) -> bool {
    let recorded = fs::read_to_string(directory.join(ETAG)).unwrap_or_default();
    if recorded.trim() != etag {
        return false;
    }
    read_milliseconds(&directory.join(PROCESSED)).is_some()
}

/// The walk's Partition records, decompressed from `partitions.ndjson.zst`.
pub(crate) fn read_walk(store: &Path) -> Result<Vec<Partition>, String> {
    let path = store.join("partitions.ndjson.zst");
    if !path.is_file() {
        return Err(format!(
            "no walk listing at {}; run {} first",
            path.display(),
            store.join("walk.sh").display()
        ));
    }
    let output = Command::new("zstd")
        .arg("-q")
        .arg("-dc")
        .arg(&path)
        .output()
        .map_err(|error| format!("cannot run zstd: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "cannot decompress {}: {}",
            path.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let text =
        String::from_utf8(output.stdout).map_err(|error| format!("bad listing text: {error}"))?;
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).map_err(|error| format!("bad listing row: {error}")))
        .collect()
}

/// The partitions under `parent` (all when it is absent), in name order, each
/// from its newest finished version.
pub fn read_partitions(store: &Path, parent: Option<&str>) -> Result<Vec<Partition>, String> {
    let mut partitions = Vec::new();
    for directory in partition_directories(store, parent)? {
        let Some(version) = newest_finished(&directory)? else {
            continue;
        };
        let label = directory
            .strip_prefix(store)
            .unwrap_or(&directory)
            .to_string_lossy();
        partitions.push(read_enriched_partition(&version, &label)?);
    }
    partitions.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(partitions)
}

fn read_enriched_partition(version: &StoredVersion, label: &str) -> Result<Partition, String> {
    let mut partition = read_listing(&version.directory, label)?;
    partition.last_processed_time = Some(version.last_processed_time);
    apply_price(&mut partition, &version.directory);
    Ok(partition)
}

fn read_listing(directory: &Path, name: &str) -> Result<Partition, String> {
    let listing = fs::read_to_string(directory.join(LISTING))
        .map_err(|error| format!("cannot read the listing of {name}: {error}"))?;
    let line = listing
        .lines()
        .find(|line| !line.trim().is_empty())
        .ok_or_else(|| format!("the listing of {name} is empty"))?;
    serde_json::from_str(line).map_err(|error| format!("bad listing of {name}: {error}"))
}

fn apply_price(partition: &mut Partition, directory: &Path) {
    let Some(price) = read_price(&directory.join(PRICE)) else {
        return;
    };
    let costs: Vec<f64> = price
        .storage_costs
        .iter()
        .map(|cost| cost.cost_per_month)
        .collect();
    partition.lowest_cost_per_month = costs.iter().copied().reduce(f64::min);
    partition.highest_cost_per_month = costs.iter().copied().reduce(f64::max);
}

/// One partition's newest stored results, one raw JSON line each: its price,
/// its suggestions, its column masses, then its enriched listing.
pub fn read_partition_results(store: &Path, name: &str) -> Result<Vec<Box<RawValue>>, String> {
    let Some(ids) = partition_ids(name) else {
        return Err(format!("{name} is not a partition name"));
    };
    let directory = segments_path(store, &ids);
    let Some(version) = newest_finished(&directory)? else {
        return Err(format!("{name} has no results yet"));
    };
    read_results(&version, name)
}

fn read_results(version: &StoredVersion, name: &str) -> Result<Vec<Box<RawValue>>, String> {
    let mut results = Vec::new();
    for (file, all) in [(PRICE, false), (SUGGESTIONS, true), (BYTEMASS, true)] {
        let text = match fs::read_to_string(version.directory.join(file)) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("cannot read {file} of {name}: {error}")),
        };
        for line in text.lines().filter(|line| !line.trim().is_empty()) {
            let record = RawValue::from_string(line.to_owned())
                .map_err(|error| format!("bad result line in {file} of {name}: {error}"))?;
            results.push(record);
            if !all {
                break;
            }
        }
    }
    if version.directory.join(LISTING).is_file() {
        let partition = read_enriched_partition(version, name)?;
        let json = serde_json::to_string(&partition)
            .map_err(|error| format!("cannot serialize {name}: {error}"))?;
        let record = RawValue::from_string(json)
            .map_err(|error| format!("bad listing of {name}: {error}"))?;
        results.push(record);
    }
    if results.is_empty() {
        return Err(format!("{name} has no results yet"));
    }
    Ok(results)
}

/// Acquire an exclusive non-blocking lock on `{store}/.lock`.
pub(crate) fn lock(store: &Path) -> Result<fs::File, String> {
    let path = store.join(".lock");
    let file = fs::File::create(&path)
        .map_err(|error| format!("cannot lock {}: {error}", path.display()))?;
    // SAFETY: `file` owns an open descriptor for the duration of `flock`.
    let status = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if status != 0 {
        return Err(format!(
            "store {} is in use by another process",
            store.display()
        ));
    }
    Ok(file)
}

fn verify_store(store: &Path) -> Result<(), String> {
    if !store.is_dir() {
        return Err(format!("store {} does not exist", store.display()));
    }
    if !STORE_MARKERS
        .iter()
        .any(|marker| store.join(marker).is_file())
    {
        return Err(format!("{} is not a pqbench-driver store", store.display()));
    }
    Ok(())
}

/// Delete the versions beyond `retained_version_count`, the orphaned stages,
/// and the failures a newer run superseded.
pub fn prune(
    store: &Path,
    retained_version_count: usize,
    dry_run: bool,
) -> Result<Vec<PathBuf>, String> {
    if retained_version_count == 0 {
        return Err("retained-version-count must be at least 1".into());
    }
    verify_store(store)?;
    let _lock = if dry_run { None } else { Some(lock(store)?) };
    let mut marked = Vec::new();
    for directory in partition_directories(store, None)? {
        mark_partition(&directory, retained_version_count, &mut marked)?;
    }
    let jobs = store.join(".jobs");
    if jobs.is_dir() {
        marked.push(jobs);
    }
    marked.sort();
    if !dry_run {
        for directory in &marked {
            remove_dir(directory)?;
        }
        remove_empty_directories(store, store, 0);
    }
    Ok(marked)
}

/// Classify a partition directory's children: stages go, excess finished
/// versions go, and a failure goes once a newer run superseded it.
fn mark_partition(
    directory: &Path,
    retained_version_count: usize,
    marked: &mut Vec<PathBuf>,
) -> Result<(), String> {
    let mut versions = Vec::new();
    let mut failures = Vec::new();
    for entry in data_entries(directory)? {
        let name = entry_name(&entry);
        let path = entry.path();
        if name.contains(".stage.") {
            marked.push(path);
        } else if let Some(etag) = name.strip_suffix(".failed") {
            failures.push((etag.to_string(), path));
        } else if let Some(version) = finished_version(&path) {
            versions.push(version);
        }
    }
    mark_excess_versions(&versions, retained_version_count, marked);
    mark_failures(&failures, &versions, marked);
    Ok(())
}

fn mark_excess_versions(
    versions: &[StoredVersion],
    retained_version_count: usize,
    marked: &mut Vec<PathBuf>,
) {
    let mut newest_first = versions.to_vec();
    newest_first.sort_by(|left, right| {
        (right.last_processed_time, &right.etag).cmp(&(left.last_processed_time, &left.etag))
    });
    for version in newest_first.into_iter().skip(retained_version_count) {
        marked.push(version.directory);
    }
}

fn mark_failures(
    failures: &[(String, PathBuf)],
    versions: &[StoredVersion],
    marked: &mut Vec<PathBuf>,
) {
    let finished: BTreeSet<&str> = versions
        .iter()
        .map(|version| version.etag.as_str())
        .collect();
    let newest_time = versions
        .iter()
        .map(|version| version.last_processed_time)
        .max();
    for (etag, path) in failures {
        if finished.contains(etag.as_str()) || is_superseded(path, newest_time) {
            marked.push(path.clone());
        }
    }
}

/// Whether a finished version newer than the failure's modification time
/// superseded it.
fn is_superseded(failure: &Path, newest_time: Option<u64>) -> bool {
    let Some(modified) = modified_time(failure) else {
        return false;
    };
    newest_time.is_some_and(|time| time > modified)
}

/// Remove the `{directory}.stage.*` leftovers a killed script could not trap.
pub(crate) fn remove_stages(directory: &Path) {
    let Some(parent) = directory.parent() else {
        return;
    };
    let Some(name) = directory.file_name().and_then(|name| name.to_str()) else {
        return;
    };
    let prefix = format!("{name}.stage.");
    for entry in fs::read_dir(parent).into_iter().flatten().flatten() {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|entry| entry.starts_with(&prefix))
        {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

/// The name a failed version's files are preserved under: `{directory}.failed`.
pub(crate) fn failed_path(directory: &Path) -> PathBuf {
    let mut path = OsString::from(directory.as_os_str());
    path.push(".failed");
    PathBuf::from(path)
}

fn read_price(path: &Path) -> Option<PartitionPrice> {
    let text = fs::read_to_string(path).ok()?;
    let line = text.lines().find(|line| !line.trim().is_empty())?;
    serde_json::from_str(line).ok()
}

fn modified_time(path: &Path) -> Option<u64> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    let elapsed = modified.duration_since(UNIX_EPOCH).ok()?;
    u64::try_from(elapsed.as_millis()).ok()
}

fn remove_empty_directories(root: &Path, directory: &Path, depth: usize) {
    if depth < 4 {
        let entries: Vec<PathBuf> = fs::read_dir(directory)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| path.is_dir())
            .collect();
        for child in entries {
            remove_empty_directories(root, &child, depth + 1);
        }
    }
    if directory != root
        && fs::read_dir(directory).is_ok_and(|mut entries| entries.next().is_none())
    {
        let _ = fs::remove_dir(directory);
    }
}

fn remove_dir(directory: &Path) -> Result<(), String> {
    match fs::remove_dir_all(directory) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("cannot delete {}: {error}", directory.display())),
    }
}
