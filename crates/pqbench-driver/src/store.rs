//! The driver's store: the results directory and the two scripts beside it.
//!
//! ```text
//! {store}/walk.sh                    the standalone walk
//! {store}/process-partition.sh       the standalone partition processor
//! {store}/partitions.ndjson.zst      the walk's listing, one Zstandard frame
//! {store}/_last_walk_time            when the walk last finished
//! {store}/results/{partition}/{etag}/  a version's results and markers
//! ```
//!
//! A version's directory holds `list-partitions.ndjson`, `price.ndjson`,
//! `suggestions.ndjson`, `bytemass.ndjson`, `_etag`, and
//! `_last_processed_time`. The two markers are the whole state: a run whose
//! `_etag` matches the walk and that has `_last_processed_time` is done.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::UNIX_EPOCH;

use pqbench_model_v1::{Partition, PartitionPrice, PartitionVersion, Suggestion};
use serde_json::value::RawValue;

pub const STORE_ENV: &str = "PQB_DRIVER_STORE";

pub(crate) const RESULTS: &str = "results";
pub(crate) const LISTING: &str = "list-partitions.ndjson";
pub(crate) const PRICE: &str = "price.ndjson";
pub(crate) const SUGGESTIONS: &str = "suggestions.ndjson";
pub(crate) const BYTEMASS: &str = "bytemass.ndjson";
pub(crate) const ETAG: &str = "_etag";
pub(crate) const PROCESSED: &str = "_last_processed_time";

/// The store `PQB_DRIVER_STORE` names, as an absolute path.
#[must_use]
pub fn env_store() -> Option<PathBuf> {
    std::env::var_os(STORE_ENV).map(|path| absolute(Path::new(&path)))
}

pub(crate) fn absolute(path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|directory| directory.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    }
}

/// The directory of one partition at one etag.
pub(crate) fn version_path(store: &Path, partition: &str, etag: &str) -> PathBuf {
    store.join(RESULTS).join(partition).join(etag)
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

fn read_milliseconds(path: &Path) -> Option<u64> {
    fs::read_to_string(path)
        .ok()
        .and_then(|text| text.trim().parse().ok())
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

/// The partition versions under `parent` (all when it is absent), in name
/// order, as the results directories hold them now.
pub fn read_versions(store: &Path, parent: Option<&str>) -> Result<Vec<PartitionVersion>, String> {
    if let Some(parent) = parent.filter(|parent| !parent.is_empty()) {
        check_parent(parent)?;
    }
    let mut versions = Vec::new();
    for (partition, etag, directory) in version_dirs(store)? {
        let name = format!("{partition}/versions/{etag}");
        if let Some(parent) = parent.filter(|parent| !parent.is_empty()) {
            if !matches_parent(&name, parent) {
                continue;
            }
        }
        versions.push(read_version(&partition, &etag, &directory)?);
    }
    versions.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(versions)
}

/// One version's stored results, one raw JSON line each: its price, its
/// suggestions, its column masses, then its listing.
pub fn read_version_results(store: &Path, name: &str) -> Result<Vec<Box<RawValue>>, String> {
    let directories = version_dirs(store)?;
    let found = directories
        .iter()
        .find(|entry| format!("{}/versions/{}", entry.0, entry.1) == name)
        .or_else(|| {
            directories
                .iter()
                .filter(|entry| entry.0 == name)
                .max_by_key(|entry| {
                    read_version(&entry.0, &entry.1, &entry.2)
                        .ok()
                        .and_then(|version| version.last_processed_time)
                })
        })
        .ok_or_else(|| format!("{name} has no results yet"))?;
    let mut results = Vec::new();
    for (file, all) in [
        (PRICE, false),
        (SUGGESTIONS, true),
        (BYTEMASS, true),
        (LISTING, false),
    ] {
        let text = match fs::read_to_string(found.2.join(file)) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("cannot read {file}: {error}")),
        };
        for line in text.lines().filter(|line| !line.trim().is_empty()) {
            let record = RawValue::from_string(line.to_owned())
                .map_err(|error| format!("bad result line in {file}: {error}"))?;
            results.push(record);
            if !all {
                break;
            }
        }
    }
    if results.is_empty() {
        return Err(format!("{name} has no results yet"));
    }
    Ok(results)
}

/// The suggestions the processed versions under `parent` measured, largest
/// saving first.
pub fn read_suggestions(store: &Path, parent: Option<&str>) -> Result<Vec<Suggestion>, String> {
    if let Some(parent) = parent.filter(|parent| !parent.is_empty()) {
        check_parent(parent)?;
    }
    let mut suggestions: Vec<Suggestion> = Vec::new();
    for (partition, etag, directory) in version_dirs(store)? {
        let name = format!("{partition}/versions/{etag}");
        if let Some(parent) = parent.filter(|parent| !parent.is_empty()) {
            if !name.starts_with(parent) {
                continue;
            }
        }
        if read_version(&partition, &etag, &directory)?
            .last_processed_time
            .is_none()
        {
            continue;
        }
        let text = match fs::read_to_string(directory.join(SUGGESTIONS)) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("cannot read suggestions: {error}")),
        };
        for line in text.lines().filter(|line| !line.trim().is_empty()) {
            suggestions.push(
                serde_json::from_str(line)
                    .map_err(|error| format!("bad suggestion line: {error}"))?,
            );
        }
    }
    suggestions.sort_by(|left, right| {
        right
            .savings_bytes
            .cmp(&left.savings_bytes)
            .then_with(|| left.name.cmp(&right.name))
    });
    Ok(suggestions)
}

/// Delete the results of the versions the current walk does not name, and the
/// stage directories or failures a killed run left.
pub(crate) fn prune(store: &Path, expected: &BTreeSet<PathBuf>) -> Result<(), String> {
    for (_, _, directory) in version_dirs(store)? {
        if !expected.contains(&directory) {
            remove_dir(&directory)?;
        }
    }
    prune_failures(store, expected)?;
    let results = store.join(RESULTS);
    remove_empty_directories(&results, &results);
    Ok(())
}

/// Delete a partition's `.failed/` directory, or keep it while its version is
/// still expected: the manual re-run reads it.
pub(crate) fn prune_failures(store: &Path, expected: &BTreeSet<PathBuf>) -> Result<(), String> {
    let results = store.join(RESULTS);
    for (_, directory) in all_dirs(&results, &results)? {
        let Some(name) = directory.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name.contains(".stage.") {
            remove_dir(&directory)?;
        } else if let Some(base) = name.strip_suffix(".failed") {
            let base = directory.with_file_name(base);
            if !expected.contains(&base) {
                remove_dir(&directory)?;
            }
        }
    }
    Ok(())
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

fn read_version(partition: &str, etag: &str, directory: &Path) -> Result<PartitionVersion, String> {
    let listing = fs::read_to_string(directory.join(LISTING))
        .map_err(|error| format!("cannot read the listing of {partition}: {error}"))?;
    let line = listing
        .lines()
        .find(|line| !line.trim().is_empty())
        .ok_or_else(|| format!("the listing of {partition} is empty"))?;
    let partition_record: Partition = serde_json::from_str(line)
        .map_err(|error| format!("bad listing of {partition}: {error}"))?;
    let recorded = fs::read_to_string(directory.join(ETAG)).unwrap_or_default();
    let last_processed_time = if recorded.trim() == etag {
        read_milliseconds(&directory.join(PROCESSED))
    } else {
        None
    };
    let price = read_price(&directory.join(PRICE));
    let costs: Vec<f64> = price
        .as_ref()
        .map(|price| {
            price
                .storage_costs
                .iter()
                .map(|cost| cost.cost_per_month)
                .collect()
        })
        .unwrap_or_default();
    Ok(PartitionVersion {
        name: format!("{partition}/versions/{etag}"),
        list_time: modified_time(&listing_path(directory)),
        last_processed_time,
        file_count: partition_record.file_count,
        size_bytes: partition_record.size_bytes,
        removed_size_bytes: partition_record.removed_size_bytes,
        last_modification_time: partition_record
            .last_file
            .as_ref()
            .and_then(|file| file.modification_time),
        lowest_cost_per_month: costs.iter().copied().reduce(f64::min),
        highest_cost_per_month: costs.iter().copied().reduce(f64::max),
    })
}

fn listing_path(directory: &Path) -> PathBuf {
    directory.join(LISTING)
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

/// The version directories under `{store}/results`, as their partition name,
/// etag and path. A partition id is one encoded segment, so a version is a leaf;
/// `.failed` and `.stage.*` directories are not versions.
pub(crate) fn version_dirs(store: &Path) -> Result<Vec<(String, String, PathBuf)>, String> {
    let results = store.join(RESULTS);
    let mut dirs = Vec::new();
    for (name, directory) in leaf_dirs(&results, &results)? {
        let mut segments = name.rsplitn(2, '/');
        let Some(etag) = segments.next() else {
            continue;
        };
        let Some(partition) = segments.next() else {
            continue;
        };
        if etag.ends_with(".failed") || etag.contains(".stage.") {
            continue;
        }
        dirs.push((partition.to_string(), etag.to_string(), directory));
    }
    Ok(dirs)
}

/// Every leaf directory under `root`, with its `/`-separated name.
fn leaf_dirs(root: &Path, directory: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("cannot read {}: {error}", directory.display())),
    };
    let children: Vec<PathBuf> = entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect();
    if children.is_empty() {
        let name = directory
            .strip_prefix(root)
            .unwrap_or(directory)
            .to_string_lossy()
            .into_owned();
        if name.is_empty() {
            return Ok(Vec::new());
        }
        return Ok(vec![(name, directory.to_path_buf())]);
    }
    let mut leaves = Vec::new();
    for child in children {
        leaves.extend(leaf_dirs(root, &child)?);
    }
    Ok(leaves)
}

/// Every directory under `root`, so a failure directory is found however deep
/// its partition id is.
fn all_dirs(root: &Path, directory: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("cannot read {}: {error}", directory.display())),
    };
    let mut dirs = Vec::new();
    for child in entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
    {
        let name = child
            .strip_prefix(root)
            .unwrap_or(&child)
            .to_string_lossy()
            .into_owned();
        dirs.push((name, child.clone()));
        dirs.extend(all_dirs(root, &child)?);
    }
    Ok(dirs)
}

fn remove_empty_directories(root: &Path, directory: &Path) {
    let entries: Vec<PathBuf> = fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect();
    for child in entries {
        remove_empty_directories(root, &child);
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

/// Whether `name` is `parent` or rides under it, on a segment boundary.
fn matches_parent(name: &str, parent: &str) -> bool {
    name == parent
        || name
            .strip_prefix(parent)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// A parent is a catalog, schema, table, partition or version name.
fn check_parent(parent: &str) -> Result<(), String> {
    let segments: Vec<&str> = parent.split('/').collect();
    let literals = ["catalogs", "schemas", "tables", "partitions", "versions"];
    let valid = segments.len().is_multiple_of(2)
        && segments.len() <= literals.len() * 2
        && segments
            .chunks(2)
            .enumerate()
            .all(|(at, pair)| pair[0] == literals[at] && !pair[1].is_empty());
    if valid {
        return Ok(());
    }
    Err(format!(
        "{parent} is not a catalog, schema, table, partition, or version name"
    ))
}
