//! `tombstones`, `small-files`, and `delete-files`: the storage a partition's
//! metadata alone shows it does not need, without reading a file.
//!
//! All three rules decide from the totals `list partitions` already folded, so
//! they cost no read and hold for every partition of the walk, including the
//! ones whose files a host with little network never copies. The bytes a
//! tombstone holds are exact (`removed_size_bytes` is the log's own sum), so the
//! `tombstones` record carries that saving; `small-files` and `delete-files`
//! have no byte saving of their own and state a verdict instead.

use crate::v1;

/// The rule id a tombstone suggestion carries.
pub const TOMBSTONES_RULE: &str = "tombstones";

/// The rule id a small-files suggestion carries.
pub const SMALL_FILES_RULE: &str = "small-files";

/// The rule id a delete-files suggestion carries.
pub const DELETE_FILES_RULE: &str = "delete-files";

/// Removed bytes worth a vacuum on their own.
const TOMBSTONES_MIN_BYTES: u64 = 1024 * 1024;

/// Removed bytes worth a vacuum against the active bytes: at least one tenth.
const TOMBSTONES_ACTIVE_DENOMINATOR: u64 = 10;

/// A partition with at least this many files is small-filed when its files are
/// small: a handful of files is a partition, not a problem.
const SMALL_FILES_MIN_COUNT: u64 = 16;

/// The average active file size below which a partition's files are small.
const SMALL_FILES_AVERAGE_BYTES: u64 = 16 * 1024 * 1024;

/// Delete files worth a rewrite on their own: a scan pays for each one, however
/// small it is.
const DELETE_FILES_MIN_COUNT: u64 = 4;

/// Delete bytes worth a rewrite on their own.
const DELETE_FILES_MIN_BYTES: u64 = 1024 * 1024;

/// Delete bytes worth a rewrite against the data they narrow: at least one
/// twentieth, since a delete file is read on every scan it applies to.
const DELETE_FILES_ACTIVE_DENOMINATOR: u64 = 20;

/// The setting that deletes a partition's tombstones.
///
/// Delta keeps a removed file's tombstone for its deleted-file retention, so a
/// vacuum deletes the data file at once and the tombstone on the log's own
/// schedule. Iceberg has no tombstones: an expired snapshot's files go with
/// the snapshot, and the data files no snapshot names any more are orphans.
fn vacuum_remedy() -> String {
    "VACUUM <table> RETAIN 168 HOURS".to_string()
}

/// The setting that compacts a partition's small files.
fn compaction_remedy() -> String {
    "OPTIMIZE <table>".to_string()
}

/// The setting that merges a partition's delete files into its data files.
///
/// A merge-on-read table pays for its deletes twice: the delete files are
/// stored, and every scan reads them alongside the data. Rewriting the data
/// files applies them and leaves the position-delete files empty.
fn delete_remedy() -> String {
    "ALTER TABLE <table> EXECUTE rewrite_data_files; \
     ALTER TABLE <table> EXECUTE rewrite_position_delete_files"
        .to_string()
}

/// The suggestions a partition's metadata alone supports, one per rule that
/// triggers. Every rule is engine-agnostic: the suggestion names the settings
/// of every engine that can apply it.
#[must_use]
pub fn partition_suggestions(partition: &v1::Partition) -> Vec<v1::Suggestion> {
    let rules = [tombstones, small_files, delete_files];
    rules.iter().filter_map(|rule| rule(partition)).collect()
}

fn exceeds_bytes_or_share(bytes: u64, min_bytes: u64, active_bytes: u64, denom: u64) -> bool {
    bytes >= min_bytes || (active_bytes > 0 && bytes.saturating_mul(denom) >= active_bytes)
}

/// The bytes a vacuum recovers: the removed files the log still counts, when
/// they are worth a vacuum on their own or against the active bytes.
fn tombstones(partition: &v1::Partition) -> Option<v1::Suggestion> {
    let removed_bytes = partition.removed_size_bytes.filter(|bytes| *bytes > 0)?;
    let active_bytes = partition.size_bytes;
    if !exceeds_bytes_or_share(
        removed_bytes,
        TOMBSTONES_MIN_BYTES,
        active_bytes,
        TOMBSTONES_ACTIVE_DENOMINATOR,
    ) {
        return None;
    }
    Some(candidate(
        partition,
        TOMBSTONES_RULE,
        format!(
            "{} removed files totalling {} are still stored, {}; a vacuum deletes them",
            partition.removed_file_count.unwrap_or(0),
            human_bytes(removed_bytes),
            kept_text(removed_bytes, active_bytes),
        ),
        vacuum_remedy(),
        Some(removed_bytes),
    ))
}

/// The verdict on a partition whose files are small: enough files, each far
/// below the size a compacted file holds.
fn small_files(partition: &v1::Partition) -> Option<v1::Suggestion> {
    if partition.file_count < SMALL_FILES_MIN_COUNT {
        return None;
    }
    let average_bytes = partition.size_bytes / partition.file_count;
    if average_bytes >= SMALL_FILES_AVERAGE_BYTES {
        return None;
    }
    Some(candidate(
        partition,
        SMALL_FILES_RULE,
        format!(
            "{} files averaging {} each, far below the {} a compacted file holds",
            partition.file_count,
            human_bytes(average_bytes),
            human_bytes(SMALL_FILES_AVERAGE_BYTES),
        ),
        compaction_remedy(),
        None,
    ))
}

/// The verdict on a partition whose merge-on-read delete files are worth
/// rewriting: enough of them, large enough, or large against the data they
/// narrow.
///
/// One delete file is a normal write, not a problem; a scan reads it anyway, so
/// it becomes one when there are several, when the file is large, or when it is
/// not small next to the data it deletes from.
fn delete_files(partition: &v1::Partition) -> Option<v1::Suggestion> {
    let delete_file_count = partition.delete_file_count.filter(|count| *count > 0)?;
    let delete_size_bytes = partition.delete_size_bytes.unwrap_or_default();
    if delete_file_count < DELETE_FILES_MIN_COUNT
        && !exceeds_bytes_or_share(
            delete_size_bytes,
            DELETE_FILES_MIN_BYTES,
            partition.size_bytes,
            DELETE_FILES_ACTIVE_DENOMINATOR,
        )
    {
        return None;
    }
    Some(candidate(
        partition,
        DELETE_FILES_RULE,
        format!(
            "{delete_file_count} delete files totalling {} are merge-on-read deletes, read on \
             every scan and stored until a rewrite folds them into the data",
            human_bytes(delete_size_bytes),
        ),
        delete_remedy(),
        None,
    ))
}

/// A partition rule's record: the partition as its name, and the table above
/// it when the name is a partition name.
fn candidate(
    partition: &v1::Partition,
    rule: &'static str,
    message: String,
    remedy: String,
    savings_bytes: Option<u64>,
) -> v1::Suggestion {
    let table = partition
        .name
        .rsplit_once("/partitions/")
        .map(|(table, _)| table.to_string());
    v1::Suggestion {
        name: v1::name::partition_suggestion(&partition.name, rule),
        rule: rule.to_string(),
        table,
        partition: Some(partition.name.clone()),
        message,
        remedy,
        savings_bytes,
        ..v1::Suggestion::default()
    }
}

/// How the removed bytes compare with the partition's active bytes, in words.
fn kept_text(removed_bytes: u64, active_bytes: u64) -> String {
    if active_bytes == 0 {
        return "with no active file left to keep".to_string();
    }
    let share = 100.0 * removed_bytes as f64 / active_bytes as f64;
    format!(
        "{}% of its {} of active bytes",
        super::percent(share),
        human_bytes(active_bytes)
    )
}

/// A byte count in the largest unit that keeps it above one.
fn human_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    let value = bytes as f64;
    if value >= GIB {
        format!("{:.1} GiB", value / GIB)
    } else if value >= MIB {
        format!("{:.1} MiB", value / MIB)
    } else if value >= KIB {
        format!("{:.1} KiB", value / KIB)
    } else {
        format!("{bytes} B")
    }
}
