use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use super::{Resource, TableFile};

/// One partition of a table's snapshot: the active files that share its
/// partition values, folded into totals. An unpartitioned table has one.
///
/// A live record carries the snapshot's totals; the driver's store enriches
/// the same record with its processed time and its stored price's cost bounds.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, Resource)]
#[serde(default)]
pub struct Partition {
    /// `…/tables/{table}/partitions/{partition}`. `{partition}` is the
    /// Hive-style path of the values (`k=v/k2=v2`, the table's partition
    /// column order), encoded to one segment; `unpartitioned` for a table
    /// without partition columns, and for removed files whose `remove`
    /// action records no partition values.
    #[resource(name = "catalogs/{catalog}/schemas/{schema}/tables/{table}/partitions/{partition}")]
    pub name: String,
    /// The log's partition values; a value is `None` for a null partition.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub partition_values: BTreeMap<String, Option<String>>,
    /// Changes when a file is added to or removed from the partition: a hash
    /// of each file's path and size, combined independently of order.
    pub etag: String,
    /// Active files in the partition.
    pub file_count: u64,
    /// Sum of the files' sizes, as the log claims them.
    pub size_bytes: u64,
    /// Sum of the files' record counts, when every file has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_count: Option<u64>,
    /// The smallest file's size.
    pub smallest_file_size_bytes: u64,
    /// The largest file's size.
    pub largest_file_size_bytes: u64,
    /// The oldest file by the log's modification time. Absent when the log
    /// records no per-file time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_file: Option<TableFile>,
    /// The newest file by the log's modification time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_file: Option<TableFile>,
    /// The file a measurement reads for the partition: the one whose path
    /// and size hash lowest, so it is the same file while the partition
    /// holds it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_file: Option<TableFile>,
    /// Files the snapshot removed whose tombstones it still keeps and no
    /// active file holds: stored, and billed, until a vacuum deletes them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_file_count: Option<u64>,
    /// Sum of the removed files' sizes, as the `remove` actions record them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_size_bytes: Option<u64>,
    /// Merge-on-read delete files the snapshot still applies: position and
    /// equality deletes, and a v3 deletion vector. Absent when the partition
    /// holds none, and for a format without delete files (Delta).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_file_count: Option<u64>,
    /// Sum of the delete files' sizes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_size_bytes: Option<u64>,
    /// When `process-partition.sh` last finished at this etag, milliseconds
    /// since the Unix epoch. Absent until the driver's store has processed
    /// the partition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_processed_time: Option<u64>,
    /// The cheapest monthly storage cost across the candidate classes and
    /// tiers of the partition's stored price. Absent until priced, and for
    /// files with no storage class.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lowest_cost_per_month: Option<f64>,
    /// The dearest monthly storage cost across the candidate classes and
    /// tiers of the partition's stored price. Absent until priced, and for
    /// files with no storage class.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub highest_cost_per_month: Option<f64>,
}
