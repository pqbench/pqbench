use serde::{Deserialize, Serialize};

use super::Resource;

/// A partition at one etag, as the driver's store holds it: the partition's
/// totals from its listing, its price, and when its `process-partition.sh` last
/// finished at this etag.
///
/// The store is the state: `{store}/results/{partition}/{etag}/` holds the
/// results and its `_etag` and `_last_processed_time` say whether the partition
/// is already done.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, Resource)]
#[serde(default)]
pub struct PartitionVersion {
    /// `…/tables/{table}/partitions/{partition}/versions/{etag}`.
    #[resource(
        name = "catalogs/{catalog}/schemas/{schema}/tables/{table}/partitions/{partition}/versions/{version}"
    )]
    pub name: String,
    /// When the version's listing was written, milliseconds since the Unix
    /// epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub list_time: Option<u64>,
    /// When its `process-partition.sh` last finished at this etag; absent until
    /// it has.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_processed_time: Option<u64>,
    /// The version's files, from its listing.
    pub file_count: u64,
    /// The version's bytes, from its listing.
    pub size_bytes: u64,
    /// The bytes of the files removed from the log but not vacuumed, from its
    /// listing, when the log reports them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub removed_size_bytes: Option<u64>,
    /// When the version's newest file was written, from its listing; absent
    /// when the log records no per-file time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_modification_time: Option<u64>,
    /// The version's monthly storage cost, from its price: the cheapest and
    /// the dearest class or access tier it may be in. Absent until priced,
    /// and for files with no storage class.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lowest_cost_per_month: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub highest_cost_per_month: Option<f64>,
}
