use serde::{Deserialize, Serialize};

/// The totals of the partitions under one catalog, schema or table, its
/// singleton child (AIP-156): `summarize partitions` folds them.
///
/// A partition counts once, whether the fold read a live listing or the
/// driver's newest stored version.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PartitionStats {
    /// `catalogs/{catalog}/partitionStats`,
    /// `catalogs/{catalog}/schemas/{schema}/partitionStats`, or
    /// `catalogs/{catalog}/schemas/{schema}/tables/{table}/partitionStats`.
    pub name: String,
    /// The partitions.
    pub partition_count: u64,
    /// Those whose `process-partition.sh` finished at their etag.
    pub processed_partition_count: u64,
    /// The partitions' files and bytes, from their listings.
    pub file_count: u64,
    pub size_bytes: u64,
    /// The bytes removed from the logs but not vacuumed, where the logs
    /// report them.
    pub removed_size_bytes: u64,
    /// The partitions with a monthly cost: the priced ones whose files have a
    /// storage class.
    pub priced_partition_count: u64,
    /// Those partitions' monthly cost, summed over their cheapest and their
    /// dearest class or access tier. Absent when none has a cost.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lowest_cost_per_month: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub highest_cost_per_month: Option<f64>,
    /// When the newest file of any partition was written.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_modification_time: Option<u64>,
}
