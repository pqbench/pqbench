//! `partition::stats`: partitions folded into totals per catalog, schema and
//! table.

use std::collections::BTreeMap;

use crate::v1::{Partition, PartitionStats};

/// The running totals: one [`PartitionStats`] per catalog, schema and table
/// seen, so the memory is the number of those, not of versions.
#[derive(Debug, Default)]
pub struct Summary {
    stats: BTreeMap<String, PartitionStats>,
}

impl Summary {
    /// Count one partition into its catalog's, schema's and table's totals.
    ///
    /// # Errors
    /// Fails when the partition's name is not a partition name.
    pub fn add(&mut self, partition: &Partition) -> Result<(), String> {
        let ids = Partition::parse_name(&partition.name)
            .ok_or_else(|| format!("{} is not a partition", partition.name))?;
        let (catalog, schema, table, _) = ids;
        let parents = [
            format!("catalogs/{catalog}"),
            format!("catalogs/{catalog}/schemas/{schema}"),
            format!("catalogs/{catalog}/schemas/{schema}/tables/{table}"),
        ];
        for parent in parents {
            let stats = self
                .stats
                .entry(parent)
                .or_insert_with_key(|parent| PartitionStats {
                    name: format!("{parent}/partitionStats"),
                    ..PartitionStats::default()
                });
            add(stats, partition);
        }
        Ok(())
    }

    /// The totals, in name order: each catalog before its schemas, each
    /// schema before its tables.
    #[must_use]
    pub fn into_stats(self) -> Vec<PartitionStats> {
        self.stats.into_values().collect()
    }
}

fn add(stats: &mut PartitionStats, partition: &Partition) {
    if partition.last_processed_time.is_some() {
        stats.processed_partition_count += 1;
    }
    stats.partition_count += 1;
    stats.file_count += partition.file_count;
    stats.size_bytes += partition.size_bytes;
    stats.removed_size_bytes += partition.removed_size_bytes.unwrap_or(0);
    if let (Some(lowest), Some(highest)) = (
        partition.lowest_cost_per_month,
        partition.highest_cost_per_month,
    ) {
        stats.priced_partition_count += 1;
        *stats.lowest_cost_per_month.get_or_insert(0.0) += lowest;
        *stats.highest_cost_per_month.get_or_insert(0.0) += highest;
    }
    let last_modification_time = partition
        .last_file
        .as_ref()
        .and_then(|file| file.modification_time);
    stats.last_modification_time = stats.last_modification_time.max(last_modification_time);
}
