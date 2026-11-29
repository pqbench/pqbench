use serde::{Deserialize, Serialize};

/// Statistics a log records for a data file.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FileStats {
    /// `numRecords` from the log.
    pub record_count: u64,
    /// On-disk file size divided by [`Self::record_count`]. Absent at zero rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_per_row: Option<f64>,
}
