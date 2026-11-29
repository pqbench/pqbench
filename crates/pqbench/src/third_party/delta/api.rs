//! Delta snapshot resolution: the transaction log and the active files.
//!
//! [`load`] reads a table's header and files; [`stream_snapshot_files`] hands a
//! snapshot's removed, active, and delete files over as they arrive. Neither
//! reads Parquet footers; pipe the record to `bytemass` to measure. All Delta
//! kernel interaction lives in the private `impl` module. The load runs on the
//! caller's runtime: the kernel's own reads run on a blocking thread, and its
//! engine runs them on the executor it owns.
//!
//! The `delta` feature compiles the loader; without it every entry point fails
//! at runtime and names the feature.

use crate::table::{LoadRequest, TableInfo};
use crate::Lake;

/// Load the transaction log and the active files of a Delta table.
///
/// # Errors
/// Fails when the `delta` feature is off, the log cannot be read, the snapshot
/// is invalid, or a data path leaves the table root.
pub async fn load(lake: &Lake, request: &LoadRequest) -> Result<TableInfo, crate::table::Error> {
    super::r#impl::load(lake, request).await
}

/// Stream the files a snapshot removed and still keeps tombstones for (until
/// the table's deleted-file retention expires them), together with its active
/// and delete files.
///
/// `delta_kernel` reconciles the log: a path re-added by a deletion-vector
/// update is active, not a tombstone, so a caller drops a removed file whose
/// path an active file still holds.
///
/// # Errors
/// As [`load`]; an error raised after the first file is a stream item.
pub(crate) async fn stream_snapshot_files(
    lake: &Lake,
    request: &LoadRequest,
    include_removed: bool,
) -> Result<crate::table::SnapshotStream<'static>, crate::table::Error> {
    super::r#impl::stream_snapshot_files(lake, request, include_removed).await
}
