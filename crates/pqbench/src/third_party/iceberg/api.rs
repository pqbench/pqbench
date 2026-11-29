//! Iceberg metadata loading: the metadata JSON, the manifest list, and the
//! manifests.
//!
//! [`load`] reads the metadata JSON and Avro manifests and returns a
//! [`TableInfo`]; [`stream_snapshot_files`] hands a snapshot's removed, active,
//! and delete files over as they arrive. All `apache-avro` interaction lives in
//! the private `impl` module.
//!
//! The metadata document and the columns and partition columns derived from it
//! compile with and without the `iceberg` feature: an Iceberg REST `loadTable`
//! response carries the document inline, so `get table` reads it either way.
//! The manifest walk needs the feature; without it [`load`] fails at runtime
//! and names it.

use crate::table::{LoadRequest, SnapshotStream, TableInfo};
use crate::Lake;

/// Load an Iceberg table's metadata and, when the request asks, its active
/// files.
///
/// # Errors
/// Fails when the `iceberg` feature is off, the metadata JSON or a manifest
/// cannot be read, the snapshot is invalid, or a data path leaves the table
/// root.
pub async fn load(lake: &Lake, request: &LoadRequest) -> Result<TableInfo, crate::table::Error> {
    super::r#impl::load(lake, request).await
}

/// Stream the files a snapshot removed and still keeps tombstones for, together
/// with its active and delete files.
///
/// # Errors
/// As [`load`]; an error raised after the first file is a stream item.
pub(crate) async fn stream_snapshot_files(
    lake: &Lake,
    request: &LoadRequest,
    include_removed: bool,
) -> Result<SnapshotStream<'static>, crate::table::Error> {
    super::r#impl::stream_snapshot_files(lake, request, include_removed).await
}

pub(crate) use super::r#impl::{columns, partition_columns, TableMetadata};
