//! The Iceberg metadata document, and the dispatch to the manifest walk.
//!
//! The document types and the columns and partition columns derived from them
//! are always compiled: an Iceberg REST `loadTable` response carries the same
//! document inline, so `get table` reads it without the `iceberg` feature. The
//! manifest walk — the Avro manifest list and manifests — needs `apache-avro`,
//! so [`load`] and [`stream_snapshot_files`] dispatch to the gated `load` module
//! and fail at runtime naming the feature when it is off.

// Without the feature the manifest walk is not compiled, so the document
// fields only it reads are dead here; the types stay, because `get table`
// reads the same document inline.
#![cfg_attr(not(feature = "iceberg"), allow(dead_code))]

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;
use serde_json::Value as JsonValue;

use crate::table::{Error, LoadRequest, SnapshotStream, TableInfo};
use crate::v1;
use crate::Lake;

#[cfg(feature = "iceberg")]
mod load;

/// The Iceberg metadata JSON, shared with Iceberg REST `loadTable`.
#[derive(Debug, Deserialize)]
pub(crate) struct TableMetadata {
    #[serde(rename = "format-version", default)]
    format_version: i32,
    #[serde(default)]
    location: String,
    #[serde(rename = "current-snapshot-id", default)]
    pub(crate) current_snapshot_id: Option<i64>,
    #[serde(rename = "current-schema-id", default)]
    current_schema_id: i32,
    #[serde(rename = "default-spec-id", default)]
    default_spec_id: i32,
    #[serde(rename = "partition-specs", default)]
    partition_specs: Vec<PartitionSpec>,
    #[serde(default)]
    schemas: Vec<Schema>,
    #[serde(default)]
    pub(crate) properties: BTreeMap<String, String>,
    #[serde(default)]
    snapshots: Vec<Snapshot>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Schema {
    #[serde(rename = "schema-id", default)]
    schema_id: i32,
    #[serde(default)]
    fields: Vec<Field>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Field {
    #[serde(default)]
    id: i32,
    name: String,
    #[serde(rename = "type")]
    data_type: JsonValue,
    #[serde(default)]
    required: bool,
}

#[derive(Debug, Deserialize)]
pub(crate) struct PartitionSpec {
    #[serde(rename = "spec-id", default)]
    spec_id: i32,
    #[serde(default)]
    fields: Vec<PartitionField>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct PartitionField {
    #[serde(rename = "source-id", default)]
    source_id: i32,
    name: String,
    // aipnaming: allow(aip-140/verbs)
    #[serde(default)]
    transform: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Snapshot {
    #[serde(rename = "snapshot-id")]
    snapshot_id: i64,
    #[serde(rename = "manifest-list")]
    manifest_list: String,
    #[serde(rename = "timestamp-ms", default)]
    snapshot_time: Option<i64>,
}

/// Load the table's metadata and, when the request asks, its active files.
pub(crate) async fn load(lake: &Lake, request: &LoadRequest) -> Result<TableInfo, Error> {
    #[cfg(feature = "iceberg")]
    {
        load::load(lake, request).await
    }
    #[cfg(not(feature = "iceberg"))]
    {
        let _ = (lake, request);
        Err(Error::Invalid(
            "iceberg tables require the `iceberg` feature (`iceberg-s3` for S3)".into(),
        ))
    }
}

/// Stream a snapshot's files, walking older snapshots only when
/// `include_removed` asks for the tombstones they still name.
pub(crate) async fn stream_snapshot_files(
    lake: &Lake,
    request: &LoadRequest,
    include_removed: bool,
) -> Result<SnapshotStream<'static>, Error> {
    #[cfg(feature = "iceberg")]
    {
        load::stream_snapshot_files(lake, request, include_removed).await
    }
    #[cfg(not(feature = "iceberg"))]
    {
        let _ = (lake, request, include_removed);
        Err(Error::Invalid(
            "iceberg tables require the `iceberg` feature (`iceberg-s3` for S3)".into(),
        ))
    }
}

/// The partition columns of the table: the default spec's non-`void` fields
/// first, then any non-`void` field another spec in `partition-specs` declares.
pub(crate) fn partition_columns(metadata: &TableMetadata) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let (default, rest): (Vec<_>, Vec<_>) = metadata
        .partition_specs
        .iter()
        .partition(|spec| spec.spec_id == metadata.default_spec_id);
    default
        .into_iter()
        .chain(rest)
        .flat_map(|spec| &spec.fields)
        .filter(|field| field.transform != "void" && seen.insert(field.name.as_str()))
        .map(|field| field.name.clone())
        .collect()
}

/// The columns of the current schema; the first schema when none is marked.
pub(crate) fn columns(metadata: &TableMetadata) -> Vec<v1::DeclaredColumn> {
    current_schema(metadata)
        .map(|schema| {
            schema
                .fields
                .iter()
                .map(|field| v1::DeclaredColumn {
                    column: field.name.clone(),
                    data_type: crate::table::non_empty(&type_name(&field.data_type)),
                    nullable: !field.required,
                    position: None,
                })
                .collect()
        })
        .unwrap_or_default()
}

fn current_schema(metadata: &TableMetadata) -> Option<&Schema> {
    metadata
        .schemas
        .iter()
        .find(|schema| schema.schema_id == metadata.current_schema_id)
        .or_else(|| metadata.schemas.first())
}

fn type_name(value: &JsonValue) -> String {
    match value {
        JsonValue::String(name) => name.clone(),
        other => other.to_string(),
    }
}
