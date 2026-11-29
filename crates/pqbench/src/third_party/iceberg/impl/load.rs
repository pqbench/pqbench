//! The only module that names `apache-avro`: the Iceberg manifest walk.
//!
//! A manifest list and a manifest are Avro object containers with a fixed
//! envelope (`manifest_path`, `content`, `status`, `file_path`, `file_size_in_bytes`,
//! …) and one dynamic sub-record: a partition's values, whose column names and
//! types are the table's partition spec. The envelope is decoded by a
//! `#[derive(Deserialize)]` struct through [`apache_avro::from_value`]; the
//! partition sub-record is taken from the raw record and formatted by its
//! declared transform and source type, so any partition spec — dates,
//! timestamps, decimals, binary, UUIDs — reads the same.

use std::collections::BTreeMap;
use std::fmt;
use std::fmt::Write as _;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use apache_avro::types::Value as Avro;
use chrono::{DateTime, Duration, NaiveDate, SecondsFormat, Utc};
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use serde::de::{self, Deserializer, Visitor};
use serde::Deserialize;
use url::Url;

use super::{Snapshot, TableMetadata};
use crate::table::{
    is_local, join_uri, local_path, relative_data_path, Error, LoadRequest, SnapshotFile,
    SnapshotStream, TableInfo,
};
use crate::third_party::object_store;
use crate::v1;
use crate::Lake;

const STATUS_DELETED: i32 = 2;
const CONTENT_DATA: i32 = 0;
const MANIFEST_DELETES: i32 = 1;
const VERSION_LAST: i32 = 3;

/// How many manifest reads one walk keeps in flight: a manifest is a network
/// round trip and a table can name thousands.
const MANIFEST_CONCURRENCY: usize = 8;

/// One manifest from a manifest list, as the walk needs it.
#[derive(Debug, Clone)]
struct ManifestFile {
    manifest_path: String,
    content: i32,
    partition_spec_id: i32,
    added_snapshot_id: Option<i64>,
}

/// One manifest-list entry, as its envelope names it.
#[derive(Deserialize)]
struct ManifestListEntry {
    #[serde(default)]
    manifest_path: String,
    /// Optional in v2 and absent in v1 (every v1 manifest is a data manifest).
    #[serde(default, deserialize_with = "optional_i64")]
    content: Option<i64>,
    #[serde(default, deserialize_with = "optional_i64")]
    partition_spec_id: Option<i64>,
    #[serde(default, deserialize_with = "optional_i64")]
    added_snapshot_id: Option<i64>,
}

/// One manifest entry: the status, the snapshot that added it, and the data
/// file it names.
#[derive(Deserialize)]
struct ManifestEntry {
    #[serde(default)]
    status: i32,
    #[serde(default, deserialize_with = "optional_i64")]
    snapshot_id: Option<i64>,
    data_file: DataFileRecord,
}

/// The fixed part of a manifest entry's `data_file`; its `partition`
/// sub-record is dynamic and read from the raw record instead.
#[derive(Deserialize)]
struct DataFileRecord {
    #[serde(default, deserialize_with = "optional_i64")]
    content: Option<i64>,
    #[serde(default)]
    file_path: String,
    #[serde(default)]
    file_format: String,
    #[serde(rename = "file_size_in_bytes", default)]
    size_bytes: i64,
    #[serde(default, deserialize_with = "optional_i64")]
    record_count: Option<i64>,
}

/// One manifest entry, as the walk needs it: the envelope plus the raw
/// partition values.
struct EntryRecord {
    status: i32,
    snapshot_id: Option<i64>,
    content: i32,
    file_path: String,
    file_format: String,
    size_bytes: i64,
    record_count: i64,
    partition: Vec<(String, Avro)>,
}

/// An Avro `optional` field, which is a union with `null` in a v2 document and
/// a plain value in a v1 one.
fn optional_i64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<i64>, D::Error> {
    struct OptionalInteger;

    impl<'de> Visitor<'de> for OptionalInteger {
        type Value = Option<i64>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("null or an integer")
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            i64::deserialize(deserializer).map(Some)
        }

        fn visit_i32<E: de::Error>(self, value: i32) -> Result<Self::Value, E> {
            Ok(Some(i64::from(value)))
        }

        fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
            Ok(Some(value))
        }
    }

    deserializer.deserialize_any(OptionalInteger)
}

pub(super) async fn load(lake: &Lake, request: &LoadRequest) -> Result<TableInfo, Error> {
    let metadata = Arc::new(read_metadata(lake, &request.uri).await?);
    let selected = select_snapshot(&metadata, request.snapshot_version)?;
    let snapshot_version = selected
        .map(|snapshot| create_u64(snapshot.snapshot_id))
        .transpose()?
        .unwrap_or(0);
    let files = match selected.filter(|_| request.require_files) {
        Some(snapshot) => active_files(lake, &metadata, snapshot).await?,
        None => Vec::new(),
    };
    let mut info = TableInfo::new(
        v1::TableFormat::Iceberg,
        request.uri.clone(),
        snapshot_version,
        super::partition_columns(&metadata),
        files,
    );
    info.columns = super::columns(&metadata);
    info.iceberg_properties = metadata.properties.clone();
    Ok(info)
}

/// The current snapshot's active data files, collected from the same walk
/// [`stream_snapshot_files`] hands over.
async fn active_files(
    lake: &Lake,
    metadata: &Arc<TableMetadata>,
    snapshot: &Snapshot,
) -> Result<Vec<v1::TableFile>, Error> {
    snapshot_files(lake, metadata, snapshot, false)
        .await?
        .try_filter_map(|item| {
            std::future::ready(Ok(match item {
                SnapshotFile::Active(file) => Some(file),
                SnapshotFile::Removed(_) | SnapshotFile::Delete(_) => None,
            }))
        })
        .try_collect()
        .await
}

/// Stream a snapshot's files, walking older snapshots only when
/// `include_removed` asks for the tombstones they still name.
pub(super) async fn stream_snapshot_files(
    lake: &Lake,
    request: &LoadRequest,
    include_removed: bool,
) -> Result<SnapshotStream<'static>, Error> {
    let metadata = Arc::new(read_metadata(lake, &request.uri).await?);
    let Some(snapshot) = select_snapshot(&metadata, request.snapshot_version)? else {
        return Ok(stream::empty().boxed());
    };
    snapshot_files(lake, &metadata, snapshot, include_removed).await
}

/// One snapshot's files: the current snapshot's data manifests, preceded by the
/// older snapshots' when `include_removed` asks for the tombstones.
async fn snapshot_files(
    lake: &Lake,
    metadata: &Arc<TableMetadata>,
    snapshot: &Snapshot,
    include_removed: bool,
) -> Result<SnapshotStream<'static>, Error> {
    let snapshot_id = snapshot.snapshot_id;
    let root = table_root(&metadata.location)?;
    let current = manifests(lake, &snapshot.manifest_list).await?;
    let work: Vec<((i64, bool), ManifestFile)> = match include_removed {
        true => removed_manifests(lake, metadata, snapshot, &current).await?,
        false => current
            .into_iter()
            .filter(|manifest| manifest.content == CONTENT_DATA)
            .map(|manifest| ((snapshot_id, true), manifest))
            .collect(),
    };
    let metadata = Arc::clone(metadata);
    Ok(stream_manifests(
        lake,
        work.into_iter(),
        move |(fallback_id, is_current), manifest, entries| {
            entries
                .into_iter()
                .filter_map(|entry| {
                    classify_entry(
                        &metadata,
                        manifest,
                        fallback_id,
                        is_current,
                        &root,
                        &entry,
                        include_removed,
                    )
                    .transpose()
                })
                .collect::<Result<Vec<_>, _>>()
        },
    ))
}

/// The current snapshot's manifests last, preceded by every older snapshot's
/// data manifests, each manifest list read concurrently and each manifest named
/// once.
async fn removed_manifests(
    lake: &Lake,
    metadata: &TableMetadata,
    snapshot: &Snapshot,
    current: &[ManifestFile],
) -> Result<Vec<((i64, bool), ManifestFile)>, Error> {
    let snapshot_id = snapshot.snapshot_id;
    let mut read_lists = std::collections::BTreeSet::from([snapshot.manifest_list.clone()]);
    let lists: Vec<(i64, String)> = metadata
        .snapshots
        .iter()
        .filter(|other| {
            other.snapshot_id != snapshot_id && read_lists.insert(other.manifest_list.clone())
        })
        .map(|other| (other.snapshot_id, other.manifest_list.clone()))
        .collect();
    let listed: Vec<(i64, Vec<ManifestFile>)> = stream::iter(lists)
        .map(|(other_id, manifest_list)| {
            let lake = lake.clone();
            async move { Ok((other_id, manifests(&lake, &manifest_list).await?)) }
        })
        .buffered(MANIFEST_CONCURRENCY)
        .try_collect()
        .await?;
    let mut seen: std::collections::BTreeSet<String> = current
        .iter()
        .map(|manifest| manifest.manifest_path.clone())
        .collect();
    let mut work = Vec::new();
    for (other_id, listed) in listed {
        work.extend(
            listed
                .into_iter()
                .filter(|manifest| {
                    manifest.content == CONTENT_DATA && seen.insert(manifest.manifest_path.clone())
                })
                .map(|manifest| ((other_id, false), manifest)),
        );
    }
    work.extend(
        current
            .iter()
            .rev()
            .map(|manifest| ((snapshot_id, true), manifest.clone())),
    );
    Ok(work)
}

fn classify_entry(
    metadata: &TableMetadata,
    manifest: &ManifestFile,
    fallback_id: i64,
    is_current: bool,
    root: &TableRoot,
    entry: &EntryRecord,
    removed: bool,
) -> Result<Option<SnapshotFile>, Error> {
    let is_data = entry_content(manifest, entry) == CONTENT_DATA;
    let deleted = entry.status == STATUS_DELETED;
    if is_data && (!is_current || deleted) {
        return if removed {
            table_file(metadata, manifest, Some(fallback_id), root, entry)
                .map(|file| Some(SnapshotFile::Removed(file)))
        } else {
            Ok(None)
        };
    }
    match (is_current, is_data) {
        (true, true) => data_file(metadata, manifest, Some(fallback_id), root, entry)
            .map(|file| Some(SnapshotFile::Active(file))),
        (true, false) if !deleted => table_file(metadata, manifest, Some(fallback_id), root, entry)
            .map(|file| Some(SnapshotFile::Delete(file))),
        _ => Ok(None),
    }
}

fn source_type(metadata: &TableMetadata, source_id: i32) -> Option<String> {
    super::current_schema(metadata)
        .into_iter()
        .chain(&metadata.schemas)
        .find_map(|schema| field_type(&schema.fields, source_id))
}

fn field_type(fields: &[super::Field], id: i32) -> Option<String> {
    fields
        .iter()
        .find(|field| field.id == id)
        .map(|field| super::type_name(&field.data_type))
        .or_else(|| {
            fields
                .iter()
                .find_map(|field| nested_field_type(&field.data_type, id))
        })
}

fn nested_field_type(value: &serde_json::Value, id: i32) -> Option<String> {
    value.get("fields")?.as_array()?.iter().find_map(|item| {
        (item.get("id")?.as_i64() == Some(i64::from(id)))
            .then(|| item.get("type").map(super::type_name))
            .flatten()
            .or_else(|| item.get("type").and_then(|ty| nested_field_type(ty, id)))
    })
}

async fn read_metadata(lake: &Lake, uri: &str) -> Result<TableMetadata, Error> {
    let location = resolve_metadata_location(lake, uri).await?;
    let bytes = read_location(lake, &location).await?;
    let metadata: TableMetadata = serde_json::from_slice(&bytes).map_err(Error::Json)?;
    if !(1..=VERSION_LAST).contains(&metadata.format_version) {
        return Err(Error::Invalid(format!(
            "unsupported Iceberg format version: {}",
            metadata.format_version
        )));
    }
    Ok(metadata)
}

fn select_snapshot(
    metadata: &TableMetadata,
    requested: Option<u64>,
) -> Result<Option<&Snapshot>, Error> {
    let snapshot_id = match requested {
        Some(version) => i64::try_from(version)
            .map_err(|_| Error::Invalid(format!("Iceberg snapshot id is too large: {version}")))?,
        None => match metadata.current_snapshot_id.filter(|id| *id != -1) {
            Some(id) => id,
            None => return Ok(None),
        },
    };
    metadata
        .snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id == snapshot_id)
        .map(Some)
        .ok_or_else(|| Error::Invalid(format!("Iceberg snapshot does not exist: {snapshot_id}")))
}

fn stream_manifests<I, T, F>(
    lake: &Lake,
    work: impl Iterator<Item = (I, ManifestFile)> + Send + 'static,
    map_manifest: F,
) -> BoxStream<'static, Result<T, Error>>
where
    I: Send + 'static,
    T: Send + 'static,
    F: Fn(I, &ManifestFile, Vec<EntryRecord>) -> Result<Vec<T>, Error> + Send + Sync + 'static,
{
    let lake = lake.clone();
    let map_manifest = Arc::new(map_manifest);
    stream::iter(work)
        .map(move |(context, manifest)| {
            let lake = lake.clone();
            let map_manifest = Arc::clone(&map_manifest);
            async move {
                let entries = manifest_entries(&lake, &manifest).await?;
                map_manifest(context, &manifest, entries)
            }
        })
        .buffered(MANIFEST_CONCURRENCY)
        .map_ok(|items| stream::iter(items.into_iter().map(Ok)))
        .try_flatten()
        .boxed()
}

async fn resolve_metadata_location(lake: &Lake, uri: &str) -> Result<String, Error> {
    if uri
        .rsplit(['/', '\\'])
        .next()
        .is_some_and(|name| name.ends_with(".metadata.json"))
    {
        return Ok(uri.to_string());
    }
    if is_local(uri) {
        return local_metadata(&local_path(uri)?);
    }
    let hint = join_uri(uri, "metadata/version-hint.text")?;
    let version = parse_hint_version(&String::from_utf8_lossy(&read_location(lake, &hint).await?))?;
    for name in hint_names(version) {
        let candidate = join_uri(uri, &format!("metadata/{name}"))?;
        let reader =
            object_store::open(lake, &candidate).map_err(|e| Error::Storage(Box::new(e)))?;
        if reader
            .exists()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?
        {
            return Ok(candidate);
        }
    }
    Err(Error::Invalid(format!(
        "cannot resolve Iceberg metadata for version {version}; pass the metadata JSON location"
    )))
}

fn local_metadata(root: &Path) -> Result<String, Error> {
    if root.is_file() {
        return Ok(root.to_string_lossy().into_owned());
    }
    let metadata = root.join("metadata");
    let hint_path = metadata.join("version-hint.text");
    if hint_path.is_file() {
        let hint =
            std::fs::read_to_string(&hint_path).map_err(|source| io_error(&hint_path, source))?;
        let version = parse_hint_version(&hint)?;
        return hint_names(version)
            .into_iter()
            .map(|name| metadata.join(name))
            .find(|candidate| candidate.is_file())
            .map(|path| path.to_string_lossy().into_owned())
            .ok_or_else(|| {
                Error::Invalid(format!(
                    "version-hint.text is {version} but no matching metadata JSON is in {}",
                    metadata.display()
                ))
            });
    }
    std::fs::read_dir(&metadata)
        .map_err(|source| io_error(&metadata, source))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| io_error(&metadata, source))?
        .into_iter()
        .filter_map(|entry| {
            metadata_json_version(&entry.file_name().to_string_lossy())
                .map(|version| (version, entry.path()))
        })
        .max_by_key(|(version, _)| *version)
        .map(|(_, path)| path.to_string_lossy().into_owned())
        .ok_or_else(|| {
            Error::Invalid(format!(
                "no Iceberg metadata JSON in {}",
                metadata.display()
            ))
        })
}

fn parse_hint_version(hint: &str) -> Result<u64, Error> {
    let hint = hint.trim();
    if hint.is_empty() || hint.contains(['/', '\\']) || hint.contains("..") {
        return Err(Error::Invalid(format!("invalid version-hint.text: {hint}")));
    }
    hint.parse::<u64>()
        .map_err(|_| Error::Invalid(format!("version-hint.text is not a version: {hint}")))
}

fn hint_names(version: u64) -> [String; 3] {
    [
        format!("{version}.metadata.json"),
        format!("v{version}.metadata.json"),
        format!("{version:05}.metadata.json"),
    ]
}

fn metadata_json_version(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".metadata.json")?;
    let version = stem.strip_prefix('v').unwrap_or(stem).split('-').next()?;
    (!version.is_empty() && version.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| version.parse().ok())
        .flatten()
}

fn data_file(
    metadata: &TableMetadata,
    manifest: &ManifestFile,
    fallback_snapshot_id: Option<i64>,
    root: &TableRoot,
    entry: &EntryRecord,
) -> Result<v1::TableFile, Error> {
    if !entry.file_format.eq_ignore_ascii_case("parquet") {
        return Err(Error::Invalid(format!(
            "active data file is not Parquet: {}",
            entry.file_path
        )));
    }
    table_file(metadata, manifest, fallback_snapshot_id, root, entry)
}

fn table_file(
    metadata: &TableMetadata,
    manifest: &ManifestFile,
    fallback_snapshot_id: Option<i64>,
    root: &TableRoot,
    entry: &EntryRecord,
) -> Result<v1::TableFile, Error> {
    let size = u64::try_from(entry.size_bytes).map_err(|_| {
        Error::Invalid(format!(
            "invalid file size in manifest: {}",
            entry.file_path
        ))
    })?;
    let (uri, relative) = data_file_parts(root, &entry.file_path)?;
    let snapshot_id = entry
        .snapshot_id
        .or(manifest.added_snapshot_id)
        .or(fallback_snapshot_id);
    let modification_time = snapshot_id
        .and_then(|id| metadata.snapshots.iter().find(|s| s.snapshot_id == id))
        .and_then(|snapshot| snapshot.snapshot_time)
        .and_then(|time| u64::try_from(time).ok());
    Ok(v1::TableFile {
        blob: Some(v1::name::blob_name(&uri)),
        path: relative,
        size_bytes: Some(size),
        modification_time,
        partition_values: partition_values(metadata, manifest, &entry.partition),
        stats: u64::try_from(entry.record_count)
            .ok()
            .map(|record_count| v1::FileStats {
                record_count,
                ..v1::FileStats::default()
            }),
        ..v1::TableFile::default()
    })
}

fn entry_content(manifest: &ManifestFile, entry: &EntryRecord) -> i32 {
    if manifest.content == MANIFEST_DELETES && entry.content == CONTENT_DATA {
        MANIFEST_DELETES
    } else {
        entry.content
    }
}

/// Every record of an Avro object container, `kind` naming what was read.
fn avro_rows(bytes: &[u8], kind: &'static str) -> Result<Vec<Avro>, Error> {
    use std::io::Cursor;

    apache_avro::Reader::new(Cursor::new(bytes))
        .map_err(|error| avro_error(kind, error))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| avro_error(kind, error))
}

/// One Avro failure, naming what was being read.
fn avro_error(kind: &'static str, error: apache_avro::Error) -> Error {
    Error::Avro {
        kind,
        source: Box::new(error),
    }
}

async fn manifests(lake: &Lake, manifest_list: &str) -> Result<Vec<ManifestFile>, Error> {
    avro_rows(&read_location(lake, manifest_list).await?, "manifest list")?
        .iter()
        .map(|row| {
            let entry: ManifestListEntry =
                apache_avro::from_value(row).map_err(|error| avro_error("manifest list", error))?;
            if entry.manifest_path.is_empty() {
                return Err(Error::Invalid(
                    "an Iceberg manifest-list entry names no manifest_path".into(),
                ));
            }
            Ok(ManifestFile {
                manifest_path: entry.manifest_path,
                content: i32::try_from(entry.content.unwrap_or(0)).unwrap_or(0),
                partition_spec_id: i32::try_from(entry.partition_spec_id.unwrap_or(0)).unwrap_or(0),
                added_snapshot_id: entry.added_snapshot_id,
            })
        })
        .collect()
}

async fn manifest_entries(lake: &Lake, manifest: &ManifestFile) -> Result<Vec<EntryRecord>, Error> {
    avro_rows(
        &read_location(lake, &manifest.manifest_path).await?,
        "manifest",
    )?
    .iter()
    .map(|row| {
        let entry: ManifestEntry =
            apache_avro::from_value(row).map_err(|error| avro_error("manifest", error))?;
        let data_file = entry.data_file;
        Ok(EntryRecord {
            status: entry.status,
            snapshot_id: entry.snapshot_id,
            content: i32::try_from(data_file.content.unwrap_or(0)).unwrap_or(0),
            file_path: data_file.file_path,
            file_format: data_file.file_format,
            size_bytes: data_file.size_bytes,
            record_count: data_file.record_count.unwrap_or(-1),
            partition: raw_partition(row),
        })
    })
    .collect()
}

/// The raw `data_file.partition` sub-record: its column names and values are
/// the table's partition spec, which no fixed struct can name.
fn raw_partition(row: &Avro) -> Vec<(String, Avro)> {
    record_field(row, "data_file")
        .and_then(|data_file| record_field(data_file, "partition"))
        .and_then(record_fields)
        .map_or_else(Vec::new, |fields| fields.to_vec())
}

fn record_fields(value: &Avro) -> Option<&Vec<(String, Avro)>> {
    match strip_union(value) {
        Avro::Record(fields) => Some(fields),
        _ => None,
    }
}

fn record_field<'a>(value: &'a Avro, name: &str) -> Option<&'a Avro> {
    record_fields(value)?
        .iter()
        .find_map(|(field, value)| (field == name).then_some(value))
}

fn strip_union(value: &Avro) -> &Avro {
    match value {
        Avro::Union(_, inner) => strip_union(inner),
        other => other,
    }
}

fn partition_values(
    metadata: &TableMetadata,
    manifest: &ManifestFile,
    partition: &[(String, Avro)],
) -> BTreeMap<String, Option<String>> {
    let spec = metadata
        .partition_specs
        .iter()
        .find(|spec| spec.spec_id == manifest.partition_spec_id)
        .or_else(|| {
            metadata
                .partition_specs
                .iter()
                .find(|spec| spec.spec_id == metadata.default_spec_id)
        })
        .or_else(|| metadata.partition_specs.first());
    partition
        .iter()
        .filter_map(|(name, value)| {
            let field = spec.and_then(|spec| spec.fields.iter().find(|f| &f.name == name));
            let transform = field.map_or("identity", |f| f.transform.as_str());
            if transform == "void" && is_null(value) {
                return None;
            }
            let source = field.and_then(|f| source_type(metadata, f.source_id));
            let text =
                (!is_null(value)).then(|| partition_text(transform, source.as_deref(), value));
            Some((name.clone(), text))
        })
        .collect()
}

fn is_null(value: &Avro) -> bool {
    matches!(strip_union(value), Avro::Null)
}

fn partition_text(transform: &str, source_type: Option<&str>, value: &Avro) -> String {
    let value = strip_union(value);
    if let Some(text) = logical_text(value) {
        return text;
    }
    let transform = transform.split('[').next().unwrap_or(transform);
    if let Some(number) = whole(value) {
        return whole_text(transform, source_type, number);
    }
    if let Some(bytes) = byte_value(value) {
        return bytes_text(transform, source_type, &bytes);
    }
    plain_text(value)
}

fn iso_text(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

/// A logical type renders as itself: the manifest stored the date or
/// timestamp the table's type means, not a bare count.
fn logical_text(value: &Avro) -> Option<String> {
    match value {
        Avro::Date(days) => Some(civil_date(i64::from(*days)).unwrap_or_else(|| days.to_string())),
        Avro::TimestampMillis(millis) | Avro::LocalTimestampMillis(millis) => Some(
            DateTime::from_timestamp_millis(*millis).map_or_else(|| millis.to_string(), iso_text),
        ),
        Avro::TimestampMicros(micros) | Avro::LocalTimestampMicros(micros) => Some(
            DateTime::from_timestamp_micros(*micros).map_or_else(|| micros.to_string(), iso_text),
        ),
        Avro::TimestampNanos(nanos) | Avro::LocalTimestampNanos(nanos) => {
            Some(iso_text(DateTime::from_timestamp_nanos(*nanos)))
        }
        _ => None,
    }
}

/// An integer partition value as the text its transform names.
fn whole_text(transform: &str, source_type: Option<&str>, number: i64) -> String {
    if transform == "year" {
        return format!("{:04}", 1970 + number);
    }
    if transform == "month" {
        return format!(
            "{:04}-{:02}",
            1970 + number.div_euclid(12),
            number.rem_euclid(12) + 1
        );
    }
    if transform == "day" {
        return civil_date(number).unwrap_or_else(|| number.to_string());
    }
    if transform == "hour" {
        return number
            .checked_mul(3_600)
            .and_then(|seconds| DateTime::from_timestamp(seconds, 0))
            .map_or_else(
                || number.to_string(),
                |time| time.format("%Y-%m-%d-%H").to_string(),
            );
    }
    let identity = transform.is_empty() || transform == "identity";
    if identity {
        if let Some(text) = identity_text(source_type, number) {
            return text;
        }
    }
    number.to_string()
}

/// An untransformed integer as the text its source column's type means.
fn identity_text(source_type: Option<&str>, number: i64) -> Option<String> {
    match source_type {
        Some("date") => Some(civil_date(number).unwrap_or_else(|| number.to_string())),
        Some("timestamp" | "timestamptz") => Some(
            DateTime::from_timestamp_micros(number).map_or_else(|| number.to_string(), iso_text),
        ),
        Some("timestamp_ms") => Some(
            DateTime::from_timestamp_millis(number).map_or_else(|| number.to_string(), iso_text),
        ),
        Some("timestamp_ns" | "timestamptz_ns") => {
            Some(iso_text(DateTime::from_timestamp_nanos(number)))
        }
        _ => None,
    }
}

/// A value with no logical type and no transform: its own text.
fn plain_text(value: &Avro) -> String {
    match value {
        Avro::Boolean(flag) => flag.to_string(),
        Avro::Float(number) => number.to_string(),
        Avro::Double(number) => number.to_string(),
        Avro::String(text) | Avro::Enum(_, text) => text.clone(),
        Avro::Uuid(uuid) => uuid.to_string(),
        Avro::BigDecimal(decimal) => decimal.to_string(),
        _ => String::new(),
    }
}

/// An Avro integer, in any of the forms a partition value is stored as.
fn whole(value: &Avro) -> Option<i64> {
    match value {
        Avro::Int(number) | Avro::TimeMillis(number) => Some(i64::from(*number)),
        Avro::Long(number) | Avro::TimeMicros(number) => Some(*number),
        _ => None,
    }
}

/// An Avro byte string, in any of the forms a partition value is stored as.
fn byte_value(value: &Avro) -> Option<Vec<u8>> {
    match value {
        Avro::Bytes(bytes) | Avro::Fixed(_, bytes) => Some(bytes.clone()),
        Avro::Decimal(decimal) => Vec::<u8>::try_from(decimal.clone()).ok(),
        _ => None,
    }
}

fn bytes_text(transform: &str, source_type: Option<&str>, bytes: &[u8]) -> String {
    let identity = transform.is_empty() || transform == "identity";
    if identity && source_type == Some("uuid") && bytes.len() == 16 {
        let digits = hex(bytes);
        return format!(
            "{}-{}-{}-{}-{}",
            &digits[0..8],
            &digits[8..12],
            &digits[12..16],
            &digits[16..20],
            &digits[20..32]
        );
    }
    if let Some(source_type) = source_type.filter(|ty| ty.starts_with("decimal(")) {
        if let Some(text) = decimal_text(source_type, bytes) {
            return text;
        }
    }
    hex(bytes)
}

fn civil_date(days: i64) -> Option<String> {
    NaiveDate::from_ymd_opt(1970, 1, 1)?
        .checked_add_signed(Duration::days(days))
        .map(|date| date.format("%Y-%m-%d").to_string())
}

fn decimal_text(source_type: &str, bytes: &[u8]) -> Option<String> {
    let (_, scale) = source_type
        .strip_prefix("decimal(")?
        .strip_suffix(')')?
        .split_once(',')?;
    let scale: u32 = scale.trim().parse().ok()?;
    let unscaled = unscaled_value(bytes)?;
    Some(scaled_text(unscaled, scale))
}

fn unscaled_value(bytes: &[u8]) -> Option<i128> {
    (bytes.len() <= 16).then(|| {
        let sign = if bytes.first().is_some_and(|first| first & 0x80 != 0) {
            -1
        } else {
            0
        };
        bytes
            .iter()
            .fold(sign, |acc, &byte| (acc << 8) | i128::from(byte))
    })
}

fn scaled_text(unscaled: i128, scale: u32) -> String {
    if scale == 0 {
        return unscaled.to_string();
    }
    let magnitude = unscaled.unsigned_abs();
    let divisor = 10_u128.pow(scale);
    let sign = if unscaled < 0 { "-" } else { "" };
    format!(
        "{sign}{}.{:0width$}",
        magnitude / divisor,
        magnitude % divisor,
        width = scale as usize
    )
}

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut text, byte| {
            let _ = write!(text, "{byte:02x}");
            text
        })
}

#[derive(Clone)]
enum TableRoot {
    Local(PathBuf),
    Object(Url),
}

fn table_root(location: &str) -> Result<TableRoot, Error> {
    if !location.contains("://") {
        return Ok(TableRoot::Local(PathBuf::from(location)));
    }
    let mut url = Url::parse(location).map_err(Error::Uri)?;
    if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    if url.scheme() == "file" {
        return url.to_file_path().map(TableRoot::Local).map_err(|()| {
            Error::Invalid(format!(
                "cannot convert table location to a path: {location}"
            ))
        });
    }
    Ok(TableRoot::Object(url))
}

fn data_file_parts(root: &TableRoot, location: &str) -> Result<(String, String), Error> {
    match root {
        TableRoot::Local(root) => local_data_file_parts(root, location),
        TableRoot::Object(base) => object_data_file_parts(base, location),
    }
}

fn data_file_location_error(location: &str) -> Error {
    Error::Invalid(format!(
        "active data file is outside the Iceberg table location: {location}"
    ))
}

fn local_data_file_parts(root: &Path, location: &str) -> Result<(String, String), Error> {
    let candidate = local_candidate(location)?;
    let full = if candidate.is_absolute() {
        candidate
    } else {
        root.join(candidate)
    };
    let relative = full
        .strip_prefix(root)
        .map_err(|_| data_file_location_error(location))?;
    if !is_normal_relative(relative) {
        return Err(data_file_location_error(location));
    }
    Ok((full.to_string_lossy().into_owned(), slash_path(relative)))
}

/// The path an active data file's location names, on a local table.
fn local_candidate(location: &str) -> Result<PathBuf, Error> {
    if !location.contains("://") {
        return relative_data_path(location).map(Path::to_path_buf);
    }
    let url = Url::parse(location).map_err(Error::Uri)?;
    if url.scheme() != "file" {
        return Err(Error::Invalid(format!(
            "active data file is not local: {location}"
        )));
    }
    url.to_file_path().map_err(|()| {
        Error::Invalid(format!(
            "cannot convert active data file to a path: {location}"
        ))
    })
}

/// A relative path as its slash-separated text.
fn slash_path(relative: &Path) -> String {
    relative
        .components()
        .filter_map(|c| match c {
            Component::Normal(part) => Some(part.to_string_lossy()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn object_data_file_parts(base: &Url, location: &str) -> Result<(String, String), Error> {
    let url = data_file_url(base, location)?;
    if url.scheme() != base.scheme() || url.host_str() != base.host_str() {
        return Err(data_file_location_error(location));
    }
    let relative = crate::v1::name::decode(
        url.path()
            .strip_prefix(base.path())
            .ok_or_else(|| data_file_location_error(location))?,
    );
    if !is_normal_relative(Path::new(&relative)) {
        return Err(data_file_location_error(location));
    }
    Ok((url.into(), relative))
}

/// The URL an active data file's location names, on an object-store table.
fn data_file_url(base: &Url, location: &str) -> Result<Url, Error> {
    if location.contains("://") {
        return Url::parse(location).map_err(Error::Uri);
    }
    relative_data_path(location)?;
    base.join(location).map_err(Error::Uri)
}

fn is_normal_relative(path: &Path) -> bool {
    !path.as_os_str().is_empty()
        && path
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
}

async fn read_location(lake: &Lake, location: &str) -> Result<Vec<u8>, Error> {
    if location.contains("://") {
        let reader = object_store::open(lake, location).map_err(|e| Error::Storage(Box::new(e)))?;
        let stat = reader
            .stat()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;
        reader
            .read_range(0..stat.size_bytes, stat.identity.as_deref())
            .await
            .map_err(|e| Error::Storage(Box::new(e)))
    } else {
        std::fs::read(Path::new(location)).map_err(|source| io_error(Path::new(location), source))
    }
}

fn io_error(path: &Path, source: std::io::Error) -> Error {
    Error::Io {
        path: path.display().to_string(),
        source,
    }
}

fn create_u64(value: i64) -> Result<u64, Error> {
    u64::try_from(value)
        .map_err(|_| Error::Invalid(format!("Iceberg snapshot id is negative: {value}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_resolve_and_reject_escapes() {
        let object = TableRoot::Object(Url::parse("s3://bucket/table/").unwrap());
        for input in ["s3://bucket/table/data/a%20b.parquet", "data/a%20b.parquet"] {
            let (uri, path) = data_file_parts(&object, input).unwrap();
            assert_eq!(uri, "s3://bucket/table/data/a%20b.parquet");
            assert_eq!(path, "data/a b.parquet");
        }
        assert!(data_file_parts(&object, "s3://bucket/other/a.parquet").is_err());
        assert!(data_file_parts(&object, "s3://other/table/a.parquet").is_err());

        let local = TableRoot::Local(PathBuf::from("/tmp/table"));
        assert_eq!(
            data_file_parts(&local, "data/a.parquet").unwrap(),
            ("/tmp/table/data/a.parquet".into(), "data/a.parquet".into())
        );
        assert!(data_file_parts(&local, "file:///tmp/other/a.parquet").is_err());
    }

    #[test]
    fn transforms_and_identity_types_format_values() {
        let uuid = vec![
            0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0x4d, 0xef, 0x8a, 0xbc, 0xde, 0xf0, 0x12, 0x34,
            0x56, 0x78,
        ];
        let cases = [
            ("year", None, Avro::Int(55), "2025"),
            ("month", None, Avro::Int(661), "2025-02"),
            ("month", None, Avro::Int(0), "1970-01"),
            ("day", Some("date"), Avro::Int(20_089), "2025-01-01"),
            (
                "day",
                Some("date"),
                Avro::String("2025-01-01".into()),
                "2025-01-01",
            ),
            (
                "hour",
                Some("timestamp"),
                Avro::Int(481_321),
                "2024-11-28-01",
            ),
            (
                "identity",
                Some("timestamptz"),
                Avro::Long(1_735_689_600_000_000),
                "2025-01-01T00:00:00Z",
            ),
            (
                "identity",
                Some("uuid"),
                Avro::Fixed(16, uuid),
                "12345678-9abc-4def-8abc-def012345678",
            ),
            (
                "identity",
                Some("decimal(9, 2)"),
                Avro::Bytes(vec![0x30, 0x39]),
                "123.45",
            ),
            (
                "identity",
                Some("decimal(9, 2)"),
                Avro::Bytes(vec![0xfb]),
                "-0.05",
            ),
            (
                "identity",
                Some("binary"),
                Avro::Bytes(vec![0x0f, 0xff]),
                "0fff",
            ),
            ("bucket[16]", Some("long"), Avro::Int(7), "7"),
            (
                "truncate[3]",
                Some("string"),
                Avro::String("abc".into()),
                "abc",
            ),
        ];
        for (transform, source, value, expected) in cases {
            assert_eq!(partition_text(transform, source, &value), expected);
        }
    }
}
