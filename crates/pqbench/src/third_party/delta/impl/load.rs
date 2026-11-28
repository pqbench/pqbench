//! The only module that names the `delta_kernel` crates: log reads.
//!
//! Every read starts from one [`Snapshot`]: the table's header, the active
//! files, the tombstones, and the bytes of its commits. The kernel is
//! synchronous and runs its own executor, so a read runs on a blocking thread
//! and hands its items over a channel.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use delta_kernel::arrow::array::{Array, AsArray, RecordBatch, StringArray, StructArray};
use delta_kernel::arrow::datatypes::Int64Type;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::object_store::path::Path as ObjectPath;
use delta_kernel::object_store::{DynObjectStore, ObjectStoreExt};
use delta_kernel::schema::{DataType, MapType, StructField, StructType};
use delta_kernel::{Snapshot, SnapshotRef};
use delta_kernel_default_engine::{DefaultEngine, DefaultEngineBuilder};
use futures::stream::{self, Stream};
use futures::{StreamExt, TryStreamExt};
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::Deserialize;
use serde_json::{Map, Value};
use url::Url;

use crate::table::{relative_data_path, Error, LoadRequest, TableInfo};
use crate::v1;
use crate::Lake;

/// The engine [`DefaultEngineBuilder`] builds, over the store a table lives in.
type KernelEngine =
    DefaultEngine<delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor>;

/// Resolve the transaction log's header and, when asked, its active files.
pub(super) async fn load(lake: &Lake, request: &LoadRequest) -> Result<TableInfo, Error> {
    let log = Log::open(lake, request)?;
    let version = request.snapshot_version;
    let keep_stats = request.file_stats;
    // A caller that names the commits wants the files the log itself names; the
    // snapshot's active-file replay is redundant then (and O(files)).
    let collect_files = request.require_files && request.commit_versions.is_none();
    let root = log.root.clone();
    let engine = log.engine();
    let read = tokio::task::spawn_blocking(move || {
        read_snapshot(&engine, &root, version, keep_stats, collect_files)
    })
    .await
    .map_err(join_error)??;
    let mut info = TableInfo::new(
        v1::TableFormat::Delta,
        request.uri.clone(),
        read.version,
        read.partition_columns,
        Vec::new(),
        read.files,
    );
    info.columns = read.columns;
    info.delta_properties = read.properties;
    info.create_time = read.create_time;
    if !request.require_files {
        return Ok(info);
    }
    info.log = read_log(
        &log.store,
        &log.log,
        &request.uri,
        Some(read.version),
        request.commit_versions.as_ref(),
    )
    .await?;
    Ok(info)
}

/// A table's location as a directory URL: a URI as given, or a local directory
/// made absolute.
fn table_url(request: &LoadRequest) -> Result<Url, Error> {
    if request.uri.contains("://") {
        let url = Url::parse(&request.uri).map_err(Error::Uri)?;
        if url.scheme() != "file" {
            return Ok(directory_url(&url));
        }
        let path = url
            .to_file_path()
            .map_err(|()| Error::Invalid("invalid local table URI".into()))?;
        return Ok(directory_url(&local_url(&path)?));
    }
    Ok(directory_url(&local_url(Path::new(&request.uri))?))
}

/// The directory URL of a local table's root.
fn local_url(path: &Path) -> Result<Url, Error> {
    Url::from_directory_path(local_root(path)?)
        .map_err(|()| Error::Invalid("cannot convert table path to a local file URL".into()))
}

/// A URL naming a directory: the kernel joins the log's own file names onto it.
fn directory_url(url: &Url) -> Url {
    let mut url = url.clone();
    if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    url
}

/// A local table's root, which must hold the log it is read from.
fn local_root(path: &Path) -> Result<PathBuf, Error> {
    let root = path.canonicalize().map_err(|e| Error::Io {
        path: path.display().to_string(),
        source: e,
    })?;
    if !root.join("_delta_log").is_dir() {
        return Err(Error::Invalid(format!(
            "missing _delta_log in {}",
            root.display()
        )));
    }
    Ok(root)
}

/// The store a table lives in, and the paths its reads address.
///
/// The store is rooted where the kernel expects it: the filesystem root for a
/// local table, the bucket for an object store one, so the kernel addresses an
/// object by the URL's whole path.
struct Log {
    store: Arc<DynObjectStore>,
    /// The table's `_delta_log` prefix in the store.
    log: ObjectPath,
    /// The table root, as a directory URL.
    root: Url,
}

impl Log {
    fn open(lake: &Lake, request: &LoadRequest) -> Result<Self, Error> {
        let root = table_url(request)?;
        let store = root_store(lake, &root)?;
        Ok(Self {
            store,
            log: object_path(&root)?.join("_delta_log"),
            root,
        })
    }

    /// The kernel's engine over this store: the reader the snapshot reads go
    /// through, and the executor they run on. Built per read, so a read that
    /// replays no log never spends a thread on one.
    fn engine(&self) -> KernelEngine {
        DefaultEngineBuilder::new(Arc::clone(&self.store)).build()
    }
}

/// The store a table's URLs address, on the shared client where one is known.
fn root_store(lake: &Lake, root: &Url) -> Result<Arc<DynObjectStore>, Error> {
    match root.scheme() {
        "file" => Ok(Arc::new(LocalFileSystem::new())),
        "s3" | "s3a" => remote_store(lake, root),
        scheme => Err(Error::Invalid(format!(
            "unsupported table URI scheme `{scheme}`; supported schemes are file and s3"
        ))),
    }
}

#[cfg(feature = "aws")]
fn remote_store(lake: &Lake, root: &Url) -> Result<Arc<DynObjectStore>, Error> {
    lake.stores()
        .root_store(root, lake.options())
        .map_err(|error| Error::Storage(Box::new(error)))
}

#[cfg(not(feature = "aws"))]
fn remote_store(_lake: &Lake, _root: &Url) -> Result<Arc<DynObjectStore>, Error> {
    Err(Error::Invalid(
        "s3 tables require the `aws` feature (`delta-s3`)".into(),
    ))
}

/// An object's key in a store rooted at the scheme: the whole URL path, as the
/// kernel's own handlers address it.
fn object_path(url: &Url) -> Result<ObjectPath, Error> {
    if url.scheme() == "file" {
        let path = url
            .to_file_path()
            .map_err(|()| Error::Invalid("invalid local table URI".into()))?;
        return ObjectPath::from_absolute_path(&path).map_err(|error| {
            Error::Invalid(format!("invalid table path {}: {error}", path.display()))
        });
    }
    ObjectPath::from_url_path(url.path())
        .map_err(|error| Error::Invalid(format!("invalid table URI {url}: {error}")))
}

struct SnapshotRead {
    version: u64,
    create_time: Option<u64>,
    partition_columns: Vec<String>,
    columns: Vec<v1::DeclaredColumn>,
    properties: BTreeMap<String, String>,
    files: Vec<v1::TableFile>,
}

/// The table's header, and its active files when `collect_files` asks for them.
fn read_snapshot(
    engine: &KernelEngine,
    root: &Url,
    version: Option<u64>,
    keep_stats: bool,
    collect_files: bool,
) -> Result<SnapshotRead, Error> {
    let snapshot = build_snapshot(engine, root, version)?;
    let metadata = snapshot.table_configuration().metadata();
    let mut read = SnapshotRead {
        version: snapshot.version(),
        create_time: metadata
            .created_time()
            .and_then(|time| u64::try_from(time).ok()),
        partition_columns: metadata.partition_columns().to_vec(),
        columns: snapshot
            .schema()
            .fields()
            .map(|field| v1::DeclaredColumn {
                column: field.name().clone(),
                data_type: crate::table::non_empty(&field.data_type().to_string()),
                nullable: field.is_nullable(),
                position: None,
            })
            .collect(),
        properties: metadata.configuration().clone().into_iter().collect(),
        files: Vec::new(),
    };
    if collect_files {
        read.files = active_files(engine, &snapshot, root, keep_stats)?;
    }
    Ok(read)
}

/// The table's snapshot at `version`, or at its latest when `version` is `None`:
/// the log segment the file reads replay.
fn build_snapshot(
    engine: &KernelEngine,
    root: &Url,
    version: Option<u64>,
) -> Result<SnapshotRef, Error> {
    let mut builder = Snapshot::builder_for(root.as_str());
    if let Some(version) = version {
        builder = builder.at_version(version);
    }
    builder.build(engine).map_err(kernel_error)
}

/// Every active file of the snapshot, in replay order.
fn active_files(
    engine: &KernelEngine,
    snapshot: &SnapshotRef,
    root: &Url,
    keep_stats: bool,
) -> Result<Vec<v1::TableFile>, Error> {
    let mut files = Vec::new();
    visit_files(
        engine,
        snapshot,
        root,
        keep_stats,
        Streamed::Active,
        |file| {
            files.push(file);
            Ok(true)
        },
    )?;
    Ok(files)
}

/// Stream the snapshot's active files, newest first, without collecting them.
///
/// The stream owns the snapshot and the store it reads from, so one blocking
/// task reads the log and hands each file over a bounded channel: at most one
/// batch of actions and one file ahead of the caller.
pub(super) async fn stream_active_files(
    lake: &Lake,
    request: &LoadRequest,
) -> Result<crate::table::FileStream<'static>, Error> {
    stream_snapshot_files(lake, request, Streamed::Active).await
}

/// Stream the snapshot's `remove` actions, with the path, the size and the
/// partition values each records.
pub(super) async fn stream_removed_files(
    lake: &Lake,
    request: &LoadRequest,
) -> Result<crate::table::FileStream<'static>, Error> {
    stream_snapshot_files(lake, request, Streamed::Removed).await
}

/// Which of a snapshot's file actions a stream carries.
#[derive(Clone, Copy)]
enum Streamed {
    /// The active files of the replayed snapshot.
    Active,
    /// The `remove` actions the log segment still holds.
    Removed,
}

async fn stream_snapshot_files(
    lake: &Lake,
    request: &LoadRequest,
    streamed: Streamed,
) -> Result<crate::table::FileStream<'static>, Error> {
    let log = Log::open(lake, request)?;
    let version = request.snapshot_version;
    let keep_stats = request.file_stats;
    let engine = log.engine();
    let root = log.root;
    let (sender, receiver) = tokio::sync::mpsc::channel(2);
    tokio::task::spawn_blocking(move || {
        let read = || -> Result<(), Error> {
            let snapshot = build_snapshot(&engine, &root, version)?;
            visit_files(&engine, &snapshot, &root, keep_stats, streamed, |file| {
                let sent = sender.blocking_send(Ok(std::iter::once(Ok(file))));
                Ok(sent.is_ok())
            })
        };
        if let Err(error) = read() {
            let _ = sender.blocking_send(Err(error));
        }
    });
    Ok(channel_stream(receiver).boxed())
}

/// Fold a snapshot's files into `visit` until it asks to stop: the replayed
/// active set, or the tombstones the log segment still holds.
fn visit_files(
    engine: &KernelEngine,
    snapshot: &SnapshotRef,
    root: &Url,
    keep_stats: bool,
    streamed: Streamed,
    mut visit: impl FnMut(v1::TableFile) -> Result<bool, Error>,
) -> Result<(), Error> {
    let local = local_table_root(root)?;
    let mut replay = Replay::default();
    read_file_actions(engine, snapshot, |action| {
        let file = match streamed {
            Streamed::Removed => match action.removed {
                true => removed_file(&action),
                false => return Ok(true),
            },
            Streamed::Active => {
                if !replay.live(&action) {
                    return Ok(true);
                }
                data_file(&local, root, &action, keep_stats)?
            }
        };
        visit(file)
    })
}

/// The items a task sends over `channel`, in order: `poll_fn` polls the
/// receiver and `try_flatten` yields each sent batch's items, so the sender's
/// drop ends the stream and a sent error is one `Err` item.
fn channel_stream<T, I>(
    mut receiver: tokio::sync::mpsc::Receiver<Result<I, Error>>,
) -> impl Stream<Item = Result<T, Error>> + Send + 'static
where
    I: IntoIterator<Item = Result<T, Error>> + Send + 'static,
    I::IntoIter: Send,
    T: Send + 'static,
{
    stream::poll_fn(move |context| receiver.poll_recv(context))
        .map_ok(stream::iter)
        .try_flatten()
}

/// Fold the log segment's file actions, newest first, into `visit` until it
/// asks to stop.
///
/// One read serves every file caller: the scan's rows are the checkpoint's and
/// the commits' `add` and `remove` actions as the log holds them, so a file's
/// statistics stay the JSON string the log wrote and a payload the kernel
/// cannot parse is not a read failure.
fn read_file_actions(
    engine: &KernelEngine,
    snapshot: &SnapshotRef,
    mut visit: impl FnMut(FileAction) -> Result<bool, Error>,
) -> Result<(), Error> {
    let batches = snapshot
        .log_segment()
        .read_actions(engine, file_action_schema())
        .map_err(kernel_error)?;
    for batch in batches {
        let batch = batch.map_err(kernel_error)?;
        let data = ArrowEngineData::try_from_engine_data(batch.actions).map_err(kernel_error)?;
        for action in batch_actions(data.record_batch())? {
            if !visit(action)? {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// One file action of the log, projected to the fields a file record keeps.
struct FileAction {
    /// Whether the action is a `remove`, not an `add`.
    removed: bool,
    /// The path as the log spells it: a URI, so percent-encoded.
    path: String,
    size_bytes: Option<u64>,
    modification_time: Option<u64>,
    partition_values: BTreeMap<String, Option<String>>,
    /// The file's statistics, as the log wrote them.
    stats: Option<String>,
    /// The deletion vector's identity, when the action carries one.
    deletion_vector: Option<String>,
}

/// The active set of one replay.
///
/// The log is read newest first, so the first action naming a file decides its
/// state, and an older action for the same file is not read again. A file is
/// named by its path and the deletion vector that identifies it: a
/// deletion-vector update removes and re-adds one path, and its two actions are
/// distinct files until the remove is applied.
#[derive(Default)]
struct Replay {
    /// The files a newer action has decided: (path, deletion vector) pairs.
    seen: HashSet<(String, Option<String>)>,
    /// The paths already named as active, so an update names its file once.
    emitted: HashSet<String>,
}

impl Replay {
    /// Whether an action leaves its file active, recording the decision.
    fn live(&mut self, action: &FileAction) -> bool {
        let path = action.path.clone();
        if !self
            .seen
            .insert((path.clone(), action.deletion_vector.clone()))
        {
            return false;
        }
        !action.removed && self.emitted.insert(path)
    }
}

/// The actions of one projected batch, in the log's row order: a row holds one
/// action, so the row that is not a `remove` is an `add`.
fn batch_actions(batch: &RecordBatch) -> Result<Vec<FileAction>, Error> {
    let added = batch
        .column(0)
        .as_struct_opt()
        .ok_or_else(invalid_actions)?;
    let removed = batch
        .column(1)
        .as_struct_opt()
        .ok_or_else(invalid_actions)?;
    let mut actions = Vec::with_capacity(added.len());
    for row in 0..added.len() {
        if let Some(action) = file_action(added, row, false)?.or(file_action(removed, row, true)?) {
            actions.push(action);
        }
    }
    Ok(actions)
}

/// One row of an `add` or `remove` struct; `None` when it names no file.
fn file_action(rows: &StructArray, row: usize, removed: bool) -> Result<Option<FileAction>, Error> {
    let Some(path) = string_column(rows, 0)?.and_then(|paths| valid_value(paths, row)) else {
        return Ok(None);
    };
    let partition_values = partition_values(rows, 1, row)?;
    let size_bytes = rows
        .column(2)
        .as_primitive_opt::<Int64Type>()
        .filter(|sizes| !sizes.is_null(row))
        .and_then(|sizes| u64::try_from(sizes.value(row)).ok());
    // The `add` struct carries the file's own time and statistics after its
    // size; a `remove` has neither, only its deletion vector.
    let (modification_time, stats, dv_field) = match removed {
        true => (None, None, 3),
        false => (
            rows.column(3)
                .as_primitive_opt::<Int64Type>()
                .filter(|times| !times.is_null(row))
                .and_then(|times| u64::try_from(times.value(row)).ok()),
            string_column(rows, 4)?.and_then(|stats| valid_value(stats, row)),
            5,
        ),
    };
    let deletion_vector = deletion_vector(rows, dv_field, row)?;
    Ok(Some(FileAction {
        removed,
        path,
        size_bytes,
        modification_time,
        partition_values,
        stats,
        deletion_vector,
    }))
}

/// A struct's `index`-th column, when it holds strings.
fn string_column(rows: &StructArray, index: usize) -> Result<Option<&StringArray>, Error> {
    rows.column(index)
        .as_string_opt::<i32>()
        .map(Some)
        .ok_or_else(invalid_actions)
}

/// A row's partition values, a null value keeping its column.
fn partition_values(
    rows: &StructArray,
    index: usize,
    row: usize,
) -> Result<BTreeMap<String, Option<String>>, Error> {
    let mut values = BTreeMap::new();
    let Some(entries) = rows.column(index).as_map_opt() else {
        return Ok(values);
    };
    if entries.is_null(row) {
        return Ok(values);
    }
    let keys = string_column(entries.entries(), 0)?.ok_or_else(invalid_actions)?;
    let values_column = string_column(entries.entries(), 1)?.ok_or_else(invalid_actions)?;
    let offsets = entries.value_offsets();
    for entry in offsets[row]..offsets[row + 1] {
        let entry = entry as usize;
        let value = (!values_column.is_null(entry)).then(|| values_column.value(entry).to_string());
        values.insert(keys.value(entry).to_string(), value);
    }
    Ok(values)
}

/// The identity of a row's deletion vector: the descriptor's own fields, so an
/// `add` and the `remove` it supersedes compare equal.
fn deletion_vector(rows: &StructArray, index: usize, row: usize) -> Result<Option<String>, Error> {
    let Some(vector) = rows.column(index).as_struct_opt() else {
        return Ok(None);
    };
    let storage_type = string_column(vector, 0)?.and_then(|values| valid_value(values, row));
    let path_or_inline_dv = string_column(vector, 1)?.and_then(|values| valid_value(values, row));
    let offset = vector
        .column(2)
        .as_primitive_opt::<delta_kernel::arrow::datatypes::Int32Type>()
        .filter(|offsets| !offsets.is_null(row))
        .map(|offsets| offsets.value(row).to_string())
        .unwrap_or_default();
    // The protocol requires the storage type and the vector's own address, so a
    // descriptor without them names no file.
    let (Some(storage_type), Some(path_or_inline_dv)) = (storage_type, path_or_inline_dv) else {
        return Ok(None);
    };
    Ok(Some(format!("{storage_type}:{path_or_inline_dv}:{offset}")))
}

/// A row's string value, or `None` when the row is null there.
fn valid_value(rows: &StringArray, row: usize) -> Option<String> {
    (!rows.is_null(row)).then(|| rows.value(row).to_string())
}

fn invalid_actions() -> Error {
    Error::Invalid("the log's file actions have an unexpected shape".into())
}

fn kernel_error(error: delta_kernel::KernelError) -> Error {
    Error::Snapshot(Box::new(error))
}

fn store_error(error: delta_kernel::object_store::Error) -> Error {
    Error::Storage(Box::new(error))
}

fn join_error(error: tokio::task::JoinError) -> Error {
    Error::Invalid(format!("the Delta log read stopped unexpectedly: {error}"))
}

/// The fields a file record reads, shared by the checkpoint and the commits.
///
/// Every field is nullable: a row projected out of a nullable `add` or `remove`
/// struct is null, and the protocol's own required fields are checked where a
/// record is built. The order is the order [`batch_actions`] reads them in.
fn file_action_schema() -> Arc<StructType> {
    static SCHEMA: LazyLock<Arc<StructType>> = LazyLock::new(|| {
        let partition_values = || MapType::new(DataType::STRING, DataType::STRING, true).into();
        let deletion_vector = Arc::new(projection([
            ("storageType", DataType::STRING),
            ("pathOrInlineDv", DataType::STRING),
            ("offset", DataType::INTEGER),
        ]));
        let add = Arc::new(projection([
            ("path", DataType::STRING),
            ("partitionValues", partition_values()),
            ("size", DataType::LONG),
            ("modificationTime", DataType::LONG),
            ("stats", DataType::STRING),
            ("deletionVector", deletion_vector.clone().into()),
        ]));
        let remove = Arc::new(projection([
            ("path", DataType::STRING),
            ("partitionValues", partition_values()),
            ("size", DataType::LONG),
            ("deletionVector", deletion_vector.into()),
        ]));
        Arc::new(projection([
            ("add", DataType::from(add)),
            ("remove", DataType::from(remove)),
        ]))
    });
    Arc::clone(&SCHEMA)
}

/// A struct of nullable fields, as a projection names them.
fn projection<const N: usize>(fields: [(&str, DataType); N]) -> StructType {
    StructType::try_new(fields.map(|(name, data_type)| StructField::nullable(name, data_type)))
        .expect("a projection of nullable fields is valid")
}

/// The table's local filesystem root, when it is a `file://` table.
fn local_table_root(table_url: &Url) -> Result<Option<PathBuf>, Error> {
    if table_url.scheme() != "file" {
        return Ok(None);
    }
    let path = table_url
        .to_file_path()
        .map_err(|()| Error::Invalid("invalid local table URI".into()))?;
    Ok(Some(path))
}

/// One `add` action as a [`v1::TableFile`], resolving its storage path and,
/// unless `keep_stats` is set, trimming the stats to the byte facts.
fn data_file(
    root: &Option<PathBuf>,
    table_url: &Url,
    action: &FileAction,
    keep_stats: bool,
) -> Result<v1::TableFile, Error> {
    let relative = decoded_path(&action.path);
    let size = action
        .size_bytes
        .ok_or_else(|| Error::Invalid(format!("invalid file size in log: {relative}")))?;
    let uri = match root {
        Some(root) => local_uri(root, &relative)?,
        None => object_uri(table_url, &relative)?,
    };
    let mut stats = file_stats(action.stats.clone(), keep_stats);
    if let Some(stats) = stats.as_mut() {
        stats.bytes_per_row = bytes_per_row(size, stats.record_count);
    }
    Ok(v1::TableFile {
        blob: Some(v1::name::blob_name(&uri)),
        path: relative,
        size_bytes: Some(size),
        modification_time: action.modification_time,
        partition_values: action.partition_values.clone(),
        stats,
        ..v1::TableFile::default()
    })
}

/// One `remove` action as a [`v1::TableFile`]: what the tombstone still bills.
fn removed_file(action: &FileAction) -> v1::TableFile {
    v1::TableFile {
        path: decoded_path(&action.path),
        size_bytes: action.size_bytes,
        partition_values: action.partition_values.clone(),
        ..v1::TableFile::default()
    }
}

/// A log path as the filesystem names it: the protocol encodes the log's paths
/// as URIs.
fn decoded_path(path: &str) -> String {
    percent_encoding::percent_decode_str(path)
        .decode_utf8_lossy()
        .into_owned()
}

/// Read the log's commits, actions and all, in version order.
///
/// The caller either names the commits it wants or takes them all; either way
/// the versions are a list, so the reads are a map over it and come back in
/// version order as they were asked for.
async fn read_log(
    store: &DynObjectStore,
    log: &ObjectPath,
    uri: &str,
    head: Option<u64>,
    versions: Option<&BTreeSet<u64>>,
) -> Result<Vec<v1::Commit>, Error> {
    let versions: Vec<u64> = match versions {
        Some(named) => named.iter().copied().collect(),
        None => commit_versions(store, log, uri, head).await?,
    };
    let table = v1::name::local_table(uri);
    // As in `stream_commits`: the versions are known, so every read goes at once
    // and the commits come back in version order.
    let commits = futures::future::try_join_all(versions.into_iter().map(|version| {
        let table = table.clone();
        async move {
            let Some(bytes) = commit_bytes(store, log, version).await? else {
                // Named but gone: the log kept no actions to read.
                return Ok(None);
            };
            let parsed = parse_commit(&bytes, version)?;
            drop(bytes);
            Ok(Some(v1::Commit {
                name: v1::name::commit_name(&table, &version.to_string()),
                version,
                commit_time: parsed.commit_time,
                commit_info: parsed.commit_info,
                actions: parsed.actions,
            }))
        }
    }))
    .await?;
    Ok(commits.into_iter().flatten().collect())
}

/// Stream the table's commits, newest first.
///
/// The log names its commits, so the versions come from one listing of it: every
/// retained version, none probed, nothing asked for below retention, no hole to
/// step over. Each version's time then comes from the commit itself, read a
/// batch at a time rather than one round trip at a time, so the walk costs the
/// log's latency once per batch and not the sum over the commits in reach — and
/// a batch is only started when the consumer asks for another item, so a stalled
/// consumer leaves no read in flight.
pub(super) async fn stream_commits(
    lake: &Lake,
    request: &LoadRequest,
) -> Result<impl Stream<Item = Result<v1::Commit, Error>>, Error> {
    let log = Log::open(lake, request)?;
    let versions =
        commit_versions(&log.store, &log.log, &request.uri, request.snapshot_version).await?;
    let store = log.store;
    let prefix = log.log;
    let table = v1::name::local_table(&request.uri);
    // A commit the log does not date has no time to contribute, and one the
    // listing named that a read no longer finds has nothing left to read, so
    // neither is yielded.
    Ok(futures::stream::iter(versions.into_iter().rev())
        .chunks(commit_read_width())
        .then(move |chunk| {
            let store = Arc::clone(&store);
            let prefix = prefix.clone();
            async move {
                futures::future::try_join_all(chunk.into_iter().map(|version| {
                    let store = Arc::clone(&store);
                    let prefix = prefix.clone();
                    async move {
                        commit_head(&store, &prefix, version)
                            .await
                            .map(|head| (version, head))
                    }
                }))
                .await
            }
        })
        .map_ok(|chunk| futures::stream::iter(chunk.into_iter().map(Ok)))
        .try_flatten()
        .try_filter_map(move |(version, head)| {
            let table = table.clone();
            async move {
                Ok(match head {
                    CommitHead::Present(Some(info)) => {
                        // A commit the log does not date has no window to fall in.
                        info.get("timestamp")
                            .and_then(Value::as_i64)
                            .map(|commit_time| v1::Commit {
                                name: v1::name::commit_name(&table, &version.to_string()),
                                version,
                                commit_time: Some(commit_time),
                                commit_info: Some(info),
                                actions: Vec::new(),
                            })
                    }
                    CommitHead::Missing | CommitHead::Present(None) => None,
                })
            }
        }))
}

/// Stream the files the requested commits added, in version order.
///
/// A commit's `add` actions name the files it wrote, so the read is the actions
/// themselves: no snapshot, no `_last_checkpoint`, no checkpoint, no active-file
/// replay. The versions come from the caller when it names them — `list files`
/// does, one window at a time — and from the log's own listing when it does not.
///
/// A version the listing names that a read no longer finds has nothing left to
/// read — retention kept no actions — and contributes no files.
pub(super) async fn stream_files(
    lake: &Lake,
    request: &LoadRequest,
) -> Result<impl Stream<Item = Result<v1::TableFile, Error>>, Error> {
    let log = Log::open(lake, request)?;
    let versions: Vec<u64> = match request.commit_versions.as_ref() {
        Some(named) => named.iter().copied().collect(),
        None => {
            commit_versions(&log.store, &log.log, &request.uri, request.snapshot_version).await?
        }
    };
    let store = log.store;
    let prefix = log.log;
    let uri = request.uri.clone();
    // Version order is the log's order, and a batch keeps it while bounding how
    // many commits are in flight at once; a commit's files are yielded as a
    // group once its own read lands.
    Ok(futures::stream::iter(versions)
        .chunks(commit_read_width())
        .then(move |chunk| {
            let store = Arc::clone(&store);
            let prefix = prefix.clone();
            let uri = uri.clone();
            async move {
                futures::future::try_join_all(chunk.into_iter().map(|version| {
                    let store = Arc::clone(&store);
                    let prefix = prefix.clone();
                    let uri = uri.clone();
                    async move { commit_files(&store, &prefix, &uri, version).await }
                }))
                .await
            }
        })
        .map_ok(|files| futures::stream::iter(files.into_iter().flatten().map(Ok)))
        .try_flatten())
}

/// The files one commit's `add` actions name, in file order.
async fn commit_files(
    store: &DynObjectStore,
    log: &ObjectPath,
    uri: &str,
    version: u64,
) -> Result<Vec<v1::TableFile>, Error> {
    let Some(bytes) = commit_bytes(store, log, version).await? else {
        // Named but gone: the log kept no actions to read.
        return Ok(Vec::new());
    };
    let parsed = parse_commit(&bytes, version)?;
    drop(bytes);
    parsed
        .actions
        .into_iter()
        .filter(|action| action.kind.as_deref() == Some("add"))
        .filter_map(|action| action.path.map(|path| (path, action.size_bytes)))
        .map(|(path, size)| added_file(uri, path, size))
        .collect()
}

/// The table file one `add` action describes: its path and the size the log
/// declares.
fn added_file(uri: &str, path: String, size_bytes: Option<u64>) -> Result<v1::TableFile, Error> {
    let file_uri = crate::table::join_uri(uri, &path)?;
    Ok(v1::TableFile {
        blob: Some(v1::name::blob_name(&file_uri)),
        path,
        size_bytes,
        ..v1::TableFile::default()
    })
}

/// The bytes of one commit file, when the log still holds it.
async fn commit_bytes(
    store: &DynObjectStore,
    log: &ObjectPath,
    version: u64,
) -> Result<Option<Vec<u8>>, Error> {
    let path = log.clone().join(commit_file_name(version));
    match store.get(&path).await {
        Ok(result) => Ok(Some(
            result.bytes().await.map_err(store_error)?.as_ref().to_vec(),
        )),
        Err(delta_kernel::object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(store_error(error)),
    }
}

/// The log file name one version's commit is written as.
fn commit_file_name(version: u64) -> String {
    format!("{version:020}.json")
}

/// The table's commit versions, oldest first, from the log's own listing.
///
/// A JSON commit is named `00000000000000000042.json` and nothing else is: a
/// checkpoint, a compiled log, a sidecar, and an archiver's droppings all have
/// other shapes, so the name alone names the commit. Retention removes a prefix,
/// so the retained versions are contiguous and a gap is a log that lost commits
/// — a read either side of it would report a table that never existed.
async fn commit_versions(
    store: &DynObjectStore,
    log: &ObjectPath,
    uri: &str,
    head: Option<u64>,
) -> Result<Vec<u64>, Error> {
    // Folded rather than collected: a version is eight bytes, the object listing
    // is not, and a log can name millions of files.
    let (mut versions, listed) = store
        .list_with_offset(Some(log), log)
        .try_fold(
            (Vec::new(), false),
            |(mut versions, _), object| async move {
                let name = object.location.filename().unwrap_or_default();
                if let Some(version) = commit_file_version(name) {
                    versions.push(version);
                }
                Ok::<_, delta_kernel::object_store::Error>((versions, true))
            },
        )
        .await
        .map_err(store_error)?;
    if !listed {
        return Err(Error::Invalid(format!("no _delta_log in {uri}")));
    }
    versions.retain(|version| head.is_none_or(|head| *version <= head));
    versions.sort_unstable();
    versions.dedup();
    if let Some(gap) = versions.windows(2).find(|pair| pair[1] > pair[0] + 1) {
        return Err(Error::Invalid(format!(
            "the log misses commit {}: versions {} and {} are not contiguous",
            gap[0] + 1,
            gap[0],
            gap[1]
        )));
    }
    Ok(versions)
}

/// The version a commit file name carries, or `None` when the name is not a
/// commit's.
fn commit_file_version(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".json")?;
    let digits = stem.len() == 20 && stem.bytes().all(|byte| byte.is_ascii_digit());
    digits.then(|| stem.parse().ok()).flatten()
}

/// How many commit reads one walk keeps in flight: the store's own concurrency.
/// Unbounded, every read's body is resident at once — a million-commit log would
/// be gigabytes — and windowed it is flat in the log. A batch is the unit the
/// consumer drives: the next one is not started until it asks for it.
fn commit_read_width() -> usize {
    std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1)
        * 4
}

/// How far into a commit file to read for its head, in stages: `commitInfo` is a
/// few hundred bytes and Delta writers put it first, so the first read carries
/// it for almost every commit; a commit whose header is longer is read further
/// — 4 KB covers the long ones — before the file is read whole.
const COMMIT_HEADER_STAGES: [u64; 2] = [1024, 4096];

/// What one log version's commit file says about itself.
#[derive(Debug, Clone)]
enum CommitHead {
    /// No JSON file at this version: log retention, or a commit that only a
    /// checkpoint still summarizes.
    Missing,
    /// The file is there; its `commitInfo`, when the log records one.
    Present(Option<Value>),
}

/// The head of one log version, read as a prefix of its commit file.
///
/// The prefix grows by stages and only then whole: the log's own order decides,
/// and a read shorter than the stage asked for is the whole file.
async fn commit_head(
    store: &DynObjectStore,
    log: &ObjectPath,
    version: u64,
) -> Result<CommitHead, Error> {
    let path = log.clone().join(commit_file_name(version));
    for end in COMMIT_HEADER_STAGES {
        match store.get_range(&path, 0..end).await {
            Ok(prefix) => {
                if let Some(info) = parse_commit_info(&prefix) {
                    return Ok(CommitHead::Present(Some(info)));
                }
                if (prefix.len() as u64) < end {
                    return Ok(CommitHead::Present(None));
                }
            }
            Err(delta_kernel::object_store::Error::NotFound { .. }) => {
                return Ok(CommitHead::Missing)
            }
            // Anything else is the whole read's to report.
            Err(_) => break,
        }
    }
    match commit_bytes(store, log, version).await? {
        Some(bytes) => Ok(CommitHead::Present(parse_commit_info(&bytes))),
        None => Ok(CommitHead::Missing),
    }
}

/// A commit's `commitInfo` action, decoded from its own line: the actions of a
/// long commit are not parsed. A read that stops mid-line — a prefix, or a log
/// that does not end in a newline — simply holds no `commitInfo` yet.
fn parse_commit_info(bytes: &[u8]) -> Option<Value> {
    /// What a line has to hold to be the commit's own action.
    const MARKER: &[u8] = br#""commitInfo""#;
    for line in bytes.split(|byte| *byte == b'\n') {
        // The marker is looked for in the bytes: decoding every line of a long
        // commit to text to reject it would cost more than the parse.
        if !line.windows(MARKER.len()).any(|window| window == MARKER) {
            continue;
        }
        let Ok(Action::CommitInfo(info)) = serde_json::from_slice::<Action>(line) else {
            continue;
        };
        return Some(info);
    }
    None
}

/// The parts of a commit file a read keeps.
struct ParsedCommit {
    actions: Vec<v1::LogAction>,
    commit_time: Option<i64>,
    commit_info: Option<serde_json::Value>,
}

fn parse_commit(bytes: &[u8], version: u64) -> Result<ParsedCommit, Error> {
    let text = std::str::from_utf8(bytes)
        .map_err(|e| Error::Invalid(format!("commit {version} is not UTF-8: {e}")))?;
    let mut actions = Vec::new();
    let mut commit_time = None;
    let mut commit_info = None;
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        let action: Action = serde_json::from_slice(line.as_bytes())
            .map_err(|error| Error::Invalid(format!("commit {version}: {error}")))?;
        if let Action::CommitInfo(info) = &action {
            if commit_info.is_none() {
                commit_time = info.get("timestamp").and_then(Value::as_i64);
                commit_info = Some(info.clone());
            }
        }
        let body = action.body();
        actions.push(v1::LogAction {
            kind: Some(action.kind().to_owned()),
            path: body.and_then(|body| body.path.clone()),
            size_bytes: body.and_then(|body| body.size),
        });
    }
    Ok(ParsedCommit {
        actions,
        commit_time,
        commit_info,
    })
}

/// One action of a commit file.
///
/// Delta writes one action per line and the line's one key names the kind. The
/// protocol fixes the kinds this reader knows, so they are typed variants; a
/// kind a future protocol adds (a checkpoint's `checkpointMetadata`, a
/// sidecar's metadata) keeps its own name in [`Action::Unknown`] rather than
/// failing the commit, so `list commits` stays forward-compatible and the
/// action's kind survives.
#[derive(Debug)]
enum Action {
    /// A file the commit wrote.
    Add(ActionBody),
    /// A file the commit removed.
    Remove(ActionBody),
    /// A change-data-capture file the commit wrote.
    Cdc(ActionBody),
    /// The table's metadata: the snapshot describes it already.
    Metadata(IgnoredAny),
    /// The table's protocol: the snapshot describes it already.
    Protocol(IgnoredAny),
    /// A transaction identifier.
    Txn(IgnoredAny),
    /// The commit's own record: its time, and what the writer reports.
    CommitInfo(Value),
    /// A domain's metadata.
    DomainMetadata(IgnoredAny),
    /// A checkpoint's sidecar file.
    Sidecar(ActionBody),
    /// An action this reader does not know, under the kind the log spelled.
    Unknown(String),
}

impl<'de> Deserialize<'de> for Action {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ActionVisitor;

        impl<'de> Visitor<'de> for ActionVisitor {
            type Value = Action;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a Delta log action")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Action, A::Error>
            where
                A: MapAccess<'de>,
            {
                let Some(kind) = map.next_key::<String>()? else {
                    return Err(serde::de::Error::custom("a Delta log action has no kind"));
                };
                let action = match kind.as_str() {
                    "add" => Action::Add(map.next_value()?),
                    "remove" => Action::Remove(map.next_value()?),
                    "cdc" => Action::Cdc(map.next_value()?),
                    "metaData" => Action::Metadata(map.next_value()?),
                    "protocol" => Action::Protocol(map.next_value()?),
                    "txn" => Action::Txn(map.next_value()?),
                    "commitInfo" => Action::CommitInfo(map.next_value()?),
                    "domainMetadata" => Action::DomainMetadata(map.next_value()?),
                    "sidecar" => Action::Sidecar(map.next_value()?),
                    _ => {
                        let _: IgnoredAny = map.next_value()?;
                        Action::Unknown(kind)
                    }
                };
                // An action line is one entry; anything after it is not part of
                // the action and is skipped.
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(action)
            }
        }

        deserializer.deserialize_map(ActionVisitor)
    }
}

impl Action {
    /// The kind as the log spells it.
    fn kind(&self) -> &str {
        match self {
            Self::Add(_) => "add",
            Self::Remove(_) => "remove",
            Self::Cdc(_) => "cdc",
            Self::Metadata(_) => "metaData",
            Self::Protocol(_) => "protocol",
            Self::Txn(_) => "txn",
            Self::CommitInfo(_) => "commitInfo",
            Self::DomainMetadata(_) => "domainMetadata",
            Self::Sidecar(_) => "sidecar",
            Self::Unknown(kind) => kind,
        }
    }

    /// The action's body, when its kind has one a log record reads.
    fn body(&self) -> Option<&ActionBody> {
        match self {
            Self::Add(body) | Self::Remove(body) | Self::Cdc(body) | Self::Sidecar(body) => {
                Some(body)
            }
            _ => None,
        }
    }
}

/// The part of an action's body a log record keeps.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ActionBody {
    /// The data path the action names, when it names one.
    path: Option<String>,
    /// The size the action declares, when it declares one.
    size: Option<u64>,
}

/// Bytes per row, or `None` for a file that records no rows.
fn bytes_per_row(size: u64, num_records: u64) -> Option<f64> {
    if num_records == 0 {
        None
    } else {
        Some(size as f64 / num_records as f64)
    }
}

/// Parse `add.stats` into the facts `keep_stats` asks for: the record count
/// always, and the per-column maps only when the caller keeps them. Nested
/// `nullCount` objects are flattened to dotted keys. A malformed stats blob is
/// omitted rather than failing the table.
fn file_stats(raw: Option<String>, keep_stats: bool) -> Option<v1::FileStats> {
    // The blob is the log's own bytes: parse it where it lies rather than
    // through a copy.
    let raw = raw?.into_bytes();
    if !keep_stats {
        // Only the count is kept, so read only the count: a full value tree for
        // a stats blob would hold every bound just to drop it.
        let counted: CountOnly = serde_json::from_slice(&raw).ok()?;
        return Some(v1::FileStats {
            record_count: counted.record_count,
            ..v1::FileStats::default()
        });
    }
    let value: Value = serde_json::from_slice(&raw).ok()?;
    let object = value.as_object()?;
    let record_count = object.get("numRecords").and_then(Value::as_u64)?;
    Some(v1::FileStats {
        record_count,
        bytes_per_row: None,
        first_values: stat_object(object, "minValues"),
        last_values: stat_object(object, "maxValues"),
        null_count: flatten_null_counts(object.get("nullCount")),
        tight_bounds: object.get("tightBounds").and_then(Value::as_bool),
    })
}

/// The one field a stats blob is read for when the per-column maps are not
/// kept.
#[derive(Deserialize)]
struct CountOnly {
    #[serde(rename = "numRecords")]
    record_count: u64,
}

fn stat_object(object: &Map<String, Value>, key: &str) -> BTreeMap<String, Value> {
    match object.get(key) {
        Some(Value::Object(entries)) => entries
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect(),
        _ => BTreeMap::new(),
    }
}

fn flatten_null_counts(value: Option<&Value>) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    flatten_counts(value, "", &mut out);
    out
}

fn flatten_counts(value: Option<&Value>, prefix: &str, out: &mut BTreeMap<String, u64>) {
    match value {
        Some(Value::Number(number)) => {
            if let Some(count) = number.as_u64() {
                if !prefix.is_empty() {
                    out.insert(prefix.to_string(), count);
                }
            }
        }
        Some(Value::Object(entries)) => {
            for (key, nested) in entries {
                let next = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                flatten_counts(Some(nested), &next, out);
            }
        }
        _ => {}
    }
}

fn object_uri(base: &Url, relative: &str) -> Result<String, Error> {
    relative_data_path(relative)?;
    let mut directory = base.clone();
    if !directory.path().ends_with('/') {
        directory.set_path(&format!("{}/", directory.path()));
    }
    Ok(directory.join(relative).map_err(Error::Uri)?.into())
}

/// Join a local active file without opening it. Size is the log's claim;
/// `bytemass` compares the measured size later.
fn local_uri(root: &Path, relative: &str) -> Result<String, Error> {
    let path = relative_data_path(relative)?;
    Ok(root.join(path).to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::{file_stats, parse_commit, Action, FileAction, Replay};
    use std::collections::BTreeMap;

    /// A future protocol's action keeps its own kind instead of failing the
    /// commit, while a known action stays typed.
    #[test]
    fn an_unknown_action_keeps_its_kind() {
        let line = br#"{"checkpointMetadata":{"version":3,"tags":{}}}"#;
        let action: Action = serde_json::from_slice(line).expect("an unknown action parses");
        assert_eq!(action.kind(), "checkpointMetadata");
        assert!(action.body().is_none());

        let commit = parse_commit(line, 7).expect("the commit parses");
        assert_eq!(commit.actions.len(), 1);
        assert_eq!(
            commit.actions[0].kind.as_deref(),
            Some("checkpointMetadata")
        );
        assert!(commit.actions[0].path.is_none());

        let add = parse_commit(br#"{"add":{"path":"a.parquet","size":12}}"#, 8)
            .expect("a known action parses");
        assert_eq!(add.actions[0].kind.as_deref(), Some("add"));
        assert_eq!(add.actions[0].path.as_deref(), Some("a.parquet"));
        assert_eq!(add.actions[0].size_bytes, Some(12));
    }

    /// The record count is read without building the full stats tree when the
    /// per-column maps are not kept, and the maps are read when they are.
    #[test]
    fn file_stats_reads_only_what_the_caller_keeps() {
        let raw = Some(
            r#"{"numRecords":3,"minValues":{"name":"alice"},"maxValues":{"name":"carol"},
                "nullCount":{"name":0},"tightBounds":true}"#
                .to_string(),
        );
        let counted = file_stats(raw.clone(), false).expect("the count parses");
        assert_eq!(counted.record_count, 3);
        assert!(counted.first_values.is_empty());
        assert!(counted.last_values.is_empty());
        assert!(counted.null_count.is_empty());

        let kept = file_stats(raw, true).expect("the stats parse");
        assert_eq!(kept.record_count, 3);
        assert_eq!(kept.first_values["name"], "alice");
        assert_eq!(kept.last_values["name"], "carol");
        assert_eq!(kept.null_count["name"], 0);
        assert_eq!(kept.tight_bounds, Some(true));

        assert!(file_stats(Some("not json".to_string()), false).is_none());
        assert!(file_stats(None, true).is_none());
    }

    fn action(path: &str, removed: bool, deletion_vector: Option<&str>) -> FileAction {
        FileAction {
            removed,
            path: path.to_string(),
            size_bytes: Some(1),
            modification_time: None,
            partition_values: BTreeMap::new(),
            stats: None,
            deletion_vector: deletion_vector.map(str::to_string),
        }
    }

    /// A log is replayed newest first: the first action naming a file decides
    /// its state, so a newer remove leaves an older add dead and an older add
    /// never re-names a live path. A deletion-vector update — a remove and an
    /// add of one path — leaves the path live and named once.
    #[test]
    fn a_replay_keeps_the_newest_state_of_each_path() {
        let mut replay = Replay::default();
        // Newest first, as the log is read.
        assert!(!replay.live(&action("gone.parquet", true, None)));
        assert!(replay.live(&action("kept.parquet", false, None)));
        assert!(!replay.live(&action("updated.parquet", true, Some("u:old@0"))));
        assert!(replay.live(&action("updated.parquet", false, Some("u:new@0"))));
        // Older actions of the same path: superseded, never re-named.
        assert!(!replay.live(&action("updated.parquet", false, None)));
        assert!(!replay.live(&action("kept.parquet", false, None)));
        assert!(!replay.live(&action("gone.parquet", false, None)));
    }
}
