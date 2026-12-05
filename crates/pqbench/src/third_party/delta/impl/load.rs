//! The only module that names the `delta_kernel` crates: snapshot reads.
//!
//! Every read starts from one [`Snapshot`]: the kernel resolves the table's
//! header, replays its log, and reconciles the active files, deletion vectors
//! included. The kernel is synchronous and runs its own executor, so a read
//! runs on a blocking thread and hands its items over a channel.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use delta_kernel::arrow::array::{Array, AsArray, Int64Array, MapArray, RecordBatch, StringArray};
use delta_kernel::commit_range::{CommitOrdering, CommitRange, DeltaAction};
use delta_kernel::engine::arrow_data::EngineDataArrowExt;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::object_store::DynObjectStore;
use delta_kernel::scan::state::Stats;
use delta_kernel::{Engine, KernelError, KernelResult, Snapshot, SnapshotRef};
use delta_kernel_default_engine::{DefaultEngine, DefaultEngineBuilder};
use futures_util::stream::{self, Stream};
use futures_util::{StreamExt, TryStreamExt};
use url::Url;

use crate::table::{
    relative_data_path, Error, LoadRequest, SnapshotFile, SnapshotStream, TableInfo,
};
use crate::v1;
use crate::Lake;

/// The engine [`DefaultEngineBuilder`] builds, over the store a table lives in.
type KernelEngine =
    DefaultEngine<delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor>;

/// Resolve the transaction log's header and, when asked, its active files.
pub(super) async fn load(lake: &Lake, request: &LoadRequest) -> Result<TableInfo, Error> {
    let log = Log::open(lake, request)?;
    let version = request.snapshot_version;
    let collect_files = request.require_files;
    let root = log.root.clone();
    let engine: Arc<dyn Engine> = Arc::new(log.engine());
    let read =
        tokio::task::spawn_blocking(move || read_snapshot(&engine, &root, version, collect_files))
            .await
            .map_err(join_error)??;
    let mut info = TableInfo::new(
        v1::TableFormat::Delta,
        request.uri.clone(),
        read.version,
        read.partition_columns,
        read.files,
    );
    info.columns = read.columns;
    info.delta_properties = read.properties;
    info.create_time = read.create_time;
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

/// The store a table lives in, and the URL its reads address.
///
/// The store is rooted where the kernel expects it: the filesystem root for a
/// local table, the bucket for an object store one, so the kernel addresses an
/// object by the URL's whole path.
struct Log {
    store: Arc<DynObjectStore>,
    /// The table root, as a directory URL.
    root: Url,
}

impl Log {
    fn open(lake: &Lake, request: &LoadRequest) -> Result<Self, Error> {
        let root = table_url(request)?;
        let store = root_store(lake, &root)?;
        Ok(Self { store, root })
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
    engine: &Arc<dyn Engine>,
    root: &Url,
    version: Option<u64>,
    collect_files: bool,
) -> Result<SnapshotRead, Error> {
    let snapshot = build_snapshot(engine.as_ref(), root, version)?;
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
        for batch in active_batches(engine, &snapshot, root)? {
            for item in batch? {
                if let SnapshotFile::Active(file) = item {
                    read.files.push(file);
                }
            }
        }
    }
    Ok(read)
}

/// The table's snapshot at `version`, or at its latest when `version` is `None`.
fn build_snapshot(
    engine: &dyn Engine,
    root: &Url,
    version: Option<u64>,
) -> Result<SnapshotRef, Error> {
    let mut builder = Snapshot::builder_for(root.as_str());
    if let Some(version) = version {
        builder = builder.at_version(version);
    }
    builder.build(engine).map_err(kernel_error)
}

/// Bridge a synchronous blocking producer into a bounded async [`Stream`].
///
/// This is the only boundary between `delta_kernel`'s blocking iterators and
/// the async stream pipeline; dropping the stream stops the producer at its
/// next send.
fn blocking_source<T: Send + 'static>(
    produce: impl FnOnce(&tokio::sync::mpsc::Sender<Result<T, Error>>) -> Result<(), Error>
        + Send
        + 'static,
) -> impl Stream<Item = Result<T, Error>> + Send + 'static {
    let (sender, mut receiver) = tokio::sync::mpsc::channel(4);
    tokio::task::spawn_blocking(move || {
        if let Err(error) = produce(&sender) {
            let _ = sender.blocking_send(Err(error));
        }
    });
    stream::poll_fn(move |context| receiver.poll_recv(context))
}

/// Stream raw scan-metadata Arrow [`RecordBatch`]es and their selection vectors
/// from `delta_kernel`.
fn active_scan_source(
    engine: Arc<dyn Engine>,
    snapshot: SnapshotRef,
) -> impl Stream<Item = Result<(RecordBatch, Vec<bool>), Error>> + Send + 'static {
    blocking_source(move |sender| {
        let scan = snapshot
            .scan_builder()
            .without_row_transforms()
            .build()
            .map_err(kernel_error)?;
        for entry in scan.scan_metadata(engine.as_ref()).map_err(kernel_error)? {
            let (data, selection) = entry.map_err(kernel_error)?.scan_files.into_parts();
            let batch = data.try_into_record_batch().map_err(kernel_error)?;
            if sender.blocking_send(Ok((batch, selection))).is_err() {
                break;
            }
        }
        Ok(())
    })
}

/// Stream raw `remove` action Arrow [`RecordBatch`]es from retained commits,
/// newest first.
fn removed_commit_source(
    engine: Arc<dyn Engine>,
    snapshot: SnapshotRef,
) -> impl Stream<Item = Result<RecordBatch, Error>> + Send + 'static {
    blocking_source(move |sender| {
        let Some(range) = tombstone_range(&engine, &snapshot)? else {
            return Ok(());
        };
        for commit in range
            .commits(Arc::clone(&engine), None, &[DeltaAction::Remove])
            .map_err(kernel_error)?
        {
            let commit = commit.map_err(kernel_error)?;
            for actions in commit.get_actions(engine.as_ref()).map_err(kernel_error)? {
                let batch = actions.try_into_record_batch().map_err(kernel_error)?;
                if sender.blocking_send(Ok(batch)).is_err() {
                    return Ok(());
                }
            }
        }
        Ok(())
    })
}

/// Stream the snapshot's removed and active files, without collecting them.
pub(super) async fn stream_snapshot_files(
    lake: &Lake,
    request: &LoadRequest,
    include_removed: bool,
) -> Result<SnapshotStream<'static>, Error> {
    let log = Log::open(lake, request)?;
    let version = request.snapshot_version;
    let engine: Arc<dyn Engine> = Arc::new(log.engine());
    let root = log.root;
    let local = local_table_root(&root)?;
    let snapshot = {
        let engine = Arc::clone(&engine);
        let root = root.clone();
        tokio::task::spawn_blocking(move || build_snapshot(engine.as_ref(), &root, version))
            .await
            .map_err(join_error)??
    };
    let partition_columns: Arc<[String]> = snapshot
        .table_configuration()
        .metadata()
        .partition_columns()
        .to_vec()
        .into();

    let active_cols = Arc::clone(&partition_columns);
    let active = active_scan_source(Arc::clone(&engine), Arc::clone(&snapshot))
        .and_then(move |(batch, selection)| {
            std::future::ready(read_active_batch(
                &batch,
                &selection,
                &local,
                &root,
                &active_cols,
            ))
        })
        .map_ok(|files| stream::iter(files.into_iter().map(Ok)))
        .try_flatten();

    if !include_removed {
        return Ok(active.boxed());
    }

    let removed = removed_commit_source(engine, snapshot)
        .map_ok(move |batch| {
            let files = read_removed_batch(&batch, &partition_columns);
            stream::iter(files.into_iter().map(Ok))
        })
        .try_flatten();

    Ok(removed.chain(active).boxed())
}

/// Pull reconciled active files batch-by-batch directly from the kernel's Arrow
/// [`RecordBatch`]es for eager [`load`].
fn active_batches<'a>(
    engine: &'a Arc<dyn Engine>,
    snapshot: &'a SnapshotRef,
    root: &'a Url,
) -> Result<impl Iterator<Item = Result<Vec<SnapshotFile>, Error>> + 'a, Error> {
    let local = local_table_root(root)?;
    let partition_columns = snapshot
        .table_configuration()
        .metadata()
        .partition_columns()
        .to_vec();
    let scan = Arc::clone(snapshot)
        .scan_builder()
        .without_row_transforms()
        .build()
        .map_err(kernel_error)?;
    let metadata = scan.scan_metadata(engine.as_ref()).map_err(kernel_error)?;
    Ok(metadata.map(move |entry| {
        let (data, selection) = entry.map_err(kernel_error)?.scan_files.into_parts();
        let batch = data.try_into_record_batch().map_err(kernel_error)?;
        read_active_batch(&batch, &selection, &local, root, &partition_columns)
    }))
}

/// Extract active files from one scan-metadata Arrow [`RecordBatch`].
fn read_active_batch(
    batch: &RecordBatch,
    selection: &[bool],
    local: &Option<PathBuf>,
    table_url: &Url,
    partition_columns: &[String],
) -> Result<Vec<SnapshotFile>, Error> {
    let paths = required_string_column(batch, "path")?;
    let sizes = required_i64_column(batch, "size")?;
    let mod_times = required_i64_column(batch, "modificationTime")?;
    let stats_col = optional_string_column(batch, "stats");
    let fcv = batch
        .column_by_name("fileConstantValues")
        .and_then(|col| col.as_struct_opt());
    let partitions = fcv
        .and_then(|col| col.column_by_name("partitionValues"))
        .and_then(|col| col.as_map_opt());

    let mut out = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        if !selection.get(row).copied().unwrap_or(true) || paths.is_null(row) {
            continue;
        }
        let path = decode_relative_path(paths.value(row));
        if sizes.is_null(row) {
            return Err(Error::Invalid(format!("missing file size in log: {path}")));
        }
        let size = u64::try_from(sizes.value(row))
            .map_err(|_| Error::Invalid(format!("invalid file size in log: {path}")))?;
        let uri = match local {
            Some(root) => local_uri(root, &path)?,
            None => object_uri(table_url, &path)?,
        };
        let modification_time = (!mod_times.is_null(row))
            .then(|| u64::try_from(mod_times.value(row)).ok())
            .flatten();
        let stats = stats_col
            .filter(|col| !col.is_null(row))
            .and_then(|col| serde_json::from_str::<Stats>(col.value(row)).ok())
            .map(|stats| v1::FileStats {
                record_count: stats.num_records,
                bytes_per_row: bytes_per_row(size, stats.num_records),
            });
        let partition_values = if partition_columns.is_empty() {
            BTreeMap::new()
        } else {
            let map = partitions
                .filter(|col| fcv.is_some_and(|parent| !parent.is_null(row)) && !col.is_null(row));
            read_partition_map(map, row, partition_columns, true)
        };
        out.push(SnapshotFile::Active(v1::TableFile {
            blob: Some(v1::name::blob_name(&uri)),
            path,
            size_bytes: Some(size),
            modification_time,
            partition_values,
            stats,
            ..v1::TableFile::default()
        }));
    }
    Ok(out)
}

/// Extract `remove` tombstones from one commit action Arrow [`RecordBatch`].
fn read_removed_batch(batch: &RecordBatch, partition_columns: &[String]) -> Vec<SnapshotFile> {
    let Some(remove) = batch
        .column_by_name("remove")
        .and_then(|col| col.as_struct_opt())
    else {
        return Vec::new();
    };
    let Some(paths) = remove
        .column_by_name("path")
        .and_then(|col| col.as_string_opt::<i32>())
    else {
        return Vec::new();
    };
    let sizes = remove
        .column_by_name("size")
        .and_then(|col| col.as_primitive_opt::<delta_kernel::arrow::datatypes::Int64Type>());
    let partitions = remove
        .column_by_name("partitionValues")
        .and_then(|col| col.as_map_opt());

    let mut out = Vec::new();
    for row in 0..batch.num_rows() {
        if remove.is_null(row) || paths.is_null(row) {
            continue;
        }
        let size_bytes = sizes
            .filter(|col| !col.is_null(row))
            .and_then(|col| u64::try_from(col.value(row)).ok());
        let map = partitions.filter(|col| !col.is_null(row));
        let partition_values = if partition_columns.is_empty() {
            BTreeMap::new()
        } else {
            read_partition_map(map, row, partition_columns, false)
        };
        out.push(SnapshotFile::Removed(v1::TableFile {
            path: decode_relative_path(paths.value(row)),
            size_bytes,
            partition_values,
            ..v1::TableFile::default()
        }));
    }
    out
}

/// Read partition values directly from an Arrow [`MapArray`] entry at `row`.
///
/// When `fill_missing` is true (active files), absent partition columns are
/// recorded as `None`; when false (tombstones without a partition map), a null
/// map stays empty.
fn read_partition_map(
    map: Option<&MapArray>,
    row: usize,
    partition_columns: &[String],
    fill_missing: bool,
) -> BTreeMap<String, Option<String>> {
    let Some(map) = map else {
        if !fill_missing {
            return BTreeMap::new();
        }
        return partition_columns
            .iter()
            .map(|column| (column.clone(), None))
            .collect();
    };
    let mut values: BTreeMap<String, Option<String>> = partition_columns
        .iter()
        .map(|column| (column.clone(), None))
        .collect();
    let Some(keys) = map.keys().as_string_opt::<i32>() else {
        return values;
    };
    let Some(vals) = map.values().as_string_opt::<i32>() else {
        return values;
    };
    let offsets = map.value_offsets();
    let start = offsets[row] as usize;
    let end = offsets[row + 1] as usize;
    for index in start..end {
        if keys.is_null(index) || vals.is_null(index) {
            continue;
        }
        if let Some(slot) = values.get_mut(keys.value(index)) {
            *slot = Some(vals.value(index).to_owned());
        }
    }
    values
}

fn required_string_column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a StringArray, Error> {
    batch
        .column_by_name(name)
        .and_then(|col| col.as_string_opt::<i32>())
        .ok_or_else(|| Error::Invalid(format!("missing `{name}` column in Delta scan batch")))
}

fn optional_string_column<'a>(batch: &'a RecordBatch, name: &str) -> Option<&'a StringArray> {
    batch
        .column_by_name(name)
        .and_then(|col| col.as_string_opt::<i32>())
}

fn required_i64_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array, Error> {
    batch
        .column_by_name(name)
        .and_then(|col| col.as_primitive_opt::<delta_kernel::arrow::datatypes::Int64Type>())
        .ok_or_else(|| Error::Invalid(format!("missing `{name}` column in Delta scan batch")))
}

/// The log range whose commits still hold a `remove` action, or `None` when
/// every commit is checkpointed away.
fn tombstone_range(
    engine: &Arc<dyn Engine>,
    snapshot: &SnapshotRef,
) -> Result<Option<CommitRange>, Error> {
    match commit_range(snapshot, 0, engine.as_ref()) {
        Ok(range) => Ok(Some(range)),
        Err(KernelError::StartVersionNotFound { earliest, .. }) => {
            commit_range(snapshot, earliest, engine.as_ref())
                .map(Some)
                .map_err(kernel_error)
        }
        Err(KernelError::EmptyLog) => Ok(None),
        Err(error) => Err(kernel_error(error)),
    }
}

/// The log range ending at `snapshot`'s version, newest commit first.
fn commit_range(
    snapshot: &SnapshotRef,
    start_version: u64,
    engine: &dyn Engine,
) -> KernelResult<CommitRange> {
    CommitRange::builder_from(Arc::clone(snapshot), start_version)
        .with_end_version(snapshot.version())
        .with_ordering(CommitOrdering::DescendingOrder)
        .build(engine)
}

fn kernel_error(error: KernelError) -> Error {
    Error::Snapshot(Box::new(error))
}

fn join_error(error: tokio::task::JoinError) -> Error {
    Error::Invalid(format!("the Delta log read stopped unexpectedly: {error}"))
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

/// A log path as the filesystem names it: the protocol encodes the log's paths
/// as URIs.
fn decode_relative_path(path: &str) -> String {
    if !path.as_bytes().contains(&b'%') {
        return path.to_owned();
    }
    percent_encoding::percent_decode_str(path)
        .decode_utf8_lossy()
        .into_owned()
}

/// Bytes per row, or `None` for a file that records no rows.
fn bytes_per_row(size: u64, num_records: u64) -> Option<f64> {
    if num_records == 0 {
        None
    } else {
        Some(size as f64 / num_records as f64)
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
