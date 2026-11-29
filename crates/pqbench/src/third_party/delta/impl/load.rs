//! The only module that names the `delta_kernel` crates: snapshot reads.
//!
//! Every read starts from one [`Snapshot`]: the kernel resolves the table's
//! header, replays its log, and reconciles the active files, deletion vectors
//! included. The kernel is synchronous and runs its own executor, so a read
//! runs on a blocking thread and hands its items over a channel.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use delta_kernel::commit_range::{CommitOrdering, CommitRange, DeltaAction};
use delta_kernel::engine_data::{GetData, RowVisitor};
use delta_kernel::expressions::ColumnName;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::object_store::DynObjectStore;
use delta_kernel::scan::state::ScanFile;
use delta_kernel::schema::{DataType, MapType};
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
        snapshot_files(engine, &snapshot, root, false, |item| {
            if let SnapshotFile::Active(file) = item {
                read.files.push(file);
            }
            Ok(true)
        })?;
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

/// Stream the snapshot's removed, active, and delete files, without collecting
/// them.
///
/// The stream owns the snapshot and the store it reads from, so one blocking
/// task reads the log and hands bounded batches over the channel instead of
/// waking the receiver once per file.
pub(super) async fn stream_snapshot_files(
    lake: &Lake,
    request: &LoadRequest,
    include_removed: bool,
) -> Result<SnapshotStream<'static>, Error> {
    const BATCH_SIZE: usize = 1024;
    let log = Log::open(lake, request)?;
    let version = request.snapshot_version;
    let engine: Arc<dyn Engine> = Arc::new(log.engine());
    let root = log.root;
    let (sender, receiver) = tokio::sync::mpsc::channel(4);
    tokio::task::spawn_blocking(move || {
        let mut batch = Vec::with_capacity(BATCH_SIZE);
        let read = || -> Result<(), Error> {
            let snapshot = build_snapshot(engine.as_ref(), &root, version)?;
            snapshot_files(&engine, &snapshot, &root, include_removed, |file| {
                batch.push(Ok(file));
                if batch.len() < BATCH_SIZE {
                    return Ok(true);
                }
                let full = std::mem::replace(&mut batch, Vec::with_capacity(BATCH_SIZE));
                Ok(sender.blocking_send(Ok(full)).is_ok())
            })?;
            if !batch.is_empty() {
                let _ = sender.blocking_send(Ok(batch));
            }
            Ok(())
        };
        if let Err(error) = read() {
            let _ = sender.blocking_send(Err(error));
        }
    });
    Ok(channel_stream(receiver).boxed())
}

/// Fold a snapshot's files into `visit` until it asks to stop: the tombstones
/// the retained commits still hold (only when `include_removed` asks), then the
/// files the kernel's replay leaves active.
fn snapshot_files(
    engine: &Arc<dyn Engine>,
    snapshot: &SnapshotRef,
    root: &Url,
    include_removed: bool,
    mut visit: impl FnMut(SnapshotFile) -> Result<bool, Error>,
) -> Result<(), Error> {
    if include_removed && !removed_files(engine, snapshot, &mut visit)? {
        return Ok(());
    }
    let local = local_table_root(root)?;
    let partition_columns = snapshot
        .table_configuration()
        .metadata()
        .partition_columns()
        .to_vec();
    let mut sink = ActiveSink {
        visit: &mut visit,
        local: &local,
        table_url: root,
        partition_columns: &partition_columns,
        stopped: false,
        error: None,
    };
    let scan = Arc::clone(snapshot)
        .scan_builder()
        .without_row_transforms()
        .build()
        .map_err(kernel_error)?;
    for metadata in scan.scan_metadata(engine.as_ref()).map_err(kernel_error)? {
        let metadata = metadata.map_err(kernel_error)?;
        sink = metadata
            .visit_scan_files(sink, visit_active_file)
            .map_err(kernel_error)?;
        if sink.stopped {
            break;
        }
    }
    match sink.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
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

/// The context a scan callback hands each active file to.
struct ActiveSink<'a> {
    visit: &'a mut dyn FnMut(SnapshotFile) -> Result<bool, Error>,
    local: &'a Option<PathBuf>,
    table_url: &'a Url,
    partition_columns: &'a [String],
    stopped: bool,
    error: Option<Error>,
}

/// [`ScanMetadata::visit_scan_files`]'s callback: one reconciled active file.
fn visit_active_file(sink: &mut ActiveSink<'_>, scan_file: ScanFile) {
    if sink.stopped {
        return;
    }
    let result = active_file(
        sink.local,
        sink.table_url,
        sink.partition_columns,
        scan_file,
    )
    .and_then(|file| (sink.visit)(SnapshotFile::Active(file)));
    match result {
        Ok(true) => {}
        Ok(false) => sink.stopped = true,
        Err(error) => {
            sink.stopped = true;
            sink.error = Some(error);
        }
    }
}

/// One active scan file as a [`v1::TableFile`].
fn active_file(
    local: &Option<PathBuf>,
    table_url: &Url,
    partition_columns: &[String],
    scan_file: ScanFile,
) -> Result<v1::TableFile, Error> {
    let path = decode_relative_path(&scan_file.path);
    let size = u64::try_from(scan_file.size)
        .map_err(|_| Error::Invalid(format!("invalid file size in log: {path}")))?;
    let uri = match local {
        Some(root) => local_uri(root, &path)?,
        None => object_uri(table_url, &path)?,
    };
    // `delta_kernel` drops a partition value that is SQL `NULL`; the table's
    // partition columns name it back, so an absent value stays `None`.
    let mut raw = scan_file.partition_values;
    let partition_values = partition_columns
        .iter()
        .map(|column| (column.clone(), raw.remove(column)))
        .collect();
    let stats = scan_file.stats.map(|stats| v1::FileStats {
        record_count: stats.num_records,
        bytes_per_row: bytes_per_row(size, stats.num_records),
    });
    Ok(v1::TableFile {
        blob: Some(v1::name::blob_name(&uri)),
        path,
        size_bytes: Some(size),
        modification_time: u64::try_from(scan_file.modification_time).ok(),
        partition_values,
        stats,
        ..v1::TableFile::default()
    })
}

/// Every `remove` action the retained commits still hold, newest first.
///
/// The log's own range reader lists the commits and projects only their
/// `remove` actions, so a tombstone past the table's deleted-file retention is
/// not visible and nothing below the log's retained prefix is asked for. A log
/// whose commits are all checkpointed away has no tombstone left to read.
fn removed_files(
    engine: &Arc<dyn Engine>,
    snapshot: &SnapshotRef,
    visit: &mut dyn FnMut(SnapshotFile) -> Result<bool, Error>,
) -> Result<bool, Error> {
    let range = match tombstone_range(engine, snapshot)? {
        Some(range) => range,
        None => return Ok(true),
    };
    let partition_columns = snapshot
        .table_configuration()
        .metadata()
        .partition_columns()
        .to_vec();
    let mut visitor = RemovedVisitor {
        partition_columns: &partition_columns,
        visit,
        stopped: false,
        error: None,
    };
    visit_removes(engine, &range, &mut visitor)?;
    match visitor.error {
        Some(error) => Err(error),
        None => Ok(!visitor.stopped),
    }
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

/// Read every `remove` action of the range's commits, stopping when the
/// visitor does.
fn visit_removes(
    engine: &Arc<dyn Engine>,
    range: &CommitRange,
    visitor: &mut RemovedVisitor<'_>,
) -> Result<(), Error> {
    let commits = range
        .commits(Arc::clone(engine), None, &[DeltaAction::Remove])
        .map_err(kernel_error)?;
    for commit in commits {
        let commit = commit.map_err(kernel_error)?;
        for batch in commit.get_actions(engine.as_ref()).map_err(kernel_error)? {
            let batch = batch.map_err(kernel_error)?;
            visitor
                .visit_rows_of(batch.as_ref())
                .map_err(kernel_error)?;
            if visitor.stopped {
                break;
            }
        }
        if visitor.stopped {
            break;
        }
    }
    Ok(())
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

/// The context a commit's `remove` actions are visited through.
struct RemovedVisitor<'a> {
    partition_columns: &'a [String],
    visit: &'a mut dyn FnMut(SnapshotFile) -> Result<bool, Error>,
    stopped: bool,
    error: Option<Error>,
}

/// The three `remove` fields a tombstone record reads: its path, size, and
/// partition values.
static REMOVE_COLUMNS: LazyLock<(Vec<ColumnName>, Vec<DataType>)> = LazyLock::new(|| {
    (
        vec![
            ColumnName::new(["remove", "path"]),
            ColumnName::new(["remove", "size"]),
            ColumnName::new(["remove", "partitionValues"]),
        ],
        vec![
            DataType::STRING,
            DataType::LONG,
            DataType::Map(Box::new(MapType::new(
                DataType::STRING,
                DataType::STRING,
                true,
            ))),
        ],
    )
});

impl RowVisitor for RemovedVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        (&REMOVE_COLUMNS.0, &REMOVE_COLUMNS.1)
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            let Some(path) = getters[0].get_str(row, "remove.path")? else {
                continue;
            };
            let size_bytes = getters[1]
                .get_long(row, "remove.size")?
                .and_then(|size| u64::try_from(size).ok());
            let partition_values = match getters[2].get_map(row, "remove.partitionValues")? {
                Some(values) => self
                    .partition_columns
                    .iter()
                    .map(|column| (column.clone(), values.get(column).map(str::to_owned)))
                    .collect(),
                None => BTreeMap::new(),
            };
            let file = v1::TableFile {
                path: decode_relative_path(path),
                size_bytes,
                partition_values,
                ..v1::TableFile::default()
            };
            match (self.visit)(SnapshotFile::Removed(file)) {
                Ok(true) => {}
                Ok(false) => {
                    self.stopped = true;
                    return Ok(());
                }
                Err(error) => {
                    self.stopped = true;
                    self.error = Some(error);
                    return Ok(());
                }
            }
        }
        Ok(())
    }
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
