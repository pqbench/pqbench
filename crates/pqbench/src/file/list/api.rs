//! `file::list`: a table's active files, one at a time.
//!
//! [`list`] is the only public function. Each record names a file and nothing
//! else: the caller scopes the lake with the table's lease and writes each
//! record as it arrives.

use std::fmt;

use futures_util::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt};

use crate::time::TimeWindow;
use crate::v1;
use crate::Lake;

/// A table's active files, newest first.
pub type FileStream = BoxStream<'static, Result<v1::TableFile, Error>>;

/// Errors listing a table's active files.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The table is not complete.
    Invalid(String),
    /// The table loader failed.
    Table(crate::table::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Invalid(message) => write!(f, "{message}"),
            Error::Table(_) => write!(f, "the table loader failed"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Table(error) => Some(error),
            Error::Invalid(_) => None,
        }
    }
}

/// List a table's active files, in the order the log's scan yields them.
///
/// The snapshot is resolved first by the kernel's scan, so the files are the
/// ones active at that version (the table record's own, when it carries one),
/// not the ones some commit added. Files a later commit removed are absent.
///
/// `window` keeps only the files whose log records a modification time inside
/// it; the test runs before a file reaches the caller, so a daily run holds
/// the day's files rather than the table's. A file whose log records no time
/// cannot be shown to be in the window, so it is dropped.
///
/// Each file is named as `{table}/files/{path}`. The caller scopes `lake` with
/// the table's lease (`Lake::with_lease`); the emitted record carries no
/// credentials.
///
/// # Errors
/// Yields an error item if the table names no storage root, cannot be loaded,
/// or fails mid-walk.
pub fn list(lake: &Lake, table: &v1::Table, window: Option<TimeWindow>) -> FileStream {
    let lake = lake.clone();
    let uri = table.uri.clone();
    let name = table.name.clone();
    let snapshot_version = table.snapshot_version;
    crate::stream::try_flatten_future(async move {
        let uri = uri.ok_or_else(|| {
            Error::Invalid(
                "a table record has no storage path; run `pqbench get table` first".into(),
            )
        })?;
        // The files are the snapshot's own active set; the reader walks the
        // snapshot and never builds the commit record.
        let request = crate::table::LoadRequest::new(uri, snapshot_version);
        let files = crate::table::stream_active_files(&lake, &request)
            .await
            .map_err(Error::Table)?;
        Ok(files.map_err(Error::Table).try_filter_map(move |file| {
            let record = if window.is_some_and(|window| !window.contains(file.modification_time)) {
                None
            } else {
                let mut file = file;
                file.name = v1::name::table_file_name(&name, &file.path);
                Some(file)
            };
            std::future::ready(Ok(record))
        }))
    })
    .boxed()
}
