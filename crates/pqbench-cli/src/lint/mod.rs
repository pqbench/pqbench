//! `list suggestions` and `get suggestion`: the storage a local blob's values
//! do not need.

use std::path::{Path, PathBuf};

use clap::Args;
use futures_util::stream::{self, StreamExt};
use futures_util::TryStreamExt;
use pqbench::v1;

use crate::parse;
use crate::source::{drive, flat_map, Records};
use crate::table_file;
use crate::CliError;

const LIST_COMMAND: &str = "list suggestions";
const GET_COMMAND: &str = "get suggestion";

/// Arguments for `list suggestions`.
#[derive(Args)]
pub(crate) struct SuggestionsArgs {
    /// local parquet files to lint, when there is no table-file stream to
    /// read; each path becomes the table-file record a `table-file` stage
    /// would name
    #[arg(value_name = "PATH")]
    paths: Vec<PathBuf>,
    /// read each file from this path instead of the blob, keeping the
    /// record's name
    #[arg(long, value_name = "PATH")]
    local: Option<PathBuf>,
}

/// Arguments for `get suggestion`.
#[derive(Args)]
pub(crate) struct VerifyArgs {
    /// read the file from this path instead of the blob, keeping the
    /// record's name
    #[arg(long, value_name = "PATH")]
    local: Option<PathBuf>,
}

/// Emit each table file's potential suggestions as its record arrives.
pub(crate) async fn run(args: &SuggestionsArgs) -> Result<(), CliError> {
    let parents = table_files(&args.paths).await?;
    let local = args.local.as_deref();
    // One file at a time: decoding a sample is CPU-bound, so overlapping files
    // buys nothing and holds more samples in memory.
    let records = flat_map(parents, 1, move |file: v1::TableFile| async move {
        let blob = file
            .blob
            .as_deref()
            .ok_or("a table-file record needs a blob to read")?;
        let path = read_path(blob, local)?;
        let suggestions = pqbench::lint::suggestions(&path, &file)?;
        Ok(stream::iter(suggestions.into_iter().map(Ok::<_, CliError>)))
    });
    drive(records).await
}

/// The table files to lint: the paths given, or the records on standard input
/// when there are none.
async fn table_files(paths: &[PathBuf]) -> Result<Records<'static, v1::TableFile>, CliError> {
    if paths.is_empty() {
        return parse::parents::<v1::TableFile>(LIST_COMMAND).await;
    }
    let records: Vec<Result<v1::TableFile, CliError>> =
        paths.iter().map(|path| path_record(path)).collect();
    Ok(stream::iter(records).boxed_local())
}

/// A local path as the record `pqbench table-file` names, with the size the
/// file has now: the same minimal record, so a path lints under the blob name
/// the file's bytes have.
fn path_record(path: &Path) -> Result<v1::TableFile, CliError> {
    let text = path
        .to_str()
        .ok_or_else(|| format!("{} is not a UTF-8 path", path.display()))?;
    let size_bytes = std::fs::metadata(path)
        .map_err(|error| format!("{}: {error}", path.display()))?
        .len();
    Ok(v1::TableFile {
        size_bytes: Some(size_bytes),
        ..table_file::table_file(text)
    })
}

/// Measure each potential suggestion and emit the same record enriched with
/// the control's verdict.
///
/// A pipe carries many candidates for one file. Consecutive candidates that
/// resolve to the same path are verified together, so the file is opened and
/// its sample decoded once per path rather than once per candidate.
pub(crate) async fn verify(args: &VerifyArgs) -> Result<(), CliError> {
    let parents = parse::parents::<v1::Suggestion>(GET_COMMAND).await?;
    let local = args.local.clone();
    let pending: Option<Result<v1::Suggestion, CliError>> = None;
    let batches = stream::try_unfold((parents, pending), move |(mut parents, mut pending)| {
        let local = local.clone();
        async move {
            let first: v1::Suggestion = match pending.take() {
                Some(record) => record,
                None => match parents.next().await {
                    Some(record) => record,
                    None => return Ok::<_, CliError>(None),
                },
            }?;
            let path = candidate_path(&first, local.as_deref())?;
            let mut batch = vec![first];
            loop {
                let next = match parents.next().await {
                    Some(record) => record,
                    None => break,
                };
                let candidate = match next {
                    Ok(candidate) => candidate,
                    Err(error) => {
                        pending = Some(Err(error));
                        break;
                    }
                };
                match candidate_path(&candidate, local.as_deref()) {
                    Ok(next_path) if next_path == path => batch.push(candidate),
                    Ok(_) => {
                        pending = Some(Ok(candidate));
                        break;
                    }
                    Err(error) => {
                        pending = Some(Err(error));
                        break;
                    }
                }
            }
            Ok::<_, CliError>(Some(((path, batch), (parents, pending))))
        }
    });
    let records = batches
        .map(
            |batch: Result<(PathBuf, Vec<v1::Suggestion>), CliError>| async move {
                let (path, batch) = batch?;
                let reference = batch
                    .first()
                    .map(|candidate| candidate.name.clone())
                    .unwrap_or_default();
                let verified = pqbench::lint::verify_all(&path, &batch)
                    .map_err(|cause| crate::error::context(&reference, cause))?;
                Ok::<_, CliError>(stream::iter(verified.into_iter().map(Ok)))
            },
        )
        .buffered(1)
        .try_flatten()
        .boxed_local();
    drive(records).await
}

/// The path a suggestion's file is read from.
fn candidate_path(candidate: &v1::Suggestion, local: Option<&Path>) -> Result<PathBuf, CliError> {
    let (service, locator, _, _) = v1::Suggestion::parse_name(&candidate.name)
        .ok_or_else(|| format!("not a suggestion name: {}", candidate.name))?;
    let blob = v1::name::blob(&service, &locator);
    read_path(&blob, local)
}

/// The path a blob's data is read from: the local copy when the caller has
/// one, else the file a `file` blob names.
fn read_path(blob: &str, local: Option<&Path>) -> Result<PathBuf, CliError> {
    if let Some(local) = local {
        return Ok(local.to_path_buf());
    }
    let (service, locator) =
        v1::name::parse_blob(blob).ok_or_else(|| format!("not a blob name: {blob}"))?;
    if service != "file" {
        return Err(format!("{blob} is not a local file; give --local with a copy of it").into());
    }
    Ok(PathBuf::from(locator))
}
