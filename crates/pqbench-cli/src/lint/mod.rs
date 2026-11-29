//! `list suggestions` and `get suggestion`: the storage a local blob's values
//! do not need.

use std::path::{Path, PathBuf};

use clap::Args;
use futures_util::stream::{self, StreamExt};
use futures_util::TryStreamExt;
use pqbench::v1;
use pqbench::v1::Resource;

use crate::source::{self, drive, Records};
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

/// What `list suggestions` reads on standard input: a table file, or a
/// partition the walk listed (whose metadata alone supports some rules).
enum LintInput {
    File(Box<v1::TableFile>),
    Partition(Box<v1::Partition>),
}

/// Emit each input's potential suggestions as its record arrives.
pub(crate) async fn run(args: &SuggestionsArgs) -> Result<(), CliError> {
    let parents = lint_inputs(&args.paths).await?;
    let local = args.local.as_deref();
    // One file at a time: decoding a sample is CPU-bound, so overlapping files
    // buys nothing and holds more samples in memory.
    let records = parents
        .then(move |input: Result<LintInput, CliError>| async move {
            let suggestions: Result<Vec<v1::Suggestion>, CliError> = match input? {
                LintInput::Partition(partition) => {
                    Ok(pqbench::lint::partition_suggestions(&partition))
                }
                LintInput::File(file) => {
                    let blob = file
                        .blob
                        .as_deref()
                        .ok_or("a table-file record needs a blob to read".to_string())?;
                    let path = read_path(blob, local)?;
                    pqbench::lint::suggestions(&path, &file).map_err(CliError::from)
                }
            };
            suggestions.map(|rows| stream::iter(rows.into_iter().map(Ok::<_, CliError>)))
        })
        .try_flatten()
        .boxed_local();
    drive(records).await
}

/// The inputs to lint: the paths given, or the records on standard input
/// (table files, or partitions the walk listed) when there are none.
async fn lint_inputs(paths: &[PathBuf]) -> Result<Records<'static, LintInput>, CliError> {
    if !paths.is_empty() {
        let records: Vec<Result<LintInput, CliError>> = paths
            .iter()
            .map(|path| path_record(path).map(|file| LintInput::File(Box::new(file))))
            .collect();
        return Ok(stream::iter(records).boxed_local());
    }
    let input = source::read_input(LIST_COMMAND).await?;
    if !input.piped {
        return Err(format!(
            "{LIST_COMMAND} reads table-file or partition records on standard input"
        )
        .into());
    }
    let records = source::records(LIST_COMMAND, input.first, input.lines)
        .map(|record| record.and_then(decode_input))
        .boxed_local();
    Ok(records)
}

/// One input record: a partition when its name is a partition's, a table file
/// otherwise.
fn decode_input(value: serde_json::Value) -> Result<LintInput, CliError> {
    let name = value
        .as_str()
        .or_else(|| value.get("name").and_then(serde_json::Value::as_str))
        .unwrap_or_default();
    if v1::Partition::parse_name(name).is_some() {
        return v1::Partition::from_json(value)
            .map(|partition| LintInput::Partition(Box::new(partition)))
            .map_err(CliError::from);
    }
    v1::TableFile::from_json(value)
        .map(|file| LintInput::File(Box::new(file)))
        .map_err(CliError::from)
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
    let parents = suggestion_inputs().await?;
    let local = args.local.clone();
    let batches = stream::try_unfold((parents, None), move |state| {
        next_batch(state, local.clone())
    });
    let records = batches
        .map(
            |batch: Result<(Option<PathBuf>, Vec<v1::Suggestion>), CliError>| async move {
                let (path, batch) = batch?;
                let verified = match path {
                    // A partition's metadata alone supports its rules: it was
                    // measured when `list suggestions` emitted it.
                    None => batch,
                    Some(path) => {
                        let reference = batch
                            .first()
                            .map(|candidate| candidate.name.clone())
                            .unwrap_or_default();
                        pqbench::lint::verify_all(&path, &batch)
                            .map_err(|cause| crate::error::context(&reference, cause))?
                    }
                };
                Ok::<_, CliError>(stream::iter(verified.into_iter().map(Ok)))
            },
        )
        .buffered(1)
        .try_flatten()
        .boxed_local();
    drive(records).await
}

/// A record a batch held back: one whose path is the next batch's, or one that
/// failed before a path was known.
type Pending = Option<Result<v1::Suggestion, CliError>>;

/// One batch's stream state: the parents still to read, and the record the
/// previous batch held back.
type BatchState = (Records<'static, v1::Suggestion>, Pending);

/// The next batch: the path its candidates share, and the candidates.
async fn next_batch(
    (mut parents, mut pending): BatchState,
    local: Option<PathBuf>,
) -> Result<Option<((Option<PathBuf>, Vec<v1::Suggestion>), BatchState)>, CliError> {
    let Some(first) = next_suggestion(&mut parents, &mut pending).await? else {
        return Ok(None);
    };
    let path = candidate_path(&first, local.as_deref())?;
    let rest = same_path_batch(
        &mut parents,
        path.as_deref(),
        local.as_deref(),
        &mut pending,
    );
    let mut batch = vec![first];
    batch.extend(rest.await);
    Ok(Some(((path, batch), (parents, pending))))
}

/// The next suggestion: the one the previous batch held back, else the next
/// parent record.
async fn next_suggestion(
    parents: &mut Records<'static, v1::Suggestion>,
    pending: &mut Pending,
) -> Result<Option<v1::Suggestion>, CliError> {
    match pending.take() {
        Some(record) => record.map(Some),
        None => match parents.next().await {
            Some(record) => record.map(Some),
            None => Ok(None),
        },
    }
}

/// Every later candidate that resolves to `path`. The first one that does not
/// is held back for the next batch, so one bad candidate does not end the
/// stream.
async fn same_path_batch(
    parents: &mut Records<'static, v1::Suggestion>,
    path: Option<&Path>,
    local: Option<&Path>,
    pending: &mut Pending,
) -> Vec<v1::Suggestion> {
    let mut batch = Vec::new();
    loop {
        let next = match parents.next().await {
            Some(record) => record,
            None => return batch,
        };
        let candidate = match next {
            Ok(candidate) => candidate,
            Err(error) => {
                *pending = Some(Err(error));
                return batch;
            }
        };
        match candidate_path(&candidate, local) {
            Ok(next_path) if next_path.as_deref() == path => batch.push(candidate),
            Ok(_) => {
                *pending = Some(Ok(candidate));
                return batch;
            }
            Err(error) => {
                *pending = Some(Err(error));
                return batch;
            }
        }
    }
}

/// The suggestions to verify: the records on standard input. A partition
/// suggestion's name is not a blob's, so it is decoded before the file rules
/// see it, and passed through untouched.
async fn suggestion_inputs() -> Result<Records<'static, v1::Suggestion>, CliError> {
    let input = source::read_input(GET_COMMAND).await?;
    if !input.piped {
        return Err(format!("{GET_COMMAND} reads suggestion records on standard input").into());
    }
    Ok(source::records(GET_COMMAND, input.first, input.lines)
        .map(|record| record.and_then(decode_suggestion))
        .boxed_local())
}

/// One suggestion: a partition rule's name is its partition's, not a blob's.
fn decode_suggestion(value: serde_json::Value) -> Result<v1::Suggestion, CliError> {
    if let Some(name) = value.as_str() {
        if partition_suggestion_name(name) {
            return Ok(v1::Suggestion {
                name: name.to_string(),
                ..v1::Suggestion::default()
            });
        }
    } else if value
        .get("name")
        .and_then(serde_json::Value::as_str)
        .is_some_and(partition_suggestion_name)
    {
        return serde_json::from_value(value).map_err(CliError::from);
    }
    v1::Suggestion::from_json(value).map_err(CliError::from)
}

fn partition_suggestion_name(name: &str) -> bool {
    name.rsplit_once("/suggestions/")
        .is_some_and(|(partition, _)| v1::Partition::parse_name(partition).is_some())
}

/// The path a suggestion's file is read from; `None` for a suggestion about a
/// partition rather than a column, which is measured from metadata alone.
fn candidate_path(
    candidate: &v1::Suggestion,
    local: Option<&Path>,
) -> Result<Option<PathBuf>, CliError> {
    if partition_level(candidate) {
        return Ok(None);
    }
    let (service, locator, _, _) = v1::Suggestion::parse_name(&candidate.name)
        .ok_or_else(|| format!("not a suggestion name: {}", candidate.name))?;
    let blob = v1::name::blob(&service, &locator);
    read_path(&blob, local).map(Some)
}

/// Whether a suggestion is about a partition rather than one column: the
/// partition rules carry the partition they name.
fn partition_level(suggestion: &v1::Suggestion) -> bool {
    suggestion.partition.is_some() || partition_suggestion_name(&suggestion.name)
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
