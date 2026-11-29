//! `list suggestions`, `get suggestion`, and `list partition-suggestions`.

use std::path::PathBuf;

use clap::Args;
use pqbench::lint::Linter;
use pqbench::v1;

use crate::filter::{drive, map, parents};
use crate::CliError;

/// Arguments for `list suggestions`.
#[derive(Args)]
pub(crate) struct SuggestionsArgs {
    /// local Parquet file to lint
    #[arg(value_name = "PATH")]
    path: PathBuf,
    /// blob name the emitted suggestions carry instead of the local path
    #[arg(long, value_name = "BLOB")]
    blob: Option<String>,
}

/// Arguments for `get suggestion`.
#[derive(Args)]
pub(crate) struct VerifyArgs {
    /// local Parquet file to verify against
    #[arg(value_name = "PATH")]
    path: PathBuf,
}

/// Lint one local Parquet file in memory and emit its potential suggestions.
pub(crate) fn run(args: &SuggestionsArgs) -> Result<(), CliError> {
    let reference = args.path.display().to_string();
    let linter = Linter::open(&args.path, args.blob.as_deref())
        .map_err(|cause| crate::error::context(&reference, cause))?;
    let rows = linter
        .list_suggestions()
        .map_err(|cause| crate::error::context(&reference, cause))?;
    drive(rows.into_iter().map(Ok))
}

/// Verify each potential suggestion on standard input against one in-memory
/// Parquet file.
pub(crate) fn verify(args: &VerifyArgs) -> Result<(), CliError> {
    let inputs = parents::<v1::Suggestion>("get suggestion")?;
    let reference = args.path.display().to_string();
    let linter =
        Linter::open(&args.path, None).map_err(|cause| crate::error::context(&reference, cause))?;
    drive(map(inputs, |candidate| linter.verify(&candidate)))
}

/// Emit each partition's metadata suggestions (`tombstones`, `small-files`,
/// `delete-files`).
pub(crate) fn partition_suggestions() -> Result<(), CliError> {
    let inputs = parents::<v1::Partition>("list partition-suggestions")?;
    drive(inputs.flat_map(|partition| {
        match partition {
            Ok(partition) => pqbench::lint::partition_suggestions(&partition)
                .into_iter()
                .map(Ok)
                .collect::<Vec<_>>(),
            Err(error) => vec![Err(error)],
        }
    }))
}
