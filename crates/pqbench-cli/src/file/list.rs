//! `list files`: a table's active files.

use clap::Args;
use futures_util::TryStreamExt;
use pqbench::stream::{try_flatten_future, ParStreamExt, ParTryStreamExt};
use pqbench::v1;

use crate::source::parents;
use crate::time::WindowArgs;
use crate::CliError;

/// Arguments for `list files`.
#[derive(Args)]
pub(crate) struct ListArgs {
    /// tables in flight at once
    #[arg(long, default_value_t = 64)]
    fan_out: usize,
    /// read only files the log dates in a window
    #[command(flatten)]
    window: WindowArgs,
}

/// List a table's active files: `get table | list files [--last 1d] | bytemass`.
///
/// Reads Table refs on standard input, resolves each one's snapshot, and writes
/// its active files as they arrive — the files active now, not the ones some
/// commit added. The reader resolves the table's lease itself, so the emitted
/// records carry no credentials and `list columns` reads each one with its own
/// lookup. Tables are walked `--fan-out` at a time and a file is written as it
/// is produced, so the run holds one log batch plus one file per table in
/// flight, however large the tables are.
pub(crate) async fn run(
    lake: &pqbench::Lake,
    workspace: &pqbench::Workspace,
    args: &ListArgs,
) -> Result<(), CliError> {
    let window = args.window.window();
    parents::<v1::Table>("list files")?
        .par_try_flat_map(args.fan_out, move |table| {
            try_flatten_future(async move {
                let reference = table.name.clone();
                let env = crate::credentials::resolve_env(workspace, &reference)
                    .await
                    .map_err(|error| crate::error::context(&reference, error))?;
                let credentials = v1::Credentials::from_env(&env);
                let lake = lake.with_lease(Some(&credentials));
                // Each table's own failures stay attributed to it, mid-walk too.
                Ok(pqbench::file::list::list(&lake, &table, window)
                    .map_err(move |error| crate::error::context(&reference, error)))
            })
        })
        .pipe(crate::emit::ndjson)
        .await
}
