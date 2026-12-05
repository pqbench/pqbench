//! `get table`: one table's record, read from its catalog and storage.

use clap::Args;
use pqbench::stream::{ParStreamExt, ParTryStreamExt};
use pqbench::v1;

use crate::source::parents;
use crate::CliError;

/// The default tables in flight for `get table`.
const DEFAULT_FAN_OUT: usize = 8;

/// Arguments for `get table`: the `catalog.schema.table` name and the output
/// flags.
#[derive(Args)]
pub(crate) struct GetArgs {
    /// tables in flight at once (default: 8)
    #[arg(long, default_value_t = DEFAULT_FAN_OUT)]
    fan_out: usize,
}

pub(crate) async fn run(
    workspace: &pqbench::Workspace,
    lake: &pqbench::Lake,
    args: &GetArgs,
) -> Result<(), CliError> {
    parents::<v1::Table>("get table")?
        .par_try_map(args.fan_out, |table| async move {
            let reference = table.name.clone();
            let read = async {
                // The catalog record comes from the workspace; the table's own
                // metadata is read from storage under the lease the catalog vends.
                let env = crate::credentials::resolve_env(workspace, &reference).await?;
                let credentials = v1::Credentials::from_env(&env);
                let lake = lake.with_lease(Some(&credentials));
                Ok::<_, CliError>(pqbench::table::get::get(workspace, &lake, &table).await?)
            };
            read.await
                .map_err(|cause| crate::error::context(reference, cause))
        })
        .pipe(crate::emit::ndjson)
        .await
}
