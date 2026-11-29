//! `get table`: one table's record, read from its catalog and storage.

use clap::Args;
use pqbench::v1;

use crate::parse;
use crate::source::{drive, map};
use crate::CliError;

/// The default tables in flight for `get table`.
const DEFAULT_FAN_OUT: usize = 8;

/// Arguments for `get table`: the `catalog.schema.table` name and the output
/// flags.
#[derive(Args)]
pub(crate) struct GetArgs {
    /// tables in flight at once (default: 8) [env: PQB_TABLE_FAN_OUT]
    #[arg(long, default_value_t = DEFAULT_FAN_OUT, env = "PQB_TABLE_FAN_OUT")]
    fan_out: usize,
}

pub(crate) async fn run(
    workspace: &pqbench::Workspace,
    lake: &pqbench::Lake,
    leases: &crate::leases::Leases,
    args: &GetArgs,
) -> Result<(), CliError> {
    let parents = parse::parents::<v1::Table>("get table").await?;
    let workspace = workspace.clone();
    let lake = lake.clone();
    drive(map(parents, args.fan_out, move |table: v1::Table| {
        let workspace = workspace.clone();
        let lake = lake.clone();
        async move {
            // The catalog record comes from the workspace; the table's own
            // metadata is read from storage under the lease the cache vends.
            let env = leases.resolve_env(&table.name).await?;
            let credentials = v1::Credentials::from_env(&env);
            let lake = lake.with_lease(Some(&credentials));
            Ok::<_, CliError>(pqbench::table::get::get(&workspace, &lake, &table).await?)
        }
    }))
    .await
}
