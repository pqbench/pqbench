//! `list schemas`: the schemas in a catalog, one `Schema` line each.

use clap::Args;
use futures_util::{StreamExt, TryStreamExt};
use pqbench::v1;

use crate::config::ProfileSettings;
use crate::source::{drive, flat_map, parents};
use crate::CliError;

/// Arguments for `list schemas`.
#[derive(Args)]
pub(crate) struct ListArgs {
    /// catalogs in flight at once
    #[arg(long, default_value_t = 64)]
    fan_out: usize,
}

pub(crate) async fn run(
    workspace: &pqbench::Workspace,
    args: &ListArgs,
    settings: &ProfileSettings,
) -> Result<(), CliError> {
    let parents = parents::<v1::Catalog>("list schemas")?;
    let settings = settings.clone();
    let schemas =
        flat_map(
            parents,
            args.fan_out,
            move |catalog: v1::Catalog| async move {
                Ok(pqbench::schema::list::list(workspace, &catalog))
            },
        )
        .try_filter(move |schema| {
            let keep = settings.matches_schema(&schema.name);
            std::future::ready(keep)
        })
        .boxed_local();
    drive(schemas).await
}
