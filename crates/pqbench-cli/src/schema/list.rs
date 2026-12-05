//! `list schemas`: the schemas in a catalog, one `Schema` line each.

use clap::Args;
use futures_util::TryStreamExt;
use pqbench::stream::{ParStreamExt, ParTryStreamExt};
use pqbench::v1;

use crate::config::ProfileSettings;
use crate::source::parents;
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
    let settings = settings.clone();
    parents::<v1::Catalog>("list schemas")?
        .par_try_flat_map(args.fan_out, |catalog| {
            let reference = catalog.name.clone();
            pqbench::schema::list::list(workspace, &catalog)
                .map_err(move |error| crate::error::context(&reference, error))
        })
        .try_filter(move |schema| {
            let keep = settings.matches_schema(&schema.name);
            std::future::ready(keep)
        })
        .pipe(crate::emit::ndjson)
        .await
}
