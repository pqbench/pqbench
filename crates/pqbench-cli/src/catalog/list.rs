//! `list catalogs`: the catalogs at the endpoint, one `Catalog` line each.

use clap::Args;
use futures_util::TryStreamExt;
use pqbench::stream::ParStreamExt;

use crate::config::ProfileSettings;
use crate::CliError;

/// Arguments for `list catalogs`.
#[derive(Args)]
pub(crate) struct ListArgs {}

/// List the catalogs at the endpoint: the walk's root, which needs no parent.
///
/// The metastore is a singleton, so there is no stream to shape this: it reads
/// nothing and writes the catalogs the endpoint serves, filtered by any
/// `catalogs` (or qualified `schemas`) scope in `~/.pqbenchrc`.
pub(crate) async fn run(
    workspace: &pqbench::Workspace,
    _args: &ListArgs,
    settings: &ProfileSettings,
) -> Result<(), CliError> {
    let settings = settings.clone();
    pqbench::catalog::list::list(workspace)
        .err_into::<CliError>()
        .try_filter(move |catalog| {
            let keep = settings.matches_catalog(&catalog.name);
            std::future::ready(keep)
        })
        .pipe(crate::emit::ndjson)
        .await
}
