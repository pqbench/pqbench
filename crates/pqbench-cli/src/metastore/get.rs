//! `get metastore`: the endpoint's metastore record.

use futures_util::stream;
use pqbench::stream::ParStreamExt;

use crate::CliError;

pub(crate) async fn run(workspace: &pqbench::Workspace) -> Result<(), CliError> {
    let metastore = pqbench::metastore::get::get(workspace).await?;
    stream::iter([Ok(metastore)])
        .pipe(crate::emit::ndjson)
        .await
}
