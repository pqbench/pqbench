//! `get catalog`: one catalog's record.

use pqbench::stream::{ParStreamExt, ParTryStreamExt};
use pqbench::v1;

use super::NameArgs;
use crate::source::parents;
use crate::CliError;

pub(crate) async fn run(workspace: &pqbench::Workspace, args: &NameArgs) -> Result<(), CliError> {
    parents::<v1::Catalog>("get catalog")?
        .par_try_map(args.fan_out, |catalog| async move {
            let reference = catalog.name.clone();
            pqbench::catalog::get::get(workspace, &catalog)
                .await
                .map_err(|cause| crate::error::context(reference, cause))
        })
        .pipe(crate::emit::ndjson)
        .await
}
