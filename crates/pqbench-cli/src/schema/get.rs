//! `get schema`: one schema's record.

use pqbench::stream::{ParStreamExt, ParTryStreamExt};
use pqbench::v1;

use super::NameArgs;
use crate::source::parents;
use crate::CliError;

pub(crate) async fn run(workspace: &pqbench::Workspace, args: &NameArgs) -> Result<(), CliError> {
    parents::<v1::Schema>("get schema")?
        .par_try_map(args.fan_out, |schema| async move {
            let reference = schema.name.clone();
            pqbench::schema::get::get(workspace, &schema)
                .await
                .map_err(|cause| crate::error::context(reference, cause))
        })
        .pipe(crate::emit::ndjson)
        .await
}
