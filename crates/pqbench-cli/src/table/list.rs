//! `list tables`: the tables in a schema, one `Table` line each.

use clap::Args;
use futures_util::TryStreamExt;
use pqbench::stream::{ParStreamExt, ParTryStreamExt};
use pqbench::v1;

use crate::source::parents;
use crate::CliError;

/// Arguments for `list tables`.
#[derive(Args)]
pub(crate) struct ListArgs {
    /// schemas in flight at once
    #[arg(long, default_value_t = 64)]
    fan_out: usize,
}

pub(crate) async fn run(workspace: &pqbench::Workspace, args: &ListArgs) -> Result<(), CliError> {
    parents::<v1::Schema>("list tables")?
        .par_try_flat_map(args.fan_out, |schema| {
            let reference = schema.name.clone();
            pqbench::table::list::list(workspace, &schema)
                .map_err(move |error| crate::error::context(&reference, error))
        })
        .pipe(crate::emit::ndjson)
        .await
}
