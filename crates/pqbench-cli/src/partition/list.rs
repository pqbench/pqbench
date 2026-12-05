//! `list partitions`: a table's partitions, one record each.
//!
//! The same command reads a live table's snapshot from Table records on
//! standard input, or the driver's store through `--store` (or
//! `PQB_DRIVER_STORE`). The store mode reads each partition's newest finished
//! version and enriches the record with its processed time and price bounds.

use std::path::PathBuf;

use clap::Args;
use futures_util::stream;
use pqbench::stream::{try_flatten_future, ParStreamExt, ParTryStreamExt};
use pqbench::v1;

use crate::source::parents;
use crate::CliError;

/// Arguments for `list partitions`.
#[derive(Args)]
pub(crate) struct ListArgs {
    /// only the partitions under this catalog, schema, table or partition
    /// when reading the store
    pub parent: Option<String>,
    /// the driver's store (default: PQB_DRIVER_STORE)
    #[arg(long, value_name = "DIR")]
    pub store: Option<PathBuf>,
    /// tables in flight at once
    #[arg(long, default_value_t = 4)]
    pub fan_out: usize,
}

/// List a live table's partitions: `get table | list partitions`.
///
/// Reads Table records on standard input (from `get table`, which names the
/// partition columns a partition's name follows), reads each one's snapshot
/// once, and writes one Partition per partition, sorted by name, when the
/// table is done.
/// A table holds one accumulator per partition while it is read, never its
/// files, so the run holds that plus one log batch per table in flight;
/// `--fan-out` bounds the tables in flight. A table that fails is reported
/// and writes nothing; the others still do.
pub(crate) async fn run_live(
    lake: &pqbench::Lake,
    workspace: &pqbench::Workspace,
    args: &ListArgs,
) -> Result<(), CliError> {
    parents::<v1::Table>("list partitions")?
        .par_try_flat_map(args.fan_out, move |table| {
            try_flatten_future(async move {
                let reference = table.name.clone();
                let env = crate::credentials::resolve_env(workspace, &reference)
                    .await
                    .map_err(|error| crate::error::context(&reference, error))?;
                let credentials = v1::Credentials::from_env(&env);
                let lake = lake.with_lease(Some(&credentials));
                let partitions = pqbench::partition::list::list(&lake, &table)
                    .await
                    .map_err(|error| crate::error::context(&reference, error))?;
                Ok(stream::iter(partitions.into_iter().map(Ok)))
            })
        })
        .pipe(crate::emit::ndjson)
        .await
}

/// Write each stored partition, one record per line.
pub(crate) fn emit_store(store: &std::path::Path, parent: Option<&str>) -> Result<(), CliError> {
    let partitions = pqbench_driver::read_partitions(store, parent)?;
    let _ = crate::emit::write_all(&partitions)?;
    Ok(())
}
