//! `list partition-versions`: the store's partition versions, one record each.
//!
//! The store is the state: these commands read the result directories under
//! `PQB_DRIVER_STORE` directly, so no catalog or socket is involved.

use std::io::Write;
use std::path::PathBuf;

use clap::Args;
use pqbench_driver::{env_store, read_version_results, read_versions};

use crate::CliError;

/// Arguments for `list partition-versions`.
#[derive(Args)]
pub(crate) struct ListArgs {
    /// only the versions under this catalog, schema, table or partition
    /// (`catalogs/…`); every version without it
    parent: Option<String>,
}

/// Arguments for `get partition-version`.
#[derive(Args)]
pub(crate) struct GetArgs {
    /// a version (`catalogs/…/partitions/…/versions/{etag}`), or a partition
    /// for its newest live version
    name: String,
}

/// The store `PQB_DRIVER_STORE` names.
fn store() -> Result<PathBuf, CliError> {
    env_store().ok_or_else(|| -> CliError {
        "the driver's store is not configured; set PQB_DRIVER_STORE or run `pqbench-driver run --store DIR`"
            .into()
    })
}

/// Read one version's stored results: its price, each suggestion, each column
/// mass, then its listing, one record per line.
pub(crate) async fn get(args: &GetArgs) -> Result<(), CliError> {
    let store = store()?;
    let records = read_version_results(&store, &args.name)?;
    let mut output = std::io::stdout().lock();
    for record in &records {
        match writeln!(output, "{}", record.get()) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => return Ok(()),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// List the store's partition versions: one PartitionVersion per line, in name
/// order, as the result directories hold them now.
pub(crate) async fn run(args: &ListArgs) -> Result<(), CliError> {
    let store = store()?;
    let versions = read_versions(&store, args.parent.as_deref())?;
    let mut output = std::io::stdout().lock();
    for version in &versions {
        let line = serde_json::to_string(version)
            .map_err(|error| format!("cannot write a partition version: {error}"))?;
        match writeln!(output, "{line}") {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => return Ok(()),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}
