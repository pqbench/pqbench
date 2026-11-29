//! `prune`: delete the store's superseded partition versions.

use std::io::Write;
use std::path::PathBuf;

use clap::Args;

use crate::CliError;

/// Arguments for `prune`.
#[derive(Args)]
pub(crate) struct PruneArgs {
    /// the driver's store (default: PQB_DRIVER_STORE)
    #[arg(long, value_name = "DIR")]
    pub store: Option<PathBuf>,
    /// print the paths instead of deleting them
    #[arg(long)]
    pub dry_run: bool,
}

/// Delete the versions beyond the run-control file's `retained-version-count`.
pub(crate) fn run(args: &PruneArgs, profile: Option<&str>) -> Result<(), CliError> {
    let store = crate::store::resolve(args.store.clone())?;
    let retained_version_count = pqbench_driver::retained_version_count(profile)?;
    let removed = pqbench_driver::prune(&store, retained_version_count, args.dry_run)?;
    if args.dry_run {
        print_removed(&removed)?;
    }
    Ok(())
}

fn print_removed(removed: &[PathBuf]) -> Result<(), CliError> {
    let mut output = std::io::stdout().lock();
    for path in removed {
        match writeln!(output, "{}", path.display()) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => return Ok(()),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}
