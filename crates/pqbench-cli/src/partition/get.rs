//! `get partition`: one partition's newest stored results.

use std::io::Write;
use std::path::PathBuf;

use clap::Args;

use crate::CliError;

/// Arguments for `get partition`.
#[derive(Args)]
pub(crate) struct GetArgs {
    /// a partition name (`catalogs/…/partitions/…`)
    name: String,
    /// the driver's store (default: PQB_DRIVER_STORE)
    #[arg(long, value_name = "DIR")]
    store: Option<PathBuf>,
}

/// Read the partition's newest version: its price, each suggestion, each
/// column mass, then its listing, one record per line.
pub(crate) fn run(args: &GetArgs) -> Result<(), CliError> {
    let store = crate::store::resolve(args.store.clone())?;
    let records = pqbench_driver::read_partition_results(&store, &args.name)?;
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
