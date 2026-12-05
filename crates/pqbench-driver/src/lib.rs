//! The stateless partition runner for pqbench.
//!
//! `pqbench-driver run` writes two plain bash scripts into its store and runs
//! them: `walk.sh` lists the metastore into `partitions.ndjson.zst`, and
//! `process-partition.sh` prices and measures one partition. The runner only
//! bounds concurrency and preserves a failure; the scripts are the work and can
//! be run by hand.
//!
//! There is no socket, map, state machine, retry, or checkpoint. A partition
//! is done when its directory's `_etag` equals the walk's etag and it has
//! `_last_processed_time`; running its script again is an instant no-op. The
//! run is append-only: an older version stays on disk until `pqbench prune`
//! deletes it.
//!
//! `pqbench list partitions`, `get partition`, and `summarize partitions`
//! read the store's newest version per partition through `PQB_DRIVER_STORE`
//! (the readers re-exported here).

pub use run_control::retained_version_count;
pub use store::{absolute, env_store, prune, read_partition_results, read_partitions, STORE_ENV};

mod process;
mod run;
mod run_control;
mod scripts;
mod store;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};

/// The driver's command line.
#[derive(Parser)]
#[command(
    name = "pqbench-driver",
    version,
    about = "Run pqbench over the partitions of a store, with bounded concurrency."
)]
pub(crate) struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Walk once and process every partition that changed
    Run(RunArgs),
}

#[derive(Args)]
pub(crate) struct RunArgs {
    /// the driver's store: its scripts, listing, and result directories
    #[arg(long, env = store::STORE_ENV, value_name = "DIR")]
    pub store: PathBuf,
    /// the pqbench binary the scripts run (default: the one beside this executable)
    #[arg(long, value_name = "BIN")]
    pub pqbench: Option<PathBuf>,
    /// walk the tables these Table records name instead of the metastore (e.g. local tables)
    #[arg(long, value_name = "FILE")]
    pub walk_tables: Option<PathBuf>,
    /// seconds from one walk to the next; without it every run walks
    #[arg(long, value_name = "SECONDS")]
    pub walk_period_seconds: Option<u64>,
    /// the host has little network: copy no file; bytemass reads each sample file's footer in place, and there is no lint
    #[arg(long)]
    pub low_network: bool,
    /// how many partitions to process at once (default: one per physical CPU core)
    #[arg(long, value_name = "N")]
    pub jobs: Option<usize>,
}

impl RunArgs {
    /// The most scripts run at once.
    pub(crate) fn jobs(&self) -> usize {
        self.jobs
            .unwrap_or_else(|| {
                let physical = process::physical_cores().len();
                if physical > 0 {
                    physical
                } else {
                    std::thread::available_parallelism().map_or(1, usize::from)
                }
            })
            .max(1)
    }
}

/// Run the command line: the driver's command, or the error that stopped it.
pub fn run() -> ExitCode {
    let cli = Cli::parse();
    let result = match &cli.command {
        Command::Run(args) => run::run(args),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pqbench-driver: {error}");
            ExitCode::FAILURE
        }
    }
}
