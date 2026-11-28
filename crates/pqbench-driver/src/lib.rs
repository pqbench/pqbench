//! The stateless partition runner for pqbench.
//!
//! `pqbench-driver run` writes two plain bash scripts into its store and runs
//! them: `walk.sh` lists the metastore into `partitions.ndjson.zst`, and
//! `process-partition.sh` prices and measures one partition. The runner only
//! bounds concurrency and preserves a failure; the scripts are the work and can
//! be run by hand.
//!
//! There is no daemon, socket, map, state machine, retry, or checkpoint. A
//! partition is done when its directory's `_etag` equals the walk's etag and it
//! has `_last_processed_time`; running its script again is an instant no-op.
//!
//! `pqbench list partition-versions`, `get partition-version`, and
//! `summarize partition-versions` read the same result directories through
//! `PQB_DRIVER_STORE` (the store readers re-exported here); `pqbench-driver
//! list suggestions` prints what the processed partitions measured.

pub use store::{env_store, read_suggestions, read_version_results, read_versions};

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
    /// Walk once, process every partition that changed, and prune stale results
    Run(RunArgs),
    /// List a collection the store holds
    List(ListArgs),
}

#[derive(Args)]
pub(crate) struct ListArgs {
    #[command(subcommand)]
    collection: ListCollection,
}

#[derive(Subcommand)]
enum ListCollection {
    /// List the suggestions the processed partitions measured (`PARENT`, or all)
    Suggestions(SuggestionListArgs),
}

#[derive(Args)]
pub(crate) struct SuggestionListArgs {
    /// only the versions under this catalog, schema, table or partition
    /// (`catalogs/…`); every version without it
    parent: Option<String>,
    /// the driver's store (default: PQB_DRIVER_STORE)
    #[arg(long, env = store::STORE_ENV, value_name = "DIR")]
    store: PathBuf,
}

#[derive(Args)]
pub(crate) struct RunArgs {
    /// the driver's store: its scripts, listing, and result directories
    #[arg(long, env = store::STORE_ENV, value_name = "DIR")]
    pub store: PathBuf,
    /// the daemon socket the worker commands talk to
    #[arg(long, value_name = "PATH")]
    pub daemon_socket: Option<PathBuf>,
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
    /// how many partitions to process at once (default: one per CPU)
    #[arg(long, value_name = "N")]
    pub jobs: Option<usize>,
}

impl RunArgs {
    /// The most scripts run at once.
    pub(crate) fn jobs(&self) -> usize {
        self.jobs
            .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, usize::from))
            .max(1)
    }
}

/// Run the command line: the driver's command, or the error that stopped it.
pub fn run() -> ExitCode {
    let cli = Cli::parse();
    let result = match &cli.command {
        Command::Run(args) => run::run(args),
        Command::List(ListArgs {
            collection: ListCollection::Suggestions(args),
        }) => list_suggestions(args),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pqbench-driver: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Print the suggestions the processed partitions under `parent` measured, one
/// per line, largest saving first.
fn list_suggestions(args: &SuggestionListArgs) -> Result<(), String> {
    let store = store::absolute(&args.store);
    for suggestion in read_suggestions(&store, args.parent.as_deref())? {
        let line = serde_json::to_string(&suggestion)
            .map_err(|error| format!("cannot write a suggestion: {error}"))?;
        println!("{line}");
    }
    Ok(())
}
