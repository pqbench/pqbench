//! `pqbench`: the command-line frontend.

use std::process::ExitCode;

use clap::{Parser, Subcommand};

mod bench;
mod bytemass;
mod catalog;
mod compression;
mod config;
mod credentials;
mod emit;
mod error;
mod file;
mod filter;
mod format;
mod get;
mod help;
mod lint;
mod list;
mod lz;
mod metastore;
mod partition;
mod proxy;
mod prune;
mod render;
mod sample;
mod schema;
mod skill;
mod source;
mod stdin;
mod store;
mod summarize;
mod table;
mod table_file;
mod time;

/// The CLI's single error channel: any error from the io, parquet, or codec
/// layers, converted via `?`.
pub(crate) type CliError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Parser)]
#[command(
    name = "pqbench",
    about = help::ROOT_ABOUT,
    long_about = help::ROOT_LONG_ABOUT,
    after_help = help::ROOT_AFTER,
    after_long_help = help::ROOT_AFTER
)]
pub struct Cli {
    /// The configuration every command shares (flags, with a `PQB_*` fallback).
    #[command(flatten)]
    config: config::ConfigArgs,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    #[command(
        about = help::LZ_ABOUT,
        long_about = help::LZ_LONG_ABOUT,
        after_help = help::LZ_AFTER,
        after_long_help = help::LZ_AFTER
    )]
    Lz(bench::BenchArgs),
    #[command(
        about = help::COMPRESSION_ABOUT,
        long_about = help::COMPRESSION_LONG_ABOUT,
        after_help = help::COMPRESSION_AFTER,
        after_long_help = help::COMPRESSION_AFTER
    )]
    Compression(compression::CompressionArgs),
    #[command(
        about = help::BYTEMASS_ABOUT,
        long_about = help::BYTEMASS_LONG_ABOUT,
        after_help = help::BYTEMASS_AFTER,
        after_long_help = help::BYTEMASS_AFTER
    )]
    Bytemass(bytemass::BytemassArgs),
    #[command(
        about = help::LINT_ABOUT,
        long_about = help::LINT_LONG_ABOUT,
        after_help = help::LINT_AFTER,
        after_long_help = help::LINT_AFTER
    )]
    Lint(lint::LintArgs),
    #[command(
        about = help::GET_ABOUT,
        long_about = help::GET_LONG_ABOUT,
        after_help = help::GET_AFTER,
        after_long_help = help::GET_AFTER
    )]
    Get(get::GetArgs),
    #[command(
        visible_alias = "fmt",
        about = help::FORMAT_ABOUT,
        long_about = help::FORMAT_LONG_ABOUT,
        after_help = help::FORMAT_AFTER,
        after_long_help = help::FORMAT_AFTER
    )]
    Format(format::FormatArgs),
    #[command(about = "Name storage paths as table-file records")]
    TableFile(table_file::TableFileArgs),
    #[command(
        about = help::DOWNLOAD_ABOUT,
        long_about = help::DOWNLOAD_LONG_ABOUT,
        after_help = help::DOWNLOAD_AFTER,
        after_long_help = help::DOWNLOAD_AFTER
    )]
    Download(file::download::DownloadArgs),
    #[command(
        visible_alias = "ls",
        about = help::LIST_ABOUT,
        long_about = help::LIST_LONG_ABOUT,
        after_help = help::LIST_AFTER,
        after_long_help = help::LIST_AFTER
    )]
    List(list::ListArgs),
    #[command(
        about = help::SAMPLE_ABOUT,
        long_about = help::SAMPLE_LONG_ABOUT,
        after_help = help::SAMPLE_AFTER,
        after_long_help = help::SAMPLE_AFTER
    )]
    Sample(sample::SampleArgs),
    #[command(
        about = help::SUMMARIZE_ABOUT,
        long_about = help::SUMMARIZE_LONG_ABOUT,
        after_help = help::SUMMARIZE_AFTER,
        after_long_help = help::SUMMARIZE_AFTER
    )]
    Summarize(summarize::SummarizeArgs),
    #[command(
        about = help::SKILL_ABOUT,
        long_about = help::SKILL_LONG_ABOUT,
        after_help = help::SKILL_AFTER,
        after_long_help = help::SKILL_AFTER
    )]
    Skill(skill::SkillArgs),
    #[command(
        about = help::PROXY_ABOUT,
        long_about = help::PROXY_LONG_ABOUT,
        after_help = help::PROXY_AFTER,
        after_long_help = help::PROXY_AFTER
    )]
    Proxy(proxy::ProxyArgs),
    #[command(
        about = help::PRUNE_ABOUT,
        long_about = help::PRUNE_LONG_ABOUT,
        after_help = help::PRUNE_AFTER,
        after_long_help = help::PRUNE_AFTER
    )]
    Prune(prune::PruneArgs),
}

/// Parse the command line, resolve the shared configuration, and run one
/// command.
///
/// The entry point defaults `AWS_EC2_METADATA_DISABLED` before a runtime starts
/// (see `main.rs`); a caller that runs this itself must do the same.
pub fn run() -> ExitCode {
    let cli = Cli::parse();
    match dispatch(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            if e.downcast_ref::<error::Partial>().is_none() {
                eprintln!("error: {}", error::error_chain(e.as_ref()));
            }
            ExitCode::FAILURE
        }
    }
}

/// Resolve the shared configuration once, then dispatch the command to what it
/// needs: a local filter runs directly, a command that reads a catalog or an
/// object store gets a new current-thread runtime.
fn dispatch(cli: Cli) -> Result<(), CliError> {
    let profile = cli.config.profile.clone();
    let (config, settings) = config::resolve(
        cli.command.name(),
        &cli.config,
        cli.command.requires_endpoint(),
    )?;
    cli.command.run(config, &settings, profile.as_deref())
}

/// Run a command that reads a catalog or an object store: one new
/// current-thread runtime, one workspace and lake, then `task`.
pub(crate) fn run_remote<F, Fut>(config: pqbench::Config, task: F) -> Result<(), CliError>
where
    F: FnOnce(pqbench::Workspace, pqbench::Lake) -> Fut,
    Fut: std::future::Future<Output = Result<(), CliError>>,
{
    run_future(async move {
        let workspace = pqbench::Workspace::new(config)?;
        let lake = pqbench::Lake::new(&workspace);
        task(workspace, lake).await
    })
}

/// Run one command future on a new current-thread runtime.
pub(crate) fn run_future<F: std::future::Future<Output = Result<(), CliError>>>(
    future: F,
) -> Result<(), CliError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(future)
}

impl Command {
    /// Run the command: a local filter runs directly, a remote command gets a
    /// current-thread runtime and a workspace.
    fn run(
        self,
        config: pqbench::Config,
        settings: &config::ProfileSettings,
        profile: Option<&str>,
    ) -> Result<(), CliError> {
        match self {
            Command::Lz(args) => lz::run(&args),
            Command::Compression(args) => compression::run(&args),
            Command::Lint(args) => lint::run(&args, settings),
            Command::TableFile(args) => table_file::run(&args),
            Command::Sample(args) => sample::run(&args),
            Command::Skill(args) => skill::run(&args),
            Command::Summarize(args) => summarize::run(&args),
            Command::Format(args) => format::run(&args),
            Command::List(args) => list::run(config, &args, settings),
            Command::Get(args) => get::run(config, &args),
            Command::Prune(args) => prune::run(&args, profile),
            command => command.run_network(config),
        }
    }

    /// Run a command that always reads a catalog or an object store.
    fn run_network(self, config: pqbench::Config) -> Result<(), CliError> {
        match self {
            Command::Bytemass(args) => run_remote(config, |workspace, lake| async move {
                bytemass::run(&lake, &workspace, &args).await
            }),
            Command::Download(args) => run_remote(config, |workspace, lake| async move {
                file::download::run(&lake, &workspace, &args).await
            }),
            Command::Proxy(args) if args.daemon => proxy::spawn_daemon(),
            Command::Proxy(args) => run_remote(config, |workspace, _| async move {
                proxy::run(&workspace, &args).await
            }),
            _ => unreachable!("a local command does not reach the network path"),
        }
    }

    /// The command's name, used in configuration errors. The four resource
    /// verbs name the resource they read (`get table`), so they answer for
    /// themselves; every other subcommand's name is fixed.
    fn name(&self) -> &'static str {
        match self {
            Command::Get(args) => args.name(),
            Command::List(args) => args.name(),
            Command::Sample(args) => args.name(),
            Command::Summarize(args) => args.name(),
            fixed => fixed.fixed_name(),
        }
    }

    /// The name of a subcommand whose name does not follow its arguments; the
    /// resource verbs above never reach it.
    fn fixed_name(&self) -> &'static str {
        match self {
            Command::Lz(_) => "lz",
            Command::Compression(_) => "compression",
            Command::Bytemass(_) => "bytemass",
            Command::Lint(_) => "lint",
            Command::Format(_) => "format",
            Command::TableFile(_) => "table-file",
            Command::Download(_) => "download",
            Command::Skill(_) => "skill",
            Command::Proxy(_) => "proxy",
            Command::Prune(_) => "prune",
            _ => unreachable!("the resource verbs name themselves"),
        }
    }

    /// Whether the command needs `PQB_ENDPOINT`. The catalog levels read a
    /// catalog; a storage-only command (`list files`, `bytemass`, …) does not.
    fn requires_endpoint(&self) -> bool {
        match self {
            Command::Get(args) => args.requires_endpoint(),
            Command::List(args) => args.requires_endpoint(),
            // The proxy forwards to the endpoint the configuration names.
            Command::Proxy(_) => true,
            _ => false,
        }
    }
}
