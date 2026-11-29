//! `pqbench`: the command-line frontend.

use std::process::ExitCode;

use clap::{Parser, Subcommand};

mod bench;
mod bytemass;
mod catalog;
mod compression;
mod config;
mod credentials;
mod diff;
mod document;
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
mod measure;
mod metastore;
mod parse;
mod partition;
mod profile;
mod proxy;
mod render;
mod rows;
mod sample;
mod schema;
mod setup;
mod skill;
mod source;
mod stdin;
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
    Diff(diff::DiffArgs),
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
        about = help::PROFILE_ABOUT,
        long_about = help::PROFILE_LONG_ABOUT,
        after_help = help::PROFILE_AFTER,
        after_long_help = help::PROFILE_AFTER
    )]
    Profile(profile::ProfileArgs),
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
        about = help::SETUP_ABOUT,
        long_about = help::SETUP_LONG_ABOUT,
        after_help = help::SETUP_AFTER,
        after_long_help = help::SETUP_AFTER
    )]
    Setup(setup::SetupArgs),
    #[command(
        about = help::PROXY_ABOUT,
        long_about = help::PROXY_LONG_ABOUT,
        after_help = help::PROXY_AFTER,
        after_long_help = help::PROXY_AFTER
    )]
    Proxy(proxy::ProxyArgs),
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

/// Resolve the shared configuration once, then run the command on the runtime
/// it needs: a local filter runs directly, a command that reads a catalog or an
/// object store runs on a new current-thread runtime.
fn dispatch(cli: Cli) -> Result<(), CliError> {
    let config = config::resolve(
        cli.command.name(),
        &cli.config,
        cli.command.requires_endpoint(),
    )?;
    if cli.command.local() {
        return run_local(&cli.command);
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run_remote(&cli.command, config))
}

/// Run a command that reads only local bytes or standard input: no runtime, no
/// workspace, no lake.
fn run_local(command: &Command) -> Result<(), CliError> {
    match command {
        Command::Lz(args) => lz::run(args),
        Command::Compression(args) => compression::run(args),
        Command::TableFile(args) => table_file::run(args),
        Command::Sample(args) => sample::run(args),
        Command::Profile(args) => profile::run(args),
        Command::Summarize(args) => summarize::run(args),
        Command::Format(args) => format::run(args),
        Command::Skill(args) => skill::run(args),
        Command::List(args) => list::run_local(args),
        Command::Get(args) => get::run_local(args),
        remote => unreachable!("{} reads a catalog or an object store", remote.name()),
    }
}

/// Run a command that reads a catalog or an object store.
async fn run_remote(command: &Command, config: pqbench::Config) -> Result<(), CliError> {
    let workspace = pqbench::Workspace::new(config)?;
    let lake = pqbench::Lake::new(&workspace);
    match command {
        Command::Diff(args) => diff::run(&lake, args).await,
        Command::Bytemass(args) => bytemass::run(&lake, &workspace, args).await,
        Command::Get(args) => get::run(&workspace, &lake, args).await,
        Command::Download(args) => file::download::run(&lake, &workspace, args).await,
        Command::List(args) => list::run(&workspace, &lake, args).await,
        Command::Setup(args) => setup::run(&workspace, args).await,
        Command::Proxy(args) => proxy::run(&workspace, args).await,
        local => unreachable!("{} reads no catalog", local.name()),
    }
}

impl Command {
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
            Command::Diff(_) => "diff",
            Command::Lz(_) => "lz",
            Command::Compression(_) => "compression",
            Command::Bytemass(_) => "bytemass",
            Command::Format(_) => "format",
            Command::TableFile(_) => "table-file",
            Command::Download(_) => "download",
            Command::Profile(_) => "profile",
            Command::Skill(_) => "skill",
            Command::Setup(_) => "setup",
            Command::Proxy(_) => "proxy",
            _ => unreachable!("the resource verbs name themselves"),
        }
    }

    /// Whether the command reads only local bytes or standard input, so it
    /// needs neither a Tokio runtime nor a workspace.
    fn local(&self) -> bool {
        match self {
            Command::Lz(_)
            | Command::Compression(_)
            | Command::TableFile(_)
            | Command::Sample(_)
            | Command::Profile(_)
            | Command::Summarize(_)
            | Command::Format(_)
            | Command::Skill(_) => true,
            Command::List(args) => args.local(),
            Command::Get(args) => args.local(),
            _ => false,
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
