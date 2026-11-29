//! `pqbench`: the command-line frontend.

use std::process::ExitCode;

use clap::{Parser, Subcommand};

mod bench;
mod bytemass;
mod catalog;
mod compression;
mod config;
mod diff;
mod document;
mod emit;
mod error;
mod file;
mod format;
mod get;
mod help;
mod leases;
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
/// The entry point defaults `AWS_EC2_METADATA_DISABLED` before it starts the
/// runtime (see `main.rs`); a caller that runs this itself must do the same.
pub async fn run() -> ExitCode {
    let cli = Cli::parse();
    match dispatch(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            if e.downcast_ref::<error::Partial>().is_none() {
                eprintln!("error: {}", error::error_chain(e.as_ref()));
            }
            ExitCode::FAILURE
        }
    }
}

/// Resolve the shared configuration and context once, then run the command.
async fn dispatch(cli: Cli) -> Result<(), CliError> {
    let config = config::resolve(
        cli.command.name(),
        &cli.config,
        cli.command.requires_endpoint(),
    )?;
    let workspace = pqbench::Workspace::new(config)?;
    let lake = pqbench::Lake::new(&workspace);
    // The lease cache shares the workspace: one catalog identity, one minted
    // bearer. Catalog levels take the workspace itself.
    let leases = leases::Leases::new(workspace.clone());
    run_command(&cli.command, &workspace, &lake, &leases).await
}

/// Run one command: the levels that read only local bytes or standard input
/// need no workspace, so they are their own group.
async fn run_command(
    command: &Command,
    workspace: &pqbench::Workspace,
    lake: &pqbench::Lake,
    leases: &leases::Leases,
) -> Result<(), CliError> {
    match command {
        Command::Diff(args) => diff::run(lake, args).await,
        Command::Lz(args) => lz::run(args).await,
        Command::Compression(args) => compression::run(args).await,
        Command::Bytemass(args) => bytemass::run(lake, leases, args).await,
        Command::Format(args) => format::run(args).await,
        Command::TableFile(args) => table_file::run(args).await,
        Command::Sample(args) => sample::run(args).await,
        Command::Profile(args) => profile::run(args).await,
        Command::Summarize(args) => summarize::run(args).await,
        Command::Skill(args) => skill::run(args),
        catalog => run_catalog(catalog, workspace, lake, leases).await,
    }
}

/// Run a command that reads the catalog or the endpoint.
async fn run_catalog(
    command: &Command,
    workspace: &pqbench::Workspace,
    lake: &pqbench::Lake,
    leases: &leases::Leases,
) -> Result<(), CliError> {
    match command {
        Command::Get(args) => get::run(workspace, lake, leases, args).await,
        Command::Download(args) => file::download::run(lake, leases, args).await,
        Command::List(args) => list::run(workspace, lake, leases, args).await,
        Command::Setup(args) => setup::run(workspace, args).await,
        Command::Proxy(args) => proxy::run(workspace, args).await,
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
