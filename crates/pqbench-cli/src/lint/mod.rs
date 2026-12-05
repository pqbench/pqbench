//! lint one local Parquet file.

use std::path::PathBuf;

use clap::{Args, ValueEnum};
use pqbench::lint::Target;

use crate::config::ProfileSettings;
use crate::filter::drive;
use crate::CliError;

/// The engine `lint` emits settings for.
#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum CliTarget {
    /// Apache Spark (parquet-mr)
    Spark,
    /// Delta Lake (Photon or Spark)
    Delta,
    /// Apache Iceberg
    Iceberg,
    /// Arrow C++ (pyarrow)
    Pyarrow,
    /// Arrow Rust (parquet-rs)
    #[value(name = "parquet-rs")]
    ParquetRs,
    /// DuckDB
    Duckdb,
}

impl From<CliTarget> for Target {
    fn from(target: CliTarget) -> Self {
        match target {
            CliTarget::Spark => Self::Spark,
            CliTarget::Delta => Self::Delta,
            CliTarget::Iceberg => Self::Iceberg,
            CliTarget::Pyarrow => Self::Pyarrow,
            CliTarget::ParquetRs => Self::ParquetRs,
            CliTarget::Duckdb => Self::Duckdb,
        }
    }
}

/// Arguments for `lint`.
#[derive(Args)]
pub(crate) struct LintArgs {
    /// Local Parquet file to lint
    #[arg(value_name = "PATH")]
    path: PathBuf,
    /// Configuration surface to emit settings for [default: inferred from footer writer]
    #[arg(long, value_enum, value_name = "TARGET")]
    target: Option<CliTarget>,
    /// Blob name the emitted suggestions carry instead of the local path
    #[arg(long, value_name = "BLOB")]
    blob: Option<String>,
    /// Minimum byte threshold for noise-floor labeling and large-file column
    /// skipping [env: PQB_NOISE_FLOOR_BYTES, default: noise-floor-bytes in ~/.pqbenchrc or 65536]
    #[arg(long, env = "PQB_NOISE_FLOOR_BYTES", value_name = "BYTES")]
    noise_floor_bytes: Option<u64>,
}

/// Lint one local Parquet file and emit every verified suggestion.
pub(crate) fn run(args: &LintArgs, settings: &ProfileSettings) -> Result<(), CliError> {
    let reference = args.path.display().to_string();
    let options = pqbench::lint::Options {
        target: args.target.map(Into::into),
        noise_floor_bytes: args
            .noise_floor_bytes
            .unwrap_or_else(|| settings.noise_floor_bytes()),
    };
    let rows = pqbench::lint::lint_configured(&args.path, args.blob.as_deref(), options)
        .map_err(|cause| crate::error::context(&reference, cause))?;
    drive(rows.into_iter().map(Ok))
}
