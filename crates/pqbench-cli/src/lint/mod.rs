//! `lint` one local Parquet file, and `list partition-suggestions`.

use std::path::PathBuf;

use clap::{Args, ValueEnum};
use pqbench::lint::Target;

use crate::filter::{drive, parents};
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
}

/// Lint one local Parquet file and emit every verified suggestion.
pub(crate) fn run(args: &LintArgs) -> Result<(), CliError> {
    let reference = args.path.display().to_string();
    let rows = pqbench::lint::lint(
        &args.path,
        args.target.map(Into::into),
        args.blob.as_deref(),
    )
    .map_err(|cause| crate::error::context(&reference, cause))?;
    drive(rows.into_iter().map(Ok))
}

/// Emit each partition's metadata suggestions (`tombstones`, `small-files`,
/// `delete-files`).
pub(crate) fn partition_suggestions() -> Result<(), CliError> {
    let inputs = parents::<pqbench::v1::Partition>("list partition-suggestions")?;
    drive(inputs.flat_map(|partition| {
        match partition {
            Ok(partition) => pqbench::lint::partition_suggestions(&partition)
                .into_iter()
                .map(Ok)
                .collect::<Vec<_>>(),
            Err(error) => vec![Err(error)],
        }
    }))
}
