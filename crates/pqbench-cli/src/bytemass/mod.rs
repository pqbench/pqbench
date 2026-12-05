//! `list columns`: read a Parquet footer and emit per-column byte masses.

use clap::Args;
use futures_util::stream;
use pqbench::stream::{try_flatten_future, ParStreamExt, ParTryStreamExt};
use pqbench::v1;

use crate::source::parents;
use crate::CliError;

/// Arguments for `list columns`.
#[derive(Args)]
pub(crate) struct BytemassArgs {
    /// files in flight at once
    #[arg(long, default_value_t = 128)]
    fan_out: usize,
    /// read each footer from this file instead of the blob, keeping the
    /// record's name
    #[arg(long, value_name = "PATH")]
    local: Option<std::path::PathBuf>,
}

/// List each table file's columns as its record arrives.
pub(crate) async fn run(
    lake: &pqbench::Lake,
    workspace: &pqbench::Workspace,
    args: &BytemassArgs,
) -> Result<(), CliError> {
    let local = args.local.as_deref();
    parents::<v1::TableFile>("list columns")?
        .par_try_flat_map(args.fan_out, move |file| {
            try_flatten_future(async move {
                let measured = measure_table_file(lake, workspace, &file, local).await?;
                Ok(stream::iter(
                    rows(measured.blob, measured.columns).into_iter().map(Ok),
                ))
            })
        })
        .pipe(crate::emit::ndjson)
        .await
}

/// One output record: a file's blob, then one row per column.
#[derive(serde::Serialize)]
#[serde(untagged)]
enum Out {
    Blob(v1::Blob),
    Column(Box<v1::Column>),
}

/// The records one measured file writes, in order.
fn rows(blob: v1::Blob, columns: Vec<v1::Column>) -> Vec<Out> {
    let mut rows = Vec::with_capacity(1 + columns.len());
    rows.push(Out::Blob(blob));
    rows.extend(
        columns
            .into_iter()
            .map(|column| Out::Column(Box::new(column))),
    );
    rows
}

/// Measure the file a table-file record names, with the walk's context on each
/// column (table, sample rate, file size, storage class).
async fn measure_table_file(
    lake: &pqbench::Lake,
    workspace: &pqbench::Workspace,
    file: &v1::TableFile,
    local: Option<&std::path::Path>,
) -> Result<pqbench::bytemass::MeasuredFile, CliError> {
    let name = file
        .blob
        .as_deref()
        .ok_or_else(|| "a table-file record needs a blob to read".to_string())?;
    let table = v1::name::parse_table_file(&file.name)
        .map(|(table, _)| table)
        .ok_or_else(|| "a table-file record needs a catalogs/…/tables/… name".to_string())?;
    if let Some(rate) = file.sample_rate {
        if !(rate > 0.0 && rate <= 1.0) {
            return Err(format!("a table file's sample rate must be in (0, 1], not {rate}").into());
        }
    }
    let env = crate::credentials::resolve_env(workspace, &table).await?;
    let credentials = v1::Credentials::from_env(&env);
    let lake = lake.with_lease(Some(&credentials));
    // With `local`, the footer is read from that file instead of the blob.
    let measured = match local {
        Some(path) => pqbench::bytemass::measure_local(&lake, name, path).await?,
        None => pqbench::bytemass::measure_file(&lake, name).await?,
    };
    let mut blob = measured.blob;
    let mut columns = measured.columns;
    blob.sample_rate = file.sample_rate;
    for column in &mut columns {
        column.table = Some(table.clone());
        column.sample_rate = file.sample_rate;
        column.size_bytes = blob.size_bytes;
        column.storage_class = blob.storage_class.clone();
    }
    Ok(pqbench::bytemass::MeasuredFile { blob, columns })
}
