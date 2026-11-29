//! `diff`: compare two bytemass streams.

use std::path::Path;

use crate::document::{self, Input, Record};
use crate::emit::Emitter;
use crate::CliError;
use clap::Args;
use futures_util::TryStreamExt;
use pqbench::{bytemass, diff, v1};

/// Compare compressed column bytes from Parquet files or bytemass streams.
#[derive(Args)]
pub(crate) struct DiffArgs {
    left: String,
    right: String,
    /// Roll up dotted physical column paths to N components (positive).
    #[arg(long)]
    depth: Option<usize>,
}

pub(crate) async fn run(lake: &pqbench::Lake, args: &DiffArgs) -> Result<(), CliError> {
    if args.left == "-" && args.right == "-" {
        return Err("only one diff input may be stdin".into());
    }
    let left = read(lake, &args.left).await?;
    let right = read(lake, &args.right).await?;
    let deltas = diff::compare(&left, &right, args.depth)?;
    let mut emit = Emitter::open();
    for delta in &deltas {
        if emit.write(delta).await?.is_break() {
            break;
        }
    }
    emit.finish().await
}

async fn read(lake: &pqbench::Lake, input: &str) -> Result<Vec<v1::Column>, CliError> {
    let source = if input == "-" {
        Input::Stdin
    } else {
        Input::File(Path::new(input))
    };
    if let Input::File(path) = source {
        if !document::is_document(path).await {
            let blob = v1::name::blob_name(input);
            return Ok(bytemass::list_columns(lake, &blob).await?);
        }
    }
    let columns = document::records(source)
        .await?
        .try_fold(Vec::new(), |mut columns, record| async move {
            match record {
                Record::Column(column) => columns.push(*column),
                Record::Blob => {}
                _ => return Err("diff requires a column stream or a Parquet file".into()),
            }
            Ok(columns)
        })
        .await?;
    Ok(columns)
}
