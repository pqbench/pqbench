//! Synchronous Unix filters: `values`, `parents`, `map`, and `drive`.
//!
//! Commands that read no network run directly on standard input's lines and
//! standard output's buffer, with no Tokio streams or tasks.

use std::io::{self, BufRead, BufReader};

use pqbench::v1::Resource;
use serde_json::Value;

use crate::emit::Emitter;
use crate::stdin::is_stream;
use crate::CliError;

/// Standard input's NDJSON values, failing immediately when stdin is not a
/// stream. A blank line says nothing and is skipped.
pub(crate) fn values(
    command: &'static str,
) -> Result<impl Iterator<Item = Result<Value, CliError>>, CliError> {
    if !is_stream() {
        return Err(format!("{command} reads NDJSON records on standard input").into());
    }
    Ok(BufReader::new(io::stdin())
        .lines()
        .filter_map(move |line| match line {
            Ok(line) if line.trim().is_empty() => None,
            Ok(line) => Some(
                serde_json::from_str::<Value>(&line)
                    .map_err(|error| format!("{command} reads NDJSON records: {error}").into()),
            ),
            Err(error) => Some(Err(error.into())),
        }))
}

/// Read `M` records from standard input, failing immediately when stdin is not
/// a stream.
pub(crate) fn parents<M: Resource>(
    command: &'static str,
) -> Result<impl Iterator<Item = Result<M, CliError>>, CliError> {
    if !is_stream() {
        return Err(format!("{command} reads {} records on standard input", M::NOUN).into());
    }
    Ok(BufReader::new(io::stdin())
        .lines()
        .filter_map(move |line| match line {
            Ok(line) if line.trim().is_empty() => None,
            Ok(line) => Some(record(command, &line)),
            Err(error) => Some(Err(error.into())),
        }))
}

/// One NDJSON line, read as the record `M` it spells.
fn record<M: Resource>(command: &str, line: &str) -> Result<M, CliError> {
    let value: Value = serde_json::from_str(line)
        .map_err(|error| format!("{command} reads NDJSON records: {error}"))?;
    Ok(M::from_json(value)?)
}

/// `map` over parent records: one output record per input record, naming any
/// failure under the parent it came from.
pub(crate) fn map<A, B, E, F>(
    inputs: impl Iterator<Item = Result<A, CliError>>,
    mut transform: F,
) -> impl Iterator<Item = Result<B, CliError>>
where
    A: Resource,
    E: Into<CliError>,
    F: FnMut(A) -> Result<B, E>,
{
    inputs.map(move |parent| {
        let parent = parent?;
        let reference = parent.name().to_owned();
        transform(parent).map_err(|cause| crate::error::context(&reference, cause))
    })
}

/// Write every record to standard output, report per-record errors on standard
/// error, and fail at the end when any record was dropped.
pub(crate) fn drive<B: serde::Serialize>(
    rows: impl Iterator<Item = Result<B, CliError>>,
) -> Result<(), CliError> {
    let mut emit = Emitter::open();
    let mut dropped = 0;
    for row in rows {
        match row {
            Ok(row) => {
                if emit.write(&row)?.is_break() {
                    break;
                }
            }
            Err(error) => {
                crate::error::report(&error);
                dropped += 1;
            }
        }
    }
    emit.finish()?;
    crate::error::fail_when_dropped(dropped)
}
