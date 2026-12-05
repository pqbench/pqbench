//! Synchronous Unix stdin readers: `values` and `parents`.
//!
//! Commands that read no network and format or summarize stdin run directly on
//! standard input's lines, with no Tokio streams or tasks.

use std::io::{self, BufRead, BufReader};

use pqbench::v1::Resource;
use serde_json::Value;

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
            Ok(line) => decode_line(command, line.as_bytes()),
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
    Ok(values(command)?.map(|record| record.and_then(decode_record::<M>)))
}

/// Parse one NDJSON line as a JSON value, skipping blank lines.
pub(crate) fn decode_line(command: &str, line: &[u8]) -> Option<Result<Value, CliError>> {
    if line.iter().all(u8::is_ascii_whitespace) {
        return None;
    }
    Some(
        serde_json::from_slice(line)
            .map_err(|error| format!("{command} reads NDJSON records: {error}").into()),
    )
}

/// Decode a JSON value into resource `M`.
pub(crate) fn decode_record<M: Resource>(value: Value) -> Result<M, CliError> {
    M::from_json(value).map_err(CliError::from)
}
