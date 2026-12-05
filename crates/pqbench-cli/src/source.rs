//! The walk's input: the environment's config and the parent-level refs.
//!
//! Every level is a stateless filter: it reads only its parent's records
//! (`list schemas` reads `Catalog` names, one per line) and writes its own. The
//! endpoint, bearer, and dialect come from the resolved configuration —
//! `~/.pqbenchrc`, the environment, then the flags:
//!
//! ```text
//! PQB_ENDPOINT=… PQB_TOKEN=… pqbench list catalogs | pqbench list schemas | …
//! ```
//!
//! `tee` writes each level into the job tree; `get` stages emit the same
//! resource as the `list` they read from, so they enrich a stream in place.
//!
//! A one-record level keeps a sliding window of `fan_out` reads in flight: a
//! parent's slot is freed the moment its read completes, not when the batch it
//! belongs to does, so one slow parent no longer idles the other slots. The
//! records are still written in input order, and at most `fan_out` finished
//! records wait ahead of the head, so a stalled consumer leaves no read running
//! for long. A streaming level multiplexes up to `fan_out` core streams in this
//! task — no task per stream, no channel between them. Either way the sink is
//! the only poller: a consumer blocked on a write stops every read, which is
//! what bounds the run's memory.

use futures_util::stream::{self, LocalBoxStream, Stream, StreamExt};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader};

use pqbench::v1::Resource;

use crate::stdin::is_stream;
use crate::CliError;

/// A command's records: each record, or the failure that replaced it.
pub(crate) type Records<'a, B> = LocalBoxStream<'a, Result<B, CliError>>;

/// Standard input's lines, read as bytes.
///
/// A record is parsed where it lies, in a buffer that is reused, so reading
/// one costs no string of its own.
struct Lines {
    input: BufReader<tokio::io::Stdin>,
    /// The bytes of the line being parsed.
    bytes: Vec<u8>,
}

impl Lines {
    fn new() -> Self {
        Self {
            input: BufReader::new(tokio::io::stdin()),
            bytes: Vec::new(),
        }
    }

    /// The next line, without its newline: `None` at the end of input.
    async fn next(&mut self) -> Result<Option<&mut [u8]>, CliError> {
        self.bytes.clear();
        if self.input.read_until(b'\n', &mut self.bytes).await? == 0 {
            return Ok(None);
        }
        if self.bytes.last() == Some(&b'\n') {
            self.bytes.pop();
        }
        Ok(Some(self.bytes.as_mut_slice()))
    }
}

/// Standard input's NDJSON values, failing immediately when stdin is not a
/// stream.
fn values(
    command: &'static str,
) -> Result<impl Stream<Item = Result<Value, CliError>> + Unpin, CliError> {
    if !is_stream() {
        return Err("standard input is not a stream; pipe records in".into());
    }
    Ok(Box::pin(stream::try_unfold(
        Lines::new(),
        move |mut lines| async move {
            let record = next_record(command, &mut lines).await?;
            Ok(record.map(|record| (record, lines)))
        },
    )))
}

/// Read `M` records from standard input, failing immediately when stdin is not
/// a stream.
pub(crate) fn parents<M: Resource>(command: &'static str) -> Result<Records<'static, M>, CliError> {
    if !is_stream() {
        return Err(format!("{command} reads {} records on standard input", M::NOUN).into());
    }
    Ok(values(command)?
        .map(|record| record.and_then(crate::filter::decode_record::<M>))
        .boxed_local())
}

/// Standard input's next record: the next line that is not blank, or `None`
/// at the end of input.
async fn next_record(command: &'static str, lines: &mut Lines) -> Result<Option<Value>, CliError> {
    while let Some(line) = lines.next().await? {
        if let Some(record) = crate::filter::decode_line(command, line) {
            return record.map(Some);
        }
    }
    Ok(None)
}
