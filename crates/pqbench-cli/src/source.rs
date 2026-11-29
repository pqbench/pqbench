//! The walk's input: the environment's config and the parent-level refs.
//!
//! Every level is a stateless filter: it reads only its parent's records
//! (`list schemas` reads `Catalog` names, one per line) and writes its own. The
//! endpoint, bearer, and dialect come from the resolved configuration —
//! `~/.pqbenchrc`, the environment, then the flags (`pqbench setup` prints it
//! for the shell to eval):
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

use std::future::Future;

use futures_util::stream::{self, LocalBoxStream, Stream, StreamExt};
use futures_util::TryStreamExt;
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
pub(crate) fn values(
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
        .map(|record| record.and_then(decode::<M>))
        .boxed_local())
}

/// Standard input's next record: the next line that is not blank, or `None`
/// at the end of input.
async fn next_record(command: &'static str, lines: &mut Lines) -> Result<Option<Value>, CliError> {
    while let Some(line) = lines.next().await? {
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let record = serde_json::from_slice(line)
            .map_err(|error| format!("{command} reads NDJSON records: {error}"))?;
        return Ok(Some(record));
    }
    Ok(None)
}

/// One record: an object with a `name`, or the name itself.
fn decode<M: Resource>(value: Value) -> Result<M, CliError> {
    M::from_json(value).map_err(CliError::from)
}

/// `map` over parents: one record per parent, in input order.
pub(crate) fn map<'a, A, B, E, F, Fut>(
    parents: impl Stream<Item = Result<A, CliError>> + 'a,
    fan_out: usize,
    read: F,
) -> Records<'a, B>
where
    A: Resource + 'a,
    B: 'a,
    E: Into<CliError> + 'a,
    F: Fn(A) -> Fut + Clone + 'a,
    Fut: Future<Output = Result<B, E>> + 'a,
{
    filter_map(parents, fan_out, move |parent| {
        let read = read.clone();
        async move { read(parent).await.map(Some) }
    })
}

/// A parent keeps one record or none. At most `fan_out` reads run at once, and
/// a finished read frees its slot immediately: pulling the next parent never
/// waits for the head's read, only for the head's record to be written.
pub(crate) fn filter_map<'a, A, B, E, F, Fut>(
    parents: impl Stream<Item = Result<A, CliError>> + 'a,
    fan_out: usize,
    read: F,
) -> Records<'a, B>
where
    A: Resource + 'a,
    B: 'a,
    E: Into<CliError> + 'a,
    F: Fn(A) -> Fut + Clone + 'a,
    Fut: Future<Output = Result<Option<B>, E>> + 'a,
{
    // `buffered` polls the reads in flight while it waits for the next parent,
    // so a completed read is written as soon as it is the next one — a slow
    // parent never delays it — and a finished read starts the next parent's
    // read at once. It keeps the reads in input order.
    parents
        .map(move |parent| {
            let read = read.clone();
            read_parent(read, parent)
        })
        .buffered(fan_out.max(1))
        .try_filter_map(|row| async move { Ok(row) })
        .boxed_local()
}

/// Read one parent, naming a failure under the parent it came from.
async fn read_parent<A, B, E, F, Fut>(
    read: F,
    parent: Result<A, CliError>,
) -> Result<Option<B>, CliError>
where
    A: Resource,
    E: Into<CliError>,
    F: Fn(A) -> Fut + Clone,
    Fut: Future<Output = Result<Option<B>, E>>,
{
    let parent = parent?;
    let reference = parent.name().to_owned();
    read(parent)
        .await
        .map_err(|cause| crate::error::context(&reference, cause))
}

/// `flatMap` with `fan_out` streams in flight: a parent becomes its stream,
/// and `flatten_unordered` polls those streams concurrently in this task.
///
/// A parent's `read` is awaited inside its own one-item stream, so pulling the
/// next parent never waits on the last one's request: `flatten_unordered` polls
/// every pending read on each pass. It takes the next parent once the number of
/// streams in flight drops below `fan_out`.
///
/// `read` may fail before it yields anything (the table it loads, a window it
/// rejects); that failure is reported under the parent, like a stream item.
pub(crate) fn flat_map<'a, A, B, E, S, F, Fut>(
    parents: impl Stream<Item = Result<A, CliError>> + 'a,
    fan_out: usize,
    read: F,
) -> Records<'a, B>
where
    A: Resource + 'a,
    B: 'a,
    E: Into<CliError> + 'a,
    S: Stream<Item = Result<B, E>> + 'a,
    F: Fn(A) -> Fut + Clone + 'a,
    Fut: Future<Output = Result<S, CliError>> + 'a,
{
    parents
        .map(move |parent| {
            let read = read.clone();
            stream::once(async move {
                let parent = parent?;
                let reference = parent.name().to_owned();
                let rows = read(parent).await?;
                let rows: LocalBoxStream<'a, Result<B, CliError>> = rows
                    .map_err(move |error| crate::error::context(&reference, error))
                    .boxed_local();
                Ok::<_, CliError>(rows)
            })
            .try_flatten()
            .boxed_local()
        })
        .flatten_unordered(Some(fan_out.max(1)))
        .boxed_local()
}

/// The sink: write every record, name a failure on stderr, count it, and set
/// the exit status.
pub(crate) async fn drive<B: serde::Serialize>(rows: Records<'_, B>) -> Result<(), CliError> {
    let mut emit = crate::emit::Emitter::open();
    futures_util::pin_mut!(rows);
    let mut dropped = 0;
    while let Some(row) = rows.next().await {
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
