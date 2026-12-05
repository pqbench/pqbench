//! Output: NDJSON sinks on standard output.
//!
//! Records are serialized into one reusable 64 KiB buffer and written to
//! standard output in chunked syscalls; `BrokenPipe` stops upstream work
//! cleanly without an error, while per-record errors are reported on stderr
//! and fail the run at the end.

use std::io::{self, ErrorKind, Write};
use std::ops::ControlFlow;

use futures_util::stream::{Stream, StreamExt};
use serde::Serialize;

use crate::CliError;

const STDOUT_BUFFER_BYTES: usize = 64 * 1024;

/// NDJSON sink for a stream of records: serialize records into a 64 KiB
/// buffer, report per-record errors on stderr, and fail if any record was
/// dropped.
pub(crate) async fn ndjson<B: Serialize>(
    rows: impl Stream<Item = Result<B, CliError>>,
) -> Result<(), CliError> {
    futures_util::pin_mut!(rows);
    let mut dropped = 0usize;
    let mut out = NdjsonBuffer::new();
    while let Some(item) = rows.next().await {
        match item {
            Ok(record) => {
                if out.push(&record)?.is_break() {
                    break;
                }
            }
            Err(error) => {
                crate::error::report(&error);
                dropped += 1;
            }
        }
    }
    let _ = out.flush()?;
    crate::error::fail_when_dropped(dropped)
}

/// Write every record of an iterator to standard output in 64 KiB chunks,
/// returning `Break(())` if the reader closes stdout.
pub(crate) fn write_all<T: Serialize>(
    values: impl IntoIterator<Item = T>,
) -> Result<ControlFlow<()>, CliError> {
    let mut out = NdjsonBuffer::new();
    for value in values {
        if out.push(&value)?.is_break() {
            return Ok(ControlFlow::Break(()));
        }
    }
    out.flush()
}

struct NdjsonBuffer {
    bytes: Vec<u8>,
    closed: bool,
}

impl NdjsonBuffer {
    fn new() -> Self {
        Self {
            bytes: Vec::with_capacity(STDOUT_BUFFER_BYTES + 512),
            closed: false,
        }
    }

    fn push(&mut self, value: &impl Serialize) -> Result<ControlFlow<()>, CliError> {
        if self.closed {
            return Ok(ControlFlow::Break(()));
        }
        serde_json::to_writer(&mut self.bytes, value)
            .map_err(|error| format!("cannot serialize output: {error}"))?;
        self.bytes.push(b'\n');
        if self.bytes.len() >= STDOUT_BUFFER_BYTES {
            return self.flush();
        }
        Ok(ControlFlow::Continue(()))
    }

    fn flush(&mut self) -> Result<ControlFlow<()>, CliError> {
        if self.closed {
            return Ok(ControlFlow::Break(()));
        }
        if self.bytes.is_empty() {
            return Ok(ControlFlow::Continue(()));
        }
        let outcome = match io::stdout().lock().write_all(&self.bytes) {
            Ok(()) => Ok(ControlFlow::Continue(())),
            Err(error) if error.kind() == ErrorKind::BrokenPipe => {
                self.closed = true;
                Ok(ControlFlow::Break(()))
            }
            Err(error) => Err(error.into()),
        };
        self.bytes.clear();
        outcome
    }
}
