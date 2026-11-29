//! Output: one NDJSON line per record on standard output.
//!
//! Each record is serialized into a reused line buffer and written to a 64 KiB
//! buffered stdout handle rather than `tokio::io::stdout()` (which would spawn
//! a blocking task and syscall per record). `BrokenPipe` surfaces as
//! [`ControlFlow::Break`] so upstream work stops cleanly.
//!
//! Writes complete before the exit status is decided, so a partial run's output
//! is never truncated by its own error.

use std::io::{self, BufWriter, ErrorKind, Write};
use std::ops::ControlFlow;

use serde::Serialize;

use crate::CliError;

const STDOUT_BUFFER_BYTES: usize = 64 * 1024;

/// One command's NDJSON stream.
pub(crate) struct Emitter {
    writer: BufWriter<io::Stdout>,
    /// The bytes of the line being written, reused: a record costs no
    /// allocation of its own.
    bytes: Vec<u8>,
    closed: bool,
}

impl Emitter {
    /// Open standard output.
    pub(crate) fn open() -> Self {
        Self {
            writer: BufWriter::with_capacity(STDOUT_BUFFER_BYTES, io::stdout()),
            bytes: Vec::with_capacity(512),
            closed: false,
        }
    }

    /// Write one record. Returns `Break(())` when the reader has closed
    /// stdout so the caller can stop upstream work.
    pub(crate) async fn write(
        &mut self,
        value: &impl Serialize,
    ) -> Result<ControlFlow<()>, CliError> {
        if self.closed {
            return Ok(ControlFlow::Break(()));
        }
        self.bytes.clear();
        serde_json::to_writer(&mut self.bytes, value)
            .map_err(|error| format!("cannot serialize output: {error}"))?;
        self.bytes.push(b'\n');
        match self.writer.write_all(&self.bytes) {
            Ok(()) => Ok(ControlFlow::Continue(())),
            Err(error) if error.kind() == ErrorKind::BrokenPipe => {
                self.closed = true;
                Ok(ControlFlow::Break(()))
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Flush standard output.
    pub(crate) async fn finish(mut self) -> Result<(), CliError> {
        if self.closed {
            return Ok(());
        }
        // A reader that has gone away has nothing left to flush.
        match self.writer.flush() {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == ErrorKind::BrokenPipe => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}
