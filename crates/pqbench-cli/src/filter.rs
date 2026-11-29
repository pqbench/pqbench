//! Synchronous Unix filters: `parents`, `map`, `flat_map`, and `drive`.
//!
//! Commands that read no network run directly on standard input's lines and
//! standard output's buffer, with no Tokio streams or tasks.

use std::io::{self, BufRead, BufReader};

use pqbench::v1::Resource;
use serde_json::Value;

use crate::emit::Emitter;
use crate::stdin::is_stream;
use crate::CliError;

/// Standard input's NDJSON records, parsed line by line into a reused buffer.
struct Lines {
    reader: BufReader<io::Stdin>,
    bytes: Vec<u8>,
    command: &'static str,
}

impl Lines {
    fn open(command: &'static str) -> Self {
        Self {
            reader: BufReader::new(io::stdin()),
            bytes: Vec::new(),
            command,
        }
    }
}

impl Iterator for Lines {
    type Item = Result<Value, CliError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            self.bytes.clear();
            match self.reader.read_until(b'\n', &mut self.bytes) {
                Ok(0) => return None,
                Ok(_) => {}
                Err(error) => return Some(Err(error.into())),
            }
            if self.bytes.last() == Some(&b'\n') {
                self.bytes.pop();
            }
            if self.bytes.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            let parsed = serde_json::from_slice(&self.bytes)
                .map_err(|error| format!("{} reads NDJSON records: {error}", self.command).into());
            return Some(parsed);
        }
    }
}

/// Standard input's parsed values, failing immediately when stdin is not a
/// stream.
pub(crate) fn values(
    command: &'static str,
) -> Result<impl Iterator<Item = Result<Value, CliError>>, CliError> {
    if !is_stream() {
        return Err("standard input is not a stream; pipe records in".into());
    }
    Ok(Lines::open(command))
}

/// Read `M` records from standard input, failing immediately when stdin is not
/// a stream.
pub(crate) fn parents<M: Resource>(
    command: &'static str,
) -> Result<impl Iterator<Item = Result<M, CliError>>, CliError> {
    if !is_stream() {
        return Err(format!("{command} reads {} records on standard input", M::NOUN).into());
    }
    let lines = Lines::open(command);
    Ok(lines.map(|line| line.and_then(|value| M::from_json(value).map_err(CliError::from))))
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

enum Step<I> {
    Rows(I),
    Failed(Option<CliError>),
}

impl<B, I: Iterator<Item = B>> Iterator for Step<I> {
    type Item = Result<B, CliError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Rows(items) => items.next().map(Ok),
            Self::Failed(error) => error.take().map(Err),
        }
    }
}

/// `flat_map` over parent records: zero or more output records per input
/// record, naming any failure under the parent it came from.
pub(crate) fn flat_map<A, B, E, I, F>(
    inputs: impl Iterator<Item = Result<A, CliError>>,
    mut expand: F,
) -> impl Iterator<Item = Result<B, CliError>>
where
    A: Resource,
    E: Into<CliError>,
    I: IntoIterator<Item = B>,
    F: FnMut(A) -> Result<I, E>,
{
    inputs.flat_map(move |parent| match parent {
        Ok(parent) => {
            let reference = parent.name().to_owned();
            match expand(parent) {
                Ok(items) => Step::Rows(items.into_iter()),
                Err(cause) => Step::Failed(Some(crate::error::context(&reference, cause))),
            }
        }
        Err(error) => Step::Failed(Some(error)),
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

#[cfg(test)]
mod tests {
    use pqbench::v1::Resource;
    use serde::{Deserialize, Serialize};

    use super::{flat_map, map};
    use crate::CliError;

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct Item {
        name: String,
    }

    impl Resource for Item {
        const NOUN: &'static str = "item";
        const SHAPE: &'static str = "items/{item}";

        fn from_name(name: &str) -> Option<Self> {
            Some(Self {
                name: name.to_owned(),
            })
        }

        fn name(&self) -> &str {
            &self.name
        }

        fn name_mut(&mut self) -> &mut String {
            &mut self.name
        }
    }

    #[test]
    fn map_enriches_records_and_names_failures_under_the_parent() {
        let inputs = vec![
            Ok(Item {
                name: "items/a".into(),
            }),
            Ok(Item {
                name: "items/bad".into(),
            }),
            Ok(Item {
                name: "items/b".into(),
            }),
        ];
        let results: Vec<Result<String, CliError>> = map(inputs.into_iter(), |item| {
            if item.name == "items/bad" {
                return Err("boom");
            }
            Ok(format!("{}:ok", item.name))
        })
        .collect();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].as_deref().ok(), Some("items/a:ok"));
        assert!(results[1]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("items/bad"));
        assert_eq!(results[2].as_deref().ok(), Some("items/b:ok"));
    }

    #[test]
    fn flat_map_expands_records_and_keeps_going_past_failures() {
        let inputs = vec![
            Ok(Item {
                name: "items/two".into(),
            }),
            Ok(Item {
                name: "items/bad".into(),
            }),
            Ok(Item {
                name: "items/zero".into(),
            }),
        ];
        let results: Vec<Result<usize, CliError>> =
            flat_map(inputs.into_iter(), |item| match item.name.as_str() {
                "items/two" => Ok(vec![1, 2]),
                "items/zero" => Ok(Vec::new()),
                _ => Err("failed"),
            })
            .collect();
        assert_eq!(results.len(), 3);
        assert_eq!(*results[0].as_ref().unwrap(), 1);
        assert_eq!(*results[1].as_ref().unwrap(), 2);
        assert!(results[2]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("items/bad"));
    }
}
