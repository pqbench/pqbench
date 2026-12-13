//! The driver's run-control file: the operator's knobs, in the INI `pqbench`
//! already reads (`PQB_CONFIG_FILE`, else `~/.pqbenchrc`).
//!
//! ```ini
//! [DEFAULT]
//! endpoint          = https://dbc-abc123.cloud.databricks.com
//! token             = dapi…
//! step-timeout      = 300
//! retained-version-count = 5
//!
//! [long-walks]
//! step-timeout      = 3600
//! ```
//!
//! The settings change rarely, so they belong in the run-control file rather
//! than on the command line, which carries what changes per run. The file is
//! shared with `pqbench` itself, so the keys the driver does not know
//! (`endpoint`, `token`, `table_format`) are ignored, not errors.
//!
//! `[DEFAULT]` applies; `PQB_PROFILE` names another section. A file with one
//! section and no `[DEFAULT]` applies that section, the way `pqbench` reads it.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

/// The section that applies when no profile is selected.
const DEFAULT_SECTION: &str = "DEFAULT";

/// How long one step may run when the file names no `step-timeout`.
const DEFAULT_STEP_TIMEOUT_SECONDS: u64 = 300;

/// How many finished versions of a partition the store keeps, when the file
/// names no `retained-version-count`.
const DEFAULT_RETAINED_VERSION_COUNT: usize = 5;

/// What the driver reads from the run-control file.
#[derive(Debug)]
pub(crate) struct RunControl {
    /// How long one worker command may run before it is killed.
    pub step_timeout: Duration,
    /// How many finished versions `prune` keeps per partition.
    pub retained_version_count: usize,
    /// Only process partitions whose first file was added within this many days.
    pub partition_max_age_days: Option<u64>,
    /// The catalog endpoint named by the selected profile, if any.
    pub endpoint: Option<String>,
}

impl Default for RunControl {
    fn default() -> Self {
        RunControl {
            step_timeout: Duration::from_secs(DEFAULT_STEP_TIMEOUT_SECONDS),
            retained_version_count: DEFAULT_RETAINED_VERSION_COUNT,
            partition_max_age_days: None,
            endpoint: None,
        }
    }
}

/// The retained version count selected by `profile`, or by `PQB_PROFILE`, or
/// by the file's default section.
pub fn retained_version_count(profile: Option<&str>) -> Result<usize, String> {
    Ok(read_profile(profile)?.retained_version_count)
}

/// Read the run-control file the driver runs under; a missing file is the
/// defaults.
pub(crate) fn read() -> Result<RunControl, String> {
    read_profile(None)
}

fn read_profile(profile: Option<&str>) -> Result<RunControl, String> {
    let Some(path) = path() else {
        return Ok(RunControl::default());
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(RunControl::default());
        }
        Err(error) => return Err(format!("cannot read {}: {error}", path.display())),
    };
    let profile = profile
        .map(str::to_owned)
        .or_else(|| std::env::var("PQB_PROFILE").ok())
        .filter(|name| !name.trim().is_empty());
    parse(&text, profile.as_deref()).map_err(|error| format!("{}: {error}", path.display()))
}

/// The file's path: `PQB_CONFIG_FILE`, else `~/.pqbenchrc`. The commands read
/// the same file the same way.
fn path() -> Option<PathBuf> {
    std::env::var_os("PQB_CONFIG_FILE")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".pqbenchrc")))
}

/// The driver's settings from the selected section of the INI `text`. A key's
/// hyphen and underscore spellings are the same key.
fn parse(text: &str, profile: Option<&str>) -> Result<RunControl, String> {
    let sections = section_names(text);
    let wanted = selected_section(&sections, profile)?;
    let mut run_control = RunControl::default();
    let mut section = String::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(name) = line
            .strip_prefix('[')
            .and_then(|line| line.strip_suffix(']'))
        {
            section = name.trim().to_string();
            continue;
        }
        if section != wanted {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        apply(&mut run_control, key.trim(), unquote(value.trim()))?;
    }
    Ok(run_control)
}

fn section_names(text: &str) -> BTreeSet<String> {
    text.lines()
        .filter_map(|line| {
            line.trim()
                .strip_prefix('[')
                .and_then(|line| line.strip_suffix(']'))
                .map(|name| name.trim().to_string())
        })
        .collect()
}

/// The section to read: the named one, else `[DEFAULT]`, else the only one.
fn selected_section(sections: &BTreeSet<String>, profile: Option<&str>) -> Result<String, String> {
    if let Some(name) = profile {
        if sections.contains(name) {
            return Ok(name.to_string());
        }
        return Err(format!("no profile {name:?}"));
    }
    if sections.is_empty() || sections.contains(DEFAULT_SECTION) {
        return Ok(DEFAULT_SECTION.to_string());
    }
    if sections.len() == 1 {
        return Ok(sections.iter().next().cloned().unwrap_or_default());
    }
    Err(format!(
        "several profiles; pass --profile ({})",
        sections
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(", ")
    ))
}

fn apply(run_control: &mut RunControl, key: &str, value: String) -> Result<(), String> {
    if value.is_empty() {
        return Ok(());
    }
    match key.replace('_', "-").as_str() {
        "endpoint" => run_control.endpoint = Some(value),
        "step-timeout" => run_control.step_timeout = Duration::from_secs(seconds(&value)?),
        "retained-version-count" => {
            run_control.retained_version_count = version_count(&value)?;
        }
        "partition-max-age-days" => {
            run_control.partition_max_age_days = Some(value.parse::<u64>().map_err(|_| {
                format!("partition-max-age-days expects a non-negative integer, got {value:?}")
            })?);
        }
        _ => {}
    }
    Ok(())
}

/// A positive whole number of seconds.
fn seconds(value: &str) -> Result<u64, String> {
    match value.parse::<u64>() {
        Ok(seconds) if seconds > 0 => Ok(seconds),
        _ => Err(format!(
            "step-timeout expects a positive number of seconds, got {value:?}"
        )),
    }
}

/// A positive whole number of versions.
fn version_count(value: &str) -> Result<usize, String> {
    match value.parse::<usize>() {
        Ok(count) if count >= 1 => Ok(count),
        _ => Err(format!(
            "retained-version-count expects a positive integer, got {value:?}"
        )),
    }
}

/// A value with matching surrounding quotes removed.
fn unquote(value: &str) -> String {
    let bytes = value.as_bytes();
    let quoted = bytes.len() >= 2
        && (bytes[0] == b'"' || bytes[0] == b'\'')
        && bytes[bytes.len() - 1] == bytes[0];
    if quoted {
        value[1..value.len() - 1].to_string()
    } else {
        value.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: &str = "# a run-control file\n\
                        [DEFAULT]\n\
                        endpoint = https://example.cloud.databricks.com\n\
                        step-timeout = 30\n\
                        retained-version-count = 2\n\
                        partition-max-age-days = 7\n\
                        \n\
                        [long-walks]\n\
                        step-timeout = 3600\n";

    /// The driver's keys parse beside the keys the commands own, and a key it
    /// does not know — an old `checkpoint-codec` — is ignored.
    #[test]
    fn the_run_control_file_reads_the_driver_knobs() {
        let text = format!("{FILE}checkpoint-codec = lz4\n");
        let run_control = parse(&text, None).unwrap();
        assert_eq!(run_control.step_timeout, Duration::from_secs(30));
        assert_eq!(run_control.retained_version_count, 2);
        assert_eq!(run_control.partition_max_age_days, Some(7));
        assert!(parse("[DEFAULT]\npartition-max-age-days = -1\n", None).is_err());
    }

    /// `PQB_PROFILE`'s section applies in place of `[DEFAULT]`, and a knob the
    /// section leaves out keeps its default.
    #[test]
    fn a_profile_section_replaces_the_default_section() {
        let run_control = parse(FILE, Some("long-walks")).unwrap();
        assert_eq!(run_control.step_timeout, Duration::from_secs(3600));
        assert_eq!(
            run_control.retained_version_count,
            DEFAULT_RETAINED_VERSION_COUNT
        );
        assert!(parse(FILE, Some("missing")).is_err());
    }

    /// A single section with no `[DEFAULT]` is selected, as `pqbench` does.
    #[test]
    fn a_single_section_is_the_default() {
        let run_control = parse("[other]\nretained-version-count = 7\n", None).unwrap();
        assert_eq!(run_control.retained_version_count, 7);
    }

    /// A file with no such key, an empty one, or a missing section leaves the
    /// defaults.
    #[test]
    fn an_unset_knob_keeps_its_default() {
        for text in ["", "[DEFAULT]\nretained-version-count =\n"] {
            let run_control = parse(text, None).unwrap();
            assert_eq!(
                run_control.retained_version_count,
                DEFAULT_RETAINED_VERSION_COUNT
            );
            assert_eq!(run_control.step_timeout, Duration::from_secs(300));
        }
    }

    /// A count that is not a positive whole number fails, naming the key.
    #[test]
    fn a_bad_version_count_is_an_error() {
        for count in ["0", "-1", "many", "1.5"] {
            let text = format!("[DEFAULT]\nretained-version-count = {count}\n");
            let error = parse(&text, None).unwrap_err();
            assert!(error.contains("retained-version-count"), "{count}: {error}");
        }
    }

    /// A timeout that is not a positive number of seconds fails, naming the
    /// key.
    #[test]
    fn a_bad_timeout_is_an_error() {
        for timeout in ["0", "-1", "soon", "1.5"] {
            let text = format!("[DEFAULT]\nstep-timeout = {timeout}\n");
            let error = parse(&text, None).unwrap_err();
            assert!(error.contains("step-timeout"), "{timeout}: {error}");
        }
    }

    /// The hyphen and underscore spellings of a key are the same key.
    #[test]
    fn keys_accept_either_spelling() {
        let run_control = parse(
            "[DEFAULT]\nstep_timeout = '7'\nretained_version_count = 3\n",
            None,
        )
        .unwrap();
        assert_eq!(run_control.step_timeout, Duration::from_secs(7));
        assert_eq!(run_control.retained_version_count, 3);
    }
}
