//! The two standalone scripts, written into the store.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

/// The walk, as the store holds it.
const WALK: &str = include_str!("../scripts/walk.sh");

/// Processing one partition, as the store holds it.
const PROCESS_PARTITION: &str = include_str!("../scripts/process-partition.sh");

pub(crate) struct Scripts {
    pub walk: PathBuf,
    pub process: PathBuf,
}

/// Write both scripts into `store`, executable, so a person can run them by
/// hand and a failed partition names the command that fixes it.
pub(crate) fn materialize(store: &Path) -> Result<Scripts, String> {
    let walk = store.join("walk.sh");
    let process = store.join("process-partition.sh");
    write(&walk, WALK)?;
    write(&process, PROCESS_PARTITION)?;
    Ok(Scripts { walk, process })
}

fn write(path: &Path, body: &str) -> Result<(), String> {
    let temporary = path.with_extension("sh.tmp");
    fs::write(&temporary, body)
        .map_err(|error| format!("cannot write {}: {error}", temporary.display()))?;
    fs::set_permissions(&temporary, fs::Permissions::from_mode(0o755))
        .map_err(|error| format!("cannot chmod {}: {error}", temporary.display()))?;
    fs::rename(&temporary, path).map_err(|error| format!("cannot land {}: {error}", path.display()))
}
