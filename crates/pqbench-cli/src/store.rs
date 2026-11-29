//! The driver's store, from `--store DIR` or `PQB_DRIVER_STORE`.

use std::path::PathBuf;

use crate::CliError;

/// The store a command reads, failing when neither the flag nor the
/// environment names one.
pub(crate) fn resolve(store: Option<PathBuf>) -> Result<PathBuf, CliError> {
    store
        .map(|path| pqbench_driver::absolute(&path))
        .or_else(pqbench_driver::env_store)
        .ok_or_else(|| -> CliError {
            "the driver's store is not configured; set PQB_DRIVER_STORE or pass --store DIR".into()
        })
}
