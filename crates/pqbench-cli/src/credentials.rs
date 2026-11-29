//! Resolving a table's vended credentials: one stateless catalog call.
//!
//! A storage-reading level resolves each table's vended `AWS_*` environment
//! before it reads the table's files. Nothing is remembered here: a `pqbench`
//! command is a stateless HTTP client, and `pqbench proxy` owns caching. So
//! this is one direct call to the catalog, per level, per table; put the proxy
//! in front of the endpoint when a walk should ask once.

use std::collections::BTreeMap;

use pqbench::Workspace;

use crate::CliError;

/// The `AWS_*` options to read `table` with; empty means the ambient
/// environment.
///
/// # Errors
/// Fails when the catalog refuses the table, or when the request cannot be
/// sent; a table the catalog vends nothing for is the ambient environment,
/// not a failure.
pub(crate) async fn resolve_env(
    workspace: &Workspace,
    table: &str,
) -> Result<BTreeMap<String, String>, CliError> {
    // The synthetic `local` catalog is a path, not a catalog, and a workspace
    // with no endpoint has no catalog to ask: neither vends.
    if table.starts_with("catalogs/local/") || workspace.config().endpoint.is_empty() {
        return Ok(BTreeMap::new());
    }
    match pqbench::credentials::get::get(workspace, table).await {
        Ok(Some(credentials)) => Ok(credentials.to_env()),
        Ok(None) => Ok(BTreeMap::new()),
        // A principal without the vending privilege still may read under its
        // ambient credentials; let the storage read decide.
        Err(pqbench::credentials::get::Error::Http(pqbench::http::Error::Status {
            status: 400 | 403 | 404 | 501,
            ..
        })) => Ok(BTreeMap::new()),
        Err(error) => Err(error.into()),
    }
}
