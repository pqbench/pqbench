//! `get metastore`: the endpoint's metastore record.

use std::ops::ControlFlow;

use crate::emit::Emitter;
use crate::CliError;

pub(crate) async fn run(workspace: &pqbench::Workspace) -> Result<(), CliError> {
    let metastore = pqbench::metastore::get::get(workspace).await?;
    let mut emit = Emitter::open();
    // The metastore is one record: a closed stdout is the same output.
    let _: ControlFlow<()> = emit.write(&metastore)?;
    emit.finish()
}
