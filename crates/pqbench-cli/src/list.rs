//! `list`: list a collection of the walk.

use clap::{Args, Subcommand};

use crate::config::ProfileSettings;
use crate::CliError;

/// Arguments for `list`.
#[derive(Args)]
pub(crate) struct ListArgs {
    #[command(subcommand)]
    collection: ListCollection,
}

/// The collection a `list` enumerates.
#[derive(Subcommand)]
enum ListCollection {
    /// List the catalogs at the endpoint
    Catalogs(crate::catalog::list::ListArgs),
    /// List the schemas in a catalog (`CATALOG`)
    Schemas(crate::schema::list::ListArgs),
    /// List the tables in a schema (`CATALOG.SCHEMA`)
    Tables(crate::table::list::ListArgs),
    /// List a table's active files (Table refs on stdin)
    Files(crate::file::list::ListArgs),
    /// List a table's partitions (Table refs on stdin, or a store with `--store`)
    Partitions(crate::partition::list::ListArgs),
    /// List a file's columns and their byte masses (Table-file refs on stdin)
    Columns(crate::bytemass::BytemassArgs),
}

/// List a collection: the walk's list verb.
pub(crate) fn run(
    config: pqbench::Config,
    args: &ListArgs,
    settings: &ProfileSettings,
) -> Result<(), CliError> {
    let settings = settings.clone();
    match &args.collection {
        ListCollection::Catalogs(args) => crate::run_remote(config, |workspace, _| async move {
            crate::catalog::list::run(&workspace, args, &settings).await
        }),
        ListCollection::Schemas(args) => crate::run_remote(config, |workspace, _| async move {
            crate::schema::list::run(&workspace, args, &settings).await
        }),
        ListCollection::Tables(args) => crate::run_remote(config, |workspace, _| async move {
            crate::table::list::run(&workspace, args).await
        }),
        ListCollection::Files(args) => crate::run_remote(config, |workspace, lake| async move {
            crate::file::list::run(&lake, &workspace, args).await
        }),
        ListCollection::Partitions(args) => list_partitions(config, args),
        ListCollection::Columns(args) => crate::run_remote(config, |workspace, lake| async move {
            crate::bytemass::run(&lake, &workspace, args).await
        }),
    }
}

/// Read partitions from a store scope, or from a live table on standard input.
fn list_partitions(
    config: pqbench::Config,
    args: &crate::partition::list::ListArgs,
) -> Result<(), CliError> {
    if args.parent.is_some() || args.store.is_some() {
        let store = crate::store::resolve(args.store.clone())?;
        return crate::partition::list::emit_store(&store, args.parent.as_deref());
    }
    if crate::stdin::is_stream() {
        return crate::run_remote(config, |workspace, lake| async move {
            crate::partition::list::run_live(&lake, &workspace, args).await
        });
    }
    let Some(store) = pqbench_driver::env_store() else {
        return Err("list partitions expects Table records on standard input, --store DIR, or PQB_DRIVER_STORE".into());
    };
    crate::partition::list::emit_store(&store, None)
}

impl ListCollection {
    /// The collection's name, used in configuration errors.
    fn name(&self) -> &'static str {
        match self {
            Self::Catalogs(_) => "list catalogs",
            Self::Schemas(_) => "list schemas",
            Self::Tables(_) => "list tables",
            Self::Files(_) => "list files",
            Self::Partitions(_) => "list partitions",
            Self::Columns(_) => "list columns",
        }
    }
}

impl ListArgs {
    /// The command's name, used in configuration errors.
    pub(crate) fn name(&self) -> &'static str {
        self.collection.name()
    }

    /// Whether the collection reads a catalog: the storage-only level
    /// (`list files`) does not.
    pub(crate) fn requires_endpoint(&self) -> bool {
        matches!(
            self.collection,
            ListCollection::Catalogs(_) | ListCollection::Schemas(_) | ListCollection::Tables(_)
        )
    }
}
