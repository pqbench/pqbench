//! `list`: list a collection of the walk.

use clap::{Args, Subcommand};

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
    /// List a table's partitions (Table refs on stdin)
    Partitions(crate::partition::list::ListArgs),
    /// List the driver's partition versions (`PARENT`, or all)
    PartitionVersions(crate::partition::version::ListArgs),
    /// List a file's columns and their byte masses (Table-file refs on stdin)
    Columns(crate::bytemass::BytemassArgs),
    /// List potential storage suggestions for one local Parquet file
    Suggestions(crate::lint::SuggestionsArgs),
    /// List storage suggestions from each partition's metadata (Partition records on stdin)
    PartitionSuggestions,
}

/// List a collection: the walk's list verb.
pub(crate) async fn run(
    workspace: &pqbench::Workspace,
    lake: &pqbench::Lake,
    args: &ListArgs,
) -> Result<(), CliError> {
    match &args.collection {
        ListCollection::Catalogs(_) => crate::catalog::list::run(workspace).await,
        ListCollection::Schemas(args) => crate::schema::list::run(workspace, args).await,
        ListCollection::Tables(args) => crate::table::list::run(workspace, args).await,
        ListCollection::Files(args) => crate::file::list::run(lake, workspace, args).await,
        ListCollection::Partitions(args) => {
            crate::partition::list::run(lake, workspace, args).await
        }
        ListCollection::PartitionVersions(args) => crate::partition::version::run(args).await,
        ListCollection::Columns(args) => crate::bytemass::run(lake, workspace, args).await,
        local => unreachable!("{} is a local filter", local.name()),
    }
}

/// List a collection that reads only local bytes or standard input.
pub(crate) fn run_local(args: &ListArgs) -> Result<(), CliError> {
    match &args.collection {
        ListCollection::Suggestions(args) => crate::lint::run(args),
        ListCollection::PartitionSuggestions => crate::lint::partition_suggestions(),
        remote => unreachable!("{} reads a catalog or an object store", remote.name()),
    }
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
            Self::PartitionVersions(_) => "list partition-versions",
            Self::Columns(_) => "list columns",
            Self::Suggestions(_) => "list suggestions",
            Self::PartitionSuggestions => "list partition-suggestions",
        }
    }
}

impl ListArgs {
    /// The command's name, used in configuration errors.
    pub(crate) fn name(&self) -> &'static str {
        self.collection.name()
    }

    /// Whether the collection reads only local bytes or standard input.
    pub(crate) fn local(&self) -> bool {
        matches!(
            self.collection,
            ListCollection::Suggestions(_) | ListCollection::PartitionSuggestions
        )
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
