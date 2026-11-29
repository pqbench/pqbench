//! `get`: read one resource of the walk.

use clap::{Args, Subcommand};

use crate::CliError;

/// Arguments for `get`.
#[derive(Args)]
pub(crate) struct GetArgs {
    #[command(subcommand)]
    resource: GetResource,
}

/// The resource a `get` reads.
#[derive(Subcommand)]
enum GetResource {
    /// Read the endpoint's metastore record
    Metastore(crate::metastore::OutputArgs),
    /// Read one catalog's record
    Catalog(crate::catalog::NameArgs),
    /// Read one schema's record (`CATALOG.SCHEMA`)
    Schema(crate::schema::NameArgs),
    /// Read one table's record (`CATALOG.SCHEMA.TABLE`)
    Table(crate::table::get::GetArgs),
    /// Read one version's stored results (`name`, or a partition for its newest live version)
    PartitionVersion(crate::partition::version::GetArgs),
    /// Read each partition's storage classes and cost (Partition records on stdin)
    #[command(long_about = crate::help::GET_PARTITION_PRICE_LONG_ABOUT)]
    PartitionPrice(crate::partition::price::PriceArgs),
    /// Verify potential suggestions against one local Parquet file (Suggestion refs on stdin)
    Suggestion(crate::lint::VerifyArgs),
}

impl GetResource {
    /// The resource's name, used in configuration errors.
    fn name(&self) -> &'static str {
        match self {
            Self::Metastore(_) => "get metastore",
            Self::Catalog(_) => "get catalog",
            Self::Schema(_) => "get schema",
            Self::Table(_) => "get table",
            Self::PartitionVersion(_) => "get partition-version",
            Self::PartitionPrice(_) => "get partition-price",
            Self::Suggestion(_) => "get suggestion",
        }
    }
}

impl GetArgs {
    /// The command's name, used in configuration errors.
    pub(crate) fn name(&self) -> &'static str {
        self.resource.name()
    }

    /// Whether the resource reads only local bytes or standard input.
    pub(crate) fn local(&self) -> bool {
        matches!(&self.resource, GetResource::Suggestion(_))
    }

    /// Whether the resource needs `PQB_ENDPOINT`. Suggestions measure a local
    /// file, like `list suggestions`; a partition's price HEADs its files.
    pub(crate) fn requires_endpoint(&self) -> bool {
        !matches!(
            &self.resource,
            GetResource::Suggestion(_)
                | GetResource::PartitionPrice(_)
                | GetResource::PartitionVersion(_)
        )
    }
}

/// Read one resource: the walk's read verb.
pub(crate) async fn run(
    workspace: &pqbench::Workspace,
    lake: &pqbench::Lake,
    args: &GetArgs,
) -> Result<(), CliError> {
    match &args.resource {
        GetResource::Metastore(_) => crate::metastore::get::run(workspace).await,
        GetResource::Catalog(args) => crate::catalog::get::run(workspace, args).await,
        GetResource::Schema(args) => crate::schema::get::run(workspace, args).await,
        GetResource::Table(args) => crate::table::get::run(workspace, lake, args).await,
        GetResource::PartitionVersion(args) => crate::partition::version::get(args).await,
        GetResource::PartitionPrice(args) => {
            crate::partition::price::run(lake, workspace, args).await
        }
        local => unreachable!("{} is a local filter", local.name()),
    }
}

/// Read a resource that measures one local file against a stream.
pub(crate) fn run_local(args: &GetArgs) -> Result<(), CliError> {
    match &args.resource {
        GetResource::Suggestion(args) => crate::lint::verify(args),
        remote => unreachable!("{} reads a catalog or an object store", remote.name()),
    }
}
