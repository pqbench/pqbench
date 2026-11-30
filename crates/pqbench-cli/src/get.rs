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
    /// Read one partition's newest stored results (`NAME`)
    Partition(crate::partition::get::GetArgs),
    /// Read each partition's storage classes and cost (Partition records on stdin)
    #[command(long_about = crate::help::GET_PARTITION_PRICE_LONG_ABOUT)]
    PartitionPrice(crate::partition::price::PriceArgs),
}

impl GetResource {
    /// The resource's name, used in configuration errors.
    fn name(&self) -> &'static str {
        match self {
            Self::Metastore(_) => "get metastore",
            Self::Catalog(_) => "get catalog",
            Self::Schema(_) => "get schema",
            Self::Table(_) => "get table",
            Self::Partition(_) => "get partition",
            Self::PartitionPrice(_) => "get partition-price",
        }
    }
}

impl GetArgs {
    /// The command's name, used in configuration errors.
    pub(crate) fn name(&self) -> &'static str {
        self.resource.name()
    }

    /// Whether the resource needs `PQB_ENDPOINT`. A partition's price HEADs
    /// its files without the catalog.
    pub(crate) fn requires_endpoint(&self) -> bool {
        !matches!(
            &self.resource,
            GetResource::PartitionPrice(_) | GetResource::Partition(_)
        )
    }
}

/// Read one resource: the walk's read verb.
pub(crate) fn run(config: pqbench::Config, args: &GetArgs) -> Result<(), CliError> {
    match &args.resource {
        GetResource::Metastore(_) => crate::run_remote(config, |workspace, _| async move {
            crate::metastore::get::run(&workspace).await
        }),
        GetResource::Catalog(args) => crate::run_remote(config, |workspace, _| async move {
            crate::catalog::get::run(&workspace, args).await
        }),
        GetResource::Schema(args) => crate::run_remote(config, |workspace, _| async move {
            crate::schema::get::run(&workspace, args).await
        }),
        GetResource::Table(args) => crate::run_remote(config, |workspace, lake| async move {
            crate::table::get::run(&workspace, &lake, args).await
        }),
        GetResource::Partition(args) => crate::partition::get::run(args),
        GetResource::PartitionPrice(args) => {
            crate::run_remote(config, |workspace, lake| async move {
                crate::partition::price::run(&lake, &workspace, args).await
            })
        }
    }
}
