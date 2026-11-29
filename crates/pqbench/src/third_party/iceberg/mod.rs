//! Iceberg metadata loading, isolated from the rest of pqbench.
//!
//! [`api`] is the public surface; the private `impl` module is the only file
//! that names `apache-avro`.

pub mod api;
mod r#impl;

pub use api::load;
pub(crate) use api::stream_snapshot_files;
pub(crate) use api::{columns, partition_columns, TableMetadata};
