//! Delta snapshot resolution, isolated from the rest of pqbench.
//!
//! [`api`] is the public surface; the private `impl` module is the only file
//! that names the `delta_kernel` crates.

pub mod api;
mod r#impl;

pub(crate) use api::stream_snapshot_files;
pub use api::{load, stream_commits, stream_files};
