//! Delta snapshot resolution, isolated from the rest of pqbench.
//!
//! [`api`] is the public surface; the private `impl` module is the only file
//! that names the `delta_kernel` crates.

pub mod api;
mod r#impl;

pub use api::{load, stream_active_files, stream_commits, stream_files, stream_removed_files};
