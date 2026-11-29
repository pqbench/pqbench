//! Third-party API wrappers, one folder per crate.
//!
//! Each wrapper splits into `api` (the isolated surface pqbench uses) and
//! `impl` (the only file that names the third-party crate).
//!
//! What lives here is what only the network paths need. The local Parquet work
//! (the `parquet` crate and the codecs it reads) is not wrapped: it sits behind
//! `pqbench-parquet`'s own modules, with no feature flag to isolate.

pub mod delta;
pub mod iceberg;
pub mod object_store;
pub mod reqwest;
