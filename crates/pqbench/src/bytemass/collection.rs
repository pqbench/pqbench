//! Read a blob's footer — over the object store, or from a local copy of it —
//! and return its measured columns.

use std::path::Path;

use pqbench_parquet::bytemass::{measure_footer, measure_stat};

use crate::v1;
use crate::Lake;

use super::remote;
use super::{Error, MeasuredFile};

/// List the blob's columns, each with its byte mass.
pub(super) async fn list_columns(lake: &Lake, name: &str) -> Result<Vec<v1::Column>, Error> {
    Ok(measure_file(lake, name).await?.columns)
}

/// Measure the blob's storage facts and columns from one footer read.
pub(super) async fn measure_file(lake: &Lake, name: &str) -> Result<MeasuredFile, Error> {
    let uri = v1::name::blob_uri(name)
        .ok_or_else(|| Error::Name(format!("{name} is not a blobs/… name")))?;
    if uri.contains("://") {
        return remote::read_remote(lake, name, &uri).await;
    }
    measure_footer(name, Path::new(&uri))
}

/// Measure the blob from a local copy: the footer comes from `path`, the
/// storage facts from the object's HEAD.
pub(super) async fn measure_local(
    lake: &Lake,
    name: &str,
    path: &Path,
) -> Result<MeasuredFile, Error> {
    let uri = v1::name::blob_uri(name)
        .ok_or_else(|| Error::Name(format!("{name} is not a blobs/… name")))?;
    if !uri.contains("://") {
        return measure_footer(name, path);
    }
    let stat = crate::third_party::object_store::open(lake, &uri)
        .map_err(storage_error)?
        .stat()
        .await
        .map_err(storage_error)?;
    measure_stat(name, path, stat.size_bytes, stat.storage_class)
}

fn storage_error(error: crate::third_party::object_store::Error) -> Error {
    Error::Storage(Box::new(error))
}
