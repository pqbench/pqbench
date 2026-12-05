//! Footer-only Parquet object reads.
//!
//! Storage access goes through [`crate::third_party::object_store::api::ObjectReader`], so no
//! third-party storage type appears here and there are no feature flags: a URI
//! whose backend is not compiled in fails at runtime through the reader.

use pqbench_parquet::bytemass::{decode_tail, MeasuredFile, TailStep};

use crate::third_party::object_store;
use crate::Lake;

use super::Error;

const PARQUET_FOOTER_SIZE: u64 = 8;

/// How much of the object tail one GET asks for. It must cover the trailer and
/// the serialized footer for the read to stay one request; a footer larger than
/// this costs one more range GET. A wide table (150–500 columns) easily needs
/// more than 64 KiB of footer, and 256 KiB still keeps a small object's only
/// read small because the range is clamped to the object's size.
const FOOTER_WINDOW: u64 = 256 * 1024;

/// Read an individual Parquet object's byte masses from a URI.
///
/// One HEAD reports the size, ETag, and storage class. One suffix GET then
/// carries the trailer and, when the footer fits the window, the serialized
/// metadata too; a larger footer costs one more suffix GET. Page indexes are
/// never fetched: a mass read does not need them.
///
/// # Errors
/// Fails for unsupported URIs, unreadable objects, or invalid Parquet footers.
pub(super) async fn read_remote(lake: &Lake, name: &str, uri: &str) -> Result<MeasuredFile, Error> {
    let reader = object_store::open(lake, uri).map_err(storage_error)?;
    let stat = reader.stat().await.map_err(storage_error)?;
    let service = uri.split("://").next().unwrap_or_default();
    if stat.restore_required(service) {
        return Err(storage_error(object_store::Error::Archived {
            uri: uri.to_string(),
            storage_class: stat
                .storage_class
                .clone()
                .or_else(|| stat.archive_status.clone()),
            restore_ongoing: stat.restore_ongoing,
        }));
    }
    let size_bytes = stat.size_bytes;
    if size_bytes < PARQUET_FOOTER_SIZE {
        return Err(Error::Invalid(format!(
            "object {uri} is too small to be a Parquet file: {size_bytes} bytes"
        )));
    }
    let identity = stat.identity.as_deref();

    // One suffix GET carries the trailer and, for a footer within the window,
    // the serialized metadata too.
    let tail = read_tail(&reader, size_bytes, FOOTER_WINDOW, identity).await?;
    let measured = match decode_tail(name, size_bytes, stat.storage_class.clone(), tail)? {
        TailStep::Measured(measured) => *measured,
        TailStep::NeedTail(needed) => {
            let tail = read_tail(&reader, size_bytes, needed, identity).await?;
            match decode_tail(name, size_bytes, stat.storage_class.clone(), tail)? {
                TailStep::Measured(measured) => *measured,
                TailStep::NeedTail(needed) => {
                    return Err(Error::Invalid(format!(
                        "the footer of {uri} needs {needed} bytes, more than its {size_bytes} bytes"
                    )));
                }
            }
        }
    };
    Ok(measured)
}

/// The object's last `window` bytes: `size_bytes` bytes at most.
async fn read_tail(
    reader: &object_store::api::ObjectReader,
    size_bytes: u64,
    window: u64,
    identity: Option<&str>,
) -> Result<Vec<u8>, Error> {
    let range = size_bytes.saturating_sub(window)..size_bytes;
    reader
        .read_range(range, identity)
        .await
        .map_err(storage_error)
}

fn storage_error(error: object_store::Error) -> Error {
    Error::Storage(Box::new(error))
}
