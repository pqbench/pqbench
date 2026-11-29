//! Delta snapshot resolution, isolated behind the `delta` feature.
//!
//! [`load`] is the runtime dispatch: without the feature it returns an error
//! naming it, so callers never see a `#[cfg]`.

use crate::table::{LoadRequest, TableInfo};
use crate::Lake;

#[cfg(feature = "delta")]
mod load;

pub(crate) async fn load(
    lake: &Lake,
    request: &LoadRequest,
) -> Result<TableInfo, crate::table::Error> {
    #[cfg(feature = "delta")]
    {
        load::load(lake, request).await
    }
    #[cfg(not(feature = "delta"))]
    {
        let _ = (lake, request);
        Err(crate::table::Error::Invalid(
            "delta tables require the `delta` feature (`delta-s3` for S3)".into(),
        ))
    }
}

pub(crate) async fn stream_snapshot_files(
    lake: &Lake,
    request: &LoadRequest,
    include_removed: bool,
) -> Result<crate::table::SnapshotStream<'static>, crate::table::Error> {
    #[cfg(feature = "delta")]
    {
        load::stream_snapshot_files(lake, request, include_removed).await
    }
    #[cfg(not(feature = "delta"))]
    {
        let _ = (lake, request, include_removed);
        Err(crate::table::Error::Invalid(
            "delta tables require the `delta` feature (`delta-s3` for S3)".into(),
        ))
    }
}
