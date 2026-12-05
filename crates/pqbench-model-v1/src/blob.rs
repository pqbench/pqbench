use serde::{Deserialize, Serialize};

use super::Resource;

/// A storage blob: the bytes a data file lives in — a local file or an S3
/// object, named by its service.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, Resource)]
#[serde(default)]
pub struct Blob {
    /// `blobs/{service}/{locator}`.
    #[resource(name = "blobs/{service}/{locator}")]
    pub name: String,
    /// The object's size in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    /// Rows in the file, from its footer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    /// The storage class or tier (`STANDARD`, `STANDARD_IA`, …), when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_class: Option<String>,
    /// The Intelligent-Tiering archive state reported by `x-amz-archive-status`
    /// (`ARCHIVE_ACCESS` or `DEEP_ARCHIVE_ACCESS`), when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_status: Option<String>,
    /// When the object was last written (`Last-Modified`), milliseconds since
    /// the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_time: Option<u64>,
    /// Whether reading the object needs a restore first (an S3 archive class
    /// or Intelligent-Tiering archive access tier, without a completed
    /// restore). Absent when the service has no such state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_required: Option<bool>,
    /// The writer that produced the file, as its footer names it
    /// (`created_by`), e.g. `parquet-mr version 1.13.1`. Absent when the
    /// footer names none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer: Option<String>,
    /// Row groups in the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_group_count: Option<u64>,
    /// Leaf columns in the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_count: Option<u64>,
    /// The probability the table file naming this blob was kept with, when a
    /// `sample files` stage chose it. Absent means unsampled, weight one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_rate: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::Blob;

    #[test]
    fn a_blob_has_no_dotted_shorthand() {
        assert_eq!(Blob::parse_name("a.b.c"), None);
        assert_eq!(
            Blob::parse_name("blobs/file/x"),
            Some(("file".to_string(), "x".to_string()))
        );
    }
}
