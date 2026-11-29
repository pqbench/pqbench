use serde::{Deserialize, Serialize};

use super::Resource;

/// One storage suggestion: a rewrite `lint` measured against a control.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, Resource)]
#[serde(default)]
pub struct Suggestion {
    /// `{blob}/columns/{column}/suggestions/{suggestion}`, where the last
    /// segment is the rule id, or `{blob}/suggestions/{suggestion}` for a
    /// file-wide knob (`column` empty). The derive takes the resource's noun
    /// from the placeholder's name, so it cannot be `{rule}`.
    #[resource(name = "blobs/{service}/{locator}/columns/{column}/suggestions/{suggestion}")]
    pub name: String,
    /// The stable rule id.
    pub rule: String,
    /// The column's dotted leaf path; empty on a file-wide suggestion.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub column: String,
    /// The table whose file was measured, when measured through a table file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// The partition a partition-level rule measured,
    /// `…/tables/{table}/partitions/{partition}`; absent on a column rule. The
    /// record's name is `{partition}/suggestions/{rule}` and its `column` is
    /// empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    /// The probability the table file was kept with, when a sample stage chose
    /// it. Absent means unsampled, weight one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_rate: Option<f64>,
    /// The size in bytes of the file the column was measured in, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    /// The application that wrote the file, as the footer's `created_by` says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer: Option<String>,
    /// One-line explanation: the detection evidence, then the control's verdict.
    pub message: String,
    /// The change that recovers the bytes, in the terms of the file's writer.
    pub remedy: String,
    /// Estimated bytes saved, conservative across compression levels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub savings_bytes: Option<u64>,
    /// Rows the lint pass sampled. Absent means the default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_row_count: Option<u64>,
    /// Whole row groups the lint pass sampled: the one group whose row count is
    /// closest to the file's average.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_row_group_count: Option<u64>,
}
