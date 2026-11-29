//! `format --html`: one file's `bytemass` stream drawn as a flat column
//! treemap.
//!
//! The page is one static file with inline styles and data; it draws with the
//! three d3 modules it imports from a CDN, so it opens without a server. The
//! stream is one file's records: a `Blob` line and its `Column` lines, as
//! `pqbench bytemass` (`list columns`) writes them.

use pqbench::v1::{self, Resource};
use serde_json::Value;

use crate::CliError;

/// The page's one file, its columns, and their totals.
#[derive(serde::Serialize)]
struct FileReport {
    /// The file's display name: its locator's basename.
    title: String,
    /// On-disk bytes over every column.
    compressed_bytes: u64,
    /// Uncompressed bytes over compressed bytes, when every column reported
    /// both. Above 1 means the bytes did compress.
    #[serde(skip_serializing_if = "Option::is_none")]
    compression_ratio: Option<f64>,
    /// Rows in the file, from its `Blob` record.
    #[serde(skip_serializing_if = "Option::is_none")]
    row_count: Option<u64>,
    /// The file's columns, in stream order.
    columns: Vec<ColumnCell>,
}

/// One column's measured bytes.
#[derive(serde::Serialize)]
struct ColumnCell {
    /// The declared column name, or the decoded physical path.
    name: String,
    /// On-disk bytes.
    compressed_bytes: u64,
    /// Encoded bytes before compression.
    #[serde(skip_serializing_if = "Option::is_none")]
    uncompressed_bytes: Option<u64>,
    /// Uncompressed over compressed, when both are known and compressed is
    /// not zero.
    #[serde(skip_serializing_if = "Option::is_none")]
    compression_ratio: Option<f64>,
    /// Values in the column, including nulls.
    #[serde(skip_serializing_if = "Option::is_none")]
    value_count: Option<u64>,
    /// Compressed bytes per row, or per value when the footer names no row
    /// count.
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes_per_row: Option<f64>,
    /// The compression codec.
    #[serde(skip_serializing_if = "Option::is_none")]
    codec: Option<String>,
    /// The leaf column's physical type.
    #[serde(skip_serializing_if = "Option::is_none")]
    physical_data_type: Option<String>,
}

/// Read one file's `bytemass` stream and write its column treemap.
pub(super) fn run() -> Result<(), CliError> {
    let mut blob_name: Option<String> = None;
    let mut row_count = None;
    let mut columns = Vec::new();
    for value in crate::filter::values("format --html")? {
        let value = value?;
        let Some(name) = value
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            return Err(NOT_BYTEMASS.into());
        };
        if v1::name::parse_blob(&name).is_some() {
            let blob = v1::Blob::from_json(value)?;
            one_file(&mut blob_name, &name)?;
            row_count = blob.row_count.or(row_count);
        } else if let Some((service, locator, column_id)) = v1::Column::parse_name(&name) {
            let column = v1::Column::from_json(value)?;
            let parent = v1::name::blob(&service, &locator);
            one_file(&mut blob_name, &parent)?;
            let mass = column.mass.as_ref().ok_or(
                "a column record in format --html needs mass; run `pqbench bytemass` first",
            )?;
            columns.push(cell(&column, &column_id, mass));
        } else {
            return Err(NOT_BYTEMASS.into());
        }
    }
    if columns.is_empty() {
        return Err("bytemass stream has no columns".into());
    }
    let report = report(blob_name.as_deref().unwrap_or_default(), row_count, columns);
    crate::render::write(&page(&report)?)
}

const NOT_BYTEMASS: &str =
    "format --html reads one file's bytemass stream; run `pqbench bytemass` first";

/// Fail when the stream names a second file.
fn one_file(seen: &mut Option<String>, name: &str) -> Result<(), CliError> {
    match seen {
        Some(first) if first != name => Err(format!(
            "format --html draws one file's bytemass stream, got multiple files (`{first}` and `{name}`)"
        )
        .into()),
        Some(_) => Ok(()),
        None => {
            *seen = Some(name.to_string());
            Ok(())
        }
    }
}

/// One column's page cell.
fn cell(column: &v1::Column, column_id: &str, mass: &v1::Bytemass) -> ColumnCell {
    let compressed_bytes = mass.compressed_bytes.unwrap_or(0);
    ColumnCell {
        name: column
            .declared_column
            .clone()
            .unwrap_or_else(|| column_id.to_string()),
        compressed_bytes,
        uncompressed_bytes: mass.uncompressed_bytes,
        compression_ratio: if compressed_bytes > 0 {
            mass.uncompressed_bytes
                .map(|bytes| bytes as f64 / compressed_bytes as f64)
        } else {
            None
        },
        value_count: mass.value_count,
        bytes_per_row: mass.bytes_per_row.or(mass.bytes_per_value),
        codec: mass.codec.clone(),
        physical_data_type: column.physical_data_type.clone(),
    }
}

/// The page's report: the file's totals over its columns.
fn report(blob_name: &str, row_count: Option<u64>, columns: Vec<ColumnCell>) -> FileReport {
    let compressed_bytes = columns.iter().fold(0u64, |total, column| {
        total.saturating_add(column.compressed_bytes)
    });
    let uncompressed_bytes: Option<u64> = columns
        .iter()
        .map(|column| column.uncompressed_bytes)
        .try_fold(0u64, |total, bytes| {
            bytes.map(|bytes| total.saturating_add(bytes))
        });
    let compression_ratio = uncompressed_bytes
        .filter(|_| compressed_bytes > 0)
        .map(|bytes| bytes as f64 / compressed_bytes as f64);
    FileReport {
        title: title(blob_name),
        compressed_bytes,
        compression_ratio,
        row_count,
        columns,
    }
}

/// The file's display name: its decoded locator's basename.
fn title(blob_name: &str) -> String {
    let Some((_, locator)) = v1::name::parse_blob(blob_name) else {
        return blob_name.to_string();
    };
    locator
        .rsplit('/')
        .find(|segment| !segment.is_empty())
        .unwrap_or(blob_name)
        .to_string()
}

/// The self-contained page.
fn page(report: &FileReport) -> Result<String, CliError> {
    let title = html_escape(&report.title);
    let data = serde_json::to_string(report)?.replace('<', "\\u003c");
    let mut out = String::new();
    out.push_str("<!DOCTYPE html>\n<html>\n<head>\n<meta charset=\"utf-8\">\n<title>");
    out.push_str(&title);
    out.push_str("</title>\n<style>\n");
    out.push_str("body { font-family: sans-serif; margin: 0; background: #eeece9; }\n");
    out.push_str(
        "#title { text-align: center; font-size: 26px; padding: 12px; color: #332f2a; }\n",
    );
    out.push_str("h2 { font-size: 16px; color: #332f2a; margin: 8px 16px; }\n");
    out.push_str("main { padding: 0 16px 16px; }\n");
    out.push_str("svg { display: block; }\n");
    out.push_str(".cell rect { stroke: #a9a49d; stroke-width: 0.8px; }\n");
    out.push_str(".cell:hover rect { stroke: #332f2a; stroke-width: 1.6px; }\n");
    out.push_str(".label { fill: #332f2a; font-size: 13px; pointer-events: none; }\n");
    out.push_str("</style>\n</head>\n<body>\n<div id=\"title\">");
    out.push_str(&title);
    out.push_str("</div>\n<main>\n");
    out.push_str("<h2 id=\"heading\"></h2><svg id=\"map\"></svg>\n</main>\n");
    out.push_str("<script type=\"module\">\n");
    out.push_str(
        "import {hierarchy, treemap} from \"https://cdn.jsdelivr.net/npm/d3-hierarchy@3/+esm\";\n",
    );
    out.push_str("import {scaleLinear} from \"https://cdn.jsdelivr.net/npm/d3-scale@4/+esm\";\n");
    out.push_str("import {select} from \"https://cdn.jsdelivr.net/npm/d3-selection@3/+esm\";\n");
    out.push_str("const REPORT = ");
    out.push_str(&data);
    out.push_str(";\n");
    out.push_str(PAGE_SCRIPT);
    out.push_str("</script>\n</body>\n</html>\n");
    Ok(out)
}

const PAGE_SCRIPT: &str = r##"
function humanBytes(value) {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let size = value, unit = 0;
  while (size >= 1024 && unit < units.length - 1) { size /= 1024; unit += 1; }
  return (unit === 0 ? size.toFixed(0) : size.toFixed(1)) + " " + units[unit];
}
function ratioNote(column) {
  return column.compression_ratio == null ? "" : " · " + column.compression_ratio.toFixed(1) + "×";
}
function rowNote(column) {
  return column.bytes_per_row == null ? "" : " · " + column.bytes_per_row.toFixed(1) + " B/row";
}
function detail(column) {
  return humanBytes(column.compressed_bytes) + ratioNote(column) + rowNote(column);
}
function describe(column) {
  const parts = [column.name, humanBytes(column.compressed_bytes)];
  if (column.compression_ratio != null) parts.push(column.compression_ratio.toFixed(1) + "×");
  if (column.bytes_per_row != null) parts.push(column.bytes_per_row.toFixed(1) + " B/row");
  if (column.value_count != null) parts.push(column.value_count + " values");
  if (column.codec != null) parts.push(column.codec);
  if (column.physical_data_type != null) parts.push(column.physical_data_type);
  return parts.join(" · ");
}
function heading() {
  const parts = ["Columns (" + REPORT.columns.length + ")", humanBytes(REPORT.compressed_bytes)];
  if (REPORT.compression_ratio != null) parts.push(REPORT.compression_ratio.toFixed(1) + "×");
  if (REPORT.row_count != null) parts.push(REPORT.row_count + " rows");
  return parts.join(" · ");
}
function draw() {
  const width = 1600, height = 520;
  const svg = select("#map").attr("width", width).attr("height", height);
  svg.selectAll("*").remove();
  const items = REPORT.columns.map((column, index) => ({index, column}));
  const root = hierarchy({children: items}).sum(item =>
    item.children ? 0 : Math.max(item.column.compressed_bytes, 1));
  treemap().size([width, height]).paddingInner(1).paddingOuter(0)(root);
  const color = scaleLinear().domain([0, Math.max(root.value, 1)]).range(["#eef3ea", "#1f5e2a"]);
  const cell = svg.selectAll("g.cell").data(root.leaves()).join("g").attr("class", "cell")
    .attr("transform", item => `translate(${item.x0},${item.y0})`);
  cell.append("rect")
    .attr("width", item => Math.max(item.x1 - item.x0, 0))
    .attr("height", item => Math.max(item.y1 - item.y0, 0))
    .attr("fill", item => color(item.value));
  cell.append("title").text(item => describe(item.data.column));
  cell.filter(item => (item.x1 - item.x0) > 80 && (item.y1 - item.y0) > 24)
    .append("text")
    .selectAll("tspan")
    .data(item => [item.data.column.name, detail(item.data.column)])
    .join("tspan")
    .attr("x", 4)
    .attr("y", (text, index) => 15 + index * 14)
    .attr("class", "label")
    .text(text => text);
}
document.getElementById("heading").textContent = heading();
draw();
"##;

fn html_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            c => out.push(c),
        }
    }
    out
}
