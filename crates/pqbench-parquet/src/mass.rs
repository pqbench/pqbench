//! Fold a bytemass stream into one row per table column.
//!
//! `list columns` measures files and writes `v1::Blob` and `v1::Column` lines.
//! Each `Column` carries the size and storage class of the file it was measured
//! in, so this module folds the `Column` lines on their own: it does not read
//! Parquet, it groups the measured columns by their table and column path,
//! weights each by the inverse of its `sample_rate`, and estimates the storage
//! cost from the file facts each column carries. The rows are a command
//! document (no addressable name), not a resource.

use std::collections::BTreeMap;
use std::fmt;

use serde::Deserialize;

use crate::price::{object_storage, storage_prices, GIBIBYTE};
use crate::v1;
pub use crate::v1::StorageTierCost;

/// One table column's estimated mass over the files that measured it.
///
/// Each additive field is scaled by the inverse of the record's `sample_rate`,
/// so a `sample files` stream estimates the table rather than the sample.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ColumnMass {
    /// `catalogs/{catalog}/schemas/{schema}/tables/{table}`.
    pub table: String,
    /// The column path in schema form.
    pub column: String,
    /// Estimated on-disk (compressed) bytes.
    pub compressed_bytes: u64,
    /// Estimated encoded bytes before compression, when every measurement
    /// reported them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uncompressed_bytes: Option<u64>,
    /// Estimated footer and trailer bytes of the files that measured the
    /// column, when every measurement reported them. The footer is a file fact,
    /// so a column's fold counts it once per measured file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub footer_bytes: Option<u64>,
    /// Estimated bytes outside every column chunk (footer, page indexes, bloom
    /// filters, key-value metadata) across the measured files, when every
    /// measurement reported them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unaccounted_bytes: Option<u64>,
    /// Estimated values in the column (including nulls).
    pub value_count: u64,
    /// [`Self::compressed_bytes`] divided by [`Self::value_count`].
    #[serde(default)]
    pub bytes_per_value: f64,
    /// Uncompressed bytes over compressed bytes, when every measurement
    /// reported both. Above 1 means the bytes did compress.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compression_ratio: Option<f64>,
    /// Estimated distinct files that measured the column.
    #[serde(default)]
    pub file_count: u64,
    /// The distinct storage classes behind those files, when known.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub storage_classes: Vec<String>,
    /// The candidate monthly storage costs, apportioned by the column's bytes
    /// in each class: one per class, and one per access sub-tier for a class
    /// that prices by access. A class whose files are not all priced is
    /// omitted, and the list is empty when no file is priced.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub storage_costs: Vec<StorageTierCost>,
}

impl ColumnMass {
    /// The row a document value carries, recognized by its shape: a table name,
    /// a column path, the measured bytes, and the values. A value without those
    /// is not a summarized column.
    pub fn from_document(value: &serde_json::Value) -> Option<Self> {
        let row: Self = Self::deserialize(value).ok()?;
        crate::v1::Table::parse_name(&row.table)?;
        (!row.column.is_empty()).then_some(row)
    }

    /// The monthly cost as a `(first, last)` range, when every storage class in
    /// [`Self::storage_classes`] has a price. Classes add; a class's access
    /// sub-tiers range.
    pub fn cost_range(&self) -> Option<(f64, f64)> {
        if self.storage_classes.is_empty() {
            return None;
        }
        let mut first = 0.0;
        let mut last = 0.0;
        for class in &self.storage_classes {
            let mut prices = self
                .storage_costs
                .iter()
                .filter(|tier| &tier.storage_class == class)
                .map(|tier| tier.cost_per_month);
            let low = prices.next()?;
            let (low, high) = prices.fold((low, low), |(low, high), price| {
                (low.min(price), high.max(price))
            });
            first += low;
            last += high;
        }
        Some((first, last))
    }
}

/// Errors summarizing a column stream.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// A record carried a `sample_rate` outside `(0, 1]`.
    SampleRate {
        /// The rate the record carried.
        sample_rate: f64,
    },
    /// A column named a table that is not a `catalogs/…/tables/…` name.
    TableName {
        /// The name the column carried.
        table: String,
    },
    /// A weighted total overflowed `u64` (or is not finite).
    Overflow {
        /// Which total overflowed.
        field: &'static str,
    },
    /// The stream measured one column in one file twice.
    Duplicate {
        /// The column name.
        column: String,
        /// The blob name.
        blob: String,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::SampleRate { sample_rate } => {
                write!(f, "a sample_rate must be in (0, 1], not {sample_rate}")
            }
            Error::TableName { table } => write!(
                f,
                "a column names `{table}`, not a catalogs/…/schemas/…/tables/… name"
            ),
            Error::Overflow { field } => write!(f, "the weighted {field} overflowed u64"),
            Error::Duplicate { column, blob } => {
                write!(f, "`{column}` was measured twice in `{blob}`")
            }
        }
    }
}

impl std::error::Error for Error {}

/// Fold an iterator of measured columns into one row per table column, sorted
/// by table and then by column.
///
/// The columns are folded as they arrive: the accumulator keeps one entry per
/// table column, never the records themselves. Each column must carry its
/// `table`, and the size and storage class of the file it was measured in
/// (`list columns` through `bytemass` sets them), so the fold prices storage
/// without a separate file record.
///
/// # Errors
/// Fails when the stream yields an error, when a column carries a `sample_rate`
/// outside `(0, 1]`, when it names a table that is not canonical, or when a
/// weighted total does not fit in `u64`.
pub fn summarize_columns<S, E>(columns: S) -> Result<Vec<ColumnMass>, SummarizeError<E>>
where
    S: IntoIterator<Item = Result<v1::Column, E>>,
{
    let mut summary = ColumnSummary::new();
    for column in columns {
        let column = column.map_err(SummarizeError::Stream)?;
        summary
            .add_column(&column)
            .map_err(SummarizeError::Summary)?;
    }
    summary.into_rows().map_err(SummarizeError::Summary)
}

/// Why a measurement stream did not summarize.
#[derive(Debug)]
#[non_exhaustive]
pub enum SummarizeError<E> {
    /// The stream yielded an error.
    Stream(E),
    /// A record could not be folded.
    Summary(Error),
}

impl<E: fmt::Display> fmt::Display for SummarizeError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stream(error) => error.fmt(f),
            Self::Summary(error) => error.fmt(f),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for SummarizeError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Stream(error) => Some(error),
            Self::Summary(error) => Some(error),
        }
    }
}

/// One measured column's facts, weighted by the inverse of its sample rate.
struct ColumnMeasurements {
    compressed_bytes: f64,
    uncompressed_bytes: Option<f64>,
    footer_bytes: Option<f64>,
    unaccounted_bytes: Option<f64>,
    value_count: f64,
}

/// Weight each measurement a column reports; a fact it does not report stays
/// absent, so a partial fold can tell the difference from a zero.
fn weight_measurements(
    mass: Option<&v1::Bytemass>,
    weight: f64,
) -> Result<ColumnMeasurements, Error> {
    let compressed_bytes = weighted(
        mass.and_then(|mass| mass.compressed_bytes).unwrap_or(0),
        weight,
        "compressed_bytes",
    )?;
    let uncompressed_bytes = match mass.and_then(|mass| mass.uncompressed_bytes) {
        Some(bytes) => Some(weighted(bytes, weight, "uncompressed_bytes")?),
        None => None,
    };
    let footer_bytes = match mass.map(|mass| mass.footer_bytes) {
        Some(bytes) if bytes > 0 => Some(weighted(bytes, weight, "footer_bytes")?),
        _ => None,
    };
    let unaccounted_bytes = match mass.map(|mass| mass.unaccounted_bytes) {
        Some(bytes) if bytes > 0 => Some(weighted(bytes, weight, "unaccounted_bytes")?),
        _ => None,
    };
    let value_count = weighted(
        mass.and_then(|mass| mass.value_count).unwrap_or(0),
        weight,
        "value_count",
    )?;
    Ok(ColumnMeasurements {
        compressed_bytes,
        uncompressed_bytes,
        footer_bytes,
        unaccounted_bytes,
        value_count,
    })
}

/// A summary being folded, one column at a time.
///
/// The fold keeps one accumulator per table column, never the input records, so
/// its memory is bounded by the distinct (column, file) pairs rather than by the
/// stream's length.
#[derive(Default)]
pub struct ColumnSummary {
    tables: BTreeMap<String, TableBytes>,
}

impl ColumnSummary {
    /// An empty summary.
    pub fn new() -> Self {
        Self::default()
    }

    /// Fold one measured column.
    ///
    /// # Errors
    /// Fails when the column carries a `sample_rate` outside `(0, 1]`, names a
    /// table that is not canonical, or a weighted total overflows `u64`.
    pub fn add_column(&mut self, column: &v1::Column) -> Result<(), Error> {
        let Some((service, locator, path)) = v1::Column::parse_name(&column.name) else {
            return Ok(());
        };
        let blob = v1::name::blob(&service, &locator);
        let Some(table) = resolve_table(column, &blob)? else {
            return Ok(());
        };
        let weight = sample_weight(column.sample_rate)?;
        let measured = weight_measurements(column.mass.as_ref(), weight)?;
        let class = column_class(column, &blob);
        let table = self.tables.entry(table).or_default();
        table.blobs.entry(blob.clone()).or_insert(FileFacts {
            size_bytes: column.size_bytes,
            storage_class: column.storage_class.clone(),
            weight,
        });
        let total = table.columns.entry(path).or_default();
        if total.blobs.contains_key(&blob) {
            return Err(Error::Duplicate {
                column: column.name.clone(),
                blob,
            });
        }
        let bytes = measured.compressed_bytes;
        total.compressed_bytes += bytes;
        total.uncompressed.add(measured.uncompressed_bytes);
        total.footer.add(measured.footer_bytes);
        total.unaccounted.add(measured.unaccounted_bytes);
        total.value_count += measured.value_count;
        let file = total.blobs.entry(blob).or_default();
        file.bytes += bytes;
        file.weight = weight;
        if let Some(class) = class {
            *total.class_bytes.entry(class.clone()).or_default() += bytes;
            *table.class_bytes.entry(class).or_default() += bytes;
        }
        Ok(())
    }

    /// The rows, sorted by table and then by column.
    ///
    /// # Errors
    /// Fails when a weighted total does not fit in `u64`.
    pub fn into_rows(self) -> Result<Vec<ColumnMass>, Error> {
        let capacity: usize = self.tables.values().map(|table| table.columns.len()).sum();
        let mut rows = Vec::with_capacity(capacity);
        for (name, table) in self.tables {
            let costs = table_class_costs(&table.blobs)?;
            for (column, mass) in table.columns {
                let compressed_bytes = round(mass.compressed_bytes, "compressed_bytes")?;
                let value_count = round(mass.value_count, "value_count")?;
                let uncompressed_bytes = (!mass.uncompressed.incomplete)
                    .then(|| round(mass.uncompressed.bytes, "uncompressed_bytes"))
                    .transpose()?;
                let footer_bytes = (!mass.footer.incomplete)
                    .then(|| round(mass.footer.bytes, "footer_bytes"))
                    .transpose()?;
                let unaccounted_bytes = (!mass.unaccounted.incomplete)
                    .then(|| round(mass.unaccounted.bytes, "unaccounted_bytes"))
                    .transpose()?;
                rows.push(ColumnMass {
                    table: name.clone(),
                    column,
                    compressed_bytes,
                    uncompressed_bytes,
                    footer_bytes,
                    unaccounted_bytes,
                    value_count,
                    bytes_per_value: if value_count > 0 {
                        compressed_bytes as f64 / value_count as f64
                    } else {
                        0.0
                    },
                    compression_ratio: uncompressed_bytes.and_then(|bytes| {
                        (compressed_bytes > 0).then(|| bytes as f64 / compressed_bytes as f64)
                    }),
                    file_count: round(count_files(&mass.blobs)?, "file_count")?,
                    storage_classes: mass.class_bytes.keys().cloned().collect(),
                    storage_costs: column_costs(&mass.class_bytes, &table.class_bytes, &costs),
                });
            }
        }
        Ok(rows)
    }
}

/// What a fold keeps of one file: its size and class price the table, and its
/// weight counts the file behind a column.
struct FileFacts {
    size_bytes: Option<u64>,
    storage_class: Option<String>,
    weight: f64,
}

/// What one column read from one file: the column's bytes there, and the
/// weight the file counts for.
#[derive(Default)]
struct MeasuredFile {
    bytes: f64,
    weight: f64,
}

/// The number of records one kept record stands for: the inverse of its
/// `sample_rate`, one when unsampled.
fn sample_weight(sample_rate: Option<f64>) -> Result<f64, Error> {
    match sample_rate {
        None => Ok(1.0),
        Some(rate) if rate > 0.0 && rate <= 1.0 => {
            let weight = rate.recip();
            if weight.is_finite() {
                Ok(weight)
            } else {
                Err(Error::Overflow {
                    field: "sample_rate",
                })
            }
        }
        Some(sample_rate) => Err(Error::SampleRate { sample_rate }),
    }
}

/// One measurement scaled by its weight.
fn weighted(value: u64, weight: f64, field: &'static str) -> Result<f64, Error> {
    let value = weight * value as f64;
    if value.is_finite() {
        Ok(value)
    } else {
        Err(Error::Overflow { field })
    }
}

/// A summed f64 total that must fit in `u64`.
fn round(value: f64, field: &'static str) -> Result<u64, Error> {
    let rounded = value.round();
    if rounded.is_finite() && rounded < u64::MAX as f64 {
        Ok(rounded as u64)
    } else {
        Err(Error::Overflow { field })
    }
}

/// A summed total that must fit in `u64`, and whether a measurement omitted
/// it. A field some measurement never reported is absent from the fold rather
/// than undercounted.
#[derive(Default)]
struct KnownSum {
    bytes: f64,
    incomplete: bool,
}

impl KnownSum {
    fn add(&mut self, bytes: Option<f64>) {
        match bytes {
            Some(bytes) => self.bytes += bytes,
            None => self.incomplete = true,
        }
    }
}

/// What one column adds up to while a table is folded, weighted to the table.
#[derive(Default)]
struct ColumnBytes {
    compressed_bytes: f64,
    uncompressed: KnownSum,
    footer: KnownSum,
    unaccounted: KnownSum,
    value_count: f64,
    /// What each measured file contributed.
    blobs: BTreeMap<String, MeasuredFile>,
    /// Compressed bytes per storage class.
    class_bytes: BTreeMap<String, f64>,
}

/// What one table's columns add up to while the rows are built.
#[derive(Default)]
struct TableBytes {
    columns: BTreeMap<String, ColumnBytes>,
    /// The size, class, and weight of each file the table measured.
    blobs: BTreeMap<String, FileFacts>,
    /// Compressed bytes per storage class: the column cost denominator.
    class_bytes: BTreeMap<String, f64>,
}

/// The storage class a column's file is priced in, when it is S3 object
/// storage. A local path has no class, and S3 omits `STANDARD`.
fn column_class(column: &v1::Column, blob: &str) -> Option<String> {
    let (service, _) = v1::name::parse_blob(blob)?;
    if !object_storage(&service) {
        return None;
    }
    Some(
        column
            .storage_class
            .clone()
            .unwrap_or_else(|| "STANDARD".to_string()),
    )
}

/// The files of one storage class, and whether every one of them has a size.
struct ClassFiles {
    gigabytes: f64,
    complete: bool,
}

/// The monthly cost of each class's files, by class. A class is absent when a
/// file of that class is not a priced S3 object (no size, unknown class).
///
/// Prices are the us-east-1 list prices, first tier: no volume discount, no
/// request or retrieval charge.
fn table_class_costs(
    blobs: &BTreeMap<String, FileFacts>,
) -> Result<BTreeMap<String, Vec<StorageTierCost>>, Error> {
    let mut files: BTreeMap<String, ClassFiles> = BTreeMap::new();
    for (blob, facts) in blobs {
        let Some((service, _)) = v1::name::parse_blob(blob) else {
            continue;
        };
        // Only object storage has a monthly bill; a path on disk does not.
        if !object_storage(&service) {
            continue;
        }
        // S3 omits the class of a STANDARD object; absent means STANDARD.
        let class = facts.storage_class.as_deref().unwrap_or("STANDARD");
        if storage_prices(class).is_none() {
            continue;
        }
        let total = files.entry(class.to_string()).or_insert(ClassFiles {
            gigabytes: 0.0,
            complete: true,
        });
        match facts.size_bytes {
            Some(size) => {
                total.gigabytes += facts.weight * size as f64 / GIBIBYTE;
                if !total.gigabytes.is_finite() {
                    return Err(Error::Overflow {
                        field: "size_bytes",
                    });
                }
            }
            None => total.complete = false,
        }
    }
    let mut costs = BTreeMap::new();
    for (class, files) in files {
        if !files.complete {
            continue;
        }
        let prices = storage_prices(&class).expect("the class was priced when it was recorded");
        costs.insert(
            class.clone(),
            prices
                .iter()
                .map(|(tier, price)| StorageTierCost {
                    storage_class: class.clone(),
                    access_tier: tier.map(str::to_string),
                    dollars_per_gibibyte_per_month: *price,
                    cost_per_month: files.gigabytes * price,
                })
                .collect(),
        );
    }
    Ok(costs)
}

/// A column's share of each class's cost, by the column's bytes in that class.
/// Each map holds compressed bytes per storage class. This is an estimate: it
/// ignores which files each column spans, so schema evolution between files
/// makes the split approximate (the table total is still right).
fn column_costs(
    column: &BTreeMap<String, f64>,
    table: &BTreeMap<String, f64>,
    costs: &BTreeMap<String, Vec<StorageTierCost>>,
) -> Vec<StorageTierCost> {
    let mut out = Vec::new();
    for (class, bytes) in column {
        let Some(tiers) = costs.get(class) else {
            continue;
        };
        let total = table.get(class).copied().unwrap_or(0.0);
        if total <= 0.0 {
            continue;
        }
        let share = bytes / total;
        out.extend(tiers.iter().map(|tier| StorageTierCost {
            storage_class: tier.storage_class.clone(),
            access_tier: tier.access_tier.clone(),
            dollars_per_gibibyte_per_month: tier.dollars_per_gibibyte_per_month,
            cost_per_month: tier.cost_per_month * share,
        }));
    }
    out
}

/// The estimated number of distinct files behind a column: each measured file
/// counts for the inverse of its `sample_rate`.
fn count_files(blobs: &BTreeMap<String, MeasuredFile>) -> Result<f64, Error> {
    let mut count = 0.0;
    for file in blobs.values() {
        count += file.weight;
    }
    if count.is_finite() {
        Ok(count)
    } else {
        Err(Error::Overflow {
            field: "file_count",
        })
    }
}

/// The table a measurement names: the table-file's table, or the local table a
/// bare path takes (the data model gives a path-read table `local.local`).
fn resolve_table(column: &v1::Column, blob: &str) -> Result<Option<String>, Error> {
    let table = match column.table.clone() {
        Some(table) => table,
        None => {
            let Some(uri) = v1::name::blob_uri(blob) else {
                return Ok(None);
            };
            v1::name::local_table(&uri)
        }
    };
    if v1::Table::parse_name(&table).is_none() {
        return Err(Error::TableName { table });
    }
    Ok(Some(table))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v1::name;

    fn blob(uri: &str) -> v1::Blob {
        v1::Blob {
            name: name::blob_name(uri),
            size_bytes: Some(40),
            storage_class: Some("STANDARD".into()),
            ..v1::Blob::default()
        }
    }

    fn column(
        file: &v1::Blob,
        table: Option<&str>,
        column: &str,
        bytes: u64,
        values: u64,
    ) -> v1::Column {
        let (service, locator) = name::parse_blob(&file.name).expect("a blob name");
        v1::Column {
            name: name::column(&service, &locator, column),
            table: table.map(str::to_string),
            sample_rate: file.sample_rate,
            size_bytes: file.size_bytes,
            storage_class: file.storage_class.clone(),
            mass: Some(v1::Bytemass {
                compressed_bytes: Some(bytes),
                uncompressed_bytes: Some(bytes * 3),
                value_count: Some(values),
                ..v1::Bytemass::default()
            }),
            ..v1::Column::default()
        }
    }

    const TABLE: &str = "catalogs/tpch/schemas/sf1/tables/lineitem";

    /// The slice form the tests use: the same fold, one column at a time.
    fn summarize(columns: &[v1::Column]) -> Result<Vec<ColumnMass>, Error> {
        let mut summary = ColumnSummary::new();
        for column in columns {
            summary.add_column(column)?;
        }
        summary.into_rows()
    }

    /// The file's metadata overhead adds up across the files that measured the
    /// column, weighted like its other additive quantities, and stays absent
    /// when a measurement did not report it.
    #[test]
    fn metadata_overhead_sums_across_files() {
        let first = blob("s3://lake/lineitem/part-0.parquet");
        let second = blob("s3://lake/lineitem/part-1.parquet");
        let with = |file: &v1::Blob, footer_bytes: u64, unaccounted_bytes: u64| {
            let mut column = column(file, Some(TABLE), "id", 4, 1);
            if let Some(mass) = column.mass.as_mut() {
                mass.footer_bytes = footer_bytes;
                mass.unaccounted_bytes = unaccounted_bytes;
            }
            column
        };

        let rows = summarize(&[with(&first, 1_000, 3_000), with(&second, 2_000, 4_000)]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].footer_bytes, Some(3_000));
        assert_eq!(rows[0].unaccounted_bytes, Some(7_000));

        // A sampled file counts for the inverse of its rate, like the bytes do.
        let sampled = v1::Blob {
            sample_rate: Some(0.5),
            ..blob("s3://lake/lineitem/part-2.parquet")
        };
        let rows = summarize(&[with(&sampled, 1_000, 3_000)]).unwrap();
        assert_eq!(rows[0].footer_bytes, Some(2_000));
        assert_eq!(rows[0].unaccounted_bytes, Some(6_000));

        // A record from a source that measured no footer leaves the estimate
        // absent rather than undercounting it.
        let rows = summarize(&[
            with(&first, 1_000, 3_000),
            column(&second, Some(TABLE), "id", 4, 1),
        ])
        .unwrap();
        assert_eq!(rows[0].footer_bytes, None);
        assert_eq!(rows[0].unaccounted_bytes, None);
    }

    #[test]
    fn weights_a_sampled_column_to_the_table() {
        let file = v1::Blob {
            sample_rate: Some(0.25),
            ..blob("s3://lake/lineitem/part-0.parquet")
        };
        let rows = summarize(&[column(&file, Some(TABLE), "l_comment", 8, 10)]).unwrap();

        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.table, TABLE);
        assert_eq!(row.column, "l_comment");
        assert_eq!(row.compressed_bytes, 32);
        assert_eq!(row.uncompressed_bytes, Some(96));
        assert_eq!(row.value_count, 40);
        assert_eq!(row.bytes_per_value, 0.8);
        assert_eq!(row.compression_ratio, Some(3.0));
        assert_eq!(row.file_count, 4);
        assert_eq!(row.storage_classes, vec!["STANDARD".to_string()]);
        let cost = &row.storage_costs[0];
        assert_eq!(cost.storage_class, "STANDARD");
        assert_eq!(cost.dollars_per_gibibyte_per_month, 0.023);
        let expected = 160.0 / GIBIBYTE * 0.023;
        assert!((cost.cost_per_month - expected).abs() < 1e-18);
    }

    #[test]
    fn weights_each_file_by_its_own_sample_rate() {
        let first = v1::Blob {
            sample_rate: Some(0.25),
            ..blob("s3://lake/lineitem/part-0.parquet")
        };
        let second = v1::Blob {
            sample_rate: Some(0.5),
            ..blob("s3://lake/lineitem/part-1.parquet")
        };
        let rows = summarize(&[
            column(&first, Some(TABLE), "l_comment", 5, 10),
            column(&second, Some(TABLE), "l_comment", 10, 10),
        ])
        .unwrap();

        let row = &rows[0];
        assert_eq!(row.compressed_bytes, 40);
        assert_eq!(row.value_count, 60);
        assert_eq!(row.file_count, 6);
    }

    #[test]
    fn prices_intelligent_tiering_by_access_sub_tier() {
        let mut file = blob("s3://lake/part-0.parquet");
        file.size_bytes = Some(GIBIBYTE as u64);
        file.storage_class = Some("INTELLIGENT_TIERING".into());
        let rows = summarize(&[column(&file, Some(TABLE), "id", 4, 1)]).unwrap();

        let costs = &rows[0].storage_costs;
        assert_eq!(costs.len(), 5, "{costs:?}");
        let tiers: Vec<&str> = costs
            .iter()
            .map(|cost| cost.access_tier.as_deref().unwrap_or(""))
            .collect();
        assert_eq!(
            tiers,
            vec![
                "FREQUENT_ACCESS",
                "INFREQUENT_ACCESS",
                "ARCHIVE_INSTANT_ACCESS",
                "ARCHIVE_ACCESS",
                "DEEP_ARCHIVE_ACCESS",
            ]
        );
        for (cost, expected) in costs.iter().zip([0.023, 0.0125, 0.004, 0.0036, 0.00099]) {
            assert!((cost.dollars_per_gibibyte_per_month - expected).abs() < 1e-12);
        }
    }

    #[test]
    fn prices_each_column_in_its_own_storage_class() {
        let mut standard = blob("s3://lake/orders/part-0.parquet");
        standard.size_bytes = Some(2 * GIBIBYTE as u64);
        let mut glacier = blob("s3://lake/orders/part-1.parquet");
        glacier.size_bytes = Some(GIBIBYTE as u64);
        glacier.storage_class = Some("GLACIER".into());

        let rows = summarize(&[
            column(&standard, Some(TABLE), "id", 10, 10),
            column(&glacier, Some(TABLE), "note", 10, 10),
        ])
        .unwrap();

        let id = rows.iter().find(|row| row.column == "id").unwrap();
        let note = rows.iter().find(|row| row.column == "note").unwrap();
        assert_eq!(id.storage_costs.len(), 1, "{:?}", id.storage_costs);
        assert_eq!(id.storage_costs[0].storage_class, "STANDARD");
        assert!((id.storage_costs[0].cost_per_month - 2.0 * 0.023).abs() < 1e-12);
        assert_eq!(note.storage_costs.len(), 1, "{:?}", note.storage_costs);
        assert_eq!(note.storage_costs[0].storage_class, "GLACIER");
        assert!((note.storage_costs[0].cost_per_month - 0.0036).abs() < 1e-12);
    }

    #[test]
    fn prices_s3a_like_s3() {
        let mut file = blob("s3a://lake/part-0.parquet");
        file.size_bytes = Some(GIBIBYTE as u64);
        let rows = summarize(&[column(&file, Some(TABLE), "id", 4, 1)]).unwrap();

        assert_eq!(rows[0].storage_classes, vec!["STANDARD".to_string()]);
        assert_eq!(rows[0].storage_costs.len(), 1);
        assert!((rows[0].storage_costs[0].cost_per_month - 0.023).abs() < 1e-12);
    }

    #[test]
    fn leaves_a_class_unpriced_when_a_file_has_no_size() {
        let mut without_size = blob("s3://lake/orders/part-0.parquet");
        without_size.size_bytes = None;
        let mut glacier = blob("s3://lake/orders/part-1.parquet");
        glacier.size_bytes = Some(GIBIBYTE as u64);
        glacier.storage_class = Some("GLACIER".into());

        let rows = summarize(&[
            column(&without_size, Some(TABLE), "id", 10, 10),
            column(&glacier, Some(TABLE), "note", 10, 10),
        ])
        .unwrap();

        let id = rows.iter().find(|row| row.column == "id").unwrap();
        let note = rows.iter().find(|row| row.column == "note").unwrap();
        assert!(id.storage_costs.is_empty(), "{:?}", id.storage_costs);
        assert_eq!(note.storage_costs.len(), 1);
    }

    #[test]
    fn leaves_a_local_file_unpriced() {
        let file = blob("/lake/local.parquet");
        let rows = summarize(&[column(&file, None, "id", 4, 1)]).unwrap();

        assert_eq!(
            rows[0].table,
            "catalogs/local/schemas/local/tables/local.parquet"
        );
        assert!(rows[0].storage_costs.is_empty());
        assert!(rows[0].storage_classes.is_empty());
    }

    #[test]
    fn rejects_a_sample_rate_outside_the_unit_interval() {
        let mut file = blob("/lake/part-0.parquet");
        file.sample_rate = Some(2.0);
        let error = summarize(&[column(&file, Some(TABLE), "id", 4, 1)])
            .unwrap_err()
            .to_string();
        assert!(error.contains("sample_rate"), "{error}");
    }

    #[test]
    fn rejects_a_table_name_that_is_not_canonical() {
        let file = blob("/lake/part-0.parquet");
        let error = summarize(&[column(&file, Some("orders"), "id", 4, 1)])
            .unwrap_err()
            .to_string();
        assert!(error.contains("orders"), "{error}");
    }

    #[test]
    fn rejects_a_weighted_total_that_does_not_fit() {
        let mut file = blob("s3://lake/part-0.parquet");
        file.sample_rate = Some(1e-9);
        let mut column = column(&file, Some(TABLE), "id", u64::MAX / 4, 1);
        column.sample_rate = file.sample_rate;
        let error = summarize(&[column]).unwrap_err().to_string();
        assert!(error.contains("overflow"), "{error}");
    }

    #[test]
    fn rejects_a_weight_that_is_not_finite() {
        let mut file = blob("s3://lake/part-0.parquet");
        file.sample_rate = Some(1e-320);
        let error = summarize(&[column(&file, Some(TABLE), "id", 4, 1)])
            .unwrap_err()
            .to_string();
        assert!(error.contains("overflow"), "{error}");
    }

    #[test]
    fn reads_a_row_only_when_it_carries_the_measured_fields() {
        let minimal = serde_json::json!({
            "table": TABLE,
            "column": "id",
        });
        assert_eq!(ColumnMass::from_document(&minimal), None);

        let row = ColumnMass {
            table: TABLE.into(),
            column: "id".into(),
            compressed_bytes: 4,
            value_count: 1,
            bytes_per_value: 4.0,
            file_count: 1,
            ..ColumnMass::default()
        };
        let value = serde_json::to_value(&row).unwrap();
        assert_eq!(ColumnMass::from_document(&value), Some(row));
    }
    #[test]
    fn prices_a_column_from_the_file_facts_it_carries() {
        let mut file = blob("s3://lake/lineitem/part-0.parquet");
        file.size_bytes = Some(GIBIBYTE as u64);
        let rows = summarize(&[column(&file, Some(TABLE), "l_comment", 8, 10)]).unwrap();

        assert_eq!(rows[0].storage_classes, vec!["STANDARD".to_string()]);
        assert_eq!(rows[0].file_count, 1);
        assert!((rows[0].storage_costs[0].cost_per_month - 0.023).abs() < 1e-12);
    }
}
