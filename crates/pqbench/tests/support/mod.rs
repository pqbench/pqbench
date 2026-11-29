#![allow(dead_code)]

use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use parquet::data_type::Int64Type;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use serde_json::{json, Value};
use tempfile::TempDir;

/// A committed Parquet fixture: the sample file each end-to-end test reads.
///
/// The bytes are Parquet and nothing else, so they live with the crate that
/// reads them (`pqbench-parquet`), which is also the crate whose unit tests
/// assert on page and footer structure.
pub fn fixture(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../pqbench-parquet/tests/fixtures")
        .join(name)
}

pub fn write_parquet(path: &Path, rows: i64) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(parse_message_type("message data { REQUIRED INT64 id; }").unwrap());
    let mut writer =
        SerializedFileWriter::new(File::create(path).unwrap(), schema, Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    let values: Vec<_> = (0..rows).collect();
    column
        .typed::<Int64Type>()
        .write_batch(&values, None, None)
        .unwrap();
    column.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();
}

pub struct Fixture {
    pub directory: TempDir,
}

impl Fixture {
    pub fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let fixture = Self { directory };
        fs::create_dir(fixture.path().join("_delta_log")).unwrap();
        write_parquet(&fixture.path().join("part=a/old file.parquet"), 2);
        write_parquet(&fixture.path().join("part=b/kept.parquet"), 5);
        write_parquet(&fixture.path().join("part=a/added.parquet"), 9);
        fixture.commit(
            0,
            &[
                json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
                metadata(json!({})),
                fixture.add("part=a/old file.parquet", "a", 2),
                fixture.add("part=b/kept.parquet", "b", 5),
            ],
        );
        fixture.commit(
            1,
            &[
                remove("part=a/old file.parquet"),
                fixture.add("part=a/added.parquet", "a", 9),
            ],
        );
        fixture
    }

    pub fn path(&self) -> &Path {
        self.directory.path()
    }

    pub fn add(&self, path: &str, partition: &str, rows: i64) -> Value {
        json!({"add": {
            "path": path.replace(' ', "%20"),
            "partitionValues": {"part": partition},
            "size": fs::metadata(self.path().join(path)).unwrap().len(),
            "modificationTime": 0,
            "dataChange": true,
            "stats": json!({
                "numRecords": rows,
                "minValues": {"id": 0},
                "maxValues": {"id": rows - 1},
                "nullCount": {"id": 0},
                "tightBounds": true
            }).to_string()
        }})
    }

    pub fn commit(&self, version: u64, actions: &[Value]) {
        let mut text = actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        text.push('\n');
        fs::write(
            self.path().join(format!("_delta_log/{version:020}.json")),
            text,
        )
        .unwrap();
    }

    /// Write the table's checkpoint at its current version, with the kernel
    /// that reads it, so the reader's view is checked against a writer it does
    /// not share code with. A checkpoint write reads the log from inside the
    /// write, so the engine needs an executor whose workers are free: its own
    /// multi-threaded runtime, not the single background thread a read uses.
    #[cfg(feature = "delta")]
    pub async fn checkpoint(&self) {
        use delta_kernel::object_store::local::LocalFileSystem;
        use delta_kernel::Snapshot;
        use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
        use delta_kernel_default_engine::DefaultEngineBuilder;

        let url = url::Url::from_directory_path(self.path()).unwrap();
        let executor =
            std::sync::Arc::new(TokioMultiThreadExecutor::new_owned_runtime(None, None).unwrap());
        let engine = DefaultEngineBuilder::new(std::sync::Arc::new(LocalFileSystem::new()))
            .with_task_executor(executor)
            .build();
        tokio::task::spawn_blocking(move || {
            let snapshot = Snapshot::builder_for(url.as_str())
                .build(&engine)
                .expect("the fixture is a readable table");
            snapshot
                .checkpoint(&engine, None)
                .expect("the fixture checkpoints");
        })
        .await
        .unwrap();
    }
}

pub fn metadata(configuration: Value) -> Value {
    json!({"metaData": {
        "id": "967e1749-2635-481d-a114-897e027d7000",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": json!({"type": "struct", "fields": [
            {"name":"id","type":"long","nullable":false,"metadata":{}},
            {"name":"part","type":"string","nullable":true,"metadata":{}}
        ]}).to_string(),
        "partitionColumns": ["part"],
        "configuration": configuration,
        "createdTime": 1_760_000_000_000i64
    }})
}

/// A `remove` action for `path`, with the size the log records for it.
pub fn remove(path: &str) -> Value {
    json!({"remove": {
        "path": path.replace(' ', "%20"),
        "size": 100,
        "deletionTimestamp": 1,
        "dataChange": true
    }})
}
