#![cfg(feature = "delta")]

use crate::common;
use crate::support;

use futures_util::TryStreamExt;
use pqbench::table::{self, LoadRequest};
use pqbench::v1::TableFormat;
use serde_json::json;
use support::{metadata, remove, write_parquet, Fixture};

fn load_request(uri: impl Into<String>, version: Option<u64>) -> LoadRequest {
    LoadRequest::new(uri, version)
}

#[tokio::test]
async fn load_emits_only_active_files() {
    let fixture = Fixture::new();
    let info = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    assert_eq!(info.format, TableFormat::Delta);
    assert_eq!(info.snapshot_version, 1);
    let mut paths: Vec<_> = info.files.iter().map(|file| file.path.as_str()).collect();
    paths.sort_unstable();
    assert_eq!(paths, ["part=a/added.parquet", "part=b/kept.parquet"]);
    let mut row_count = 0;
    for file in &info.files {
        for column in common::columns(&file.uri().unwrap()).await {
            row_count += column.mass.and_then(|mass| mass.value_count).unwrap_or(0);
        }
    }
    assert_eq!(row_count, 14);
}

/// Spark writes a bare `NULL` as a `void` column. Delta leaves the type
/// undefined, so a reader must not fail resolving the snapshot: the table loads
/// its files and keeps the column in the declared schema.
#[tokio::test]
async fn load_reads_a_void_column() {
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("_delta_log");
    std::fs::create_dir(&log).unwrap();
    write_parquet(&directory.path().join("data.parquet"), 1);
    let size = std::fs::metadata(directory.path().join("data.parquet"))
        .unwrap()
        .len();
    let schema = json!({
        "type": "struct",
        "fields": [
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "note", "type": "void", "nullable": true, "metadata": {}}
        ]
    });
    let commit = format!(
        "{}\n{}\n{}\n",
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({"metaData": {
            "id": "5b0f6a3e-2f7d-4f43-9a55-8f0c0c1d2e3f",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(),
            "partitionColumns": [],
            "configuration": {},
            "createdTime": 1_760_000_000_000i64
        }}),
        json!({"add": {
            "path": "data.parquet",
            "size": size,
            "partitionValues": {},
            "modificationTime": 1_760_000_000_000i64,
            "dataChange": true
        }})
    );
    std::fs::write(log.join("00000000000000000000.json"), commit).unwrap();

    let info = table::load(
        common::lake(),
        &load_request(directory.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    assert_eq!(info.format, TableFormat::Delta);
    assert_eq!(info.files.len(), 1);
    let columns: Vec<_> = info
        .columns
        .iter()
        .map(|column| (column.column.as_str(), column.data_type.as_deref()))
        .collect();
    assert_eq!(columns, [("id", Some("long")), ("note", Some("void"))]);
}

/// The commit stream reads the log for commit times: each commit arrives with
/// its version, its time and the `commitInfo` the log stored, and no action, so
/// nothing grows with a commit's file list. A commit the log does not date is
/// not visited.
#[tokio::test]
async fn load_selects_a_snapshot_and_bytemass_weights_columns() {
    let fixture = Fixture::new();
    let previous = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), Some(0)),
    )
    .await
    .unwrap();
    assert_eq!(previous.snapshot_version, 0);
    assert_eq!(previous.files.len(), 2);

    let latest = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    assert_eq!(latest.snapshot_version, 1);
    assert_eq!(latest.files.len(), 2);
    assert_eq!(latest.partition_columns, ["part"]);
    let added = latest
        .files
        .iter()
        .find(|file| file.path == "part=a/added.parquet")
        .unwrap();
    let stats = added.stats.as_ref().unwrap();
    assert_eq!(stats.record_count, 9);
    assert_eq!(
        stats.bytes_per_row,
        Some(added.size_bytes.unwrap_or(0) as f64 / stats.record_count as f64)
    );
    assert_eq!(added.partition_values["part"].as_deref(), Some("a"));

    let mut measured_bytes = 0;
    let mut measured_uncompressed = 0;
    let mut measured_values = 0;
    for file in &latest.files {
        let columns = common::columns(&file.uri().unwrap()).await;
        assert_eq!(columns.len(), 1);
        let (_, _, column) =
            pqbench::v1::Column::parse_name(&columns[0].name).expect("a column name");
        assert_eq!(column, "id");
        let mass = columns[0].mass.as_ref().expect("a measured column");
        measured_bytes += mass.compressed_bytes.unwrap_or(0);
        measured_uncompressed += mass.uncompressed_bytes.unwrap_or(0);
        measured_values += mass.value_count.unwrap_or(0);
    }
    assert_eq!(measured_values, 14);
    let mut bytes = 0;
    let mut uncompressed = 0;
    let mut file_bytes = 0;
    for relative in ["part=b/kept.parquet", "part=a/added.parquet"] {
        let path = fixture.path().join(relative);
        let measured = pqbench_parquet::bytemass::measure_footer(
            &pqbench::v1::name::blob_name(&path.display().to_string()),
            &path,
        )
        .unwrap();
        let mass = measured.columns[0].mass.as_ref().unwrap();
        bytes += mass.compressed_bytes.unwrap();
        uncompressed += mass.uncompressed_bytes.unwrap();
        file_bytes += std::fs::metadata(path).unwrap().len();
    }
    assert_eq!(
        latest
            .files
            .iter()
            .map(|file| file.size_bytes.unwrap_or(0))
            .sum::<u64>(),
        file_bytes
    );
    assert_eq!(measured_bytes, bytes);
    assert_eq!(measured_uncompressed, uncompressed);
}

#[tokio::test]
async fn load_accepts_a_file_uri() {
    let fixture = Fixture::new();
    let uri = url::Url::from_directory_path(fixture.path()).unwrap();
    let info = table::load(common::lake(), &load_request(uri.as_str(), None))
        .await
        .unwrap();
    assert_eq!(info.snapshot_version, 1);
    assert_eq!(info.files.len(), 2);
    assert_eq!(info.partition_columns, ["part"]);
    assert_eq!(info.create_time, Some(1_760_000_000_000));
}

#[tokio::test]
async fn load_ignores_tombstoned_and_untracked_files() {
    let fixture = Fixture::new();
    std::fs::write(
        fixture.path().join("part=a/old file.parquet"),
        b"not parquet",
    )
    .unwrap();
    std::fs::write(fixture.path().join("untracked.parquet"), b"not parquet").unwrap();
    let latest = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    assert_eq!(latest.files.len(), 2);
    assert!(latest
        .files
        .iter()
        .all(|file| file.path != "part=a/old file.parquet"));
    let mut row_count = 0;
    for file in &latest.files {
        for column in common::columns(&file.uri().unwrap()).await {
            row_count += column.mass.and_then(|mass| mass.value_count).unwrap_or(0);
        }
    }
    assert_eq!(row_count, 14);
    let previous = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), Some(0)),
    )
    .await
    .unwrap();
    assert_eq!(previous.files.len(), 2);
}

#[tokio::test]
async fn load_resolves_checkpoint_after_old_json_is_removed() {
    let fixture = Fixture::new();
    fixture.checkpoint().await;
    std::fs::remove_file(fixture.path().join("_delta_log/00000000000000000000.json")).unwrap();
    let info = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), Some(1)),
    )
    .await
    .unwrap();
    assert_eq!(info.snapshot_version, 1);
    assert_eq!(info.files.len(), 2);
    let kept = info
        .files
        .iter()
        .find(|file| file.path == "part=b/kept.parquet")
        .unwrap();
    assert_eq!(kept.stats.as_ref().unwrap().record_count, 5);
}

#[tokio::test]
async fn empty_snapshot_names_no_files() {
    let fixture = Fixture::new();
    fixture.commit(
        2,
        &[
            remove("part=b/kept.parquet"),
            remove("part=a/added.parquet"),
        ],
    );
    let info = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    assert_eq!(info.snapshot_version, 2);
    assert!(info.files.is_empty());
}

#[tokio::test]
async fn load_records_log_size_and_bytemass_sees_a_changed_file() {
    let fixture = Fixture::new();
    let path = fixture.path().join("part=a/added.parquet");
    let expected = std::fs::metadata(&path).unwrap().len();
    std::fs::write(&path, b"changed").unwrap();
    let info = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    let added = info
        .files
        .iter()
        .find(|file| file.path == "part=a/added.parquet")
        .unwrap();
    assert_eq!(added.size_bytes, Some(expected));
    let rows = common::try_columns(&added.uri().unwrap()).await;
    assert!(rows.is_err(), "changed file should not measure");
    std::fs::remove_file(path).unwrap();
    let info = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    let added = info
        .files
        .iter()
        .find(|file| file.path == "part=a/added.parquet")
        .unwrap();
    let error = common::try_columns(&added.uri().unwrap())
        .await
        .err()
        .unwrap();
    let mut message = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(error) = source {
        message.push_str(": ");
        message.push_str(&error.to_string());
        source = error.source();
    }
    assert!(message.contains("No such file or directory"), "{message}");
}

#[tokio::test]
async fn load_rejects_missing_versions_and_non_tables() {
    let fixture = Fixture::new();
    assert!(table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), Some(99))
    )
    .await
    .is_err());
    let empty = tempfile::tempdir().unwrap();
    let error = table::load(
        common::lake(),
        &load_request(empty.path().to_string_lossy(), None),
    )
    .await
    .err()
    .unwrap()
    .to_string();
    assert!(
        error.contains("unrecognized table format") || error.contains("cannot open table"),
        "{error}"
    );
}

#[tokio::test]
async fn load_does_not_treat_column_mapping_as_byte_mass() {
    let fixture = Fixture::new();
    fixture.commit(2, &[metadata(json!({"delta.columnMapping.mode": "name"}))]);
    match table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    {
        Ok(info) => assert_eq!(info.files.len(), 2),
        Err(error) => assert!(!error.to_string().contains("byte-mass"), "{error}"),
    }
}

#[tokio::test]
async fn load_lists_files_that_carry_deletion_vectors() {
    let fixture = Fixture::new();
    let mut add = fixture.add("part=a/added.parquet", "a", 9);
    add["add"]["deletionVector"] = json!({
        "storageType": "u",
        "pathOrInlineDv": "deletion-vector.bin",
        "offset": 0,
        "sizeInBytes": 1,
        "cardinality": 1
    });
    fixture.commit(2, &[add]);
    let info = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    assert!(info
        .files
        .iter()
        .any(|file| file.path == "part=a/added.parquet"));
}

/// A partition value the log stores as JSON `null` is a null partition, not
/// an absent one: the table's partition columns name it back.
#[tokio::test]
async fn load_keeps_a_null_partition_value() {
    let fixture = Fixture::new();
    write_parquet(&fixture.path().join("part=null/none.parquet"), 3);
    let mut add = fixture.add("part=null/none.parquet", "a", 3);
    add["add"]["partitionValues"] = json!({"part": null});
    fixture.commit(2, &[add]);
    let info = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    let added = info
        .files
        .iter()
        .find(|file| file.path == "part=null/none.parquet")
        .unwrap();
    assert_eq!(added.partition_values.get("part"), Some(&None));
}

#[tokio::test]
async fn load_rejects_external_data_paths() {
    let fixture = Fixture::new();
    let parent = fixture.path().parent().unwrap();
    let outside = tempfile::tempdir_in(parent).unwrap();
    write_parquet(&outside.path().join("outside.parquet"), 9);
    let mut add = fixture.add("part=a/added.parquet", "a", 9);
    add["add"]["path"] = json!(format!(
        "../{}/outside.parquet",
        outside.path().file_name().unwrap().to_string_lossy()
    ));
    fixture.commit(2, &[add]);
    let error = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .err()
    .unwrap()
    .to_string();
    assert!(error.contains("only relative data paths"), "{error}");
}

/// A file the log records no statistics for leaves its partition's record count
/// unknown, while a partition whose files all record one still totals.
#[tokio::test]
async fn partition_record_counts_omit_a_partition_whose_file_has_no_stats() {
    let fixture = Fixture::new();
    fixture.commit(
        2,
        &[json!({"add": {
            "path": "part=b/nostats.parquet",
            "partitionValues": {"part": "b"},
            "size": 10,
            "modificationTime": 0,
            "dataChange": true
        }})],
    );
    let table = pqbench::v1::Table {
        name: pqbench::v1::name::local_table(&fixture.path().to_string_lossy()),
        uri: Some(fixture.path().to_string_lossy().to_string()),
        partition_columns: vec!["part".to_string()],
        ..Default::default()
    };
    let partitions = pqbench::partition::list::list(common::lake(), &table)
        .await
        .unwrap();
    let part_b = partitions
        .iter()
        .find(|partition| partition.partition_values.get("part") == Some(&Some("b".to_string())))
        .unwrap();
    assert_eq!(part_b.file_count, 2);
    assert!(part_b.record_count.is_none());
    assert!(part_b.size_bytes > 10);
    let part_a = partitions
        .iter()
        .find(|partition| partition.partition_values.get("part") == Some(&Some("a".to_string())))
        .unwrap();
    assert_eq!(part_a.record_count, Some(9));

    // The fixture's tombstone records no partition values, so it is the
    // unpartitioned partition, billed at the size its action declares.
    let unpartitioned = partitions
        .iter()
        .find(|partition| partition.name.ends_with("/partitions/unpartitioned"))
        .expect("the removed file's own partition");
    assert_eq!(unpartitioned.removed_file_count, Some(1));
    assert_eq!(unpartitioned.removed_size_bytes, Some(100));
    assert_eq!(unpartitioned.file_count, 0);
}

#[tokio::test]
async fn load_omits_add_stats_that_are_not_json() {
    let fixture = Fixture::new();
    write_parquet(&fixture.path().join("part=a/bad-stats.parquet"), 9);
    let mut add = fixture.add("part=a/bad-stats.parquet", "a", 9);
    add["add"]["stats"] = json!("not-json");
    fixture.commit(2, &[add]);
    let info = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    let added = info
        .files
        .iter()
        .find(|file| file.path == "part=a/bad-stats.parquet")
        .unwrap();
    assert!(added.stats.is_none());
}

#[tokio::test]
async fn load_reports_a_broken_snapshot() {
    let fixture = Fixture::new();
    fixture.commit(
        2,
        &[json!({"metaData": {
            "id": "967e1749-2635-481d-a114-897e027d7000",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": json!({"type": "struct", "fields": [
                {"name": "id", "type": "long", "nullable": false, "metadata": {}}
            ]}).to_string(),
            "partitionColumns": ["part"],
            "configuration": {},
            "createdTime": 0
        }})],
    );
    let error = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .err()
    .unwrap();
    let mut message = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(error) = source {
        message.push_str(": ");
        message.push_str(&error.to_string());
        source = error.source();
    }
    assert!(message.contains("Partition column"), "{message}");
}

#[tokio::test]
async fn checkpoint_preserves_active_files_without_json_history() {
    let fixture = Fixture::new();
    fixture.checkpoint().await;
    for version in 0..=1 {
        std::fs::remove_file(
            fixture
                .path()
                .join(format!("_delta_log/{version:020}.json")),
        )
        .unwrap();
    }
    let info = table::load(
        common::lake(),
        &load_request(fixture.path().to_string_lossy(), None),
    )
    .await
    .unwrap();
    let mut paths: Vec<_> = info.files.iter().map(|file| file.path.clone()).collect();
    paths.sort();
    assert_eq!(paths, ["part=a/added.parquet", "part=b/kept.parquet"]);
}

#[tokio::test]
async fn file_list_walks_the_snapshots_active_files() {
    let fixture = Fixture::new();
    fixture.checkpoint().await;
    // The prefix exists only in the checkpoint now: the walk must come from the
    // resolved snapshot, not from replaying JSON commits.
    std::fs::remove_file(fixture.path().join("_delta_log/00000000000000000000.json")).unwrap();
    let table = pqbench::v1::Table {
        name: pqbench::v1::name::local_table(&fixture.path().to_string_lossy()),
        uri: Some(fixture.path().to_string_lossy().to_string()),
        ..Default::default()
    };
    let files: Vec<_> = pqbench::file::list::list(common::lake(), &table, None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

    let mut paths: Vec<_> = files.iter().map(|file| file.path.as_str()).collect();
    paths.sort();
    assert_eq!(paths, ["part=a/added.parquet", "part=b/kept.parquet"]);
    let file = files
        .iter()
        .find(|file| file.path == "part=a/added.parquet")
        .unwrap();
    assert_eq!(
        file.name,
        pqbench::v1::name::table_file_name(&table.name, "part=a/added.parquet")
    );
    assert!(file.size_bytes.unwrap() > 0);
    // The record carries no credentials; the reader scopes the lake.
    assert!(serde_json::to_value(&files[0])
        .expect("a table file serialises")
        .get("credentials")
        .is_none());
}

/// A window keeps only the files the log dates inside it, and each file carries
/// the time it matched on.
#[tokio::test]
async fn file_list_keeps_only_the_files_a_window_dates() {
    let fixture = Fixture::new();
    let written = 1_760_000_000_000i64;
    write_parquet(&fixture.path().join("part=a/dated.parquet"), 3);
    let mut dated = fixture.add("part=a/dated.parquet", "a", 3);
    dated["add"]["modificationTime"] = json!(written);
    fixture.commit(2, &[dated]);

    let table = pqbench::v1::Table {
        name: pqbench::v1::name::local_table(&fixture.path().to_string_lossy()),
        uri: Some(fixture.path().to_string_lossy().to_string()),
        ..Default::default()
    };
    let window = pqbench::time::TimeWindow {
        first_time: u64::try_from(written).unwrap(),
        last_time: u64::try_from(written).unwrap() + 1,
    };
    let files: Vec<_> = pqbench::file::list::list(common::lake(), &table, Some(window))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

    // The other files' `modificationTime` is 0, outside the window.
    let paths: Vec<_> = files.iter().map(|file| file.path.as_str()).collect();
    assert_eq!(paths, ["part=a/dated.parquet"]);
    assert_eq!(
        files[0].modification_time,
        Some(u64::try_from(written).unwrap())
    );
}
