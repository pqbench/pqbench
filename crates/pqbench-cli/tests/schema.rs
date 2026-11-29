use crate::common::{format_table, ndjson, parent, pipe_env, routes, server, source};

const SCHEMA: &str = r#"{"name":"nyctaxi","catalog_name":"dbx_samples","comment":"taxi data","storage_location":"s3://bucket/nyctaxi","properties":{"owner":"data"}}"#;

const ICEBERG_NAMESPACE: &str =
    r#"{"namespace":["nyctaxi"],"properties":{"location":"s3://bucket/nyctaxi","owner":"data"}}"#;

/// The parent level's stream: one `Schema` resource per schema.
const SCHEMA_REFS: &str = concat!(
    r#"{"name":"catalogs/dbx_samples/schemas/nyctaxi"}"#,
    "\n",
    r#"{"name":"catalogs/dbx_samples/schemas/bakehouse"}"#,
    "\n",
);

const SCHEMAS: &str = r#"{"schemas":[{"name":"nyctaxi"},{"name":"bakehouse"},{"name":"information_schema","securable_kind":"SCHEMA_SYSTEM"}],"next_page_token":null}"#;
const SCHEMAS_PAGE: &str = r#"{"schemas":[{"name":"nyctaxi"}],"next_page_token":"more"}"#;
const SCHEMAS_LAST: &str = r#"{"schemas":[{"name":"bakehouse"}]}"#;
const ICEBERG_NAMESPACES: &str =
    r#"{"namespaces":[["nyctaxi"],["bakehouse"]],"next-page-token":null}"#;
const ICEBERG_PAGE: &str = r#"{"namespaces":[["nyctaxi"]],"next-page-token":"more"}"#;
const ICEBERG_LAST: &str = r#"{"namespaces":[["bakehouse"]],"next-page-token":null}"#;

/// The parent level's stream: one `Catalog` resource per catalog.
const CATALOG_REFS: &str = concat!(
    r#"{"name":"catalogs/dbx_samples"}"#,
    "\n",
    r#"{"name":"catalogs/system"}"#,
    "\n",
);

#[test]
fn schema_get_prints_the_record_as_a_table() {
    let address = server(200, SCHEMA);
    let output = pipe_env(
        &["get", "schema"],
        &parent("catalogs/dbx_samples/schemas/nyctaxi"),
        &source(&address),
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = format_table(&output.stdout);
    assert!(stdout.contains("nyctaxi"), "{stdout}");
    assert!(stdout.contains("taxi data"), "{stdout}");
    assert!(stdout.contains("s3://bucket/nyctaxi"), "{stdout}");
}

#[test]
fn schema_get_streams_the_record_as_ndjson() {
    let address = server(200, SCHEMA);
    let output = pipe_env(
        &["get", "schema"],
        &parent("catalogs/dbx_samples/schemas/nyctaxi"),
        &source(&address),
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["name"], "catalogs/dbx_samples/schemas/nyctaxi");
    assert_eq!(records[0]["comment"], "taxi data");
    assert_eq!(records[0]["uri"], "s3://bucket/nyctaxi");
    assert_eq!(records[0]["properties"]["owner"], "data");
    assert!(records[0].get("kind").is_none(), "{}", records[0]);
}

#[test]
fn schema_get_reads_the_iceberg_rest_namespace() {
    let address = routes(&[("/namespaces/", 200, ICEBERG_NAMESPACE)]);
    let output = pipe_env(
        &["get", "schema"],
        &parent("catalogs/dbx_samples/schemas/nyctaxi"),
        &[
            ("PQB_ENDPOINT", address.as_str()),
            ("PQB_TABLE_FORMAT", "iceberg"),
        ],
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["name"], "catalogs/dbx_samples/schemas/nyctaxi");
    assert_eq!(records[0]["uri"], "s3://bucket/nyctaxi");
    assert_eq!(records[0]["properties"]["owner"], "data");
}

#[test]
fn schema_get_reads_a_schema_stream() {
    let address = server(200, SCHEMA);
    let output = pipe_env(
        &["get", "schema"],
        SCHEMA_REFS.as_bytes(),
        &[("PQB_ENDPOINT", address.as_str())],
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    assert_eq!(records.len(), 2);
    // The canned endpoint answers `nyctaxi` for either ref.
    assert!(records
        .iter()
        .all(|record| record["name"] == "catalogs/dbx_samples/schemas/nyctaxi"));
}

#[test]
fn schema_get_rejects_a_non_schema_name() {
    let address = server(200, SCHEMA);
    let output = pipe_env(
        &["get", "schema"],
        &parent("catalogs/dbx_samples"),
        &[("PQB_ENDPOINT", address.as_str())],
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("a schema record needs"), "{stderr}");
}

#[test]
fn schema_ls_prints_the_schemas_as_a_table() {
    let address = server(200, SCHEMAS);
    let output = pipe_env(
        &["list", "schemas"],
        &parent("catalogs/dbx_samples"),
        &source(&address),
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = format_table(&output.stdout);
    assert!(stdout.contains("dbx_samples"), "{stdout}");
    assert!(stdout.contains("bakehouse"), "{stdout}");
}

#[test]
fn schema_ls_streams_the_schemas_as_ndjson() {
    let address = server(200, SCHEMAS);
    let output = pipe_env(
        &["list", "schemas"],
        &parent("catalogs/dbx_samples"),
        &source(&address),
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    let names: Vec<&str> = records
        .iter()
        .map(|record| record["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "catalogs/dbx_samples/schemas/bakehouse",
            "catalogs/dbx_samples/schemas/nyctaxi"
        ]
    );
    for record in &records {
        assert!(record.get("kind").is_none(), "{record}");
    }
}

#[test]
fn schema_ls_follows_unity_page_tokens() {
    let address = routes(&[
        ("page_token=", 200, SCHEMAS_LAST),
        ("/schemas", 200, SCHEMAS_PAGE),
    ]);
    // Pages stream in arrival order: page 1's `nyctaxi`, then page 2's
    // `bakehouse`. Nothing buffers the pages to sort them.
    let page_order = [
        "catalogs/dbx_samples/schemas/nyctaxi",
        "catalogs/dbx_samples/schemas/bakehouse",
    ];
    let output = pipe_env(
        &["list", "schemas"],
        &parent("catalogs/dbx_samples"),
        &source(&address),
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    let names: Vec<&str> = records
        .iter()
        .map(|record| record["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, page_order);
}

#[test]
fn schema_ls_lists_iceberg_rest_namespaces() {
    let address = routes(&[("/namespaces", 200, ICEBERG_NAMESPACES)]);
    let output = pipe_env(
        &["list", "schemas"],
        &parent("catalogs/dbx_samples"),
        &[
            ("PQB_ENDPOINT", address.as_str()),
            ("PQB_TABLE_FORMAT", "iceberg"),
        ],
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    let names: Vec<&str> = records
        .iter()
        .map(|record| record["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "catalogs/dbx_samples/schemas/bakehouse",
            "catalogs/dbx_samples/schemas/nyctaxi"
        ]
    );
    for record in &records {
        assert!(record.get("kind").is_none(), "{record}");
    }
}

#[test]
fn schema_ls_follows_iceberg_page_tokens() {
    let address = routes(&[
        ("pageToken=", 200, ICEBERG_LAST),
        ("/namespaces", 200, ICEBERG_PAGE),
    ]);
    // `nyctaxi` arrives on the first page, `bakehouse` on the second.
    let page_order = [
        "catalogs/dbx_samples/schemas/nyctaxi",
        "catalogs/dbx_samples/schemas/bakehouse",
    ];
    let output = pipe_env(
        &["list", "schemas"],
        &parent("catalogs/dbx_samples"),
        &[
            ("PQB_ENDPOINT", address.as_str()),
            ("PQB_TABLE_FORMAT", "iceberg"),
        ],
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    let names: Vec<&str> = records
        .iter()
        .map(|record| record["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, page_order);
}

#[test]
fn schema_ls_reports_an_unknown_catalog() {
    let address = server(404, r#"{"message":"Catalog 'nope' does not exist."}"#);
    let output = pipe_env(
        &["list", "schemas"],
        &parent("catalogs/nope"),
        &source(&address),
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("404"), "{stderr}");
}

#[test]
fn schema_ls_lists_a_catalog_stream() {
    let address = server(200, SCHEMAS);
    let output = pipe_env(
        &["list", "schemas"],
        CATALOG_REFS.as_bytes(),
        &[("PQB_ENDPOINT", address.as_str())],
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    assert_eq!(records.len(), 4);
    for record in &records {
        assert!(record.get("kind").is_none(), "{record}");
    }
    let schemas = |catalog: &str| -> Vec<&str> {
        let prefix = format!("catalogs/{catalog}/schemas/");
        records
            .iter()
            .filter_map(|record| record["name"].as_str())
            .filter_map(|name| name.strip_prefix(&prefix))
            .collect()
    };
    assert_eq!(schemas("dbx_samples"), ["bakehouse", "nyctaxi"]);
    assert_eq!(schemas("system"), ["bakehouse", "nyctaxi"]);
}

#[test]
fn schema_ls_drops_a_catalog_that_fails() {
    // The walk shares one endpoint: one catalog's request fails (no answer, or
    // an HTTP error) while the rest answer. The level reports it, finishes the
    // stream, and then exits non-zero — one unreachable ref does not truncate
    // the walk.
    for status in [0_u16, 500] {
        // Each plan is a constant, so the server thread can own it.
        let plan: &'static [(&'static str, u16, &'static str)] = match status {
            0 => &[
                ("catalog_name=dbx_samples", 200, SCHEMAS),
                ("catalog_name=system", 0, ""),
            ],
            _ => &[
                ("catalog_name=dbx_samples", 200, SCHEMAS),
                ("catalog_name=system", 500, r#"{"message":"boom"}"#),
            ],
        };
        let address = routes(plan);
        let output = pipe_env(
            &["list", "schemas"],
            CATALOG_REFS.as_bytes(),
            &[("PQB_ENDPOINT", address.as_str())],
        );
        assert!(
            !output.status.success(),
            "status {status}, stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let records = ndjson(&output.stdout);
        assert_eq!(records.len(), 2, "status {status}: {records:?}");
        assert!(records.iter().all(|record| record["name"]
            .as_str()
            .unwrap()
            .starts_with("catalogs/dbx_samples/")));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("catalogs/system"),
            "status {status}: {stderr}"
        );
        if status != 0 {
            assert!(
                stderr.contains(&status.to_string()),
                "status {status}: {stderr}"
            );
        }
    }
}

#[test]
fn schema_ls_counts_every_dropped_catalog() {
    let refs = concat!(
        r#"{"name":"catalogs/system"}"#,
        "\n",
        r#"{"name":"catalogs/system"}"#,
        "\n",
    );
    let address = routes(&[("catalog_name=system", 0, "")]);
    let output = pipe_env(
        &["list", "schemas", "--fan-out", "1"],
        refs.as_bytes(),
        &[("PQB_ENDPOINT", address.as_str())],
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        stderr.matches("error: catalogs/system").count(),
        2,
        "{stderr}"
    );
}
