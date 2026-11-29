use crate::common::{format_table, ndjson, pipe, pipe_env, server, source};

const SUMMARY: &str = r#"{"name":"metastore_aws_us_east_2","metastore_id":"29dded30","cloud":"aws","region":"us-east-2"}"#;

#[test]
fn metastore_get_prints_the_record_as_a_table() {
    let address = server(200, SUMMARY);
    let output = pipe_env(&["get", "metastore"], b"", &source(&address));
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = format_table(&output.stdout);
    assert!(stdout.contains("metastores/unity"), "{stdout}");
    assert!(stdout.contains("us-east-2"), "{stdout}");
}

#[test]
fn metastore_get_streams_the_record_as_ndjson() {
    let address = server(200, SUMMARY);
    let output = pipe_env(&["get", "metastore"], b"", &source(&address));
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["name"], "metastores/unity");
    assert_eq!(records[0]["uid"], "29dded30");
    assert_eq!(records[0]["display_name"], "metastore_aws_us_east_2");
    assert_eq!(records[0]["cloud_provider"], "aws");
    assert_eq!(records[0]["region"], "us-east-2");
    assert!(records[0].get("kind").is_none(), "{}", records[0]);
}

#[test]
fn metastore_get_reports_an_unauthorized_endpoint() {
    let address = server(401, r#"{"message":"Unauthorized"}"#);
    let output = pipe_env(&["get", "metastore"], b"", &source(&address));
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("401"), "{stderr}");
}

#[test]
fn metastore_get_needs_an_endpoint() {
    let output = pipe(&["get", "metastore"], b"");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("PQB_ENDPOINT"), "{stderr}");
}
