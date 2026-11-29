use std::io::{Read, Write};
use std::process::{Command, Stdio};

use serde_json::{json, Value};

fn pqbench() -> Command {
    Command::new(env!("CARGO_BIN_EXE_pqbench"))
}

fn pipe(args: &[&str], source: &[(&str, &str)]) -> std::process::Output {
    pipe_env(args, b"", source)
}

/// pqbench with stdin, no extra environment.
fn pipe_stdin(args: &[&str], stdin: &[u8]) -> std::process::Output {
    pipe_env(args, stdin, &[])
}

/// pqbench with extra environment: the walk's context comes from `PQB_*`.
fn pipe_env(args: &[&str], stdin: &[u8], env: &[(&str, &str)]) -> std::process::Output {
    let mut command = pqbench();
    command
        .args(args)
        .envs(env.iter().copied())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let _ = child.stdin.take().unwrap().write_all(stdin);
    child.wait_with_output().unwrap()
}

fn ndjson(stdout: &[u8]) -> Vec<Value> {
    stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).expect("ndjson line"))
        .collect()
}

/// Render a command's stdout with `pqbench format`.
fn table(bytes: &[u8]) -> String {
    use std::io::Write as _;
    use std::process::{Command, Stdio};

    let mut child = Command::new(env!("CARGO_BIN_EXE_pqbench"))
        .arg("format")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(bytes).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}
/// One endpoint that answers every GET with `status` and `body`.
fn server(status: u16, body: &'static str) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().take(8) {
            let mut stream = stream.unwrap();
            let mut buffer = [0u8; 2048];
            let _ = stream.read(&mut buffer);
            let response = format!(
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.write_all(body.as_bytes());
        }
    });
    address
}

/// One endpoint that answers by request-line substring: the first matching
/// route wins, so put the more specific needle first. No match is a 404.
fn routes(routes: &'static [(&'static str, u16, &'static str)]) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().take(8) {
            let mut stream = stream.unwrap();
            let mut buffer = [0u8; 2048];
            let read = stream.read(&mut buffer).unwrap_or(0);
            let request = String::from_utf8_lossy(&buffer[..read]);
            let (status, body) = routes
                .iter()
                .find(|(needle, _, _)| request.contains(needle))
                .map(|(_, status, body)| (*status, *body))
                .unwrap_or((404, "{}"));
            let response = format!(
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.write_all(body.as_bytes());
        }
    });
    address
}

/// One endpoint that answers one page per request, in order.
fn server_pages(bodies: &'static [&'static str]) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for (stream, body) in listener.incoming().zip(bodies) {
            let mut stream = stream.unwrap();
            let mut buffer = [0u8; 2048];
            let _ = stream.read(&mut buffer);
            let response = format!(
                "HTTP/1.1 200 X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.write_all(body.as_bytes());
        }
    });
    address
}

const CATALOG: &str = r#"{"name":"dbx_samples","catalog_type":"MANAGED_CATALOG","comment":"sample catalog","owner":"owner@example.com"}"#;

const SYSTEM_CATALOG: &str =
    r#"{"name":"system","catalog_type":"SYSTEM_CATALOG","comment":"system catalog"}"#;

/// The parent level's stream: one `Catalog` resource per catalog.
const CATALOG_REFS: &str = concat!(
    r#"{"name":"catalogs/dbx_samples"}"#,
    "\n",
    r#"{"name":"catalogs/system"}"#,
    "\n",
);

const CATALOGS: &str = r#"{"catalogs":[{"name":"dbx_samples","catalog_type":"MANAGED_CATALOG"},{"name":"system","catalog_type":"SYSTEM_CATALOG"}]}"#;

const PAGES: [&str; 2] = [
    r#"{"catalogs":[{"name":"dbx_samples","catalog_type":"MANAGED_CATALOG"}],"next_page_token":"page-2"}"#,
    r#"{"catalogs":[{"name":"samples","catalog_type":"SYSTEM_CATALOG"},{"name":"workspace","catalog_type":"MANAGED_CATALOG","securable_kind":"CATALOG_DB_STORAGE"},{"name":"pqbench_ext","catalog_type":"MANAGED_CATALOG","securable_kind":"CATALOG_STANDARD"}]}"#,
];

/// The walk's config: `PQB_ENDPOINT` names the endpoint.
/// One parent record, as the stream carries it.
fn parent(name: &str) -> Vec<u8> {
    format!(r#"{{"name":"{name}"}}"#).into_bytes()
}

fn source(endpoint: &str) -> [(&str, &str); 1] {
    [("PQB_ENDPOINT", endpoint)]
}

#[test]
fn catalog_get_prints_the_record_as_a_table() {
    let address = server(200, CATALOG);
    let output = pipe_env(
        &["get", "catalog"],
        &parent("catalogs/dbx_samples"),
        &source(&address),
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = table(&output.stdout);
    assert!(stdout.contains("dbx_samples"), "{stdout}");
    assert!(stdout.contains("CATALOG_TYPE_MANAGED"), "{stdout}");
}

#[test]
fn catalog_get_streams_the_record_as_ndjson() {
    let address = server(200, CATALOG);
    let output = pipe_env(
        &["get", "catalog"],
        &parent("catalogs/dbx_samples"),
        &source(&address),
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["name"], "catalogs/dbx_samples");
    assert_eq!(records[0]["catalog_type"], "CATALOG_TYPE_MANAGED");
    assert_eq!(records[0]["comment"], "sample catalog");
    assert_eq!(records[0]["owner"], "owner@example.com");
    assert!(records[0].get("kind").is_none(), "{}", records[0]);
}

#[test]
fn catalog_get_reports_an_unknown_catalog() {
    let address = server(404, r#"{"message":"Catalog 'nope' does not exist."}"#);
    let output = pipe_env(
        &["get", "catalog"],
        &parent("catalogs/nope"),
        &source(&address),
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("404"), "{stderr}");
}

#[test]
fn catalog_get_reports_an_unauthorized_endpoint() {
    let address = server(401, r#"{"message":"Unauthorized"}"#);
    let output = pipe_env(
        &["get", "catalog"],
        &parent("catalogs/dbx_samples"),
        &source(&address),
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("401"), "{stderr}");
}

#[test]
fn catalog_get_rejects_an_empty_document() {
    let output = pipe_stdin(&["get", "catalog"], &parent("catalogs/dbx_samples"));
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("PQB_ENDPOINT"), "{stderr}");
}

#[test]
fn catalog_get_enriches_a_catalog_stream() {
    let address = routes(&[
        ("/catalogs/dbx_samples", 200, CATALOG),
        ("/catalogs/system", 200, SYSTEM_CATALOG),
    ]);
    let output = pipe_env(
        &["get", "catalog"],
        CATALOG_REFS.as_bytes(),
        &[("PQB_ENDPOINT", address.as_str())],
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    assert_eq!(records.len(), 2);
    let dbx_samples = records
        .iter()
        .find(|record| record["name"] == "catalogs/dbx_samples")
        .unwrap();
    assert_eq!(dbx_samples["comment"], "sample catalog");
    assert!(records
        .iter()
        .any(|record| record["name"] == "catalogs/system"));
}

#[test]
fn catalog_get_rejects_a_bad_fan_out() {
    let output = pipe_stdin(&["get", "catalog", "--fan-out", "lots"], b"");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("fan-out"), "{stderr}");
}

#[test]
fn catalog_ls_prints_the_catalogs_as_a_table() {
    let address = server(200, CATALOGS);
    let output = pipe(&["list", "catalogs"], &source(&address));
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = table(&output.stdout);
    assert!(stdout.contains("dbx_samples"), "{stdout}");
    assert!(stdout.contains("CATALOG_TYPE_MANAGED"), "{stdout}");
}

#[test]
fn catalog_ls_streams_one_catalog_per_line() {
    let address = server(200, CATALOGS);
    let output = pipe(&["list", "catalogs"], &source(&address));
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["name"], "catalogs/dbx_samples");
    assert_eq!(records[0]["catalog_type"], "CATALOG_TYPE_MANAGED");
    assert!(records[0].get("kind").is_none(), "{}", records[0]);
}

#[test]
fn catalog_ls_follows_the_next_page_token() {
    let address = server_pages(&PAGES);
    let output = pipe(&["list", "catalogs"], &source(&address));
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records = ndjson(&output.stdout);
    let names: Vec<&str> = records
        .iter()
        .filter_map(|record| record["name"].as_str())
        .collect();
    // The system catalog and the default-storage catalog are not listed.
    assert_eq!(names, ["catalogs/dbx_samples", "catalogs/pqbench_ext"]);
}

#[test]
fn catalog_ls_reports_an_unauthorized_endpoint() {
    let address = server(401, r#"{"message":"Unauthorized"}"#);
    let output = pipe(&["list", "catalogs"], &source(&address));
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("401"), "{stderr}");
}

#[test]
fn catalog_ls_reads_the_endpoint_from_the_environment() {
    let address = server(200, CATALOGS);
    let output = pipe_env(
        &["list", "catalogs"],
        b"",
        &[("PQB_ENDPOINT", address.as_str())],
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
    assert_eq!(names, ["catalogs/dbx_samples"]);
}

#[test]
fn catalog_ls_reads_a_metastore_stream() {
    let address = server(200, CATALOGS);
    let record = json!({"name": "metastores/unity"});
    let output = pipe_env(
        &["list", "catalogs"],
        record.to_string().as_bytes(),
        &[("PQB_ENDPOINT", address.as_str())],
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(ndjson(&output.stdout).len(), 1);
}

#[test]
fn catalog_ls_and_get_name_the_iceberg_rest_catalog() {
    let prefixed = pipe_env(
        &[
            "list",
            "catalogs",
            "--table-format",
            "iceberg",
            "--endpoint",
            "http://127.0.0.1:1/api/2.1/unity-catalog/iceberg-rest/v1/catalogs/demo",
        ],
        b"",
        &[],
    );
    assert!(
        prefixed.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&prefixed.stderr)
    );
    assert_eq!(ndjson(&prefixed.stdout), [json!({"name": "catalogs/demo"})]);

    let bare = pipe_env(
        &[
            "list",
            "catalogs",
            "--table-format",
            "iceberg",
            "--endpoint",
            "http://127.0.0.1:1/v1",
        ],
        b"",
        &[],
    );
    assert!(bare.status.success());
    assert_eq!(ndjson(&bare.stdout), [json!({"name": "catalogs/iceberg"})]);

    let got = pipe_env(
        &[
            "get",
            "catalog",
            "--table-format",
            "iceberg",
            "--endpoint",
            "http://127.0.0.1:1/v1",
        ],
        &prefixed.stdout,
        &[],
    );
    assert!(got.status.success());
    assert_eq!(ndjson(&got.stdout), [json!({"name": "catalogs/demo"})]);
}

/// One request a fake workspace answered: its path, the bearer it carried, and
/// when it arrived.
#[derive(Clone, Debug)]
struct Hit {
    path: String,
    authorization: Option<String>,
    request_time: std::time::Instant,
}

/// The `Authorization` header a request carried, as the fake endpoint read it.
fn bearer(request: &str) -> Option<String> {
    request.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("authorization")
            .then(|| value.trim().to_string())
    })
}

/// A fake Unity workspace: it serves the OAuth token route and a one-item
/// `list schemas` page, and records every request it answers.
fn workspace_routes() -> (String, std::sync::Arc<std::sync::Mutex<Vec<Hit>>>) {
    use std::sync::{Arc, Mutex};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&hits);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut buffer = [0u8; 8192];
            let read = stream.read(&mut buffer).unwrap_or(0);
            let request = String::from_utf8_lossy(&buffer[..read]).to_string();
            let path = request
                .lines()
                .next()
                .unwrap_or_default()
                .split_whitespace()
                .nth(1)
                .unwrap_or_default()
                .to_string();
            recorded.lock().unwrap().push(Hit {
                path: path.clone(),
                authorization: bearer(&request),
                request_time: std::time::Instant::now(),
            });
            let body = if path.ends_with("/oidc/v1/token") {
                r#"{"access_token":"minted","expires_in":3600}"#
            } else {
                r#"{"schemas":[{"name":"s1"}]}"#
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    (address, hits)
}

/// Unity's ceiling is a proactive pace, not a discovery: a walk asks for two
/// schemas at two requests a second and the endpoint sees them that far apart.
#[test]
fn catalog_requests_are_paced_at_the_configured_rate() {
    let (address, hits) = workspace_routes();
    let output = pipe_env(
        &["list", "schemas", "--catalog-rps", "2"],
        CATALOG_REFS.as_bytes(),
        &source(&address),
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(ndjson(&output.stdout).len(), 2);
    let hits = hits.lock().unwrap().clone();
    assert_eq!(hits.len(), 2, "{hits:?}");
    let gap = hits[1].request_time - hits[0].request_time;
    assert!(
        gap >= std::time::Duration::from_millis(400),
        "two requests at 2/s were {gap:?} apart"
    );
}

/// A service principal needs no daemon: the command mints its own bearer with
/// the client credentials, sends it on the catalog request, and prints neither
/// the secret nor the token.
#[test]
fn a_service_principal_mints_a_bearer_and_lists_catalogs() {
    let (address, hits) = workspace_routes();
    let output = pipe_env(
        &["list", "schemas"],
        CATALOG_REFS.as_bytes(),
        &[
            ("PQB_ENDPOINT", address.as_str()),
            ("PQB_CLIENT_ID", "0123-4567"),
            ("PQB_CLIENT_SECRET", "oauth-secret-value"),
        ],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "stderr: {stderr}");
    assert!(!stderr.contains("oauth-secret-value"), "stderr: {stderr}");
    assert!(
        !String::from_utf8_lossy(&output.stdout).contains("minted"),
        "the bearer reached the output"
    );
    assert_eq!(ndjson(&output.stdout).len(), 2);

    let hits = hits.lock().unwrap().clone();
    let tokens = hits
        .iter()
        .filter(|hit| hit.path.ends_with("/oidc/v1/token"))
        .count();
    assert_eq!(tokens, 1, "one minted bearer serves the command: {hits:?}");
    for listing in hits
        .iter()
        .filter(|hit| !hit.path.ends_with("/oidc/v1/token"))
    {
        assert_eq!(listing.authorization.as_deref(), Some("Bearer minted"));
    }
}
