use std::io::{BufRead, BufReader, Read, Write};
use std::process::Stdio;

use serde_json::json;

use crate::common::{
    format_table, ndjson, parent, pipe, pipe_env, pqbench, routes, server, source,
};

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
    let stdout = format_table(&output.stdout);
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
    let output = pipe(&["get", "catalog", "--fan-out", "lots"], b"");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("fan-out"), "{stderr}");
}

#[test]
fn catalog_ls_prints_the_catalogs_as_a_table() {
    let address = server(200, CATALOGS);
    let output = pipe_env(&["list", "catalogs"], b"", &source(&address));
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = format_table(&output.stdout);
    assert!(stdout.contains("dbx_samples"), "{stdout}");
    assert!(stdout.contains("CATALOG_TYPE_MANAGED"), "{stdout}");
}

#[test]
fn catalog_ls_streams_one_catalog_per_line() {
    let address = server(200, CATALOGS);
    let output = pipe_env(&["list", "catalogs"], b"", &source(&address));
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
    let output = pipe_env(&["list", "catalogs"], b"", &source(&address));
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
    let output = pipe_env(&["list", "catalogs"], b"", &source(&address));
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

/// A `pqbench proxy` in front of one upstream, killed when the test ends.
struct Proxy {
    child: std::process::Child,
    endpoint: String,
}

impl Proxy {
    /// Start a proxy and read the endpoint it prints when it is ready.
    fn start(upstream: &str, args: &[&str]) -> Self {
        let mut child = pqbench()
            .args(["proxy", "--endpoint", upstream])
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("pqbench proxy");
        let mut endpoint = String::new();
        BufReader::new(child.stdout.take().expect("proxy stdout"))
            .read_line(&mut endpoint)
            .expect("the proxy's endpoint line");
        let proxy = Self {
            child,
            endpoint: endpoint.trim().to_string(),
        };
        assert!(!proxy.endpoint.is_empty(), "the proxy printed no endpoint");
        proxy
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let mut report = String::new();
        if let Some(mut stderr) = self.child.stderr.take() {
            let _ = stderr.read_to_string(&mut report);
        }
        let _ = self.child.wait();
        if !report.trim().is_empty() {
            eprintln!("pqbench proxy: {report}");
        }
    }
}

/// One plain `GET` through the proxy, read to the end; the status it answered.
fn proxy_get(endpoint: &str, path: &str) -> u16 {
    let address = endpoint.trim_start_matches("http://");
    let mut stream = std::net::TcpStream::connect(address).expect("proxy connection");
    let request = format!("GET {path} HTTP/1.1\r\nHost: proxy\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).expect("proxy request");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("proxy response");
    String::from_utf8_lossy(&response)
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .expect("a status line")
}

/// Unity's ceiling is a proactive pace, not a discovery: two distinct catalog
/// requests through one proxy reach the endpoint at the rate `--rps` names.
#[test]
fn proxy_spaces_requests_at_the_configured_rate() {
    let (upstream, hits) = workspace_routes();
    let proxy = Proxy::start(&upstream, &["--rps", "2"]);

    for catalog in ["one", "two"] {
        let path = format!("/api/2.1/unity-catalog/schemas?catalog_name={catalog}");
        assert_eq!(proxy_get(&proxy.endpoint, &path), 200);
    }

    let hits = hits.lock().unwrap().clone();
    assert_eq!(hits.len(), 2, "{hits:?}");
    let gap = hits[1].request_time - hits[0].request_time;
    assert!(
        gap >= std::time::Duration::from_millis(400),
        "two requests at 2/s were {gap:?} apart"
    );
}

/// The cache lives in the proxy, not in the client: two separate `pqbench list
/// schemas` processes behind one proxy read the catalog once. A request with
/// another bearer, or with none, is not answered from that entry — one
/// caller's token never answers another's request.
#[test]
fn proxy_caches_a_catalog_read_across_processes() {
    let (upstream, hits) = workspace_routes();
    let proxy = Proxy::start(&upstream, &["--rps", "0"]);
    let request = parent("catalogs/dbx_samples");

    for token in ["dapi-shared", "dapi-shared"] {
        let output = pipe_env(
            &["list", "schemas"],
            &request,
            &[
                ("PQB_ENDPOINT", proxy.endpoint.as_str()),
                ("PQB_TOKEN", token),
            ],
        );
        assert!(
            output.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(ndjson(&output.stdout).len(), 1);
    }
    let listings = || -> Vec<Option<String>> {
        hits.lock()
            .unwrap()
            .iter()
            .filter(|hit| !hit.path.ends_with("/oidc/v1/token"))
            .map(|hit| hit.authorization.clone())
            .collect()
    };
    assert_eq!(
        listings(),
        [Some("Bearer dapi-shared".to_string())],
        "the second process read the proxy's cache"
    );

    // Another bearer, and no bearer at all, miss the entry the first token made.
    for token in [Some("dapi-other"), None] {
        let mut environment = vec![("PQB_ENDPOINT", proxy.endpoint.as_str())];
        if let Some(token) = token {
            environment.push(("PQB_TOKEN", token));
        }
        let output = pipe_env(&["list", "schemas"], &request, &environment);
        assert!(
            output.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert_eq!(
        listings(),
        [
            Some("Bearer dapi-shared".to_string()),
            Some("Bearer dapi-other".to_string()),
            None,
        ],
        "a different bearer must not read the cached entry"
    );
}

/// The proxy holds the ambient "this catalog does not vend" answer: two
/// separate `pqbench list columns` processes behind one proxy ask the vending
/// route once, so a walk over a catalog that serves no vending route does not
/// re-hit upstream for every file.
#[test]
fn proxy_caches_an_ambient_credential_refusal_across_processes() {
    let (upstream, paths) = vending_routes();
    let proxy = Proxy::start(&upstream, &["--rps", "0"]);
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/small_reddit_none.parquet"
    );
    let record = format!(
        "{{\"name\":\"{}\",\"blob\":\"{}\"}}\n",
        pqbench::v1::name::table_file_name(
            "catalogs/dbx/schemas/s/tables/t",
            "small_reddit_none.parquet"
        ),
        pqbench::v1::name::blob_name(fixture),
    );

    for _ in 0..2 {
        let output = pipe_env(
            &["list", "columns"],
            record.as_bytes(),
            &[
                ("PQB_ENDPOINT", proxy.endpoint.as_str()),
                ("PQB_TOKEN", "dapi-shared"),
            ],
        );
        assert!(
            output.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let paths = paths.lock().unwrap();
    let vendings = paths
        .iter()
        .filter(|path| path.ends_with("/temporary-table-credentials"))
        .count();
    assert_eq!(
        vendings, 1,
        "the second process read the proxy's cache: {paths:?}"
    );
}

/// A fake Unity workspace that names a table but vends no credentials, and
/// records every request path it answers.
fn vending_routes() -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    use std::sync::{Arc, Mutex};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let paths = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&paths);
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
            recorded.lock().unwrap().push(path.clone());
            let (status, body) = if path.ends_with("/temporary-table-credentials") {
                (
                    "404 Not Found",
                    r#"{"message":"this catalog does not vend credentials"}"#,
                )
            } else if path.contains("/tables/") {
                ("200 OK", r#"{"table_id":"table-id"}"#)
            } else {
                ("404 Not Found", "{}")
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    (address, paths)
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

/// A service principal needs no daemon and keeps no cache: the command mints a
/// bearer with the client credentials for each catalog request, sends it, and
/// prints neither the secret nor the token. Behind `pqbench proxy` the token
/// route's answer is cached, so one mint answers every request.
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
    let listings = hits
        .iter()
        .filter(|hit| !hit.path.ends_with("/oidc/v1/token"))
        .collect::<Vec<_>>();
    assert_eq!(
        tokens,
        listings.len(),
        "a stateless client mints a bearer per request: {hits:?}"
    );
    for listing in listings {
        assert_eq!(listing.authorization.as_deref(), Some("Bearer minted"));
    }
}

/// `pqbench proxy --daemon` prints its URL, exits immediately, and serves
/// requests in the background until signaled.
#[test]
fn proxy_daemon_prints_url_and_serves_in_background() {
    let (upstream, hits) = workspace_routes();
    let directory = tempfile::tempdir().unwrap();
    let pid_file = directory.path().join("proxy.pid");

    let output = pqbench()
        .args([
            "proxy",
            "--daemon",
            "--bind",
            "127.0.0.1:0",
            "--rps",
            "0",
            "--pid-file",
        ])
        .arg(&pid_file)
        .env("PQB_ENDPOINT", &upstream)
        .env("PQB_TOKEN", "secret")
        .output()
        .expect("run pqbench proxy --daemon");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "stderr: {stderr}");
    let proxy_url = String::from_utf8_lossy(&output.stdout).trim().to_string();
    assert!(proxy_url.starts_with("http://127.0.0.1:"), "{proxy_url:?}");

    let pid_text = std::fs::read_to_string(&pid_file).expect("pid file written");
    let pid: u32 = pid_text.trim().parse().expect("numeric pid");

    // Two schema calls through the daemon share its cache (1 upstream hit).
    let request = parent("catalogs/prod");
    for _ in 0..2 {
        let listing = pipe_env(
            &["list", "schemas"],
            &request,
            &[
                ("PQB_ENDPOINT", proxy_url.as_str()),
                ("PQB_TOKEN", "secret"),
            ],
        );
        assert!(
            listing.status.success(),
            "{}",
            String::from_utf8_lossy(&listing.stderr)
        );
        let rows = ndjson(&listing.stdout);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["name"], "catalogs/prod/schemas/s1");
    }
    assert_eq!(hits.lock().unwrap().len(), 1);

    // Stop the background daemon cleanly.
    let kill = std::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("kill daemon");
    assert!(kill.success());
}

/// `catalogs` and `schemas` in `~/.pqbenchrc` scope `list catalogs` and
/// `list schemas` without extra CLI flags.
#[test]
fn pqbenchrc_catalogs_and_schemas_scope_listing() {
    let upstream = routes(&[
        (
            "/api/2.1/unity-catalog/catalogs",
            200,
            r#"{"catalogs":[{"name":"analytics"},{"name":"staging"},{"name":"warehouse"}]}"#,
        ),
        (
            "/api/2.1/unity-catalog/schemas?catalog_name=analytics",
            200,
            r#"{"schemas":[{"name":"events"},{"name":"tmp"}]}"#,
        ),
        (
            "/api/2.1/unity-catalog/schemas?catalog_name=warehouse",
            200,
            r#"{"schemas":[{"name":"core"},{"name":"scratch"}]}"#,
        ),
    ]);
    let directory = tempfile::tempdir().unwrap();
    let config = directory.path().join("pqbenchrc");
    std::fs::write(
        &config,
        format!(
            "[DEFAULT]\n\
             endpoint = {upstream}\n\
             token = secret\n\
             catalogs = analytics, warehouse\n\
             schemas = analytics.events, warehouse.core\n"
        ),
    )
    .unwrap();
    let config_path = config.to_string_lossy().into_owned();

    let catalogs_out = pipe_env(
        &["list", "catalogs"],
        b"",
        &[("PQB_CONFIG_FILE", &config_path)],
    );
    assert!(
        catalogs_out.status.success(),
        "{}",
        String::from_utf8_lossy(&catalogs_out.stderr)
    );
    let catalogs: Vec<String> = ndjson(&catalogs_out.stdout)
        .into_iter()
        .map(|row| row["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(catalogs, vec!["catalogs/analytics", "catalogs/warehouse"]);

    let schemas_out = pipe_env(
        &["list", "schemas"],
        &catalogs_out.stdout,
        &[("PQB_CONFIG_FILE", &config_path)],
    );
    assert!(
        schemas_out.status.success(),
        "{}",
        String::from_utf8_lossy(&schemas_out.stderr)
    );
    let schemas: Vec<String> = ndjson(&schemas_out.stdout)
        .into_iter()
        .map(|row| row["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        schemas,
        vec![
            "catalogs/analytics/schemas/events",
            "catalogs/warehouse/schemas/core"
        ]
    );
}
