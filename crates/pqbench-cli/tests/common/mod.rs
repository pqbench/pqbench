//! Helpers shared by the CLI's blackbox tests.

use std::io::{Read as _, Write as _};
use std::process::{Command, Output, Stdio};

use serde_json::Value;

/// A `pqbench` process with no ambient workspace configuration: a test names
/// the endpoint, token, and profile it means.
pub(crate) fn pqbench() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pqbench"));
    for name in [
        "PQB_ENDPOINT",
        "PQB_TOKEN",
        "PQB_PROFILE",
        "PQB_CONFIG_FILE",
        "DATABRICKS_HOST",
        "DATABRICKS_TOKEN",
    ] {
        command.env_remove(name);
    }
    command
}

/// `pqbench` with `stdin` and no extra environment.
pub(crate) fn pipe(args: &[&str], stdin: &[u8]) -> Output {
    pipe_env(args, stdin, &[])
}

/// `pqbench` with `stdin` and extra environment: a walk's context comes from
/// `PQB_*`.
pub(crate) fn pipe_env(args: &[&str], stdin: &[u8], env: &[(&str, &str)]) -> Output {
    let mut child = pqbench()
        .args(args)
        .envs(env.iter().copied())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let _ = child.stdin.take().unwrap().write_all(stdin);
    child.wait_with_output().unwrap()
}

/// One parent record, as a stream carries it.
pub(crate) fn parent(name: &str) -> Vec<u8> {
    format!(r#"{{"name":"{name}"}}"#).into_bytes()
}

/// The walk's config: `PQB_ENDPOINT` names the endpoint.
pub(crate) fn source(endpoint: &str) -> [(&str, &str); 1] {
    [("PQB_ENDPOINT", endpoint)]
}

/// The NDJSON records `stdout` carries.
pub(crate) fn ndjson(stdout: &[u8]) -> Vec<Value> {
    stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).expect("ndjson line"))
        .collect()
}

/// Render a record stream with `pqbench format`: the table a person reads.
pub(crate) fn format_table(bytes: &[u8]) -> String {
    let output = pipe_env(&["format"], bytes, &[]);
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

/// One endpoint that answers every request with `status` and `body`.
pub(crate) fn server(status: u16, body: &'static str) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().take(16) {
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
/// route wins, so put the more specific needle first. No match is a 404; a `0`
/// status closes the connection with no answer, which the caller sees as a
/// transport failure.
pub(crate) fn routes(routes: &'static [(&'static str, u16, &'static str)]) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().take(16) {
            let mut stream = stream.unwrap();
            let mut buffer = [0u8; 2048];
            let read = stream.read(&mut buffer).unwrap_or(0);
            let request = String::from_utf8_lossy(&buffer[..read]);
            let (status, body) = routes
                .iter()
                .find(|(needle, _, _)| request.contains(needle))
                .map(|(_, status, body)| (*status, *body))
                .unwrap_or((404, "{}"));
            if status == 0 {
                drop(stream);
                continue;
            }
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

/// The table-file document a local Parquet path names, under `local.local`.
pub(crate) fn table_file(path: &str) -> String {
    let file = path
        .rsplit('/')
        .find(|segment| !segment.is_empty())
        .unwrap_or(path);
    format!(
        "{{\"name\":\"{}\",\"blob\":\"{}\"}}\n",
        pqbench::v1::name::table_file_name(&pqbench::v1::name::local_table(path), file),
        pqbench::v1::name::blob_name(path)
    )
}

/// A `pqbench bytemass` process reading one file's table-file record.
pub(crate) fn measure(path: &str) -> std::process::Child {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pqbench"))
        .arg("bytemass")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(table_file(path).as_bytes())
        .unwrap();
    child
}

/// Measure one file and wait for its records.
pub(crate) fn measured(path: &str) -> Output {
    measure(path).wait_with_output().unwrap()
}
