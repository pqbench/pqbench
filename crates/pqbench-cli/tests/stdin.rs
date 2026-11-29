//! Standard input kinds: a socket (a notebook kernel's stdin) is not a stream,
//! so a command must not read it and block; a redirected file is a stream.

use std::io::Write;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

fn pqbench() -> Command {
    Command::new(env!("CARGO_BIN_EXE_pqbench"))
}

/// Wait for `child`, killing it and failing when it outlives the deadline: a
/// command that reads a stdin it should not blocks, and a block must fail.
fn wait_or_kill(mut child: Child, args: &[&str]) -> Output {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if child.try_wait().unwrap().is_some() {
            return child.wait_with_output().unwrap();
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            panic!("{args:?} blocked reading standard input");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Run `pqbench` with stdin a connected socket whose peer stays open, so a read
/// would block instead of reaching end of input.
fn socket_stdin(args: &[&str]) -> Output {
    let (child_end, peer) = UnixStream::pair().unwrap();
    let child = pqbench()
        .args(args)
        .stdin(Stdio::from(OwnedFd::from(child_end)))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let output = wait_or_kill(child, args);
    drop(peer);
    output
}

/// A local Parquet file beside the tests: the commands that lint or verify one
/// take it as a path, not from standard input.
const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/small_reddit_none.parquet"
);

#[test]
fn a_command_does_not_read_a_socket_standard_input() {
    for args in [
        &["list", "partitions"][..],
        &["list", "files"][..],
        &["bytemass"][..],
        &["diff", "-", "unused.parquet"][..],
        &["summarize", "columns"][..],
        &["get", "suggestion", FIXTURE][..],
        &["list", "partition-suggestions"][..],
        &["get", "partition-price"][..],
        &["sample", "files", "--rate", "1"][..],
        &["summarize", "partition-versions"][..],
    ] {
        let output = socket_stdin(args);
        assert!(
            !output.status.success(),
            "{args:?} succeeded on a socket standard input"
        );
        assert!(
            String::from_utf8_lossy(&output.stderr).starts_with("error: "),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// The failure names the record the command reads, so a caller piping the wrong
/// resource is told which one it wanted.
#[test]
fn a_non_stream_failure_names_the_record_the_command_reads() {
    for (args, resource) in [
        (&["get", "suggestion", FIXTURE][..], "suggestion"),
        (&["list", "partition-suggestions"][..], "partition"),
        (&["get", "partition-price"][..], "partition"),
    ] {
        let output = socket_stdin(args);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(&format!("{resource} records on standard input")),
            "{args:?}: {stderr}"
        );
    }
}

#[test]
fn a_redirected_file_is_a_stream() {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"{\"kind\":\"pqbench.catalog\",\"version\":1,\"name\":\"dbx_samples\"}\n")
        .unwrap();
    file.flush().unwrap();

    let output = pqbench()
        .args(["format"])
        .stdin(Stdio::from(file.reopen().unwrap()))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("dbx_samples"),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}
