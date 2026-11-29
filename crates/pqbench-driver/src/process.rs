//! Running the driver's two scripts, pinned to the pqbench binary the driver
//! opened before any of them started.
//!
//! On Linux a script's `PQB_BIN` is `/proc/self/fd/{fd}` of the open image, so
//! replacing the binary on disk changes no running script. The image's
//! descriptor is inherited (its close-on-exec bit is cleared in the child).
//!
//! A child runs in its own process group and dies with the driver (Linux's
//! `PR_SET_PDEATHSIG`). A step that outlives its timeout kills the whole group,
//! so no `pqbench` a script started outlives the step. Dropping the handle kills
//! the group even after a successful script, so a stray background command
//! cannot leak.
//!
//! Everything here is single-threaded: a child's standard error goes straight to
//! a file the driver owns, and the driver polls the child with `try_wait`. No
//! waiter thread, no channel, no shared state.
//!
//! A run that reaches a catalog also starts one `pqbench proxy` from the same
//! pinned image and points the scripts at it, so every `pqbench` the run starts
//! shares that proxy's one cache and one pacer. It dies with the driver like any
//! other child.

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

/// The most of a failed script's standard error kept as its error.
const ERROR_BYTES: usize = 2000;

/// How long the driver waits between polls of a running child.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

pub(crate) struct Runner {
    binary: PinnedBinary,
    step_timeout: Duration,
}

impl Runner {
    pub(crate) fn new(binary: PinnedBinary, step_timeout: Duration) -> Self {
        Runner {
            binary,
            step_timeout,
        }
    }

    /// Start `script` with `arguments` and `environment`, its standard error
    /// written to `stderr_path`, killing its process group at the step timeout.
    pub(crate) fn spawn(
        &self,
        script: &Path,
        arguments: &[String],
        environment: &[(String, String)],
        stderr_path: &Path,
    ) -> Result<Spawned, String> {
        let name = format!(
            "{} {}",
            script.display(),
            arguments
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(" ")
        );
        let stderr = File::create(stderr_path)
            .map_err(|error| format!("cannot write {}: {error}", stderr_path.display()))?;
        let mut command = Command::new(script);
        command
            .args(arguments)
            .env("PQB_BIN", self.binary.program())
            .envs(environment.iter().map(|(key, value)| (key, value)))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr));
        #[cfg(unix)]
        command.process_group(0);
        self.binary.pin(&mut command);
        let child = command
            .spawn()
            .map_err(|error| format!("cannot start {name}: {error}"))?;
        let pid = child.id() as i32;
        Ok(Spawned {
            child,
            group: KillGroup { pid },
            started: Instant::now(),
            stderr_path: stderr_path.to_path_buf(),
            limit: Some(self.step_timeout),
            name,
        })
    }

    /// Run `script` with no step limit: the walk runs table after table, so a
    /// per-step limit would kill a healthy one halfway. Its standard error goes
    /// to `{store}/.driver-jobs/walk.stderr`, so a failed walk can be read.
    pub(crate) fn run_unbounded(
        &self,
        store: &Path,
        script: &Path,
        arguments: &[String],
        environment: &[(String, String)],
    ) -> Result<(), String> {
        let directory = store.join(".driver-jobs");
        std::fs::create_dir_all(&directory)
            .map_err(|error| format!("cannot create {}: {error}", directory.display()))?;
        let mut spawned = self.spawn_unbounded(
            script,
            arguments,
            environment,
            &directory.join("walk.stderr"),
        )?;
        loop {
            match spawned.poll()? {
                Some(outcome) => return outcome,
                None => std::thread::sleep(POLL_INTERVAL),
            }
        }
    }

    fn spawn_unbounded(
        &self,
        script: &Path,
        arguments: &[String],
        environment: &[(String, String)],
        stderr_path: &Path,
    ) -> Result<Spawned, String> {
        let mut spawned = self.spawn(script, arguments, environment, stderr_path)?;
        spawned.limit = None;
        Ok(spawned)
    }
}

/// One started script: the child, its process group, and the file its standard
/// error is written to.
pub(crate) struct Spawned {
    child: Child,
    group: KillGroup,
    started: Instant,
    stderr_path: PathBuf,
    limit: Option<Duration>,
    name: String,
}

impl Spawned {
    /// Whether the child finished: `None` while it runs, `Some` with its
    /// outcome when it exited. A step past its limit is killed and reaped here.
    ///
    /// # Errors
    /// Fails when the child cannot be waited on.
    pub(crate) fn poll(&mut self) -> Result<Option<Result<(), String>>, String> {
        let lost = |error: std::io::Error| format!("{} was lost: {error}", self.name);
        if let Some(status) = self.child.try_wait().map_err(lost)? {
            return Ok(Some(outcome(&self.name, status, &self.stderr())));
        }
        let Some(limit) = self.limit else {
            return Ok(None);
        };
        if self.started.elapsed() <= limit {
            return Ok(None);
        }
        self.group.kill();
        self.child.wait().map_err(lost)?;
        let stderr = self.stderr();
        Ok(Some(Err(format!(
            "{} timed out after {limit:?} and was killed{}",
            self.name,
            tail(&stderr)
        ))))
    }

    /// The last [`ERROR_BYTES`] of the script's standard error.
    fn stderr(&self) -> Vec<u8> {
        read_tail(&self.stderr_path)
    }
}

/// The pqbench image the scripts run.
pub(crate) struct PinnedBinary {
    file: File,
    #[cfg(not(target_os = "linux"))]
    path: PathBuf,
}

impl PinnedBinary {
    /// Pin the binary: `explicit` when the operator named one, else the
    /// `pqbench` beside this executable, else the one on `PATH`.
    pub(crate) fn open(explicit: Option<&Path>) -> Result<Self, String> {
        let path = match explicit {
            Some(path) => path.to_path_buf(),
            None => default_binary()?,
        };
        let file = File::open(&path).map_err(|error| {
            format!("cannot open the pqbench binary {}: {error}", path.display())
        })?;
        #[cfg(target_os = "linux")]
        let _ = path;
        Ok(PinnedBinary {
            file,
            #[cfg(not(target_os = "linux"))]
            path,
        })
    }

    /// What a script runs as `PQB_BIN`.
    fn program(&self) -> String {
        #[cfg(target_os = "linux")]
        {
            format!("/proc/self/fd/{}", self.file.as_raw_fd())
        }
        #[cfg(not(target_os = "linux"))]
        {
            self.path.to_string_lossy().into_owned()
        }
    }

    #[cfg(target_os = "linux")]
    fn raw_descriptor(&self) -> i32 {
        self.file.as_raw_fd()
    }

    /// A command running this image.
    fn command(&self) -> Command {
        let mut command = Command::new(self.program());
        self.pin(&mut command);
        command
    }

    /// Pin `command`'s child to this image and to the driver's lifetime: it
    /// inherits the image's descriptor (Linux clears its close-on-exec bit) and
    /// is killed when the driver goes away.
    fn pin(&self, command: &mut Command) {
        #[cfg(target_os = "linux")]
        {
            let descriptor = self.raw_descriptor();
            let parent = std::process::id() as libc::pid_t;
            // SAFETY: `fcntl`, `prctl`, `getppid`, and `_exit` are
            // async-signal-safe, so they may run between fork and exec.
            unsafe {
                command.pre_exec(move || {
                    if libc::fcntl(descriptor, libc::F_SETFD, 0) == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                    if libc::getppid() != parent {
                        libc::_exit(1);
                    }
                    Ok(())
                });
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = command;
    }
}

/// A `pqbench proxy` the run's scripts point their catalog requests at: the
/// bound address it advertised, and the child that serves it.
pub(crate) struct Proxy {
    child: Child,
    endpoint: String,
}

impl Proxy {
    /// Start `pqbench proxy` from `binary` on an ephemeral port and read the
    /// endpoint it prints, which is the one line it writes when ready.
    pub(crate) fn start(binary: &PinnedBinary) -> Result<Self, String> {
        let mut command = binary.command();
        command
            .args(["proxy", "--bind", "127.0.0.1:0"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child = command
            .spawn()
            .map_err(|error| format!("cannot start pqbench proxy: {error}"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "pqbench proxy has no standard output".to_string())?;
        let mut proxy = Proxy {
            child,
            endpoint: String::new(),
        };
        for line in BufReader::new(stdout).lines() {
            let line =
                line.map_err(|error| format!("cannot read the pqbench proxy's output: {error}"))?;
            let endpoint = line.trim();
            if !endpoint.is_empty() {
                proxy.endpoint = endpoint.to_string();
                return Ok(proxy);
            }
        }
        Err("pqbench proxy exited before printing its endpoint".to_string())
    }

    /// The URL the scripts name as `PQB_ENDPOINT`.
    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn default_binary() -> Result<PathBuf, String> {
    let executable = std::env::current_exe()
        .map_err(|error| format!("cannot find the pqbench-driver executable: {error}"))?;
    let sibling = executable.with_file_name("pqbench");
    if sibling.is_file() {
        return Ok(sibling);
    }
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
        .map(|directory| directory.join("pqbench"))
        .find(|candidate| candidate.is_file())
        .ok_or_else(|| "cannot find the pqbench binary: pass --pqbench".to_string())
}

/// Kill a script's process group when it goes out of scope.
struct KillGroup {
    pid: i32,
}

impl KillGroup {
    fn kill(&self) {
        #[cfg(unix)]
        // SAFETY: a negative pid signals the process group whose leader is
        // `pid`; the kernel checks it, so an exited group is just `ESRCH`.
        unsafe {
            libc::kill(-self.pid, libc::SIGKILL);
        }
    }
}

impl Drop for KillGroup {
    fn drop(&mut self) {
        self.kill();
    }
}

/// A finished script's outcome, naming the script and its status.
fn outcome(name: &str, status: ExitStatus, stderr: &[u8]) -> Result<(), String> {
    if status.success() {
        Ok(())
    } else {
        Err(failure(name, status, stderr))
    }
}

fn failure(name: &str, status: ExitStatus, stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let text = text.trim();
    if text.is_empty() {
        format!("{name} {status}")
    } else {
        format!("{name} {status}: {}", tail(stderr))
    }
}

/// The last [`ERROR_BYTES`] of `path`, or nothing when it cannot be read.
fn read_tail(path: &Path) -> Vec<u8> {
    let Ok(mut file) = File::open(path) else {
        return Vec::new();
    };
    let length = file.metadata().map(|metadata| metadata.len()).unwrap_or(0);
    let skip = length.saturating_sub(ERROR_BYTES as u64);
    if skip > 0 && file.seek(SeekFrom::Start(skip)).is_err() {
        return Vec::new();
    }
    let mut bytes = Vec::new();
    if file.read_to_end(&mut bytes).is_err() {
        return Vec::new();
    }
    bytes
}

/// The last [`ERROR_BYTES`] of a script's standard error, with the newline a
/// message prefix wraps around.
pub(crate) fn tail(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let text = text.trim();
    if text.is_empty() {
        return String::new();
    }
    let text = if text.len() <= ERROR_BYTES {
        text
    } else {
        let mut start = text.len() - ERROR_BYTES;
        while !text.is_char_boundary(start) {
            start += 1;
        }
        &text[start..]
    };
    format!(": {text}")
}
