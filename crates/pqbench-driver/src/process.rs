//! Running the driver's two scripts, pinned to the pqbench binary the driver
//! opened before any of them started.
//!
//! On Linux a script's `PQB_BIN` is `/proc/self/fd/{fd}` of the open image, so
//! replacing the binary on disk changes no running script. The image's
//! descriptor is inherited (its close-on-exec bit is cleared in the child).
//!
//! A child runs in its own process group and dies with the driver (Linux's
//! `PR_SET_PDEATHSIG`). A step that outlives its timeout kills the whole group,
//! so no `pqbench` a script started outlives the step. Dropping the guard kills
//! the group even after a successful script, so a stray background command
//! cannot leak.

use std::fs::File;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

/// The most of a failed script's standard error kept as its error.
const ERROR_BYTES: usize = 2000;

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

    /// Run `script` with `arguments` and `environment`, killing its process
    /// group at `self.step_timeout`.
    pub(crate) fn run(
        &self,
        script: &Path,
        arguments: &[String],
        environment: &[(String, String)],
    ) -> Result<Output, String> {
        self.execute(script, arguments, environment, Some(self.step_timeout))
    }

    /// Run `script` with no step limit: the walk runs table after table, so a
    /// per-step limit would kill a healthy one halfway.
    pub(crate) fn run_unbounded(
        &self,
        script: &Path,
        arguments: &[String],
        environment: &[(String, String)],
    ) -> Result<Output, String> {
        self.execute(script, arguments, environment, None)
    }

    fn execute(
        &self,
        script: &Path,
        arguments: &[String],
        environment: &[(String, String)],
        limit: Option<Duration>,
    ) -> Result<Output, String> {
        let name = format!(
            "{} {}",
            script.display(),
            arguments
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(" ")
        );
        let mut command = Command::new(script);
        command
            .args(arguments)
            .env("PQB_BIN", self.binary.program())
            .envs(environment.iter().map(|(key, value)| (key, value)))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(unix)]
        command.process_group(0);
        #[cfg(target_os = "linux")]
        {
            let descriptor = self.binary.raw_descriptor();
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
        let child = command
            .spawn()
            .map_err(|error| format!("cannot start {name}: {error}"))?;
        let pid = child.id() as i32;
        let guard = KillGroup { pid };
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = sender.send(child.wait_with_output());
        });
        let output = match limit {
            None => receiver
                .recv()
                .map_err(|_| format!("{name} was lost"))?
                .map_err(|error| format!("{name} was lost: {error}"))?,
            Some(limit) => match receiver.recv_timeout(limit) {
                Ok(output) => output.map_err(|error| format!("{name} was lost: {error}"))?,
                Err(RecvTimeoutError::Timeout) => {
                    guard.kill();
                    let output = receiver
                        .recv()
                        .map_err(|_| format!("{name} was lost"))?
                        .map_err(|error| format!("{name} was lost: {error}"))?;
                    return Err(format!(
                        "{name} timed out after {limit:?} and was killed{}",
                        tail(&output.stderr)
                    ));
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(format!("{name} was lost"));
                }
            },
        };
        drop(guard);
        if output.status.success() {
            Ok(output)
        } else {
            Err(failure(&name, output.status, &output.stderr))
        }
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

fn failure(name: &str, status: std::process::ExitStatus, stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let text = text.trim();
    if text.is_empty() {
        format!("{name} {status}")
    } else {
        format!("{name} {status}: {}", tail(stderr))
    }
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
