//! `pqbench-driver run`: write the scripts, walk once, and process the
//! partitions the walk listed with bounded concurrency. The run is
//! append-only; `pqbench prune` deletes older versions.
//!
//! There is no map, no state machine, no retry and no socket: a version's
//! `_etag` and `_last_processed_time` are the state, and its script is the
//! transition. A finished partition is an instant no-op; a failed one keeps its
//! `{directory}.failed/` files and the command that fixes it.
//!
//! The run is one thread: it starts child processes while fewer than `jobs` are
//! active, polls the active ones, and sleeps a few milliseconds between polls.
//! No worker threads, no channels, no shared queue — the driver's state is the
//! two lists it walks.

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pqbench_model_v1::Partition;
use serde::Serialize;

use crate::process::{PinnedBinary, Proxy, Runner, Spawned};
use crate::run_control;
use crate::scripts::{self, Scripts};
use crate::store;
use crate::RunArgs;

/// Milliseconds in one day (24 hours).
const DAY_MS: u64 = 86_400_000;

struct Job {
    directory: PathBuf,
    partition: PathBuf,
    sample: Option<PathBuf>,
    etag: String,
    file_count: u64,
    /// The file this job's standard error is written to.
    stderr: PathBuf,
}

impl Job {
    /// The script's arguments: the result directory, the partition record, the
    /// sample record (empty when the walk named none), and the walk's etag.
    fn arguments(&self) -> Vec<String> {
        vec![
            self.directory.to_string_lossy().into_owned(),
            self.partition.to_string_lossy().into_owned(),
            self.sample
                .as_deref()
                .map(|sample| sample.to_string_lossy().into_owned())
                .unwrap_or_default(),
            self.etag.clone(),
        ]
    }

    /// The environment this job adds to the run's: its file count and the
    /// moment it started.
    fn environment(&self, base: &[(String, String)]) -> Vec<(String, String)> {
        let mut environment = base.to_vec();
        environment.push(("PQB_FILE_COUNT".into(), self.file_count.to_string()));
        environment.push(("PQB_NOW_MS".into(), now_ms().to_string()));
        environment
    }
}

pub(crate) fn run(args: &RunArgs) -> Result<(), String> {
    let store = store::absolute(&args.store);
    fs::create_dir_all(&store)
        .map_err(|error| format!("cannot create {}: {error}", store.display()))?;
    let _lock = store::lock(&store)?;
    let scripts = scripts::materialize(&store)?;
    let run_control = run_control::read()?;
    let binary = crate::process::PinnedBinary::open(&store, args.pqbench.as_deref())?;

    // One proxy for the whole run: every `pqbench` the two scripts start shares
    // its cache and its pacer. It dies with this function.
    let proxy = start_proxy(args, &binary, run_control.endpoint.as_deref())?;
    let runner = Runner::new(binary, run_control.step_timeout);

    let environment = base_environment(args, proxy.as_ref());
    walk(args, &store, &scripts, &runner, &environment)?;

    let partitions = store::read_walk(&store)?;
    let jobs_directory = store.join(".jobs");
    let _ = fs::remove_dir_all(&jobs_directory);
    fs::create_dir_all(&jobs_directory)
        .map_err(|error| format!("cannot create {}: {error}", jobs_directory.display()))?;
    let run_now_ms = now_ms();
    let mut jobs = Vec::new();
    for (at, partition) in partitions.iter().enumerate() {
        if let Some(max_age_days) = run_control.partition_max_age_days {
            let fresh = partition
                .first_file
                .as_ref()
                .and_then(|file| file.modification_time)
                .is_some_and(|added| {
                    run_now_ms.saturating_sub(added) <= max_age_days.saturating_mul(DAY_MS)
                });
            if !fresh {
                continue;
            }
        }
        let directory = store::version_path(&store, &partition.name, &partition.etag)?;
        if store::is_processed(&directory, &partition.etag) {
            continue;
        }
        jobs.push(create_job(at, partition, directory, &jobs_directory)?);
    }

    let failures = process(
        &runner,
        &store,
        &scripts.process,
        &environment,
        jobs,
        args.jobs(),
    );
    let _ = fs::remove_dir_all(&jobs_directory);
    report_failures(&failures)
}

/// Print every failed partition and fail the run when there was one.
fn report_failures(failures: &[String]) -> Result<(), String> {
    if failures.is_empty() {
        return Ok(());
    }
    for failure in failures {
        eprintln!("pqbench-driver: {failure}");
    }
    Err(format!(
        "{} partition{} failed",
        failures.len(),
        if failures.len() == 1 { "" } else { "s" }
    ))
}

/// Run `walk.sh`, which itself skips the walk when its period has not passed.
fn walk(
    args: &RunArgs,
    store: &Path,
    scripts: &Scripts,
    runner: &Runner,
    environment: &[(String, String)],
) -> Result<(), String> {
    let arguments = vec![
        store.to_string_lossy().into_owned(),
        args.walk_period_seconds.unwrap_or(0).to_string(),
        args.walk_tables
            .as_deref()
            .map(|tables| store::absolute(tables).to_string_lossy().into_owned())
            .unwrap_or_default(),
    ];
    runner.run_unbounded(store, &scripts.walk, &arguments, environment)
}

/// Process the partitions with at most `jobs` scripts at once, preserving each
/// failure's files and returning its message.
///
/// One loop: start jobs while there is room, poll the active ones, and sleep
/// briefly only when nothing finished on this pass. A finished job's stages are
/// removed; a failed one keeps its files under `{directory}.failed/`.
fn process(
    runner: &Runner,
    store: &Path,
    process_script: &Path,
    environment: &[(String, String)],
    jobs: Vec<Job>,
    parallel: usize,
) -> Vec<String> {
    let workers = parallel.max(1);
    let cores = crate::process::physical_cores();
    let mut free_cores: VecDeque<Option<usize>> = (0..workers)
        .map(|slot| (!cores.is_empty()).then(|| cores[slot % cores.len()]))
        .collect();
    let mut pending: VecDeque<Job> = jobs.into();
    let mut active: Vec<(Job, Spawned, Option<usize>)> = Vec::new();
    let mut failures = Vec::new();
    loop {
        while active.len() < workers {
            let Some(job) = pending.pop_front() else {
                break;
            };
            let core = free_cores.pop_front().flatten();
            match runner.spawn(
                process_script,
                &job.arguments(),
                &job.environment(environment),
                &job.stderr,
                core,
            ) {
                Ok(spawned) => active.push((job, spawned, core)),
                Err(error) => {
                    free_cores.push_back(core);
                    store::remove_stages(&job.directory);
                    failures.push(preserve(store, &job, &error));
                }
            }
        }
        if active.is_empty() {
            break;
        }
        let mut finished = false;
        let mut index = 0;
        while index < active.len() {
            let outcome = active[index].1.poll();
            let outcome = match outcome {
                Ok(None) => {
                    index += 1;
                    continue;
                }
                Ok(Some(outcome)) => outcome,
                Err(error) => Err(error),
            };
            let (job, spawned, core) = active.swap_remove(index);
            // Dropping the handle kills the script's process group, so a stray
            // background command cannot outlive the step.
            drop(spawned);
            free_cores.push_back(core);
            store::remove_stages(&job.directory);
            if let Err(error) = outcome {
                failures.push(preserve(store, &job, &error));
            }
            finished = true;
        }
        if !finished {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    failures
}

/// Keep a failed partition's input files under `{directory}.failed/`, and say
/// the command that fixes it.
fn preserve(store: &Path, job: &Job, error: &str) -> String {
    let failed = store::failed_path(&job.directory);
    let _ = fs::remove_dir_all(&failed);
    if let Err(cause) = fs::create_dir_all(&failed) {
        return format!("{error}\n  cannot preserve {}: {cause}", failed.display());
    }
    let partition = failed.join("partition.ndjson");
    if let Err(cause) = fs::copy(&job.partition, &partition) {
        eprintln!(
            "pqbench-driver: cannot preserve {}: {cause}",
            partition.display()
        );
    }
    let sample = match &job.sample {
        Some(sample) => {
            let kept = failed.join("sample.ndjson");
            if let Err(cause) = fs::copy(sample, &kept) {
                eprintln!(
                    "pqbench-driver: cannot preserve {}: {cause}",
                    kept.display()
                );
            }
            kept
        }
        None => PathBuf::new(),
    };
    let script = store.join("process-partition.sh");
    format!(
        "{error}\n  rerun by hand: bash -x {} {} {} {} {}",
        script.display(),
        job.directory.display(),
        partition.display(),
        sample.display(),
        job.etag
    )
}

fn create_job(
    at: usize,
    partition: &Partition,
    directory: PathBuf,
    jobs_directory: &Path,
) -> Result<Job, String> {
    if Partition::parse_name(&partition.name).is_none() {
        return Err(format!("{} is not a partition", partition.name));
    }
    let partition_file = jobs_directory.join(format!("{at}.partition.ndjson"));
    write_json(&partition_file, partition)?;
    let sample = partition.sample_file.as_ref();
    let sample_file = match sample {
        Some(sample) => {
            let path = jobs_directory.join(format!("{at}.sample.ndjson"));
            write_json(&path, sample)?;
            Some(path)
        }
        None => None,
    };
    Ok(Job {
        directory,
        partition: partition_file,
        sample: sample_file,
        etag: partition.etag.clone(),
        file_count: partition.file_count,
        stderr: jobs_directory.join(format!("{at}.stderr")),
    })
}

fn write_json(path: &Path, value: &impl Serialize) -> Result<(), String> {
    let text = serde_json::to_string(value)
        .map_err(|error| format!("cannot write {}: {error}", path.display()))?;
    fs::write(path, format!("{text}\n"))
        .map_err(|error| format!("cannot write {}: {error}", path.display()))
}

fn base_environment(args: &RunArgs, proxy: Option<&Proxy>) -> Vec<(String, String)> {
    let mut environment = vec![(
        "PQB_LOW_NETWORK".to_string(),
        if args.low_network { "1" } else { "0" }.to_string(),
    )];
    if let Some(proxy) = proxy {
        environment.push(("PQB_ENDPOINT".to_string(), proxy.endpoint().to_string()));
    }
    environment
}

/// Start the run's proxy when the run reaches a catalog: a `--walk-tables` run
/// with no endpoint configured reads local tables only, and starts none.
fn start_proxy(
    args: &RunArgs,
    binary: &PinnedBinary,
    config_endpoint: Option<&str>,
) -> Result<Option<Proxy>, String> {
    if args.walk_tables.is_some() && config_endpoint.is_none() && !endpoint_configured() {
        return Ok(None);
    }
    Proxy::start(binary).map(Some)
}

/// Whether the environment names the catalog endpoint the scripts would use.
fn endpoint_configured() -> bool {
    ["PQB_ENDPOINT", "DATABRICKS_HOST"]
        .iter()
        .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}
