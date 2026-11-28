//! `pqbench-driver run`: write the scripts, walk once, process the partitions
//! the walk listed with bounded concurrency, and prune what the walk no longer
//! lists.
//!
//! There is no map, no state machine, no retry and no socket: a version's
//! `_etag` and `_last_processed_time` are the state, and its script is the
//! transition. A finished partition is an instant no-op; a failed one keeps its
//! `{directory}.failed/` files and the command that fixes it.

use std::collections::{BTreeSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use pqbench_model_v1::Partition;
use serde::Serialize;

use crate::process::Runner;
use crate::run_control;
use crate::scripts::{self, Scripts};
use crate::store;
use crate::RunArgs;

#[derive(Clone)]
struct Job {
    directory: PathBuf,
    partition: PathBuf,
    sample: Option<PathBuf>,
    etag: String,
    file_count: u64,
}

pub(crate) fn run(args: &RunArgs) -> Result<(), String> {
    let store = store::absolute(&args.store);
    fs::create_dir_all(&store)
        .map_err(|error| format!("cannot create {}: {error}", store.display()))?;
    let scripts = scripts::materialize(&store)?;
    let run_control = run_control::read()?;
    let binary = crate::process::PinnedBinary::open(args.pqbench.as_deref())?;
    let runner = Runner::new(binary, run_control.step_timeout);

    let environment = base_environment(args);
    walk(args, &store, &scripts, &runner, &environment)?;

    let partitions = store::read_walk(&store)?;
    let jobs_directory = store.join("jobs");
    let _ = fs::remove_dir_all(&jobs_directory);
    fs::create_dir_all(&jobs_directory)
        .map_err(|error| format!("cannot create {}: {error}", jobs_directory.display()))?;
    let mut expected = BTreeSet::new();
    let mut jobs = Vec::new();
    for (at, partition) in partitions.iter().enumerate() {
        let directory = store::version_path(&store, &partition.name, &partition.etag);
        expected.insert(directory.clone());
        if store::is_processed(&directory, &partition.etag) {
            continue;
        }
        jobs.push(create_job(at, partition, directory, &jobs_directory)?);
    }

    let failures = process(
        runner,
        &store,
        &scripts.process,
        &environment,
        jobs,
        args.jobs(),
    );
    let _ = fs::remove_dir_all(&jobs_directory);
    store::prune(&store, &expected)?;

    if failures.is_empty() {
        return Ok(());
    }
    for failure in &failures {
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
    runner
        .run_unbounded(&scripts.walk, &arguments, environment)
        .map(|_| ())
}

/// Process the partitions with at most `jobs` scripts at once, preserving each
/// failure's files and returning its message.
fn process(
    runner: Runner,
    store: &Path,
    process_script: &Path,
    environment: &[(String, String)],
    jobs: Vec<Job>,
    parallel: usize,
) -> Vec<String> {
    if jobs.is_empty() {
        return Vec::new();
    }
    let count = jobs.len();
    let queue = Arc::new(Mutex::new(VecDeque::from(jobs)));
    let failures = Arc::new(Mutex::new(Vec::new()));
    let workers = parallel.max(1).min(count);
    let runner = Arc::new(runner);
    let mut handles = Vec::new();
    for _ in 0..workers {
        let queue = Arc::clone(&queue);
        let failures = Arc::clone(&failures);
        let runner = Arc::clone(&runner);
        let store = store.to_path_buf();
        let process_script = process_script.to_path_buf();
        let environment = environment.to_vec();
        handles.push(std::thread::spawn(move || loop {
            let job = queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .pop_front();
            let Some(job) = job else {
                break;
            };
            let arguments = vec![
                job.directory.to_string_lossy().into_owned(),
                job.partition.to_string_lossy().into_owned(),
                job.sample
                    .as_deref()
                    .map(|sample| sample.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                job.etag.clone(),
            ];
            let mut job_environment = environment.clone();
            job_environment.push(("PQB_FILE_COUNT".into(), job.file_count.to_string()));
            job_environment.push(("PQB_NOW_MS".into(), now_ms().to_string()));
            let outcome = runner.run(&process_script, &arguments, &job_environment);
            store::remove_stages(&job.directory);
            if let Err(error) = outcome {
                let message = preserve(&store, &job, &error);
                failures
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(message);
            }
        }));
    }
    for handle in handles {
        if let Err(error) = handle.join() {
            let message = error
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| error.downcast_ref::<&str>().map(|text| (*text).to_string()))
                .unwrap_or_else(|| "a worker panicked".to_string());
            failures
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(message);
        }
    }
    Arc::try_unwrap(failures)
        .map(|failures| failures.into_inner().unwrap_or_default())
        .unwrap_or_default()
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
    })
}

fn write_json(path: &Path, value: &impl Serialize) -> Result<(), String> {
    let text = serde_json::to_string(value)
        .map_err(|error| format!("cannot write {}: {error}", path.display()))?;
    fs::write(path, format!("{text}\n"))
        .map_err(|error| format!("cannot write {}: {error}", path.display()))
}

fn base_environment(args: &RunArgs) -> Vec<(String, String)> {
    let mut environment = vec![(
        "PQB_LOW_NETWORK".to_string(),
        if args.low_network { "1" } else { "0" }.to_string(),
    )];
    if let Some(socket) = &args.daemon_socket {
        environment.push((
            "PQB_DAEMON_SOCK".to_string(),
            store::absolute(socket).to_string_lossy().into_owned(),
        ));
    }
    environment
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}
