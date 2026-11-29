//! The in-process lease cache: one table's vended credentials, asked once.
//!
//! A storage-reading level resolves each table's vended `AWS_*` environment
//! before it reads the table's files, and a table can name thousands of files.
//! [`Leases`] remembers that answer for the command's lifetime, so the catalog
//! is asked once per table, not once per file: a lease is refreshed five
//! minutes before it expires (or at half its lifetime, when that is shorter),
//! a catalog that vends nothing is remembered briefly, and a failure is
//! remembered for thirty seconds so a broken table's files do not each retry
//! the same call.
//!
//! The cache is single-threaded by construction — `Rc<RefCell<…>>`, no mutex,
//! no thread — because the CLI runs every command on one task. A burst of
//! files from one table is serialized by a per-table [`Notify`]: the first
//! caller vendors, the rest wait and read the one answer.
//!
//! Vended credentials are session state: they stay in memory, and never ride a
//! Table or TableFile document.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pqbench::v1::Credentials;
use pqbench::Workspace;
use tokio::sync::Notify;

use crate::CliError;

/// How long before expiry a lease is refreshed.
const REFRESH_MARGIN: Duration = Duration::from_secs(5 * 60);

/// When the catalog reports no expiry, assume the usual STS lifetime.
const ASSUMED_LIFETIME: Duration = Duration::from_secs(60 * 60);

/// How long a "the catalog vends nothing" answer is remembered.
const AMBIENT_TTL: Duration = Duration::from_secs(5 * 60);

/// How long a failed vending call is remembered.
const FAILED_TTL: Duration = Duration::from_secs(30);

/// The most leases one command remembers. A walk over a large metastore can
/// name more tables than memory should hold, so the cache stays bounded and
/// evicts the entry that would expire first.
const MAX_ENTRIES: usize = 4096;

/// The command's lease cache.
pub(crate) struct Leases {
    workspace: Workspace,
    entries: RefCell<BTreeMap<String, Cached>>,
    /// The table whose vend is running, so a burst of its files waits for that
    /// one answer. A finished vend removes its own entry.
    inflight: RefCell<BTreeMap<String, Rc<Notify>>>,
}

impl Leases {
    /// An empty cache over `workspace`, which vends the leases.
    pub(crate) fn new(workspace: Workspace) -> Self {
        Self {
            workspace,
            entries: RefCell::new(BTreeMap::new()),
            inflight: RefCell::new(BTreeMap::new()),
        }
    }

    /// The `AWS_*` options to read `table` with; empty means ambient.
    ///
    /// # Errors
    /// Fails when the catalog refuses the table, or when the request cannot be
    /// sent; a table the catalog vends nothing for is the ambient environment,
    /// not a failure.
    pub(crate) async fn resolve_env(
        &self,
        table: &str,
    ) -> Result<BTreeMap<String, String>, CliError> {
        // The synthetic `local` catalog is a path, not a catalog: it never
        // vends.
        if table.starts_with("catalogs/local/") {
            return Ok(BTreeMap::new());
        }
        loop {
            if let Some(cached) = self.lookup(table) {
                return cached.result();
            }
            let waiting = self.inflight.borrow().get(table).cloned();
            match waiting {
                Some(notify) => notify.notified().await,
                None => return self.refresh(table).await,
            }
        }
    }

    /// Vend `table` while holding its flight: the answer is cached before the
    /// flight is cleared, so a waiter that wakes reads it.
    async fn refresh(&self, table: &str) -> Result<BTreeMap<String, String>, CliError> {
        let notify = Rc::new(Notify::new());
        self.inflight
            .borrow_mut()
            .insert(table.to_string(), Rc::clone(&notify));
        let flight = Flight {
            leases: self,
            table,
            notified: notify,
        };
        let result = match vend(&self.workspace, table).await {
            Ok(credentials) => {
                let cached = Cached::new(credentials, Instant::now());
                self.put(table, cached.clone());
                cached.result()
            }
            Err(error) => {
                self.put(table, Cached::failed(&error, Instant::now()));
                Err(error)
            }
        };
        // The answer is cached before the flight clears, so a waiter that
        // wakes reads it instead of asking again.
        drop(flight);
        result
    }

    /// The cached answer while it may still be sent.
    fn lookup(&self, table: &str) -> Option<Cached> {
        let now = Instant::now();
        self.entries
            .borrow()
            .get(table)
            .filter(|cached| cached.fresh(now))
            .cloned()
    }

    /// Remember an answer. The cache is capped: expired entries go first, then
    /// the entry closest to expiry, so a walk that names every table of a large
    /// metastore still holds the leases it is most likely to reuse.
    fn put(&self, table: &str, cached: Cached) {
        let mut entries = self.entries.borrow_mut();
        if entries.len() >= MAX_ENTRIES {
            let now = Instant::now();
            entries.retain(|_, cached| cached.usable(now));
            while entries.len() >= MAX_ENTRIES {
                let Some(earliest) = entries
                    .iter()
                    .min_by_key(|(_, cached)| cached.expire_time())
                    .map(|(table, _)| table.clone())
                else {
                    break;
                };
                entries.remove(&earliest);
            }
        }
        entries.insert(table.to_string(), cached);
    }
}

/// The table's flight, cleared when the vend finishes or is dropped.
struct Flight<'a> {
    leases: &'a Leases,
    table: &'a str,
    notified: Rc<Notify>,
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.leases.inflight.borrow_mut().remove(self.table);
        self.notified.notify_waiters();
    }
}

/// One table's vended credentials: the catalog's, or the ambient environment
/// when it vends nothing (or there is no catalog to ask).
async fn vend(workspace: &Workspace, table: &str) -> Result<Option<Credentials>, CliError> {
    if workspace.config().endpoint.is_empty() {
        return Ok(None);
    }
    match pqbench::credentials::get::get(workspace, table).await {
        Ok(credentials) => Ok(credentials),
        // A principal without the vending privilege still may read under its
        // ambient credentials; let the storage read decide.
        Err(pqbench::credentials::get::Error::Http(pqbench::http::Error::Status {
            status: 400 | 403 | 404 | 501,
            ..
        })) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// One remembered answer: the table's `AWS_*` options, the ambient environment,
/// or the failure the catalog reported.
#[derive(Clone)]
enum Cached {
    Vended {
        env: BTreeMap<String, String>,
        refresh_time: Instant,
        expire_time: Instant,
    },
    Ambient {
        expire_time: Instant,
    },
    Failed {
        message: String,
        expire_time: Instant,
    },
}

impl Cached {
    fn failed(error: &CliError, now: Instant) -> Self {
        Cached::Failed {
            message: error.to_string(),
            expire_time: now + FAILED_TTL,
        }
    }

    fn new(credentials: Option<Credentials>, now: Instant) -> Self {
        let Some(credentials) = credentials else {
            return Cached::Ambient {
                expire_time: now + AMBIENT_TTL,
            };
        };
        let lifetime = match credentials.expire_time {
            Some(expire_time_ms) => remaining(expire_time_ms).unwrap_or(Duration::ZERO),
            None => ASSUMED_LIFETIME,
        };
        let expire_time = now + lifetime;
        let margin = REFRESH_MARGIN.min(lifetime / 2);
        Cached::Vended {
            env: credentials.to_env(),
            refresh_time: expire_time - margin,
            expire_time,
        }
    }

    fn fresh(&self, now: Instant) -> bool {
        match self {
            Cached::Vended { refresh_time, .. } => now < *refresh_time,
            Cached::Ambient { expire_time } | Cached::Failed { expire_time, .. } => {
                now < *expire_time
            }
        }
    }

    /// Whether the entry may still be served: a lease past its refresh time is
    /// still unexpired, so the bounded cache keeps it over an expired one.
    fn usable(&self, now: Instant) -> bool {
        match self {
            Cached::Vended { expire_time, .. } => now < *expire_time,
            Cached::Ambient { .. } | Cached::Failed { .. } => self.fresh(now),
        }
    }

    /// When the entry stops being servable: what the bounded cache evicts by.
    fn expire_time(&self) -> Instant {
        match self {
            Cached::Vended { expire_time, .. }
            | Cached::Ambient { expire_time }
            | Cached::Failed { expire_time, .. } => *expire_time,
        }
    }

    fn result(&self) -> Result<BTreeMap<String, String>, CliError> {
        match self {
            Cached::Vended { env, .. } => Ok(env.clone()),
            Cached::Ambient { .. } => Ok(BTreeMap::new()),
            Cached::Failed { message, .. } => Err(message.clone().into()),
        }
    }
}

/// How long until an epoch-millisecond instant; `None` when it is already past.
fn remaining(epoch_ms: u64) -> Option<Duration> {
    let expiry = UNIX_EPOCH + Duration::from_millis(epoch_ms);
    expiry.duration_since(SystemTime::now()).ok()
}

/// An epoch-millisecond instant as a duration from now: the tests' leases.
#[cfg(test)]
fn expire_time(expires_in: Duration) -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        });
    now.saturating_add(u64::try_from(expires_in.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workspace() -> Workspace {
        Workspace::new(pqbench::Config::default()).expect("the workspace builds")
    }

    fn lease(expires_in: Duration) -> Option<Credentials> {
        Some(Credentials {
            access_key_id: Some("key".to_string()),
            secret_access_key: Some("secret".to_string()),
            session_token: Some("token".to_string()),
            expire_time: Some(expire_time(expires_in)),
        })
    }

    #[test]
    fn a_hour_lease_refreshes_five_minutes_before_expiry() {
        let now = Instant::now();
        let cached = Cached::new(lease(Duration::from_secs(3600)), now);
        assert!(cached.fresh(now + Duration::from_secs(54 * 60)));
        assert!(!cached.fresh(now + Duration::from_secs(56 * 60)));
    }

    #[test]
    fn a_short_lease_refreshes_at_half_life() {
        let now = Instant::now();
        let cached = Cached::new(lease(Duration::from_secs(480)), now);
        assert!(cached.fresh(now + Duration::from_secs(3 * 60)));
        assert!(!cached.fresh(now + Duration::from_secs(5 * 60)));
    }

    #[test]
    fn no_expiry_uses_the_conservative_hour() {
        let now = Instant::now();
        let cached = Cached::new(
            Some(Credentials {
                access_key_id: Some("key".to_string()),
                ..Credentials::default()
            }),
            now,
        );
        assert!(cached.fresh(now + Duration::from_secs(54 * 60)));
        assert!(!cached.fresh(now + Duration::from_secs(56 * 60)));
    }

    #[test]
    fn an_ambient_answer_is_remembered_briefly() {
        let now = Instant::now();
        let cached = Cached::new(None, now);
        assert!(cached.fresh(now + Duration::from_secs(4 * 60)));
        assert!(!cached.fresh(now + Duration::from_secs(6 * 60)));
        assert!(cached
            .result()
            .expect("ambient is not a failure")
            .is_empty());
    }

    #[test]
    fn a_failed_vend_is_remembered_briefly() {
        let now = Instant::now();
        let error: CliError = "boom".into();
        let cached = Cached::failed(&error, now);
        assert!(cached.fresh(now + Duration::from_secs(1)));
        assert!(!cached.fresh(now + FAILED_TTL + Duration::from_secs(1)));
    }

    /// A vended lease is the `AWS_*` map the storage client reads.
    #[test]
    fn a_vended_lease_is_the_aws_environment() {
        let now = Instant::now();
        let cached = Cached::new(lease(Duration::from_secs(3600)), now);
        let env = cached.result().expect("a vended lease");
        assert_eq!(env["AWS_ACCESS_KEY_ID"], "key");
        assert_eq!(env["AWS_SECRET_ACCESS_KEY"], "secret");
        assert_eq!(env["AWS_SESSION_TOKEN"], "token");
    }

    /// The synthetic `local` catalog never asks the catalog.
    #[tokio::test]
    async fn the_local_catalog_is_never_vended() {
        let leases = Leases::new(workspace());
        assert!(leases
            .resolve_env("catalogs/local/schemas/local/tables/t")
            .await
            .expect("a local table is ambient")
            .is_empty());
        assert!(leases.entries.borrow().is_empty());
    }

    /// The cache is bounded: a walk that names more tables than the cap
    /// remembers at most the cap, and keeps the leases that expire last.
    #[test]
    fn the_lease_cache_is_bounded() {
        let leases = Leases::new(workspace());
        let now = Instant::now();
        for index in 0..(MAX_ENTRIES * 2) {
            let expiry = now + Duration::from_secs(60 + index as u64);
            leases.put(
                &format!("table-{index}"),
                Cached::Vended {
                    env: BTreeMap::new(),
                    refresh_time: expiry - Duration::from_secs(1),
                    expire_time: expiry,
                },
            );
        }
        let entries = leases.entries.borrow();
        assert_eq!(entries.len(), MAX_ENTRIES);
        assert!(
            !entries.contains_key("table-0"),
            "the earliest expiry stayed"
        );
        assert!(entries.contains_key(&format!("table-{}", MAX_ENTRIES * 2 - 1)));
    }

    /// A fresh lease answers without asking the catalog, and an expired one
    /// is vended again; the flight a vend held is cleared either way.
    #[tokio::test]
    async fn a_fresh_lease_is_served_and_an_expired_one_is_vended_again() {
        let leases = Leases::new(workspace());
        let table = "catalogs/c/schemas/s/tables/t";
        leases.put(
            table,
            Cached::new(lease(Duration::from_secs(3600)), Instant::now()),
        );
        let env = leases.resolve_env(table).await.expect("the cached lease");
        assert_eq!(env["AWS_ACCESS_KEY_ID"], "key");
        assert!(leases.inflight.borrow().is_empty());

        let expired = "catalogs/c/schemas/s/tables/expired";
        leases.put(expired, Cached::new(lease(Duration::ZERO), Instant::now()));
        assert!(leases
            .resolve_env(expired)
            .await
            .expect("a workspace with no catalog is ambient")
            .is_empty());
        assert!(matches!(
            leases.lookup(expired),
            Some(Cached::Ambient { .. })
        ));
        assert!(leases.inflight.borrow().is_empty());
    }
}
