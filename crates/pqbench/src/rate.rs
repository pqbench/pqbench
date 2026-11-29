//! The catalog pacer: a strict-interval limiter a workspace holds.
//!
//! A catalog that answers many requests a second throttles them at a
//! per-endpoint ceiling. [`CatalogRate`] spaces the workspace's catalog
//! requests at the rate its configuration names — one request per
//! `1 / rps` seconds, no burst — so the ceiling is never reached instead of
//! being discovered. A `429` answer holds the limiter for the catalog's
//! `Retry-After`, so every request the workspace would send next waits, not
//! just the one that was throttled.
//!
//! The limiter is one in-process queue: a request that is refused its turn
//! awaits the pacer's own timer, which is cooperative (no OS thread). A second
//! workspace shares nothing, which is the point — the process owns its pacing.

use std::time::Duration;

use tokio::sync::Mutex;
use tokio::time::{sleep, Instant};

/// How long a `429` holds the pacer when its answer names no `Retry-After`.
const DEFAULT_BACKOFF: Duration = Duration::from_secs(1);

/// The longest a `429` can hold the pacer, so a hostile or broken header
/// cannot stall a walk for minutes.
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// A strict-interval limiter: one request every `1 / rps` seconds, no burst.
pub(crate) struct CatalogRate {
    interval: Duration,
    next: Mutex<Instant>,
}

impl CatalogRate {
    /// A limiter spacing `requests_per_second` requests a second; a rate of
    /// zero is one request a second rather than a division by zero, since the
    /// configuration resolves zero to `None` (unpaced) before it gets here.
    pub(crate) fn new(requests_per_second: u32) -> Self {
        let rps = requests_per_second.max(1);
        Self {
            interval: Duration::from_secs_f64(1.0 / f64::from(rps)),
            next: Mutex::new(Instant::now()),
        }
    }

    /// Wait for this request's turn. Waiters queue in arrival order; the mutex
    /// is held across the sleep so two requests never start together.
    pub(crate) async fn wait(&self) {
        let mut next = self.next.lock().await;
        let now = Instant::now();
        if *next > now {
            sleep(*next - now).await;
        }
        *next = Instant::now().max(*next) + self.interval;
    }

    /// Hold every request for a catalog that answered HTTP `429`: its
    /// `Retry-After`, or one second when it named none, capped at a minute.
    /// Pushing the shared `next` forward backs off every request in flight,
    /// not just the one that was throttled.
    pub(crate) async fn backoff(&self, retry_delay: Option<Duration>) {
        let hold = retry_delay.unwrap_or(DEFAULT_BACKOFF).min(MAX_BACKOFF);
        let mut next = self.next.lock().await;
        let until = Instant::now() + hold;
        if until > *next {
            *next = until;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn requests_are_spaced_at_the_configured_rate() {
        let rate = CatalogRate::new(15);
        let started = Instant::now();
        rate.wait().await;
        rate.wait().await;
        rate.wait().await;
        assert!(
            started.elapsed() >= Duration::from_millis(120),
            "three requests were not paced at 15/s: {:?}",
            started.elapsed()
        );

        let slow = CatalogRate::new(4);
        let started = Instant::now();
        slow.wait().await;
        slow.wait().await;
        assert!(
            started.elapsed() >= Duration::from_millis(240),
            "two requests were not paced at 4/s: {:?}",
            started.elapsed()
        );
    }

    /// A `429` that names no `Retry-After` holds the next request for the
    /// default second rather than the usual interval.
    #[tokio::test]
    async fn a_429_without_a_retry_header_holds_a_second() {
        let rate = CatalogRate::new(15);
        rate.backoff(None).await;
        let started = Instant::now();
        rate.wait().await;
        assert!(
            started.elapsed() >= Duration::from_millis(900),
            "the throttled request waited only {:?}",
            started.elapsed()
        );
    }

    /// A `Retry-After` shorter than the default is honoured as the catalog
    /// named it, and one past the ceiling is capped at a minute.
    #[tokio::test]
    async fn a_retry_header_is_honoured_within_the_ceiling() {
        let rate = CatalogRate::new(15);
        rate.backoff(Some(Duration::from_millis(200))).await;
        let started = Instant::now();
        rate.wait().await;
        let waited = started.elapsed();
        assert!(waited >= Duration::from_millis(180), "{waited:?}");
        assert!(
            waited < Duration::from_secs(1),
            "a 200 ms Retry-After was not honoured: {waited:?}"
        );

        let capped = CatalogRate::new(15);
        capped.backoff(Some(Duration::from_secs(600))).await;
        let until = *capped.next.lock().await;
        let hold = until.saturating_duration_since(Instant::now());
        assert!(hold <= Duration::from_secs(60), "the backoff was {hold:?}");
        assert!(hold >= Duration::from_secs(59), "the backoff was {hold:?}");
    }
}
