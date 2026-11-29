//! The capabilities a command runs under, split by what the command uses.
//!
//! The metadata commands talk to a catalog through [`Workspace`] (the resolved
//! endpoint, bearer, and dialect, plus the pooled HTTP client); the file-reading
//! commands open a lake through [`Lake`] (the S3 store registry, built over the
//! same client). Both are built once at startup — by the CLI and the Python
//! module — and each command takes only the capability it uses, so no command
//! depends on another's needs and no library code reaches for a process global.
//!
//! A workspace also owns the two pieces of catalog state a process needs: the
//! bearer, static or minted once from a service principal's client credentials
//! and reused until it is nearly expired ([`Workspace::bearer`]), and the
//! proactive pacer that spaces its catalog requests at the configured rate
//! (`catalog_rps`, [`Workspace::pace`]). Both live in this process and are
//! shared by every clone of the workspace — no socket, no daemon, no file.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex as AsyncMutex;

use crate::config::Config;
use crate::oauth::Token;
use crate::rate::CatalogRate;
use crate::third_party::object_store::r#impl::Stores;
use crate::third_party::reqwest::r#impl::Http;

/// One minted bearer and when it was minted, so [`Token::fresh`] can say
/// whether it may still be sent.
struct Minted {
    minted: Instant,
    token: Token,
}

/// The metadata capability: the catalog identity and the one pooled client.
/// Cloning is cheap — the client, the bearer cache, and the pacer are `Arc`s
/// inside, so a clone keeps pacing and token refreshes continuous.
#[derive(Clone)]
pub struct Workspace {
    config: Config,
    http: Http,
    bearer: Arc<AsyncMutex<Option<Minted>>>,
    rate: Option<Arc<CatalogRate>>,
}

impl Workspace {
    /// Build the pooled HTTP client over the resolved configuration.
    ///
    /// # Errors
    /// Fails when the operating system's TLS trust store cannot be read.
    pub fn new(config: Config) -> Result<Self, crate::third_party::reqwest::Error> {
        let http = Http::new(config.request_timeout)?;
        let rate = config
            .catalog_rps
            .map(|requests_per_second| Arc::new(CatalogRate::new(requests_per_second)));
        Ok(Self {
            config,
            http,
            bearer: Arc::new(AsyncMutex::new(None)),
            rate,
        })
    }

    /// The resolved configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// This workspace with `token` as its bearer, for a caller that minted one:
    /// the same client, the same pool, and the same pacer, a configuration that
    /// carries the token every catalog request reads.
    // aipnaming: allow(aip-136/method-prepositions)
    #[must_use]
    pub fn with_token(&self, token: impl Into<String>) -> Self {
        Self {
            config: Config {
                token: Some(token.into()),
                ..self.config.clone()
            },
            ..self.clone()
        }
    }

    pub(crate) fn http(&self) -> &Http {
        &self.http
    }

    /// The bearer a catalog request sends: the static token when the
    /// configuration carries one, else a service principal's token — reused
    /// while [`Token::fresh`] says it may still be sent, minted otherwise —
    /// else `None`.
    ///
    /// The mint is serialized, so a walk with many requests in flight mints one
    /// token, not one per request.
    pub(crate) async fn bearer(&self) -> Result<Option<String>, crate::oauth::Error> {
        if let Some(token) = &self.config.token {
            return Ok(Some(token.clone()));
        }
        if self.config.client_id.is_none() || self.config.client_secret.is_none() {
            return Ok(None);
        }
        let mut cached = self.bearer.lock().await;
        let now = Instant::now();
        if let Some(minted) = cached
            .as_ref()
            .filter(|minted| minted.token.fresh(minted.minted, now))
        {
            return Ok(Some(minted.token.access_token().to_string()));
        }
        let token = crate::oauth::mint(self).await?;
        let access_token = token.access_token().to_string();
        *cached = Some(Minted { minted: now, token });
        Ok(Some(access_token))
    }

    /// Wait for this workspace's catalog slot; an unpaced workspace returns at
    /// once.
    pub(crate) async fn pace(&self) {
        if let Some(rate) = &self.rate {
            rate.wait().await;
        }
    }

    /// Hold the workspace's catalog slot after an HTTP `429`: the catalog's
    /// `Retry-After`, or a default backoff when it named none.
    pub(crate) async fn backoff(&self, retry_delay: Option<Duration>) {
        if let Some(rate) = &self.rate {
            rate.backoff(retry_delay).await;
        }
    }
}

/// The storage capability: the S3 store registry, sharing the workspace's
/// client so the S3 connector reuses its one connection pool, plus the storage
/// options a read uses. Cloning is cheap — the registry is an `Arc` inside.
#[derive(Clone)]
pub struct Lake {
    stores: Stores,
    options: Vec<(String, String)>,
}

impl Lake {
    /// Build the store registry over the shared client.
    pub fn new(workspace: &Workspace) -> Self {
        Self {
            stores: Stores::new(workspace.http()),
            options: Vec::new(),
        }
    }

    /// A view of this lake that reads with `lease`.
    ///
    /// The registry is shared, so a lease costs one `Arc` clone; each distinct
    /// lease still builds its own store, keyed by its options. A missing (or
    /// empty) lease is the operator's own environment: the store builder reads
    /// the process `AWS_*` variables, which is how local files and public
    /// buckets read. Pass a lease to read as the vended identity.
    // aipnaming: allow(aip-136/method-prepositions)
    #[must_use]
    pub fn with_lease(&self, lease: Option<&crate::v1::Credentials>) -> Self {
        let mut options: Vec<(String, String)> = lease
            .map(crate::v1::Credentials::to_env)
            .unwrap_or_default()
            .into_iter()
            .collect();
        options.sort();
        Self {
            stores: self.stores.clone(),
            options,
        }
    }

    pub(crate) fn stores(&self) -> &Stores {
        &self.stores
    }

    /// The storage options every read under this view uses.
    pub(crate) fn options(&self) -> &[(String, String)] {
        &self.options
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lake() -> Lake {
        Lake::new(&Workspace::new(Default::default()).expect("a workspace"))
    }

    #[test]
    fn with_lease_sorts_the_options_and_leaves_the_parent_alone() {
        let lake = lake();
        let lease = crate::v1::Credentials {
            access_key_id: Some("id".to_string()),
            secret_access_key: Some("secret".to_string()),
            ..crate::v1::Credentials::default()
        };
        let scoped = lake.with_lease(Some(&lease));
        assert_eq!(
            scoped.options(),
            [
                ("AWS_ACCESS_KEY_ID".to_string(), "id".to_string()),
                ("AWS_SECRET_ACCESS_KEY".to_string(), "secret".to_string()),
            ]
        );
        assert!(lake.options().is_empty());
    }

    #[test]
    fn no_lease_is_the_operator_environment() {
        let lake = lake();
        assert!(lake.with_lease(None).options().is_empty());
        assert!(lake
            .with_lease(Some(&crate::v1::Credentials::default()))
            .options()
            .is_empty());
    }

    /// A static token is the bearer, and a workspace without one mints none.
    #[tokio::test]
    async fn a_static_token_is_the_bearer() {
        let workspace = Workspace::new(Config {
            token: Some("dapi-static".to_string()),
            ..Config::default()
        })
        .expect("a workspace");
        assert_eq!(
            workspace.bearer().await.expect("a token").as_deref(),
            Some("dapi-static")
        );

        let anonymous = Workspace::new(Config::default()).expect("a workspace");
        assert!(anonymous.bearer().await.expect("no bearer").is_none());
    }

    /// A token handed to `with_token` shadows the configuration's own, while
    /// the pacer and the pooled client stay the same.
    #[tokio::test]
    async fn with_token_keeps_the_shared_pacer() {
        let workspace = Workspace::new(Config {
            catalog_rps: Some(15),
            ..Config::default()
        })
        .expect("a workspace");
        let scoped = workspace.with_token("minted");
        assert_eq!(
            scoped.bearer().await.expect("a token").as_deref(),
            Some("minted")
        );
        assert!(Arc::ptr_eq(
            workspace.rate.as_ref().expect("a pacer"),
            scoped.rate.as_ref().expect("a pacer")
        ));
    }
}
