//! The capabilities a command runs under, split by what the command uses.
//!
//! The metadata commands talk to a catalog through [`Workspace`] (the resolved
//! endpoint, bearer, and dialect, plus the pooled HTTP client); the file-reading
//! commands open a lake through [`Lake`] (the S3 store registry, built over the
//! same client). Both are built once at startup — by the CLI and the Python
//! module — and each command takes only the capability it uses, so no command
//! depends on another's needs and no library code reaches for a process global.
//!
//! A workspace holds the catalog identity and the pooled HTTP client. Rate
//! limiting and caching belong to `pqbench proxy`, not the core library: a
//! service-principal bearer is minted per request, and the proxy holds it.

use crate::config::Config;
use crate::third_party::object_store::r#impl::Stores;
use crate::third_party::reqwest::r#impl::Http;

/// The metadata capability: the catalog identity and the one pooled client.
/// Cloning is cheap — the client is an `Arc` inside.
#[derive(Clone)]
pub struct Workspace {
    config: Config,
    http: Http,
}

impl Workspace {
    /// Build the pooled HTTP client over the resolved configuration.
    ///
    /// # Errors
    /// Fails when the operating system's TLS trust store cannot be read.
    pub fn new(config: Config) -> Result<Self, crate::third_party::reqwest::Error> {
        let http = Http::new(config.request_timeout)?;
        Ok(Self { config, http })
    }

    /// The resolved configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// This workspace with `token` as its bearer, for a caller that minted one:
    /// the same client and pool, with a configuration that carries the token
    /// every catalog request reads.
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
    /// configuration carries one, else a service principal's token minted for
    /// this request, else `None`. Nothing is cached here; `pqbench proxy` holds
    /// a minted token for every process behind it.
    pub(crate) async fn bearer(&self) -> Result<Option<String>, crate::oauth::Error> {
        if let Some(token) = &self.config.token {
            return Ok(Some(token.clone()));
        }
        if self.config.client_id.is_none() || self.config.client_secret.is_none() {
            return Ok(None);
        }
        crate::oauth::mint(self)
            .await
            .map(|token| Some(token.access_token().to_string()))
    }
}

/// The storage capability: the S3 store registry, sharing the workspace's
/// client so the S3 connector reuses its one connection pool, plus the storage
/// options a read uses. Cloning is cheap — the registry is an `Arc` inside.
#[derive(Clone)]
pub struct Lake {
    stores: Stores,
    options: Vec<(String, String)>,
    intelligent_tiering_max_age_days: u64,
}

impl Lake {
    /// Build the store registry over the shared client.
    pub fn new(workspace: &Workspace) -> Self {
        Self {
            stores: Stores::new(workspace.http()),
            options: Vec::new(),
            intelligent_tiering_max_age_days: workspace.config().intelligent_tiering_max_age_days,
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
            intelligent_tiering_max_age_days: self.intelligent_tiering_max_age_days,
        }
    }

    pub(crate) fn stores(&self) -> &Stores {
        &self.stores
    }

    /// The storage options every read under this view uses.
    pub(crate) fn options(&self) -> &[(String, String)] {
        &self.options
    }

    /// Maximum age in days since `Last-Modified` for reading an S3
    /// `INTELLIGENT_TIERING` object (`0` disables Intelligent-Tiering reads).
    pub(crate) fn intelligent_tiering_max_age_days(&self) -> u64 {
        self.intelligent_tiering_max_age_days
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

    /// A token handed to `with_token` shadows the configuration's own.
    #[tokio::test]
    async fn with_token_overrides_bearer() {
        let workspace = Workspace::new(Config::default()).expect("a workspace");
        let scoped = workspace.with_token("minted");
        assert_eq!(
            scoped.bearer().await.expect("a token").as_deref(),
            Some("minted")
        );
    }
}
