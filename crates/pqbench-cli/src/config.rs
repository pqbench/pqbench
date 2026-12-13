//! The walk's configuration: `~/.pqbenchrc` profiles, then the environment,
//! then the command line.
//!
//! `~/.pqbenchrc` is an INI of named profiles — the shape of `~/.databrickscfg`
//! — each naming an endpoint, a bearer, and a dialect, so one workspace can
//! carry a `[unity]` and an `[iceberg]` profile. A profile may instead name a
//! service principal's client id and secret, and the bearer is minted from them
//! (`pqbench::oauth`). Everything else is a per-invocation flag. Least to most
//! specific: the selected profile, then the environment, then the flags.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use clap::Args;
use pqbench::config::{Combine, Dialect, Layer};
use pqbench::{v1, Secret};

use crate::CliError;

/// Non-connection settings stored in a `~/.pqbenchrc` profile section.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ProfileSettings {
    /// Catalog ids kept by `list catalogs` (empty means all).
    pub(crate) catalogs: Vec<String>,
    /// Schema filters (`catalog.schema`, bare `schema`, or resource name) kept
    /// by `list schemas` (empty means all).
    pub(crate) schemas: Vec<String>,
    /// Byte threshold below which `lint` skips small columns on large files and
    /// labels small savings as noise.
    pub(crate) noise_floor_bytes: Option<u64>,
}

impl ProfileSettings {
    /// Resolved noise floor in bytes.
    pub(crate) fn noise_floor_bytes(&self) -> u64 {
        self.noise_floor_bytes
            .unwrap_or(pqbench::lint::DEFAULT_NOISE_FLOOR_BYTES)
    }

    /// Whether `catalog_name` (`catalogs/{id}`) passes the profile's catalog
    /// filter (or implied catalogs from qualified `schemas` entries).
    pub(crate) fn matches_catalog(&self, catalog_name: &str) -> bool {
        let Some(id) = v1::Catalog::parse_name(catalog_name) else {
            return true;
        };
        if !self.catalogs.is_empty() {
            return self
                .catalogs
                .iter()
                .any(|allowed| allowed == &id || allowed == catalog_name);
        }
        if self.schemas.is_empty() {
            return true;
        }
        // When `catalogs` is unset and every `schemas` entry names a catalog,
        // avoid walking unrelated catalogs.
        let mut implied = Vec::new();
        for entry in &self.schemas {
            let Some(catalog) = schema_entry_catalog(entry) else {
                return true;
            };
            implied.push(catalog);
        }
        implied.iter().any(|catalog| catalog == &id)
    }

    /// Whether `schema_name` (`catalogs/{c}/schemas/{s}`) passes the profile's
    /// schema filter.
    pub(crate) fn matches_schema(&self, schema_name: &str) -> bool {
        if self.schemas.is_empty() {
            return true;
        }
        let Some((catalog, schema)) = v1::Schema::parse_name(schema_name) else {
            return true;
        };
        self.schemas.iter().any(|allowed| {
            allowed == schema_name
                || allowed == &format!("{catalog}.{schema}")
                || (!allowed.contains('.') && !allowed.contains('/') && allowed == &schema)
        })
    }
}

/// Extract the catalog id from a qualified schema filter (`catalog.schema` or
/// `catalogs/{c}/schemas/{s}`); returns `None` for bare schema names.
fn schema_entry_catalog(entry: &str) -> Option<String> {
    if let Some((catalog, _)) = v1::Schema::parse_name(entry) {
        return Some(catalog);
    }
    entry
        .split_once('.')
        .map(|(catalog, _)| catalog.to_string())
}

#[derive(Debug, Default, Clone)]
struct ParsedProfile {
    layer: Layer,
    profile: ProfileSettings,
}

/// The global connection flags every command shares, each with a `PQB_*`
/// fallback.
#[derive(Args)]
pub(crate) struct ConfigArgs {
    /// the `~/.pqbenchrc` profile to run under [env: PQB_PROFILE]
    #[arg(long, global = true, value_name = "NAME", env = "PQB_PROFILE")]
    pub profile: Option<String>,
    /// workspace URL; overrides the profile [env: PQB_ENDPOINT]
    #[arg(long, global = true, value_name = "URL", env = "PQB_ENDPOINT")]
    pub endpoint: Option<String>,
    /// bearer token; overrides the profile [env: PQB_TOKEN]
    #[arg(long, global = true, value_name = "TOKEN", env = "PQB_TOKEN")]
    pub token: Option<String>,
    /// service-principal OAuth client id; mints the bearer when no token is set
    /// [env: PQB_CLIENT_ID]
    #[arg(
        long = "client-id",
        global = true,
        value_name = "ID",
        env = "PQB_CLIENT_ID"
    )]
    pub client_id: Option<String>,
    /// service-principal OAuth client secret [env: PQB_CLIENT_SECRET]
    #[arg(
        long = "client-secret",
        global = true,
        value_name = "SECRET",
        env = "PQB_CLIENT_SECRET"
    )]
    pub client_secret: Option<String>,
    /// catalog dialect: unity (the default) or iceberg [env: PQB_TABLE_FORMAT]
    #[arg(long, global = true, value_name = "FORMAT", env = "PQB_TABLE_FORMAT", value_parser = parse_dialect)]
    pub table_format: Option<Dialect>,
}

/// How long one request may take. The library leaves the bound to its caller;
/// ten seconds covers a cross-region 256 KiB S3 footer GET under concurrent
/// fan-out while still failing fast on a hung socket so the retry loop can
/// recover it.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Resolve the run's configuration: the selected profile, then the environment,
/// then the command line.
///
/// # Errors
/// Fails when the profile is missing or unknown, a layer is malformed, or when
/// `require_endpoint` and no layer names an endpoint.
pub(crate) fn resolve(
    command: &str,
    args: &ConfigArgs,
    require_endpoint: bool,
) -> Result<(pqbench::Config, ProfileSettings), CliError> {
    let selected = profile(args)?;
    let mut config = selected
        .layer
        .combine(env_layer())
        .combine(flag_layer(args))
        .resolve();
    config.request_timeout = Some(REQUEST_TIMEOUT);
    if require_endpoint && config.endpoint.is_empty() {
        return Err(format!(
            "{command} needs an endpoint: --endpoint, PQB_ENDPOINT, DATABRICKS_HOST, or a ~/.pqbenchrc profile"
        )
        .into());
    }
    Ok((config, selected.profile))
}

/// The selected profile's contribution: `--profile`/`PQB_PROFILE`, else
/// `[DEFAULT]`, else the only profile there is.
fn profile(args: &ConfigArgs) -> Result<ParsedProfile, CliError> {
    let profiles = read_profiles()?;
    if profiles.is_empty() {
        return Ok(ParsedProfile::default());
    }
    let raw = match args.profile.as_deref() {
        Some(name) => profiles
            .get(name)
            .cloned()
            .ok_or_else(|| format!("no profile {name:?}; {}", names(&profiles)))?,
        None => match profiles.get("DEFAULT") {
            Some(default) => default.clone(),
            None if profiles.len() == 1 => profiles.into_values().next().unwrap_or_default(),
            None => {
                return Err(
                    format!("several profiles; pass --profile ({}).", names(&profiles)).into(),
                )
            }
        },
    };
    raw.finalize()
}

/// Read `~/.pqbenchrc`'s profiles; a missing file is empty.
fn read_profiles() -> Result<BTreeMap<String, RawProfile>, CliError> {
    let Some(path) = config_path() else {
        return Ok(BTreeMap::new());
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(error) => return Err(format!("cannot read {}: {error}", path.display()).into()),
    };
    Ok(parse_profiles(&text))
}

#[derive(Debug, Default, Clone)]
struct RawProfile {
    layer: Layer,
    catalogs: Vec<String>,
    schemas: Vec<String>,
    dialect_raw: Option<String>,
    noise_floor_raw: Option<String>,
    intelligent_tiering_max_age_days_raw: Option<String>,
}

impl RawProfile {
    fn finalize(mut self) -> Result<ParsedProfile, CliError> {
        if let Some(value) = self.dialect_raw {
            self.layer.dialect =
                Some(parse_dialect(&value).map_err(|error| format!("~/.pqbenchrc: {error}"))?);
        }
        let noise_floor_bytes = match self.noise_floor_raw {
            Some(value) => Some(value.parse::<u64>().map_err(|_| {
                format!(
                    "~/.pqbenchrc: noise-floor-bytes expects a non-negative integer, got {value:?}"
                )
            })?),
            None => None,
        };
        if let Some(value) = self.intelligent_tiering_max_age_days_raw {
            let days = value.parse::<u64>().map_err(|_| {
                format!(
                    "~/.pqbenchrc: intelligent-tiering-max-age-days expects a non-negative integer, got {value:?}"
                )
            })?;
            self.layer.intelligent_tiering_max_age_days = Some(days);
        }
        Ok(ParsedProfile {
            layer: self.layer,
            profile: ProfileSettings {
                catalogs: self.catalogs,
                schemas: self.schemas,
                noise_floor_bytes,
            },
        })
    }
}

/// The config file's path: `PQB_CONFIG_FILE`, else `~/.pqbenchrc`. The driver
/// reads the same file the same way.
fn config_path() -> Option<PathBuf> {
    std::env::var_os("PQB_CONFIG_FILE")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".pqbenchrc")))
}

/// One `[profile]` table per profile, each with `endpoint`, `token`,
/// `table_format`, `client-id`/`client-secret`, optional `catalogs`/`schemas`
/// scope lists, `noise-floor-bytes`, and `intelligent-tiering-max-age-days`,
/// with `#` comments (INI). A key's hyphen and underscore spellings are the
/// same key, as they are in the driver's run-control reader.
fn parse_profiles(text: &str) -> BTreeMap<String, RawProfile> {
    let mut profiles: BTreeMap<String, RawProfile> = BTreeMap::new();
    let mut profile: Option<String> = None;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(name) = line
            .strip_prefix('[')
            .and_then(|line| line.strip_suffix(']'))
        {
            let name = name.trim().to_string();
            if !name.is_empty() {
                profiles.entry(name.clone()).or_default();
                profile = Some(name);
            }
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let value = unquote(value.trim());
        if value.is_empty() {
            continue;
        }
        let Some(name) = profile.clone() else {
            continue;
        };
        let entry = profiles.entry(name).or_default();
        apply_profile_key(entry, key.trim(), value);
    }
    profiles
}

fn apply_profile_key(entry: &mut RawProfile, key: &str, value: String) {
    match key.replace('_', "-").as_str() {
        "endpoint" => entry.layer.endpoint = Some(value),
        "token" => entry.layer.token = Some(value),
        "client-id" => entry.layer.client_id = Some(value),
        "client-secret" => entry.layer.client_secret = Some(Secret::new(value)),
        "table-format" => entry.dialect_raw = Some(value),
        "catalogs" => entry.catalogs = parse_csv(&value),
        "schemas" => entry.schemas = parse_csv(&value),
        "noise-floor-bytes" => entry.noise_floor_raw = Some(value),
        "intelligent-tiering-max-age-days" => {
            entry.intelligent_tiering_max_age_days_raw = Some(value);
        }
        _ => {}
    }
}

/// Comma-separated configuration values, trimmed with empty entries removed.
fn parse_csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_string)
        .collect()
}

/// The environment's contribution. clap already merged the flags over `PQB_*`,
/// so this layer is the lower-priority `DATABRICKS_*` fallback.
fn env_layer() -> Layer {
    Layer {
        endpoint: env_var("DATABRICKS_HOST"),
        token: env_var("DATABRICKS_TOKEN"),
        dialect: None,
        client_id: env_var("DATABRICKS_CLIENT_ID"),
        client_secret: env_var("DATABRICKS_CLIENT_SECRET").map(Secret::new),
        intelligent_tiering_max_age_days: None,
    }
}

/// The command line's contribution, with clap's `PQB_*` fallback already
/// applied.
fn flag_layer(args: &ConfigArgs) -> Layer {
    Layer {
        endpoint: non_empty(args.endpoint.clone()),
        token: non_empty(args.token.clone()),
        dialect: args.table_format,
        client_id: non_empty(args.client_id.clone()),
        client_secret: non_empty(args.client_secret.clone()).map(Secret::new),
        intelligent_tiering_max_age_days: None,
    }
}

/// Parse a dialect name: `unity` or `iceberg`.
fn parse_dialect(value: &str) -> Result<Dialect, CliError> {
    match value {
        "unity" => Ok(Dialect::Unity),
        "iceberg" => Ok(Dialect::Iceberg),
        other => Err(format!("table_format expects `unity` or `iceberg`, got {other:?}").into()),
    }
}

/// A value with matching surrounding quotes removed.
fn unquote(value: &str) -> String {
    let bytes = value.as_bytes();
    let quoted = bytes.len() >= 2
        && (bytes[0] == b'"' || bytes[0] == b'\'')
        && bytes[bytes.len() - 1] == bytes[0];
    if quoted {
        value[1..value.len() - 1].to_string()
    } else {
        value.to_string()
    }
}

fn env_var(name: &str) -> Option<String> {
    non_empty(std::env::var(name).ok())
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.trim().is_empty())
}

/// The comma-separated profile names, for an error message.
fn names(profiles: &BTreeMap<String, RawProfile>) -> String {
    let names: Vec<&str> = profiles.keys().map(String::as_str).collect();
    format!("have {}", names.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_run_control_file_reads_profiles_comments_and_keys() {
        let profiles = parse_profiles(
            "# pqbench's run-control file\n\
             [DEFAULT]\n\
             endpoint = https://example.cloud.databricks.com\n\
             token = dapi-secret\n\
             table_format = unity\n\
             catalogs = analytics, warehouse\n\
             schemas = analytics.events, warehouse.core\n\
             noise-floor-bytes = 131072\n\
             intelligent-tiering-max-age-days = 14\n\
             \n\
             [iceberg]\n\
             endpoint = https://example.cloud.databricks.com\n\
             table_format = iceberg\n\
             intelligent_tiering_max_age_days = 0\n\
             \n\
             [principal]\n\
             endpoint = https://example.cloud.databricks.com\n\
             client_id = 0123-4567\n\
             client-secret = oauth-secret\n\
             \n\
             [empty]\n\
             catalogs =\n\
             \n\
             [broken]\n\
             noise-floor-bytes = nope\n\
             \n\
             [broken-it]\n\
             intelligent-tiering-max-age-days = -1\n",
        );
        let default = profiles["DEFAULT"].clone().finalize().unwrap();
        assert_eq!(
            default.layer.endpoint.as_deref(),
            Some("https://example.cloud.databricks.com")
        );
        assert_eq!(default.layer.dialect, Some(Dialect::Unity));
        assert_eq!(default.profile.catalogs, vec!["analytics", "warehouse"]);
        assert_eq!(
            default.profile.schemas,
            vec!["analytics.events", "warehouse.core"]
        );
        assert_eq!(default.profile.noise_floor_bytes, Some(131072));
        assert_eq!(default.layer.intelligent_tiering_max_age_days, Some(14));
        let iceberg = profiles["iceberg"].clone().finalize().unwrap();
        assert_eq!(iceberg.layer.dialect, Some(Dialect::Iceberg));
        assert_eq!(iceberg.layer.token, None);
        assert_eq!(iceberg.layer.intelligent_tiering_max_age_days, Some(0));
        let principal = profiles["principal"].clone().finalize().unwrap();
        assert_eq!(principal.layer.token, None);
        assert_eq!(principal.layer.client_id.as_deref(), Some("0123-4567"));
        assert_eq!(
            principal.layer.client_secret.as_ref().map(Secret::expose),
            Some("oauth-secret")
        );
        assert_eq!(principal.layer.intelligent_tiering_max_age_days, None);
        assert!(profiles.contains_key("empty"));
        assert!(profiles["broken"].clone().finalize().is_err());
        assert!(profiles["broken-it"].clone().finalize().is_err());
    }

    #[test]
    fn a_more_specific_layer_wins() {
        let profile = Layer {
            endpoint: Some("profile".into()),
            token: None,
            dialect: Some(Dialect::Iceberg),
            ..Layer::default()
        };
        let flags = Layer {
            token: Some("flag".into()),
            ..Layer::default()
        };
        let config = profile.combine(flags).resolve();
        assert_eq!(config.endpoint, "profile");
        assert_eq!(config.token.as_deref(), Some("flag"));
        assert_eq!(config.dialect, Dialect::Iceberg);
    }
}
