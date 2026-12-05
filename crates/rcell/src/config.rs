//! The application config, `rcell.json` (the analogue of `wrangler.json`).
//!
//! ```json
//! {
//!   "name": "counter-app",
//!   "main": "target/wasm32-wasip2/release/counter.wasm",
//!   "build": "cargo build --release --target wasm32-wasip2",
//!   "vars": { "GREETING_TARGET": "world" },
//!   "kv_namespaces": [{ "binding": "CACHE", "id": "cache" }],
//!   "r2_buckets": [{ "binding": "FILES", "bucket_name": "files" }],
//!   "d1_databases": [{ "binding": "DB", "database_name": "main" }],
//!   "assets": { "directory": "public", "binding": "ASSETS" },
//!   "triggers": { "crons": ["*/5 * * * *"] }
//! }
//! ```

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AppConfig {
    pub name: String,
    /// Path to the built component, relative to the config file.
    #[serde(default)]
    pub main: String,
    /// Shell command that builds `main`, run by `rcell dev` and `rcell deploy`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<String>,
    #[serde(default)]
    pub vars: BTreeMap<String, String>,
    #[serde(default)]
    pub kv_namespaces: Vec<KvBinding>,
    #[serde(default)]
    pub r2_buckets: Vec<R2Binding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub d1_databases: Vec<D1Binding>,
    /// Static assets served by every node (Workers Static Assets).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assets: Option<AssetsConfig>,
    #[serde(default)]
    pub triggers: Triggers,
    /// Source paths `rcell dev` watches (default: `src`, `Cargo.toml`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub watch: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KvBinding {
    pub binding: String,
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct R2Binding {
    pub binding: String,
    pub bucket_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct D1Binding {
    pub binding: String,
    pub database_name: String,
    /// The database identity when set; otherwise `database_name` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database_id: Option<String>,
    /// Directory of `NNNN_name.sql` files, relative to the config file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migrations_dir: Option<String>,
}

impl D1Binding {
    /// The database's identity: the name of its cell.
    pub fn identity(&self) -> &str {
        self.database_id.as_deref().unwrap_or(&self.database_name)
    }

    pub fn migrations_dir(&self) -> &str {
        self.migrations_dir.as_deref().unwrap_or("migrations")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetsConfig {
    /// Directory uploaded by `rcell deploy`, relative to the config file.
    pub directory: String,
    /// Exposes the assets to the worker and actors (`Assets::new(binding)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<String>,
    #[serde(default)]
    pub not_found_handling: NotFoundHandling,
    #[serde(default)]
    pub html_handling: HtmlHandling,
    /// Send every request to the worker first; it reaches the assets through
    /// the binding.
    #[serde(default)]
    pub run_worker_first: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum NotFoundHandling {
    #[default]
    None,
    #[serde(rename = "404-page")]
    NotFoundPage,
    SinglePageApplication,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum HtmlHandling {
    #[default]
    AutoTrailingSlash,
    None,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Triggers {
    #[serde(default)]
    pub crons: Vec<String>,
}

impl AppConfig {
    pub fn load(path: &Path) -> Result<AppConfig> {
        let raw = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let cfg: AppConfig =
            serde_json::from_str(&raw).with_context(|| format!("parsing {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        for c in &self.triggers.crons {
            croner::Cron::new(c)
                .with_seconds_optional()
                .parse()
                .with_context(|| format!("invalid cron expression {c:?}"))?;
        }
        let mut bindings = std::collections::HashSet::new();
        let names = self
            .kv_namespaces
            .iter()
            .map(|k| k.binding.as_str())
            .chain(self.r2_buckets.iter().map(|r| r.binding.as_str()))
            .chain(self.d1_databases.iter().map(|d| d.binding.as_str()))
            .chain(self.assets.iter().filter_map(|a| a.binding.as_deref()));
        for b in names {
            if b.is_empty() {
                bail!("a binding name is empty");
            }
            if !bindings.insert(b) {
                bail!("binding {b:?} is declared more than once");
            }
        }
        for d in &self.d1_databases {
            if d.identity().is_empty() {
                bail!("d1 binding {:?} has an empty database_name", d.binding);
            }
        }
        if let Some(a) = &self.assets {
            if a.directory.is_empty() {
                bail!("assets.directory is empty");
            }
        }
        Ok(())
    }

    /// The directory holding `rel`, relative to the config file.
    pub fn resolve(&self, config_path: &Path, rel: &str) -> PathBuf {
        config_path.parent().unwrap_or(Path::new(".")).join(rel)
    }

    pub fn d1_binding(&self, binding: &str) -> Option<&D1Binding> {
        self.d1_databases.iter().find(|d| d.binding == binding)
    }

    pub fn d1_database(&self, binding: &str) -> Option<&str> {
        self.d1_binding(binding).map(|d| d.identity())
    }

    pub fn main_path(&self, config_path: &Path) -> PathBuf {
        config_path
            .parent()
            .unwrap_or(Path::new("."))
            .join(&self.main)
    }

    pub fn kv_namespace(&self, binding: &str) -> Option<&str> {
        self.kv_namespaces
            .iter()
            .find(|k| k.binding == binding)
            .map(|k| k.id.as_str())
    }

    pub fn r2_bucket(&self, binding: &str) -> Option<&str> {
        self.r2_buckets
            .iter()
            .find(|k| k.binding == binding)
            .map(|k| k.bucket_name.as_str())
    }
}
