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
//!   "triggers": { "crons": ["*/5 * * * *"] }
//! }
//! ```

use anyhow::{Context, Result};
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
        Ok(())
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
