//! The application config, `cytra.json` (the analogue of `wrangler.json`).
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
//!   "triggers": { "crons": ["*/5 * * * *"] },
//!   "queues": {
//!     "producers": [{ "binding": "JOBS", "queue": "jobs" }],
//!     "consumers": [{ "queue": "jobs", "max_batch_size": 10, "max_batch_timeout": 5,
//!                     "max_retries": 3, "dead_letter_queue": "jobs-dlq", "retry_delay": 0,
//!                     "max_concurrency": 4 }]
//!   },
//!   "workflows": [{ "binding": "SIGNUP", "name": "signup", "class_name": "SignupFlow" }]
//! }
//! ```

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AppConfig {
    pub name: String,
    /// Path to the built component, relative to the config file.
    #[serde(default)]
    pub main: String,
    /// Shell command that builds `main`, run by `cytra dev` and `cytra deploy`.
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
    #[serde(default)]
    pub queues: Queues,
    #[serde(default)]
    pub workflows: Vec<WorkflowBinding>,
    /// Source paths `cytra dev` watches (default: `src`, `Cargo.toml`).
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
    /// Directory uploaded by `cytra deploy`, relative to the config file.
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

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Queues {
    #[serde(default)]
    pub producers: Vec<QueueProducer>,
    #[serde(default)]
    pub consumers: Vec<QueueConsumer>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueProducer {
    pub binding: String,
    pub queue: String,
    /// Default delay in seconds for messages sent through this binding.
    #[serde(default)]
    pub delivery_delay: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueConsumer {
    pub queue: String,
    #[serde(default = "default_batch_size")]
    pub max_batch_size: u32,
    /// Seconds to wait for a full batch before delivering a partial one.
    #[serde(default = "default_batch_timeout")]
    pub max_batch_timeout: u32,
    /// Redeliveries after the first attempt before a message moves to the
    /// dead-letter queue (or is dropped when none is set).
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_letter_queue: Option<String>,
    /// Default delay in seconds before a retried message is delivered again.
    #[serde(default)]
    pub retry_delay: u32,
    /// Most batches leased to the consumer and not yet settled at once
    /// (1 = strictly serial). Unset means Cloudflare's cap,
    /// [`MAX_QUEUE_CONCURRENCY`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<u32>,
}

impl QueueConsumer {
    /// The effective `max_concurrency`.
    pub fn concurrency(&self) -> u32 {
        self.max_concurrency.unwrap_or(MAX_QUEUE_CONCURRENCY)
    }
}

/// Cloudflare's ceiling on concurrent consumer invocations per queue.
pub const MAX_QUEUE_CONCURRENCY: u32 = 250;

fn default_batch_size() -> u32 {
    10
}
fn default_batch_timeout() -> u32 {
    5
}
fn default_max_retries() -> u32 {
    3
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowBinding {
    pub binding: String,
    /// The workflow's name; instances are cells `workflow/<name>/<id>`.
    pub name: String,
    /// The `WorkflowEntrypoint` class in the component.
    pub class_name: String,
}

/// The longest message delay Cloudflare allows, enforced the same way.
pub const MAX_DELAY_SECONDS: u32 = 86_400;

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
        for p in &self.queues.producers {
            if p.binding.is_empty() || p.queue.is_empty() {
                bail!("a queue producer needs a binding and a queue");
            }
            if !bindings.insert(p.binding.as_str()) {
                bail!("queue producer binding {:?} is declared twice", p.binding);
            }
            if p.delivery_delay > MAX_DELAY_SECONDS {
                bail!("queue producer {}: delivery_delay is at most {MAX_DELAY_SECONDS}", p.binding);
            }
        }
        let mut consumed = HashSet::new();
        for c in &self.queues.consumers {
            if c.queue.is_empty() {
                bail!("a queue consumer needs a queue");
            }
            if !consumed.insert(c.queue.as_str()) {
                bail!("queue {:?} has two consumers (one consumer per queue)", c.queue);
            }
            if !(1..=100).contains(&c.max_batch_size) {
                bail!("queue consumer {}: max_batch_size must be 1..=100", c.queue);
            }
            if c.max_batch_timeout > 60 {
                bail!("queue consumer {}: max_batch_timeout is at most 60 seconds", c.queue);
            }
            if c.max_retries > 100 {
                bail!("queue consumer {}: max_retries is at most 100", c.queue);
            }
            if c.retry_delay > MAX_DELAY_SECONDS {
                bail!("queue consumer {}: retry_delay is at most {MAX_DELAY_SECONDS}", c.queue);
            }
            if let Some(n) = c.max_concurrency {
                if !(1..=MAX_QUEUE_CONCURRENCY).contains(&n) {
                    bail!("queue consumer {}: max_concurrency must be 1..={MAX_QUEUE_CONCURRENCY}", c.queue);
                }
            }
            match c.dead_letter_queue.as_deref() {
                Some("") => bail!("queue consumer {}: empty dead_letter_queue", c.queue),
                Some(d) if d == c.queue => {
                    bail!("queue consumer {}: the dead-letter queue cannot be the queue itself", c.queue)
                }
                _ => {}
            }
        }
        let mut wf_bindings = HashSet::new();
        let mut wf_names = HashSet::new();
        for w in &self.workflows {
            if w.binding.is_empty() || w.name.is_empty() || w.class_name.is_empty() {
                bail!("a workflow needs a binding, a name and a class_name");
            }
            if !wf_bindings.insert(w.binding.as_str()) {
                bail!("workflow binding {:?} is declared twice", w.binding);
            }
            if !wf_names.insert(w.name.as_str()) {
                bail!("workflow name {:?} is declared twice", w.name);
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

    pub fn queue_producer(&self, binding: &str) -> Option<&QueueProducer> {
        self.queues.producers.iter().find(|p| p.binding == binding)
    }

    pub fn queue_consumer(&self, queue: &str) -> Option<&QueueConsumer> {
        self.queues.consumers.iter().find(|c| c.queue == queue)
    }

    pub fn workflow(&self, binding: &str) -> Option<&WorkflowBinding> {
        self.workflows.iter().find(|w| w.binding == binding)
    }

    pub fn workflow_by_name(&self, name: &str) -> Option<&WorkflowBinding> {
        self.workflows.iter().find(|w| w.name == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(v: serde_json::Value) -> Result<AppConfig> {
        let c: AppConfig = serde_json::from_value(v)?;
        c.validate()?;
        Ok(c)
    }

    #[test]
    fn queue_and_workflow_config() {
        let c = parse(serde_json::json!({
            "name": "x",
            "queues": {
                "producers": [{ "binding": "JOBS", "queue": "jobs" }],
                "consumers": [{ "queue": "jobs", "dead_letter_queue": "dlq" }]
            },
            "workflows": [{ "binding": "W", "name": "w", "class_name": "Flow" }]
        }))
        .unwrap();
        let q = c.queue_consumer("jobs").unwrap();
        assert_eq!((q.max_batch_size, q.max_batch_timeout, q.max_retries, q.retry_delay), (10, 5, 3, 0));
        assert_eq!((q.max_concurrency, q.concurrency()), (None, MAX_QUEUE_CONCURRENCY));
        assert_eq!(c.queue_producer("JOBS").unwrap().queue, "jobs");
        assert_eq!(c.workflow("W").unwrap().class_name, "Flow");

        for bad in [
            serde_json::json!({ "name": "x", "queues": { "consumers": [{ "queue": "a" }, { "queue": "a" }] } }),
            serde_json::json!({ "name": "x", "queues": { "consumers": [{ "queue": "a", "max_batch_size": 0 }] } }),
            serde_json::json!({ "name": "x", "queues": { "consumers": [{ "queue": "a", "max_batch_timeout": 61 }] } }),
            serde_json::json!({ "name": "x", "queues": { "consumers": [{ "queue": "a", "max_concurrency": 0 }] } }),
            serde_json::json!({ "name": "x", "queues": { "consumers": [{ "queue": "a", "max_concurrency": 251 }] } }),
            serde_json::json!({ "name": "x", "queues": { "consumers": [{ "queue": "a", "dead_letter_queue": "a" }] } }),
            serde_json::json!({ "name": "x", "queues": { "producers": [{ "binding": "A", "queue": "a" }, { "binding": "A", "queue": "b" }] } }),
            serde_json::json!({ "name": "x", "workflows": [{ "binding": "A", "name": "a", "class_name": "C" }, { "binding": "B", "name": "a", "class_name": "C" }] }),
        ] {
            assert!(parse(bad.clone()).is_err(), "{bad}");
        }
    }
}
