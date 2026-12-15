//! The fleet bucket: every durable thing cytra owns lives here.
//!
//! Layout (relative to an optional key prefix), following celld:
//!
//! | key | meaning |
//! | --- | --- |
//! | `fleet/peer-auth.json` | HMAC secret for peer requests (conditional create) |
//! | `nodes/<node>.json` | node lease: session, advertise address, expiry |
//! | `cells/<scope>/own.json` | ownership record: node, session, fencing epoch |
//! | `cells/<scope>/ltx/e<epoch>/…` | LTX replication of the cell's SQLite |
//! | `deploy/current.json` | the active deployment |
//! | `deploy-blobs/<sha256>.wasm` | component binaries, content addressed |
//! | `deploy-assets/<sha256>` | static asset bodies, content addressed |
//! | `wake/<scope>/<at_ms>` | alarm hints (SQLite holds the truth; older `wake/<scope>@<at_ms>` hints are still read) |
//! | `cron/<hash>/<occurrence>` | once-per-occurrence cron claims |
//! | `probe/…` | storage self-test objects |
//! | `r2/<binding>/<key>` | application objects for R2-style bindings |

use anyhow::{anyhow, Context, Result};
use futures_util::TryStreamExt;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, S3ConditionalPut};
use object_store::path::Path;
use object_store::{
    GetOptions, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::Arc;

#[derive(Clone)]
pub struct Bucket {
    pub store: Arc<dyn ObjectStore>,
    /// A second client with its own connection pool, used only by page
    /// faults (paged restore). A fault blocks the thread that runs SQLite,
    /// which may be the thread driving some of `store`'s pooled
    /// connections; sharing them would deadlock.
    pub fault_store: Arc<dyn ObjectStore>,
    /// A third client, used only to renew the node lease. A pooled
    /// connection is driven by the runtime that opened it, and cells run on
    /// their own threads: a lease renewal sharing `store` can wait behind a
    /// connection whose cell thread is busy, and a late renewal fences the
    /// node.
    pub lease_store: Arc<dyn ObjectStore>,
    /// Key prefix with no leading or trailing slash; may be empty.
    pub prefix: String,
    /// The bucket name, for display and for the LTX client config.
    pub name: String,
}

/// The outcome of a conditional write.
#[derive(Debug)]
pub enum Cas {
    /// Applied; carries the new ETag.
    Applied(String),
    /// The object exists (create) or changed / vanished (update).
    Conflict,
}

#[derive(Debug, Clone)]
pub struct BucketOptions {
    /// `s3://name[/prefix]`
    pub url: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
}

/// The lease client's settings. The lease loop bounds each renewal by the
/// time left on the current lease and tries again on its next tick, so the
/// client must not retry on its own (object_store's default retries for up
/// to 3 minutes). The loop abandons an attempt after a third of the TTL (or
/// the time left on the lease, if less), so three attempts fit in a lease;
/// the client's own 5 s timeout is only a backstop.
pub fn lease_client(b: AmazonS3Builder) -> AmazonS3Builder {
    b.with_retry(object_store::RetryConfig {
        max_retries: 0,
        retry_timeout: std::time::Duration::from_secs(5),
        ..Default::default()
    })
    // Through config keys: `with_client_options` would replace the options
    // already set (such as allow_http).
    .with_config(AmazonS3ConfigKey::Client(object_store::ClientConfigKey::Timeout), "5s")
    .with_config(AmazonS3ConfigKey::Client(object_store::ClientConfigKey::ConnectTimeout), "1s")
}

impl Bucket {
    pub fn open(opts: &BucketOptions) -> Result<Bucket> {
        let rest = opts
            .url
            .strip_prefix("s3://")
            .ok_or_else(|| anyhow!("bucket must be s3://NAME[/PREFIX], got {}", opts.url))?;
        let (name, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        let mut b = AmazonS3Builder::from_env()
            .with_bucket_name(name)
            .with_conditional_put(S3ConditionalPut::ETagMatch);
        if let Some(ep) = &opts.endpoint {
            b = b
                .with_endpoint(ep)
                .with_allow_http(ep.starts_with("http://"))
                .with_virtual_hosted_style_request(false);
        }
        if let Some(r) = &opts.region {
            b = b.with_region(r);
        } else if std::env::var("AWS_REGION").is_err() && std::env::var("AWS_DEFAULT_REGION").is_err() {
            b = b.with_region("us-east-1");
        }
        let fault_store = b.clone().build().context("building S3 client")?;
        let lease_store = lease_client(b.clone()).build().context("building S3 client")?;
        let store = b.build().context("building S3 client")?;
        Ok(Bucket {
            store: Arc::new(store),
            fault_store: Arc::new(fault_store),
            lease_store: Arc::new(lease_store),
            prefix: prefix.trim_matches('/').to_string(),
            name: name.to_string(),
        })
    }

    /// This bucket through the lease client (see `lease_store`).
    pub fn for_leases(&self) -> Bucket {
        Bucket { store: self.lease_store.clone(), ..self.clone() }
    }

    pub fn path(&self, key: &str) -> Path {
        if self.prefix.is_empty() {
            Path::from(key)
        } else {
            Path::from(format!("{}/{key}", self.prefix))
        }
    }

    /// The full key string (prefix included) for components like the LTX
    /// client that take a raw prefix.
    pub fn full_key(&self, key: &str) -> String {
        self.path(key).to_string()
    }

    fn strip<'a>(&self, full: &'a str) -> &'a str {
        if self.prefix.is_empty() {
            full
        } else {
            full.strip_prefix(&self.prefix)
                .map(|s| s.trim_start_matches('/'))
                .unwrap_or(full)
        }
    }

    pub async fn get(&self, key: &str) -> Result<Option<(bytes::Bytes, String)>> {
        match self.store.get_opts(&self.path(key), GetOptions::default()).await {
            Ok(r) => {
                let etag = r.meta.e_tag.clone().unwrap_or_default();
                Ok(Some((r.bytes().await?, etag)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn get_json<T: DeserializeOwned>(&self, key: &str) -> Result<Option<(T, String)>> {
        match self.get(key).await? {
            Some((b, etag)) => Ok(Some((
                serde_json::from_slice(&b).with_context(|| format!("decoding {key}"))?,
                etag,
            ))),
            None => Ok(None),
        }
    }

    pub async fn put(&self, key: &str, body: impl Into<PutPayload>) -> Result<String> {
        let r = self.store.put(&self.path(key), body.into()).await?;
        Ok(r.e_tag.unwrap_or_default())
    }

    pub async fn put_json<T: Serialize>(&self, key: &str, v: &T) -> Result<String> {
        self.put(key, serde_json::to_vec(v)?).await
    }

    /// Create `key` only if it does not exist.
    pub async fn create(&self, key: &str, body: impl Into<PutPayload>) -> Result<Cas> {
        let opts = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        match self.store.put_opts(&self.path(key), body.into(), opts).await {
            Ok(r) => Ok(Cas::Applied(r.e_tag.unwrap_or_default())),
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => Ok(Cas::Conflict),
            Err(e) => Err(e.into()),
        }
    }

    /// Overwrite `key` only if its ETag is still `etag`.
    pub async fn update(&self, key: &str, etag: &str, body: impl Into<PutPayload>) -> Result<Cas> {
        let opts = PutOptions {
            mode: PutMode::Update(UpdateVersion {
                e_tag: Some(etag.to_string()),
                version: None,
            }),
            ..Default::default()
        };
        match self.store.put_opts(&self.path(key), body.into(), opts).await {
            Ok(r) => Ok(Cas::Applied(r.e_tag.unwrap_or_default())),
            Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::NotFound { .. })
            | Err(object_store::Error::AlreadyExists { .. }) => Ok(Cas::Conflict),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn create_json<T: Serialize>(&self, key: &str, v: &T) -> Result<Cas> {
        self.create(key, serde_json::to_vec(v)?).await
    }

    pub async fn update_json<T: Serialize>(&self, key: &str, etag: &str, v: &T) -> Result<Cas> {
        self.update(key, etag, serde_json::to_vec(v)?).await
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        match self.store.delete(&self.path(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Every key under `prefix` (relative keys, prefix included), sorted.
    pub async fn list(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        // object_store lists whole path segments: list the parent "directory"
        // and filter by the raw string prefix (e.g. `wake/abc@`).
        let dir = match prefix.rfind('/') {
            Some(i) => &prefix[..i],
            None => "",
        };
        let p = self.path(dir);
        let mut out: Vec<(String, u64)> = self
            .store
            .list(Some(&p))
            .map_ok(|m| (self.strip(m.location.as_ref()).to_string(), m.size))
            .try_collect()
            .await?;
        // object_store's list matches whole path segments; honour a raw
        // string prefix (e.g. `wake/abc@`) as well.
        out.retain(|(k, _)| k.starts_with(prefix));
        out.sort();
        Ok(out)
    }

    /// Every key under `prefix` with its last-modified time (Unix ms).
    pub async fn list_times(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let dir = match prefix.rfind('/') {
            Some(i) => &prefix[..i],
            None => "",
        };
        let p = self.path(dir);
        let mut out: Vec<(String, u64)> = self
            .store
            .list(Some(&p))
            .map_ok(|m| (self.strip(m.location.as_ref()).to_string(), m.last_modified.timestamp_millis().max(0) as u64))
            .try_collect()
            .await?;
        out.retain(|(k, _)| k.starts_with(prefix));
        out.sort();
        Ok(out)
    }

    /// Immediate child "directories" under `prefix`.
    pub async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>> {
        let p = self.path(prefix.trim_end_matches('/'));
        let r = self.store.list_with_delimiter(Some(&p)).await?;
        Ok(r
            .common_prefixes
            .iter()
            .map(|c| self.strip(c.as_ref()).to_string())
            .collect())
    }

    /// The storage self-test celld runs before serving: conditional create,
    /// rejected create, conditional update, rejected stale update, and a
    /// ranged read. A store that ignores conditions cannot fence ownership.
    pub async fn self_test(&self) -> Result<()> {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let key = format!("probe/{id}");
        let etag1 = match self.create(&key, "1").await? {
            Cas::Applied(e) => e,
            Cas::Conflict => return Err(anyhow!("conditional create of a fresh key was rejected")),
        };
        if let Cas::Applied(_) = self.create(&key, "2").await? {
            return Err(anyhow!(
                "the store accepted a conditional create over an existing object; it cannot fence ownership"
            ));
        }
        let etag2 = match self.update(&key, &etag1, "3").await? {
            Cas::Applied(e) => e,
            Cas::Conflict => return Err(anyhow!("conditional update with the current ETag was rejected")),
        };
        if etag2 == etag1 {
            return Err(anyhow!("the store did not change the ETag on overwrite"));
        }
        if let Cas::Applied(_) = self.update(&key, &etag1, "4").await? {
            return Err(anyhow!(
                "the store accepted a stale conditional update; it cannot fence ownership"
            ));
        }
        let rkey = format!("probe/{id}-range");
        self.put(&rkey, "0123456789").await?;
        let got = self.store.get_range(&self.path(&rkey), 3..7).await?;
        if &got[..] != b"3456" {
            return Err(anyhow!("ranged read returned the wrong bytes"));
        }
        let _ = self.delete(&key).await;
        let _ = self.delete(&rkey).await;
        Ok(())
    }
}
