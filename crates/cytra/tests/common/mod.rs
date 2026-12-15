//! Helpers shared by the end-to-end tests: an in-process local-s3, an
//! example application built as a real wasm component, and cytra nodes.
#![allow(dead_code)]

use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use cytra::bucket::Bucket;
use cytra::config::AppConfig;
use cytra::engine::Engine;
use cytra::types::{OwnRecord, Scope};
use cytra::{NodeConfig, Running};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Build `examples/<name>` for wasm32-wasip2 once per test process.
pub fn example_wasm(name: &str) -> Vec<u8> {
    static BUILT: OnceLock<Mutex<HashMap<String, Vec<u8>>>> = OnceLock::new();
    let built = BUILT.get_or_init(Default::default);
    let mut built = built.lock().unwrap();
    if let Some(w) = built.get(name) {
        return w.clone();
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let dir = root.join("examples").join(name);
    let target = dir.join("target");
    let out = std::process::Command::new("cargo")
        .args(["build", "--release", "--target", "wasm32-wasip2"])
        .current_dir(&dir)
        // The artifact is read from the example's own target directory.
        .env_remove("CARGO_TARGET_DIR")
        .output()
        .expect("cargo");
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        // A checkout nested inside another Cargo workspace (e.g. a git
        // worktree under the main checkout) makes cargo adopt the outer
        // workspace. Build a copy that lives outside it instead.
        assert!(
            stderr.contains("believes it's in a workspace"),
            "building examples/{name} failed:\n{stderr}"
        );
        build_detached(&root, &dir, &target, name);
    }
    // Cargo names the artifact after the package, with `-` as `_`.
    let manifest = std::fs::read_to_string(dir.join("Cargo.toml")).unwrap();
    let pkg = manifest
        .lines()
        .find_map(|l| l.trim().strip_prefix("name = \"")?.strip_suffix('"').map(String::from))
        .expect("package name")
        .replace('-', "_");
    let wasm = std::fs::read(target.join(format!("wasm32-wasip2/release/{pkg}.wasm"))).unwrap();
    built.insert(name.to_string(), wasm.clone());
    wasm
}

fn build_detached(root: &Path, dir: &Path, target: &Path, name: &str) {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    root.hash(&mut h);
    let copy = std::env::temp_dir().join(format!("cytra-example-{name}-{:x}", h.finish()));
    std::fs::create_dir_all(copy.join("src")).unwrap();
    for e in std::fs::read_dir(dir.join("src")).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), copy.join("src").join(e.file_name())).unwrap();
    }
    if dir.join("Cargo.lock").exists() {
        std::fs::copy(dir.join("Cargo.lock"), copy.join("Cargo.lock")).unwrap();
    }
    let sdk = std::fs::canonicalize(root.join("crates/cytra-sdk")).unwrap();
    let mut manifest = std::fs::read_to_string(dir.join("Cargo.toml"))
        .unwrap()
        .replace("../../crates/cytra-sdk", &sdk.to_string_lossy());
    if !manifest.contains("[workspace]") {
        manifest.push_str("\n[workspace]\n");
    }
    std::fs::write(copy.join("Cargo.toml"), manifest).unwrap();
    let status = std::process::Command::new("cargo")
        .args(["build", "--release", "--target", "wasm32-wasip2"])
        .env("CARGO_TARGET_DIR", target)
        .current_dir(&copy)
        .status()
        .expect("cargo");
    assert!(status.success(), "building examples/{name} (detached copy) failed");
}

/// The assets/D1 tests call it by this name.
pub type TestFleet = Fleet;

pub fn example_dir(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples").join(name)
}

pub fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
}

pub struct Fleet {
    pub dir: tempfile::TempDir,
    pub bucket: Bucket,
    pub engine: Arc<Engine>,
    /// The local S3 server's address (bucket `fleet`).
    pub s3: SocketAddr,
}

impl Fleet {
    /// A fleet running examples/counter.
    pub async fn new(crons: &[&str]) -> Fleet {
        let config = serde_json::json!({
            "name": "counter",
            "vars": { "GREETING_TARGET": "tests" },
            "kv_namespaces": [{ "binding": "CACHE", "id": "cache" }],
            "r2_buckets": [{ "binding": "FILES", "bucket_name": "files" }],
            "triggers": { "crons": crons },
        });
        Fleet::with_app("counter", config).await
    }

    /// A fleet running `examples/<app>` with the given `cytra.json` config.
    pub async fn with_app(app: &str, config: serde_json::Value) -> Fleet {
        let fleet = Fleet::start().await;
        let config: AppConfig = serde_json::from_value(config).unwrap();
        cytra::deploy::publish(&fleet.bucket, &fleet.engine, config, &example_wasm(app))
            .await
            .unwrap();
        fleet
    }

    /// A fleet running a prebuilt component with the given config.
    pub async fn with_wasm(wasm: &[u8], config: serde_json::Value) -> Fleet {
        let fleet = Fleet::start().await;
        let config: AppConfig = serde_json::from_value(config).unwrap();
        cytra::deploy::publish(&fleet.bucket, &fleet.engine, config, wasm).await.unwrap();
        fleet
    }

    /// Keys of the current `wake/` hints.
    pub async fn wake_hints(&self) -> Vec<String> {
        self.bucket
            .list("wake/")
            .await
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect()
    }

    /// A local S3 server with one bucket and an engine; nothing deployed.
    pub async fn start() -> Fleet {
        Fleet::start_behind(|r| r).await
    }

    /// Like [`Fleet::start`], with the S3 server's router wrapped by `wrap`
    /// (to delay or fail chosen requests).
    #[allow(dead_code)]
    pub async fn start_behind(wrap: impl FnOnce(axum::Router) -> axum::Router) -> Fleet {
        init_tracing();
        let dir = tempfile::tempdir().unwrap();
        let s3 = local_s3::LocalS3::new(dir.path().join("s3")).unwrap();
        s3.create_bucket("fleet").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = wrap(s3.router());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let builder = AmazonS3Builder::new()
            .with_endpoint(format!("http://{addr}"))
            .with_allow_http(true)
            .with_bucket_name("fleet")
            .with_region("us-east-1")
            .with_access_key_id("k")
            .with_secret_access_key("s")
            .with_conditional_put(S3ConditionalPut::ETagMatch);
        let bucket = Bucket {
            store: Arc::new(builder.clone().build().unwrap()),
            fault_store: Arc::new(builder.clone().build().unwrap()),
            lease_store: Arc::new(cytra::bucket::lease_client(builder).build().unwrap()),
            prefix: String::new(),
            name: "fleet".into(),
        };
        Fleet { dir, bucket, engine: Engine::new().unwrap(), s3: addr }
    }

    /// Wait until `n` serves deployment `version`.
    pub async fn wait_version(&self, n: &Running, version: u64) {
        eventually("deployment loaded", Duration::from_secs(10), async || {
            n.node.app().map(|a| a.version) >= Some(version)
        })
        .await;
    }

    pub async fn node(&self, id: &str, tweak: impl FnOnce(&mut NodeConfig)) -> Running {
        self.try_node(id, tweak).await.unwrap()
    }

    /// Like [`Fleet::node`], returning a start that failed.
    pub async fn try_node(&self, id: &str, tweak: impl FnOnce(&mut NodeConfig)) -> anyhow::Result<Running> {
        let mut cfg = NodeConfig::new(id, self.dir.path().join(id));
        // Long enough that a renewal delayed by a loaded test machine does not
        // fence a healthy node; failover tests wait out this lease.
        cfg.ttl = Duration::from_millis(6000);
        cfg.tick = Duration::from_millis(100);
        cfg.exit_on_fence = false;
        tweak(&mut cfg);
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        cytra::start_node(cfg, self.bucket.clone(), self.engine.clone(), any, any).await
    }

    pub async fn owner(&self, scope: &Scope) -> Option<OwnRecord> {
        self.bucket
            .get_json::<OwnRecord>(&format!("cells/{}/own.json", scope.key()))
            .await
            .unwrap()
            .map(|(r, _)| r)
    }

    /// Hand the ownership record of `scope` to a ghost node at the next
    /// epoch: what a partitioned owner would find on its next proof.
    pub async fn steal(&self, scope: &Scope) {
        let key = format!("cells/{}/own.json", scope.key());
        let (rec, etag) = self.bucket.get_json::<OwnRecord>(&key).await.unwrap().unwrap();
        let stolen = OwnRecord {
            node: "ghost".into(),
            session: "s".into(),
            epoch: rec.epoch + 1,
            ..Default::default()
        };
        self.bucket.update_json(&key, &etag, &stolen).await.unwrap();
    }
}

pub async fn req(method: &str, n: &Running, path: &str, body: &str) -> (u16, String) {
    let client = reqwest::Client::new();
    let r = client
        .request(method.parse().unwrap(), format!("http://{}{path}", n.public_addr))
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    (r.status().as_u16(), r.text().await.unwrap())
}

pub async fn get(n: &Running, path: &str) -> (u16, String) {
    req("GET", n, path, "").await
}

pub async fn post(n: &Running, path: &str) -> (u16, String) {
    req("POST", n, path, "").await
}

pub async fn eventually(what: &str, timeout: Duration, mut f: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for: {what}");
}

pub struct Resp {
    pub status: u16,
    pub headers: reqwest::header::HeaderMap,
    pub body: String,
}

impl Resp {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
    pub fn json(&self) -> serde_json::Value {
        serde_json::from_str(&self.body).unwrap_or_else(|e| panic!("{e}: {}", self.body))
    }
}

/// A request with headers, without following redirects.
pub async fn send(method: &str, n: &Running, path: &str, headers: &[(&str, &str)], body: &str) -> Resp {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    let client = CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap()
    });
    let mut rb = client
        .request(method.parse().unwrap(), format!("http://{}{path}", n.public_addr))
        .body(body.to_string());
    for (k, v) in headers {
        rb = rb.header(*k, *v);
    }
    let r = rb.send().await.unwrap();
    Resp {
        status: r.status().as_u16(),
        headers: r.headers().clone(),
        body: r.text().await.unwrap(),
    }
}

/// Every key under `prefix` in the bucket.
pub async fn keys(bucket: &Bucket, prefix: &str) -> Vec<String> {
    bucket.list(prefix).await.unwrap().into_iter().map(|(k, _)| k).collect()
}

pub fn path_str(p: &Path) -> String {
    p.to_string_lossy().into_owned()
}
