//! Helpers shared by the end-to-end tests: an in-process local-s3, example
//! applications built as real wasm components, and rcell nodes.
#![allow(dead_code)]

use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use rcell::bucket::Bucket;
use rcell::engine::Engine;
use rcell::types::{OwnRecord, Scope};
use rcell::{NodeConfig, Running};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

pub fn example_dir(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples").join(name)
}

/// Build `examples/<name>` for wasm32-wasip2 once per test binary and
/// return the component.
pub fn example_wasm(name: &str) -> Vec<u8> {
    static BUILT: OnceLock<Mutex<HashMap<String, Vec<u8>>>> = OnceLock::new();
    let mut built = BUILT.get_or_init(Default::default).lock().unwrap();
    if let Some(w) = built.get(name) {
        return w.clone();
    }
    let dir = example_dir(name).canonicalize().expect("example dir");
    let manifest = std::fs::read_to_string(dir.join("Cargo.toml")).unwrap();
    let mut cmd = std::process::Command::new("cargo");
    cmd.args(["build", "--release", "--target", "wasm32-wasip2"]).current_dir(&dir);
    if !manifest.lines().any(|l| l.trim() == "[workspace]") {
        // Cargo looks for a workspace above the example. When the checkout
        // itself sits inside another workspace (a git worktree under the
        // main checkout), it finds that one and refuses to build. Build
        // through a wrapper manifest under target/ that declares its own
        // empty workspace instead.
        let wrapper = dir.join("target/rcell-test-wrapper");
        std::fs::create_dir_all(&wrapper).unwrap();
        let abs = dir.to_string_lossy();
        let text = manifest
            .replace("[lib]\n", &format!("[lib]\npath = \"{abs}/src/lib.rs\"\n"))
            .replace("path = \"../", &format!("path = \"{abs}/../"))
            + "\n[workspace]\n";
        std::fs::write(wrapper.join("Cargo.toml"), text).unwrap();
        if dir.join("Cargo.lock").exists() {
            std::fs::copy(dir.join("Cargo.lock"), wrapper.join("Cargo.lock")).unwrap();
        }
        cmd.current_dir(&wrapper).env("CARGO_TARGET_DIR", dir.join("target"));
    }
    let status = cmd.status().expect("cargo");
    assert!(status.success(), "building examples/{name} failed");
    let pkg = manifest
        .lines()
        .find_map(|l| l.trim().strip_prefix("name = \"")?.strip_suffix('"').map(String::from))
        .expect("package name");
    let wasm = std::fs::read(dir.join(format!("target/wasm32-wasip2/release/{}.wasm", pkg.replace('-', "_")))).unwrap();
    built.insert(name.to_string(), wasm.clone());
    wasm
}

pub fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
}

/// A local S3 server with one bucket, plus an engine. Nodes get their data
/// directories under `dir`.
pub struct TestFleet {
    pub dir: tempfile::TempDir,
    pub bucket: Bucket,
    pub engine: Arc<Engine>,
}

impl TestFleet {
    pub async fn start() -> TestFleet {
        init_tracing();
        let dir = tempfile::tempdir().unwrap();
        let s3 = local_s3::LocalS3::new(dir.path().join("s3")).unwrap();
        s3.create_bucket("fleet").unwrap();
        let addr = s3.spawn("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let store = AmazonS3Builder::new()
            .with_endpoint(format!("http://{addr}"))
            .with_allow_http(true)
            .with_bucket_name("fleet")
            .with_region("us-east-1")
            .with_access_key_id("k")
            .with_secret_access_key("s")
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()
            .unwrap();
        let bucket = Bucket {
            store: Arc::new(store),
            prefix: String::new(),
            name: "fleet".into(),
        };
        TestFleet {
            dir,
            bucket,
            engine: Engine::new().unwrap(),
        }
    }

    pub async fn node(&self, id: &str, tweak: impl FnOnce(&mut NodeConfig)) -> Running {
        let mut cfg = NodeConfig::new(id, self.dir.path().join(id));
        cfg.ttl = Duration::from_millis(4000);
        cfg.tick = Duration::from_millis(100);
        cfg.exit_on_fence = false;
        tweak(&mut cfg);
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        rcell::start_node(cfg, self.bucket.clone(), self.engine.clone(), any, any)
            .await
            .unwrap()
    }

    pub async fn owner(&self, scope: &Scope) -> Option<OwnRecord> {
        self.bucket
            .get_json::<OwnRecord>(&format!("cells/{}/own.json", scope.key()))
            .await
            .unwrap()
            .map(|(r, _)| r)
    }

    /// Wait until `n` serves deployment `version`.
    pub async fn wait_version(&self, n: &Running, version: u64) {
        eventually("deployment loaded", Duration::from_secs(10), async || {
            n.node.app().map(|a| a.version) >= Some(version)
        })
        .await;
    }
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

pub async fn req(method: &str, n: &Running, path: &str, body: &str) -> (u16, String) {
    let r = send(method, n, path, &[], body).await;
    (r.status, r.body)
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

/// Every key under `prefix` in the bucket.
pub async fn keys(bucket: &Bucket, prefix: &str) -> Vec<String> {
    bucket.list(prefix).await.unwrap().into_iter().map(|(k, _)| k).collect()
}

pub fn path_str(p: &Path) -> String {
    p.to_string_lossy().into_owned()
}
