//! Shared helpers for the end-to-end tests: an in-process local-s3, an
//! example application built as a real wasm component, and rcell nodes.
//! Everything is local.
#![allow(dead_code)]

use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use rcell::bucket::Bucket;
use rcell::config::AppConfig;
use rcell::engine::Engine;
use rcell::types::{OwnRecord, Scope};
use rcell::{NodeConfig, Running};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Build `examples/<dir>` for wasm32-wasip2 (once per test binary) and
/// return `<wasm>.wasm`.
pub fn example_wasm(dir: &str, wasm: &str) -> Vec<u8> {
    static BUILT: Mutex<Option<HashMap<String, Vec<u8>>>> = Mutex::new(None);
    let mut built = BUILT.lock().unwrap();
    let built = built.get_or_insert_with(HashMap::new);
    if let Some(b) = built.get(dir) {
        return b.clone();
    }
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples").join(dir);
    let status = std::process::Command::new("cargo")
        .args(["build", "--release", "--target", "wasm32-wasip2"])
        // The component is read from the example's own target directory.
        .env_remove("CARGO_TARGET_DIR")
        .current_dir(&path)
        .status()
        .expect("cargo");
    assert!(status.success(), "building examples/{dir} failed");
    let bytes = std::fs::read(path.join(format!("target/wasm32-wasip2/release/{wasm}.wasm"))).unwrap();
    built.insert(dir.to_string(), bytes.clone());
    bytes
}

pub struct Fleet {
    pub dir: tempfile::TempDir,
    pub bucket: Bucket,
    pub engine: Arc<Engine>,
}

impl Fleet {
    /// A fresh bucket with `wasm` deployed under `config`.
    pub async fn start(wasm: &[u8], config: serde_json::Value) -> Fleet {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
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
        let engine = Engine::new().unwrap();
        let config: AppConfig = serde_json::from_value(config).unwrap();
        rcell::deploy::publish(&bucket, &engine, config, wasm).await.unwrap();
        Fleet { dir, bucket, engine }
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
