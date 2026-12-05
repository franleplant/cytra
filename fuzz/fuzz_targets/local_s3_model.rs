//! local-s3 against a model, through the real S3 client: arbitrary
//! sequences of conditional and unconditional writes, reads, ranged reads,
//! deletes and listings must give exactly the answers of an in-memory map.
//! Fencing depends on these answers: a conditional write that succeeds when
//! it should not is a split brain.
#![no_main]
use arbitrary::Arbitrary;
use futures_util::TryStreamExt;
use libfuzzer_sys::fuzz_target;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

#[derive(Arbitrary, Debug)]
enum Op {
    Put { key: u8, val: u8 },
    Create { key: u8, val: u8 },
    /// Update with the etag the model last saw for `from` (possibly stale).
    Update { key: u8, from: u8, val: u8 },
    Get { key: u8 },
    Range { key: u8, start: u8, len: u8 },
    Delete { key: u8 },
    List { prefix: u8 },
}

struct Env {
    rt: tokio::runtime::Runtime,
    store: AmazonS3,
    _dir: tempfile::TempDir,
}

fn env() -> &'static Env {
    static ENV: OnceLock<Env> = OnceLock::new();
    ENV.get_or_init(|| {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let s3 = local_s3::LocalS3::new(dir.path()).unwrap();
        s3.create_bucket("fuzz").unwrap();
        let addr = rt.block_on(s3.spawn("127.0.0.1:0".parse().unwrap())).unwrap();
        let store = AmazonS3Builder::new()
            .with_endpoint(format!("http://{addr}"))
            .with_allow_http(true)
            .with_bucket_name("fuzz")
            .with_region("us-east-1")
            .with_access_key_id("k")
            .with_secret_access_key("s")
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()
            .unwrap();
        Env { rt, store, _dir: dir }
    })
}

fn value(v: u8) -> Vec<u8> {
    // Variable sizes, so ranges cross boundaries.
    vec![v; 1 + (v as usize % 37)]
}

fuzz_target!(|ops: Vec<Op>| {
    static RUN: AtomicU64 = AtomicU64::new(0);
    let run = RUN.fetch_add(1, Ordering::Relaxed);
    let e = env();
    let key = |k: u8| Path::from(format!("r{run}/d{}/k{}", k % 3, k % 6));
    // Model: key -> (bytes, etag).
    let mut model: BTreeMap<Path, (Vec<u8>, String)> = BTreeMap::new();
    e.rt.block_on(async {
        for op in ops.into_iter().take(64) {
            match op {
                Op::Put { key: k, val } => {
                    let r = e.store.put(&key(k), PutPayload::from(value(val))).await.unwrap();
                    model.insert(key(k), (value(val), r.e_tag.unwrap()));
                }
                Op::Create { key: k, val } => {
                    let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
                    let r = e.store.put_opts(&key(k), PutPayload::from(value(val)), opts).await;
                    match (model.contains_key(&key(k)), r) {
                        (false, Ok(r)) => {
                            model.insert(key(k), (value(val), r.e_tag.unwrap()));
                        }
                        (true, Err(object_store::Error::AlreadyExists { .. })) => {}
                        (exists, r) => panic!("create on existing={exists}: {r:?}"),
                    }
                }
                Op::Update { key: k, from, val } => {
                    let etag = model.get(&key(from)).map(|(_, t)| t.clone()).unwrap_or_else(|| "\"none\"".into());
                    let opts = PutOptions {
                        mode: PutMode::Update(UpdateVersion { e_tag: Some(etag.clone()), version: None }),
                        ..Default::default()
                    };
                    let r = e.store.put_opts(&key(k), PutPayload::from(value(val)), opts).await;
                    let current = model.get(&key(k)).map(|(_, t)| t.clone());
                    match (current.as_deref() == Some(etag.as_str()), r) {
                        (true, Ok(r)) => {
                            model.insert(key(k), (value(val), r.e_tag.unwrap()));
                        }
                        (false, Err(object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. })) => {}
                        (matches, r) => panic!("update (etag matches={matches}, exists={}): {r:?}", current.is_some()),
                    }
                }
                Op::Get { key: k } => {
                    let r = e.store.get(&key(k)).await;
                    match (model.get(&key(k)), r) {
                        (Some((v, _)), Ok(g)) => assert_eq!(&g.bytes().await.unwrap()[..], &v[..]),
                        (None, Err(object_store::Error::NotFound { .. })) => {}
                        (m, r) => panic!("get: model {m:?}, store {:?}", r.map(|_| ())),
                    }
                }
                Op::Range { key: k, start, len } => {
                    if let Some((v, _)) = model.get(&key(k)) {
                        let s = (start as usize) % v.len();
                        let end = (s + 1 + len as usize).min(v.len());
                        let got = e.store.get_range(&key(k), s as u64..end as u64).await.unwrap();
                        assert_eq!(&got[..], &v[s..end]);
                    }
                }
                Op::Delete { key: k } => {
                    let _ = e.store.delete(&key(k)).await;
                    model.remove(&key(k));
                }
                Op::List { prefix } => {
                    let p = Path::from(format!("r{run}/d{}", prefix % 3));
                    let mut got: Vec<String> = e
                        .store
                        .list(Some(&p))
                        .map_ok(|m| m.location.to_string())
                        .try_collect()
                        .await
                        .unwrap();
                    got.sort();
                    let want: Vec<String> = model
                        .keys()
                        .map(|k| k.to_string())
                        .filter(|k| k.starts_with(&format!("{p}/")))
                        .collect();
                    assert_eq!(got, want, "list {p}");
                }
            }
        }
    });
});
