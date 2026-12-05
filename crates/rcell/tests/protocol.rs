//! The persistence protocol end to end on real nodes: fleet durability
//! through a bucket outage and an owner crash, epoch GC, paged restore,
//! and spec traces of a whole fleet run checked with `everystate conform`.

mod common;

use common::{eventually, get, post, Fleet};
use rcell::types::Scope;
use std::sync::atomic::{AtomicBool, Ordering};
use std::ops::Not;
use std::sync::Arc;
use std::time::Duration;

fn value(body: &str) -> i64 {
    serde_json::from_str::<serde_json::Value>(body).unwrap_or_else(|e| panic!("{e}: {body}"))["value"].as_i64().unwrap()
}

async fn epochs(fleet: &Fleet, scope: &Scope) -> Vec<u64> {
    let mut v: Vec<u64> = fleet
        .bucket
        .list_dirs(&format!("cells/{}/ltx/", scope.key()))
        .await
        .unwrap()
        .iter()
        .filter_map(|d| d.trim_end_matches('/').rsplit('/').next()?.strip_prefix('e')?.parse().ok())
        .collect();
    v.sort();
    v
}

/// Writes acknowledged by the fleet proof while the owner cannot reach the
/// bucket survive the owner's crash: the next owner seals the follower,
/// uploads what it holds, and restores with every acknowledged write.
#[tokio::test(flavor = "multi_thread")]
async fn fleet_proof_survives_a_bucket_outage_and_an_owner_crash() {
    let fleet = Fleet::new(&[]).await;
    let outage = Arc::new(AtomicBool::new(false));
    let o = outage.clone();
    let a = fleet.node("a", move |c| c.fail_uploads = Some(o)).await;
    let b = fleet.node("b", |_| {}).await;
    let scope = Scope::actor("Counter", "fleet");

    assert_eq!(post(&a, "/counter/fleet/inc").await.1, "1");
    let rec = fleet.owner(&scope).await.unwrap();
    assert_eq!(rec.node, "a");
    assert_eq!(rec.fol, vec!["b".to_string()], "b follows a's epoch");

    // The bucket is unreachable from a: only the follower can prove writes.
    outage.store(true, Ordering::SeqCst);
    for n in 2..=4 {
        let (s, body) = post(&a, "/counter/fleet/inc").await;
        assert_eq!((s, body.as_str()), (200, n.to_string().as_str()));
    }
    let before = epochs(&fleet, &scope).await;

    // a dies without tiering its frames into the bucket.
    a.node.fence("test: simulated crash");

    // b takes over once a's lease lapses, recovers from itself (the
    // follower), and serves every acknowledged write.
    let (s, body) = get(&b, "/counter/fleet").await;
    assert_eq!(s, 200, "{body}");
    assert_eq!(value(&body), 4, "acknowledged writes lost: {body}");
    let rec = fleet.owner(&scope).await.unwrap();
    assert_eq!(rec.node, "b");
    assert!(rec.recs.is_empty(), "recovery settled: {rec:?}");
    assert!(epochs(&fleet, &scope).await.len() >= before.len());
    assert_eq!(post(&b, "/counter/fleet/inc").await.1, "5");
}

/// Every activation opens a new epoch prefix; compaction moves the chain's
/// base up and epoch GC deletes what lies below it.
#[tokio::test(flavor = "multi_thread")]
async fn epoch_gc_keeps_the_bucket_bounded() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet
        .node("a", |c| {
            c.idle_evict = Duration::from_millis(300);
            c.compact_every = 1;
            c.gc_grace = Duration::ZERO;
            c.followers = 0;
        })
        .await;
    let scope = Scope::actor("Counter", "gc");
    for n in 1..=8 {
        assert_eq!(post(&a, "/counter/gc/inc").await.1, n.to_string());
        // Give the cell an idle period, so it compacts, collects, and is
        // evicted; the next request activates a new epoch.
        let epoch = fleet.owner(&scope).await.unwrap().epoch;
        eventually("cell released", Duration::from_secs(5), async || {
            fleet.owner(&scope).await.is_some_and(|r| r.node.is_empty() && r.epoch == epoch)
        })
        .await;
    }
    let left = epochs(&fleet, &scope).await;
    let last = fleet.owner(&scope).await.unwrap().epoch;
    assert!(last >= 8, "epochs advanced: {last}");
    assert!(left.len() <= 3, "superseded epochs were collected: {left:?}");
    assert_eq!(value(&get(&a, "/counter/gc").await.1), 8);
}

/// A cold node serves a large cell before downloading it: pages fault in
/// from the bucket, hydration finishes in the background, and the cell
/// then compacts into its own epoch.
#[tokio::test(flavor = "multi_thread")]
async fn paged_restore_serves_before_hydration() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet.node("a", |c| c.followers = 0).await;
    for n in 1..=40 {
        assert_eq!(post(&a, "/counter/big/inc").await.1, n.to_string());
    }
    a.node.shutdown().await;
    let b = fleet
        .node("b", |c| {
            c.paged_restore_bytes = 0;
            c.followers = 0;
            c.compact_every = 1;
        })
        .await;
    let scope = Scope::actor("Counter", "big");
    assert_eq!(value(&get(&b, "/counter/big").await.1), 40);
    assert_eq!(post(&b, "/counter/big/inc").await.1, "41");
    let epoch = fleet.owner(&scope).await.unwrap().epoch;
    // Hydration, then a snapshot in b's own epoch.
    eventually("snapshot after hydration", Duration::from_secs(10), async || {
        let _ = get(&b, "/counter/big").await;
        fleet
            .bucket
            .list(&format!("cells/{}/ltx/e{epoch}/0009/", scope.key()))
            .await
            .unwrap()
            .is_empty()
            .not()
    })
    .await;
    assert_eq!(value(&get(&b, "/counter/big").await.1), 41);
}

/// A fleet run's spec traces conform to both specifications. Skipped when
/// `everystate` is not on PATH (it is in the Nix dev shell).
#[tokio::test(flavor = "multi_thread")]
async fn fleet_traces_conform_to_the_specs() {
    let Ok(es) = which("everystate") else {
        eprintln!("everystate not on PATH: skipping trace conformance");
        return;
    };
    let fleet = Fleet::new(&[]).await;
    let dir = fleet.dir.path().join("traces");
    let outage = Arc::new(AtomicBool::new(false));
    let o = outage.clone();
    let d1 = dir.clone();
    let a = fleet
        .node("a", move |c| {
            c.trace_dir = Some(d1);
            c.fail_uploads = Some(o);
            c.compact_every = 3;
            c.gc_grace = Duration::ZERO;
        })
        .await;
    let d2 = dir.clone();
    let b = fleet.node("b", move |c| c.trace_dir = Some(d2)).await;

    for i in 0..6 {
        post(&a, "/counter/t1/inc").await;
        post(&b, "/counter/t2/inc").await;
        if i == 3 {
            outage.store(true, Ordering::SeqCst);
        }
    }
    a.node.fence("test: simulated crash");
    assert_eq!(value(&get(&b, "/counter/t1").await.1), 6);
    for _ in 0..3 {
        post(&b, "/counter/t1/inc").await;
    }
    b.node.shutdown().await;

    let mut checked = 0;
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        let spec = if name.ends_with(".cp.jsonl") {
            "CellPersistence"
        } else if name.ends_with(".fd.jsonl") {
            "FleetDurability"
        } else {
            continue;
        };
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../specs");
        let out = std::process::Command::new(&es)
            .arg("conform")
            .arg("-trace")
            .arg(&path)
            .arg("-config")
            .arg(root.join(format!("conform/{spec}-host.cfg")))
            .arg(root.join(format!("{spec}.tla")))
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{name} does not conform to {spec}:\n{text}");
        checked += 1;
    }
    assert!(checked >= 4, "only {checked} traces written");
}

fn which(bin: &str) -> Result<std::path::PathBuf, ()> {
    std::env::var_os("PATH")
        .and_then(|p| std::env::split_paths(&p).map(|d| d.join(bin)).find(|f| f.is_file()))
        .ok_or(())
}
