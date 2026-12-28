//! The persistence protocol end to end on real nodes: fleet durability
//! through a bucket outage and an owner crash, epoch GC, paged restore,
//! and spec traces of a whole fleet run checked with `everystate conform`.

mod common;

use common::{eventually, get, post, Fleet};
use cytra::types::Scope;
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

/// A takeover whose recovery cannot finish (the only follower of the owed
/// epoch is down) keeps its epoch while it retries: each attempt resumes
/// the record it acquired instead of acquiring a new epoch. (Every retry
/// used to advance the epoch: one run reached epoch 222.) When the
/// follower is back, the recovery completes with every acknowledged write.
#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_that_cannot_finish_keeps_its_epoch() {
    let fleet = Fleet::new(&[]).await;
    let flags: Vec<Arc<AtomicBool>> = (0..3).map(|_| Arc::new(AtomicBool::new(false))).collect();
    let ids = ["a", "b", "c"];
    let mut nodes = Vec::new();
    for (i, id) in ids.iter().enumerate() {
        let f = flags[i].clone();
        nodes.push(Some(fleet.node(id, move |c| c.fail_uploads = Some(f)).await));
    }
    let scope = Scope::actor("Counter", "stuck");
    assert_eq!(post(nodes[0].as_ref().unwrap(), "/counter/stuck/inc").await.1, "1");
    let rec = fleet.owner(&scope).await.unwrap();
    let owner = ids.iter().position(|n| *n == rec.node).unwrap();
    let follower = ids.iter().position(|n| *n == rec.fol[0]).unwrap();
    let third = 3 - owner - follower;
    // Only the follower can prove these writes.
    flags[owner].store(true, Ordering::SeqCst);
    for n in 2..=3 {
        assert_eq!(post(nodes[owner].as_ref().unwrap(), "/counter/stuck/inc").await.1, n.to_string());
    }
    nodes[owner].as_ref().unwrap().node.fence("test: simulated crash");
    let f = nodes[follower].take().unwrap();
    f.node.shutdown().await;
    drop(f);

    // The third node takes over and cannot recover: every try fails, and
    // the epoch it acquired stays.
    let other = nodes[third].as_ref().unwrap();
    let mut epochs = Vec::new();
    let until = std::time::Instant::now() + Duration::from_secs(25);
    while std::time::Instant::now() < until {
        let (s, _) = get(other, "/counter/stuck").await;
        assert_ne!(s, 200, "served without the follower's frames");
        let rec = fleet.owner(&scope).await.unwrap();
        if rec.node == ids[third] {
            epochs.push(rec.epoch);
            if epochs.len() >= 5 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert!(epochs.len() >= 5, "the third node never tried to take over: {epochs:?}");
    assert!(epochs.windows(2).all(|w| w[0] == w[1]), "the epoch advanced on retries: {epochs:?}");

    // The follower is back (same disk): the recovery completes.
    let f = fleet.node(ids[follower], |c| c.fail_uploads = None).await;
    let mut body = String::new();
    eventually("the takeover recovers", Duration::from_secs(30), async || {
        let (s, b) = get(other, "/counter/stuck").await;
        body = b;
        s == 200
    })
    .await;
    assert_eq!(value(&body), 3, "acknowledged writes lost: {body}");
    let rec = fleet.owner(&scope).await.unwrap();
    assert_eq!((rec.node.as_str(), rec.epoch), (ids[third], epochs[0]), "{rec:?}");
    assert!(rec.recs.is_empty(), "recovery settled: {rec:?}");
    f.node.shutdown().await;
}

/// A follower that comes back under its name with an empty disk does not
/// hold what it acknowledged. The takeover must refuse to serve without
/// those writes, not mistake the empty answer for "nothing is owed".
#[tokio::test(flavor = "multi_thread")]
async fn a_follower_back_with_an_empty_disk_does_not_pass_for_the_old_one() {
    let fleet = Fleet::new(&[]).await;
    let (oa, ob) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (oa2, ob2) = (oa.clone(), ob.clone());
    let a = fleet.node("a", move |c| c.fail_uploads = Some(oa2)).await;
    let b = fleet.node("b", move |c| c.fail_uploads = Some(ob2)).await;
    let scope = Scope::actor("Counter", "wiped");
    assert_eq!(post(&a, "/counter/wiped/inc").await.1, "1");
    let rec = fleet.owner(&scope).await.unwrap();
    let (owner, other, outage) = if rec.node == "a" { (a, b, oa) } else { (b, a, ob) };
    let follower = other.node.cfg.node_id.clone();
    assert_eq!(rec.fol, vec![follower.clone()]);
    // Only the follower can prove these writes.
    outage.store(true, Ordering::SeqCst);
    for n in 2..=3 {
        assert_eq!(post(&owner, "/counter/wiped/inc").await.1, n.to_string());
    }
    // The owner dies, and the follower returns without its disk.
    owner.node.fence("test: simulated crash");
    other.node.shutdown().await;
    drop(other);
    let dir = fleet.dir.path().join(&follower);
    let kept = fleet.dir.path().join("kept");
    std::fs::rename(&dir, &kept).unwrap();
    let other = fleet.node(&follower, |_| {}).await;

    let mut tries = 0;
    let until = std::time::Instant::now() + Duration::from_secs(25);
    while std::time::Instant::now() < until && tries < 4 {
        let (s, body) = get(&other, "/counter/wiped").await;
        assert_ne!(s, 200, "served without the acknowledged writes: {body}");
        if fleet.owner(&scope).await.unwrap().node == follower {
            tries += 1;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert!(tries >= 4, "no takeover was tried");
    assert!(!fleet.owner(&scope).await.unwrap().recs.is_empty(), "the recovery is still owed");

    // The original disk is found: nothing was lost.
    other.node.shutdown().await;
    drop(other);
    std::fs::remove_dir_all(&dir).unwrap();
    std::fs::rename(&kept, &dir).unwrap();
    let other = fleet.node(&follower, |_| {}).await;
    let mut body = String::new();
    eventually("the takeover recovers", Duration::from_secs(20), async || {
        let (s, b) = get(&other, "/counter/wiped").await;
        body = b;
        s == 200
    })
    .await;
    assert_eq!(value(&body), 3, "acknowledged writes lost: {body}");
    assert!(fleet.owner(&scope).await.unwrap().recs.is_empty());
}

/// A follower that restarts with an empty disk while the owner lives holds
/// no frame for it until the owner has named the new disk in own.json; then
/// the fleet proof works again.
#[tokio::test(flavor = "multi_thread")]
async fn a_followers_new_disk_is_named_before_it_counts() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    let scope = Scope::actor("Counter", "swap");
    assert_eq!(post(&a, "/counter/swap/inc").await.1, "1");
    let before = fleet.owner(&scope).await.unwrap();
    let (owner, other) = if before.node == "a" { (a, b) } else { (b, a) };
    let follower = other.node.cfg.node_id.clone();
    other.node.shutdown().await;
    drop(other);
    std::fs::remove_dir_all(fleet.dir.path().join(&follower)).unwrap();
    let other = fleet.node(&follower, |_| {}).await;
    assert_ne!(before.disks.get(&follower).map(String::as_str), Some(other.node.follower.disk()));

    let mut n = 1;
    eventually("the new disk is named", Duration::from_secs(30), async || {
        n += 1;
        assert_eq!(post(&owner, "/counter/swap/inc").await.1, n.to_string());
        let now = fleet.owner(&scope).await.unwrap();
        now.fol == [follower.clone()] && now.disks.get(&follower).map(String::as_str) == Some(other.node.follower.disk())
    })
    .await;
    let rec = fleet.owner(&scope).await.unwrap();
    assert_eq!((rec.node, rec.epoch), (before.node, before.epoch), "the same owner, in the same epoch");
    assert_eq!(value(&get(&owner, "/counter/swap").await.1), n);
}

/// A transient full disk at the follower holds a takeover up only while it
/// lasts: the seal cannot be written, so the recovery fails and is retried
/// (in the same epoch); once writes succeed again, the same running nodes
/// recover every acknowledged write, with no restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_takeover_recovers_after_a_transient_disk_full_without_a_restart() {
    let fleet = Fleet::new(&[]).await;
    let (oa, ob) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (oa2, ob2) = (oa.clone(), ob.clone());
    let a = fleet.node("a", move |c| c.fail_uploads = Some(oa2)).await;
    let b = fleet.node("b", move |c| c.fail_uploads = Some(ob2)).await;
    let scope = Scope::actor("Counter", "full");
    assert_eq!(post(&a, "/counter/full/inc").await.1, "1");
    let rec = fleet.owner(&scope).await.unwrap();
    let (owner, other, outage) = if rec.node == "a" { (&a, &b, &oa) } else { (&b, &a, &ob) };
    outage.store(true, Ordering::SeqCst);
    for n in 2..=3 {
        assert_eq!(post(owner, "/counter/full/inc").await.1, n.to_string());
    }
    // The follower's disk fills up; then the owner dies.
    other.node.follower.inject_write_failures(true);
    owner.node.fence("test: simulated crash");

    let mut epochs = Vec::new();
    let until = std::time::Instant::now() + Duration::from_secs(25);
    while std::time::Instant::now() < until && epochs.len() < 4 {
        let (s, _) = get(other, "/counter/full").await;
        assert_ne!(s, 200, "served without the follower's frames");
        let rec = fleet.owner(&scope).await.unwrap();
        if rec.node == other.node.cfg.node_id {
            epochs.push(rec.epoch);
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert!(epochs.len() >= 4, "no takeover was tried: {epochs:?}");
    assert!(epochs.windows(2).all(|w| w[0] == w[1]), "the epoch advanced on retries: {epochs:?}");

    // Space again: the same node recovers on its next try.
    other.node.follower.inject_write_failures(false);
    let mut body = String::new();
    eventually("the takeover recovers", Duration::from_secs(20), async || {
        let (s, b) = get(other, "/counter/full").await;
        body = b;
        s == 200
    })
    .await;
    assert_eq!(value(&body), 3, "acknowledged writes lost: {body}");
    assert!(fleet.owner(&scope).await.unwrap().recs.is_empty());
}

/// Writes acknowledged by the fleet proof while the owner cannot reach the
/// bucket survive the owner's crash: the next owner seals the follower,
/// uploads what it holds, and restores with every acknowledged write.
#[tokio::test(flavor = "multi_thread")]
async fn fleet_proof_survives_a_bucket_outage_and_an_owner_crash() {
    let fleet = Fleet::new(&[]).await;
    let (oa, ob) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (oa2, ob2) = (oa.clone(), ob.clone());
    let a = fleet.node("a", move |c| c.fail_uploads = Some(oa2)).await;
    let b = fleet.node("b", move |c| c.fail_uploads = Some(ob2)).await;
    let scope = Scope::actor("Counter", "fleet");

    assert_eq!(post(&a, "/counter/fleet/inc").await.1, "1");
    // Placement decides the owner; the other node follows it.
    let rec = fleet.owner(&scope).await.unwrap();
    let (owner, other, outage, follower) = if rec.node == "a" { (&a, &b, &oa, "b") } else { (&b, &a, &ob, "a") };
    assert_eq!(rec.fol, vec![follower.to_string()], "the other node follows the epoch");

    // The bucket is unreachable from the owner: only the follower can prove
    // writes.
    outage.store(true, Ordering::SeqCst);
    for n in 2..=4 {
        let (s, body) = post(owner, "/counter/fleet/inc").await;
        assert_eq!((s, body.as_str()), (200, n.to_string().as_str()));
    }

    // The owner dies without tiering its frames into the bucket.
    owner.node.fence("test: simulated crash");

    // The other node takes over once the lease lapses, recovers from the
    // follower (itself), and serves every acknowledged write.
    let (s, body) = get(other, "/counter/fleet").await;
    assert_eq!(s, 200, "{body}");
    assert_eq!(value(&body), 4, "acknowledged writes lost: {body}");
    let rec = fleet.owner(&scope).await.unwrap();
    assert_eq!(rec.node, follower);
    assert!(rec.recs.is_empty(), "recovery settled: {rec:?}");
    assert_eq!(post(other, "/counter/fleet/inc").await.1, "5");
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
    let (oa, ob) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (oa2, ob2) = (oa.clone(), ob.clone());
    let (d1, d2) = (dir.clone(), dir.clone());
    let a = fleet
        .node("a", move |c| {
            c.trace_dir = Some(d1);
            c.fail_uploads = Some(oa2);
            c.compact_every = 3;
            c.gc_grace = Duration::ZERO;
        })
        .await;
    let b = fleet
        .node("b", move |c| {
            c.trace_dir = Some(d2);
            c.fail_uploads = Some(ob2);
            c.compact_every = 3;
            c.gc_grace = Duration::ZERO;
        })
        .await;

    for i in 0..6 {
        post(&a, "/counter/t1/inc").await;
        post(&b, "/counter/t2/inc").await;
        if i == 3 {
            // A bucket outage at t1's owner: only its follower proves writes.
            let owner = fleet.owner(&Scope::actor("Counter", "t1")).await.unwrap();
            if owner.node == "a" { &oa } else { &ob }.store(true, Ordering::SeqCst);
        }
    }
    let t1 = fleet.owner(&Scope::actor("Counter", "t1")).await.unwrap();
    let (dead, alive) = if t1.node == "a" { (&a, &b) } else { (&b, &a) };
    dead.node.fence("test: simulated crash");
    assert_eq!(value(&get(alive, "/counter/t1").await.1), 6);
    for _ in 0..3 {
        post(alive, "/counter/t1/inc").await;
    }
    alive.node.shutdown().await;
    let checked = conform_traces(&es, &dir);
    assert!(checked >= 4, "only {checked} traces written");
}

/// A takeover whose recovery cannot finish, retried by resuming its record
/// and completed when the follower is back: the host's traces (Acquire,
/// the abandoned attempt, Resume, Seal, RecoverUpload, Settle...) conform
/// to both specs.
#[tokio::test(flavor = "multi_thread")]
async fn resumed_recovery_traces_conform_to_the_specs() {
    let Ok(es) = which("everystate") else {
        eprintln!("everystate not on PATH: skipping trace conformance");
        return;
    };
    let fleet = Fleet::new(&[]).await;
    let dir = fleet.dir.path().join("traces");
    let flags: Vec<Arc<AtomicBool>> = (0..3).map(|_| Arc::new(AtomicBool::new(false))).collect();
    let ids = ["a", "b", "c"];
    let mut nodes = Vec::new();
    for (i, id) in ids.iter().enumerate() {
        let (f, d) = (flags[i].clone(), dir.clone());
        nodes.push(Some(fleet.node(id, move |c| {
            c.fail_uploads = Some(f);
            c.trace_dir = Some(d);
        }).await));
    }
    let scope = Scope::actor("Counter", "resumed");
    assert_eq!(post(nodes[0].as_ref().unwrap(), "/counter/resumed/inc").await.1, "1");
    let rec = fleet.owner(&scope).await.unwrap();
    let owner = ids.iter().position(|n| *n == rec.node).unwrap();
    let follower = ids.iter().position(|n| *n == rec.fol[0]).unwrap();
    let third = 3 - owner - follower;
    flags[owner].store(true, Ordering::SeqCst);
    assert_eq!(post(nodes[owner].as_ref().unwrap(), "/counter/resumed/inc").await.1, "2");
    nodes[owner].as_ref().unwrap().node.fence("test: simulated crash");
    let f = nodes[follower].take().unwrap();
    f.node.shutdown().await;
    drop(f);
    // A few failed takeover attempts, each resumed by the next.
    let other = nodes[third].as_ref().unwrap();
    let mut tries = 0;
    let until = std::time::Instant::now() + Duration::from_secs(25);
    while std::time::Instant::now() < until && tries < 4 {
        let (s, _) = get(other, "/counter/resumed").await;
        assert_ne!(s, 200);
        if fleet.owner(&scope).await.unwrap().node == ids[third] {
            tries += 1;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert!(tries >= 4, "the takeover was not tried");
    let d = dir.clone();
    let f = fleet.node(ids[follower], move |c| c.trace_dir = Some(d)).await;
    eventually("the takeover recovers", Duration::from_secs(30), async || get(other, "/counter/resumed").await.0 == 200).await;
    assert_eq!(post(other, "/counter/resumed/inc").await.1, "3");
    other.node.shutdown().await;
    f.node.shutdown().await;
    let checked = conform_traces(&es, &dir);
    assert!(checked >= 2, "only {checked} traces written");
    let resumes = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| std::fs::read_to_string(e.unwrap().path()).ok())
        .map(|t| t.matches("\"action\":\"Resume\"").count())
        .sum::<usize>();
    assert!(resumes > 0, "no Resume step was traced");
}

/// Check every trace in `dir` against its spec with `everystate conform`;
/// returns how many were checked.
fn conform_traces(es: &std::path::Path, dir: &std::path::Path) -> usize {
    let mut checked = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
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
    checked
}

fn which(bin: &str) -> Result<std::path::PathBuf, ()> {
    std::env::var_os("PATH")
        .and_then(|p| std::env::split_paths(&p).map(|d| d.join(bin)).find(|f| f.is_file()))
        .ok_or(())
}

/// Unowned cells activate where placement puts them, not wherever the
/// request entered: requests through one node spread cells over both.
#[tokio::test(flavor = "multi_thread")]
async fn placement_spreads_unowned_cells() {
    let fleet = Fleet::new(&[]).await;
    // Placement only: rebalancing would release idle cells while the 30
    // requests run (on a loaded machine they take long enough for the first
    // cells to count as idle), and a released cell is resident nowhere.
    let a = fleet.node("a", |c| c.rebalance = false).await;
    let b = fleet.node("b", |c| c.rebalance = false).await;
    // Both nodes see each other's leases.
    tokio::time::sleep(Duration::from_millis(500)).await;
    for i in 0..30 {
        assert_eq!(post(&a, &format!("/counter/p{i}/inc")).await.1, "1");
    }
    // Count by ownership record, which is what placement decided.
    let (mut on_a, mut on_b) = (0, 0);
    for i in 0..30 {
        match fleet.owner(&Scope::actor("Counter", &format!("p{i}"))).await.map(|o| o.node) {
            Some(n) if n == "a" => on_a += 1,
            Some(n) if n == "b" => on_b += 1,
            _ => {}
        }
    }
    assert!(on_a >= 5 && on_b >= 5, "unbalanced placement: a={on_a} b={on_b}");
    for i in 0..30 {
        assert_eq!(value(&get(&b, &format!("/counter/p{i}")).await.1), 1);
    }
}

/// A node over its resident limit releases its least recently used cells;
/// their state comes back on the next request.
#[tokio::test(flavor = "multi_thread")]
async fn shedding_keeps_a_node_within_its_resident_limit() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet
        .node("a", |c| {
            c.max_resident = 3;
            c.followers = 0;
        })
        .await;
    for i in 0..10 {
        assert_eq!(post(&a, &format!("/counter/s{i}/inc")).await.1, "1");
    }
    eventually("resident within the limit", Duration::from_secs(10), async || a.node.resident().len() <= 3).await;
    for i in 0..10 {
        assert_eq!(post(&a, &format!("/counter/s{i}/inc")).await.1, "2");
    }
}

/// A node holding more than its share hands idle cells back; the next
/// requests activate some of them on the less loaded node.
#[tokio::test(flavor = "multi_thread")]
async fn rebalancing_moves_idle_cells_to_a_less_loaded_node() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet.node("a", |_| {}).await;
    for i in 0..16 {
        assert_eq!(post(&a, &format!("/counter/r{i}/inc")).await.1, "1");
    }
    assert_eq!(a.node.resident().len(), 16);
    let b = fleet.node("b", |_| {}).await;
    eventually("a hands cells back", Duration::from_secs(15), async || a.node.resident().len() < 16).await;
    for i in 0..16 {
        assert_eq!(post(&a, &format!("/counter/r{i}/inc")).await.1, "2");
    }
    assert!(!b.node.resident().is_empty(), "b took over some cells");
}

/// When a follower dies, writes fall back to the bucket proof, and the
/// owner names a live replacement (after proving every frame in the bucket).
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_follower_is_replaced() {
    let fleet = Fleet::new(&[]).await;
    let nodes = [
        fleet.node("a", |_| {}).await,
        fleet.node("b", |_| {}).await,
        fleet.node("c", |_| {}).await,
    ];
    tokio::time::sleep(Duration::from_millis(500)).await;
    let scope = Scope::actor("Counter", "f");
    assert_eq!(post(&nodes[0], "/counter/f/inc").await.1, "1");
    let rec = fleet.owner(&scope).await.unwrap();
    let dead = rec.fol[0].clone();
    let by_name = |n: &str| nodes.iter().find(|r| r.node.cfg.node_id == n).unwrap();
    by_name(&dead).node.fence("test: the follower dies");
    let owner = by_name(&rec.node);
    let mut n = 1;
    eventually("a live follower replaces the dead one", Duration::from_secs(30), async || {
        n += 1;
        assert_eq!(post(owner, "/counter/f/inc").await.1, n.to_string());
        let now = fleet.owner(&scope).await.unwrap();
        !now.fol.is_empty() && !now.fol.contains(&dead)
    })
    .await;
    let rec = fleet.owner(&scope).await.unwrap();
    assert_eq!(rec.node, owner.node.cfg.node_id);
    assert_eq!(value(&get(owner, "/counter/f").await.1), n);
}
