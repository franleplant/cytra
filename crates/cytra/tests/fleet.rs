//! End-to-end tests: an in-process local-s3, the counter example built as a
//! real wasm component, and one or more cytra nodes. Everything is local.

mod common;

use common::{eventually, get, post, req, Fleet};
use cytra::config::AppConfig;
use cytra::types::{OwnRecord, Scope};
use std::time::{Duration, Instant};

fn counter_wasm() -> Vec<u8> {
    common::example_wasm("counter")
}

async fn value(n: &cytra::Running, name: &str) -> i64 {
    let (s, body) = get(n, &format!("/counter/{name}")).await;
    assert_eq!(s, 200, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    v["value"].as_i64().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn single_node_platform_surface() {
    let fleet = Fleet::new(&[]).await;
    let n = fleet.node("a", |_| {}).await;

    assert_eq!(get(&n, "/hello").await, (200, "hello from tests".into()));
    assert_eq!(post(&n, "/counter/x/inc").await.1, "1");
    assert_eq!(post(&n, "/counter/x/inc").await.1, "2");
    assert_eq!(post(&n, "/counter/y/inc").await.1, "1");

    // A failed event rolls back its writes.
    let (s, body) = post(&n, "/counter/x/fail").await;
    assert_eq!((s, body.as_str()), (500, "deliberate failure"));
    assert_eq!(value(&n, "x").await, 2);

    // Actor-to-actor RPC from the worker.
    assert_eq!(get(&n, "/total/x,y").await.1, "3");

    // KV namespace (itself a replicated cell).
    assert_eq!(req("PUT", &n, "/kv/k1", "v1").await.0, 204);
    assert_eq!(get(&n, "/kv/k1").await, (200, "v1".into()));
    assert_eq!(get(&n, "/kv/missing").await.0, 404);

    // R2 binding.
    assert_eq!(req("PUT", &n, "/files/docs/a.txt", "hello r2").await.0, 204);
    assert_eq!(get(&n, "/files/docs/a.txt").await, (200, "hello r2".into()));
    assert_eq!(get(&n, "/files/_list").await.1, "docs/a.txt");
    assert_eq!(req("DELETE", &n, "/files/docs/a.txt", "").await.0, 204);
    assert_eq!(get(&n, "/files/docs/a.txt").await.0, 404);

    // A re-entrant self-call runs inside the waiting event and sees the
    // write made before the outbound call (it committed at that point).
    let before = value(&n, "x").await;
    let (s, body) = get(&n, "/selfcall/x").await;
    assert_eq!(s, 200, "{body}");
    assert_eq!(body.trim(), (before + 1).to_string(), "{body}");
    // Nested re-entrancy within the depth limit works; deeper is refused.
    let (s, body) = get(&n, "/recurse/x/3").await;
    assert_eq!((s, body.trim()), (200, (before + 1).to_string().as_str()));
    let (s, body) = get(&n, "/recurse/x/9").await;
    assert_eq!(s, 409, "{body}");
    assert!(body.contains("nested more than"), "{body}");

    // Alarms.
    let before = value(&n, "x").await;
    assert_eq!(post(&n, "/counter/x/alarm?in=200").await.1, "scheduled");
    eventually("alarm adds 100", Duration::from_secs(10), async || value(&n, "x").await == before + 100).await;
    // The hint is gone once the alarm ran.
    eventually("wake hint removed", Duration::from_secs(5), async || {
        fleet.bucket.list("wake/").await.unwrap().is_empty()
    })
    .await;
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_nodes_one_owner_and_serialized_events() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;

    // 40 concurrent increments, alternating ingress nodes.
    let mut tasks = Vec::new();
    for i in 0..40 {
        let addr = if i % 2 == 0 { a.public_addr } else { b.public_addr };
        tasks.push(tokio::spawn(async move {
            reqwest::Client::new()
                .post(format!("http://{addr}/counter/shared/inc"))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }));
    }
    for t in tasks {
        assert_eq!(t.await.unwrap(), 200);
    }
    assert_eq!(value(&a, "shared").await, 40);
    assert_eq!(value(&b, "shared").await, 40);

    // Re-entrancy across nodes: X lives on a, Y on b; X calls Y and Y calls
    // back into X while X's event waits (through the peer hop both ways).
    assert_eq!(post(&a, "/counter/px/inc").await.1, "1");
    assert_eq!(post(&b, "/counter/py/inc").await.1, "1");
    let (s, body) = get(&a, "/pingpong/px/py").await;
    assert_eq!((s, body.trim()), (200, "2"), "{body}");
    assert_eq!(value(&b, "px").await, 2);

    // Exactly one node holds the cell, and the record names it.
    let scope = Scope::actor("Counter", "shared");
    let on_a = a.node.resident().contains(&scope);
    let on_b = b.node.resident().contains(&scope);
    assert!(on_a ^ on_b, "resident on a={on_a} b={on_b}");
    let rec = fleet.owner(&scope).await.unwrap();
    assert_eq!(rec.node, if on_a { "a" } else { "b" });
    a.node.shutdown().await;
    b.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failover_keeps_acknowledged_writes() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    for i in 1..=5 {
        assert_eq!(post(&a, "/counter/f/inc").await.1, i.to_string());
    }
    let scope = Scope::actor("Counter", "f");
    assert!(a.node.resident().contains(&scope));
    let before = fleet.owner(&scope).await.unwrap();

    // Node a dies: no release, no lease renewal (a crash, as seen by peers).
    a.node.fence("test crash");

    // b waits out a's lease, takes over at the next epoch, restores from the
    // bucket, and every acknowledged write is there.
    let started = Instant::now();
    assert_eq!(post(&b, "/counter/f/inc").await.1, "6");
    assert!(started.elapsed() < Duration::from_secs(15));
    let after = fleet.owner(&scope).await.unwrap();
    assert_eq!(after.node, "b");
    assert!(after.epoch > before.epoch);
    assert_eq!(value(&b, "f").await, 6);
    b.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_eviction_releases_and_restores() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet.node("a", |c| c.idle_evict = Duration::from_millis(300)).await;
    for _ in 0..3 {
        post(&a, "/counter/e/inc").await;
    }
    let scope = Scope::actor("Counter", "e");
    eventually("eviction", Duration::from_secs(5), async || a.node.resident().is_empty()).await;
    eventually("release", Duration::from_secs(5), async || {
        fleet.owner(&scope).await.map(|r| r.node.is_empty()) == Some(true)
    })
    .await;
    // Re-activation restores from the bucket; in-memory state starts over.
    let (_, body) = get(&a, "/counter/e").await;
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["value"], 3);
    assert_eq!(v["history"], 3);
    assert_eq!(v["hits_since_wake"], 1);
    a.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fenced_owner_never_acknowledges() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet.node("a", |_| {}).await;
    assert_eq!(post(&a, "/counter/z/inc").await.1, "1");
    let scope = Scope::actor("Counter", "z");
    let key = format!("cells/{}/own.json", scope.key());

    // Another owner takes the record (what a partitioned node would see).
    let (rec, etag) = fleet.bucket.get_json::<OwnRecord>(&key).await.unwrap().unwrap();
    let stolen = OwnRecord {
        node: "ghost".into(),
        session: "s".into(),
        epoch: rec.epoch + 1,
        ..Default::default()
    };
    fleet.bucket.update_json(&key, &etag, &stolen).await.unwrap();

    // a commits locally and replicates into its superseded epoch prefix, but
    // must not acknowledge the write.
    let (s, body) = post(&a, "/counter/z/inc").await;
    assert_eq!(s, 503, "{body}");
    assert!(body.contains("not acknowledged"), "{body}");
    assert!(!a.node.resident().contains(&scope), "a fenced cell stops");
    a.node.shutdown().await;
}

/// A due wake hint the cell never published (a deposed owner's late write,
/// a migrated old-format hint) is deleted when it fires: the alarm event
/// finds no alarm due and reconciles the hints from a fresh listing, not
/// from the hints the cell remembers publishing.
#[tokio::test(flavor = "multi_thread")]
async fn a_stray_wake_hint_is_deleted_when_it_fires() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet.node("a", |_| {}).await;
    let scope = Scope::actor("Counter", "stray");
    assert_eq!(post(&a, "/counter/stray/inc").await.1, "1");
    let prefix = format!("wake/{}/", cytra::types::enc(&scope.key()));
    // The cell is resident with no alarm; a hint appears behind its back.
    let stray = format!("{prefix}{}", cytra::types::now_ms() - 1_000);
    fleet.bucket.put(&stray, "9").await.unwrap();
    eventually("the stray hint is gone", Duration::from_secs(10), async || {
        !fleet.wake_hints().await.iter().any(|h| h.starts_with(&prefix))
    })
    .await;
    // The cell still works, and nothing was re-published for it.
    assert_eq!(post(&a, "/counter/stray/inc").await.1, "2");
    assert!(!fleet.wake_hints().await.iter().any(|h| h.starts_with(&prefix)));
    a.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cron_runs_once_per_occurrence_across_the_fleet() {
    let fleet = Fleet::new(&["* * * * * *"]).await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    let v0 = value(&a, "cron").await;
    let start = Instant::now();
    tokio::time::sleep(Duration::from_millis(3500)).await;
    let v = value(&b, "cron").await - v0;
    let elapsed = start.elapsed().as_secs_f64();
    // Two nodes check every second; claims keep it to one run per second.
    assert!(v >= 2, "cron ran {v} times");
    assert!((v as f64) <= elapsed + 1.0, "cron ran {v} times in {elapsed:.1}s: duplicates");
    a.node.shutdown().await;
    b.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn redeploy_keeps_state() {
    let fleet = Fleet::new(&[]).await;
    let a = fleet.node("a", |_| {}).await;
    post(&a, "/counter/r/inc").await;
    let mut cfg: AppConfig = serde_json::from_value(serde_json::json!({
        "name": "counter",
        "vars": { "GREETING_TARGET": "v2" },
    }))
    .unwrap();
    cfg.kv_namespaces = vec![];
    cytra::deploy::publish(&fleet.bucket, &fleet.engine, cfg, &counter_wasm())
        .await
        .unwrap();
    eventually("v2 loaded", Duration::from_secs(5), async || get(&a, "/hello").await.1 == "hello from v2").await;
    assert_eq!(post(&a, "/counter/r/inc").await.1, "2");
    a.node.shutdown().await;
}
