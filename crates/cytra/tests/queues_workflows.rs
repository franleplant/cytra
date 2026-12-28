//! End-to-end tests of Queues and Workflows with the
//! `examples/queues-workflows` component on in-process fleets.
//!
//! The consumer records every delivery in the `Sink` actor and settles by
//! body prefix (`retry...`, `throw...`, `slow...`); workflow steps count
//! their side effects in the same actor (see the example's source).

mod common;

use common::{eventually, get, post, req, Fleet};
use cytra::types::{enc, Event, QueueOp, Reply, Scope};
use cytra::Running;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn app_wasm() -> Vec<u8> {
    common::example_wasm("queues-workflows")
}

async fn qw_fleet() -> Fleet {
    let config: Value =
        serde_json::from_str(include_str!("../../../examples/queues-workflows/cytra.json")).unwrap();
    Fleet::with_wasm(&app_wasm(), config).await
}

async fn sink(n: &Running) -> Value {
    // After an owner crash, the first reads may time out while the Sink
    // actor waits out the dead owner's lease (longer than the event timeout
    // some tests set); retry until the takeover completes.
    let mut last = String::new();
    for _ in 0..30 {
        let (s, body) = get(n, "/sink").await;
        if s == 200 {
            return serde_json::from_str(&body).unwrap();
        }
        last = body;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    panic!("/sink never answered: {last}");
}

/// Deliveries recorded for `queue`, in order.
async fn deliveries(n: &Running, queue: &str) -> Vec<Value> {
    sink(n).await["deliveries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|d| d["queue"] == queue)
        .cloned()
        .collect()
}

/// Delivery attempts recorded for each body in `queue`.
async fn attempts_by_body(n: &Running, queue: &str) -> HashMap<String, Vec<i64>> {
    let mut out: HashMap<String, Vec<i64>> = HashMap::new();
    for d in deliveries(n, queue).await {
        out.entry(d["body"].as_str().unwrap().to_string())
            .or_default()
            .push(d["attempts"].as_i64().unwrap());
    }
    out
}

async fn counter(n: &Running, key: &str) -> i64 {
    sink(n).await["counters"][key].as_i64().unwrap_or(0)
}

async fn queue_stats(n: &Running, queue: &str) -> Value {
    let reply = n
        .node
        .dispatch(Scope::Queue { name: queue.into() }, Event::Queue { op: QueueOp::Stats }, vec![])
        .await
        .unwrap();
    let Reply::Bytes { data } = reply else { panic!("unexpected reply {reply:?}") };
    serde_json::from_slice(&data).unwrap()
}

async fn wf_status(n: &Running, id: &str) -> Value {
    let (s, body) = get(n, &format!("/wf/SIGNUP/{id}")).await;
    assert_eq!(s, 200, "{body}");
    serde_json::from_str(&body).unwrap()
}

async fn wf_create(n: &Running, id: &str, params: Value) {
    let (s, body) = req("POST", n, &format!("/wf/SIGNUP?id={id}"), &params.to_string()).await;
    assert_eq!((s, body.as_str()), (200, id));
}

fn has_wake_hint(hints: &[String], scope: &Scope) -> bool {
    let prefix = format!("wake/{}/", enc(&scope.key()));
    hints.iter().any(|h| h.starts_with(&prefix))
}

// ---------------------------------------------------------------------------
// Queues
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn queue_send_consume_and_delayed_delivery() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;

    // send() returns once the message is durable; the consumer gets it once.
    assert_eq!(req("POST", &n, "/send/JOBS", "hello").await, (202, "queued".into()));
    eventually("hello delivered", Duration::from_secs(10), async || {
        attempts_by_body(&n, "jobs").await.get("hello") == Some(&vec![1])
    })
    .await;

    // A delayed message is not delivered before its delay.
    assert_eq!(req("POST", &n, "/send/JOBS?delay=2", "later").await.0, 202);
    eventually("delayed message delivered", Duration::from_secs(10), async || {
        attempts_by_body(&n, "jobs").await.contains_key("later")
    })
    .await;
    let d = deliveries(&n, "jobs").await.into_iter().find(|d| d["body"] == "later").unwrap();
    let waited = d["at"].as_i64().unwrap() - d["timestamp"].as_i64().unwrap();
    assert!(waited >= 2000, "delivered {waited} ms after send");

    // Acknowledged messages are gone, and so is the queue's wake hint.
    eventually("queue drained", Duration::from_secs(5), async || {
        queue_stats(&n, "jobs").await["messages"] == 0
    })
    .await;
    eventually("no wake hint left", Duration::from_secs(5), async || {
        !has_wake_hint(&fleet.wake_hints().await, &Scope::Queue { name: "jobs".into() })
    })
    .await;
    assert_eq!(attempts_by_body(&n, "jobs").await.get("hello"), Some(&vec![1]));
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_batches_up_to_max_batch_size() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;

    // `batched`: max_batch_size 5, max_batch_timeout 2 s. Twelve messages in
    // one durable send become two full batches at once and a partial batch
    // after the timeout.
    let bodies: Vec<String> = (0..12).map(|i| format!("m{i}")).collect();
    let started = Instant::now();
    let (s, body) = req("POST", &n, "/send-batch/BATCH", &serde_json::to_string(&bodies).unwrap()).await;
    assert_eq!(s, 202, "{body}");
    eventually("12 deliveries", Duration::from_secs(15), async || {
        deliveries(&n, "batched").await.len() >= 12
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let ds = deliveries(&n, "batched").await;
    assert_eq!(ds.len(), 12, "each message delivered once: {ds:?}");
    let mut sizes: HashMap<i64, usize> = HashMap::new();
    for d in &ds {
        *sizes.entry(d["batch_size"].as_i64().unwrap()).or_default() += 1;
    }
    assert_eq!(sizes.get(&5), Some(&10), "batch sizes: {sizes:?}");
    assert_eq!(sizes.get(&2), Some(&2), "batch sizes: {sizes:?}");
    // The partial batch waited for max_batch_timeout.
    assert!(started.elapsed() >= Duration::from_secs(2));
    let mut seen: Vec<&str> = ds.iter().map(|d| d["body"].as_str().unwrap()).collect();
    seen.sort();
    let mut want: Vec<&str> = bodies.iter().map(String::as_str).collect();
    want.sort();
    assert_eq!(seen, want);
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_retries_then_dead_letters() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;

    // `jobs`: max_retries 2, so three deliveries, then the dead-letter queue.
    // `retry-me` is retried explicitly; `throw-it` is left unsettled by a
    // handler that fails, which retries it; `fine` is acknowledged in the
    // same failing batch and must not come back.
    let bodies = serde_json::json!(["retry-me", "throw-it", "fine"]);
    assert_eq!(req("POST", &n, "/send-batch/JOBS", &bodies.to_string()).await.0, 202);
    eventually("both dead-lettered", Duration::from_secs(30), async || {
        deliveries(&n, "jobs-dlq").await.len() >= 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let jobs = attempts_by_body(&n, "jobs").await;
    assert_eq!(jobs.get("retry-me"), Some(&vec![1, 2, 3]), "{jobs:?}");
    assert_eq!(jobs.get("throw-it"), Some(&vec![1, 2, 3]), "{jobs:?}");
    assert_eq!(jobs.get("fine"), Some(&vec![1]), "{jobs:?}");
    let dlq = attempts_by_body(&n, "jobs-dlq").await;
    assert_eq!(dlq.get("retry-me"), Some(&vec![1]), "{dlq:?}");
    assert_eq!(dlq.get("throw-it"), Some(&vec![1]), "{dlq:?}");
    eventually("both queues drained", Duration::from_secs(5), async || {
        queue_stats(&n, "jobs").await["messages"] == 0 && queue_stats(&n, "jobs-dlq").await["messages"] == 0
    })
    .await;
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_max_concurrency_bounds_batches_in_flight() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;

    // `serial` (max_concurrency 1) and `pair` (2) take one message per
    // batch; a `hold` batch runs for 600 ms inside the Sink's in-flight
    // gauge. Six messages each, sent at once, are all due immediately.
    let bodies: Vec<String> = (0..6).map(|i| format!("hold-{i}")).collect();
    let started = Instant::now();
    for (binding, n) in [("SERIAL", &a), ("PAIR", &b)] {
        let (s, body) = req("POST", n, &format!("/send-batch/{binding}"), &serde_json::to_string(&bodies).unwrap()).await;
        assert_eq!(s, 202, "{body}");
    }
    eventually("both queues delivered", Duration::from_secs(30), async || {
        deliveries(&a, "serial").await.len() >= 6 && deliveries(&a, "pair").await.len() >= 6
    })
    .await;
    for queue in ["serial", "pair"] {
        // Asked through b: dispatch routes to whichever node owns the queue.
        eventually(&format!("{queue} drained"), Duration::from_secs(10), async || {
            queue_stats(&b, queue).await["messages"] == 0
        })
        .await;
    }
    let s = sink(&a).await;
    let counters = &s["counters"];
    assert_eq!(counters["serial:in-flight"], 0, "{counters}");
    assert_eq!(counters["pair:in-flight"], 0, "{counters}");
    assert_eq!(counters["serial:peak"], 1, "serial ran batches concurrently: {counters}");
    assert_eq!(counters["pair:peak"], 2, "pair: {counters}");
    // Serial delivery: six 600 ms batches one after the other.
    assert!(started.elapsed() >= Duration::from_millis(3600), "{:?}", started.elapsed());
    for queue in ["serial", "pair"] {
        let mut seen: Vec<String> =
            deliveries(&a, queue).await.iter().map(|d| d["body"].as_str().unwrap().to_string()).collect();
        seen.sort();
        assert_eq!(seen, bodies, "{queue}: each message delivered once");
    }
    a.node.shutdown().await;
    b.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_redelivers_after_the_owner_crashes() {
    let fleet = qw_fleet().await;
    // A short event timeout keeps the lease (timeout + 2 s) short.
    let fast = |c: &mut cytra::NodeConfig| c.limits.event_timeout = Duration::from_secs(3);
    let a = fleet.node("a", fast).await;
    let b = fleet.node("b", fast).await;

    // The node running the slow handler (the queue's owner, or the peer
    // it handed the batch to) crashes while it runs, so the batch is never
    // settled.
    assert_eq!(req("POST", &a, "/send/JOBS", "slow-crash").await.0, 202);
    let queue = Scope::Queue { name: "jobs".into() };
    let mut runner_id = String::new();
    eventually("first delivery started", Duration::from_secs(10), async || {
        match deliveries(&a, "jobs").await.iter().find(|d| d["body"] == "slow-crash") {
            Some(d) => {
                runner_id = d["node"].as_str().unwrap().to_string();
                true
            }
            None => false,
        }
    })
    .await;
    let (runner, other) = if runner_id == "a" { (&a, &b) } else { (&b, &a) };
    let owner_id = fleet.owner(&queue).await.unwrap().node;
    runner.node.fence("test crash");

    // The survivor (taking the queue over first if the dead node owned it)
    // redelivers the message when its lease runs out, with the attempt
    // counted, and runs it itself: the dead node is out of the fleet.
    eventually("redelivered by the survivor", Duration::from_secs(40), async || {
        attempts_by_body(other, "jobs").await.get("slow-crash") == Some(&vec![1, 2])
    })
    .await;
    let redelivery = deliveries(other, "jobs").await.into_iter().filter(|d| d["body"] == "slow-crash").last().unwrap();
    assert_ne!(redelivery["node"].as_str(), Some(runner_id.as_str()));
    if owner_id == runner_id {
        assert_ne!(fleet.owner(&queue).await.unwrap().node, owner_id);
    }
    eventually("settled on the survivor", Duration::from_secs(10), async || {
        queue_stats(other, "jobs").await["messages"] == 0
    })
    .await;
    other.node.shutdown().await;
}

/// One queue's batches run on every live node, not only on the queue's
/// owner, each message once.
#[tokio::test(flavor = "multi_thread")]
async fn queue_batches_spread_over_the_fleet() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    let c = fleet.node("c", |_| {}).await;
    // Every node sees the other two before the first batch is leased.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // `spread`: one message per batch, six batches at once; a `hold` batch
    // takes 600 ms, so the queue's owner hands batches to idle peers.
    let bodies: Vec<String> = (0..18).map(|i| format!("hold-{i}")).collect();
    let (s, body) = req("POST", &b, "/send-batch/SPREAD", &serde_json::to_string(&bodies).unwrap()).await;
    assert_eq!(s, 202, "{body}");
    eventually("every message delivered", Duration::from_secs(30), async || {
        deliveries(&a, "spread").await.len() >= bodies.len()
    })
    .await;
    eventually("spread drained", Duration::from_secs(10), async || {
        queue_stats(&c, "spread").await["messages"] == 0
    })
    .await;
    let seen = deliveries(&a, "spread").await;
    let mut got: Vec<String> = seen.iter().map(|d| d["body"].as_str().unwrap().to_string()).collect();
    got.sort();
    let mut want = bodies.clone();
    want.sort();
    assert_eq!(got, want, "each message delivered once");
    let mut per_node: HashMap<String, usize> = HashMap::new();
    for d in &seen {
        *per_node.entry(d["node"].as_str().unwrap().to_string()).or_default() += 1;
    }
    assert_eq!(per_node.len(), 3, "batches ran on {per_node:?}");
    let counters = &sink(&a).await["counters"];
    assert_eq!(counters["spread:in-flight"], 0, "{counters}");
    assert!(counters["spread:peak"].as_i64().unwrap() <= 6, "max_concurrency held across nodes: {counters}");
    for n in [&a, &b, &c] {
        eventually("hand-overs counted down", Duration::from_secs(5), async || {
            n.node.deliveries_running().is_empty()
        })
        .await;
    }
    for n in [a, b, c] {
        n.node.shutdown().await;
    }
}

fn send_op(body: &str) -> Event {
    let messages = vec![cytra::types::QueueSend { body: body.as_bytes().to_vec(), content_type: "text".into(), delay_seconds: 0 }];
    Event::Queue { op: QueueOp::Send { messages } }
}

fn jobs() -> Scope {
    Scope::Queue { name: "jobs".into() }
}

fn grouped(nodes: &[&Running]) -> (u64, u64) {
    let sum = |f: fn(&cytra::node::GroupCommitStats) -> u64| nodes.iter().map(|n| f(&n.node.group_commit)).sum();
    (sum(|g| g.grouped_sends.load(Ordering::Relaxed)), sum(|g| g.held.load(Ordering::Relaxed)))
}

/// Sends that wait behind one another in the queue cell commit as one
/// transaction and one proof: every one is acknowledged, stored once and
/// delivered once, from the owner and from another node alike.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_queue_sends_group_commit() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    // The queue cell is not active yet: the burst waits for its activation
    // and is committed in a few transactions.
    let mut tasks = Vec::new();
    for i in 0..120 {
        let node = if i % 2 == 0 { a.node.clone() } else { b.node.clone() };
        tasks.push(tokio::spawn(async move { node.dispatch(jobs(), send_op(&format!("burst-{i}")), vec![]).await }));
    }
    for t in tasks {
        let r = t.await.unwrap();
        assert!(matches!(r, Ok(Reply::Unit)), "send not acknowledged: {r:?}");
    }
    let (grouped_sends, _) = grouped(&[&a, &b]);
    assert!(grouped_sends > 1, "no sends shared a transaction");
    eventually("120 deliveries", Duration::from_secs(20), async || {
        attempts_by_body(&a, "jobs").await.keys().filter(|k| k.starts_with("burst-")).count() == 120
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let by_body = attempts_by_body(&a, "jobs").await;
    for i in 0..120 {
        assert_eq!(by_body.get(&format!("burst-{i}")), Some(&vec![1]), "burst-{i} delivered once");
    }
    a.node.shutdown().await;
    b.node.shutdown().await;
}

/// Other queue events interleaved with sends ([Send, Stats/Alarm, Send...]):
/// the first non-send ends a batch, is held, and is served right after it;
/// every event is answered and every send delivered once.
#[tokio::test(flavor = "multi_thread")]
async fn queue_events_between_sends_are_held_and_served() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", |_| {}).await;
    let mut tasks = Vec::new();
    for i in 0..150 {
        let node = a.node.clone();
        tasks.push(tokio::spawn(async move {
            let ev = match i % 5 {
                1 => Event::Queue { op: QueueOp::Stats },
                3 => Event::Alarm,
                _ => send_op(&format!("mixed-{i}")),
            };
            (i, node.dispatch(jobs(), ev, vec![]).await)
        }));
    }
    let mut sent = Vec::new();
    for t in tasks {
        let (i, r) = t.await.unwrap();
        match i % 5 {
            1 => assert!(matches!(r, Ok(Reply::Bytes { .. })), "stats {i}: {r:?}"),
            3 => assert!(matches!(r, Ok(Reply::Unit)), "alarm {i}: {r:?}"),
            _ => {
                assert!(matches!(r, Ok(Reply::Unit)), "send {i} not acknowledged: {r:?}");
                sent.push(format!("mixed-{i}"));
            }
        }
    }
    let (grouped_sends, held) = grouped(&[&a]);
    assert!(grouped_sends > 1, "no sends shared a transaction");
    assert!(held > 0, "no event was held behind a batch");
    eventually("every send delivered", Duration::from_secs(20), async || {
        let d = attempts_by_body(&a, "jobs").await;
        sent.iter().all(|b| d.contains_key(b))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let by_body = attempts_by_body(&a, "jobs").await;
    for b in &sent {
        assert_eq!(by_body.get(b), Some(&vec![1]), "{b} delivered once");
    }
    a.node.shutdown().await;
}

/// A group commit whose proof fails acknowledges none of its sends, and
/// none of them survives: the next owner restores without them.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_commit_that_cannot_be_proven_acknowledges_nothing() {
    let fleet = qw_fleet().await;
    let outage = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let o2 = outage.clone();
    // One node: no followers, so only the bucket can prove a write.
    let a = fleet.node("a", move |c| c.fail_uploads = Some(o2)).await;
    assert!(matches!(a.node.dispatch(jobs(), send_op("before"), vec![]).await, Ok(Reply::Unit)));

    let (grouped_before, _) = grouped(&[&a]);
    outage.store(true, Ordering::SeqCst);
    // The first send can start a proof alone and fence the cell before the
    // rest join it, so burst until at least one group commit has formed.
    let mut grouped_after = grouped_before;
    for round in 0..10 {
        let mut tasks = Vec::new();
        for i in 0..40 {
            let node = a.node.clone();
            tasks.push(tokio::spawn(async move { node.dispatch(jobs(), send_op(&format!("lost-{round}-{i}")), vec![]).await }));
        }
        for t in tasks {
            let r = t.await.unwrap();
            assert!(!matches!(r, Ok(Reply::Unit)), "a send was acknowledged during the outage: {r:?}");
        }
        grouped_after = grouped(&[&a]).0;
        if grouped_after > grouped_before {
            break;
        }
    }
    assert!(grouped_after > grouped_before, "no group commit formed during the outage");
    outage.store(false, Ordering::SeqCst);

    // The cell fenced itself; the next dispatch restores from the bucket.
    eventually("the queue accepts sends again", Duration::from_secs(20), async || {
        matches!(a.node.dispatch(jobs(), send_op("after"), vec![]).await, Ok(Reply::Unit))
    })
    .await;
    eventually("acknowledged sends delivered", Duration::from_secs(20), async || {
        let d = attempts_by_body(&a, "jobs").await;
        d.contains_key("before") && d.contains_key("after")
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let by_body = attempts_by_body(&a, "jobs").await;
    let lost: Vec<_> = by_body.keys().filter(|k| k.starts_with("lost-")).collect();
    assert!(lost.is_empty(), "unacknowledged sends survived: {lost:?}");
    a.node.shutdown().await;
}

/// A group commit stops at its byte budget: the send that would exceed it
/// is held and starts the next batch, and every send is acknowledged.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_commit_stops_at_its_byte_budget() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", |_| {}).await;
    // No consumer: the messages stay, so the count is exact.
    let scope = Scope::Queue { name: "unconsumed".into() };
    let big = "x".repeat(120_000);
    let mut tasks = Vec::new();
    // 60 x 120 KB = 7.2 MB: more than one 4 MB batch.
    for i in 0..60 {
        let (node, scope, body) = (a.node.clone(), scope.clone(), format!("{i}:{big}"));
        tasks.push(tokio::spawn(async move { node.dispatch(scope, send_op(&body), vec![]).await }));
    }
    for t in tasks {
        let r = t.await.unwrap();
        assert!(matches!(r, Ok(Reply::Unit)), "send not acknowledged: {:?}", r.map(|_| ()));
    }
    let (grouped_sends, held) = grouped(&[&a]);
    assert!(grouped_sends > 1, "no sends shared a transaction");
    assert!(held > 0, "no over-budget send started a new batch");
    assert_eq!(queue_stats(&a, "unconsumed").await["messages"], 60);
    a.node.shutdown().await;
}

/// A dispatch routed by an owner hint (`active_only`) never starts a cell:
/// not one that was never active on the node, and not one it released.
#[tokio::test(flavor = "multi_thread")]
async fn a_hinted_dispatch_never_activates_a_cell() {
    use cytra::types::{PeerDispatch, PeerOutcome};
    let fleet = qw_fleet().await;
    let a = fleet.node("a", |c| c.idle_evict = Duration::from_millis(300)).await;
    let scope = Scope::Queue { name: "hinted".into() };
    let hinted = |scope: &Scope| PeerDispatch {
        scope: scope.clone(),
        event: Event::Queue { op: QueueOp::Stats },
        chain: vec![],
        stream: false,
        active_only: true,
    };
    let (out, _) = a.node.handle_peer(hinted(&scope), None).await;
    assert!(matches!(out, PeerOutcome::NotOwner), "{out:?}");
    assert!(!a.node.resident().contains(&scope), "a hinted dispatch activated the cell");
    assert!(fleet.owner(&scope).await.is_none(), "a hinted dispatch acquired the cell");

    // Active: served.
    assert!(matches!(a.node.dispatch(scope.clone(), send_op("m"), vec![]).await, Ok(Reply::Unit)));
    let (out, _) = a.node.handle_peer(hinted(&scope), None).await;
    assert!(matches!(out, PeerOutcome::Done { .. }), "{out:?}");

    // Released after idling: not started again.
    eventually("the cell is evicted", Duration::from_secs(10), async || !a.node.resident().contains(&scope)).await;
    let (out, _) = a.node.handle_peer(hinted(&scope), None).await;
    assert!(matches!(out, PeerOutcome::NotOwner), "{out:?}");
    assert!(!a.node.resident().contains(&scope), "a hinted dispatch restarted a released cell");
    a.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_never_delivers_twice_across_two_nodes() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;

    // Producers on both nodes; both nodes scan the queue's wake hints.
    let mut tasks = Vec::new();
    for i in 0..30 {
        let addr = if i % 2 == 0 { a.public_addr } else { b.public_addr };
        tasks.push(tokio::spawn(async move {
            let r = reqwest::Client::new()
                .post(format!("http://{addr}/send/JOBS"))
                .body(format!("job-{i}"))
                .send()
                .await
                .unwrap();
            let status = r.status().as_u16();
            (status, r.text().await.unwrap_or_default())
        }));
    }
    for t in tasks {
        let (status, body) = t.await.unwrap();
        assert_eq!(status, 202, "{body}");
    }
    eventually("30 deliveries", Duration::from_secs(20), async || {
        deliveries(&a, "jobs").await.len() >= 30
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let by_body = attempts_by_body(&b, "jobs").await;
    assert_eq!(by_body.len(), 30);
    for (body, attempts) in &by_body {
        assert_eq!(attempts, &vec![1], "{body} delivered {attempts:?}");
    }
    let ids: std::collections::HashSet<String> = deliveries(&a, "jobs")
        .await
        .iter()
        .map(|d| d["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids.len(), 30);
    let queue = Scope::Queue { name: "jobs".into() };
    let (on_a, on_b) = (a.node.resident().contains(&queue), b.node.resident().contains(&queue));
    assert!(on_a ^ on_b, "queue resident on a={on_a} b={on_b}");
    a.node.shutdown().await;
    b.node.shutdown().await;
}

/// A connection's path, when it opened, and when it closed.
type Span = (String, Instant, Option<Instant>);

/// A WebSocket server that records, for each connection, its path and when
/// it opened and closed. A `linger` handler holds one open for as long as
/// it runs, so overlapping spans are overlapping handlers.
#[derive(Clone)]
struct Spans {
    addr: std::net::SocketAddr,
    spans: Arc<Mutex<Vec<Span>>>,
}

impl Spans {
    async fn start() -> Spans {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s = Spans { addr: listener.local_addr().unwrap(), spans: Default::default() };
        let server = s.clone();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let spans = server.spans.clone();
                tokio::spawn(async move {
                    use futures_util::StreamExt;
                    let path = Arc::new(Mutex::new(String::new()));
                    let p = path.clone();
                    let callback = move |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                                         resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                        *p.lock().unwrap() = req.uri().path().to_string();
                        Ok(resp)
                    };
                    let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(tcp, callback).await else { return };
                    let i = {
                        let mut spans = spans.lock().unwrap();
                        spans.push((path.lock().unwrap().clone(), Instant::now(), None));
                        spans.len() - 1
                    };
                    while let Some(Ok(m)) = ws.next().await {
                        if m.is_close() {
                            break;
                        }
                    }
                    spans.lock().unwrap()[i].2 = Some(Instant::now());
                });
            }
        });
        s
    }

    /// Closed spans whose path starts with `prefix`, sorted by opening.
    fn closed(&self, prefix: &str) -> Vec<(String, Instant, Instant)> {
        let mut v: Vec<_> = self
            .spans
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, _, _)| p.starts_with(prefix))
            .filter_map(|(p, open, close)| close.map(|c| (p.clone(), *open, c)))
            .collect();
        v.sort_by_key(|s| s.1);
        v
    }

    fn open(&self) -> usize {
        self.spans.lock().unwrap().iter().filter(|s| s.2.is_none()).count()
    }
}

/// Fail when two spans overlap.
fn assert_serial(what: &str, spans: &[(String, Instant, Instant)]) {
    for w in spans.windows(2) {
        assert!(
            w[1].1 >= w[0].2,
            "{what}: {} opened {:?} before {} closed",
            w[1].0,
            w[0].2 - w[1].1,
            w[0].0
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_lease_is_renewed_while_a_slow_handler_runs() {
    let server = Spans::start().await;
    let fleet = qw_fleet().await;
    // Leases stay hidden for event_timeout + 2 s = 4 s. A `linger` handler
    // waits 6 s on its first attempt inside a host call (a socket read,
    // which the event deadline does not cut short), so it outlives its
    // first lease. A redelivery would dial again with attempt 2.
    let short = |c: &mut cytra::NodeConfig| c.limits.event_timeout = Duration::from_secs(2);
    let a = fleet.node("a", short).await;
    let b = fleet.node("b", short).await;
    let linger = format!("linger 6000 ws://{}", server.addr);

    assert_eq!(req("POST", &a, "/send/JOBS", &linger).await.0, 202);
    // `serial` has max_concurrency 1: its second message must wait for the
    // first batch to settle, not for its first lease to run out.
    let two = serde_json::to_string(&[&linger, &linger]).unwrap();
    assert_eq!(req("POST", &b, "/send-batch/SERIAL", &two).await.0, 202);

    // jobs: attempt 1 lingers, attempt 2 acks. serial: the same for each of
    // its two messages, one batch at a time.
    eventually("every delivery finished", Duration::from_secs(60), async || {
        !server.closed("/jobs/").is_empty() && server.closed("/serial/").len() >= 2 && server.open() == 0
    })
    .await;
    for queue in ["jobs", "serial"] {
        eventually(&format!("{queue} drained"), Duration::from_secs(30), async || {
            queue_stats(&b, queue).await["messages"] == 0
        })
        .await;
    }
    eventually("every socket closed", Duration::from_secs(10), async || server.open() == 0).await;
    // A message is never redelivered while its handler still runs...
    assert_serial("jobs", &server.closed("/jobs/"));
    // ... and max_concurrency 1 holds across lease renewals.
    assert_serial("serial", &server.closed("/serial/"));
    // While a host call may hold a handler past the event deadline, each
    // message is delivered once: the handler outlived its first lease
    // (4 s) and settled under the renewed one. (A host-side deadline on
    // the whole guest call ends the handler at 2 s instead; it is then
    // retried, never concurrently, which the checks above cover.)
    let spans = server.closed("/");
    if spans.iter().any(|(_, open, close)| *close - *open > Duration::from_secs(4)) {
        assert_eq!(spans.len(), 3, "{spans:?}");
    }
    a.node.shutdown().await;
    b.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queue_delivers_messages_sent_before_its_consumer_was_deployed() {
    // Version 1 produces to `jobs` but nobody consumes it.
    let full: Value = serde_json::from_str(include_str!("../../../examples/queues-workflows/cytra.json")).unwrap();
    let mut producer_only = full.clone();
    producer_only["queues"]["consumers"]
        .as_array_mut()
        .unwrap()
        .retain(|c| c["queue"] != "jobs");
    let fleet = Fleet::with_wasm(&app_wasm(), producer_only).await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;

    for body in ["early-1", "early-2"] {
        assert_eq!(req("POST", &a, "/send/JOBS", body).await.0, 202);
    }
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(deliveries(&a, "jobs").await.is_empty(), "delivered with no consumer");
    assert_eq!(queue_stats(&b, "jobs").await["messages"], 2);

    // Version 2 adds the consumer: the waiting messages are delivered
    // (they were stranded: the queue had cleared its alarm and nothing set
    // it again).
    let config: cytra::config::AppConfig = serde_json::from_value(full).unwrap();
    let v = cytra::deploy::publish(&fleet.bucket, &fleet.engine, config, &app_wasm()).await.unwrap().version;
    fleet.wait_version(&a, v).await;
    fleet.wait_version(&b, v).await;
    eventually("early messages delivered", Duration::from_secs(15), async || {
        let by_body = attempts_by_body(&a, "jobs").await;
        by_body.get("early-1") == Some(&vec![1]) && by_body.get("early-2") == Some(&vec![1])
    })
    .await;
    eventually("queue drained", Duration::from_secs(10), async || {
        queue_stats(&b, "jobs").await["messages"] == 0
    })
    .await;
    a.node.shutdown().await;
    b.node.shutdown().await;
}

// ---------------------------------------------------------------------------
// Workflows
// ---------------------------------------------------------------------------

/// `Workflow::find` answers None for an instance that does not exist (an
/// unknown id, an invalid one) and a handle for one that does: absence is
/// an answer, not an error to recognize by its text.
#[tokio::test(flavor = "multi_thread")]
async fn workflow_find_tells_absence_from_failure() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;
    assert_eq!(get(&n, "/wf-find/SIGNUP/nobody").await, (200, "none".to_string()));
    assert_eq!(get(&n, "/wf-find/SIGNUP/not%20an%20id").await, (200, "none".to_string()));
    wf_create(&n, "found", serde_json::json!({ "name": "fay" })).await;
    eventually("found", Duration::from_secs(10), async || {
        let (s, body) = get(&n, "/wf-find/SIGNUP/found").await;
        s == 200 && body != "none"
    })
    .await;
    // The old call still errors for absence.
    assert_eq!(get(&n, "/wf/SIGNUP/nobody").await.0, 404);
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_runs_steps_and_sleeps_via_alarm() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;
    let started = Instant::now();
    wf_create(&n, "w1", serde_json::json!({ "name": "ann", "sleep_ms": 4000 })).await;

    // While it sleeps the instance is waiting, with a wake hint armed.
    let scope = Scope::Workflow { name: "signup".into(), id: "w1".into() };
    eventually("sleeping", Duration::from_secs(10), async || wf_status(&n, "w1").await["status"] == "waiting").await;
    assert!(has_wake_hint(&fleet.wake_hints().await, &scope));
    assert_eq!(counter(&n, "w1:create-user").await, 1);
    assert_eq!(counter(&n, "w1:send-email").await, 0);

    eventually("complete", Duration::from_secs(15), async || wf_status(&n, "w1").await["status"] == "complete").await;
    assert!(started.elapsed() >= Duration::from_millis(4000));
    let s = wf_status(&n, "w1").await;
    assert_eq!(s["output"], serde_json::json!({ "user": "user-ann", "flaky_attempts": 1 }));
    // Every step ran once although `run` was replayed for each of them.
    for step in ["create-user", "flaky", "send-email"] {
        assert_eq!(counter(&n, &format!("w1:{step}")).await, 1, "{step}");
    }
    eventually("no wake hint left", Duration::from_secs(5), async || {
        !has_wake_hint(&fleet.wake_hints().await, &scope)
    })
    .await;

    // Ids are unique; unknown ids are not found (and create no cell).
    let (s, body) = req("POST", &n, "/wf/SIGNUP?id=w1", "{}").await;
    assert_eq!(s, 409, "{body}");
    assert!(body.contains("already exists"), "{body}");
    assert_eq!(get(&n, "/wf/SIGNUP/nope").await.0, 404);
    let ghost = Scope::Workflow { name: "signup".into(), id: "nope".into() };
    assert!(fleet.owner(&ghost).await.is_none());

    // A generated id works too.
    let (s, id) = req("POST", &n, "/wf/SIGNUP", "{}").await;
    assert_eq!(s, 200);
    eventually("generated id completes", Duration::from_secs(15), async || {
        wf_status(&n, &id).await["status"] == "complete"
    })
    .await;
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_step_retries_then_errors() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;
    // Fails once, 3 retries allowed: succeeds on the second attempt.
    wf_create(&n, "ok", serde_json::json!({ "fail_times": 1, "retries": 3 })).await;
    // Always fails, 2 retries allowed: errored after three attempts.
    wf_create(&n, "bad", serde_json::json!({ "fail_times": 100, "retries": 2 })).await;

    eventually("ok completes", Duration::from_secs(15), async || wf_status(&n, "ok").await["status"] == "complete").await;
    assert_eq!(wf_status(&n, "ok").await["output"]["flaky_attempts"], 2);
    assert_eq!(counter(&n, "ok:flaky").await, 2);
    assert_eq!(counter(&n, "ok:create-user").await, 1);

    eventually("bad errors", Duration::from_secs(15), async || wf_status(&n, "bad").await["status"] == "errored").await;
    let s = wf_status(&n, "bad").await;
    let error = s["error"].as_str().unwrap();
    assert!(error.contains("flaky") && error.contains("3 attempts"), "{error}");
    assert_eq!(counter(&n, "bad:flaky").await, 3);
    assert_eq!(counter(&n, "bad:send-email").await, 0);
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_trap_in_a_step_is_a_retried_attempt() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;
    // The step panics twice (a trap), 3 retries allowed: the third attempt
    // succeeds. A trap used to error the instance at once.
    wf_create(&n, "p1", serde_json::json!({ "panic_times": 2, "retries": 3 })).await;
    // Panics every time, 1 retry: the step fails for good after two
    // attempts, and `run` propagates its error.
    wf_create(&n, "p2", serde_json::json!({ "panic_times": 100, "retries": 1 })).await;

    eventually("p1 completes", Duration::from_secs(20), async || wf_status(&n, "p1").await["status"] == "complete").await;
    assert_eq!(wf_status(&n, "p1").await["output"]["flaky_attempts"], 3);
    assert_eq!(counter(&n, "p1:flaky").await, 3);
    assert_eq!(counter(&n, "p1:send-email").await, 1);

    eventually("p2 errors", Duration::from_secs(20), async || wf_status(&n, "p2").await["status"] == "errored").await;
    let error = wf_status(&n, "p2").await["error"].as_str().unwrap().to_string();
    assert!(error.contains("flaky failed after 2 attempts") && error.contains("trapped"), "{error}");
    assert_eq!(counter(&n, "p2:flaky").await, 2);
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_run_handles_a_step_that_failed_for_good() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;
    // `flaky` always fails (1 retry) and `big` returns more than 1 MiB;
    // `run` catches both errors and completes.
    let params = serde_json::json!({ "fail_times": 100, "retries": 1, "big": (1 << 20) + 1, "catch": true });
    wf_create(&n, "c1", params).await;
    eventually("c1 completes", Duration::from_secs(20), async || wf_status(&n, "c1").await["status"] == "complete").await;
    let s = wf_status(&n, "c1").await;
    assert_eq!(s["output"]["flaky_attempts"], -1, "{s}");
    let caught: Vec<String> = serde_json::from_value(s["output"]["caught"].clone()).unwrap();
    assert_eq!(caught.len(), 2, "{caught:?}");
    assert!(caught[0].contains("flaky failed after 2 attempts: flaky failure 2"), "{caught:?}");
    assert!(caught[1].contains("big") && caught[1].contains("1 MiB"), "{caught:?}");
    assert_eq!(counter(&n, "c1:flaky").await, 2);
    assert_eq!(counter(&n, "c1:fallback").await, 1);
    assert_eq!(counter(&n, "c1:send-email").await, 1);
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_survives_owner_failover_without_rerunning_steps() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    wf_create(&a, "f1", serde_json::json!({ "name": "fay", "sleep_ms": 6000 })).await;
    let scope = Scope::Workflow { name: "signup".into(), id: "f1".into() };
    eventually("sleeping on a", Duration::from_secs(10), async || {
        wf_status(&a, "f1").await["status"] == "waiting"
    })
    .await;
    // Placement chose the owner; crash it and resume on the other node.
    let owner = fleet.owner(&scope).await.unwrap().node;
    let (dead, alive) = if owner == "a" { (&a, &b) } else { (&b, &a) };
    assert_eq!(counter(alive, "f1:create-user").await, 1);

    // The owner crashes mid-run. The other node picks the wake hint up,
    // takes the instance over after the lease expires, and resumes it from
    // the stored results.
    dead.node.fence("test crash");
    eventually("complete on the other node", Duration::from_secs(40), async || {
        wf_status(alive, "f1").await["status"] == "complete"
    })
    .await;
    assert_eq!(fleet.owner(&scope).await.unwrap().node, alive.node.cfg.node_id);
    assert_eq!(counter(alive, "f1:create-user").await, 1, "a finished step ran again");
    assert_eq!(counter(alive, "f1:send-email").await, 1);
    assert_eq!(wf_status(alive, "f1").await["output"]["user"], "user-fay");
    alive.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_pause_resume_and_terminate() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;

    // Paused while sleeping: the deadline passes but nothing runs.
    wf_create(&n, "p1", serde_json::json!({ "sleep_ms": 3000 })).await;
    eventually("p1 sleeping", Duration::from_secs(10), async || wf_status(&n, "p1").await["status"] == "waiting").await;
    assert_eq!(post(&n, "/wf/SIGNUP/p1/pause").await, (200, "ok".into()));
    assert_eq!(wf_status(&n, "p1").await["status"], "paused");
    tokio::time::sleep(Duration::from_millis(4000)).await;
    assert_eq!(wf_status(&n, "p1").await["status"], "paused");
    assert_eq!(counter(&n, "p1:send-email").await, 0);
    assert_eq!(post(&n, "/wf/SIGNUP/p1/resume").await.0, 200);
    eventually("p1 complete", Duration::from_secs(10), async || wf_status(&n, "p1").await["status"] == "complete").await;
    assert_eq!(counter(&n, "p1:create-user").await, 1);
    assert_eq!(counter(&n, "p1:send-email").await, 1);

    // Terminated while sleeping: it never resumes.
    wf_create(&n, "t1", serde_json::json!({ "sleep_ms": 60000 })).await;
    eventually("t1 sleeping", Duration::from_secs(10), async || wf_status(&n, "t1").await["status"] == "waiting").await;
    assert_eq!(post(&n, "/wf/SIGNUP/t1/terminate").await.0, 200);
    assert_eq!(wf_status(&n, "t1").await["status"], "terminated");
    let (s, body) = post(&n, "/wf/SIGNUP/t1/pause").await;
    assert_eq!(s, 409, "{body}");
    assert_eq!(post(&n, "/wf/SIGNUP/t1/resume").await.0, 200);
    assert_eq!(wf_status(&n, "t1").await["status"], "terminated");
    let scope = Scope::Workflow { name: "signup".into(), id: "t1".into() };
    eventually("t1 wake hint removed", Duration::from_secs(5), async || {
        !has_wake_hint(&fleet.wake_hints().await, &scope)
    })
    .await;
    assert_eq!(counter(&n, "t1:send-email").await, 0);

    // A completed instance cannot be terminated.
    assert_eq!(post(&n, "/wf/SIGNUP/p1/terminate").await.0, 409);
    n.node.shutdown().await;
}

// ---------------------------------------------------------------------------
// Workflow events (waitForEvent / sendEvent) with `ApprovalFlow`:
// start -> optional sleep -> wait "first" -> between -> wait "second" ->
// finish, both waits on `vote` events.
// ---------------------------------------------------------------------------

async fn approval_status(n: &Running, id: &str) -> Value {
    let (s, body) = get(n, &format!("/wf/APPROVAL/{id}")).await;
    assert_eq!(s, 200, "{body}");
    serde_json::from_str(&body).unwrap()
}

async fn approval_create(n: &Running, id: &str, params: Value) {
    let (s, body) = req("POST", n, &format!("/wf/APPROVAL?id={id}"), &params.to_string()).await;
    assert_eq!((s, body.as_str()), (200, id));
}

async fn vote(n: &Running, id: &str, payload: Value) -> (u16, String) {
    req("POST", n, &format!("/wf/APPROVAL/{id}/event/vote"), &payload.to_string()).await
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_waits_for_events_then_resumes() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;
    approval_create(&n, "e1", serde_json::json!({})).await;
    let scope = Scope::Workflow { name: "approval".into(), id: "e1".into() };

    // The instance suspends on the first wait: `waiting`, with its
    // timeout armed as a wake hint.
    eventually("waiting for the first vote", Duration::from_secs(10), async || {
        approval_status(&n, "e1").await["status"] == "waiting"
    })
    .await;
    assert!(has_wake_hint(&fleet.wake_hints().await, &scope));
    assert_eq!(counter(&n, "e1:start").await, 1);
    assert_eq!(counter(&n, "e1:between").await, 0);

    // An event of another type does not satisfy the wait.
    let (s, body) = req("POST", &n, "/wf/APPROVAL/e1/event/other", "1").await;
    assert_eq!((s, body.as_str()), (200, "sent"));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(approval_status(&n, "e1").await["status"], "waiting");
    assert_eq!(counter(&n, "e1:between").await, 0);

    // A vote resumes it at once (no wake scan needed), and it waits again.
    let sent = Instant::now();
    assert_eq!(vote(&n, "e1", serde_json::json!({ "v": 1 })).await, (200, "sent".into()));
    eventually("between ran", Duration::from_secs(10), async || counter(&n, "e1:between").await == 1).await;
    assert!(sent.elapsed() < Duration::from_secs(5), "resumed after {:?}", sent.elapsed());
    eventually("waiting for the second vote", Duration::from_secs(10), async || {
        approval_status(&n, "e1").await["status"] == "waiting"
    })
    .await;

    assert_eq!(vote(&n, "e1", serde_json::json!({ "v": 2 })).await.0, 200);
    eventually("complete", Duration::from_secs(10), async || {
        approval_status(&n, "e1").await["status"] == "complete"
    })
    .await;
    let s = approval_status(&n, "e1").await;
    assert_eq!(
        s["output"],
        serde_json::json!({ "first": { "v": 1 }, "second": { "v": 2 }, "type": "vote", "ordered": true })
    );
    // Replays returned the stored events: every step ran once.
    for step in ["start", "between", "finish"] {
        assert_eq!(counter(&n, &format!("e1:{step}")).await, 1, "{step}");
    }

    // A finished instance takes no events; bad types are refused; unknown
    // instances are not found.
    let (s, body) = vote(&n, "e1", serde_json::json!(3)).await;
    assert_eq!(s, 409, "{body}");
    assert!(body.contains("complete"), "{body}");
    approval_create(&n, "e2", serde_json::json!({})).await;
    let (s, body) = req("POST", &n, "/wf/APPROVAL/e2/event/no.dots", "1").await;
    assert_eq!(s, 409, "{body}");
    assert_eq!(get(&n, "/wf/APPROVAL/nope").await.0, 404);
    assert_eq!(vote(&n, "nope", serde_json::json!(1)).await.0, 404);
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_keeps_events_sent_before_the_wait() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;
    // Sleeps 6 s before its first wait; both votes arrive meanwhile.
    approval_create(&n, "b1", serde_json::json!({ "sleep_ms": 6000 })).await;
    eventually("sleeping", Duration::from_secs(10), async || {
        approval_status(&n, "b1").await["status"] == "waiting"
    })
    .await;
    assert_eq!(vote(&n, "b1", serde_json::json!("x")).await.0, 200);
    assert_eq!(vote(&n, "b1", serde_json::json!("y")).await.0, 200);
    assert_eq!(counter(&n, "b1:between").await, 0);

    // Each wait consumes exactly one event, oldest first.
    eventually("complete", Duration::from_secs(25), async || {
        approval_status(&n, "b1").await["status"] == "complete"
    })
    .await;
    let s = approval_status(&n, "b1").await;
    assert_eq!(s["output"]["first"], "x");
    assert_eq!(s["output"]["second"], "y");
    assert_eq!(counter(&n, "b1:between").await, 1);
    assert_eq!(counter(&n, "b1:finish").await, 1);
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_suspension_is_never_seen_as_an_error() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;
    // `run` handles every error of its wait. An event arrives: the branch
    // never runs (the replay that reached the wait used to get an error
    // from it, a suspension disguised as a failure).
    approval_create(&n, "s1", serde_json::json!({ "catch_timeout": true })).await;
    eventually("s1 waiting", Duration::from_secs(10), async || {
        approval_status(&n, "s1").await["status"] == "waiting"
    })
    .await;
    assert_eq!(vote(&n, "s1", serde_json::json!("yes")).await.0, 200);
    eventually("s1 complete", Duration::from_secs(15), async || {
        approval_status(&n, "s1").await["status"] == "complete"
    })
    .await;
    assert_eq!(approval_status(&n, "s1").await["output"]["first"], "yes");
    assert_eq!(counter(&n, "s1:caught-other").await, 0);
    assert_eq!(counter(&n, "s1:caught-timeout").await, 0);

    // The timeout is a typed error `run` handles with a default.
    approval_create(&n, "s2", serde_json::json!({ "catch_timeout": true, "timeout_ms": 1000 })).await;
    eventually("s2 complete", Duration::from_secs(15), async || {
        approval_status(&n, "s2").await["status"] == "complete"
    })
    .await;
    assert_eq!(approval_status(&n, "s2").await["output"]["first"], "default");
    assert_eq!(counter(&n, "s2:caught-other").await, 0);
    assert!(counter(&n, "s2:caught-timeout").await >= 1);
    assert_eq!(counter(&n, "s2:finish").await, 1);
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_event_wait_times_out() {
    let fleet = qw_fleet().await;
    let n = fleet.node("a", |_| {}).await;
    let started = Instant::now();
    approval_create(&n, "t1", serde_json::json!({ "timeout_ms": 1500 })).await;
    eventually("waiting", Duration::from_secs(10), async || {
        approval_status(&n, "t1").await["status"] == "waiting"
    })
    .await;

    // Nothing is sent: the wait fails when its timeout passes, and `run`
    // propagates the error.
    eventually("errored", Duration::from_secs(15), async || {
        approval_status(&n, "t1").await["status"] == "errored"
    })
    .await;
    assert!(started.elapsed() >= Duration::from_millis(1500));
    let s = approval_status(&n, "t1").await;
    let error = s["error"].as_str().unwrap();
    assert!(error.contains("first") && error.contains("timed out"), "{error}");
    assert_eq!(counter(&n, "t1:between").await, 0);
    let scope = Scope::Workflow { name: "approval".into(), id: "t1".into() };
    eventually("no wake hint left", Duration::from_secs(5), async || {
        !has_wake_hint(&fleet.wake_hints().await, &scope)
    })
    .await;
    // A late event is refused.
    assert_eq!(vote(&n, "t1", serde_json::json!(1)).await.0, 409);
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_events_survive_owner_failover() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    approval_create(&a, "f1", serde_json::json!({ "timeout_ms": 120000 })).await;
    eventually("waiting", Duration::from_secs(10), async || {
        approval_status(&a, "f1").await["status"] == "waiting"
    })
    .await;
    let scope = Scope::Workflow { name: "approval".into(), id: "f1".into() };
    let owner = fleet.owner(&scope).await.unwrap().node;
    let (dead, alive) = if owner == "a" { (&a, &b) } else { (&b, &a) };

    // Paused, the instance cannot resume, so the owner fails after the
    // first vote is delivered (consumed by the pending wait) and before the
    // instance resumes. The second vote has no wait yet and stays pending.
    assert_eq!(post(alive, "/wf/APPROVAL/f1/pause").await, (200, "ok".into()));
    assert_eq!(vote(alive, "f1", serde_json::json!("one")).await.0, 200);
    assert_eq!(vote(alive, "f1", serde_json::json!("two")).await.0, 200);
    assert_eq!(approval_status(alive, "f1").await["status"], "paused");
    assert_eq!(counter(alive, "f1:between").await, 0);
    dead.node.fence("test crash");

    // The other node takes the instance over and resumes it: the consumed
    // vote is the first wait's result (not delivered again), the pending
    // one satisfies the second wait.
    let (s, body) = post(alive, "/wf/APPROVAL/f1/resume").await;
    assert_eq!(s, 200, "{body}");
    eventually("complete on the other node", Duration::from_secs(40), async || {
        approval_status(alive, "f1").await["status"] == "complete"
    })
    .await;
    assert_eq!(fleet.owner(&scope).await.unwrap().node, alive.node.cfg.node_id);
    let s = approval_status(alive, "f1").await;
    assert_eq!(s["output"]["first"], "one");
    assert_eq!(s["output"]["second"], "two");
    for step in ["start", "between", "finish"] {
        assert_eq!(counter(alive, &format!("f1:{step}")).await, 1, "{step}");
    }
    alive.node.shutdown().await;
}

// ---------------------------------------------------------------------------
// Queue batches handed to peers
// ---------------------------------------------------------------------------

/// A short event timeout (leases of 5 s) and no rebalancing.
fn short_leases(c: &mut cytra::NodeConfig) {
    c.limits.event_timeout = Duration::from_secs(3);
    c.rebalance = false;
}

/// Publish a lease for a node `id` that is not a real node: its internal
/// address is `addr`. It is full, so placement puts no cell on it, but it
/// is live, so queue owners may hand it batches (unless `starting`).
async fn fake_peer(fleet: &Fleet, id: &str, addr: std::net::SocketAddr, starting: bool) {
    let lease = cytra::types::NodeLease {
        node: id.into(),
        session: "fake".into(),
        advertise: addr.to_string(),
        expires_ms: cytra::types::now_ms() + 600_000,
        started_ms: cytra::types::now_ms(),
        resident_cells: 1_000_000,
        capacity: 1,
        starting,
        disk: None,
    };
    fleet.bucket.put_json(&cytra::node::lease_key(id), &lease).await.unwrap();
    // Every node refreshes its peer view each tick.
    tokio::time::sleep(Duration::from_millis(1500)).await;
}

/// A peer that answers every request with 503 at once, counting the
/// batches handed to it (other peer traffic, such as follower frames, is
/// refused too but not counted).
async fn refusing_peer() -> (std::net::SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let h = hits.clone();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            let h = h.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 65536];
                let n = s.read(&mut buf).await.unwrap_or(0);
                if buf[..n].starts_with(b"POST /peer/deliver ") {
                    h.fetch_add(1, Ordering::SeqCst);
                }
                let _ = s.write_all(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await;
            });
        }
    });
    (addr, hits)
}

/// Each body in `queue` delivered exactly once, at attempt 1.
async fn delivered_once(n: &Running, queue: &str, bodies: &[String]) {
    eventually(&format!("{queue}: every message delivered and settled"), Duration::from_secs(30), async || {
        attempts_by_body(n, queue).await.len() >= bodies.len() && queue_stats(n, queue).await["messages"] == 0
    })
    .await;
    let got = attempts_by_body(n, queue).await;
    for b in bodies {
        assert_eq!(got.get(b), Some(&vec![1]), "{b}: {got:?}");
    }
}

/// A peer that refuses before starting (here: answers 503) leaves the batch
/// to the owner, which runs it at once, and gets no batches for a while.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_refuses_leaves_its_batches_to_the_owner() {
    let fleet = qw_fleet().await;
    // The default event deadline: under load a 3 s one can cut a handler
    // short, and its retry would look like a second delivery.
    let a = fleet.node("a", |c| c.rebalance = false).await;
    let (addr, hits) = refusing_peer().await;
    fake_peer(&fleet, "0", addr, false).await;

    let bodies: Vec<String> = (0..12).map(|i| format!("r{i}")).collect();
    assert_eq!(req("POST", &a, "/send-batch/SPREAD", &serde_json::to_string(&bodies).unwrap()).await.0, 202);
    delivered_once(&a, "spread", &bodies).await;
    // The owner ran every batch: none waited for a lease to expire.
    for d in deliveries(&a, "spread").await {
        assert_eq!(d["node"], "a", "{d}");
    }
    // After the first refusal the peer is backed off: it was asked once,
    // not once per batch.
    let asked = hits.load(Ordering::SeqCst);
    assert!((1..=2).contains(&asked), "the refusing peer was asked {asked} times");
    a.node.shutdown().await;
}

/// A peer whose lease says it is still starting (compiling the deployment)
/// is never handed a batch.
#[tokio::test(flavor = "multi_thread")]
async fn a_starting_peer_is_handed_no_batches() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", |c| c.rebalance = false).await;
    let (addr, hits) = refusing_peer().await;
    fake_peer(&fleet, "0", addr, true).await;

    let bodies: Vec<String> = (0..6).map(|i| format!("s{i}")).collect();
    assert_eq!(req("POST", &a, "/send-batch/SPREAD", &serde_json::to_string(&bodies).unwrap()).await.0, 202);
    delivered_once(&a, "spread", &bodies).await;
    assert_eq!(hits.load(Ordering::SeqCst), 0, "a starting peer was handed a batch");
    // A real node publishes `starting` until it has loaded the deployment,
    // then clears it.
    let (lease, _) = fleet.bucket.get_json::<cytra::types::NodeLease>(&cytra::node::lease_key("a")).await.unwrap().unwrap();
    assert!(!lease.starting, "a serving node still says it is starting");
    assert!(a.node.is_serving());
    a.node.shutdown().await;
}

/// A peer that accepts the connection but answers late, after the batch's
/// lease expired and the batch was redelivered (a joining node that is
/// still compiling the deployment): whether its answer is a late refusal
/// (the owner runs the batch itself) or a late run, the expired lease is
/// renewed first, refused, and the batch is not run again.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_refusal_never_runs_an_expired_lease() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let fleet = qw_fleet().await;
    let a = fleet.node("a", short_leases).await;
    assert_eq!(req("POST", &a, "/send/SPREAD", "warm").await.0, 202);
    eventually("warm delivered", Duration::from_secs(10), async || {
        deliveries(&a, "spread").await.len() == 1 && queue_stats(&a, "spread").await["messages"] == 0
    })
    .await;

    // A "live" node that accepts connections (kernel backlog) but does not
    // answer yet, and does not say it is starting (an older node, or one
    // stalled after starting).
    let stalled = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    fake_peer(&fleet, "0", stalled.local_addr().unwrap(), false).await;

    let bodies: Vec<String> = (0..4).map(|i| format!("x{i}")).collect();
    assert_eq!(req("POST", &a, "/send-batch/SPREAD", &serde_json::to_string(&bodies).unwrap()).await.0, 202);
    // Batches handed to the stalled node wait out their lease (5 s) and are
    // redelivered (attempt 2) on the owner; then the queue is empty.
    eventually("all delivered and settled", Duration::from_secs(30), async || {
        attempts_by_body(&a, "spread").await.len() == 5 && queue_stats(&a, "spread").await["messages"] == 0
    })
    .await;
    let before = attempts_by_body(&a, "spread").await;
    assert!(before.values().any(|v| v.contains(&2)), "no batch was handed to the stalled peer: {before:?}");

    // Now the stalled node answers every pending hand-over with a refusal.
    tokio::spawn(async move {
        loop {
            let (mut s, _) = stalled.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = [0u8; 65536];
                let _ = s.read(&mut buf).await;
                let _ = s.write_all(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await;
            });
        }
    });
    tokio::time::sleep(Duration::from_secs(3)).await;
    let after = attempts_by_body(&a, "spread").await;
    assert_eq!(before, after, "a batch ran again under its expired lease");
    a.node.shutdown().await;
}

/// A peer running another deployment version, or one with no consumer for
/// the queue, refuses a batch before starting it.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_on_another_deployment_refuses_batches() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", short_leases).await;
    let b = fleet.node("b", short_leases).await;
    let version = b.node.app().unwrap().version;
    let batch = |queue: &str, version: u64| cytra::queue::Delivery {
        queue: queue.into(),
        lease: "not-a-lease".into(),
        messages: vec![cytra::queue::Delivered {
            id: format!("skew-{queue}-{version}"),
            body: b"skewed".to_vec(),
            content_type: "text".into(),
            timestamp_ms: cytra::types::now_ms(),
            attempts: 1,
        }],
        version,
        visibility_ms: 5_000,
        expires_ms: cytra::types::now_ms() + 5_000,
    };
    let to = b.node.cfg.advertise.clone();
    match cytra::queue::hand_over(&a.node, &to, &batch("spread", version + 1)).await {
        cytra::queue::HandOver::NotStarted(e) => assert!(e.to_string().contains("deployment"), "{e:#}"),
        other => panic!("a version-skewed peer took the batch: {other:?}"),
    }
    match cytra::queue::hand_over(&a.node, &to, &batch("no-such-queue", version)).await {
        cytra::queue::HandOver::NotStarted(e) => assert!(e.to_string().contains("no consumer"), "{e:#}"),
        other => panic!("a peer with no consumer took the batch: {other:?}"),
    }
    // The same version and a consumed queue: the peer takes it, finds the
    // lease does not exist, and skips it without running the handler.
    match cytra::queue::hand_over(&a.node, &to, &batch("spread", version)).await {
        cytra::queue::HandOver::Skipped => {}
        other => panic!("{other:?}"),
    }
    assert!(deliveries(&a, "spread").await.is_empty(), "a refused or unleased batch ran");
    a.node.shutdown().await;
    b.node.shutdown().await;
}

/// The peer the owner handed a batch to crashes while running it: the
/// owner redelivers it when its lease expires and runs it itself.
#[tokio::test(flavor = "multi_thread")]
async fn queue_redelivers_a_batch_whose_peer_crashed() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", short_leases).await;
    let b = fleet.node("b", short_leases).await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Two slow batches at once: the owner runs one and hands the other to
    // the peer (the fewest batches in flight), so a peer runs one for sure.
    let bodies = vec!["slow-1".to_string(), "slow-2".to_string()];
    assert_eq!(req("POST", &a, "/send-batch/SPREAD", &serde_json::to_string(&bodies).unwrap()).await.0, 202);
    let mut ran: HashMap<String, String> = HashMap::new();
    eventually("both batches started", Duration::from_secs(10), async || {
        ran = deliveries(&a, "spread")
            .await
            .iter()
            .map(|d| (d["body"].as_str().unwrap().to_string(), d["node"].as_str().unwrap().to_string()))
            .collect();
        ran.len() == 2
    })
    .await;
    let owner = fleet.owner(&Scope::Queue { name: "spread".into() }).await.unwrap().node;
    let (peer, survivor) = if owner == "a" { (&b, &a) } else { (&a, &b) };
    let peer_id = if owner == "a" { "b" } else { "a" };
    let on_peer: Vec<&String> = ran.iter().filter(|(_, n)| n.as_str() == peer_id).map(|(body, _)| body).collect();
    assert_eq!(on_peer.len(), 1, "the owner kept both batches: {ran:?}");
    let on_peer = on_peer[0].clone();
    peer.node.fence("test crash");

    eventually("the peer's batch redelivered", Duration::from_secs(30), async || {
        attempts_by_body(survivor, "spread").await.get(&on_peer) == Some(&vec![1, 2])
    })
    .await;
    let other = bodies.iter().find(|b| **b != on_peer).unwrap();
    assert_eq!(attempts_by_body(survivor, "spread").await.get(other), Some(&vec![1]));
    let again = deliveries(survivor, "spread").await.into_iter().filter(|d| d["body"] == on_peer.as_str()).last().unwrap();
    assert_eq!(again["node"], owner.as_str());
    eventually("spread drained", Duration::from_secs(10), async || {
        queue_stats(survivor, "spread").await["messages"] == 0
    })
    .await;
    survivor.node.shutdown().await;
}

/// The queue's owner crashes while a peer runs a batch it was handed. The
/// peer cannot renew the lease until the queue is taken over, which takes
/// longer than the lease lasts, so the new owner redelivers the batch. The
/// peer must have stopped its handler by then: two handlers for one message
/// never run at once.
///
/// The limits differ between the nodes so the peer's handler can outlive
/// the owner's lease (with equal limits, the event deadline ends a handler
/// before its lease runs out); the runner must not rely on that.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_stops_a_batch_whose_lease_it_lost() {
    let server = Spans::start().await;
    let fleet = qw_fleet().await;
    // `a` starts alone, so it owns the queue: its leases last 3 s (event
    // timeout 1 s + 2 s), renewed every second. A takeover waits out the
    // node lease (6 s), longer than a lease. `b` allows a handler 30 s, so
    // its `linger` wait (a host call) is not cut short by its own deadline.
    let a = fleet
        .node("a", |c| {
            c.limits.event_timeout = Duration::from_secs(1);
            c.rebalance = false;
        })
        .await;
    let b = fleet
        .node("b", |c| {
            c.limits.event_timeout = Duration::from_secs(30);
            c.rebalance = false;
        })
        .await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Two batches at once, each waiting 20 s in a host call on attempt 1
    // (attempt 2 acks at once): the owner runs one and hands the other to
    // the peer.
    let linger = format!("linger 20000 ws://{}", server.addr);
    let two = serde_json::to_string(&[&linger, &linger]).unwrap();
    assert_eq!(req("POST", &a, "/send-batch/SPREAD", &two).await.0, 202);
    let mut ran: Vec<Value> = vec![];
    eventually("both batches started", Duration::from_secs(10), async || {
        ran = deliveries(&a, "spread").await;
        ran.len() == 2
    })
    .await;
    assert_eq!(fleet.owner(&Scope::Queue { name: "spread".into() }).await.unwrap().node, "a");
    let on_peer: Vec<&Value> = ran.iter().filter(|d| d["node"] == "b").collect();
    assert_eq!(on_peer.len(), 1, "the owner kept both batches: {ran:?}");
    let path = format!("/spread/{}", on_peer[0]["id"].as_str().unwrap());

    a.node.fence("test crash");
    let spans = |path: &str| -> Vec<Span> { server.spans.lock().unwrap().iter().filter(|s| s.0 == path).cloned().collect() };
    eventually("the peer's batch redelivered", Duration::from_secs(40), async || spans(&path).len() >= 2).await;
    let mine = spans(&path);
    let (first, second) = (&mine[0], &mine[1]);
    assert!(
        first.2.is_some_and(|closed| closed <= second.1),
        "the batch was redelivered while its first handler still ran on the peer: {mine:?}"
    );
    eventually("redelivery acknowledged", Duration::from_secs(20), async || {
        queue_stats(&b, "spread").await["messages"] == 0
    })
    .await;
    b.node.shutdown().await;
}

/// A peer that takes a batch and breaks the connection without answering
/// (it died mid-batch, or reset), or answers 500: the outcome is unknown,
/// so the owner does not run the batch itself, backs the peer off, and the
/// batch is redelivered when its lease expires. A peer answering 410
/// skipped the batch (its lease had expired): the same.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_or_skipped_hand_over_is_left_to_the_lease() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // No answer (the connection breaks), 410 (skipped), and 500 (any status
    // but 503, 400 and 401 may follow a run, so it is not "not started").
    for answer in [
        None,
        Some(&b"HTTP/1.1 410 Gone\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"[..]),
        Some(&b"HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"[..]),
    ] {
        let fleet = qw_fleet().await;
        let a = fleet.node("a", short_leases).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let h = handed.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let h = h.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 1 << 20];
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    if !buf[..n].starts_with(b"POST /peer/deliver ") {
                        let _ = s.write_all(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await;
                        return;
                    }
                    h.fetch_add(1, Ordering::SeqCst);
                    match answer {
                        Some(a) => drop(s.write_all(a).await),
                        // Read the request, then drop the connection
                        // without an answer.
                        None => {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                            drop(s);
                        }
                    }
                });
            }
        });
        fake_peer(&fleet, "0", addr, false).await;

        let bodies: Vec<String> = (0..4).map(|i| format!("u{i}")).collect();
        assert_eq!(req("POST", &a, "/send-batch/SPREAD", &serde_json::to_string(&bodies).unwrap()).await.0, 202);
        eventually("every message delivered and settled", Duration::from_secs(30), async || {
            attempts_by_body(&a, "spread").await.len() == bodies.len() && queue_stats(&a, "spread").await["messages"] == 0
        })
        .await;
        let got = attempts_by_body(&a, "spread").await;
        // Every message ran once. A batch handed to the peer was not run
        // on the spot by the owner: it ran only after its lease expired,
        // one attempt later for each time it was handed over (the peer is
        // backed off for 5 s, about one lease, so it may be handed again).
        let handed = handed.load(Ordering::SeqCst);
        assert!(handed >= 1, "{answer:?}: nothing was handed to the peer");
        for (body, a) in &got {
            assert_eq!(a.len(), 1, "{answer:?}: {body} ran {a:?}");
        }
        let later: i64 = got.values().map(|a| a[0] - 1).sum();
        assert_eq!(later as usize, handed, "{answer:?}: handed {handed}, attempts {got:?}");
        a.node.shutdown().await;
    }
}

/// A real node that has joined the fleet but not loaded the deployment yet
/// publishes `starting` in its lease and refuses batches handed to it; once
/// started, it clears the flag and takes them.
#[tokio::test(flavor = "multi_thread")]
async fn a_starting_node_says_so_and_refuses_batches() {
    let fleet = qw_fleet().await;
    let a = fleet.node("a", short_leases).await;
    let internal = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = cytra::NodeConfig::new("s", fleet.dir.path().join("s"));
    cfg.ttl = Duration::from_millis(6000);
    cfg.tick = Duration::from_millis(100);
    cfg.exit_on_fence = false;
    cfg.advertise = internal.local_addr().unwrap().to_string();
    let to = cfg.advertise.clone();
    let s = cytra::Node::join(cfg, fleet.bucket.clone(), fleet.engine.clone()).await.unwrap();
    let router = cytra::server::internal_router(s.clone());
    tokio::spawn(async move { axum::serve(internal, router).await });

    let lease = || async {
        fleet.bucket.get_json::<cytra::types::NodeLease>(&cytra::node::lease_key("s")).await.unwrap().unwrap().0
    };
    assert!(lease().await.starting);
    let version = a.node.app().unwrap().version;
    let batch = cytra::queue::Delivery {
        queue: "spread".into(),
        lease: "not-a-lease".into(),
        messages: vec![],
        version,
        visibility_ms: 5_000,
        expires_ms: cytra::types::now_ms() + 5_000,
    };
    match cytra::queue::hand_over(&a.node, &to, &batch).await {
        cytra::queue::HandOver::NotStarted(e) => assert!(e.to_string().contains("still starting"), "{e:#}"),
        other => panic!("a starting node took a batch: {other:?}"),
    }

    s.finish_start().await;
    eventually("the lease says started", Duration::from_secs(5), async || !lease().await.starting).await;
    // Started: it takes the batch, finds the lease does not exist, skips it.
    match cytra::queue::hand_over(&a.node, &to, &batch).await {
        cytra::queue::HandOver::Skipped => {}
        other => panic!("{other:?}"),
    }
    s.shutdown().await;
    a.node.shutdown().await;
}

/// A node that restarts within a tick: its peer still sees the previous
/// session's lease (live, not starting) and forwards dispatches to it. The
/// starting node answers 503 until it has loaded the deployment, so the
/// peer runs the cells itself: actor events succeed, and no cell is
/// acquired by a node that cannot run it yet.
#[tokio::test(flavor = "multi_thread")]
async fn a_starting_node_refuses_peer_dispatches() {
    let fleet = qw_fleet().await;
    let internal = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = internal.local_addr().unwrap().to_string();
    let old = cytra::types::NodeLease {
        node: "s".into(),
        session: "previous".into(),
        advertise: addr.clone(),
        expires_ms: cytra::types::now_ms() + 600_000,
        started_ms: cytra::types::now_ms(),
        resident_cells: 0,
        capacity: 0,
        starting: false,
        disk: None,
    };
    fleet.bucket.put_json(&cytra::node::lease_key("s"), &old).await.unwrap();
    // `a` refreshes its peer view every 4 s, so it keeps the old lease.
    let a = fleet
        .node("a", |c| {
            c.tick = Duration::from_secs(4);
            c.rebalance = false;
        })
        .await;
    tokio::time::sleep(Duration::from_millis(4500)).await;
    // The previous session has since stopped: its lease in the bucket has
    // run out (so the new session may claim the id at once), while `a`
    // still holds the view it read, which says live and not starting.
    let ended = cytra::types::NodeLease { expires_ms: cytra::types::now_ms() - 5_000, ..old.clone() };
    fleet.bucket.put_json(&cytra::node::lease_key("s"), &ended).await.unwrap();

    // The node restarts: joined (its lease says starting), deployment not
    // loaded, internal listener serving.
    let mut cfg = cytra::NodeConfig::new("s", fleet.dir.path().join("s"));
    cfg.ttl = Duration::from_millis(6000);
    cfg.tick = Duration::from_millis(100);
    cfg.exit_on_fence = false;
    cfg.advertise = addr.clone();
    let s = cytra::Node::join(cfg, fleet.bucket.clone(), fleet.engine.clone()).await.unwrap();
    let router = cytra::server::internal_router(s.clone());
    tokio::spawn(async move { axum::serve(internal, router).await });
    assert!(!s.is_serving());

    let class = a.node.app().unwrap().classes[0].clone();
    let mut actor_failures = vec![];
    let mut taken = vec![];
    for i in 0..24 {
        let scope = Scope::actor(&class, &format!("p{i}"));
        if let Err(e) = a.node.dispatch(scope, Event::Alarm, vec![]).await {
            actor_failures.push(format!("{e:#}"));
        }
        let q = Scope::Queue { name: format!("orphan{i}") };
        let r = a.node.dispatch(q.clone(), Event::Queue { op: QueueOp::Stats }, vec![]).await;
        if fleet.owner(&q).await.is_some_and(|o| o.node == "s") {
            taken.push((format!("orphan{i}"), format!("{r:?}")));
        }
    }
    assert!(actor_failures.is_empty(), "actor dispatches failed: {actor_failures:?}");
    assert!(taken.is_empty(), "the starting node took cells: {taken:?}");
    assert!(s.resident().is_empty(), "{:?}", s.resident());
    s.finish_start().await;
    s.shutdown().await;
    a.node.shutdown().await;
}
