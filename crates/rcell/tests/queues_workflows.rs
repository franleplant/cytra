//! End-to-end tests of Queues and Workflows with the
//! `examples/queues-workflows` component on in-process fleets.
//!
//! The consumer records every delivery in the `Sink` actor and settles by
//! body prefix (`retry...`, `throw...`, `slow...`); workflow steps count
//! their side effects in the same actor (see the example's source).

mod common;

use common::{eventually, get, post, req, Fleet};
use rcell::types::{enc, Event, QueueOp, Reply, Scope};
use rcell::Running;
use serde_json::Value;
use std::collections::HashMap;
use std::time::{Duration, Instant};

fn app_wasm() -> Vec<u8> {
    common::example_wasm("queues-workflows")
}

async fn qw_fleet() -> Fleet {
    let config: Value =
        serde_json::from_str(include_str!("../../../examples/queues-workflows/rcell.json")).unwrap();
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
    let prefix = format!("wake/{}@", enc(&scope.key()));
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
    let fast = |c: &mut rcell::NodeConfig| c.limits.event_timeout = Duration::from_secs(3);
    let a = fleet.node("a", fast).await;
    let b = fleet.node("b", fast).await;

    // The send through a makes a the queue's owner; the slow handler is
    // still running on a when a crashes, so the batch is never settled.
    assert_eq!(req("POST", &a, "/send/JOBS", "slow-crash").await.0, 202);
    let queue = Scope::Queue { name: "jobs".into() };
    assert!(a.node.resident().contains(&queue));
    eventually("first delivery started", Duration::from_secs(10), async || {
        attempts_by_body(&a, "jobs").await.contains_key("slow-crash")
    })
    .await;
    a.node.fence("test crash");

    // b takes the queue over once a's lease expires and redelivers the
    // message when its lease runs out, with the attempt counted.
    eventually("redelivered by b", Duration::from_secs(40), async || {
        attempts_by_body(&b, "jobs").await.get("slow-crash") == Some(&vec![1, 2])
    })
    .await;
    assert_eq!(fleet.owner(&queue).await.unwrap().node, "b");
    eventually("settled on b", Duration::from_secs(10), async || {
        queue_stats(&b, "jobs").await["messages"] == 0
    })
    .await;
    b.node.shutdown().await;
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
            reqwest::Client::new()
                .post(format!("http://{addr}/send/JOBS"))
                .body(format!("job-{i}"))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }));
    }
    for t in tasks {
        assert_eq!(t.await.unwrap(), 202);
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

// ---------------------------------------------------------------------------
// Workflows
// ---------------------------------------------------------------------------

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
