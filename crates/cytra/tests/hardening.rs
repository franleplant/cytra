//! Regression tests for the critique findings: alarms after outbound calls,
//! unproven KV writes, the SQL guard, and deadlines on host calls; and lease
//! renewals: paced so that slow bucket writes do not fence a healthy node,
//! and bounded by the lease so that a node whose lease lapsed fences.

mod common;

use common::{eventually, get, post, req, Fleet};
use cytra::types::Scope;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

fn value(body: &str) -> i64 {
    serde_json::from_str::<serde_json::Value>(body).unwrap_or_else(|e| panic!("{e}: {body}"))["value"]
        .as_i64()
        .unwrap()
}

/// An alarm handler that calls out (an output point commits the cleared
/// alarm) and then fails is still retried.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_alarm_that_called_out_is_retried() {
    let fleet = Fleet::new(&[]).await;
    let n = fleet.node("a", |_| {}).await;
    assert_eq!(post(&n, "/counter/al/flaky-alarm").await.1, "scheduled");
    eventually("the retried alarm adds 100", Duration::from_secs(15), async || {
        value(&get(&n, "/counter/al").await.1) == 100
    })
    .await;
}

/// A KV write the namespace cannot prove durable is refused, never
/// reported as success.
#[tokio::test(flavor = "multi_thread")]
async fn an_unproven_kv_write_is_an_error() {
    let fleet = Fleet::new(&[]).await;
    let n = fleet.node("a", |c| c.followers = 0).await;
    assert_eq!(req("PUT", &n, "/kv/k", "v1").await.0, 204);
    fleet.steal(&Scope::Kv { namespace: "cache".into() }).await;
    let (s, body) = req("PUT", &n, "/kv/k", "v2").await;
    assert!(s >= 500, "an unproven KV write was acknowledged: {s} {body}");
}

/// Comments do not hide refused statements, and the host's tables are out
/// of reach.
#[tokio::test(flavor = "multi_thread")]
async fn the_sql_guard_cannot_be_bypassed() {
    let fleet = Fleet::new(&[]).await;
    let n = fleet.node("a", |_| {}).await;
    for sql in [
        "/**/COMMIT",
        "/**/ATTACH DATABASE '/tmp/cytra-escape.db' AS x",
        "-- x\nPRAGMA journal_mode=DELETE",
        "SELECT * FROM _cytra_alarm",
        "DROP TABLE _cytra_kv",
        "CREATE TABLE a(x); CREATE TABLE b(x)",
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c",
    ] {
        let (s, body) = req("POST", &n, "/counter/g/sql", sql).await;
        assert_eq!(s, 400, "{sql:?} was allowed: {body}");
    }
    assert_eq!(req("POST", &n, "/counter/g/sql", "SELECT 1").await, (200, "ok".into()));
    // The actor still works.
    assert_eq!(post(&n, "/counter/g/inc").await.1, "1");
}

/// A guest blocked in a host call (an outbound fetch to a server that never
/// answers) is cut off at the event deadline instead of holding the actor.
#[tokio::test(flavor = "multi_thread")]
async fn a_host_call_cannot_outlive_the_event_deadline() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = silent.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((s, _)) = silent.accept().await {
            held.push(s); // accept, never answer
        }
    });
    let fleet = Fleet::new(&[]).await;
    let n = fleet.node("a", |c| c.limits.event_timeout = Duration::from_secs(2)).await;
    let started = std::time::Instant::now();
    let (s, _) = get(&n, &format!("/counter/d/fetch?url=http://{addr}/")).await;
    assert!(s >= 500, "the stuck fetch did not fail: {s}");
    // Well under the 60 s client timeout: the event deadline cut it off.
    assert!(started.elapsed() < Duration::from_secs(40), "took {:?}", started.elapsed());
    // The actor serves its next event once its own deadline has passed (the
    // worker's and the actor's 2 s deadlines start a moment apart).
    let mut last = String::new();
    for _ in 0..20 {
        let (s, body) = post(&n, "/counter/d/inc").await;
        if s == 200 {
            // An attempt the worker gave up on may still have run in the
            // actor, so the count may be past 1.
            assert!(body.parse::<i64>().unwrap() >= 1, "{body}");
            return;
        }
        last = body;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("the actor never served again: {last}");
}

/// With private egress denied, an application cannot reach a private
/// address, not even through a redirect from a public-looking URL.
#[tokio::test(flavor = "multi_thread")]
async fn private_egress_is_refused_even_through_a_redirect() {
    // A local server that redirects to another local address.
    let srv = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = srv.local_addr().unwrap();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        while let Ok((mut s, _)) = srv.accept().await {
            let mut buf = [0u8; 1024];
            let _ = s.read(&mut buf).await;
            let _ = s
                .write_all(b"HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/latest/meta-data/\r\nContent-Length: 0\r\n\r\n")
                .await;
        }
    });
    let fleet = Fleet::new(&[]).await;
    let n = fleet.node("a", |c| c.deny_private_egress = true).await;
    let (s, body) = get(&n, &format!("/counter/e/fetch?url=http://{addr}/")).await;
    assert!(s >= 400 && body.contains("private"), "a private address was reachable: {s} {body}");
    // Without the flag the request goes out (and the redirect is followed
    // until it fails or answers), so local development keeps working.
    let m = fleet.node("b", |c| c.limits.event_timeout = Duration::from_secs(2)).await;
    let (_, body) = get(&m, &format!("/counter/e2/fetch?url=http://{addr}/")).await;
    assert!(!body.contains("deny_private_egress"), "{body}");
}

/// Lease writes of node `a` to the bucket: the creation and the first
/// renewal are fast, the second renewal takes 2.4 s, every later one 2.2 s.
async fn slow_lease_writes(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    static LEASE_PUTS: AtomicU32 = AtomicU32::new(0);
    if req.method() == axum::http::Method::PUT && req.uri().path() == "/fleet/nodes/a.json" {
        let ms = match LEASE_PUTS.fetch_add(1, Ordering::SeqCst) {
            0 | 1 => 0,
            2 => 2400,
            _ => 2200,
        };
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
    next.run(req).await
}

/// A fleet running examples/counter behind a wrapped local S3 router.
async fn counter_fleet(wrap: impl FnOnce(axum::Router) -> axum::Router) -> Fleet {
    let fleet = Fleet::start_behind(wrap).await;
    let config = serde_json::json!({ "name": "counter", "vars": { "GREETING_TARGET": "tests" } });
    let config: cytra::config::AppConfig = serde_json::from_value(config).unwrap();
    cytra::deploy::publish(&fleet.bucket, &fleet.engine, config, &common::example_wasm("counter"))
        .await
        .unwrap();
    fleet
}

/// With a 6 s lease renewed every 2 s, renewals that take 2.4 s and then
/// 2.2 s never let the lease lapse, as long as each renewal starts a period
/// after the previous one started (or at once, when that has passed): the
/// renewal after the 2.4 s one starts 2.4 s into the lease before it and
/// lands at 4.6 s, 1.4 s before that lease expires. Pausing a period after
/// each renewal ended instead, it would start 4.4 s in and land 0.6 s after
/// the lease expired, and the node would fence.
#[tokio::test(flavor = "multi_thread")]
async fn slow_lease_renewals_do_not_fence_a_healthy_node() {
    let fleet = counter_fleet(|r| r.layer(axum::middleware::from_fn(slow_lease_writes))).await;
    let n = fleet.node("a", |c| c.ttl = Duration::from_millis(6000)).await;
    fleet.wait_version(&n, 1).await;
    let until = tokio::time::Instant::now() + Duration::from_secs(11);
    let mut served = 0;
    while tokio::time::Instant::now() < until {
        let (status, _) = get(&n, "/counter/lease").await;
        assert!(!n.node.is_fenced(), "the node fenced itself after {served} requests");
        assert_eq!(status, 200);
        served += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(served > 3, "only {served} requests served");
}

static ARMED: AtomicBool = AtomicBool::new(false);
static SLOW_STARTED: Mutex<Option<Instant>> = Mutex::new(None);

/// The first lease renewal of node `a` after ARMED takes 5.6 s.
async fn one_slow_renewal(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    if req.method() == axum::http::Method::PUT
        && req.uri().path() == "/fleet/nodes/a.json"
        && ARMED.swap(false, Ordering::SeqCst)
    {
        *SLOW_STARTED.lock().unwrap() = Some(Instant::now());
        tokio::time::sleep(Duration::from_millis(5600)).await;
    }
    next.run(req).await
}

/// A renewal that would land only after the node's lease expired must not
/// keep the node serving. The node fences when its lease expires, with no
/// request needed to notice, and the peer that then takes its cell over is
/// the only node that answers for the cell. (Before, the late renewal was
/// accepted and the old owner went on serving the counter's old value next
/// to the new owner, with no bound.)
#[tokio::test(flavor = "multi_thread")]
async fn a_node_whose_renewal_outlives_its_lease_fences_at_expiry() {
    let fleet = counter_fleet(|r| r.layer(axum::middleware::from_fn(one_slow_renewal))).await;
    // ttl 6 s: renewals every 2 s; a takeover waits 1 s past the expiry.
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    fleet.wait_version(&a, 1).await;
    fleet.wait_version(&b, 1).await;
    // A counter that placement puts on a.
    let mut id = String::new();
    for i in 0..40 {
        id = format!("z{i}");
        assert_eq!(post(&a, &format!("/counter/{id}/inc")).await.1, "1");
        if fleet.owner(&Scope::actor("Counter", &id)).await.unwrap().node == "a" {
            break;
        }
    }
    let scope = Scope::actor("Counter", &id);
    assert_eq!(fleet.owner(&scope).await.unwrap().node, "a");
    let path = format!("/counter/{id}");

    ARMED.store(true, Ordering::SeqCst);
    let s = loop {
        if let Some(s) = *SLOW_STARTED.lock().unwrap() {
            break s;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    // The renewal before the slow one started about 2 s before it, so a's
    // lease expires at about s+4. Nothing is sent to a in between.
    tokio::time::sleep_until((s + Duration::from_millis(4600)).into()).await;
    assert!(a.node.is_fenced(), "a's lease expired at about s+4 and a has not fenced");
    // b takes the cell over once the guard band has passed.
    tokio::time::sleep_until((s + Duration::from_millis(5150)).into()).await;
    assert_eq!(post(&b, &format!("{path}/inc")).await.1, "2");
    assert_eq!(fleet.owner(&scope).await.unwrap().node, "b");
    // The slow renewal lands at s+5.6; a stays fenced and never answers for
    // the counter again, while b serves its new value.
    tokio::time::sleep_until((s + Duration::from_millis(6000)).into()).await;
    for _ in 0..3 {
        let (status, body) = get(&a, &path).await;
        assert_ne!(status, 200, "a answered for a cell it lost: {body}");
        assert!(a.node.is_fenced());
        assert_eq!(value(&get(&b, &path).await.1), 2);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
