//! Regression tests for the critique findings: alarms after outbound calls,
//! unproven KV writes, the SQL guard, and deadlines on host calls; and lease
//! renewals paced so that slow bucket writes do not fence a healthy node.

mod common;

use common::{eventually, get, post, req, Fleet};
use cytra::types::Scope;
use std::time::Duration;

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
/// renewal are fast, the second renewal takes 1.2 s, every later one 1.1 s.
async fn slow_lease_writes(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    static LEASE_PUTS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    if req.method() == axum::http::Method::PUT && req.uri().path() == "/fleet/nodes/a.json" {
        let ms = match LEASE_PUTS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
            0 | 1 => 0,
            2 => 1200,
            _ => 1100,
        };
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
    next.run(req).await
}

/// With a 3 s lease renewed every second, renewals that take 1.2 s and then
/// 1.1 s never let the lease lapse, as long as each renewal starts a period
/// after the previous one started (or at once, when that has passed).
/// Pausing a period after each one ended instead, the renewal after the
/// 1.2 s one would start 3.2 s into the lease before it and finish 0.3 s
/// after that lease expired, and the requests below would fence the node.
#[tokio::test(flavor = "multi_thread")]
async fn slow_lease_renewals_do_not_fence_a_healthy_node() {
    let fleet = Fleet::start_behind(|r| r.layer(axum::middleware::from_fn(slow_lease_writes))).await;
    let config = serde_json::json!({ "name": "counter", "vars": { "GREETING_TARGET": "tests" } });
    let config: cytra::config::AppConfig = serde_json::from_value(config).unwrap();
    cytra::deploy::publish(&fleet.bucket, &fleet.engine, config, &common::example_wasm("counter"))
        .await
        .unwrap();
    let n = fleet.node("a", |c| c.ttl = Duration::from_millis(3000)).await;
    fleet.wait_version(&n, 1).await;
    // Routed requests check the lease: keep them coming for seven seconds.
    let until = tokio::time::Instant::now() + Duration::from_secs(7);
    let mut served = 0;
    while tokio::time::Instant::now() < until {
        let (status, _) = get(&n, "/counter/lease").await;
        assert!(!n.node.is_fenced(), "the node fenced itself after {served} requests");
        assert_eq!(status, 200);
        served += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(served > 10, "only {served} requests served");
}
