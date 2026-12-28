//! Node leases, both sides of the stale-read bound: a node serves only while
//! its lease is valid (it fences at the expiry, refuses renewals that would
//! land after it, and answers nothing once fenced), and a peer deposes it
//! only when the lease had expired before the peer asked. The bucket is a
//! local S3 behind a middleware that delays or fails chosen lease requests.

mod common;

use common::{get, post, Fleet};
use cytra::types::Scope;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

fn value(body: &str) -> i64 {
    serde_json::from_str::<serde_json::Value>(body).unwrap_or_else(|e| panic!("{e}: {body}"))["value"]
        .as_i64()
        .unwrap()
}

fn is_lease(req: &axum::extract::Request, method: axum::http::Method, node: &str) -> bool {
    req.method() == method && req.uri().path() == format!("/fleet/nodes/{node}.json")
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

/// A counter that placement puts on `a`.
async fn counter_on_a(fleet: &Fleet, a: &cytra::Running, prefix: &str) -> (Scope, String) {
    for i in 0..40 {
        let id = format!("{prefix}{i}");
        assert_eq!(post(a, &format!("/counter/{id}/inc")).await.1, "1");
        let scope = Scope::actor("Counter", &id);
        if fleet.owner(&scope).await.unwrap().node == "a" {
            return (scope, format!("/counter/{id}"));
        }
    }
    panic!("no counter landed on a");
}

// ----- the owner's side -------------------------------------------------------

/// Lease writes of node `a`: the creation and the first renewal are fast;
/// the second takes 2.5 s, longer than a renewal period (2 s), so it is
/// abandoned; the later ones take 1.7 s.
async fn slow_lease_writes(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    static PUTS: AtomicU32 = AtomicU32::new(0);
    if is_lease(&req, axum::http::Method::PUT, "a") {
        let ms = match PUTS.fetch_add(1, Ordering::SeqCst) {
            0 | 1 => 0,
            2 => 2500,
            _ => 1700,
        };
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
    next.run(req).await
}

/// With a 6 s lease renewed every 2 s, renewals that take most of a period
/// keep the node alive, and one slower than a period is abandoned at the
/// period and followed at once by the next (each renewal starts a period
/// after the previous one started, not after it ended).
#[tokio::test(flavor = "multi_thread")]
async fn slow_lease_renewals_do_not_fence_a_healthy_node() {
    let fleet = counter_fleet(|r| r.layer(axum::middleware::from_fn(slow_lease_writes))).await;
    let n = fleet.node("a", |c| c.ttl = Duration::from_millis(6000)).await;
    fleet.wait_version(&n, 1).await;
    let until = tokio::time::Instant::now() + Duration::from_secs(12);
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

static FAIL_RENEWALS: AtomicBool = AtomicBool::new(false);
static LAST_GOOD_RENEWAL: Mutex<Option<Instant>> = Mutex::new(None);

/// Once FAIL_RENEWALS is set, node `a`'s lease writes fail at once (503).
async fn failing_renewals(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    if is_lease(&req, axum::http::Method::PUT, "a") {
        if FAIL_RENEWALS.load(Ordering::SeqCst) {
            return axum::response::IntoResponse::into_response((axum::http::StatusCode::SERVICE_UNAVAILABLE, "down"));
        }
        let received = Instant::now();
        let resp = next.run(req).await;
        *LAST_GOOD_RENEWAL.lock().unwrap() = Some(received);
        return resp;
    }
    next.run(req).await
}

/// The watchdog alone: renewals fail fast and no request reaches the node,
/// so neither the renewal loop nor a routed request notices the expiry;
/// the node still fences within a few hundred milliseconds of it.
#[tokio::test(flavor = "multi_thread")]
async fn the_watchdog_fences_at_expiry_with_no_request() {
    let fleet = counter_fleet(|r| r.layer(axum::middleware::from_fn(failing_renewals))).await;
    let ttl = Duration::from_millis(3000);
    let a = fleet.node("a", |c| c.ttl = ttl).await;
    // Wait for a renewal to land, then fail every later one.
    while LAST_GOOD_RENEWAL.lock().unwrap().is_none() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    FAIL_RENEWALS.store(true, Ordering::SeqCst);
    let last = LAST_GOOD_RENEWAL.lock().unwrap().unwrap();
    // The lease it wrote runs from just before `last` for one TTL.
    tokio::time::sleep_until((last + ttl - Duration::from_millis(400)).into()).await;
    assert!(!a.node.is_fenced(), "fenced before the lease expired");
    tokio::time::sleep_until((last + ttl + Duration::from_millis(350)).into()).await;
    assert!(a.node.is_fenced(), "not fenced 350 ms after the lease expired");
}

static HOLD_ANSWERS: AtomicBool = AtomicBool::new(false);
static LAST_ANSWERED: Mutex<Option<Instant>> = Mutex::new(None);

/// Once HOLD_ANSWERS is set, node `a`'s lease writes are applied at once but
/// answered 5 s later; before that, each answered one is timed.
async fn late_answers(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    if is_lease(&req, axum::http::Method::PUT, "a") {
        let hold = HOLD_ANSWERS.load(Ordering::SeqCst);
        let received = Instant::now();
        let resp = next.run(req).await;
        if hold {
            tokio::time::sleep(Duration::from_millis(5000)).await;
        } else {
            *LAST_ANSWERED.lock().unwrap() = Some(received);
        }
        return resp;
    }
    next.run(req).await
}

/// Renewals the bucket applies but answers too late do not extend the
/// node's lease: the node keeps the expiry of the last renewal it saw
/// answered, and fences there, although the record in the bucket names a
/// later expiry (which only makes peers wait longer).
#[tokio::test(flavor = "multi_thread")]
async fn renewals_answered_too_late_do_not_extend_the_lease() {
    let fleet = counter_fleet(|r| r.layer(axum::middleware::from_fn(late_answers))).await;
    let ttl = Duration::from_millis(3000);
    let a = fleet.node("a", |c| c.ttl = ttl).await;
    while LAST_ANSWERED.lock().unwrap().is_none() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    HOLD_ANSWERS.store(true, Ordering::SeqCst);
    let last = LAST_ANSWERED.lock().unwrap().unwrap();
    tokio::time::sleep_until((last + ttl + Duration::from_millis(350)).into()).await;
    assert!(a.node.is_fenced(), "renewals whose answers never came kept the node alive past its lease");
}

static LOSE_ONE: AtomicBool = AtomicBool::new(false);
static LOST: AtomicBool = AtomicBool::new(false);

/// One renewal of node a is applied at once but its answer is held 5.3 s,
/// past the renewal period (the lease is 10 s, renewed every 3.3 s).
async fn one_lost_renewal_answer(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    let hold = is_lease(&req, axum::http::Method::PUT, "a") && LOSE_ONE.swap(false, Ordering::SeqCst);
    let resp = next.run(req).await;
    if hold {
        LOST.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(5300)).await;
    }
    resp
}

/// A renewal the bucket applied in time but whose answer the node never saw
/// does not fence it: the next renewal's conditional write finds the record
/// changed, the node reads it, recognises its own renewal, adopts the record
/// and goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_renewal_answer_does_not_fence_a_healthy_node() {
    let fleet = Fleet::start_behind(|r| r.layer(axum::middleware::from_fn(one_lost_renewal_answer))).await;
    let a = fleet.node("a", |c| c.ttl = Duration::from_millis(10_000)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    LOSE_ONE.store(true, Ordering::SeqCst);
    while !LOST.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let t0 = Instant::now();
    while t0.elapsed() < Duration::from_millis(12_000) {
        assert!(!a.node.is_fenced(), "fenced {} ms after a renewal that was applied in time", t0.elapsed().as_millis());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

static ARMED: AtomicBool = AtomicBool::new(false);
static SLOW_STARTED: Mutex<Option<Instant>> = Mutex::new(None);

/// Once ARMED, every lease write of node `a` is held 5.6 s before it
/// reaches the bucket (past a renewal period, so the node abandons each).
async fn slow_renewals(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    if is_lease(&req, axum::http::Method::PUT, "a") && ARMED.load(Ordering::SeqCst) {
        SLOW_STARTED.lock().unwrap().get_or_insert_with(Instant::now);
        tokio::time::sleep(Duration::from_millis(5600)).await;
    }
    next.run(req).await
}

/// A node whose renewals stop landing fences at its expiry and never
/// answers for its cells again, while the peer that took one over serves
/// it. (Before, a renewal applied after the expiry was accepted, and the old
/// owner served the counter's old value next to the new owner, with no
/// bound.)
#[tokio::test(flavor = "multi_thread")]
async fn a_node_whose_renewals_stop_landing_fences_and_stays_silent() {
    let fleet = counter_fleet(|r| r.layer(axum::middleware::from_fn(slow_renewals))).await;
    // ttl 6 s: renewals every 2 s; a takeover waits 1 s past the expiry.
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    fleet.wait_version(&a, 1).await;
    fleet.wait_version(&b, 1).await;
    let (scope, path) = counter_on_a(&fleet, &a, "z").await;
    ARMED.store(true, Ordering::SeqCst);
    let s = loop {
        if let Some(s) = *SLOW_STARTED.lock().unwrap() {
            break s;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    // The last renewal that landed started at most 2 s before s, so a's
    // lease expires by about s+4.
    let deadline = s + Duration::from_millis(4600);
    while !a.node.is_fenced() {
        assert!(Instant::now() < deadline, "a had not fenced 4.6 s after its renewals stopped landing");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // b takes the cell over once a's lease and the guard band have passed.
    let mut taken = false;
    for _ in 0..40 {
        let (st, body) = post(&b, &format!("{path}/inc")).await;
        if st == 200 && body == "2" {
            taken = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(taken, "b never took the counter over");
    assert_eq!(fleet.owner(&scope).await.unwrap().node, "b");
    for _ in 0..3 {
        let (status, body) = get(&a, &path).await;
        assert_ne!(status, 200, "a answered for a cell it lost: {body}");
        assert!(a.node.is_fenced());
        assert_eq!(value(&get(&b, &path).await.1), 2);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// An HTTP server that answers every request after 1.5 s.
async fn slow_server() -> std::net::SocketAddr {
    let app = axum::Router::new().fallback(|| async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        "slow"
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    addr
}

/// Fencing stops answers, not just new events: an event that was running
/// when the node fenced finishes, but its answer is not sent (the node is
/// not a process that exits on fence here, as an embedder's might not be).
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_node_does_not_answer_an_event_it_was_running() {
    let slow = slow_server().await;
    let fleet = counter_fleet(|r| r).await;
    let a = fleet.node("a", |c| c.exit_on_fence = false).await;
    fleet.wait_version(&a, 1).await;
    assert_eq!(post(&a, "/counter/f/inc").await.0, 200);
    let a2 = a.public_addr;
    let pending = tokio::spawn(async move {
        let r = reqwest::get(format!("http://{a2}/counter/f/fetch?url=http://{slow}/")).await.unwrap();
        (r.status().as_u16(), r.text().await.unwrap())
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    a.node.fence("test");
    let (status, body) = pending.await.unwrap();
    assert_ne!(status, 200, "a fenced node answered: {body}");
}

// ----- the peer's side --------------------------------------------------------

static SLOW_READS: AtomicBool = AtomicBool::new(false);

/// While SLOW_READS, the answer to a read of node a's lease is held 7.5 s
/// (the read itself is served at once; lease writes are untouched).
async fn slow_lease_reads(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    let hold = is_lease(&req, axum::http::Method::GET, "a") && SLOW_READS.load(Ordering::SeqCst);
    let resp = next.run(req).await;
    if hold {
        tokio::time::sleep(Duration::from_millis(7500)).await;
    }
    resp
}

/// A slow read of a healthy owner's lease does not depose it: the peer
/// judges the lease by its clock before the read (and gives up on a read
/// that takes too long), so at no moment do two nodes answer for the cell
/// with different values. (Before, the peer compared the lease with its
/// clock after the 7.5 s answer, took the cell over, and the old owner,
/// whose renewals all landed, kept serving the old value.)
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_lease_read_does_not_depose_a_healthy_owner() {
    let fleet = counter_fleet(|r| r.layer(axum::middleware::from_fn(slow_lease_reads))).await;
    let a = fleet.node("a", |_| {}).await; // ttl 6 s
    let b = fleet.node("b", |_| {}).await;
    fleet.wait_version(&a, 1).await;
    fleet.wait_version(&b, 1).await;
    let (scope, path) = counter_on_a(&fleet, &a, "y").await;

    SLOW_READS.store(true, Ordering::SeqCst);
    let _ = post(&b, &format!("{path}/inc")).await;
    SLOW_READS.store(false, Ordering::SeqCst);
    assert!(!a.node.is_fenced(), "a fenced (its renewals were not delayed)");
    assert_eq!(fleet.owner(&scope).await.unwrap().node, "a", "b deposed a healthy owner");
    for _ in 0..10 {
        let (sa, ba) = get(&a, &path).await;
        let (sb, bb) = get(&b, &path).await;
        assert!(!(sa == 200 && sb == 200 && value(&ba) != value(&bb)), "two nodes answer for the cell: a {ba}, b {bb}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// A node id restarted while its previous session still holds a valid
/// lease waits that lease out (plus the guard band) before claiming the id,
/// and a node id whose previous session keeps renewing is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_waits_out_the_previous_sessions_lease() {
    let fleet = counter_fleet(|r| r).await;
    // Long enough that a loaded machine does not let the old lease lapse
    // while the new session waits (that would be a correct start).
    let ttl = Duration::from_millis(5000);
    let old = fleet.node("a", |c| c.ttl = ttl).await;
    // The previous session is alive and renewing: the new one gives up.
    let t0 = Instant::now();
    let err = fleet.try_node("a", |c| c.ttl = ttl).await.err().expect("a second live session for the same node id");
    assert!(err.to_string().contains("live session"), "{err:#}");
    assert!(t0.elapsed() >= ttl * 3, "gave up after {:?}", t0.elapsed());
    // It stops renewing (as a hung or killed process would): the new
    // session starts once the old lease and the guard band have passed.
    old.node.fence("test");
    let fenced = Instant::now();
    let new = fleet.node("a", |c| c.ttl = ttl).await;
    assert!(fenced.elapsed() >= Duration::from_millis(900), "claimed after {:?}", fenced.elapsed());
    assert!(fenced.elapsed() <= ttl + Duration::from_millis(1500), "claimed after {:?}", fenced.elapsed());
    assert!(!new.node.is_fenced());
}

// ----- round 3 ------------------------------------------------------------------

static HOLD_TOMBSTONE: AtomicBool = AtomicBool::new(false);
static TOMBSTONE_HELD: AtomicBool = AtomicBool::new(false);
static RELEASE_TOMBSTONE: AtomicBool = AtomicBool::new(false);
static TOMBSTONE_STATUS: AtomicU32 = AtomicU32::new(0);

/// While HOLD_TOMBSTONE, the release of node a's lease (a write with
/// `expires_ms` 0) is held until RELEASE_TOMBSTONE, then forwarded to the
/// bucket by a task of its own, which goes on after the old session gave
/// up waiting; the bucket's answer is recorded in TOMBSTONE_STATUS.
async fn slow_release(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    if !is_lease(&req, axum::http::Method::PUT, "a") {
        return next.run(req).await;
    }
    let (parts, body) = req.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
    let req = axum::extract::Request::from_parts(parts, axum::body::Body::from(bytes.clone()));
    let tombstone = String::from_utf8_lossy(&bytes).contains("\"expires_ms\":0");
    if !(tombstone && HOLD_TOMBSTONE.swap(false, Ordering::SeqCst)) {
        return next.run(req).await;
    }
    TOMBSTONE_HELD.store(true, Ordering::SeqCst);
    let forward = tokio::spawn(async move {
        let until = Instant::now() + Duration::from_secs(60);
        while !RELEASE_TOMBSTONE.load(Ordering::SeqCst) && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let resp = next.run(req).await;
        TOMBSTONE_STATUS.store(resp.status().as_u16() as u32, Ordering::SeqCst);
        resp
    });
    forward.await.unwrap()
}

/// The previous session's graceful shutdown releases only its own lease.
/// Its release reaches the bucket after a new session of the same node id
/// claimed the id: it is conditional on the old record, so the bucket
/// refuses it (412), and the new session keeps its lease and its cells,
/// served by one node only. (Before, the old session deleted the record
/// unconditionally, peers took the new session's cells at once, and both
/// answered.)
#[tokio::test(flavor = "multi_thread")]
async fn a_late_release_by_the_old_session_leaves_the_new_sessions_lease() {
    let fleet = counter_fleet(|r| r.layer(axum::middleware::from_fn(slow_release))).await;
    let ttl = Duration::from_millis(3000);
    let old = fleet.node("a", |c| c.ttl = ttl).await;
    let b = fleet.node("b", |c| c.ttl = ttl).await;
    fleet.wait_version(&old, 1).await;
    fleet.wait_version(&b, 1).await;
    HOLD_TOMBSTONE.store(true, Ordering::SeqCst);
    old.node.shutdown().await; // gives up on the held release after 2 s
    assert!(TOMBSTONE_HELD.load(Ordering::SeqCst), "the old session did not try to release its lease");
    // The node id restarts: it waits out the old lease and claims the id.
    let new = fleet.node("a", |c| c.ttl = ttl).await;
    fleet.wait_version(&new, 1).await;
    let (scope, path) = counter_on_a(&fleet, &new, "q").await;
    // Now the old release reaches the bucket.
    RELEASE_TOMBSTONE.store(true, Ordering::SeqCst);
    let until = Instant::now() + Duration::from_secs(10);
    while TOMBSTONE_STATUS.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < until, "the held release never reached the bucket");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(TOMBSTONE_STATUS.load(Ordering::SeqCst), 412, "the old session's release applied over the new lease");
    let rec = fleet.bucket.get_json::<cytra::types::NodeLease>("nodes/a.json").await.unwrap().map(|(l, _)| l);
    assert!(rec.as_ref().is_some_and(|l| l.expires_ms > 0), "the new lease is gone: {:?}", rec.map(|l| l.expires_ms));
    let t0 = Instant::now();
    while t0.elapsed() < Duration::from_secs(3) {
        let (sa, ba) = get(&new, &path).await;
        let (sb, bb) = get(&b, &path).await;
        assert!(!(sa == 200 && sb == 200 && value(&ba) != value(&bb)), "two nodes answer for the cell: a {ba}, b {bb}");
        assert!(!new.node.is_fenced(), "the new session fenced");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(fleet.owner(&scope).await.unwrap().node, "a");
}

/// A graceful shutdown stops serving first: an event still running when it
/// starts is not answered (it fails, saying so), and new requests are
/// refused. Nothing is answered after the node let go of its cells.
#[tokio::test(flavor = "multi_thread")]
async fn a_graceful_shutdown_fails_the_events_it_interrupts_clearly() {
    let slow = slow_server().await;
    let fleet = counter_fleet(|r| r).await;
    let a = fleet.node("a", |_| {}).await;
    fleet.wait_version(&a, 1).await;
    assert_eq!(post(&a, "/counter/g/inc").await.0, 200);
    let a2 = a.public_addr;
    let pending = tokio::spawn(async move {
        let r = reqwest::get(format!("http://{a2}/counter/g/fetch?url=http://{slow}/")).await.unwrap();
        (r.status().as_u16(), r.text().await.unwrap())
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    let n = a.node.clone();
    let shutdown = tokio::spawn(async move { n.shutdown().await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (refused, _) = post(&a, "/counter/g/inc").await;
    assert_ne!(refused, 200, "a stopping node took new work");
    let (status, body) = pending.await.unwrap();
    assert!(status >= 500 && body.contains("fenced"), "an interrupted event got {status}: {body}");
    shutdown.await.unwrap();
    assert!(a.node.resident().is_empty());
}

static HOLD_OWN: AtomicBool = AtomicBool::new(false);
static OWN_HELD: AtomicU32 = AtomicU32::new(0);
static OWN_RELEASE: AtomicBool = AtomicBool::new(false);

/// While HOLD_OWN, reads of the ownership records of the `orph` counters
/// (a dispatch's placement read) wait for OWN_RELEASE.
async fn hold_own_reads(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    let p = req.uri().path().to_string();
    if req.method() == axum::http::Method::GET && p.contains("orph") && p.ends_with("own.json") && HOLD_OWN.load(Ordering::SeqCst) {
        OWN_HELD.fetch_add(1, Ordering::SeqCst);
        let until = Instant::now() + Duration::from_secs(30);
        while !OWN_RELEASE.load(Ordering::SeqCst) && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    next.run(req).await
}

/// Dispatches admitted before a graceful shutdown (here held in their
/// placement read) and arriving after it began spawn no cell: when the
/// shutdown returns, no cell is resident on the node and no ownership
/// record still names it. (Before, such cells were spawned during the
/// drain, never stopped, and the release handed them to peers while they
/// were still resident.)
#[tokio::test(flavor = "multi_thread")]
async fn no_cell_is_left_resident_after_a_graceful_shutdown() {
    let slow = slow_server().await;
    let fleet = counter_fleet(|r| r.layer(axum::middleware::from_fn(hold_own_reads))).await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |c| c.max_resident = 1).await;
    fleet.wait_version(&a, 1).await;
    fleet.wait_version(&b, 1).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    // b holds one cell and is full (as a sees it after b's next renewal), so
    // placement keeps the new cells on a.
    let mut on_b = false;
    for i in 0..40 {
        post(&b, &format!("/counter/fill{i}/inc")).await;
        if fleet.owner(&Scope::actor("Counter", &format!("fill{i}"))).await.unwrap().node == "b" {
            on_b = true;
            break;
        }
    }
    assert!(on_b, "no counter landed on b");
    tokio::time::sleep(Duration::from_millis(3000)).await;
    // An event that keeps the shutdown's drain busy for a while.
    let (_g, gpath) = counter_on_a(&fleet, &a, "g").await;
    let a2 = a.public_addr;
    let pending = tokio::spawn(async move { reqwest::get(format!("http://{a2}{gpath}/fetch?url=http://{slow}/")).await.map(|r| r.status().as_u16()) });
    tokio::time::sleep(Duration::from_millis(300)).await;
    HOLD_OWN.store(true, Ordering::SeqCst);
    let n = 24u32;
    let reqs: Vec<_> = (0..n)
        .map(|i| tokio::spawn(async move { reqwest::get(format!("http://{a2}/counter/orph{i}")).await.map(|r| r.status().as_u16()) }))
        .collect();
    let until = Instant::now() + Duration::from_secs(10);
    while OWN_HELD.load(Ordering::SeqCst) < n {
        assert!(Instant::now() < until, "only {} placement reads held", OWN_HELD.load(Ordering::SeqCst));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let node = a.node.clone();
    let shutdown = tokio::spawn(async move { node.shutdown().await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    HOLD_OWN.store(false, Ordering::SeqCst);
    OWN_RELEASE.store(true, Ordering::SeqCst);
    for r in reqs {
        let _ = r.await.unwrap();
    }
    let _ = pending.await.unwrap();
    shutdown.await.unwrap();
    assert!(a.node.resident().is_empty(), "cells resident on the stopped node: {:?}", a.node.resident());
    for i in 0..n {
        let s = Scope::actor("Counter", &format!("orph{i}"));
        if let Some(rec) = fleet.owner(&s).await {
            assert!(rec.node != "a" || rec.released(), "orph{i} is still owned by the stopped node");
        }
    }
}

static HOLD_GHOST_READ: AtomicBool = AtomicBool::new(false);
static GHOST_READ_HELD: AtomicBool = AtomicBool::new(false);

/// While HOLD_GHOST_READ, the first read of node ghost's lease is answered
/// with the record as it was when the request arrived, 1.5 s later (under
/// the 2 s at which a takeover gives up on a read).
async fn slow_ghost_read(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    let hold = is_lease(&req, axum::http::Method::GET, "ghost") && HOLD_GHOST_READ.swap(false, Ordering::SeqCst);
    let resp = next.run(req).await;
    if hold {
        GHOST_READ_HELD.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(1500)).await;
    }
    resp
}

/// The clock before the read decides, on its own: an owner's lease that
/// had 300 ms left when a peer asked, and that the owner renewed while the
/// answer (the old record) was on its way for 1.5 s, does not get the owner
/// deposed. Judged by the clock after the answer, the old record looked
/// expired past the guard band, and the peer took the cell over.
#[tokio::test(flavor = "multi_thread")]
async fn a_lease_renewed_during_a_slow_read_still_counts() {
    let fleet = counter_fleet(|r| r.layer(axum::middleware::from_fn(slow_ghost_read))).await;
    let b = fleet.node("b", |_| {}).await;
    fleet.wait_version(&b, 1).await;
    // A counter, then released by a graceful shutdown and handed to "ghost"
    // (session "s"), whose lease is about to expire.
    assert_eq!(post(&b, "/counter/gh/inc").await.1, "1");
    b.node.shutdown().await;
    let scope = Scope::actor("Counter", "gh");
    fleet.steal(&scope).await;
    let epoch = fleet.owner(&scope).await.unwrap().epoch;
    let lease = |expires_ms: i64| cytra::types::NodeLease {
        node: "ghost".into(),
        session: "s".into(),
        advertise: "127.0.0.1:1".into(),
        expires_ms,
        started_ms: 0,
        resident_cells: 1,
        capacity: 0,
        starting: false,
        disk: None,
    };
    let now = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    // No tick: its peer refresh would read the ghost's lease too, and take the hold.
    let c = fleet.node("c", |n| n.tick = Duration::from_secs(3600)).await;
    fleet.wait_version(&c, 1).await;
    fleet.bucket.put_json("nodes/ghost.json", &lease(now() + 300)).await.unwrap();
    HOLD_GHOST_READ.store(true, Ordering::SeqCst);
    let c2 = c.public_addr;
    let request = tokio::spawn(async move { reqwest::get(format!("http://{c2}/counter/gh")).await.map(|r| r.status().as_u16()) });
    let until = Instant::now() + Duration::from_secs(30);
    while !GHOST_READ_HELD.load(Ordering::SeqCst) {
        assert!(Instant::now() < until, "c never read the ghost's lease");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // The owner renews in time, while the old record is on its way.
    fleet.bucket.put_json("nodes/ghost.json", &lease(now() + 60_000)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let rec = fleet.owner(&scope).await.unwrap();
    assert_eq!((rec.node.as_str(), rec.epoch), ("ghost", epoch), "c deposed an owner that renewed in time");
    request.abort();
}
