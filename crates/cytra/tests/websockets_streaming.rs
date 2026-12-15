//! WebSockets (hibernatable, fleet-routed) and streamed bodies, end to end
//! on in-process fleets running examples/chat.

mod common;

use bytes::Bytes;
use common::{eventually, get, Fleet};
use futures_util::{SinkExt, StreamExt};
use cytra::types::Scope;
use cytra::Running;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

const MB: u64 = 1 << 20;
/// The buffered-body cap cytra had before streaming.
const OLD_CAP: u64 = 100 * MB;

async fn chat() -> Fleet {
    Fleet::with_app("chat", serde_json::json!({ "name": "chat" })).await
}

async fn connect(n: &Running, room: &str, user: &str) -> Ws {
    let url = format!("ws://{}/room/{room}/ws?user={user}", n.public_addr);
    let (ws, resp) = tokio_tungstenite::connect_async(url).await.expect("websocket upgrade");
    assert_eq!(resp.status().as_u16(), 101);
    ws
}

async fn send(ws: &mut Ws, text: &str) {
    ws.send(Message::text(text)).await.unwrap();
}

/// The next message, skipping control frames.
async fn next(ws: &mut Ws, within: Duration) -> Option<Message> {
    tokio::time::timeout(within, async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                Some(Ok(m)) => return Some(m),
                _ => return None,
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no message within {within:?}"))
}

async fn recv(ws: &mut Ws) -> String {
    match next(ws, Duration::from_secs(20)).await {
        Some(Message::Text(t)) => t.to_string(),
        other => panic!("expected a text message, got {other:?}"),
    }
}

async fn json(n: &Running, path: &str) -> serde_json::Value {
    let (s, body) = get(n, path).await;
    assert_eq!(s, 200, "{body}");
    serde_json::from_str(&body).unwrap()
}

fn pattern(i: u64) -> u8 {
    (i % 251) as u8
}

fn pattern_sum(n: u64) -> u64 {
    let full: u64 = (0..251).sum();
    (n / 251) * full + (0..n % 251).sum::<u64>()
}

/// A lazily generated pattern body of `size` bytes.
fn pattern_stream(size: u64) -> impl futures_util::Stream<Item = std::io::Result<Bytes>> + Send + 'static {
    const CHUNK: u64 = 256 << 10;
    futures_util::stream::unfold(0u64, move |off| async move {
        if off >= size {
            return None;
        }
        let n = (size - off).min(CHUNK);
        let chunk: Vec<u8> = (off..off + n).map(pattern).collect();
        Some((Ok(Bytes::from(chunk)), off + n))
    })
}

/// Read a response body as a stream, checking the pattern. Returns its size.
async fn check_pattern(resp: reqwest::Response) -> u64 {
    let mut off = 0u64;
    let mut s = resp.bytes_stream();
    while let Some(chunk) = s.next().await {
        let chunk = chunk.expect("body chunk");
        for (j, b) in chunk.iter().enumerate() {
            assert_eq!(*b, pattern(off + j as u64), "byte {}", off + j as u64);
        }
        off += chunk.len() as u64;
    }
    off
}

/// Peak resident memory of this process, in bytes.
fn peak_rss() -> u64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    let v = ru.ru_maxrss as u64;
    if cfg!(target_os = "macos") {
        v
    } else {
        v * 1024
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn chat_room_across_two_nodes_with_tags() {
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;

    // Two clients on two edge nodes, one room actor.
    let mut alice = connect(&a, "lobby", "alice").await;
    let mut bob = connect(&b, "lobby", "bob").await;
    assert_eq!(json(&a, "/room/lobby/members").await, serde_json::json!(["alice", "bob"]));

    send(&mut alice, "hello").await;
    assert_eq!(recv(&mut alice).await, "alice: hello");
    assert_eq!(recv(&mut bob).await, "alice: hello");

    // Tags: a private message reaches only the sockets tagged "alice".
    send(&mut bob, "/to alice psst").await;
    assert_eq!(recv(&mut alice).await, "bob (private): psst");
    send(&mut bob, "hi all").await;
    assert_eq!(recv(&mut bob).await, "bob: hi all", "bob must not get the private message");
    assert_eq!(recv(&mut alice).await, "bob: hi all");

    // Binary messages.
    alice.send(Message::binary(vec![1u8, 2, 3])).await.unwrap();
    match next(&mut alice, Duration::from_secs(20)).await {
        Some(Message::Binary(b)) => assert_eq!(&b[..], &[1, 2, 3]),
        other => panic!("expected binary echo, got {other:?}"),
    }
    assert_eq!(get(&b, "/room/lobby/history").await.1, "2");

    // Exactly one node runs the room.
    let scope = Scope::actor("Room", "lobby");
    assert!(a.node.resident().contains(&scope) ^ b.node.resident().contains(&scope));

    // The room closes bob's socket: a close frame with its code, and no
    // close event for a close the actor made.
    send(&mut bob, "/bye").await;
    match next(&mut bob, Duration::from_secs(20)).await {
        Some(Message::Close(Some(f))) => assert_eq!(u16::from(f.code), 1000),
        other => panic!("expected a close frame, got {other:?}"),
    }
    eventually("bob gone", Duration::from_secs(10), async || {
        json(&a, "/room/lobby/members").await == serde_json::json!(["alice"])
    })
    .await;

    // A client close becomes a close event with the client's code.
    alice
        .close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "done".into(),
        }))
        .await
        .unwrap();
    eventually("close event", Duration::from_secs(10), async || {
        json(&b, "/room/lobby/closes").await == serde_json::json!([{ "user": "alice", "code": 1000, "clean": true }])
    })
    .await;
    assert_eq!(json(&b, "/room/lobby/members").await, serde_json::json!([]));
    a.node.shutdown().await;
    b.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn attachments_survive_hibernation() {
    let fleet = chat().await;
    let a = fleet.node("a", |c| c.idle_evict = Duration::from_millis(300)).await;
    let mut alice = connect(&a, "h", "alice").await;

    send(&mut alice, "whoami").await;
    let first: serde_json::Value = serde_json::from_str(&recv(&mut alice).await).unwrap();
    assert_eq!(first["user"], "alice");
    assert_eq!(first["handled"], 2, "accept + whoami on one instance");
    send(&mut alice, "/nick alicia").await;

    // The room is evicted and its ownership released while the socket
    // stays open on the edge.
    let scope = Scope::actor("Room", "h");
    eventually("eviction", Duration::from_secs(10), async || a.node.resident().is_empty()).await;
    eventually("release", Duration::from_secs(10), async || {
        fleet.owner(&scope).await.map(|r| r.node.is_empty()) == Some(true)
    })
    .await;
    assert_eq!(a.node.ws.len(), 1);

    // The next message wakes a fresh instance; the attachment survived.
    send(&mut alice, "whoami").await;
    let after: serde_json::Value = serde_json::from_str(&recv(&mut alice).await).unwrap();
    assert_eq!(after["user"], "alicia");
    assert_eq!(after["joined_ms"], first["joined_ms"]);
    assert_eq!(after["handled"], 1, "a new instance after hibernation");
    send(&mut alice, "back").await;
    assert_eq!(recv(&mut alice).await, "alicia: back");
    a.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn owner_failover_keeps_sockets_open() {
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    let c = fleet.node("c", |_| {}).await;

    // Placement chooses the room's owner; the clients are on the other two
    // nodes.
    assert_eq!(json(&c, "/room/f/members").await, serde_json::json!([]));
    let scope = Scope::actor("Room", "f");
    let before = fleet.owner(&scope).await.unwrap();
    let nodes = [&a, &b, &c];
    let owner = *nodes.iter().find(|n| n.node.cfg.node_id == before.node).unwrap();
    let edges: Vec<&Running> = nodes.iter().copied().filter(|n| n.node.cfg.node_id != before.node).collect();
    assert!(owner.node.resident().contains(&scope));
    let mut alice = connect(edges[0], "f", "alice").await;
    let mut bob = connect(edges[1], "f", "bob").await;
    send(&mut alice, "one").await;
    assert_eq!(recv(&mut alice).await, "alice: one");
    assert_eq!(recv(&mut bob).await, "alice: one");

    // The owner dies. The sockets stay open on their edges; the next
    // message waits out the owner's lease and reaches the new owner.
    owner.node.fence("test crash");
    send(&mut bob, "two").await;
    assert_eq!(recv(&mut bob).await, "bob: two");
    assert_eq!(recv(&mut alice).await, "bob: two");
    let after = fleet.owner(&scope).await.unwrap();
    assert!(edges.iter().any(|n| n.node.cfg.node_id == after.node), "new owner {}", after.node);
    assert!(after.epoch > before.epoch);

    // Connection metadata moved with the actor's database.
    send(&mut alice, "whoami").await;
    let who: serde_json::Value = serde_json::from_str(&recv(&mut alice).await).unwrap();
    assert_eq!(who["user"], "alice");
    assert_eq!(json(edges[0], "/room/f/members").await, serde_json::json!(["alice", "bob"]));
    for n in edges {
        n.node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_node_death_closes_its_sockets_and_tells_the_actor() {
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;

    // Placement chooses the room's owner (b below); bob's edge is the
    // owner, alice's the other node (a below).
    assert_eq!(json(&a, "/room/e/members").await, serde_json::json!([]));
    let scope = Scope::actor("Room", "e");
    let owner = fleet.owner(&scope).await.unwrap().node;
    let (a, b) = if owner == "b" { (a, b) } else { (b, a) };
    assert!(b.node.resident().contains(&scope));
    let mut bob = connect(&b, "e", "bob").await;
    let mut alice = connect(&a, "e", "alice").await;
    send(&mut alice, "x").await;
    assert_eq!(recv(&mut bob).await, "alice: x");
    assert_eq!(recv(&mut alice).await, "alice: x");

    // The edge node dies: its client connections close.
    a.node.fence("edge crash");
    match next(&mut alice, Duration::from_secs(10)).await {
        None | Some(Message::Close(_)) => {}
        Some(m) => panic!("expected the connection to close, got {m:?}"),
    }

    // The room learns it when a send to a fails: a close event (1006).
    send(&mut bob, "anyone?").await;
    assert_eq!(recv(&mut bob).await, "bob: anyone?");
    eventually("close event for alice", Duration::from_secs(10), async || {
        json(&b, "/room/e/closes").await == serde_json::json!([{ "user": "alice", "code": 1006, "clean": false }])
    })
    .await;
    assert_eq!(json(&b, "/room/e/members").await, serde_json::json!(["bob"]));
    assert_eq!(recv(&mut bob).await, "* alice left");
    b.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn websocket_send_waits_for_the_output_gate() {
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let mut alice = connect(&a, "g", "alice").await;
    send(&mut alice, "before").await;
    assert_eq!(recv(&mut alice).await, "alice: before");

    // Another owner takes the record (what a partitioned node would see).
    let scope = Scope::actor("Room", "g");
    fleet.steal(&scope).await;

    // The message handler writes, then broadcasts. The write cannot be
    // proven durable, so the broadcast must never leave the node.
    send(&mut alice, "secret").await;
    // No message may arrive; the connection may be closed (1011: the actor
    // could not acknowledge the message), which reveals nothing.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while let Ok(Some(frame)) = tokio::time::timeout_at(deadline, alice.next()).await {
        match frame {
            Ok(tokio_tungstenite::tungstenite::Message::Close(f)) => {
                assert_eq!(f.map(|f| u16::from(f.code)), Some(1011));
                break;
            }
            Ok(tokio_tungstenite::tungstenite::Message::Text(t)) => panic!("the broadcast left the node: {t}"),
            Ok(tokio_tungstenite::tungstenite::Message::Binary(b)) => panic!("the broadcast left the node: {b:?}"),
            Ok(_) => {}
            Err(_) => break,
        }
    }
    assert!(!a.node.resident().contains(&scope), "a fenced cell stops");
    a.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn streamed_response_waits_for_the_output_gate() {
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let client = reqwest::Client::new();
    let url = format!("http://{}/room/s/blob?size=100000", a.public_addr);
    let r = client.get(&url).send().await.unwrap();
    assert_eq!(r.status().as_u16(), 200);
    assert_eq!(r.headers()["x-downloads"], "1");
    assert_eq!(check_pattern(r).await, 100_000);

    fleet.steal(&Scope::actor("Room", "s")).await;
    // The actor writes, then starts the stream: the head waits for the
    // durability proof, which fails. No byte of the blob is released.
    let r = client.get(&url).send().await.unwrap();
    assert_eq!(r.status().as_u16(), 503);
    assert!(r.headers().get("x-downloads").is_none());
    let body = r.text().await.unwrap();
    assert!(body.contains("not acknowledged"), "{body}");
    a.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn large_streamed_response_through_a_peer_hop() {
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    // b owns the room; the client asks a, so the body crosses nodes.
    assert_eq!(get(&b, "/room/big/history").await.1, "0");
    assert!(b.node.resident().contains(&Scope::actor("Room", "big")));

    let size = 300 * MB;
    let rss_before = peak_rss();
    let r = reqwest::get(format!("http://{}/room/big/blob?size={size}", a.public_addr))
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 200);
    assert_eq!(r.headers()["x-downloads"], "1");
    let got = check_pattern(r).await;
    assert_eq!(got, size);
    assert!(got > OLD_CAP);
    // The actor generated it in a 128 MB instance, and no node buffered it.
    let grew = peak_rss().saturating_sub(rss_before);
    assert!(grew < 200 * MB, "peak memory grew by {} MB", grew / MB);
    a.node.shutdown().await;
    b.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn streamed_upload_through_a_peer_hop() {
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    assert_eq!(get(&b, "/room/up/history").await.1, "0");
    let client = reqwest::Client::new();

    // Worker on a -> actor on b, request body streamed across the hop.
    let size = 150 * MB;
    let r = client
        .post(format!("http://{}/room/up/upload", a.public_addr))
        .body(reqwest::Body::wrap_stream(pattern_stream(size)))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 200);
    assert_eq!(r.text().await.unwrap(), format!("bytes={size} sum={}", pattern_sum(size)));

    // The worker itself reading a body larger than the old cap.
    let size = 120 * MB;
    let r = client
        .post(format!("http://{}/upload", a.public_addr))
        .body(reqwest::Body::wrap_stream(pattern_stream(size)))
        .send()
        .await
        .unwrap();
    assert_eq!(r.text().await.unwrap(), format!("bytes={size} sum={}", pattern_sum(size)));
    a.node.shutdown().await;
    b.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn outbound_fetch_timeout() {
    // An origin that answers at once on /fast, after 5 s on /slow, and on
    // /drip sends its head at once and the body after 5 s.
    let origin = axum::Router::new()
        .route("/fast", axum::routing::get(|| async { "quick" }))
        .route(
            "/slow",
            axum::routing::get(|| async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                "late"
            }),
        )
        .route(
            "/drip",
            axum::routing::get(|| async {
                let body = futures_util::stream::once(async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    Ok::<_, std::io::Error>(Bytes::from_static(b"late body"))
                });
                axum::body::Body::from_stream(body)
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin_addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, origin).await.unwrap() });

    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;

    let (s, body) = get(&a, &format!("/fetch-within?url=http://{origin_addr}/fast&ms=2000")).await;
    assert_eq!((s, body.as_str()), (200, "status=200 body=quick"));

    // The timeout covers the head ...
    let started = std::time::Instant::now();
    let (s, body) = get(&a, &format!("/fetch-within?url=http://{origin_addr}/slow&ms=300")).await;
    assert_eq!(s, 200, "{body}");
    assert!(body.starts_with("timeout=true error=timeout:"), "{body}");
    assert!(started.elapsed() < Duration::from_secs(3), "took {:?}", started.elapsed());

    // ... and the body.
    let started = std::time::Instant::now();
    let (s, body) = get(&a, &format!("/fetch-within?url=http://{origin_addr}/drip&ms=300")).await;
    assert_eq!(s, 200, "{body}");
    assert!(body.starts_with("timeout=true error=timeout:"), "{body}");
    assert!(started.elapsed() < Duration::from_secs(3), "took {:?}", started.elapsed());

    // A refused connection is an error, not a timeout.
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
    let (s, body) = get(&a, &format!("/fetch-within?url=http://{closed}/x&ms=2000")).await;
    assert_eq!(s, 200, "{body}");
    assert!(body.starts_with("timeout=false error="), "{body}");
    a.node.shutdown().await;
}

/// A timeout at or past what is left of the event deadline is cut to that
/// remainder (less a margin) and still reports a timeout the guest can act
/// on, instead of the event trapping at the deadline.
#[tokio::test(flavor = "multi_thread")]
async fn outbound_fetch_timeout_never_outlives_the_event_deadline() {
    let origin = axum::Router::new().route(
        "/slow",
        axum::routing::get(|| async {
            tokio::time::sleep(Duration::from_secs(20)).await;
            "late"
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, origin).await.unwrap() });

    let fleet = chat().await;
    let a = fleet.node("a", |c| c.limits.event_timeout = Duration::from_secs(2)).await;
    for ms in [2000, 5000] {
        let started = std::time::Instant::now();
        let (s, body) = get(&a, &format!("/fetch-within?url=http://{addr}/slow&ms={ms}")).await;
        assert_eq!(s, 200, "ms={ms}: {body}");
        assert!(body.starts_with("timeout=true error=timeout:"), "ms={ms}: {body}");
        assert!(body.contains("the rest of the event's deadline"), "ms={ms}: {body}");
        assert!(started.elapsed() < Duration::from_secs(2), "ms={ms}: took {:?}", started.elapsed());
    }
    a.node.shutdown().await;
}

/// After a fetch cut to the event's deadline, the next one in the same event
/// has less than the margin left: it is refused before anything is sent.
#[tokio::test(flavor = "multi_thread")]
async fn outbound_fetch_with_no_time_left_is_refused_unsent() {
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let origin = axum::Router::new().route(
        "/slow",
        axum::routing::get(move || {
            let h = h.clone();
            async move {
                h.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_secs(20)).await;
                "late"
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, origin).await.unwrap() });

    let fleet = chat().await;
    let a = fleet.node("a", |c| c.limits.event_timeout = Duration::from_secs(2)).await;
    let (s, body) = get(&a, &format!("/fetch-twice?url=http://{addr}/slow&ms=5000")).await;
    assert_eq!(s, 200, "{body}");
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines.len(), 2, "{body}");
    assert!(lines[0].starts_with("timeout=true error=timeout:") && lines[0].contains("deadline"), "{body}");
    assert!(lines[1].starts_with("timeout=true error=timeout:") && lines[1].contains("nothing was sent"), "{body}");
    assert_eq!(hits.load(Ordering::SeqCst), 1, "the second request reached the server");
    a.node.shutdown().await;
}

/// Private-egress denial applies to `fetch_with`, as a failure, not a timeout.
#[tokio::test(flavor = "multi_thread")]
async fn outbound_fetch_with_respects_egress_denial() {
    let fleet = chat().await;
    let a = fleet.node("a", |c| c.deny_private_egress = true).await;
    let (s, body) = get(&a, "/fetch-within?url=http://127.0.0.1:9/x&ms=1000").await;
    assert_eq!(s, 200, "{body}");
    assert!(body.starts_with("timeout=false") && body.contains("private"), "{body}");
    a.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_outbound_fetch_and_worker_streams() {
    // An origin that streams 150 MB.
    let size = 150 * MB;
    let origin = axum::Router::new().route(
        "/big",
        axum::routing::get(move || async move { axum::body::Body::from_stream(pattern_stream(size)) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin_addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, origin).await.unwrap() });

    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;

    // The worker reads the outbound response incrementally.
    let (s, body) = get(&a, &format!("/fetch?url=http://{origin_addr}/big")).await;
    assert_eq!(s, 200, "{body}");
    let fields: std::collections::HashMap<&str, u64> = body
        .split(' ')
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap();
            (k, v.parse().unwrap())
        })
        .collect();
    assert_eq!(fields["bytes"], size);
    assert_eq!(fields["sum"], pattern_sum(size));
    assert!(fields["chunks"] > 1, "{body}");

    // ... or passes it through to the client.
    let r = reqwest::get(format!("http://{}/proxy?url=http://{origin_addr}/big", a.public_addr))
        .await
        .unwrap();
    assert_eq!(check_pattern(r).await, size);

    // A body the worker generates.
    let r = reqwest::get(format!("http://{}/gen?size={size}", a.public_addr)).await.unwrap();
    assert_eq!(check_pattern(r).await, size);
    a.node.shutdown().await;
}

// ---------------------------------------------------------------------------
// Outbound WebSockets: the room dials an echo server the test runs.
// ---------------------------------------------------------------------------

/// A WebSocket server that answers each text message `t` with `echo: t`,
/// and closes the connection with 4000 when it receives `close-me`.
#[derive(Clone, Default)]
struct Echo {
    addr: Option<std::net::SocketAddr>,
    /// Every text message received, in order.
    received: Arc<Mutex<Vec<String>>>,
    /// Connections currently open.
    open: Arc<AtomicUsize>,
    /// Close codes the server received (None: the connection dropped).
    closes: Arc<Mutex<Vec<Option<u16>>>>,
    /// The `x-room-dials` handshake header of each connection.
    dial_headers: Arc<Mutex<Vec<String>>>,
}

impl Echo {
    async fn start() -> Echo {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo = Echo {
            addr: Some(listener.local_addr().unwrap()),
            ..Default::default()
        };
        let e = echo.clone();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                tokio::spawn(e.clone().serve(tcp));
            }
        });
        echo
    }

    fn url(&self) -> String {
        format!("ws://{}/echo", self.addr.unwrap())
    }

    fn received(&self) -> Vec<String> {
        self.received.lock().unwrap().clone()
    }

    fn open(&self) -> usize {
        self.open.load(Ordering::SeqCst)
    }

    async fn serve(self, tcp: tokio::net::TcpStream) {
        let headers = self.dial_headers.clone();
        let callback = move |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                             resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
            if let Some(v) = req.headers().get("x-room-dials") {
                headers.lock().unwrap().push(v.to_str().unwrap_or("").to_string());
            }
            Ok(resp)
        };
        let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(tcp, callback).await else { return };
        self.open.fetch_add(1, Ordering::SeqCst);
        let mut close = None;
        while let Some(m) = ws.next().await {
            match m {
                Ok(Message::Text(t)) => {
                    self.received.lock().unwrap().push(t.to_string());
                    if t == "close-me" {
                        let frame = CloseFrame {
                            code: CloseCode::Library(4000),
                            reason: "server bye".into(),
                        };
                        let _ = ws.close(Some(frame)).await;
                    } else {
                        let _ = ws.send(Message::text(format!("echo: {t}"))).await;
                    }
                }
                Ok(Message::Close(f)) => {
                    close = f.map(|f| u16::from(f.code));
                    break;
                }
                Ok(_) => {}
                Err(_) => break,
            }
        }
        self.closes.lock().unwrap().push(close);
        self.open.fetch_sub(1, Ordering::SeqCst);
    }
}

async fn text(n: &Running, method: &str, path: &str) -> (u16, String) {
    common::req(method, n, path, "").await
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_dials_a_websocket_server() {
    let echo = Echo::start().await;
    let fleet = chat().await;
    // A short idle timeout: the room must stay resident while it holds an
    // outbound connection, and may be evicted once it holds none.
    let a = fleet.node("a", |c| c.idle_evict = Duration::from_millis(500)).await;
    let scope = Scope::actor("Room", "up");
    let url = echo.url();

    let (s, conn) = text(&a, "POST", &format!("/room/up/dial?url={url}")).await;
    assert_eq!(s, 200, "{conn}");
    eventually("server side open", Duration::from_secs(5), async || echo.open() == 1).await;
    assert_eq!(echo.dial_headers.lock().unwrap().clone(), vec!["1".to_string()]);
    assert_eq!(text(&a, "GET", "/room/up/upstreams").await.1, "1");

    // Sends reach the server; its replies come back as message events,
    // in order, one transaction each.
    for t in ["hi", "one", "two"] {
        assert_eq!(text(&a, "POST", &format!("/room/up/upsend?text={t}")).await, (200, "1".into()));
    }
    eventually("echoes delivered as events", Duration::from_secs(10), async || {
        json(&a, "/room/up/upstream").await == serde_json::json!(["echo: hi", "echo: one", "echo: two"])
    })
    .await;
    assert_eq!(echo.received(), vec!["hi", "one", "two"]);

    // Long past the idle timeout the room is still resident: the
    // connection pins it to its owner.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(a.node.resident().contains(&scope));
    assert_eq!(a.node.ws.clients(), 1);

    // The server closes: a close event with the server's code.
    assert_eq!(text(&a, "POST", "/room/up/upsend?text=close-me").await.1, "1");
    eventually("server close event", Duration::from_secs(10), async || {
        json(&a, "/room/up/closes").await == serde_json::json!([{ "user": "upstream", "code": 4000, "clean": true }])
    })
    .await;
    assert_eq!(text(&a, "GET", "/room/up/upstreams").await.1, "0");
    eventually("server side closed", Duration::from_secs(10), async || echo.open() == 0).await;

    // The actor closes: a close frame to the server, no close event.
    assert_eq!(text(&a, "POST", &format!("/room/up/dial?url={url}")).await.0, 200);
    assert_eq!(text(&a, "POST", "/room/up/upclose").await.0, 200);
    eventually("server saw the actor's close", Duration::from_secs(10), async || {
        echo.closes.lock().unwrap().contains(&Some(1000))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(json(&a, "/room/up/closes").await.as_array().unwrap().len(), 1, "no close event for the actor's close");
    assert_eq!(text(&a, "GET", "/room/up/upstreams").await.1, "0");

    // An event that fails after dialing leaves no connection behind.
    let (s, body) = text(&a, "POST", &format!("/room/up/dial?url={url}&fail=1")).await;
    assert_eq!(s, 500, "{body}");
    eventually("failed event's connection closed", Duration::from_secs(10), async || echo.open() == 0).await;
    assert_eq!(text(&a, "GET", "/room/up/upstreams").await.1, "0");
    // Dialing is an output point: each handshake carried the counter the
    // event had written (and made durable) before it.
    assert_eq!(echo.dial_headers.lock().unwrap().clone(), vec!["1", "2", "3"]);

    // With no connection left, the room hibernates again.
    eventually("evicted", Duration::from_secs(10), async || !a.node.resident().contains(&scope)).await;

    // A worker's request-scoped client.
    assert_eq!(text(&a, "GET", &format!("/wsecho?url={url}&text=yo")).await, (200, "echo: yo".into()));
    eventually("worker client closed", Duration::from_secs(10), async || echo.open() == 0).await;
    assert_eq!(a.node.ws.clients(), 0);

    // A server that refuses the upgrade.
    let (s, body) = text(&a, "POST", &format!("/room/up/dial?url=http://{}/nope", a.public_addr)).await;
    assert_eq!(s, 500, "{body}");
    assert!(body.contains("refused the upgrade"), "{body}");
    a.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn outbound_websocket_send_waits_for_the_output_gate() {
    let echo = Echo::start().await;
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let url = echo.url();
    assert_eq!(text(&a, "POST", &format!("/room/og/dial?url={url}")).await.0, 200);
    assert_eq!(text(&a, "POST", "/room/og/upsend?text=before").await.1, "1");
    // The echo is an event too: wait until the room handled it.
    eventually("echo handled", Duration::from_secs(10), async || {
        json(&a, "/room/og/upstream").await == serde_json::json!(["echo: before"])
    })
    .await;
    assert_eq!(echo.received(), vec!["before"]);

    // Another owner takes the record. The handler writes, then sends
    // upstream: the write cannot be proven durable, so the request is not
    // acknowledged and the send must never leave the node.
    let scope = Scope::actor("Room", "og");
    fleet.steal(&scope).await;
    let (s, body) = text(&a, "POST", "/room/og/upsend?text=secret").await;
    assert_eq!(s, 503, "{body}");
    assert!(body.contains("not acknowledged"), "{body}");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(echo.received(), vec!["before"]);
    // The fenced cell stops, and its outbound connection closes with it.
    assert!(!a.node.resident().contains(&scope), "a fenced cell stops");
    eventually("connection closed", Duration::from_secs(10), async || echo.open() == 0).await;
    a.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn outbound_websocket_closes_when_the_owner_fails_over() {
    let echo = Echo::start().await;
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    let url = echo.url();
    let scope = Scope::actor("Room", "fo");

    // Placement chooses the room's owner; the owner holds the connection.
    assert_eq!(text(&a, "POST", &format!("/room/fo/dial?url={url}")).await.0, 200);
    let owner = fleet.owner(&scope).await.unwrap().node;
    let (dead, alive) = if owner == "a" { (&a, &b) } else { (&b, &a) };
    assert_eq!(dead.node.ws.clients(), 1);
    assert_eq!(alive.node.ws.clients(), 0);
    assert_eq!(text(alive, "POST", "/room/fo/upsend?text=x").await.1, "1");
    eventually("echo delivered", Duration::from_secs(10), async || {
        json(alive, "/room/fo/upstream").await == serde_json::json!(["echo: x"])
    })
    .await;

    // The owner dies: the connection closes with it (outbound sockets do
    // not move), and the new owner gives the room a close event (1006).
    dead.node.fence("test crash");
    eventually("server side closed", Duration::from_secs(10), async || echo.open() == 0).await;
    eventually("close event on the new owner", Duration::from_secs(40), async || {
        json(alive, "/room/fo/closes").await == serde_json::json!([{ "user": "upstream", "code": 1006, "clean": false }])
    })
    .await;
    assert_eq!(fleet.owner(&scope).await.unwrap().node, alive.node.cfg.node_id);
    assert_eq!(text(alive, "GET", "/room/fo/upstreams").await.1, "0");
    assert_eq!(json(alive, "/room/fo/upstream").await, serde_json::json!(["echo: x"]));

    // The room can dial again from its new owner.
    assert_eq!(text(alive, "POST", &format!("/room/fo/dial?url={url}")).await.0, 200);
    assert_eq!(text(alive, "POST", "/room/fo/upsend?text=y").await.1, "1");
    eventually("echo after redial", Duration::from_secs(10), async || {
        json(alive, "/room/fo/upstream").await == serde_json::json!(["echo: x", "echo: y"])
    })
    .await;
    assert_eq!(alive.node.ws.clients(), 1);
    alive.node.shutdown().await;
}

/// A graceful shutdown of an edge node closes its client connections and
/// tells their actor (owned by a peer) at once, with the close code the
/// edge sent (1001, going away). (When the shutdown refused its own
/// dispatches first, the actor was never told.)
#[tokio::test(flavor = "multi_thread")]
async fn a_graceful_shutdown_of_an_edge_tells_the_actor() {
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    assert_eq!(json(&a, "/room/e/members").await, serde_json::json!([]));
    let scope = Scope::actor("Room", "e");
    let owner = fleet.owner(&scope).await.unwrap().node;
    let (a, b) = if owner == "b" { (a, b) } else { (b, a) };
    let mut bob = connect(&b, "e", "bob").await;
    let mut alice = connect(&a, "e", "alice").await;
    send(&mut alice, "x").await;
    assert_eq!(recv(&mut bob).await, "alice: x");
    assert_eq!(recv(&mut alice).await, "alice: x");
    a.node.shutdown().await;
    eventually("close event for alice", Duration::from_secs(5), async || {
        json(&b, "/room/e/closes").await == serde_json::json!([{ "user": "alice", "code": 1001, "clean": true }])
    })
    .await;
    b.node.shutdown().await;
}
