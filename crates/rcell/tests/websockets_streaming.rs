//! WebSockets (hibernatable, fleet-routed) and streamed bodies, end to end
//! on in-process fleets running examples/chat.

mod common;

use bytes::Bytes;
use common::{eventually, get, Fleet};
use futures_util::{SinkExt, StreamExt};
use rcell::types::Scope;
use rcell::Running;
use std::time::Duration;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

const MB: u64 = 1 << 20;
/// The buffered-body cap rcell had before streaming.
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

/// Assert that no message arrives for `d`.
async fn silent(ws: &mut Ws, d: Duration) {
    if let Ok(m) = tokio::time::timeout(d, ws.next()).await {
        panic!("expected silence, got {m:?}");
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
    let mut nodes = vec![a, b, c];
    let owner = nodes.iter().position(|n| n.node.cfg.node_id == before.node).expect("owner is a fleet node");
    let owner = nodes.remove(owner);
    let (ea, eb) = (&nodes[0], &nodes[1]);
    assert!(owner.node.resident().contains(&scope));
    let mut alice = connect(ea, "f", "alice").await;
    let mut bob = connect(eb, "f", "bob").await;
    send(&mut alice, "one").await;
    assert_eq!(recv(&mut alice).await, "alice: one");
    assert_eq!(recv(&mut bob).await, "alice: one");

    // The owner dies. The sockets stay open on their edges; the next
    // message waits out the dead owner's lease and reaches the new owner.
    owner.node.fence("test crash");
    send(&mut bob, "two").await;
    assert_eq!(recv(&mut bob).await, "bob: two");
    assert_eq!(recv(&mut alice).await, "bob: two");
    let after = fleet.owner(&scope).await.unwrap();
    assert!(after.node != before.node, "new owner {}", after.node);
    assert!(after.epoch > before.epoch);

    // Connection metadata moved with the actor's database.
    send(&mut alice, "whoami").await;
    let who: serde_json::Value = serde_json::from_str(&recv(&mut alice).await).unwrap();
    assert_eq!(who["user"], "alice");
    assert_eq!(json(ea, "/room/f/members").await, serde_json::json!(["alice", "bob"]));
    ea.node.shutdown().await;
    eb.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_node_death_closes_its_sockets_and_tells_the_actor() {
    let fleet = chat().await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;

    // bob's upgrade activates the room on b; alice's edge is a.
    let mut bob = connect(&b, "e", "bob").await;
    assert!(b.node.resident().contains(&Scope::actor("Room", "e")));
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
    silent(&mut alice, Duration::from_secs(2)).await;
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
