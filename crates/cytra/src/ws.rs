//! WebSockets: the edge registry and the delivery of actor output.
//!
//! The node that receives an upgrade request (the edge) holds the client
//! connection for its whole life. Messages and closes from the client become
//! actor events, dispatched like any other event, so they reach the owner
//! wherever it is (and the new owner after a failover). The connection's
//! metadata lives in the actor's database (`_cytra_ws`), which is what lets
//! the actor be evicted while connections stay open (hibernation).
//!
//! An actor's sends are collected during its event and handed to
//! [`Node::ws_flush`] only after the event's writes are durable (the output
//! gate). Frames for local connections go straight to the socket task; frames
//! for other edge nodes go through one ordered sender per edge, over signed
//! peer HTTP. A frame the edge cannot deliver (connection gone, edge node
//! dead or restarted) turns into a close event for the actor (code 1006).
//!
//! Outbound connections an actor dials (`ws_client.rs`) live in the same
//! registry, marked `client`, on the node that owns the actor, and are
//! served by the same [`serve`] loop.

use crate::node::Node;
use crate::types::{Event, PeerWsResult, PeerWsSend, Reply, Scope, WsEdge, WsMsg, WsOffer, WsOut};
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

/// The error a WebSocket event gets when the actor has no such connection
/// (it closed it, or the accept never committed). The edge then closes the
/// client connection.
pub const UNKNOWN_WS: &str = "unknown websocket connection";

/// How long the edge waits for the client's close reply after sending a
/// close frame.
const CLOSE_GRACE: Duration = Duration::from_secs(5);

/// One frame of actor output, addressed to the edge holding the connection.
#[derive(Debug, Clone)]
pub struct OutFrame {
    pub edge: WsEdge,
    pub conn: String,
    pub out: WsOut,
}

/// Frames queued for one client before the connection is dropped (a client
/// that stops reading must not grow the node's memory without bound).
const CONN_QUEUE: usize = 1024;
/// A peer sender with nothing to send for this long exits.
const PEER_IDLE: Duration = Duration::from_secs(60);
/// Longest one frame may wait for the client to take it before the
/// connection is dropped (a client that stopped reading).
const SEND_TIMEOUT: Duration = Duration::from_secs(30);

struct EdgeConn {
    tx: mpsc::Sender<WsOut>,
    /// The actor that accepted the connection, once known.
    scope: Option<Scope>,
    /// Set when the close did not come from the client (the actor closed
    /// it, or the node is stopping): no close event is dispatched then.
    closed_here: Arc<AtomicBool>,
    /// An outbound connection the actor dialed (`websocket-client`). This
    /// node owns that actor, and the actor stays resident while it is open.
    client: bool,
}

/// A registered connection whose upgrade has not completed yet. Frames the
/// actor sends meanwhile wait in `rx`.
pub struct Pending {
    pub offer: WsOffer,
    rx: mpsc::Receiver<WsOut>,
    closed_here: Arc<AtomicBool>,
}

struct PeerBatch {
    scope: Scope,
    frames: Vec<(String, WsOut)>,
}

#[derive(Default)]
pub struct WsHub {
    conns: Mutex<HashMap<String, EdgeConn>>,
    peers: Mutex<HashMap<WsEdge, mpsc::UnboundedSender<PeerBatch>>>,
}

impl WsHub {
    /// Register a connection for an upgrade request this node received.
    pub fn offer(&self, edge: WsEdge) -> Pending {
        self.register(edge, None)
    }

    /// Register an outbound connection dialed by the actor `scope`.
    pub fn offer_client(&self, edge: WsEdge, scope: Scope) -> Pending {
        self.register(edge, Some(scope))
    }

    fn register(&self, edge: WsEdge, client_of: Option<Scope>) -> Pending {
        let conn = uuid::Uuid::new_v4().simple().to_string();
        let (tx, rx) = mpsc::channel(CONN_QUEUE);
        let closed_here = Arc::new(AtomicBool::new(false));
        self.conns.lock().unwrap().insert(
            conn.clone(),
            EdgeConn {
                tx,
                client: client_of.is_some(),
                scope: client_of,
                closed_here: closed_here.clone(),
            },
        );
        Pending {
            offer: WsOffer { conn, edge },
            rx,
            closed_here,
        }
    }

    /// Whether the actor `scope` has outbound connections open on this node.
    pub fn has_clients(&self, scope: &Scope) -> bool {
        self.conns
            .lock()
            .unwrap()
            .values()
            .any(|c| c.client && c.scope.as_ref() == Some(scope))
    }

    /// Outbound connections this node holds.
    pub fn clients(&self) -> usize {
        self.conns.lock().unwrap().values().filter(|c| c.client).count()
    }

    /// Close the actor's outbound connections without close events (the
    /// actor stops on this node; its next owner reports them closed).
    pub fn close_clients(&self, scope: &Scope, code: u16, reason: &str) {
        let mut conns = self.conns.lock().unwrap();
        let mut full = Vec::new();
        for (id, c) in conns.iter().filter(|(_, c)| c.client && c.scope.as_ref() == Some(scope)) {
            c.closed_here.store(true, Ordering::SeqCst);
            let sent = c.tx.try_send(WsOut::Close {
                code,
                reason: reason.to_string(),
            });
            if sent.is_err() {
                full.push(id.clone());
            }
        }
        // A queue that cannot take the close: drop the connection instead
        // (its socket closes when the queue's last sender goes).
        for id in full {
            conns.remove(&id);
        }
    }

    /// Close one connection without a close event.
    pub fn close_quiet(&self, conn: &str, code: u16, reason: &str) {
        self.deliver_local(
            conn,
            WsOut::Close {
                code,
                reason: reason.to_string(),
            },
        );
    }

    pub fn bind(&self, conn: &str, scope: Scope) {
        if let Some(c) = self.conns.lock().unwrap().get_mut(conn) {
            c.scope = Some(scope);
        }
    }

    fn remove(&self, conn: &str) -> Option<EdgeConn> {
        self.conns.lock().unwrap().remove(conn)
    }

    /// Queue a frame for a connection this node holds.
    pub fn deliver_local(&self, conn: &str, out: WsOut) -> bool {
        let mut conns = self.conns.lock().unwrap();
        let Some(c) = conns.get(conn) else { return false };
        if matches!(out, WsOut::Close { .. }) {
            c.closed_here.store(true, Ordering::SeqCst);
        }
        match c.tx.try_send(out) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                // The client stopped reading: drop the connection (its socket
                // closes when the queue's last sender goes) and tell the
                // actor, as for any lost connection.
                tracing::warn!(conn, "websocket client is not reading: closing it");
                conns.remove(conn);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    pub fn len(&self) -> usize {
        self.conns.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Close every connection this node holds. Returns the bound ones.
    pub fn close_all(&self, code: u16, reason: &str) -> Vec<(String, Scope)> {
        let drained: Vec<(String, EdgeConn)> = self.conns.lock().unwrap().drain().collect();
        let mut bound = Vec::new();
        for (conn, c) in drained {
            c.closed_here.store(true, Ordering::SeqCst);
            let _ = c.tx.try_send(WsOut::Close {
                code,
                reason: reason.to_string(),
            });
            if let Some(s) = c.scope {
                bound.push((conn, s));
            }
        }
        bound
    }

    /// Abandon a registered connection whose upgrade will not happen.
    pub fn abandon(&self, conn: &str) -> Option<Scope> {
        self.remove(conn).and_then(|c| c.scope)
    }
}

impl Node {
    pub(crate) fn edge(&self) -> WsEdge {
        WsEdge {
            node: self.cfg.node_id.clone(),
            session: self.session.clone(),
            addr: self.cfg.advertise.clone(),
        }
    }

    /// Register an upgrade request received on the public listener.
    pub fn ws_offer(&self) -> Pending {
        self.ws.offer(self.edge())
    }

    /// Deliver an event's WebSocket output. Call only after the event's
    /// writes are durable.
    pub fn ws_flush(self: &Arc<Self>, scope: &Scope, frames: Vec<OutFrame>) {
        if frames.is_empty() {
            return;
        }
        // A fenced node (or one whose lease ran out) sends nothing: a peer
        // may own the actor by now.
        if let Err(e) = self.may_answer() {
            tracing::debug!(scope = %scope.display(), "dropping {} WebSocket frames: {e}", frames.len());
            return;
        }
        let me = self.edge();
        let mut lost = Vec::new();
        let mut remote: Vec<(WsEdge, Vec<(String, WsOut)>)> = Vec::new();
        for f in frames {
            if f.edge.node == me.node && f.edge.session == me.session {
                let is_msg = matches!(f.out, WsOut::Message { .. });
                if !self.ws.deliver_local(&f.conn, f.out) && is_msg {
                    lost.push(f.conn);
                }
                continue;
            }
            match remote.iter_mut().find(|(e, _)| *e == f.edge) {
                Some((_, v)) => v.push((f.conn, f.out)),
                None => remote.push((f.edge, vec![(f.conn, f.out)])),
            }
        }
        for (edge, frames) in remote {
            let batch = PeerBatch {
                scope: scope.clone(),
                frames,
            };
            let mut peers = self.ws.peers.lock().unwrap();
            let batch = match peers.get(&edge) {
                Some(tx) => match tx.send(batch) {
                    Ok(()) => continue,
                    Err(e) => e.0,
                },
                None => batch,
            };
            let (tx, rx) = mpsc::unbounded_channel();
            let _ = tx.send(batch);
            peers.insert(edge.clone(), tx);
            tokio::spawn(self.clone().peer_sender(edge, rx));
        }
        self.ws_lost(scope, lost);
    }

    /// Tell the actor that connections are gone (best effort, at most once
    /// per call; the close handler ignores connections it no longer has).
    fn ws_lost(self: &Arc<Self>, scope: &Scope, conns: Vec<String>) {
        let mut seen = HashSet::new();
        for conn in conns {
            if !seen.insert(conn.clone()) {
                continue;
            }
            let (node, scope) = (self.clone(), scope.clone());
            tokio::spawn(async move {
                let ev = Event::WsClose {
                    conn,
                    code: 1006,
                    reason: "connection lost".into(),
                    was_clean: false,
                };
                if let Err(e) = node.dispatch(scope.clone(), ev, vec![]).await {
                    tracing::debug!(scope = %scope.display(), "websocket close event: {e:#}");
                }
            });
        }
    }

    /// One ordered sender per edge node: batches go out one request at a
    /// time, coalescing whatever queued up meanwhile.
    async fn peer_sender(self: Arc<Self>, edge: WsEdge, mut rx: mpsc::UnboundedReceiver<PeerBatch>) {
        loop {
            let first = match tokio::time::timeout(PEER_IDLE, rx.recv()).await {
                Ok(Some(b)) => b,
                Ok(None) => return,
                Err(_) => {
                    // Idle: leave the map (unless a batch raced in), so edges
                    // that went away do not keep a task each.
                    let mut peers = self.ws.peers.lock().unwrap();
                    if let Ok(b) = rx.try_recv() {
                        drop(peers);
                        b
                    } else {
                        peers.remove(&edge);
                        return;
                    }
                }
            };
            let mut batches = vec![first];
            while let Ok(b) = rx.try_recv() {
                batches.push(b);
                if batches.len() >= 256 {
                    break;
                }
            }
            let mut owner: HashMap<String, Scope> = HashMap::new();
            let mut frames = Vec::new();
            for b in batches {
                for (conn, out) in b.frames {
                    if matches!(out, WsOut::Message { .. }) {
                        owner.insert(conn.clone(), b.scope.clone());
                    }
                    frames.push((conn, out));
                }
            }
            // Queued while the node could still answer; checked again now,
            // as the node may have fenced (or its lease run out) since.
            if let Err(e) = self.may_answer() {
                tracing::debug!(edge = %edge.node, "dropping {} queued WebSocket frames: {e}", frames.len());
                continue;
            }
            // The frames may leave only while the lease holds, so the send
            // gets no longer than what is left of it.
            let sent = tokio::time::timeout(self.lease_left(), self.send_to_edge(&edge, frames)).await;
            let missing = match sent.unwrap_or_else(|_| Err(anyhow::anyhow!("the lease ran out while sending"))) {
                Ok(r) => r.missing,
                Err(e) => {
                    tracing::debug!(edge = %edge.node, "websocket frames not delivered: {e:#}");
                    owner.keys().cloned().collect()
                }
            };
            let mut by_scope: HashMap<Scope, Vec<String>> = HashMap::new();
            for conn in missing {
                if let Some(s) = owner.get(&conn) {
                    by_scope.entry(s.clone()).or_default().push(conn);
                }
            }
            for (scope, conns) in by_scope {
                self.ws_lost(&scope, conns);
            }
        }
    }

    async fn send_to_edge(&self, edge: &WsEdge, frames: Vec<(String, WsOut)>) -> anyhow::Result<PeerWsResult> {
        let body = serde_json::to_vec(&PeerWsSend {
            session: edge.session.clone(),
            frames,
        })?;
        let mut rb = self.http.post(format!("http://{}/peer/ws", edge.addr));
        for (k, v) in self.signed(&edge.addr, "/peer/ws", &body) {
            rb = rb.header(k, v);
        }
        let resp = rb
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await?;
        if !resp.status().is_success() {
            anyhow::bail!("edge answered {}", resp.status());
        }
        Ok(resp.json().await?)
    }

    /// Serve frames from an owner: queue them on the sockets this session
    /// holds.
    pub fn ws_receive(&self, req: PeerWsSend) -> PeerWsResult {
        let mut missing = Vec::new();
        for (conn, out) in req.frames {
            let is_msg = matches!(out, WsOut::Message { .. });
            let ok = req.session == self.session && !self.is_fenced() && self.ws.deliver_local(&conn, out);
            if !ok && is_msg {
                missing.push(conn);
            }
        }
        missing.sort();
        missing.dedup();
        PeerWsResult { missing }
    }

    /// Graceful shutdown: close every client connection and tell the actors.
    pub(crate) async fn ws_shutdown(self: &Arc<Self>) {
        let bound = self.ws.close_all(1001, "node shutting down");
        let mut tasks = Vec::new();
        for (conn, scope) in bound {
            let node = self.clone();
            tasks.push(tokio::spawn(async move {
                let ev = Event::WsClose {
                    conn,
                    code: 1001,
                    reason: "node shutting down".into(),
                    was_clean: true,
                };
                let _ = tokio::time::timeout(Duration::from_secs(2), node.dispatch(scope, ev, vec![])).await;
            }));
        }
        for t in tasks {
            let _ = t.await;
        }
    }
}

/// A frame read from a socket, whichever WebSocket library carried it.
pub(crate) enum Inbound {
    Msg(WsMsg),
    /// A close frame: its code and reason, if it had a status code.
    Close(Option<(u16, String)>),
    /// Ping, pong, or a raw frame: nothing for the actor.
    Control,
}

/// Serve one upgraded client connection until it closes.
pub async fn run_socket(node: Arc<Node>, scope: Scope, socket: WebSocket, pending: Pending) {
    let (sink, stream) = socket.split();
    let stream = stream.map(|m| match m {
        Ok(Message::Text(t)) => Ok(Inbound::Msg(WsMsg::Text(t))),
        Ok(Message::Binary(b)) => Ok(Inbound::Msg(WsMsg::Binary(b))),
        Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => Ok(Inbound::Control),
        Ok(Message::Close(f)) => Ok(Inbound::Close(f.map(|f| (f.code, f.reason.to_string())))),
        Err(e) => Err(e.to_string()),
    });
    let encode = |out: WsOut| match out {
        WsOut::Message { msg: WsMsg::Text(t) } => Message::Text(t),
        WsOut::Message { msg: WsMsg::Binary(b) } => Message::Binary(b),
        WsOut::Close { code, reason } => Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        })),
    };
    serve(node, scope, pending, stream, sink, encode).await
}

/// Serve a connection held by this node, server side (an accepted upgrade)
/// or client side (a connection an actor dialed): its messages, errors and
/// close become the actor's events, one at a time, and the actor's output
/// queued for it in the registry is written to `sink`.
pub(crate) async fn serve<S, K, M>(
    node: Arc<Node>,
    scope: Scope,
    pending: Pending,
    mut stream: S,
    mut sink: K,
    encode: fn(WsOut) -> M,
) where
    S: futures_util::Stream<Item = Result<Inbound, String>> + Send + Unpin + 'static,
    K: futures_util::Sink<M> + Send + Unpin + 'static,
    M: Send + 'static,
{
    let conn = pending.offer.conn.clone();
    let closed_here = pending.closed_here.clone();

    let reader = {
        let (node, scope, conn, closed_here) = (node.clone(), scope.clone(), conn.clone(), closed_here.clone());
        tokio::spawn(async move {
            let mut close: Option<(u16, String, bool)> = None;
            while let Some(m) = stream.next().await {
                let msg = match m {
                    Ok(Inbound::Msg(msg)) => msg,
                    Ok(Inbound::Control) => continue,
                    Ok(Inbound::Close(f)) => {
                        close = Some(match f {
                            Some((code, reason)) => (code, reason, true),
                            None => (1005, String::new(), true),
                        });
                        break;
                    }
                    Err(error) => {
                        if !closed_here.load(Ordering::SeqCst) {
                            let ev = Event::WsError { conn: conn.clone(), error };
                            let _ = node.dispatch(scope.clone(), ev, vec![]).await;
                        }
                        break;
                    }
                };
                // One at a time: the actor sees a connection's messages in order.
                let ev = Event::WsMessage { conn: conn.clone(), msg };
                match node.dispatch(scope.clone(), ev, vec![]).await {
                    Ok(Reply::Error { message }) if message == UNKNOWN_WS => {
                        node.ws.deliver_local(
                            &conn,
                            WsOut::Close {
                                code: 1011,
                                reason: "connection unknown to the actor".into(),
                            },
                        );
                    }
                    // The cell could not prove the handler's writes durable
                    // (`not_acked` in cell.rs; a 503 from an older peer).
                    Ok(Reply::Error { message }) if message.starts_with("write not acknowledged") => {
                        close = close_unreliable(&node, &conn, &scope, &closed_here, "the actor could not acknowledge a message");
                        break;
                    }
                    Ok(Reply::Http { resp }) if resp.status == 503 => {
                        close = close_unreliable(&node, &conn, &scope, &closed_here, "the actor could not acknowledge a message");
                        break;
                    }
                    Ok(Reply::Error { message }) => {
                        tracing::debug!(scope = %scope.display(), "websocket message handler failed: {message}")
                    }
                    Ok(_) => {}
                    Err(e) => {
                        // The message is lost: close instead of carrying on
                        // with a gap the actor cannot see.
                        tracing::warn!(scope = %scope.display(), "websocket message not delivered: {e:#}");
                        close = close_unreliable(&node, &conn, &scope, &closed_here, "a message could not be delivered");
                        break;
                    }
                }
            }
            close
        })
    };

    let writer = {
        let reader_abort = reader.abort_handle();
        let mut rx = pending.rx;
        tokio::spawn(async move {
            while let Some(out) = rx.recv().await {
                let is_close = matches!(out, WsOut::Close { .. });
                let Ok(sent) = tokio::time::timeout(SEND_TIMEOUT, sink.send(encode(out))).await.map(|r| r.is_ok()) else {
                    // The client stopped reading: drop it (the actor gets
                    // the close below).
                    tracing::warn!("websocket client is not reading: dropping it");
                    reader_abort.abort();
                    return;
                };
                if is_close {
                    // Give the peer time to answer, then drop it.
                    tokio::time::sleep(CLOSE_GRACE).await;
                    reader_abort.abort();
                    return;
                }
                if !sent {
                    break;
                }
            }
            // The registry dropped the connection: flush (e.g. the reply to
            // the peer's close frame) and end.
            let _ = sink.close().await;
        })
    };

    let close = reader.await.ok().flatten();
    node.ws.remove(&conn);
    let abort = writer.abort_handle();
    if tokio::time::timeout(Duration::from_secs(1), writer).await.is_err() {
        abort.abort();
    }
    if closed_here.load(Ordering::SeqCst) {
        return;
    }
    let (code, reason, was_clean) = close.unwrap_or((1006, String::new(), false));
    let ev = Event::WsClose {
        conn,
        code,
        reason,
        was_clean,
    };
    if let Err(e) = node.dispatch(scope.clone(), ev, vec![]).await {
        tracing::warn!(scope = %scope.display(), "websocket close event not delivered: {e:#}");
    }
}

/// Close a client connection whose message stream has a gap (1011). The
/// host closed it, not the actor, so the actor still gets its close event:
/// returns that close for the reader to report.
fn close_unreliable(node: &Node, conn: &str, scope: &Scope, closed_here: &AtomicBool, why: &str) -> Option<(u16, String, bool)> {
    tracing::debug!(scope = %scope.display(), conn, "{why}: closing the websocket");
    let actor_closed = closed_here.load(Ordering::SeqCst);
    node.ws.deliver_local(
        conn,
        WsOut::Close {
            code: 1011,
            reason: why.to_string(),
        },
    );
    if !actor_closed {
        closed_here.store(false, Ordering::SeqCst);
    }
    Some((1011, why.to_string(), false))
}
