//! WebSockets: the edge registry and the delivery of actor output.
//!
//! The node that receives an upgrade request (the edge) holds the client
//! connection for its whole life. Messages and closes from the client become
//! actor events, dispatched like any other event, so they reach the owner
//! wherever it is (and the new owner after a failover). The connection's
//! metadata lives in the actor's database (`_rcell_ws`), which is what lets
//! the actor be evicted while connections stay open (hibernation).
//!
//! An actor's sends are collected during its event and handed to
//! [`Node::ws_flush`] only after the event's writes are durable (the output
//! gate). Frames for local connections go straight to the socket task; frames
//! for other edge nodes go through one ordered sender per edge, over signed
//! peer HTTP. A frame the edge cannot deliver (connection gone, edge node
//! dead or restarted) turns into a close event for the actor (code 1006).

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

struct EdgeConn {
    tx: mpsc::UnboundedSender<WsOut>,
    /// The actor that accepted the connection, once known.
    scope: Option<Scope>,
    /// Set when the close did not come from the client (the actor closed
    /// it, or the node is stopping): no close event is dispatched then.
    closed_here: Arc<AtomicBool>,
}

/// A registered connection whose upgrade has not completed yet. Frames the
/// actor sends meanwhile wait in `rx`.
pub struct Pending {
    pub offer: WsOffer,
    rx: mpsc::UnboundedReceiver<WsOut>,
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
        let conn = uuid::Uuid::new_v4().simple().to_string();
        let (tx, rx) = mpsc::unbounded_channel();
        let closed_here = Arc::new(AtomicBool::new(false));
        self.conns.lock().unwrap().insert(
            conn.clone(),
            EdgeConn {
                tx,
                scope: None,
                closed_here: closed_here.clone(),
            },
        );
        Pending {
            offer: WsOffer { conn, edge },
            rx,
            closed_here,
        }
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
        let conns = self.conns.lock().unwrap();
        let Some(c) = conns.get(conn) else { return false };
        if matches!(out, WsOut::Close { .. }) {
            c.closed_here.store(true, Ordering::SeqCst);
        }
        c.tx.send(out).is_ok()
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
            let _ = c.tx.send(WsOut::Close {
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
    fn edge(&self) -> WsEdge {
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
        while let Some(first) = rx.recv().await {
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
            let missing = match self.send_to_edge(&edge, frames).await {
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
        let ts = crate::types::now_ms().to_string();
        let sig = self.sign(&ts, "/peer/ws", &body);
        let resp = self
            .http
            .post(format!("http://{}/peer/ws", edge.addr))
            .header("x-rcell-ts", &ts)
            .header("x-rcell-sig", sig)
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

/// Serve one upgraded client connection until it closes.
pub async fn run_socket(node: Arc<Node>, scope: Scope, socket: WebSocket, pending: Pending) {
    let conn = pending.offer.conn.clone();
    let closed_here = pending.closed_here.clone();
    let (mut sink, mut stream) = socket.split();

    let reader = {
        let (node, scope, conn, closed_here) = (node.clone(), scope.clone(), conn.clone(), closed_here.clone());
        tokio::spawn(async move {
            let mut close: Option<(u16, String, bool)> = None;
            while let Some(m) = stream.next().await {
                let msg = match m {
                    Ok(Message::Text(t)) => WsMsg::Text(t),
                    Ok(Message::Binary(b)) => WsMsg::Binary(b),
                    Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => continue,
                    Ok(Message::Close(f)) => {
                        close = Some(match f {
                            Some(f) => (f.code, f.reason.to_string(), true),
                            None => (1005, String::new(), true),
                        });
                        break;
                    }
                    Err(e) => {
                        if !closed_here.load(Ordering::SeqCst) {
                            let ev = Event::WsError {
                                conn: conn.clone(),
                                error: e.to_string(),
                            };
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
                    Ok(Reply::Error { message }) => {
                        tracing::debug!(scope = %scope.display(), "websocket message handler failed: {message}")
                    }
                    Ok(_) => {}
                    Err(e) => tracing::warn!(scope = %scope.display(), "websocket message not delivered: {e:#}"),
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
                match out {
                    WsOut::Message { msg } => {
                        let m = match msg {
                            WsMsg::Text(t) => Message::Text(t),
                            WsMsg::Binary(b) => Message::Binary(b),
                        };
                        if sink.send(m).await.is_err() {
                            break;
                        }
                    }
                    WsOut::Close { code, reason } => {
                        let _ = sink
                            .send(Message::Close(Some(CloseFrame {
                                code,
                                reason: reason.into(),
                            })))
                            .await;
                        // Give the client time to answer, then drop it.
                        tokio::time::sleep(CLOSE_GRACE).await;
                        reader_abort.abort();
                        return;
                    }
                }
            }
            // The registry dropped the connection: flush (e.g. the reply to
            // the client's close frame) and end.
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
