//! Outbound WebSockets (`websocket-client`): dialing a WebSocket server.
//!
//! An actor's connection ([`Node::ws_connect`]) is held by the node that
//! owns the actor, in the same registry as the connections it accepted, and
//! served by the same task ([`crate::ws::serve`]): the server's messages,
//! errors and close become the actor's events, and the actor's sends go
//! through the output gate and [`Node::ws_flush`] like any other. Its row in
//! `_rcell_ws` names this node as the edge, and `_rcell_ws_client` marks it
//! as outbound. While such a connection is open the actor stays resident
//! (no idle eviction, shedding or rebalancing). The connection cannot move:
//! when the actor stops here (fence, crash, a stop for any other reason) it
//! closes without a close event, and the next activation of the actor,
//! wherever it happens, gives the actor a close event (1006) for every
//! outbound connection still recorded. Cloudflare does not migrate outbound
//! sockets either.
//!
//! A worker's connection ([`ClientSocket`]) belongs to the request: the
//! worker sends and receives on it directly, and it closes when the handle
//! is dropped or the request's instance ends.

use crate::node::Node;
use crate::types::{Scope, WsEdge, WsMsg, WsOut};
use crate::ws::Inbound;
use futures_util::{SinkExt, StreamExt};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{self as tung, Message};
use tokio_tungstenite::{Connector, MaybeTlsStream, WebSocketStream};

/// How long the TCP, TLS and WebSocket handshakes may take together.
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

/// Largest message a client connection accepts from its server.
pub const MAX_MESSAGE: usize = 16 << 20;

pub type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Request headers the handshake sets itself.
const HANDSHAKE_HEADERS: [&str; 7] = [
    "host",
    "upgrade",
    "connection",
    "sec-websocket-key",
    "sec-websocket-version",
    "sec-websocket-extensions",
    "content-length",
];

fn tls() -> Connector {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    let cfg = CONFIG.get_or_init(|| {
        let roots = rustls::RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        // The provider is chosen explicitly: the process links both ring and
        // aws-lc-rs, so rustls has no unambiguous default.
        let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .expect("rustls protocol versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
        Arc::new(cfg)
    });
    Connector::Rustls(cfg.clone())
}

/// The `ws://` or `wss://` form of `url` (`http(s)://` as `fetch()` takes it).
fn ws_url(url: &str) -> Result<String, String> {
    let (scheme, rest) = url.split_once("://").ok_or("a WebSocket URL needs a scheme")?;
    let scheme = match scheme.to_ascii_lowercase().as_str() {
        "ws" | "http" => "ws",
        "wss" | "https" => "wss",
        s => return Err(format!("unsupported WebSocket URL scheme {s:?}")),
    };
    Ok(format!("{scheme}://{rest}"))
}

/// Dial a WebSocket server. Runs on the node's runtime, so the socket is
/// driven there whichever thread asked.
pub async fn dial(node: &Node, url: &str, headers: &[(String, String)]) -> Result<Socket, String> {
    let mut req = ws_url(url)?.into_client_request().map_err(|e| e.to_string())?;
    for (k, v) in headers {
        if HANDSHAKE_HEADERS.iter().any(|h| k.eq_ignore_ascii_case(h)) {
            continue;
        }
        let name = tung::http::HeaderName::from_bytes(k.as_bytes()).map_err(|e| format!("header {k:?}: {e}"))?;
        let value = tung::http::HeaderValue::from_str(v).map_err(|e| format!("header {k:?}: {e}"))?;
        req.headers_mut().append(name, value);
    }
    let config = WebSocketConfig {
        max_message_size: Some(MAX_MESSAGE),
        max_frame_size: Some(MAX_MESSAGE),
        ..Default::default()
    };
    let fut = tokio_tungstenite::connect_async_tls_with_config(req, Some(config), true, Some(tls()));
    let task = node.rt.spawn(tokio::time::timeout(DIAL_TIMEOUT, fut));
    match task.await {
        Ok(Ok(Ok((socket, _resp)))) => Ok(socket),
        Ok(Ok(Err(tung::Error::Http(resp)))) => Err(format!("server refused the upgrade: {}", resp.status())),
        Ok(Ok(Err(e))) => Err(format!("websocket connect failed: {e}")),
        Ok(Err(_)) => Err(format!("websocket connect timed out after {DIAL_TIMEOUT:?}")),
        Err(e) => Err(format!("websocket connect failed: {e}")),
    }
}

fn inbound(m: Result<Message, tung::Error>) -> Result<Inbound, String> {
    match m {
        Ok(Message::Text(t)) => Ok(Inbound::Msg(WsMsg::Text(t))),
        Ok(Message::Binary(b)) => Ok(Inbound::Msg(WsMsg::Binary(b))),
        Ok(Message::Ping(_)) | Ok(Message::Pong(_)) | Ok(Message::Frame(_)) => Ok(Inbound::Control),
        Ok(Message::Close(f)) => Ok(Inbound::Close(f.map(|f| (u16::from(f.code), f.reason.into_owned())))),
        Err(e) => Err(e.to_string()),
    }
}

fn encode(out: WsOut) -> Message {
    match out {
        WsOut::Message { msg: WsMsg::Text(t) } => Message::Text(t),
        WsOut::Message { msg: WsMsg::Binary(b) } => Message::Binary(b),
        WsOut::Close { code, reason } => Message::Close(Some(CloseFrame {
            code: CloseCode::from(code),
            reason: reason.into(),
        })),
    }
}

impl Node {
    /// Dial `url` for the actor `scope`, which this node owns, and serve the
    /// connection as one of the actor's WebSockets. Returns the connection
    /// id and this node as its edge.
    pub async fn ws_connect(self: &Arc<Self>, scope: Scope, url: &str, headers: &[(String, String)]) -> Result<(String, WsEdge), String> {
        let socket = dial(self, url, headers).await?;
        let pending = self.ws.offer_client(self.edge(), scope.clone());
        let (conn, edge) = (pending.offer.conn.clone(), pending.offer.edge.clone());
        let (sink, stream) = socket.split();
        let node = self.clone();
        self.rt
            .spawn(async move { crate::ws::serve(node, scope, pending, stream.map(inbound), sink, encode).await });
        Ok((conn, edge))
    }
}

/// A worker's request-scoped connection.
pub struct ClientSocket {
    socket: Option<Socket>,
    rt: tokio::runtime::Handle,
}

/// What [`ClientSocket::receive`] got.
pub enum Received {
    Message(WsMsg),
    Close(u16, String),
}

impl ClientSocket {
    pub fn new(socket: Socket, rt: tokio::runtime::Handle) -> Self {
        ClientSocket { socket: Some(socket), rt }
    }

    fn open(&mut self) -> Result<&mut Socket, String> {
        self.socket.as_mut().ok_or_else(|| "the connection is closed".to_string())
    }

    pub async fn send(&mut self, msg: WsMsg) -> Result<(), String> {
        let m = encode(WsOut::Message { msg });
        self.open()?.send(m).await.map_err(|e| e.to_string())
    }

    /// The next message or close, or `None` when nothing arrived within
    /// `timeout`. After a close the connection is gone.
    pub async fn receive(&mut self, timeout: Duration) -> Result<Option<Received>, String> {
        let socket = self.open()?;
        let next = async {
            loop {
                match socket.next().await.map(inbound) {
                    Some(Ok(Inbound::Control)) => continue,
                    Some(Ok(Inbound::Msg(m))) => return Received::Message(m),
                    Some(Ok(Inbound::Close(f))) => {
                        let (code, reason) = f.unwrap_or((1005, String::new()));
                        return Received::Close(code, reason);
                    }
                    Some(Err(e)) => return Received::Close(1006, e),
                    None => return Received::Close(1006, String::new()),
                }
            }
        };
        match tokio::time::timeout(timeout, next).await {
            Ok(r) => {
                if matches!(r, Received::Close(..)) {
                    self.socket = None;
                }
                Ok(Some(r))
            }
            Err(_) => Ok(None),
        }
    }

    pub async fn close(&mut self, code: u16, reason: String) -> Result<(), String> {
        let Some(mut socket) = self.socket.take() else { return Ok(()) };
        socket
            .send(encode(WsOut::Close { code, reason }))
            .await
            .map_err(|e| e.to_string())?;
        // Wait briefly for the server's close reply in the background.
        self.rt.spawn(async move {
            let _ = tokio::time::timeout(Duration::from_secs(5), async { while socket.next().await.is_some() {} }).await;
        });
        Ok(())
    }
}

impl Drop for ClientSocket {
    fn drop(&mut self) {
        // A dropped handle closes the connection with "going away".
        if let Some(mut socket) = self.socket.take() {
            self.rt.spawn(async move {
                let frame = CloseFrame {
                    code: CloseCode::Away,
                    reason: "".into(),
                };
                let _ = tokio::time::timeout(Duration::from_secs(5), socket.close(Some(frame))).await;
            });
        }
    }
}
