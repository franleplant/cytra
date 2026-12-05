//! Shared wire types: cell scopes, events, replies.

use base64::Engine as _;
use serde::{Deserialize, Serialize};

/// Encode a name for use as one bucket key segment. Keeps `[A-Za-z0-9_.-]`
/// and writes every other byte as `=XX`. Not percent-encoding: object_store
/// re-encodes `%`, which would make listed keys differ from written ones.
pub fn enc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.') {
            out.push(b as char);
        } else {
            out.push_str(&format!("={b:02X}"));
        }
    }
    out
}

pub fn dec(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'=' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    #[test]
    fn enc_round_trips() {
        for s in ["a", "actor/Counter/x y", "ü=%@/", "", "=4"] {
            assert_eq!(super::dec(&super::enc(s)), s);
            assert!(!super::enc(s).contains('%'));
        }
    }
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// One cell: an actor instance or a KV namespace. Each cell has its own
/// SQLite database, ownership record and replication prefix.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Scope {
    Actor { class: String, name: String },
    Kv { namespace: String },
}

impl Scope {
    pub fn actor(class: &str, name: &str) -> Self {
        Scope::Actor {
            class: class.to_string(),
            name: name.to_string(),
        }
    }

    /// The scope's path segment in the bucket, e.g. `actor/Counter/a`.
    pub fn key(&self) -> String {
        match self {
            Scope::Actor { class, name } => format!("actor/{}/{}", enc(class), enc(name)),
            Scope::Kv { namespace } => format!("kv/{}", enc(namespace)),
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        let mut it = key.split('/');
        match (it.next()?, it.next(), it.next(), it.next()) {
            ("actor", Some(c), Some(n), None) => Some(Scope::actor(&dec(c), &dec(n))),
            ("kv", Some(ns), None, None) => Some(Scope::Kv { namespace: dec(ns) }),
            _ => None,
        }
    }

    pub fn display(&self) -> String {
        match self {
            Scope::Actor { class, name } => format!("{class}:{name}"),
            Scope::Kv { namespace } => format!("kv:{namespace}"),
        }
    }
}

mod b64 {
    use super::*;
    pub fn serialize<S: serde::Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(v))
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD
            .decode(s)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HttpReq {
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    #[serde(with = "b64")]
    pub body: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpResp {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    #[serde(with = "b64")]
    pub body: Vec<u8>,
}

impl HttpResp {
    pub fn text(status: u16, msg: impl Into<String>) -> Self {
        HttpResp {
            status,
            headers: vec![("content-type".into(), "text/plain; charset=utf-8".into())],
            body: msg.into().into_bytes(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum KvOp {
    Get { key: String },
    Put {
        key: String,
        #[serde(with = "b64")]
        value: Vec<u8>,
    },
    Delete { key: String },
    List { prefix: String, limit: u32 },
}

/// An event delivered to a cell. At most one runs at a time per cell.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event {
    Fetch {
        req: HttpReq,
        /// Present when the request is a WebSocket upgrade the actor may
        /// accept: names the edge node that holds the client connection.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ws: Option<WsOffer>,
    },
    Call {
        method: String,
        #[serde(with = "b64")]
        payload: Vec<u8>,
    },
    Alarm,
    Kv { op: KvOp },
    WsMessage { conn: String, msg: WsMsg },
    WsClose {
        conn: String,
        code: u16,
        reason: String,
        was_clean: bool,
    },
    WsError { conn: String, error: String },
}

impl Event {
    pub fn fetch(req: HttpReq) -> Self {
        Event::Fetch { req, ws: None }
    }
}

/// A WebSocket message, inbound or outbound.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum WsMsg {
    Text(String),
    Binary(#[serde(with = "b64")] Vec<u8>),
}

/// The edge node holding a WebSocket client connection.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WsEdge {
    pub node: String,
    pub session: String,
    /// The edge node's internal (peer) address.
    pub addr: String,
}

/// A pending WebSocket upgrade offered to the actor handling a fetch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsOffer {
    pub conn: String,
    pub edge: WsEdge,
}

/// Output to a WebSocket client connection.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum WsOut {
    Message { msg: WsMsg },
    Close { code: u16, reason: String },
}

/// Between nodes: frames from an actor's owner to the edge node that holds
/// the connections.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerWsSend {
    /// The edge session the frames were addressed to; a restarted edge node
    /// no longer holds them.
    pub session: String,
    pub frames: Vec<(String, WsOut)>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PeerWsResult {
    /// Connections the edge node does not hold (closed or never held).
    pub missing: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "reply", rename_all = "snake_case")]
pub enum Reply {
    Http { resp: HttpResp },
    Bytes {
        #[serde(with = "b64")]
        data: Vec<u8>,
    },
    Unit,
    KvValue {
        #[serde(default, with = "opt_b64")]
        value: Option<Vec<u8>>,
    },
    KvKeys { keys: Vec<String> },
    /// The handler failed; its writes were rolled back.
    Error { message: String },
}

mod opt_b64 {
    use super::*;
    pub fn serialize<S: serde::Serializer>(v: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        match v {
            Some(b) => s.serialize_some(&base64::engine::general_purpose::STANDARD.encode(b)),
            None => s.serialize_none(),
        }
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
        let s = Option::<String>::deserialize(d)?;
        s.map(|s| {
            base64::engine::general_purpose::STANDARD
                .decode(s)
                .map_err(serde::de::Error::custom)
        })
        .transpose()
    }
}

/// The ownership record `cells/<scope>/own.json`. A record with an empty
/// `node` is released: any node may acquire it at `epoch + 1`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OwnRecord {
    pub node: String,
    #[serde(default)]
    pub session: String,
    pub epoch: u64,
}

/// The node lease `nodes/<node>.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeLease {
    pub node: String,
    pub session: String,
    /// Internal (peer) address other nodes use to reach this node.
    pub advertise: String,
    pub expires_ms: i64,
    pub started_ms: i64,
    #[serde(default)]
    pub resident_cells: usize,
}

/// Between nodes: dispatch an event to a cell the receiver owns.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerDispatch {
    pub scope: Scope,
    pub event: Event,
    pub chain: Vec<String>,
    /// The event's request body follows the frame head as a stream.
    #[serde(default)]
    pub stream: bool,
}

/// Head of a peer dispatch response frame.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerReplyHead {
    pub outcome: PeerOutcome,
    /// The reply's HTTP body follows the frame head as a stream.
    #[serde(default)]
    pub stream: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PeerOutcome {
    Done { reply: Reply },
    /// The receiver does not own the cell (anymore); re-resolve.
    NotOwner,
    Failed { message: String },
}
