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

/// Decodes [`enc`]. Never panics, whatever the input (it reads keys other
/// tools may have written).
pub fn dec(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        // Bytes, not `&str` slices: a foreign key may put a multi-byte
        // character right after `=`.
        if b[i] == b'=' && i + 2 < b.len() {
            let hex = std::str::from_utf8(&b[i + 1..i + 3]).ok();
            if let Some(v) = hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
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

/// One cell: an actor instance, a KV namespace, a D1 database, a queue,
/// or a workflow instance. Each cell has its own SQLite database, ownership
/// record and replication prefix.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Scope {
    Actor { class: String, name: String },
    Kv { namespace: String },
    D1 { database: String },
    Queue { name: String },
    Workflow { name: String, id: String },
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
            Scope::D1 { database } => format!("d1/{}", enc(database)),
            Scope::Queue { name } => format!("queue/{}", enc(name)),
            Scope::Workflow { name, id } => format!("workflow/{}/{}", enc(name), enc(id)),
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        let mut it = key.split('/');
        match (it.next()?, it.next(), it.next(), it.next()) {
            ("actor", Some(c), Some(n), None) => Some(Scope::actor(&dec(c), &dec(n))),
            ("kv", Some(ns), None, None) => Some(Scope::Kv { namespace: dec(ns) }),
            ("d1", Some(db), None, None) => Some(Scope::D1 { database: dec(db) }),
            ("queue", Some(q), None, None) => Some(Scope::Queue { name: dec(q) }),
            ("workflow", Some(w), Some(id), None) => Some(Scope::Workflow {
                name: dec(w),
                id: dec(id),
            }),
            _ => None,
        }
    }

    pub fn display(&self) -> String {
        match self {
            Scope::Actor { class, name } => format!("{class}:{name}"),
            Scope::Kv { namespace } => format!("kv:{namespace}"),
            Scope::D1 { database } => format!("d1:{database}"),
            Scope::Queue { name } => format!("queue:{name}"),
            Scope::Workflow { name, id } => format!("workflow:{name}/{id}"),
        }
    }
}

#[cfg(test)]
mod scope_tests {
    use super::Scope;

    #[test]
    fn scope_keys_round_trip() {
        for s in [
            Scope::actor("Counter", "a/b"),
            Scope::Kv { namespace: "cache".into() },
            Scope::D1 { database: "main".into() },
            Scope::Queue { name: "jobs-dlq".into() },
            Scope::Workflow { name: "signup".into(), id: "x/y z".into() },
        ] {
            assert_eq!(Scope::from_key(&s.key()), Some(s));
        }
    }
}

pub mod b64 {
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

/// A SQL value on the wire (peer dispatch, the internal API).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum SqlVal {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(#[serde(with = "b64")] Vec<u8>),
}

impl SqlVal {
    /// The JSON rendering D1 uses for a row value (a blob is an array of
    /// byte numbers).
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            SqlVal::Null => serde_json::Value::Null,
            SqlVal::Integer(i) => (*i).into(),
            SqlVal::Real(f) => serde_json::Number::from_f64(*f)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            SqlVal::Text(s) => s.clone().into(),
            SqlVal::Blob(b) => b.iter().map(|x| serde_json::Value::from(*x)).collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D1Statement {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<SqlVal>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct D1Meta {
    /// Rows changed by this statement (INSERT, UPDATE, DELETE).
    pub changes: u64,
    /// The rowid of the last inserted row, or 0 when nothing was inserted.
    pub last_row_id: i64,
    pub duration_ms: f64,
    pub rows_written: u64,
    /// The statement could modify the database (it is not read-only).
    pub changed_db: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct D1Result {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<SqlVal>>,
    pub meta: D1Meta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum D1Op {
    /// Prepared statements in one transaction; any failure rolls back all.
    Batch { statements: Vec<D1Statement> },
    /// One or more statements without parameters, in one transaction.
    Exec { sql: String },
    /// Run `sql` and record `name` in `d1_migrations`, once.
    Migrate { name: String, sql: String },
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
    D1 { op: D1Op },
    Queue { op: QueueOp },
    Workflow { op: WorkflowOp },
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

/// A message as stored by a queue cell's producer call.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueSend {
    #[serde(with = "b64")]
    pub body: Vec<u8>,
    pub content_type: String,
    pub delay_seconds: u32,
}

/// How a consumer settled one message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "settle", rename_all = "snake_case")]
pub enum Settle {
    Ack,
    /// Deliver again after this many seconds (None: the consumer's default).
    Retry { delay_seconds: Option<u32> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum QueueOp {
    /// Producer call; replies once the messages are durable.
    Send { messages: Vec<QueueSend> },
    /// The outcome of a delivery leased under `lease`.
    Settle { lease: String, settlements: Vec<(String, Settle)> },
    /// Keep the batch leased under `lease` hidden while its handler runs.
    Renew { lease: String },
    /// Counts and message summaries, for operators and tests.
    Stats,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum WorkflowOp {
    Create {
        #[serde(with = "b64")]
        params: Vec<u8>,
    },
    Status,
    Pause,
    Resume,
    Terminate,
    /// Deliver an event (`instance.sendEvent`); replies once it is durable.
    SendEvent {
        event_type: String,
        #[serde(with = "b64")]
        payload: Vec<u8>,
    },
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
    /// One result per statement of a D1 batch or exec.
    D1Results { results: Vec<D1Result> },
    /// A D1 migration: `applied` is false when it was already recorded.
    D1Migrated { applied: bool },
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

/// The ownership record `cells/<scope>/own.json` (see [`cytra_logic::Own`]).
/// A record with an empty `node` is released: any node may acquire it at
/// `epoch + 1`. `fol`, `disks` and `recs` carry fleet durability.
pub type OwnRecord = cytra_logic::Own;

/// Bytes as base64 in JSON.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Bytes64(#[serde(with = "b64")] pub Vec<u8>);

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
    /// The node's resident limit (0: unlimited), for placement.
    #[serde(default)]
    pub capacity: usize,
    /// The node has not finished starting (it is compiling the deployment):
    /// peers hand it no queue batches yet.
    #[serde(default)]
    pub starting: bool,
    /// The identity of the node's follower disk, for owners that name it a
    /// follower ([`cytra_logic::fleet::Peer`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk: Option<String>,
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
    /// Serve only if the cell is already active on the receiving node;
    /// otherwise answer NotOwner without activating it (a dispatch routed
    /// by an owner hint, which may be stale).
    #[serde(default)]
    pub active_only: bool,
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

#[cfg(test)]
mod dec_tests {
    #[test]
    fn foreign_keys_do_not_panic() {
        for s in ["=é@1", "=", "==", "=1", "=zz", "abc=4", "é=é"] {
            let _ = super::dec(s);
        }
        assert_eq!(super::dec(&super::enc("a/b é=c")), "a/b é=c");
    }
}
