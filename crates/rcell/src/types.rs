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

/// One cell: an actor instance, a KV namespace, a queue, or a workflow
/// instance. Each cell has its own SQLite database, ownership record and
/// replication prefix.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Scope {
    Actor { class: String, name: String },
    Kv { namespace: String },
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
            Scope::Queue { name } => format!("queue/{}", enc(name)),
            Scope::Workflow { name, id } => format!("workflow/{}/{}", enc(name), enc(id)),
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        let mut it = key.split('/');
        match (it.next()?, it.next(), it.next(), it.next()) {
            ("actor", Some(c), Some(n), None) => Some(Scope::actor(&dec(c), &dec(n))),
            ("kv", Some(ns), None, None) => Some(Scope::Kv { namespace: dec(ns) }),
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
            Scope::Queue { name: "jobs-dlq".into() },
            Scope::Workflow { name: "signup".into(), id: "x/y z".into() },
        ] {
            assert_eq!(Scope::from_key(&s.key()), Some(s));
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
    Fetch { req: HttpReq },
    Call {
        method: String,
        #[serde(with = "b64")]
        payload: Vec<u8>,
    },
    Alarm,
    Kv { op: KvOp },
    Queue { op: QueueOp },
    Workflow { op: WorkflowOp },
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PeerOutcome {
    Done { reply: Reply },
    /// The receiver does not own the cell (anymore); re-resolve.
    NotOwner,
    Failed { message: String },
}
