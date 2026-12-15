//! Write cytra applications in Rust.
//!
//! An application is one wasm component with a stateless [`Worker`] entry
//! point and any number of [`Actor`] classes. Build it for
//! `wasm32-wasip2` and deploy the `.wasm` with `cytra deploy`.
//!
//! ```ignore
//! use cytra_sdk::prelude::*;
//!
//! #[derive(Default)]
//! struct Counter;
//!
//! impl Actor for Counter {
//!     fn new(_id: ActorId) -> Self { Counter }
//!     fn fetch(&mut self, _req: Request) -> Result<Response> {
//!         let n: i64 = storage::get_json("n")?.unwrap_or(0) + 1;
//!         storage::put_json("n", &n)?;
//!         Ok(Response::text(n.to_string()))
//!     }
//! }
//!
//! struct App;
//! impl Worker for App {
//!     fn fetch(req: Request) -> Result<Response> {
//!         let name = req.path().trim_start_matches('/').to_string();
//!         actor("Counter", name).fetch(req)
//!     }
//! }
//!
//! cytra_sdk::app!(worker = App, actors = [Counter]);
//! ```

use std::cell::RefCell;
use std::collections::HashMap;
use std::marker::PhantomData;

#[doc(hidden)]
pub mod bindings {
    wit_bindgen::generate!({
        path: "../../wit",
        world: "app",
        pub_export_macro: true,
        export_macro_name: "__export_app",
        default_bindings_module: "cytra_sdk::bindings",
    });
}

use bindings::exports::cytra::app::handlers as wit_handlers;
use bindings::cytra::app::assets as wit_assets;
use bindings::cytra::app::d1 as wit_d1;
use bindings::exports::cytra::app::queue_consumer as wit_consumer;
use bindings::exports::cytra::app::workflow_runner as wit_runner;
use bindings::cytra::app::env as wit_env;
use bindings::cytra::app::queue_types as wit_qt;
use bindings::cytra::app::queues as wit_queues;
use bindings::cytra::app::workflow_types as wit_wft;
use bindings::cytra::app::workflow_events as wit_wf_events;
use bindings::cytra::app::workflows as wit_workflows;
use std::rc::Rc;
use std::time::Duration;

pub use serde_json;
use bindings::cytra::app::storage as wit_storage;
use bindings::cytra::app::streams as wit_streams;
use bindings::cytra::app::types as wit;
use bindings::cytra::app::websocket_client as wit_wsc;
use bindings::cytra::app::websockets as wit_ws;

pub use wit::SqlValue;

/// Errors are plain strings at the component boundary: the message is
/// `.0`, and [`Error::kind`] tells the errors a workflow step returns apart
/// from the rest. Build one with [`Error::new`], [`err!`] or `.into()`.
#[derive(Debug, Clone)]
pub struct Error(pub String, ErrorKind);

/// What an [`Error`] reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// Any other error.
    Other,
    /// A workflow step failed after its last retry
    /// ([`WorkflowStep::do_with`]); `run` may handle it or return it.
    StepFailed,
    /// [`WorkflowStep::wait_for_event`]'s timeout passed before an event
    /// arrived.
    WaitTimeout,
    /// A [`fetch_with`] whose [`FetchOptions::timeout`] passed first.
    FetchTimeout,
}

impl Error {
    pub fn new(message: impl Into<String>) -> Self {
        Error(message.into(), ErrorKind::Other)
    }

    fn with_kind(message: impl Into<String>, kind: ErrorKind) -> Self {
        Error(message.into(), kind)
    }

    pub fn kind(&self) -> ErrorKind {
        self.1
    }

    pub fn message(&self) -> &str {
        &self.0
    }

    /// A `wait_for_event` or a `fetch_with` that timed out.
    pub fn is_timeout(&self) -> bool {
        matches!(self.1, ErrorKind::WaitTimeout | ErrorKind::FetchTimeout)
    }

    /// A workflow step that failed after its last retry.
    pub fn is_step_failure(&self) -> bool {
        self.1 == ErrorKind::StepFailed
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl From<String> for Error {
    fn from(s: String) -> Self {
        Error::new(s)
    }
}
impl From<&str> for Error {
    fn from(s: &str) -> Self {
        Error::new(s)
    }
}
impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::new(format!("json: {e}"))
    }
}
impl From<std::string::FromUtf8Error> for Error {
    fn from(e: std::string::FromUtf8Error) -> Self {
        Error::new(format!("utf8: {e}"))
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Shorthand for building an [`Error`] from a format string.
#[macro_export]
macro_rules! err {
    ($($t:tt)*) => { $crate::Error::new(format!($($t)*)) };
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct Request {
    pub method: String,
    /// Path plus query string.
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Request {
    pub fn new(method: &str, url: impl Into<String>) -> Self {
        Request {
            method: method.to_string(),
            url: url.into(),
            ..Default::default()
        }
    }
    pub fn get(url: impl Into<String>) -> Self {
        Self::new("GET", url)
    }
    pub fn post(url: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        Request {
            body: body.into(),
            ..Self::new("POST", url)
        }
    }
    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }
    pub fn path(&self) -> &str {
        self.url.split('?').next().unwrap_or("")
    }
    /// Path split on `/`, empty segments removed.
    pub fn segments(&self) -> Vec<&str> {
        self.path().split('/').filter(|s| !s.is_empty()).collect()
    }
    pub fn query(&self, name: &str) -> Option<String> {
        let q = self.url.split_once('?')?.1;
        q.split('&').find_map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (k == name).then(|| v.to_string())
        })
    }
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
    pub fn text(&self) -> Result<String> {
        Ok(String::from_utf8(self.body.clone())?)
    }
    pub fn json<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        Ok(serde_json::from_slice(&self.body)?)
    }
}

#[derive(Debug, Clone)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    pub fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Response {
            status,
            headers: Vec::new(),
            body: body.into(),
        }
    }
    pub fn text(body: impl Into<String>) -> Self {
        Self::new(200, body.into()).with_header("content-type", "text/plain; charset=utf-8")
    }
    pub fn json<T: serde::Serialize>(value: &T) -> Result<Self> {
        Ok(Self::new(200, serde_json::to_vec(value)?)
            .with_header("content-type", "application/json"))
    }
    pub fn status(status: u16) -> Self {
        Self::new(status, Vec::new())
    }
    pub fn not_found() -> Self {
        Self::new(404, "not found")
    }
    pub fn with_status(mut self, status: u16) -> Self {
        self.status = status;
        self
    }
    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
    /// Complete a WebSocket upgrade the actor accepted with
    /// [`websocket::accept`]: status 101.
    pub fn websocket(_ws: &WebSocket) -> Self {
        Self::status(101)
    }
    /// What a handler returns after it answered with a stream
    /// ([`stream::respond`] or [`stream::StreamedResponse::respond`]). The
    /// host ignores it.
    pub fn streamed() -> Self {
        Self::status(200)
    }
    pub fn text_body(&self) -> Result<String> {
        Ok(String::from_utf8(self.body.clone())?)
    }
    pub fn json_body<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        Ok(serde_json::from_slice(&self.body)?)
    }
}

impl From<wit::HttpRequest> for Request {
    fn from(r: wit::HttpRequest) -> Self {
        Request {
            method: r.method,
            url: r.url,
            headers: r.headers,
            body: r.body,
        }
    }
}
impl From<Request> for wit::HttpRequest {
    fn from(r: Request) -> Self {
        wit::HttpRequest {
            method: r.method,
            url: r.url,
            headers: r.headers,
            body: r.body,
        }
    }
}
impl From<wit::HttpResponse> for Response {
    fn from(r: wit::HttpResponse) -> Self {
        Response {
            status: r.status,
            headers: r.headers,
            body: r.body,
        }
    }
}
impl From<Response> for wit::HttpResponse {
    fn from(r: Response) -> Self {
        wit::HttpResponse {
            status: r.status,
            headers: r.headers,
            body: r.body,
        }
    }
}

// ---------------------------------------------------------------------------
// Actors
// ---------------------------------------------------------------------------

/// The identity of an actor instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ActorId {
    pub class: String,
    pub name: String,
}

impl From<wit::ActorId> for ActorId {
    fn from(a: wit::ActorId) -> Self {
        ActorId {
            class: a.class,
            name: a.name,
        }
    }
}

/// An actor class. One instance exists per [`ActorId`], fleet-wide, and its
/// events run one at a time. The struct itself is in-memory state: it lives
/// while the actor is resident and is rebuilt with [`Actor::new`] after the
/// actor is evicted or moves to another node. Keep durable state in
/// [`storage`].
pub trait Actor: 'static {
    /// The class name used for routing. Defaults to the Rust type name.
    const CLASS: &'static str = "";

    fn new(id: ActorId) -> Self
    where
        Self: Sized;

    fn fetch(&mut self, _req: Request) -> Result<Response> {
        Ok(Response::new(501, "actor has no fetch handler"))
    }

    /// A typed RPC entry point: `method` plus an opaque payload (JSON by
    /// convention; see [`ActorStub::call_json`]).
    fn call(&mut self, method: &str, _payload: Vec<u8>) -> Result<Vec<u8>> {
        Err(err!("unknown method {method}"))
    }

    fn alarm(&mut self) -> Result<()> {
        Ok(())
    }

    /// When true, `fetch` gets requests with an empty `body` and reads the
    /// body with [`stream::request_body`]. When false (the default), the SDK
    /// buffers the body (up to [`stream::MAX_BUFFERED_BODY`]).
    const STREAM_REQUESTS: bool = false;

    /// A message on a WebSocket this actor accepted. The actor may have been
    /// evicted and rebuilt since it accepted the connection (hibernation);
    /// keep per-connection state in an attachment.
    fn websocket_message(&mut self, _ws: WebSocket, _msg: Message) -> Result<()> {
        Ok(())
    }

    /// The client closed the connection, or it was lost (code 1006). The
    /// connection's attachment is still readable here; it leaves
    /// [`websocket::list`] when this handler returns. Sends to it are
    /// dropped.
    fn websocket_close(&mut self, _ws: WebSocket, _code: u16, _reason: String, _was_clean: bool) -> Result<()> {
        Ok(())
    }

    fn websocket_error(&mut self, _ws: WebSocket, _error: String) -> Result<()> {
        Ok(())
    }
}

/// The stateless entry point that receives every public request.
pub trait Worker: 'static {
    /// See [`Actor::STREAM_REQUESTS`].
    const STREAM_REQUESTS: bool = false;

    fn fetch(req: Request) -> Result<Response>;

    fn scheduled(_cron: &str, _scheduled_ms: i64) -> Result<()> {
        Ok(())
    }

    /// A batch from a queue this application consumes (`queues.consumers`).
    /// Settle messages with [`Message::ack`] / [`Message::retry`]. Messages
    /// left unsettled are acknowledged when this returns `Ok`, and retried
    /// when it returns `Err` (or traps).
    fn queue(batch: MessageBatch) -> Result<()> {
        Err(err!(
            "the worker has no queue handler (batch from {})",
            batch.queue
        ))
    }
}

/// A handle to a (possibly remote) actor.
#[derive(Debug, Clone)]
pub struct ActorStub {
    id: wit::ActorId,
}

/// Get a stub for the actor `class:name`. Creating a stub does no I/O.
pub fn actor(class: &str, name: impl Into<String>) -> ActorStub {
    ActorStub {
        id: wit::ActorId {
            class: class.to_string(),
            name: name.into(),
        },
    }
}

impl ActorStub {
    pub fn fetch(&self, req: Request) -> Result<Response> {
        Ok(wit_env::actor_fetch(&self.id, &req.into())?.into())
    }
    /// Like [`fetch`](Self::fetch), with streamed bodies: `body`, when
    /// given, is sent as the request body (`req.body` is ignored), and the
    /// response body is read incrementally.
    pub fn fetch_streaming(&self, req: Request, body: Option<stream::IncomingBody>) -> Result<stream::StreamedResponse> {
        let (head, body) = wit_streams::actor_fetch_streaming(&self.id, &req.into(), body.map(|b| b.0))?;
        Ok(stream::StreamedResponse::from_wit(head, body))
    }
    pub fn call(&self, method: &str, payload: &[u8]) -> Result<Vec<u8>> {
        Ok(wit_env::actor_call(&self.id, method, payload)?)
    }
    pub fn call_json<A: serde::Serialize, R: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        arg: &A,
    ) -> Result<R> {
        let out = self.call(method, &serde_json::to_vec(arg)?)?;
        Ok(serde_json::from_slice(&out)?)
    }
}

// ---------------------------------------------------------------------------
// Storage (the current actor's SQLite database)
// ---------------------------------------------------------------------------

pub mod storage {
    use super::*;

    /// Rows returned by [`sql`].
    #[derive(Debug, Clone)]
    pub struct Rows {
        pub columns: Vec<String>,
        pub rows: Vec<Vec<SqlValue>>,
        pub rows_written: u64,
    }

    impl Rows {
        /// Each row as a column-name map.
        pub fn maps(&self) -> Vec<HashMap<String, SqlValue>> {
            self.rows
                .iter()
                .map(|r| self.columns.iter().cloned().zip(r.iter().cloned()).collect())
                .collect()
        }
        /// The first column of the first row, as an integer.
        pub fn scalar_i64(&self) -> Option<i64> {
            match self.rows.first()?.first()? {
                SqlValue::Integer(i) => Some(*i),
                SqlValue::Real(f) => Some(*f as i64),
                _ => None,
            }
        }
    }

    /// Run one SQL statement against this actor's database.
    pub fn sql(query: &str, params: &[SqlValue]) -> Result<Rows> {
        let r = wit_storage::sql_exec(query, params)?;
        Ok(Rows {
            columns: r.columns,
            rows: r.rows,
            rows_written: r.rows_written,
        })
    }

    pub fn get(key: &str) -> Result<Option<Vec<u8>>> {
        Ok(wit_storage::get(key)?)
    }
    pub fn put(key: &str, value: &[u8]) -> Result<()> {
        Ok(wit_storage::put(key, value)?)
    }
    pub fn delete(key: &str) -> Result<bool> {
        Ok(wit_storage::delete(key)?)
    }
    pub fn list(prefix: &str, limit: u32) -> Result<Vec<(String, Vec<u8>)>> {
        Ok(wit_storage::list(prefix, limit)?)
    }
    pub fn get_json<T: serde::de::DeserializeOwned>(key: &str) -> Result<Option<T>> {
        match get(key)? {
            Some(b) => Ok(Some(serde_json::from_slice(&b)?)),
            None => Ok(None),
        }
    }
    pub fn put_json<T: serde::Serialize>(key: &str, value: &T) -> Result<()> {
        put(key, &serde_json::to_vec(value)?)
    }

    pub fn set_alarm(at_ms: i64) -> Result<()> {
        Ok(wit_storage::set_alarm(at_ms)?)
    }
    pub fn get_alarm() -> Result<Option<i64>> {
        Ok(wit_storage::get_alarm()?)
    }
    pub fn delete_alarm() -> Result<()> {
        Ok(wit_storage::delete_alarm()?)
    }
}

impl From<i64> for SqlValue {
    fn from(v: i64) -> Self {
        SqlValue::Integer(v)
    }
}
impl From<i32> for SqlValue {
    fn from(v: i32) -> Self {
        SqlValue::Integer(v as i64)
    }
}
impl From<f64> for SqlValue {
    fn from(v: f64) -> Self {
        SqlValue::Real(v)
    }
}
impl From<&str> for SqlValue {
    fn from(v: &str) -> Self {
        SqlValue::Text(v.to_string())
    }
}
impl From<String> for SqlValue {
    fn from(v: String) -> Self {
        SqlValue::Text(v)
    }
}
impl From<Vec<u8>> for SqlValue {
    fn from(v: Vec<u8>) -> Self {
        SqlValue::Blob(v)
    }
}
impl<T: Into<SqlValue>> From<Option<T>> for SqlValue {
    fn from(v: Option<T>) -> Self {
        v.map(Into::into).unwrap_or(SqlValue::Null)
    }
}

impl SqlValue {
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            SqlValue::Integer(i) => Some(*i),
            _ => None,
        }
    }
    pub fn as_str(&self) -> Option<&str> {
        match self {
            SqlValue::Text(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            SqlValue::Real(f) => Some(*f),
            SqlValue::Integer(i) => Some(*i as f64),
            _ => None,
        }
    }
    pub fn is_null(&self) -> bool {
        matches!(self, SqlValue::Null)
    }
    /// The JSON rendering D1 uses: a blob is an array of byte numbers.
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            SqlValue::Null => serde_json::Value::Null,
            SqlValue::Integer(i) => (*i).into(),
            SqlValue::Real(f) => serde_json::Number::from_f64(*f)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            SqlValue::Text(s) => s.clone().into(),
            SqlValue::Blob(b) => b.iter().map(|x| serde_json::Value::from(*x)).collect(),
        }
    }
}

impl From<bool> for SqlValue {
    fn from(v: bool) -> Self {
        SqlValue::Integer(v as i64)
    }
}

/// Build a parameter list: `params![1, "a", None::<i64>]`.
#[macro_export]
macro_rules! params {
    ($($v:expr),* $(,)?) => { &[$($crate::SqlValue::from($v)),*] };
}

// ---------------------------------------------------------------------------
// Env: vars, KV, R2, outbound HTTP, logging
// ---------------------------------------------------------------------------

/// A plain-text variable from the deployment config.
pub fn var(name: &str) -> Option<String> {
    wit_env::var(name)
}

pub fn now_ms() -> i64 {
    wit_env::now_ms()
}

/// Outbound HTTP request. `req.url` must be absolute here.
pub fn fetch(req: Request) -> Result<Response> {
    Ok(wit_env::http_fetch(&req.into())?.into())
}

/// Options for [`fetch_with`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct FetchOptions {
    /// Give up when the whole response (head and body) has not arrived in
    /// time, as `AbortSignal.timeout(ms)` does on Cloudflare. The error
    /// then has [`Error::is_timeout`] true. The request may still have
    /// reached the server: retry with an idempotency key.
    ///
    /// The timeout never runs past the event's deadline (less a margin to
    /// act on the error), which counts from the event's last progress;
    /// `None` means exactly that remainder. Sub-millisecond timeouts round
    /// up to a millisecond. A request with less than the margin left is
    /// refused unsent (a timeout error), and after a timeout cut to the
    /// deadline no further outbound call fits in the event.
    pub timeout: Option<std::time::Duration>,
}

impl FetchOptions {
    pub fn timeout(timeout: std::time::Duration) -> Self {
        FetchOptions { timeout: Some(timeout) }
    }
}

/// [`fetch`] with options, for a buffered response (`stream::fetch` has no
/// timeout).
///
/// Like every outbound call it is an output point: the event's earlier
/// writes commit and are proven durable, and the egress check runs, before
/// the timeout starts. A timeout or any other error after that does not
/// undo those writes.
pub fn fetch_with(req: Request, options: FetchOptions) -> Result<Response> {
    let opts = wit_env::FetchOptions { timeout_ms: options.timeout.map(timeout_ms) };
    match wit_env::http_fetch_with(&req.into(), opts) {
        Ok(r) => Ok(r.into()),
        Err(wit_env::FetchError::Timeout(e)) => Err(Error::with_kind(format!("timeout: {e}"), ErrorKind::FetchTimeout)),
        Err(wit_env::FetchError::Failed(e)) => Err(Error::new(e)),
    }
}

/// Whole milliseconds, rounded up (a 0.4 ms timeout is 1 ms, not none).
fn timeout_ms(t: std::time::Duration) -> u32 {
    t.as_nanos().div_ceil(1_000_000).min(u32::MAX as u128) as u32
}

#[cfg(test)]
mod fetch_tests {
    #[test]
    fn timeouts_round_up_to_milliseconds() {
        use std::time::Duration;
        assert_eq!(super::timeout_ms(Duration::ZERO), 0);
        assert_eq!(super::timeout_ms(Duration::from_micros(400)), 1);
        assert_eq!(super::timeout_ms(Duration::from_millis(1500)), 1500);
        assert_eq!(super::timeout_ms(Duration::from_micros(1500_001)), 1501);
        assert_eq!(super::timeout_ms(Duration::from_secs(u64::MAX / 4)), u32::MAX);
    }
}

pub mod log {
    pub fn debug(msg: impl AsRef<str>) {
        super::wit_env::log(0, msg.as_ref())
    }
    pub fn info(msg: impl AsRef<str>) {
        super::wit_env::log(1, msg.as_ref())
    }
    pub fn warn(msg: impl AsRef<str>) {
        super::wit_env::log(2, msg.as_ref())
    }
    pub fn error(msg: impl AsRef<str>) {
        super::wit_env::log(3, msg.as_ref())
    }
}

/// A KV namespace binding (`kv_namespaces` in the config).
pub struct Kv(String);

impl Kv {
    pub fn new(binding: &str) -> Self {
        Kv(binding.to_string())
    }
    pub fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(wit_env::kv_get(&self.0, key)?)
    }
    pub fn get_text(&self, key: &str) -> Result<Option<String>> {
        self.get(key)?.map(|b| Ok(String::from_utf8(b)?)).transpose()
    }
    pub fn put(&self, key: &str, value: impl AsRef<[u8]>) -> Result<()> {
        Ok(wit_env::kv_put(&self.0, key, value.as_ref())?)
    }
    pub fn delete(&self, key: &str) -> Result<()> {
        Ok(wit_env::kv_delete(&self.0, key)?)
    }
    pub fn list(&self, prefix: &str, limit: u32) -> Result<Vec<String>> {
        Ok(wit_env::kv_list(&self.0, prefix, limit)?)
    }
}

/// An R2 bucket binding (`r2_buckets` in the config).
pub struct Bucket(String);

impl Bucket {
    pub fn new(binding: &str) -> Self {
        Bucket(binding.to_string())
    }
    pub fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(wit_env::r2_get(&self.0, key)?)
    }
    pub fn put(&self, key: &str, value: impl AsRef<[u8]>) -> Result<()> {
        Ok(wit_env::r2_put(&self.0, key, value.as_ref())?)
    }
    pub fn delete(&self, key: &str) -> Result<()> {
        Ok(wit_env::r2_delete(&self.0, key)?)
    }
    pub fn list(&self, prefix: &str, limit: u32) -> Result<Vec<String>> {
        Ok(wit_env::r2_list(&self.0, prefix, limit)?)
    }
}

/// A static assets binding (`assets.binding` in the config).
///
/// `fetch` serves a `GET` or `HEAD` request from the deployment's assets with
/// the config's `html_handling` and `not_found_handling`; other methods get
/// 405. The URL may be a path (`/style.css`) or an absolute URL.
pub struct Assets(String);

impl Assets {
    pub fn new(binding: &str) -> Self {
        Assets(binding.to_string())
    }
    pub fn fetch(&self, req: Request) -> Result<Response> {
        Ok(wit_assets::assets_fetch(&self.0, &req.into())?.into())
    }
}

// ---------------------------------------------------------------------------
// D1
// ---------------------------------------------------------------------------

/// A D1 database binding (`d1_databases` in the config).
///
/// ```ignore
/// let db = D1::new("DB");
/// db.prepare("INSERT INTO notes(body) VALUES (?)").bind(params!["hi"]).run()?;
/// let rows = db.prepare("SELECT * FROM notes").all()?.results();
/// ```
///
/// Every call goes to the node that owns the database. A call that writes
/// returns after the write is durable in the bucket; a read never uploads.
#[derive(Debug, Clone)]
pub struct D1(String);

/// A statement with its bound parameters. Exactly one SQL statement.
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    binding: String,
    sql: String,
    params: Vec<SqlValue>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct D1Meta {
    pub changes: u64,
    pub last_row_id: i64,
    pub duration_ms: f64,
    pub rows_written: u64,
    pub changed_db: bool,
}

/// One statement's result: typed rows plus meta.
#[derive(Debug, Clone, Default)]
pub struct D1Result {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<SqlValue>>,
    pub meta: D1Meta,
}

/// The result of [`D1::exec`].
#[derive(Debug, Clone, Default)]
pub struct D1ExecResult {
    pub count: u32,
    pub duration_ms: f64,
}

impl D1Result {
    /// Each row as a JSON object keyed by column name (D1's `results`).
    pub fn results(&self) -> Vec<serde_json::Map<String, serde_json::Value>> {
        self.rows
            .iter()
            .map(|r| self.columns.iter().cloned().zip(r.iter().map(SqlValue::to_json)).collect())
            .collect()
    }
    /// Each row deserialized from its JSON object.
    pub fn results_as<T: serde::de::DeserializeOwned>(&self) -> Result<Vec<T>> {
        self.results()
            .into_iter()
            .map(|m| Ok(serde_json::from_value(serde_json::Value::Object(m))?))
            .collect()
    }
    /// Each row as a column-name map of typed values.
    pub fn maps(&self) -> Vec<HashMap<String, SqlValue>> {
        self.rows
            .iter()
            .map(|r| self.columns.iter().cloned().zip(r.iter().cloned()).collect())
            .collect()
    }
    pub fn first(&self) -> Option<serde_json::Map<String, serde_json::Value>> {
        self.results().into_iter().next()
    }
}

impl From<wit_d1::D1Result> for D1Result {
    fn from(r: wit_d1::D1Result) -> Self {
        D1Result {
            columns: r.columns,
            rows: r.rows,
            meta: D1Meta {
                changes: r.meta.changes,
                last_row_id: r.meta.last_row_id,
                duration_ms: r.meta.duration_ms,
                rows_written: r.meta.rows_written,
                changed_db: r.meta.changed_db,
            },
        }
    }
}

impl D1 {
    pub fn new(binding: &str) -> Self {
        D1(binding.to_string())
    }

    pub fn prepare(&self, sql: impl Into<String>) -> PreparedStatement {
        PreparedStatement {
            binding: self.0.clone(),
            sql: sql.into(),
            params: Vec::new(),
        }
    }

    /// Run statements in one transaction: all of them, or none when any
    /// fails. One result per statement.
    pub fn batch(&self, statements: &[PreparedStatement]) -> Result<Vec<D1Result>> {
        let stmts: Vec<wit_d1::D1Statement> = statements
            .iter()
            .map(|s| wit_d1::D1Statement {
                sql: s.sql.clone(),
                params: s.params.clone(),
            })
            .collect();
        Ok(wit_d1::d1_batch(&self.0, &stmts)?.into_iter().map(Into::into).collect())
    }

    /// Run one or more statements without parameters (e.g. a schema) in one
    /// transaction.
    pub fn exec(&self, sql: &str) -> Result<D1ExecResult> {
        let r = wit_d1::d1_exec(&self.0, sql)?;
        Ok(D1ExecResult {
            count: r.count,
            duration_ms: r.duration_ms,
        })
    }
}

impl PreparedStatement {
    /// Bind positional parameters (`?` / `?NNN`), replacing earlier ones.
    pub fn bind(mut self, params: &[SqlValue]) -> Self {
        self.params = params.to_vec();
        self
    }

    /// Run the statement and return every row.
    pub fn all(&self) -> Result<D1Result> {
        let mut out = D1::new(&self.binding).batch(std::slice::from_ref(self))?;
        out.pop().ok_or_else(|| err!("no result"))
    }

    /// Same as [`all`](Self::all), named for statements run for effect.
    pub fn run(&self) -> Result<D1Result> {
        self.all()
    }

    /// The first row as a JSON object, or `None`.
    pub fn first(&self) -> Result<Option<serde_json::Map<String, serde_json::Value>>> {
        Ok(self.all()?.first())
    }

    /// The first row deserialized, or `None`.
    pub fn first_as<T: serde::de::DeserializeOwned>(&self) -> Result<Option<T>> {
        self.first()?
            .map(|m| Ok(serde_json::from_value(serde_json::Value::Object(m))?))
            .transpose()
    }

    /// One column of the first row, or `None` when there is no row.
    pub fn first_value(&self, column: &str) -> Result<Option<SqlValue>> {
        let r = self.all()?;
        let Some(row) = r.rows.into_iter().next() else { return Ok(None) };
        let i = r
            .columns
            .iter()
            .position(|c| c == column)
            .ok_or_else(|| err!("D1_COLUMN_NOTFOUND: column {column} not in the result"))?;
        Ok(row.into_iter().nth(i))
    }

    /// The rows as arrays of typed values.
    pub fn raw(&self) -> Result<Vec<Vec<SqlValue>>> {
        Ok(self.all()?.rows)
    }
}

// ---------------------------------------------------------------------------
// Streams
// ---------------------------------------------------------------------------

/// Streamed request and response bodies.
///
/// ```ignore
/// // Generate a large response without holding it in memory.
/// let mut w = stream::respond(200, &[("content-type", "application/octet-stream")])?;
/// for chunk in chunks { w.write(&chunk)?; }
/// w.finish()?;
/// Ok(Response::streamed())
/// ```
pub mod stream {
    use super::*;

    /// Largest body the SDK buffers for a handler that does not stream
    /// requests ([`Actor::STREAM_REQUESTS`], [`Worker::STREAM_REQUESTS`]).
    pub const MAX_BUFFERED_BODY: usize = 100 << 20;

    /// A body read incrementally.
    pub struct IncomingBody(pub(crate) wit_streams::IncomingBody);

    impl IncomingBody {
        /// Up to `max` bytes, or `None` at the end of the body.
        pub fn read(&mut self, max: usize) -> Result<Option<Vec<u8>>> {
            Ok(self.0.read(max.clamp(1, u32::MAX as usize) as u32)?)
        }

        /// The rest of the body, refusing more than `max` bytes.
        pub fn read_all(mut self, max: usize) -> Result<Vec<u8>> {
            let mut out = Vec::new();
            while let Some(chunk) = self.read(1 << 20)? {
                if out.len() + chunk.len() > max {
                    return Err(err!("body larger than {max} bytes"));
                }
                out.extend_from_slice(&chunk);
            }
            Ok(out)
        }
    }

    /// The body of a streamed response, sent to the client as it is
    /// written. Dropped without [`finish`](Self::finish), the response is
    /// aborted.
    pub struct BodyWriter(wit_streams::BodyWriter);

    impl BodyWriter {
        /// Waits while the client is behind.
        pub fn write(&mut self, chunk: &[u8]) -> Result<()> {
            Ok(self.0.write(chunk)?)
        }
        pub fn finish(self) -> Result<()> {
            Ok(self.0.finish()?)
        }
    }

    /// A response whose body is read incrementally.
    pub struct StreamedResponse {
        pub status: u16,
        pub headers: Vec<(String, String)>,
        pub body: IncomingBody,
    }

    impl StreamedResponse {
        pub(crate) fn from_wit(head: wit::ResponseHead, body: wit_streams::IncomingBody) -> Self {
            StreamedResponse {
                status: head.status,
                headers: head.headers,
                body: IncomingBody(body),
            }
        }

        pub fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        }

        /// Answer the current request with this response, passing the body
        /// through without copying it into the guest (a proxy).
        pub fn respond(self) -> Result<Response> {
            let head = wit::ResponseHead {
                status: self.status,
                headers: self.headers,
            };
            wit_streams::respond_with(&head, self.body.0)?;
            Ok(Response::streamed())
        }

        /// Read the whole body (up to [`MAX_BUFFERED_BODY`]).
        pub fn into_response(self) -> Result<Response> {
            Ok(Response {
                status: self.status,
                headers: self.headers,
                body: self.body.read_all(MAX_BUFFERED_BODY)?,
            })
        }
    }

    /// The body of the request being handled, when it arrived as a stream.
    /// Returns it once.
    pub fn request_body() -> Option<IncomingBody> {
        wit_streams::request_body().map(IncomingBody)
    }

    /// Start a streamed response to the request being handled. Return
    /// [`Response::streamed`] from the handler afterwards.
    ///
    /// In an actor this is the event's commit point: the writes made so far
    /// commit, and nothing is sent until they are durable. Storage is
    /// read-only for the rest of the event.
    pub fn respond(status: u16, headers: &[(&str, &str)]) -> Result<BodyWriter> {
        let head = wit::ResponseHead {
            status,
            headers: headers.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        };
        Ok(BodyWriter(wit_streams::respond_streaming(&head)?))
    }

    /// Outbound HTTP(S) with streamed bodies. `body`, when given, is sent
    /// instead of `req.body`.
    pub fn fetch(req: Request, body: Option<IncomingBody>) -> Result<StreamedResponse> {
        let (head, body) = wit_streams::http_fetch_streaming(&req.into(), body.map(|b| b.0))?;
        Ok(StreamedResponse::from_wit(head, body))
    }

    /// Buffer the current request's body into `req.body`, if it was streamed.
    pub(crate) fn buffer(req: &mut Request) -> Result<()> {
        if let Some(b) = request_body() {
            req.body = b.read_all(MAX_BUFFERED_BODY)?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// WebSockets
// ---------------------------------------------------------------------------

/// A WebSocket message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Text(String),
    Binary(Vec<u8>),
}

impl From<&str> for Message {
    fn from(s: &str) -> Self {
        Message::Text(s.to_string())
    }
}
impl From<String> for Message {
    fn from(s: String) -> Self {
        Message::Text(s)
    }
}
impl From<Vec<u8>> for Message {
    fn from(b: Vec<u8>) -> Self {
        Message::Binary(b)
    }
}

impl From<wit::WsMessage> for Message {
    fn from(m: wit::WsMessage) -> Self {
        match m {
            wit::WsMessage::Text(t) => Message::Text(t),
            wit::WsMessage::Binary(b) => Message::Binary(b),
        }
    }
}

/// A client connection an actor accepted. The handle is just an id: it stays
/// valid across eviction and failover while the connection is open.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WebSocket {
    id: String,
}

impl WebSocket {
    pub fn from_id(id: impl Into<String>) -> Self {
        WebSocket { id: id.into() }
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    /// Sent after the event's writes are durable; dropped if the event fails.
    pub fn send(&self, msg: impl Into<Message>) -> Result<()> {
        let m = match msg.into() {
            Message::Text(t) => wit::WsMessage::Text(t),
            Message::Binary(b) => wit::WsMessage::Binary(b),
        };
        Ok(wit_ws::send(&self.id, &m)?)
    }
    /// Close with `code` (1000 or 3000-4999). No close event follows.
    pub fn close(&self, code: u16, reason: &str) -> Result<()> {
        Ok(wit_ws::close(&self.id, code, reason)?)
    }
    /// A small value kept with the connection (at most 16 KiB). It is
    /// stored in the actor's database, in this event's transaction.
    pub fn set_attachment(&self, value: Option<&[u8]>) -> Result<()> {
        Ok(wit_ws::set_attachment(&self.id, value)?)
    }
    pub fn set_attachment_json<T: serde::Serialize>(&self, value: &T) -> Result<()> {
        self.set_attachment(Some(&serde_json::to_vec(value)?))
    }
    pub fn info(&self) -> Result<Option<websocket::Info>> {
        Ok(wit_ws::get(&self.id)?.map(Into::into))
    }
    pub fn attachment(&self) -> Result<Option<Vec<u8>>> {
        Ok(self.info()?.and_then(|i| i.attachment))
    }
    pub fn attachment_json<T: serde::de::DeserializeOwned>(&self) -> Result<Option<T>> {
        match self.attachment()? {
            Some(b) => Ok(Some(serde_json::from_slice(&b)?)),
            None => Ok(None),
        }
    }
}

/// Accept, dial and enumerate WebSockets (inside an actor), and dial a
/// request-scoped WebSocket from a worker ([`websocket::dial`]).
pub mod websocket {
    use super::*;

    /// A connection with its tags and attachment.
    #[derive(Debug, Clone)]
    pub struct Info {
        pub ws: WebSocket,
        pub tags: Vec<String>,
        pub attachment: Option<Vec<u8>>,
    }

    impl From<wit_ws::WebsocketInfo> for Info {
        fn from(i: wit_ws::WebsocketInfo) -> Self {
            Info {
                ws: WebSocket { id: i.id },
                tags: i.tags,
                attachment: i.attachment,
            }
        }
    }

    impl Info {
        pub fn attachment_json<T: serde::de::DeserializeOwned>(&self) -> Result<Option<T>> {
            match &self.attachment {
                Some(b) => Ok(Some(serde_json::from_slice(b)?)),
                None => Ok(None),
            }
        }
    }

    /// Accept the WebSocket upgrade this fetch is handling (forwarded by the
    /// worker with `stub.fetch(req)`), with up to 10 tags. Answer with
    /// [`Response::websocket`].
    pub fn accept(tags: &[&str]) -> Result<WebSocket> {
        accept_with(tags, None)
    }

    pub fn accept_with(tags: &[&str], attachment: Option<&[u8]>) -> Result<WebSocket> {
        let tags: Vec<String> = tags.iter().map(|t| t.to_string()).collect();
        Ok(WebSocket {
            id: wit_ws::accept(&tags, attachment)?,
        })
    }

    /// Open connections, optionally only those tagged `tag`.
    pub fn list(tag: Option<&str>) -> Result<Vec<Info>> {
        Ok(wit_ws::list(tag)?.into_iter().map(Into::into).collect())
    }

    /// The connections themselves (`ctx.getWebSockets(tag)`).
    pub fn all(tag: Option<&str>) -> Result<Vec<WebSocket>> {
        Ok(list(tag)?.into_iter().map(|i| i.ws).collect())
    }

    /// Dial a WebSocket server from an actor (Cloudflare: `fetch()` with
    /// `Upgrade: websocket`, then `accept()`). `url` is `ws://`, `wss://`,
    /// `http://` or `https://`; `headers` go with the handshake (e.g.
    /// `Authorization`, `Sec-WebSocket-Protocol`).
    ///
    /// The returned [`WebSocket`] works like an accepted one: messages from
    /// the server arrive in [`Actor::websocket_message`], its close in
    /// [`Actor::websocket_close`], each as its own event; sends leave once
    /// the event's writes are durable. The owner node holds the connection
    /// and the actor stays resident while it is open. If the actor moves to
    /// another node (failover), the connection closes and the actor gets a
    /// close event (code 1006) on its new owner; dial again there.
    pub fn connect(url: &str, headers: &[(&str, &str)]) -> Result<WebSocket> {
        connect_with(url, headers, &[], None)
    }

    /// [`connect`] with tags (for [`list`] and [`all`]) and an attachment.
    pub fn connect_with(url: &str, headers: &[(&str, &str)], tags: &[&str], attachment: Option<&[u8]>) -> Result<WebSocket> {
        let headers: Vec<(String, String)> = headers.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let tags: Vec<String> = tags.iter().map(|t| t.to_string()).collect();
        Ok(WebSocket {
            id: wit_wsc::connect(url, &headers, &tags, attachment)?,
        })
    }

    /// Dial a WebSocket server from a worker, for use within the current
    /// request. See [`ClientSocket`].
    pub fn dial(url: &str, headers: &[(&str, &str)]) -> Result<ClientSocket> {
        let headers: Vec<(String, String)> = headers.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        Ok(ClientSocket(wit_wsc::dial(url, &headers)?))
    }

    /// What [`ClientSocket::receive`] got.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum ClientEvent {
        Message(Message),
        /// The server closed the connection (1006: lost without a close
        /// frame). The socket is unusable afterwards.
        Close { code: u16, reason: String },
    }

    /// A worker's WebSocket connection, scoped to the request: it closes
    /// when dropped or when the request ends. Sends go out immediately (a
    /// worker has no storage to wait for).
    pub struct ClientSocket(wit_wsc::ClientSocket);

    impl ClientSocket {
        pub fn send(&self, msg: impl Into<Message>) -> Result<()> {
            let m = match msg.into() {
                Message::Text(t) => wit::WsMessage::Text(t),
                Message::Binary(b) => wit::WsMessage::Binary(b),
            };
            Ok(self.0.send(&m)?)
        }

        /// The next message or close, or `None` if nothing arrived within
        /// `timeout`.
        pub fn receive(&self, timeout: Duration) -> Result<Option<ClientEvent>> {
            let ms = timeout.as_millis().min(u32::MAX as u128) as u32;
            Ok(self.0.receive(ms)?.map(|e| match e {
                wit_wsc::ClientEvent::Message(m) => ClientEvent::Message(m.into()),
                wit_wsc::ClientEvent::Close((code, reason)) => ClientEvent::Close { code, reason },
            }))
        }

        /// Close with `code` (1000 or 3000-4999).
        pub fn close(&self, code: u16, reason: &str) -> Result<()> {
            Ok(self.0.close(code, reason)?)
        }
    }
}

// ---------------------------------------------------------------------------
// Queues
// ---------------------------------------------------------------------------

/// Options for [`Queue::send`].
#[derive(Debug, Clone, Default)]
pub struct SendOptions {
    /// Hold the message back for this many seconds (at most 86400). `None`
    /// uses the producer's `delivery_delay`.
    pub delay_seconds: Option<u32>,
    /// A hint for the consumer: `"json"`, `"text"` or `"bytes"` (default).
    pub content_type: Option<String>,
}

impl SendOptions {
    pub fn delay(seconds: u32) -> Self {
        SendOptions {
            delay_seconds: Some(seconds),
            ..Default::default()
        }
    }
}

/// One message of a [`Queue::send_batch`] call.
#[derive(Debug, Clone, Default)]
pub struct SendRequest {
    pub body: Vec<u8>,
    pub options: SendOptions,
}

impl SendRequest {
    pub fn new(body: impl Into<Vec<u8>>) -> Self {
        SendRequest {
            body: body.into(),
            options: SendOptions::default(),
        }
    }
    pub fn text(body: impl Into<String>) -> Self {
        let mut r = Self::new(body.into());
        r.options.content_type = Some("text".into());
        r
    }
    pub fn json<T: serde::Serialize>(value: &T) -> Result<Self> {
        let mut r = Self::new(serde_json::to_vec(value)?);
        r.options.content_type = Some("json".into());
        Ok(r)
    }
    pub fn with_delay(mut self, seconds: u32) -> Self {
        self.options.delay_seconds = Some(seconds);
        self
    }
}

impl From<SendRequest> for wit_qt::OutgoingMessage {
    fn from(r: SendRequest) -> Self {
        wit_qt::OutgoingMessage {
            body: r.body,
            content_type: r.options.content_type.unwrap_or_else(|| "bytes".into()),
            delay_seconds: r.options.delay_seconds,
        }
    }
}

/// A queue producer binding (`queues.producers` in the config). `send`
/// returns once the message is durable in the queue.
pub struct Queue(String);

impl Queue {
    pub fn new(binding: &str) -> Self {
        Queue(binding.to_string())
    }
    pub fn send(&self, body: impl Into<Vec<u8>>, options: SendOptions) -> Result<()> {
        self.send_batch([SendRequest {
            body: body.into(),
            options,
        }])
    }
    /// Send a JSON-serialized value (content type `json`).
    pub fn send_json<T: serde::Serialize>(&self, value: &T, mut options: SendOptions) -> Result<()> {
        options.content_type.get_or_insert_with(|| "json".into());
        self.send(serde_json::to_vec(value)?, options)
    }
    /// Send up to 100 messages (256 KB in total) in one durable write.
    pub fn send_batch(&self, messages: impl IntoIterator<Item = SendRequest>) -> Result<()> {
        let msgs: Vec<wit_qt::OutgoingMessage> = messages.into_iter().map(Into::into).collect();
        Ok(wit_queues::send(&self.0, &msgs)?)
    }
}

#[derive(Debug, Clone, Copy)]
enum Settle {
    Ack,
    Retry(Option<u32>),
}

type Settlements = Rc<RefCell<Vec<Option<Settle>>>>;

/// One delivered message. The first `ack`/`retry` call for a message wins.
#[derive(Debug, Clone)]
pub struct QueueMessage {
    /// Stable across redeliveries: usable as an idempotency key.
    pub id: String,
    /// When the message was sent (Unix epoch milliseconds).
    pub timestamp_ms: i64,
    pub body: Vec<u8>,
    pub content_type: String,
    /// Delivery attempts including this one (1 on first delivery).
    pub attempts: u32,
    index: usize,
    state: Settlements,
}

impl QueueMessage {
    fn settle(&self, s: Settle) {
        let mut st = self.state.borrow_mut();
        if st[self.index].is_none() {
            st[self.index] = Some(s);
        }
    }
    /// Acknowledge: the message is done and will not be delivered again.
    pub fn ack(&self) {
        self.settle(Settle::Ack)
    }
    /// Deliver again after the consumer's `retry_delay`.
    pub fn retry(&self) {
        self.settle(Settle::Retry(None))
    }
    /// Deliver again after `delay_seconds`.
    pub fn retry_after(&self, delay_seconds: u32) {
        self.settle(Settle::Retry(Some(delay_seconds)))
    }
    pub fn text(&self) -> Result<String> {
        Ok(String::from_utf8(self.body.clone())?)
    }
    pub fn json<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        Ok(serde_json::from_slice(&self.body)?)
    }
}

/// A batch of messages from one queue, delivered to [`Worker::queue`].
#[derive(Debug)]
pub struct MessageBatch {
    pub queue: String,
    pub messages: Vec<QueueMessage>,
    state: Settlements,
}

impl MessageBatch {
    fn settle_all(&self, s: Settle) {
        for slot in self.state.borrow_mut().iter_mut() {
            if slot.is_none() {
                *slot = Some(s);
            }
        }
    }
    /// Acknowledge every message not settled yet.
    pub fn ack_all(&self) {
        self.settle_all(Settle::Ack)
    }
    /// Retry every message not settled yet, after the consumer's `retry_delay`.
    pub fn retry_all(&self) {
        self.settle_all(Settle::Retry(None))
    }
    pub fn retry_all_after(&self, delay_seconds: u32) {
        self.settle_all(Settle::Retry(Some(delay_seconds)))
    }
}

// ---------------------------------------------------------------------------
// Workflows
// ---------------------------------------------------------------------------

/// The status of a workflow instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowStatus {
    Queued,
    Running,
    Paused,
    Waiting,
    Complete,
    Errored,
    Terminated,
}

impl WorkflowStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            WorkflowStatus::Queued => "queued",
            WorkflowStatus::Running => "running",
            WorkflowStatus::Paused => "paused",
            WorkflowStatus::Waiting => "waiting",
            WorkflowStatus::Complete => "complete",
            WorkflowStatus::Errored => "errored",
            WorkflowStatus::Terminated => "terminated",
        }
    }
}

impl From<wit_wft::InstanceStatus> for WorkflowStatus {
    fn from(s: wit_wft::InstanceStatus) -> Self {
        use wit_wft::InstanceStatus as S;
        match s {
            S::Queued => WorkflowStatus::Queued,
            S::Running => WorkflowStatus::Running,
            S::Paused => WorkflowStatus::Paused,
            S::Waiting => WorkflowStatus::Waiting,
            S::Complete => WorkflowStatus::Complete,
            S::Errored => WorkflowStatus::Errored,
            S::Terminated => WorkflowStatus::Terminated,
        }
    }
}

/// What [`WorkflowInstance::status`] reports.
#[derive(Debug, Clone)]
pub struct InstanceStatus {
    pub status: WorkflowStatus,
    /// The value `run` returned, once complete.
    pub output: Option<serde_json::Value>,
    pub error: Option<String>,
}

/// A workflow binding (`workflows` in the config).
pub struct Workflow(String);

impl Workflow {
    pub fn new(binding: &str) -> Self {
        Workflow(binding.to_string())
    }
    /// Create and queue a new instance. `id` defaults to a random id; an
    /// existing id is an error.
    pub fn create<P: serde::Serialize>(&self, id: Option<&str>, params: &P) -> Result<WorkflowInstance> {
        let params = serde_json::to_vec(params)?;
        let id = wit_workflows::create(&self.0, id, &params)?;
        Ok(WorkflowInstance {
            binding: self.0.clone(),
            id,
        })
    }
    /// A handle to an existing instance, or None when there is no instance
    /// with this id. An error is a failure to find out (retry it), never
    /// "not found".
    pub fn find(&self, id: &str) -> Result<Option<WorkflowInstance>> {
        Ok(wit_workflows::status_of(&self.0, id)?.map(|_| WorkflowInstance { binding: self.0.clone(), id: id.to_string() }))
    }

    /// A handle to an existing instance (an error when it does not exist).
    pub fn get(&self, id: &str) -> Result<WorkflowInstance> {
        let inst = WorkflowInstance {
            binding: self.0.clone(),
            id: id.to_string(),
        };
        inst.status()?;
        Ok(inst)
    }
}

/// A handle to one workflow instance.
#[derive(Debug, Clone)]
pub struct WorkflowInstance {
    binding: String,
    pub id: String,
}

impl WorkflowInstance {
    pub fn status(&self) -> Result<InstanceStatus> {
        let i = wit_workflows::status(&self.binding, &self.id)?;
        Ok(InstanceStatus {
            status: i.status.into(),
            output: i.output.map(|b| serde_json::from_slice(&b)).transpose()?,
            error: i.error,
        })
    }
    pub fn pause(&self) -> Result<()> {
        Ok(wit_workflows::control(&self.binding, &self.id, wit_wft::InstanceAction::Pause)?)
    }
    pub fn resume(&self) -> Result<()> {
        Ok(wit_workflows::control(&self.binding, &self.id, wit_wft::InstanceAction::Resume)?)
    }
    pub fn terminate(&self) -> Result<()> {
        Ok(wit_workflows::control(&self.binding, &self.id, wit_wft::InstanceAction::Terminate)?)
    }
    /// Deliver an event to the instance (`instance.sendEvent`). Returns once
    /// the event is durable in the instance's cell. The first
    /// [`WorkflowStep::wait_for_event`] for `event_type` that has not been
    /// satisfied yet consumes it, whether it is already waiting or reaches
    /// the wait later. `event_type` is 1-100 characters of `[A-Za-z0-9_-]`.
    pub fn send_event<P: serde::Serialize>(&self, event_type: &str, payload: &P) -> Result<()> {
        let payload = serde_json::to_vec(payload)?;
        Ok(wit_wf_events::send_event(&self.binding, &self.id, event_type, &payload)?)
    }
}

/// An event a [`WorkflowStep::wait_for_event`] received.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkflowStepEvent {
    pub event_type: String,
    /// The payload given to [`WorkflowInstance::send_event`].
    pub payload: serde_json::Value,
    /// When the event was sent (Unix epoch milliseconds).
    pub timestamp_ms: i64,
}

impl WorkflowStepEvent {
    pub fn payload_json<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        Ok(serde_json::from_value(self.payload.clone())?)
    }
}

/// How long [`WorkflowStep::wait_for_event`] waits by default (24 hours,
/// as on Cloudflare).
pub const DEFAULT_EVENT_TIMEOUT: Duration = Duration::from_secs(24 * 3600);
/// The longest wait (365 days).
pub const MAX_EVENT_TIMEOUT: Duration = Duration::from_secs(365 * 24 * 3600);

/// The input of [`WorkflowEntrypoint::run`].
#[derive(Debug, Clone)]
pub struct WorkflowEvent {
    pub instance_id: String,
    /// The params given to `create`, as JSON.
    pub payload: Vec<u8>,
    /// When the instance was created (Unix epoch milliseconds).
    pub timestamp_ms: i64,
}

impl WorkflowEvent {
    pub fn payload_json<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        Ok(serde_json::from_slice(&self.payload)?)
    }
}

/// How the delay between step retries grows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backoff {
    Constant,
    Linear,
    Exponential,
}

/// Retries of a failed step (Cloudflare's defaults: 5 retries, 10 s,
/// exponential).
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Retries after the first attempt.
    pub limit: u32,
    pub delay: Duration,
    pub backoff: Backoff,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            limit: 5,
            delay: Duration::from_secs(10),
            backoff: Backoff::Exponential,
        }
    }
}

/// Options for [`WorkflowStep::do_with`].
#[derive(Debug, Clone, Default)]
pub struct StepConfig {
    pub retries: RetryPolicy,
}

/// Durable steps of a workflow instance.
///
/// `run` is replayed from its first line every time the instance resumes.
/// A finished step returns its stored result without running its closure
/// again, so put every side effect and every value that must stay stable
/// inside a step. A replay runs at most one new step: a step call that runs
/// new work (a closure, the start of a sleep or of a wait) ends the replay
/// there and does not return; the host stores what it produced durably and
/// replays. So an `Err` from a step call is always a real outcome that `run`
/// may handle: a step that failed after its last retry
/// ([`Error::is_step_failure`]) or a wait that timed out
/// ([`Error::is_timeout`]).
pub struct WorkflowStep {
    completed: HashMap<String, Vec<u8>>,
    seen: HashMap<String, u32>,
}

impl WorkflowStep {
    fn new(completed: Vec<(String, Vec<u8>)>) -> Self {
        WorkflowStep {
            completed: completed.into_iter().collect(),
            seen: HashMap::new(),
        }
    }

    /// The storage key of the next step called `name`: repeated names get
    /// a counter suffix, deterministic across replays.
    fn key(&mut self, name: &str) -> String {
        let n = self.seen.entry(name.to_string()).or_insert(0);
        *n += 1;
        if *n == 1 {
            name.to_string()
        } else {
            format!("{name}#{n}")
        }
    }

    /// End this replay with `outcome`: the host takes it, and the guest
    /// exits at once, so nothing after the step runs in this replay (and
    /// `run` can never observe the suspension).
    fn suspend(&mut self, outcome: wit_wft::RunOutcome) -> ! {
        wit_wf_events::suspend(&outcome);
        std::process::exit(0)
    }

    /// Run a durable step with the default retry policy.
    pub fn do_<T, F>(&mut self, name: &str, f: F) -> Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        F: FnOnce() -> Result<T>,
    {
        self.do_with(name, StepConfig::default(), f)
    }

    /// Run a durable step. A failed attempt (the closure returns an error,
    /// panics, or the replay hits the event deadline or the memory limit)
    /// is retried by the host per `config.retries`. After the last retry
    /// this returns the step's error ([`ErrorKind::StepFailed`]) to `run`,
    /// on this and every later replay; the instance errors only if `run`
    /// returns it. A result is at most 1 MiB, and an instance's results at
    /// most 16 MiB together; a larger one fails the step the same way.
    pub fn do_with<T, F>(&mut self, name: &str, config: StepConfig, f: F) -> Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        F: FnOnce() -> Result<T>,
    {
        let key = self.key(name);
        if let Some(b) = self.completed.get(&key) {
            if let Some(failure) = b.strip_prefix(&[0]) {
                return Err(Error::with_kind(String::from_utf8_lossy(failure), ErrorKind::StepFailed));
            }
            return Ok(serde_json::from_slice(b)?);
        }
        let retries = wit_wft::RetryPolicy {
            limit: config.retries.limit,
            delay_ms: config.retries.delay.as_millis() as u64,
            backoff: match config.retries.backoff {
                Backoff::Constant => wit_wft::Backoff::Constant,
                Backoff::Linear => wit_wft::Backoff::Linear,
                Backoff::Exponential => wit_wft::Backoff::Exponential,
            },
        };
        // From here a trap is a failed attempt of this step.
        wit_wf_events::step_started(&key, retries);
        let failed = |name: String, error: String| {
            wit_wft::RunOutcome::StepFailed(wit_wft::StepFailure { name, error, retries })
        };
        let outcome = match f().and_then(|v| Ok(serde_json::to_vec(&v)?)) {
            Ok(result) => wit_wft::RunOutcome::StepDone((key, result)),
            Err(e) => failed(key, e.0),
        };
        self.suspend(outcome)
    }

    /// Suspend the instance for `duration`. The deadline is fixed the first
    /// time the sleep is reached; replays and failovers do not move it.
    pub fn sleep(&mut self, name: &str, duration: Duration) -> Result<()> {
        self.sleep_until(name, now_ms() + duration.as_millis() as i64)
    }

    /// Suspend the instance until `at_ms` (Unix epoch milliseconds).
    pub fn sleep_until(&mut self, name: &str, at_ms: i64) -> Result<()> {
        let key = self.key(name);
        if self.completed.contains_key(&key) {
            return Ok(());
        }
        self.suspend(wit_wft::RunOutcome::Sleep((key, at_ms)))
    }

    /// Suspend the instance until an event of `event_type` is sent to it
    /// ([`WorkflowInstance::send_event`]), and return that event
    /// (`step.waitForEvent`). An event sent before the instance got here is
    /// returned at once; each wait consumes exactly one event. While it
    /// waits the instance's status is `waiting`.
    ///
    /// When `timeout` (at most [`MAX_EVENT_TIMEOUT`]) passes first, this
    /// returns an error with [`ErrorKind::WaitTimeout`]
    /// ([`Error::is_timeout`]), which `run` may propagate (erroring the
    /// instance) or handle. The deadline is fixed the first time the wait
    /// is reached; replays return the stored event or timeout.
    pub fn wait_for_event(&mut self, name: &str, event_type: &str, timeout: Duration) -> Result<WorkflowStepEvent> {
        let key = self.key(name);
        if let Some(b) = self.completed.get(&key) {
            #[derive(serde::Deserialize)]
            struct Stored {
                event: Option<StoredEvent>,
                timeout: Option<String>,
            }
            #[derive(serde::Deserialize)]
            struct StoredEvent {
                #[serde(rename = "type")]
                event_type: String,
                #[serde(default)]
                payload: serde_json::Value,
                timestamp: i64,
            }
            let stored: Stored = serde_json::from_slice(b)?;
            return match (stored.event, stored.timeout) {
                (Some(e), _) => Ok(WorkflowStepEvent {
                    event_type: e.event_type,
                    payload: e.payload,
                    timestamp_ms: e.timestamp,
                }),
                (None, Some(t)) => Err(Error::with_kind(t, ErrorKind::WaitTimeout)),
                (None, None) => Err(err!("step {key} holds no event")),
            };
        }
        let timeout = timeout.min(MAX_EVENT_TIMEOUT);
        wit_wf_events::wait_for_event(&key, event_type);
        self.suspend(wit_wft::RunOutcome::Sleep((key, now_ms() + timeout.as_millis() as i64)))
    }
}

/// A workflow class (`class_name` in a `workflows` config entry).
pub trait WorkflowEntrypoint: 'static {
    /// The class name. Defaults to the Rust type name.
    const CLASS: &'static str = "";

    fn new() -> Self
    where
        Self: Sized;

    /// The workflow body, replayed from the start on every resume. The
    /// returned value becomes the instance's `output`.
    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<serde_json::Value>;
}

// ---------------------------------------------------------------------------
// Glue: the component export, used through `app!`
// ---------------------------------------------------------------------------

#[doc(hidden)]
pub trait DynActor {
    fn fetch(&mut self, req: Request) -> Result<Response>;
    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>>;
    fn alarm(&mut self) -> Result<()>;
    fn streams_requests(&self) -> bool;
    fn websocket_message(&mut self, ws: WebSocket, msg: Message) -> Result<()>;
    fn websocket_close(&mut self, ws: WebSocket, code: u16, reason: String, was_clean: bool) -> Result<()>;
    fn websocket_error(&mut self, ws: WebSocket, error: String) -> Result<()>;
}

impl<A: Actor> DynActor for A {
    fn fetch(&mut self, req: Request) -> Result<Response> {
        Actor::fetch(self, req)
    }
    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        Actor::call(self, method, payload)
    }
    fn alarm(&mut self) -> Result<()> {
        Actor::alarm(self)
    }
    fn streams_requests(&self) -> bool {
        A::STREAM_REQUESTS
    }
    fn websocket_message(&mut self, ws: WebSocket, msg: Message) -> Result<()> {
        Actor::websocket_message(self, ws, msg)
    }
    fn websocket_close(&mut self, ws: WebSocket, code: u16, reason: String, was_clean: bool) -> Result<()> {
        Actor::websocket_close(self, ws, code, reason, was_clean)
    }
    fn websocket_error(&mut self, ws: WebSocket, error: String) -> Result<()> {
        Actor::websocket_error(self, ws, error)
    }
}

/// The class name of an actor type: `A::CLASS` or the bare type name.
#[doc(hidden)]
pub fn class_name<A: Actor>() -> &'static str {
    if !A::CLASS.is_empty() {
        return A::CLASS;
    }
    let full = std::any::type_name::<A>();
    full.rsplit("::").next().unwrap_or(full)
}

#[doc(hidden)]
pub type ActorCtor = fn(ActorId) -> Box<dyn DynActor>;

#[doc(hidden)]
pub fn ctor<A: Actor>(id: ActorId) -> Box<dyn DynActor> {
    Box::new(A::new(id))
}

/// Implemented by `app!`.
#[doc(hidden)]
pub trait AppDef: 'static {
    fn actors() -> Vec<(&'static str, ActorCtor)>;
    fn worker_streams_requests() -> bool;
    fn worker_fetch(req: Request) -> Result<Response>;
    fn scheduled(cron: &str, scheduled_ms: i64) -> Result<()>;
    fn queue(batch: MessageBatch) -> Result<()> {
        Err(err!("no queue handler for {}", batch.queue))
    }
    fn workflows() -> Vec<(&'static str, WorkflowCtor)> {
        Vec::new()
    }
}

#[doc(hidden)]
pub trait DynWorkflow {
    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<serde_json::Value>;
}

impl<W: WorkflowEntrypoint> DynWorkflow for W {
    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<serde_json::Value> {
        WorkflowEntrypoint::run(self, event, step)
    }
}

#[doc(hidden)]
pub type WorkflowCtor = fn() -> Box<dyn DynWorkflow>;

#[doc(hidden)]
pub fn workflow_ctor<W: WorkflowEntrypoint>() -> Box<dyn DynWorkflow> {
    Box::new(W::new())
}

/// The class name of a workflow type: `W::CLASS` or the bare type name.
#[doc(hidden)]
pub fn workflow_class_name<W: WorkflowEntrypoint>() -> &'static str {
    if !W::CLASS.is_empty() {
        return W::CLASS;
    }
    let full = std::any::type_name::<W>();
    full.rsplit("::").next().unwrap_or(full)
}

thread_local! {
    static LIVE: RefCell<HashMap<(String, String), Box<dyn DynActor>>> = RefCell::new(HashMap::new());
}

fn with_actor<T: AppDef, R>(
    id: wit::ActorId,
    f: impl FnOnce(&mut dyn DynActor) -> Result<R>,
) -> Result<R> {
    let key = (id.class.clone(), id.name.clone());
    // Take the actor out of the map while it runs, so a re-entrant call that
    // lands in this same instance cannot alias it.
    let existing = LIVE.with(|m| m.borrow_mut().remove(&key));
    let mut actor = match existing {
        Some(a) => a,
        None => {
            let ctor = T::actors()
                .into_iter()
                .find(|(c, _)| *c == id.class)
                .map(|(_, c)| c)
                .ok_or_else(|| err!("unknown actor class {}", id.class))?;
            ctor(id.into())
        }
    };
    let out = f(actor.as_mut());
    LIVE.with(|m| m.borrow_mut().insert(key, actor));
    out
}

fn error_response(e: Error) -> wit::HttpResponse {
    status_response(500, e)
}

fn status_response(status: u16, e: Error) -> wit::HttpResponse {
    wit::HttpResponse {
        status,
        headers: vec![("content-type".into(), "text/plain; charset=utf-8".into())],
        body: e.0.into_bytes(),
    }
}

#[doc(hidden)]
pub struct Component<T>(PhantomData<T>);

impl<T: AppDef> wit_handlers::Guest for Component<T> {
    fn actor_classes() -> Vec<String> {
        T::actors().into_iter().map(|(c, _)| c.to_string()).collect()
    }

    fn worker_fetch(req: wit::HttpRequest) -> wit::HttpResponse {
        let mut req: Request = req.into();
        if !T::worker_streams_requests() {
            if let Err(e) = stream::buffer(&mut req) {
                return status_response(413, e);
            }
        }
        match T::worker_fetch(req) {
            Ok(r) => r.into(),
            Err(e) => error_response(e),
        }
    }

    fn actor_fetch(
        id: wit::ActorId,
        req: wit::HttpRequest,
    ) -> std::result::Result<wit::HttpResponse, String> {
        with_actor::<T, _>(id, |a| {
            let mut req: Request = req.into();
            if !a.streams_requests() {
                if let Err(e) = stream::buffer(&mut req) {
                    return Ok(Response::new(413, e.0));
                }
            }
            a.fetch(req)
        })
        .map(Into::into)
        .map_err(|e| e.0)
    }

    fn actor_websocket_message(
        id: wit::ActorId,
        conn: String,
        msg: wit::WsMessage,
    ) -> std::result::Result<(), String> {
        with_actor::<T, _>(id, |a| a.websocket_message(WebSocket { id: conn }, msg.into())).map_err(|e| e.0)
    }

    fn actor_websocket_close(
        id: wit::ActorId,
        conn: String,
        code: u16,
        reason: String,
        was_clean: bool,
    ) -> std::result::Result<(), String> {
        with_actor::<T, _>(id, |a| a.websocket_close(WebSocket { id: conn }, code, reason, was_clean))
            .map_err(|e| e.0)
    }

    fn actor_websocket_error(id: wit::ActorId, conn: String, error: String) -> std::result::Result<(), String> {
        with_actor::<T, _>(id, |a| a.websocket_error(WebSocket { id: conn }, error)).map_err(|e| e.0)
    }

    fn actor_call(
        id: wit::ActorId,
        method: String,
        payload: Vec<u8>,
    ) -> std::result::Result<Vec<u8>, String> {
        with_actor::<T, _>(id, |a| a.call(&method, payload)).map_err(|e| e.0)
    }

    fn actor_alarm(id: wit::ActorId) -> std::result::Result<(), String> {
        with_actor::<T, _>(id, |a| a.alarm()).map_err(|e| e.0)
    }

    fn scheduled(cron: String, scheduled_ms: i64) -> std::result::Result<(), String> {
        T::scheduled(&cron, scheduled_ms).map_err(|e| e.0)
    }
}

impl<T: AppDef> wit_consumer::Guest for Component<T> {
    fn queue(batch: wit_qt::QueueBatch) -> wit_qt::QueueOutcome {
        let state: Settlements = Rc::new(RefCell::new(vec![None; batch.messages.len()]));
        let ids: Vec<String> = batch.messages.iter().map(|m| m.id.clone()).collect();
        let messages = batch
            .messages
            .into_iter()
            .enumerate()
            .map(|(index, m)| QueueMessage {
                id: m.id,
                timestamp_ms: m.timestamp_ms,
                body: m.body,
                content_type: m.content_type,
                attempts: m.attempts,
                index,
                state: state.clone(),
            })
            .collect();
        let result = T::queue(MessageBatch {
            queue: batch.queue,
            messages,
            state: state.clone(),
        });
        let (default, error) = match result {
            Ok(()) => (Settle::Ack, None),
            Err(e) => (Settle::Retry(None), Some(e.0)),
        };
        let st = state.borrow();
        let settlements = ids
            .into_iter()
            .zip(st.iter())
            .map(|(id, s)| {
                let s = match s.unwrap_or(default) {
                    Settle::Ack => wit_qt::Settlement::Ack,
                    Settle::Retry(d) => wit_qt::Settlement::Retry(d),
                };
                (id, s)
            })
            .collect();
        wit_qt::QueueOutcome { settlements, error }
    }
}

impl<T: AppDef> wit_runner::Guest for Component<T> {
    fn workflow_classes() -> Vec<String> {
        T::workflows().into_iter().map(|(c, _)| c.to_string()).collect()
    }

    fn run(
        class: String,
        event: wit_wft::WorkflowEvent,
        completed: Vec<(String, Vec<u8>)>,
    ) -> wit_wft::RunOutcome {
        let Some(ctor) = T::workflows().into_iter().find(|(c, _)| *c == class).map(|(_, c)| c) else {
            return wit_wft::RunOutcome::Failed(format!("unknown workflow class {class}"));
        };
        let mut wf = ctor();
        let mut step = WorkflowStep::new(completed);
        let result = wf.run(
            WorkflowEvent {
                instance_id: event.instance_id,
                payload: event.payload,
                timestamp_ms: event.timestamp_ms,
            },
            &mut step,
        );
        // A step that ran (or a sleep or a wait that began) ended the guest
        // call through `workflow-events.suspend`: getting here means `run`
        // returned.
        match result.and_then(|v| Ok(serde_json::to_vec(&v)?)) {
            Ok(out) => wit_wft::RunOutcome::Complete(out),
            Err(e) => wit_wft::RunOutcome::Failed(e.0),
        }
    }
}

/// A worker for apps that only expose actors: `/<class>/<name>/<rest>` is
/// routed to actor `class:name` with the url rewritten to `/<rest>`.
pub struct DefaultRouter;

impl Worker for DefaultRouter {
    fn fetch(mut req: Request) -> Result<Response> {
        let path = req.path().to_string();
        let query = req.url[path.len()..].to_string();
        let mut parts = path.trim_start_matches('/').splitn(3, '/');
        let (Some(class), Some(name)) = (parts.next(), parts.next()) else {
            return Ok(Response::new(404, "expected /<class>/<name>/..."));
        };
        let (class, name) = (class.to_string(), name.to_string());
        req.url = format!("/{}{}", parts.next().unwrap_or(""), query);
        actor(&class, name).fetch(req)
    }
}

/// Declare the application: its worker, its actor classes and its workflow
/// classes.
///
/// `cytra_sdk::app!(worker = MyWorker, actors = [Counter, Room]);`
/// `cytra_sdk::app!(actors = [Counter]);` uses [`DefaultRouter`].
/// `cytra_sdk::app!(worker = MyWorker, actors = [Sink], workflows = [Signup]);`
#[macro_export]
macro_rules! app {
    (actors = [$($actor:ty),* $(,)?] $(,)?) => {
        $crate::app!(worker = $crate::DefaultRouter, actors = [$($actor),*], workflows = []);
    };
    (actors = [$($actor:ty),* $(,)?], workflows = [$($wf:ty),* $(,)?] $(,)?) => {
        $crate::app!(worker = $crate::DefaultRouter, actors = [$($actor),*], workflows = [$($wf),*]);
    };
    (worker = $worker:ty, actors = [$($actor:ty),* $(,)?] $(,)?) => {
        $crate::app!(worker = $worker, actors = [$($actor),*], workflows = []);
    };
    (worker = $worker:ty, actors = [$($actor:ty),* $(,)?], workflows = [$($wf:ty),* $(,)?] $(,)?) => {
        #[doc(hidden)]
        pub struct __CytraApp;
        impl $crate::AppDef for __CytraApp {
            fn actors() -> ::std::vec::Vec<(&'static str, $crate::ActorCtor)> {
                ::std::vec![$(($crate::class_name::<$actor>(), $crate::ctor::<$actor> as $crate::ActorCtor)),*]
            }
            fn worker_streams_requests() -> bool {
                <$worker as $crate::Worker>::STREAM_REQUESTS
            }
            fn worker_fetch(req: $crate::Request) -> $crate::Result<$crate::Response> {
                <$worker as $crate::Worker>::fetch(req)
            }
            fn scheduled(cron: &str, ms: i64) -> $crate::Result<()> {
                <$worker as $crate::Worker>::scheduled(cron, ms)
            }
            fn queue(batch: $crate::MessageBatch) -> $crate::Result<()> {
                <$worker as $crate::Worker>::queue(batch)
            }
            fn workflows() -> ::std::vec::Vec<(&'static str, $crate::WorkflowCtor)> {
                ::std::vec![$(($crate::workflow_class_name::<$wf>(), $crate::workflow_ctor::<$wf> as $crate::WorkflowCtor)),*]
            }
        }
        #[doc(hidden)]
        type __CytraComponent = $crate::Component<__CytraApp>;
        $crate::bindings::__export_app!(__CytraComponent with_types_in $crate::bindings);
    };
}

pub mod prelude {
    pub use crate::{storage, stream, websocket};
    pub use crate::{
        actor, err, fetch, fetch_with, log, now_ms, params, var, Actor, ActorId, ActorStub, Assets, Backoff,
        Bucket, D1Result, Error, ErrorKind, FetchOptions, InstanceStatus, Kv, Message, MessageBatch, PreparedStatement,
        Queue, QueueMessage, Request, Response, Result, RetryPolicy, SendOptions, SendRequest,
        SqlValue, StepConfig, WebSocket, Worker, Workflow, WorkflowEntrypoint, WorkflowEvent,
        WorkflowInstance, WorkflowStatus, WorkflowStep, WorkflowStepEvent, D1,
    };
}
