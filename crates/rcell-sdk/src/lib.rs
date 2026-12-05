//! Write rcell applications in Rust.
//!
//! An application is one wasm component with a stateless [`Worker`] entry
//! point and any number of [`Actor`] classes. Build it for
//! `wasm32-wasip2` and deploy the `.wasm` with `rcell deploy`.
//!
//! ```ignore
//! use rcell_sdk::prelude::*;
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
//! rcell_sdk::app!(worker = App, actors = [Counter]);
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
        default_bindings_module: "rcell_sdk::bindings",
    });
}

use bindings::exports::rcell::app::handlers as wit_handlers;
use bindings::exports::rcell::app::queue_consumer as wit_consumer;
use bindings::exports::rcell::app::workflow_runner as wit_runner;
use bindings::rcell::app::env as wit_env;
use bindings::rcell::app::queue_types as wit_qt;
use bindings::rcell::app::queues as wit_queues;
use bindings::rcell::app::workflow_types as wit_wft;
use bindings::rcell::app::workflows as wit_workflows;
use std::rc::Rc;
use std::time::Duration;

pub use serde_json;
use bindings::rcell::app::storage as wit_storage;
use bindings::rcell::app::types as wit;

pub use wit::SqlValue;

/// Errors are plain strings at the component boundary.
#[derive(Debug, Clone)]
pub struct Error(pub String);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl From<String> for Error {
    fn from(s: String) -> Self {
        Error(s)
    }
}
impl From<&str> for Error {
    fn from(s: &str) -> Self {
        Error(s.to_string())
    }
}
impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error(format!("json: {e}"))
    }
}
impl From<std::string::FromUtf8Error> for Error {
    fn from(e: std::string::FromUtf8Error) -> Self {
        Error(format!("utf8: {e}"))
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Shorthand for building an [`Error`] from a format string.
#[macro_export]
macro_rules! err {
    ($($t:tt)*) => { $crate::Error(format!($($t)*)) };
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
}

/// The stateless entry point that receives every public request.
pub trait Worker: 'static {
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
pub struct Message {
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

impl Message {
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
    pub messages: Vec<Message>,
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
}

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

const SUSPENDED: &str = "rcell: the workflow step suspended this replay";

/// Durable steps of a workflow instance.
///
/// `run` is replayed from its first line every time the instance resumes.
/// A finished step returns its stored result without running its closure
/// again, so put every side effect and every value that must stay stable
/// inside a step. A replay runs at most one new step: when a step's closure
/// has run (or a sleep has begun), every later step call returns an error
/// that `run` should propagate with `?`; the host stores the result durably
/// and replays.
pub struct WorkflowStep {
    completed: HashMap<String, Vec<u8>>,
    seen: HashMap<String, u32>,
    outcome: Option<wit_wft::RunOutcome>,
}

impl WorkflowStep {
    fn new(completed: Vec<(String, Vec<u8>)>) -> Self {
        WorkflowStep {
            completed: completed.into_iter().collect(),
            seen: HashMap::new(),
            outcome: None,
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

    fn suspend(&mut self, outcome: wit_wft::RunOutcome) -> Error {
        self.outcome = Some(outcome);
        Error(SUSPENDED.into())
    }

    /// Run a durable step with the default retry policy.
    pub fn do_<T, F>(&mut self, name: &str, f: F) -> Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        F: FnOnce() -> Result<T>,
    {
        self.do_with(name, StepConfig::default(), f)
    }

    /// Run a durable step. A failed closure is retried by the host per
    /// `config.retries`; after the last retry the instance is errored.
    pub fn do_with<T, F>(&mut self, name: &str, config: StepConfig, f: F) -> Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        F: FnOnce() -> Result<T>,
    {
        if self.outcome.is_some() {
            return Err(Error(SUSPENDED.into()));
        }
        let key = self.key(name);
        if let Some(b) = self.completed.get(&key) {
            return Ok(serde_json::from_slice(b)?);
        }
        let outcome = match f() {
            Ok(v) => wit_wft::RunOutcome::StepDone((key, serde_json::to_vec(&v)?)),
            Err(e) => wit_wft::RunOutcome::StepFailed(wit_wft::StepFailure {
                name: key,
                error: e.0,
                retries: wit_wft::RetryPolicy {
                    limit: config.retries.limit,
                    delay_ms: config.retries.delay.as_millis() as u64,
                    backoff: match config.retries.backoff {
                        Backoff::Constant => wit_wft::Backoff::Constant,
                        Backoff::Linear => wit_wft::Backoff::Linear,
                        Backoff::Exponential => wit_wft::Backoff::Exponential,
                    },
                },
            }),
        };
        Err(self.suspend(outcome))
    }

    /// Suspend the instance for `duration`. The deadline is fixed the first
    /// time the sleep is reached; replays and failovers do not move it.
    pub fn sleep(&mut self, name: &str, duration: Duration) -> Result<()> {
        self.sleep_until(name, now_ms() + duration.as_millis() as i64)
    }

    /// Suspend the instance until `at_ms` (Unix epoch milliseconds).
    pub fn sleep_until(&mut self, name: &str, at_ms: i64) -> Result<()> {
        if self.outcome.is_some() {
            return Err(Error(SUSPENDED.into()));
        }
        let key = self.key(name);
        if self.completed.contains_key(&key) {
            return Ok(());
        }
        Err(self.suspend(wit_wft::RunOutcome::Sleep((key, at_ms))))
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
    wit::HttpResponse {
        status: 500,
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
        match T::worker_fetch(req.into()) {
            Ok(r) => r.into(),
            Err(e) => error_response(e),
        }
    }

    fn actor_fetch(
        id: wit::ActorId,
        req: wit::HttpRequest,
    ) -> std::result::Result<wit::HttpResponse, String> {
        with_actor::<T, _>(id, |a| a.fetch(req.into()))
            .map(Into::into)
            .map_err(|e| e.0)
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
            .map(|(index, m)| Message {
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
        // A step that ran (or a sleep that began) decides the outcome, even
        // if `run` swallowed the suspension error.
        if let Some(o) = step.outcome.take() {
            return o;
        }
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
/// `rcell_sdk::app!(worker = MyWorker, actors = [Counter, Room]);`
/// `rcell_sdk::app!(actors = [Counter]);` uses [`DefaultRouter`].
/// `rcell_sdk::app!(worker = MyWorker, actors = [Sink], workflows = [Signup]);`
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
        pub struct __RcellApp;
        impl $crate::AppDef for __RcellApp {
            fn actors() -> ::std::vec::Vec<(&'static str, $crate::ActorCtor)> {
                ::std::vec![$(($crate::class_name::<$actor>(), $crate::ctor::<$actor> as $crate::ActorCtor)),*]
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
        type __RcellComponent = $crate::Component<__RcellApp>;
        $crate::bindings::__export_app!(__RcellComponent with_types_in $crate::bindings);
    };
}

pub mod prelude {
    pub use crate::storage;
    pub use crate::{
        actor, err, fetch, log, now_ms, params, var, Actor, ActorId, ActorStub, Backoff, Bucket,
        Error, InstanceStatus, Kv, Message, MessageBatch, Queue, Request, Response, Result,
        RetryPolicy, SendOptions, SendRequest, SqlValue, StepConfig, Worker, Workflow,
        WorkflowEntrypoint, WorkflowEvent, WorkflowInstance, WorkflowStatus, WorkflowStep,
    };
}
