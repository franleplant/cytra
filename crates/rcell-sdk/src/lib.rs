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
use bindings::rcell::app::assets as wit_assets;
use bindings::rcell::app::d1 as wit_d1;
use bindings::rcell::app::env as wit_env;
use bindings::rcell::app::storage as wit_storage;
use bindings::rcell::app::streams as wit_streams;
use bindings::rcell::app::types as wit;
use bindings::rcell::app::websockets as wit_ws;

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

/// Accept and enumerate WebSockets (inside an actor).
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

/// Declare the application: its worker and its actor classes.
///
/// `rcell_sdk::app!(worker = MyWorker, actors = [Counter, Room]);`
/// `rcell_sdk::app!(actors = [Counter]);` uses [`DefaultRouter`].
#[macro_export]
macro_rules! app {
    (actors = [$($actor:ty),* $(,)?] $(,)?) => {
        $crate::app!(worker = $crate::DefaultRouter, actors = [$($actor),*]);
    };
    (worker = $worker:ty, actors = [$($actor:ty),* $(,)?] $(,)?) => {
        #[doc(hidden)]
        pub struct __RcellApp;
        impl $crate::AppDef for __RcellApp {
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
        }
        #[doc(hidden)]
        type __RcellComponent = $crate::Component<__RcellApp>;
        $crate::bindings::__export_app!(__RcellComponent with_types_in $crate::bindings);
    };
}

pub mod prelude {
    pub use crate::{storage, stream, websocket};
    pub use crate::{
        actor, err, fetch, log, now_ms, params, var, Actor, ActorId, ActorStub, Assets, Bucket,
        D1Result, Error, Kv, Message, PreparedStatement, Request, Response, Result, SqlValue,
        WebSocket, Worker, D1,
    };
}
