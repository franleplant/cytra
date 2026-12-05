//! The wasm engine: wasmtime component bindings and the host side of the
//! `rcell:app` world.
//!
//! An instance is the unit of isolation, like a V8 isolate in celld: each
//! resident actor gets its own instance (its own linear memory, memory limit
//! and deadline), and each worker request gets a fresh one.

use crate::config::AppConfig;
use crate::node::Node;
use crate::types::{self, now_ms, Event, HttpReq, HttpResp, KvOp, Reply, Scope};
use anyhow::{anyhow, Result};
use rusqlite::types::{Value as SqlV, ValueRef};
use std::sync::{Arc, Weak};
use std::time::Duration;
use wasmtime::component::{Component, HasSelf, Linker, ResourceTable};
use wasmtime::{Config, Store, StoreLimits, StoreLimitsBuilder};
use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};

wasmtime::component::bindgen!({
    path: "../../wit",
    world: "app",
    imports: { default: async },
    exports: { default: async },
});

use rcell::app::queue_types::{OutgoingMessage, QueueBatch, QueueMessage, Settlement};
use rcell::app::types::{ActorId, HttpRequest, HttpResponse, SqlResult, SqlValue};
pub use rcell::app::workflow_types::{Backoff, InstanceAction, InstanceInfo, InstanceStatus, RetryPolicy, RunOutcome, WorkflowEvent};

/// Epoch ticks per second (see `Engine::new`).
const TICKS_PER_SEC: u64 = 100;

pub struct Engine {
    pub engine: wasmtime::Engine,
    linker: Linker<HostState>,
    /// Compiled components by content hash: a redeploy of the same binary,
    /// or deploy + serve in one process, compiles once.
    compiled: std::sync::Mutex<std::collections::HashMap<[u8; 32], Component>>,
}

impl Engine {
    pub fn new() -> Result<Arc<Engine>> {
        let mut cfg = Config::new();
        cfg.wasm_component_model(true);
        cfg.epoch_interruption(true);
        let engine = wasmtime::Engine::new(&cfg)?;
        // A coarse clock for event deadlines.
        let weak = engine.weak();
        std::thread::Builder::new()
            .name("rcell-epoch".into())
            .spawn(move || loop {
                std::thread::sleep(Duration::from_millis(1000 / TICKS_PER_SEC));
                match weak.upgrade() {
                    Some(e) => e.increment_epoch(),
                    None => return,
                }
            })?;
        let mut linker = Linker::<HostState>::new(&engine);
        wasmtime_wasi::p2::add_to_linker_async(&mut linker)?;
        App::add_to_linker::<HostState, HasSelf<HostState>>(&mut linker, |s| s)?;
        Ok(Arc::new(Engine { engine, linker, compiled: Default::default() }))
    }

    /// Compile and validate a deployment's component.
    pub async fn load(self: &Arc<Self>, version: u64, wasm: &[u8], config: AppConfig) -> Result<Arc<LoadedApp>> {
        let hash: [u8; 32] = <sha2::Sha256 as sha2::Digest>::digest(wasm).into();
        let cached = self.compiled.lock().unwrap().get(&hash).cloned();
        let component = match cached {
            Some(c) => c,
            None => {
                // Compiling is CPU-bound and can take seconds: keep it off
                // the async workers.
                let engine = self.engine.clone();
                let bytes = wasm.to_vec();
                let c = tokio::task::spawn_blocking(move || Component::new(&engine, &bytes))
                    .await?
                    .map_err(|e| anyhow!("compiling component: {e:?}"))?;
                self.compiled.lock().unwrap().insert(hash, c.clone());
                c
            }
        };
        let pre = self
            .linker
            .instantiate_pre(&component)
            .and_then(AppPre::new)
            .map_err(|e| anyhow!("component does not implement the rcell:app world: {e:?}"))?;
        let mut app = LoadedApp {
            version,
            config,
            pre,
            classes: Vec::new(),
            workflow_classes: Vec::new(),
            limits: Limits::default(),
        };
        let mut inst = app.instantiate(HostState::detached()).await?;
        app.classes = inst
            .bindings
            .rcell_app_handlers()
            .call_actor_classes(&mut inst.store)
            .await?;
        app.workflow_classes = inst
            .bindings
            .rcell_app_workflow_runner()
            .call_workflow_classes(&mut inst.store)
            .await?;
        Ok(Arc::new(app))
    }
}

#[derive(Clone, Debug)]
pub struct Limits {
    pub memory_bytes: usize,
    pub event_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            // Matches a Durable Object's 128 MB isolate limit.
            memory_bytes: 128 << 20,
            event_timeout: Duration::from_secs(30),
        }
    }
}

/// One deployment, compiled and ready to instantiate.
pub struct LoadedApp {
    pub version: u64,
    pub config: AppConfig,
    pre: AppPre<HostState>,
    pub classes: Vec<String>,
    pub workflow_classes: Vec<String>,
    pub limits: Limits,
}

pub struct Instance {
    pub store: Store<HostState>,
    pub bindings: App,
}

impl LoadedApp {
    pub async fn instantiate(&self, mut state: HostState) -> Result<Instance> {
        state.limits = StoreLimitsBuilder::new()
            .memory_size(self.limits.memory_bytes)
            .instances(16)
            .build();
        let mut store = Store::new(self.pre.engine(), state);
        store.limiter(|s| &mut s.limits);
        store.set_epoch_deadline(self.limits.event_timeout.as_secs().max(1) * TICKS_PER_SEC);
        store.epoch_deadline_trap();
        let bindings = self.pre.instantiate_async(&mut store).await?;
        Ok(Instance { store, bindings })
    }

    /// Run the stateless worker entry point in a fresh instance.
    pub async fn worker_fetch(&self, node: &Arc<Node>, req: HttpReq) -> Result<HttpResp> {
        let mut inst = self.instantiate(HostState::worker(node)).await?;
        let resp = inst
            .bindings
            .rcell_app_handlers()
            .call_worker_fetch(&mut inst.store, &to_wit_req(req))
            .await?;
        Ok(from_wit_resp(resp))
    }

    pub async fn scheduled(&self, node: &Arc<Node>, cron: &str, at_ms: i64) -> Result<()> {
        let mut inst = self.instantiate(HostState::worker(node)).await?;
        inst.bindings
            .rcell_app_handlers()
            .call_scheduled(&mut inst.store, cron, at_ms)
            .await?
            .map_err(|e| anyhow!(e))
    }

    /// Deliver a batch to the worker's `queue` export in a fresh instance.
    /// `Err` means the instance trapped; a handler error is returned with
    /// the settlements the SDK computed for it.
    pub async fn queue_batch(
        &self,
        node: &Arc<Node>,
        queue: &str,
        messages: &[crate::queue::Delivered],
    ) -> Result<(Vec<(String, types::Settle)>, Option<String>)> {
        let mut inst = self.instantiate(HostState::worker(node)).await?;
        let batch = QueueBatch {
            queue: queue.to_string(),
            messages: messages
                .iter()
                .map(|m| QueueMessage {
                    id: m.id.clone(),
                    timestamp_ms: m.timestamp_ms,
                    body: m.body.clone(),
                    content_type: m.content_type.clone(),
                    attempts: m.attempts,
                })
                .collect(),
        };
        let out = inst
            .bindings
            .rcell_app_queue_consumer()
            .call_queue(&mut inst.store, &batch)
            .await?;
        let settlements = out
            .settlements
            .into_iter()
            .map(|(id, s)| {
                let s = match s {
                    Settlement::Ack => types::Settle::Ack,
                    Settlement::Retry(delay_seconds) => types::Settle::Retry { delay_seconds },
                };
                (id, s)
            })
            .collect();
        Ok((settlements, out.error))
    }

    /// Replay a workflow class once in a fresh instance. `Err` means the
    /// instance trapped.
    pub async fn workflow_run(
        &self,
        node: &Arc<Node>,
        chain: Vec<String>,
        class: &str,
        event: &WorkflowEvent,
        completed: &[(String, Vec<u8>)],
    ) -> Result<RunOutcome> {
        if !self.workflow_classes.iter().any(|c| c == class) {
            return Ok(RunOutcome::Failed(format!("the deployment has no workflow class {class:?}")));
        }
        let mut state = HostState::worker(node);
        state.chain = chain;
        let mut inst = self.instantiate(state).await?;
        Ok(inst
            .bindings
            .rcell_app_workflow_runner()
            .call_run(&mut inst.store, class, event, completed)
            .await?)
    }
}

impl Instance {
    /// Deliver an actor event. `Err` means the instance trapped (deadline,
    /// memory limit, panic) and must be discarded; a handler error is an
    /// `Ok(Reply::Error)`.
    pub async fn actor_event(&mut self, id: &ActorId, event: &Event, timeout: Duration) -> Result<Reply> {
        self.store
            .set_epoch_deadline(timeout.as_secs().max(1) * TICKS_PER_SEC);
        let h = self.bindings.rcell_app_handlers();
        Ok(match event {
            Event::Fetch { req } => {
                match h.call_actor_fetch(&mut self.store, id, &to_wit_req(req.clone())).await? {
                    Ok(resp) => Reply::Http { resp: from_wit_resp(resp) },
                    Err(message) => Reply::Error { message },
                }
            }
            Event::Call { method, payload } => {
                match h.call_actor_call(&mut self.store, id, method, payload).await? {
                    Ok(data) => Reply::Bytes { data },
                    Err(message) => Reply::Error { message },
                }
            }
            Event::Alarm => match h.call_actor_alarm(&mut self.store, id).await? {
                Ok(()) => Reply::Unit,
                Err(message) => Reply::Error { message },
            },
            Event::Kv { .. } | Event::Queue { .. } | Event::Workflow { .. } => {
                return Err(anyhow!("a service event was sent to an actor"))
            }
        })
    }
}

pub fn to_wit_req(r: HttpReq) -> HttpRequest {
    HttpRequest {
        method: r.method,
        url: r.url,
        headers: r.headers,
        body: r.body,
    }
}

pub fn from_wit_req(r: HttpRequest) -> HttpReq {
    HttpReq {
        method: r.method,
        url: r.url,
        headers: r.headers,
        body: r.body,
    }
}

pub fn from_wit_resp(r: HttpResponse) -> HttpResp {
    HttpResp {
        status: r.status,
        headers: r.headers,
        body: r.body,
    }
}

fn to_wit_resp(r: HttpResp) -> HttpResponse {
    HttpResponse {
        status: r.status,
        headers: r.headers,
        body: r.body,
    }
}

// ---------------------------------------------------------------------------
// Host state
// ---------------------------------------------------------------------------

pub struct HostState {
    wasi: WasiCtx,
    table: ResourceTable,
    limits: StoreLimits,
    node: Weak<Node>,
    /// The actor's database connection, for actor instances.
    pub conn: Option<rusqlite::Connection>,
    /// The scope running the current event, and the scopes that called it.
    pub chain: Vec<String>,
}

impl HostState {
    fn base(node: Weak<Node>) -> Self {
        // Guests get stdout/stderr (for panics and println!) and nothing else:
        // no filesystem, no sockets, no environment.
        let wasi = WasiCtx::builder().inherit_stderr().inherit_stdout().build();
        HostState {
            wasi,
            table: ResourceTable::new(),
            limits: StoreLimits::default(),
            node,
            conn: None,
            chain: Vec::new(),
        }
    }

    fn detached() -> Self {
        Self::base(Weak::new())
    }

    pub fn worker(node: &Arc<Node>) -> Self {
        Self::base(Arc::downgrade(node))
    }

    pub fn actor(node: &Arc<Node>, conn: rusqlite::Connection) -> Self {
        let mut s = Self::base(Arc::downgrade(node));
        s.conn = Some(conn);
        s
    }

    fn node(&self) -> Result<Arc<Node>, String> {
        self.node.upgrade().ok_or_else(|| "node is shutting down".to_string())
    }

    fn conn(&self) -> Result<&rusqlite::Connection, String> {
        self.conn
            .as_ref()
            .ok_or_else(|| "storage is only available inside an actor".to_string())
    }

    /// Prepare a dispatch without borrowing `self` across the await (the
    /// state holds a non-`Sync` SQLite connection).
    fn dispatcher(&self, scope: Scope, event: Event) -> impl std::future::Future<Output = Result<Reply, String>> + Send + 'static {
        let node = self.node();
        let chain = self.chain.clone();
        async move {
            node?.dispatch(scope, event, chain).await.map_err(|e| format!("{e:#}"))
        }
    }
}

impl WasiView for HostState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

// ---------------------------------------------------------------------------
// SQLite helpers (also used by the KV cell)
// ---------------------------------------------------------------------------

pub const SYSTEM_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS _rcell_kv(key TEXT PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _rcell_alarm(id INTEGER PRIMARY KEY CHECK (id = 1), at_ms INTEGER NOT NULL, retries INTEGER NOT NULL DEFAULT 0);
";

/// Statements an actor may not run: the host owns the transaction and the
/// journal, and an actor database cannot reach other files.
fn forbidden(query: &str) -> Option<&'static str> {
    let q = query.trim_start().to_ascii_uppercase();
    let first = q.split_whitespace().next().unwrap_or("");
    match first {
        "BEGIN" | "COMMIT" | "END" | "ROLLBACK" => Some("the host owns the transaction: each event is one transaction"),
        "ATTACH" | "DETACH" => Some("ATTACH is not allowed"),
        "VACUUM" => Some("VACUUM is not allowed inside an event"),
        "PRAGMA" if q.contains("JOURNAL_MODE") || q.contains("WAL_") || q.contains("LOCKING_MODE") || q.contains("SYNCHRONOUS") => {
            Some("this PRAGMA would break replication")
        }
        _ if q.contains("_LITESTREAM_") => Some("_litestream_ tables are reserved"),
        _ => None,
    }
}

pub fn sql_exec(conn: &rusqlite::Connection, query: &str, params: &[SqlValue]) -> Result<SqlResult, String> {
    if let Some(why) = forbidden(query) {
        return Err(why.to_string());
    }
    let mut stmt = conn.prepare(query).map_err(|e| e.to_string())?;
    for (i, p) in params.iter().enumerate() {
        let v = match p {
            SqlValue::Null => SqlV::Null,
            SqlValue::Integer(i) => SqlV::Integer(*i),
            SqlValue::Real(f) => SqlV::Real(*f),
            SqlValue::Text(s) => SqlV::Text(s.clone()),
            SqlValue::Blob(b) => SqlV::Blob(b.clone()),
        };
        stmt.raw_bind_parameter(i + 1, v).map_err(|e| e.to_string())?;
    }
    let columns: Vec<String> = stmt.column_names().into_iter().map(String::from).collect();
    let before = total_changes(conn);
    let mut rows_out = Vec::new();
    {
        let mut rows = stmt.raw_query();
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            let mut out = Vec::with_capacity(columns.len());
            for i in 0..columns.len() {
                out.push(match row.get_ref(i).map_err(|e| e.to_string())? {
                    ValueRef::Null => SqlValue::Null,
                    ValueRef::Integer(i) => SqlValue::Integer(i),
                    ValueRef::Real(f) => SqlValue::Real(f),
                    ValueRef::Text(t) => SqlValue::Text(String::from_utf8_lossy(t).into_owned()),
                    ValueRef::Blob(b) => SqlValue::Blob(b.to_vec()),
                });
            }
            rows_out.push(out);
        }
    }
    Ok(SqlResult {
        columns,
        rows: rows_out,
        rows_written: (total_changes(conn) - before).max(0) as u64,
    })
}

fn sqlerr(e: rusqlite::Error) -> String {
    e.to_string()
}

pub fn total_changes(conn: &rusqlite::Connection) -> i64 {
    conn.query_row("SELECT total_changes()", [], |r| r.get(0)).unwrap_or(0)
}

pub fn read_alarm(conn: &rusqlite::Connection) -> rusqlite::Result<Option<(i64, i64)>> {
    use rusqlite::OptionalExtension;
    conn.query_row("SELECT at_ms, retries FROM _rcell_alarm WHERE id = 1", [], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })
    .optional()
}

// ---------------------------------------------------------------------------
// Host imports
// ---------------------------------------------------------------------------

impl rcell::app::types::Host for HostState {}

impl rcell::app::storage::Host for HostState {
    async fn sql_exec(&mut self, query: String, params: Vec<SqlValue>) -> Result<SqlResult, String> {
        sql_exec(self.conn()?, &query, &params)
    }

    async fn get(&mut self, key: String) -> Result<Option<Vec<u8>>, String> {
        use rusqlite::OptionalExtension;
        self.conn()?
            .query_row("SELECT value FROM _rcell_kv WHERE key = ?", [&key], |r| r.get(0))
            .optional()
            .map_err(sqlerr)
    }

    async fn put(&mut self, key: String, value: Vec<u8>) -> Result<(), String> {
        self.conn()?
            .execute(
                "INSERT INTO _rcell_kv(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                rusqlite::params![key, value],
            )
            .map(|_| ())
            .map_err(sqlerr)
    }

    async fn delete(&mut self, key: String) -> Result<bool, String> {
        self.conn()?
            .execute("DELETE FROM _rcell_kv WHERE key = ?", [&key])
            .map(|n| n > 0)
            .map_err(sqlerr)
    }

    async fn list(&mut self, prefix: String, limit: u32) -> Result<Vec<(String, Vec<u8>)>, String> {
        let conn = self.conn()?;
        let mut stmt = conn
            .prepare("SELECT key, value FROM _rcell_kv WHERE substr(key, 1, length(?1)) = ?1 ORDER BY key LIMIT ?2")
            .map_err(sqlerr)?;
        let rows = stmt
            .query_map(rusqlite::params![prefix, limit.clamp(1, 10_000)], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(sqlerr)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(sqlerr)
    }

    async fn set_alarm(&mut self, at_ms: i64) -> Result<(), String> {
        self.conn()?
            .execute(
                "INSERT INTO _rcell_alarm(id, at_ms, retries) VALUES (1, ?, 0) ON CONFLICT(id) DO UPDATE SET at_ms = excluded.at_ms, retries = 0",
                [at_ms],
            )
            .map(|_| ())
            .map_err(sqlerr)
    }

    async fn get_alarm(&mut self) -> Result<Option<i64>, String> {
        Ok(read_alarm(self.conn()?).map_err(sqlerr)?.map(|(at, _)| at))
    }

    async fn delete_alarm(&mut self) -> Result<(), String> {
        self.conn()?
            .execute("DELETE FROM _rcell_alarm WHERE id = 1", [])
            .map(|_| ())
            .map_err(sqlerr)
    }
}

impl rcell::app::env::Host for HostState {
    async fn var(&mut self, name: String) -> Option<String> {
        let node = self.node().ok()?;
        let app = node.app()?;
        app.config.vars.get(&name).cloned()
    }

    async fn actor_fetch(&mut self, id: ActorId, req: HttpRequest) -> Result<HttpResponse, String> {
        match self.dispatcher(Scope::actor(&id.class, &id.name), Event::Fetch { req: from_wit_req(req) }).await? {
            Reply::Http { resp } => Ok(to_wit_resp(resp)),
            Reply::Error { message } => Ok(to_wit_resp(HttpResp::text(500, message))),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn actor_call(&mut self, id: ActorId, method: String, payload: Vec<u8>) -> Result<Vec<u8>, String> {
        match self.dispatcher(Scope::actor(&id.class, &id.name), Event::Call { method, payload }).await? {
            Reply::Bytes { data } => Ok(data),
            Reply::Error { message } => Err(message),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn kv_get(&mut self, namespace: String, key: String) -> Result<Option<Vec<u8>>, String> {
        match self.kv(&namespace, KvOp::Get { key }).await? {
            Reply::KvValue { value } => Ok(value),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn kv_put(&mut self, namespace: String, key: String, value: Vec<u8>) -> Result<(), String> {
        self.kv(&namespace, KvOp::Put { key, value }).await.map(|_| ())
    }

    async fn kv_delete(&mut self, namespace: String, key: String) -> Result<(), String> {
        self.kv(&namespace, KvOp::Delete { key }).await.map(|_| ())
    }

    async fn kv_list(&mut self, namespace: String, prefix: String, limit: u32) -> Result<Vec<String>, String> {
        match self.kv(&namespace, KvOp::List { prefix, limit }).await? {
            Reply::KvKeys { keys } => Ok(keys),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn r2_get(&mut self, bucket: String, key: String) -> Result<Option<Vec<u8>>, String> {
        let (node, k) = self.r2_key(&bucket, &key)?;
        node.bucket
            .get(&k)
            .await
            .map(|o| o.map(|(b, _)| b.to_vec()))
            .map_err(|e| format!("{e:#}"))
    }

    async fn r2_put(&mut self, bucket: String, key: String, value: Vec<u8>) -> Result<(), String> {
        let (node, k) = self.r2_key(&bucket, &key)?;
        node.bucket.put(&k, value).await.map(|_| ()).map_err(|e| format!("{e:#}"))
    }

    async fn r2_delete(&mut self, bucket: String, key: String) -> Result<(), String> {
        let (node, k) = self.r2_key(&bucket, &key)?;
        node.bucket.delete(&k).await.map_err(|e| format!("{e:#}"))
    }

    async fn r2_list(&mut self, bucket: String, prefix: String, limit: u32) -> Result<Vec<String>, String> {
        let (node, base) = self.r2_key(&bucket, "")?;
        let all = node
            .bucket
            .list(&format!("{base}{prefix}"))
            .await
            .map_err(|e| format!("{e:#}"))?;
        Ok(all
            .into_iter()
            .map(|(k, _)| k[base.len()..].to_string())
            .take(limit.max(1) as usize)
            .collect())
    }

    async fn http_fetch(&mut self, req: HttpRequest) -> Result<HttpResponse, String> {
        let node = self.node()?;
        let method = reqwest::Method::from_bytes(req.method.as_bytes()).map_err(|e| e.to_string())?;
        let mut rb = node.http.request(method, &req.url);
        for (k, v) in &req.headers {
            rb = rb.header(k, v);
        }
        let resp = rb.body(req.body).send().await.map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let headers = resp
            .headers()
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();
        let body = resp.bytes().await.map_err(|e| e.to_string())?.to_vec();
        Ok(HttpResponse { status, headers, body })
    }

    async fn now_ms(&mut self) -> i64 {
        now_ms()
    }

    async fn log(&mut self, level: u8, message: String) {
        let who = self.chain.last().cloned().unwrap_or_else(|| "worker".into());
        match level {
            0 => tracing::debug!(target: "rcell::app", scope = %who, "{message}"),
            1 => tracing::info!(target: "rcell::app", scope = %who, "{message}"),
            2 => tracing::warn!(target: "rcell::app", scope = %who, "{message}"),
            _ => tracing::error!(target: "rcell::app", scope = %who, "{message}"),
        }
    }
}

impl HostState {
    fn kv(&self, binding: &str, op: KvOp) -> impl std::future::Future<Output = Result<Reply, String>> + Send + 'static {
        let ns = self.node().and_then(|node| {
            let app = node.app().ok_or("no deployment")?;
            app.config
                .kv_namespace(binding)
                .map(String::from)
                .ok_or_else(|| format!("no kv namespace bound as {binding}"))
        });
        let fut = ns.map(|ns| self.dispatcher(Scope::Kv { namespace: ns }, Event::Kv { op }));
        async move {
            match fut?.await? {
                Reply::Error { message } => Err(message),
                r => Ok(r),
            }
        }
    }

    fn r2_key(&self, binding: &str, key: &str) -> Result<(Arc<Node>, String), String> {
        let node = self.node()?;
        let app = node.app().ok_or("no deployment")?;
        let b = app
            .config
            .r2_bucket(binding)
            .ok_or_else(|| format!("no r2 bucket bound as {binding}"))?;
        Ok((node.clone(), format!("r2/{}/{key}", types::enc(b))))
    }

    /// Dispatch a service event, mapping a handler error to `Err`.
    fn service(&self, scope: Scope, event: Event) -> impl std::future::Future<Output = Result<Reply, String>> + Send + 'static {
        let fut = self.dispatcher(scope, event);
        async move {
            match fut.await? {
                Reply::Error { message } => Err(message),
                r => Ok(r),
            }
        }
    }

    /// The workflow name bound as `binding`.
    fn workflow_name(&self, binding: &str) -> Result<(Arc<Node>, String), String> {
        let node = self.node()?;
        let app = node.app().ok_or("no deployment loaded")?;
        let name = app
            .config
            .workflow(binding)
            .map(|w| w.name.clone())
            .ok_or_else(|| format!("no workflow bound as {binding}"))?;
        Ok((node, name))
    }

    /// Resolve a workflow instance that must already exist. Checking the
    /// ownership record first keeps unknown ids from creating cells.
    fn existing_instance(&self, binding: &str, id: &str) -> impl std::future::Future<Output = Result<Scope, String>> + Send + 'static {
        let resolved = self.workflow_name(binding);
        let id = id.to_string();
        async move {
            let (node, name) = resolved?;
            if !crate::workflow::valid_id(&id) {
                return Err("workflow instance not found".into());
            }
            let scope = Scope::Workflow { name, id };
            let key = format!("cells/{}/own.json", scope.key());
            match node.bucket.get(&key).await {
                Ok(Some(_)) => Ok(scope),
                Ok(None) => Err("workflow instance not found".into()),
                Err(e) => Err(format!("{e:#}")),
            }
        }
    }
}

impl rcell::app::queue_types::Host for HostState {}
impl rcell::app::workflow_types::Host for HostState {}

impl rcell::app::queues::Host for HostState {
    async fn send(&mut self, binding: String, messages: Vec<OutgoingMessage>) -> Result<(), String> {
        use crate::queue::{MAX_BATCH_BYTES, MAX_BATCH_MESSAGES, MAX_MESSAGE_BYTES};
        let node = self.node()?;
        let app = node.app().ok_or("no deployment loaded")?;
        let producer = app
            .config
            .queue_producer(&binding)
            .ok_or_else(|| format!("no queue bound as {binding}"))?;
        if messages.is_empty() {
            return Ok(());
        }
        if messages.len() > MAX_BATCH_MESSAGES {
            return Err(format!("at most {MAX_BATCH_MESSAGES} messages per send"));
        }
        let mut total = 0;
        let mut out = Vec::with_capacity(messages.len());
        for m in messages {
            if m.body.len() > MAX_MESSAGE_BYTES {
                return Err(format!("a message is at most {MAX_MESSAGE_BYTES} bytes"));
            }
            total += m.body.len();
            let delay = m.delay_seconds.unwrap_or(producer.delivery_delay);
            if delay > crate::config::MAX_DELAY_SECONDS {
                return Err(format!("delay_seconds is at most {}", crate::config::MAX_DELAY_SECONDS));
            }
            out.push(types::QueueSend {
                body: m.body,
                content_type: if m.content_type.is_empty() { "bytes".into() } else { m.content_type },
                delay_seconds: delay,
            });
        }
        if total > MAX_BATCH_BYTES {
            return Err(format!("a send is at most {MAX_BATCH_BYTES} bytes"));
        }
        let scope = Scope::Queue { name: producer.queue.clone() };
        match self.service(scope, Event::Queue { op: types::QueueOp::Send { messages: out } }).await? {
            Reply::Unit => Ok(()),
            other => Err(format!("queue send not acknowledged: {other:?}")),
        }
    }
}

fn instance_status(s: &str) -> InstanceStatus {
    match s {
        "queued" => InstanceStatus::Queued,
        "running" => InstanceStatus::Running,
        "paused" => InstanceStatus::Paused,
        "waiting" => InstanceStatus::Waiting,
        "complete" => InstanceStatus::Complete,
        "terminated" => InstanceStatus::Terminated,
        _ => InstanceStatus::Errored,
    }
}

impl rcell::app::workflows::Host for HostState {
    async fn create(&mut self, binding: String, id: Option<String>, params: Vec<u8>) -> Result<String, String> {
        let (_, name) = self.workflow_name(&binding)?;
        let id = id.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
        if !crate::workflow::valid_id(&id) {
            return Err("a workflow instance id is 1-100 characters of [A-Za-z0-9_-]".into());
        }
        if params.len() > crate::workflow::MAX_PAYLOAD {
            return Err("workflow params are at most 1 MiB".into());
        }
        let scope = Scope::Workflow { name, id: id.clone() };
        match self.service(scope, Event::Workflow { op: types::WorkflowOp::Create { params } }).await? {
            Reply::Unit => Ok(id),
            other => Err(format!("workflow create not acknowledged: {other:?}")),
        }
    }

    async fn status(&mut self, binding: String, id: String) -> Result<InstanceInfo, String> {
        let scope = self.existing_instance(&binding, &id).await?;
        match self.service(scope, Event::Workflow { op: types::WorkflowOp::Status }).await? {
            Reply::Bytes { data } => {
                let info: crate::workflow::Info = serde_json::from_slice(&data).map_err(|e| e.to_string())?;
                Ok(InstanceInfo {
                    status: instance_status(&info.status),
                    output: info.output.map(|v| serde_json::to_vec(&v).unwrap_or_default()),
                    error: info.error,
                })
            }
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn control(&mut self, binding: String, id: String, action: InstanceAction) -> Result<(), String> {
        let scope = self.existing_instance(&binding, &id).await?;
        let op = match action {
            InstanceAction::Pause => types::WorkflowOp::Pause,
            InstanceAction::Resume => types::WorkflowOp::Resume,
            InstanceAction::Terminate => types::WorkflowOp::Terminate,
        };
        match self.service(scope, Event::Workflow { op }).await? {
            Reply::Unit => Ok(()),
            other => Err(format!("workflow {action:?} not acknowledged: {other:?}")),
        }
    }
}
