//! The wasm engine: wasmtime component bindings and the host side of the
//! `cytra:app` world.
//!
//! An instance is the unit of isolation, like a V8 isolate in celld: each
//! resident actor gets its own instance (its own linear memory, memory limit
//! and deadline), and each worker request gets a fresh one.

use crate::body::{self, BodySender, BodyStream, SharedBody};
use crate::config::AppConfig;
use crate::node::Node;
use crate::types::{self, now_ms, Event, HttpReq, HttpResp, KvOp, Reply, Scope, WsEdge, WsMsg, WsOffer, WsOut};
use crate::ws::{OutFrame, UNKNOWN_WS};
use anyhow::{anyhow, Result};
use bytes::Bytes;
use futures_util::StreamExt;
use rusqlite::types::{Value as SqlV, ValueRef};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use wasmtime::component::{Component, HasSelf, Linker, Resource, ResourceTable};
use wasmtime::{Config, Store, StoreLimits, StoreLimitsBuilder, UpdateDeadline};
use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};

wasmtime::component::bindgen!({
    path: "../../wit",
    world: "app",
    imports: { default: async },
    exports: { default: async },
    with: {
        "cytra:app/streams.incoming-body": IncomingBody,
        "cytra:app/streams.body-writer": BodyWriter,
        "cytra:app/websocket-client.client-socket": crate::ws_client::ClientSocket,
    },
});

use cytra::app::queue_types::{OutgoingMessage, QueueBatch, QueueMessage, Settlement};
use cytra::app::types::{ActorId, HttpRequest, HttpResponse, ResponseHead, SqlResult, SqlValue, WsMessage};
pub use cytra::app::workflow_types::{Backoff, InstanceAction, InstanceInfo, InstanceStatus, RetryPolicy, RunOutcome, WorkflowEvent};
use cytra::app::websockets::WebsocketInfo;

/// A body the guest reads incrementally (`incoming-body`).
pub struct IncomingBody {
    stream: BodyStream,
    buf: Bytes,
    done: bool,
}

impl IncomingBody {
    fn new(stream: BodyStream) -> Self {
        IncomingBody {
            stream,
            buf: Bytes::new(),
            done: false,
        }
    }

    fn into_stream(self) -> BodyStream {
        if self.done && self.buf.is_empty() {
            return BodyStream::empty();
        }
        self.stream.prepend(self.buf)
    }
}

/// The guest's end of a streamed response (`body-writer`).
pub struct BodyWriter {
    tx: Option<BodySender>,
}

/// Releases a streamed response head to whoever waits for the reply.
pub type Responder = Box<dyn FnOnce(HttpResp, BodyStream) + Send>;

/// Asks the cell to make the event's committed writes durable.
pub type DurabilityRequest = oneshot::Sender<Result<(), String>>;

/// Largest WebSocket message an actor may send.
const MAX_WS_MESSAGE: usize = 16 << 20;
/// Largest attachment kept with a connection.
const MAX_WS_ATTACHMENT: usize = 16 << 10;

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
            .name("cytra-epoch".into())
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
            .map_err(|e| anyhow!("component does not implement the cytra:app world: {e:?}"))?;
        let mut app = LoadedApp {
            version,
            config,
            pre,
            classes: Vec::new(),
            workflow_classes: Vec::new(),
            limits: Limits::default(),
            assets: None,
        };
        let mut inst = app.instantiate(HostState::detached()).await?;
        app.classes = inst
            .bindings
            .cytra_app_handlers()
            .call_actor_classes(&mut inst.store)
            .await?;
        app.workflow_classes = inst
            .bindings
            .cytra_app_workflow_runner()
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
    /// The deployment's static asset manifest.
    pub assets: Option<Arc<crate::assets::AssetManifest>>,
}

/// The store's limits, recording the linear memory the instance holds
/// (placement sheds cells when a node's actors hold too much).
#[derive(Default)]
pub struct TrackedLimits {
    pub inner: StoreLimits,
    /// Bytes of linear memory the instance has grown to.
    pub memory: u64,
}

impl wasmtime::ResourceLimiter for TrackedLimits {
    fn memory_growing(&mut self, current: usize, desired: usize, maximum: Option<usize>) -> wasmtime::Result<bool> {
        let ok = self.inner.memory_growing(current, desired, maximum)?;
        if ok {
            self.memory = self.memory.saturating_sub(current as u64) + desired as u64;
        }
        Ok(ok)
    }
    fn table_growing(&mut self, current: usize, desired: usize, maximum: Option<usize>) -> wasmtime::Result<bool> {
        self.inner.table_growing(current, desired, maximum)
    }
    fn instances(&self) -> usize {
        self.inner.instances()
    }
    fn tables(&self) -> usize {
        self.inner.tables()
    }
    fn memories(&self) -> usize {
        self.inner.memories()
    }
}

pub struct Instance {
    pub store: Store<HostState>,
    pub bindings: App,
}

impl LoadedApp {
    pub async fn instantiate(&self, mut state: HostState) -> Result<Instance> {
        state.event_timeout = self.limits.event_timeout;
        state.limits = TrackedLimits {
            inner: StoreLimitsBuilder::new()
                .memory_size(self.limits.memory_bytes)
                .instances(16)
                .build(),
            memory: 0,
        };
        let mut store = Store::new(self.pre.engine(), state);
        store.limiter(|s| &mut s.limits);
        // The deadline counts from the event's start, or from the last
        // progress of a streamed body, so a long stream that keeps moving is
        // not cut off while a stuck one is.
        let timeout = self.limits.event_timeout;
        store.epoch_deadline_callback(move |ctx| {
            let idle = ctx.data().progress.elapsed();
            if idle >= timeout {
                return Err(wasmtime::Error::msg(format!("event deadline of {timeout:?} exceeded")));
            }
            // Yield to the executor regularly: a CPU-bound guest must not
            // hold the thread the other cells on it share.
            Ok(UpdateDeadline::Yield(ticks((timeout - idle).min(YIELD_EVERY))))
        });
        store.set_epoch_deadline(ticks(timeout.min(YIELD_EVERY)));
        let bindings = self.pre.instantiate_async(&mut store).await?;
        Ok(Instance { store, bindings })
    }

    /// Run the stateless worker entry point in a fresh instance. Returns as
    /// soon as the response head is known: a streamed response keeps the
    /// instance running in the background while it produces the body.
    pub async fn worker_fetch(
        &self,
        node: &Arc<Node>,
        req: HttpReq,
        body: Option<SharedBody>,
        ws_offer: Option<WsOffer>,
    ) -> Result<WorkerOut> {
        let (tx, rx) = oneshot::channel::<(HttpResp, BodyStream)>();
        let mut state = HostState::worker(node);
        state.ev.request_body = body;
        state.ev.ws_offer = ws_offer;
        let claim_slot = Arc::new(std::sync::Mutex::new(None));
        state.ev.ws_claim_slot = Some(claim_slot.clone());
        state.ev.responder = Some(Box::new(move |head, body| {
            let _ = tx.send((head, body));
        }));
        let mut inst = self.instantiate(state).await?;
        let wreq = to_wit_req(req);
        let (progress, timeout) = (inst.store.data().progress_ms.clone(), self.limits.event_timeout);
        let mut task = tokio::spawn(async move {
            let r = with_deadline(progress, timeout, async {
                inst.bindings
                    .cytra_app_handlers()
                    .call_worker_fetch(&mut inst.store, &wreq)
                    .await
                    .map_err(anyhow::Error::from)
            })
            .await;
            let claim = inst.store.data_mut().ev.ws_claim.take();
            (r, claim)
        });
        tokio::select! {
            biased;
            // A streamed response: the claim was made before the head left.
            Ok((resp, body)) = rx => Ok(WorkerOut { resp, body: Some(body), ws_claim: claim_slot.lock().unwrap().clone() }),
            joined = &mut task => {
                let (r, ws_claim) = joined?;
                Ok(WorkerOut { resp: from_wit_resp(r?), body: None, ws_claim })
            }
        }
    }

    pub async fn scheduled(&self, node: &Arc<Node>, cron: &str, at_ms: i64) -> Result<()> {
        let mut inst = self.instantiate(HostState::worker(node)).await?;
        let progress = inst.store.data().progress_ms.clone();
        with_deadline(progress, self.limits.event_timeout, async {
            inst.bindings
                .cytra_app_handlers()
                .call_scheduled(&mut inst.store, cron, at_ms)
                .await?
                .map_err(|e| anyhow!(e))
        })
        .await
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
        let progress = inst.store.data().progress_ms.clone();
        let out = with_deadline(progress, self.limits.event_timeout, async {
            Ok(inst.bindings.cytra_app_queue_consumer().call_queue(&mut inst.store, &batch).await?)
        })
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

    /// Replay a workflow class once in a fresh instance. Returns the
    /// outcome and the event wait the replay declared, if any. The outcome
    /// is the one the guest suspended with, else `run`'s result. A trap is
    /// a failed attempt of the step whose closure was running (under its
    /// retry policy), or `Failed` when no step was. `Err` means the
    /// instance could not be created, and the replay can be tried again.
    pub async fn workflow_run(
        &self,
        node: &Arc<Node>,
        chain: Vec<String>,
        class: &str,
        event: &WorkflowEvent,
        completed: &[(String, Vec<u8>)],
    ) -> Result<(RunOutcome, Option<WaitDecl>)> {
        if !self.workflow_classes.iter().any(|c| c == class) {
            return Ok((RunOutcome::Failed(format!("the deployment has no workflow class {class:?}")), None));
        }
        let mut state = HostState::worker(node);
        state.chain = chain;
        let mut inst = self.instantiate(state).await?;
        // The host-side deadline covers host calls too; a replay cut off by
        // it counts as a failed attempt of the running step.
        let progress = inst.store.data().progress_ms.clone();
        let result = with_deadline(progress, self.limits.event_timeout, async {
            Ok(inst
                .bindings
                .cytra_app_workflow_runner()
                .call_run(&mut inst.store, class, event, completed)
                .await?)
        })
        .await;
        let ev = &mut inst.store.data_mut().ev;
        let wait = ev.wf_wait.take();
        // A suspension ends the guest call with an exit, so `result` is an
        // error then; the recorded outcome is what the replay produced.
        if let Some(outcome) = ev.wf_suspend.take() {
            return Ok((outcome, wait));
        }
        let outcome = match (result, ev.wf_step.take()) {
            (Ok(outcome), _) => outcome,
            (Err(e), Some((name, retries))) => RunOutcome::StepFailed(cytra::app::workflow_types::StepFailure {
                name,
                error: truncate(format!("the step trapped: {e:#}")),
                retries,
            }),
            (Err(e), None) => RunOutcome::Failed(truncate(format!("workflow trapped: {e:#}"))),
        };
        Ok((outcome, wait))
    }
}

/// What the worker answered.
pub struct WorkerOut {
    pub resp: HttpResp,
    /// The body, when the response is streamed (`resp.body` is empty then).
    pub body: Option<BodyStream>,
    /// The actor a WebSocket upgrade offer was passed to.
    pub ws_claim: Option<Scope>,
}

/// The variable that names the node running an event (`var()`).
pub const NODE_ID_VAR: &str = "CYTRA_NODE_ID";

/// How often a running guest yields to the executor.
const YIELD_EVERY: Duration = Duration::from_millis(50);

/// Bound a whole guest call by the event deadline, measured from the last
/// progress: the epoch deadline only fires while wasm runs, and a guest
/// blocked in a host call (a slow peer, a stalled stream) would otherwise
/// wait forever.
pub async fn with_deadline<T>(
    progress: Arc<std::sync::atomic::AtomicI64>,
    timeout: Duration,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    tokio::pin!(fut);
    loop {
        let last = progress.load(std::sync::atomic::Ordering::Relaxed);
        let left = (last + timeout.as_millis() as i64) - now_ms();
        if left <= 0 {
            // One last poll: a call that finished as the deadline passed
            // (or while this task was not polled) keeps its result.
            if let Some(r) = futures_util::FutureExt::now_or_never(fut.as_mut()) {
                return r;
            }
            anyhow::bail!("event deadline of {timeout:?} exceeded (waiting in a host call)");
        }
        tokio::select! {
            biased;
            r = &mut fut => return r,
            _ = tokio::time::sleep(Duration::from_millis(left as u64)) => {}
        }
    }
}

/// A trap message (which may hold a long backtrace) cut to 2 KiB.
fn truncate(mut s: String) -> String {
    const MAX: usize = 2048;
    if s.len() > MAX {
        let mut end = MAX;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s.truncate(end);
        s.push('…');
    }
    s
}

fn ticks(d: Duration) -> u64 {
    (d.as_millis() as u64 * TICKS_PER_SEC / 1000).max(1)
}

impl Instance {
    /// Deliver an actor event. `Err` means the instance trapped (deadline,
    /// memory limit, panic) and must be discarded; a handler error is an
    /// `Ok(Reply::Error)`.
    pub async fn actor_event(&mut self, id: &ActorId, event: &Event, timeout: Duration) -> Result<Reply> {
        self.store.data_mut().touch();
        self.store.set_epoch_deadline(ticks(timeout.min(YIELD_EVERY)));
        let progress = self.store.data().progress_ms.clone();
        let h = self.bindings.cytra_app_handlers();
        let store = &mut self.store;
        let unit = |r: Result<(), String>| match r {
            Ok(()) => Reply::Unit,
            Err(message) => Reply::Error { message },
        };
        with_deadline(progress, timeout, async move { Ok(match event {
            Event::WsMessage { conn, msg } => {
                unit(h.call_actor_websocket_message(&mut *store, id, conn, &to_wit_msg(msg.clone())).await?)
            }
            Event::WsClose { conn, code, reason, was_clean } => {
                unit(h.call_actor_websocket_close(&mut *store, id, conn, *code, reason, *was_clean).await?)
            }
            Event::WsError { conn, error } => {
                unit(h.call_actor_websocket_error(&mut *store, id, conn, error).await?)
            }
            Event::Fetch { req, .. } => {
                match h.call_actor_fetch(&mut *store, id, &to_wit_req(req.clone())).await? {
                    Ok(resp) => Reply::Http { resp: from_wit_resp(resp) },
                    Err(message) => Reply::Error { message },
                }
            }
            Event::Call { method, payload } => {
                match h.call_actor_call(&mut *store, id, method, payload).await? {
                    Ok(data) => Reply::Bytes { data },
                    Err(message) => Reply::Error { message },
                }
            }
            Event::Alarm => match h.call_actor_alarm(&mut *store, id).await? {
                Ok(()) => Reply::Unit,
                Err(message) => Reply::Error { message },
            },
            Event::Kv { .. } | Event::D1 { .. } | Event::Queue { .. } | Event::Workflow { .. } => {
                return Err(anyhow!("a service event was sent to an actor"))
            }
        }) })
        .await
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

fn to_wit_msg(m: WsMsg) -> WsMessage {
    match m {
        WsMsg::Text(t) => WsMessage::Text(t),
        WsMsg::Binary(b) => WsMessage::Binary(b),
    }
}

fn head_of(r: &HttpResp) -> ResponseHead {
    ResponseHead {
        status: r.status,
        headers: r.headers.clone(),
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
    pub limits: TrackedLimits,
    node: Weak<Node>,
    /// The actor's database connection, for actor instances.
    pub conn: Option<rusqlite::Connection>,
    /// The scope running the current event, and the scopes that called it.
    pub chain: Vec<String>,
    /// Start of the event, or the last progress of a streamed body.
    pub progress: Instant,
    /// `progress` as Unix ms, readable while the guest runs: the host-side
    /// deadline on a whole guest call watches it.
    pub progress_ms: Arc<std::sync::atomic::AtomicI64>,
    /// The event deadline (`Limits::event_timeout`), counted from `progress`.
    pub event_timeout: Duration,
    /// State of the event being handled.
    pub ev: EventCtx,
}

/// Per-event host state. Reset before each event.
#[derive(Default)]
pub struct EventCtx {
    /// The request body, when it arrived as a stream.
    pub request_body: Option<SharedBody>,
    /// Present while the request can still be answered with a stream.
    pub responder: Option<Responder>,
    /// Actor events: how a commit point asks for durability.
    pub durability: Option<mpsc::UnboundedSender<DurabilityRequest>>,
    /// `total_changes` when the event's transaction began.
    pub txn_changes: i64,
    /// A streamed response started: the transaction committed and storage
    /// is read-only for the rest of the event.
    pub committed: bool,
    /// A durability proof failed: every later storage access, output point
    /// or response fails.
    pub poisoned: Option<String>,
    /// A WebSocket upgrade this request may accept.
    pub ws_offer: Option<WsOffer>,
    /// Workers: the actor the offer was passed to.
    pub ws_claim: Option<Scope>,
    /// Workers: the claim, readable while the guest still runs (a streamed
    /// response returns before the guest does).
    pub ws_claim_slot: Option<Arc<std::sync::Mutex<Option<Scope>>>>,
    /// Actors: the connection accepted in this event.
    pub ws_accepted: Option<String>,
    /// Actors: WebSocket output, released after the event is durable.
    pub ws_outbox: Vec<OutFrame>,
    /// Workflow replays: the step the replay suspends on is a wait for an
    /// event of this type (`workflow-events.wait-for-event`).
    pub wf_wait: Option<WaitDecl>,
    /// Workflow replays: the step whose closure is running, and its retry
    /// policy (`workflow-events.step-started`).
    pub wf_step: Option<(String, RetryPolicy)>,
    /// Workflow replays: the outcome the guest suspended with
    /// (`workflow-events.suspend`), taken in place of `run`'s result.
    pub wf_suspend: Option<RunOutcome>,
    /// Actors: outbound connections dialed in this event, closed if the
    /// event fails.
    pub ws_dialed: Vec<String>,
}

/// A workflow step declared as an event wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitDecl {
    pub step: String,
    pub event_type: String,
}

impl HostState {
    fn base(node: Weak<Node>) -> Self {
        // Guests get stdout/stderr (for panics and println!) and nothing else:
        // no filesystem, no sockets, no environment.
        let wasi = WasiCtx::builder().inherit_stderr().inherit_stdout().build();
        HostState {
            wasi,
            table: ResourceTable::new(),
            limits: TrackedLimits::default(),
            node,
            conn: None,
            chain: Vec::new(),
            progress: Instant::now(),
            progress_ms: Arc::new(std::sync::atomic::AtomicI64::new(now_ms())),
            event_timeout: Limits::default().event_timeout,
            ev: EventCtx::default(),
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

    /// The guest made progress (an event started, a stream moved).
    pub fn touch(&mut self) {
        self.progress = Instant::now();
        self.progress_ms.store(now_ms(), std::sync::atomic::Ordering::Relaxed);
    }

    /// Ask the cell to prove everything committed so far durable. A failure
    /// poisons the event: nothing it does afterwards may leave the node.
    async fn prove(&mut self) -> Result<(), String> {
        let d = self.ev.durability.clone().ok_or("no durability channel")?;
        let (tx, rx) = oneshot::channel();
        let r = match d.send(tx) {
            Ok(()) => rx.await.unwrap_or_else(|_| Err("the cell stopped".to_string())),
            Err(_) => Err("the cell stopped".to_string()),
        };
        if let Err(e) = &r {
            self.ev.poisoned = Some(e.clone());
        }
        r
    }

    fn check_poison(&self) -> Result<(), String> {
        match &self.ev.poisoned {
            Some(e) => Err(format!("an earlier write of this event was not acknowledged: {e}")),
            None => Ok(()),
        }
    }

    fn node(&self) -> Result<Arc<Node>, String> {
        self.node.upgrade().ok_or_else(|| "node is shutting down".to_string())
    }

    fn conn(&self) -> Result<&rusqlite::Connection, String> {
        self.check_poison()?;
        let c = self
            .conn
            .as_ref()
            .ok_or_else(|| "storage is only available inside an actor".to_string())?;
        // After an output point the event continues in a new transaction,
        // opened by its next storage access.
        if self.ev.durability.is_some() && !self.ev.committed && c.is_autocommit() {
            c.execute_batch("BEGIN IMMEDIATE").map_err(sqlerr)?;
        }
        Ok(c)
    }

    /// An outbound call from an actor event is output (Cloudflare's output
    /// gate): the writes made so far commit and are made durable before it
    /// leaves. The event goes on in a new transaction, so a call that comes
    /// back into this actor (re-entrancy) can run its own.
    async fn output_point(&mut self) -> Result<(), String> {
        self.check_poison()?;
        if self.ev.committed || self.ev.durability.is_none() {
            return Ok(());
        }
        let Some(conn) = self.conn.as_ref() else { return Ok(()) };
        if !conn.is_autocommit() {
            conn.execute_batch("COMMIT").map_err(sqlerr)?;
        }
        self.ev.txn_changes = total_changes(conn);
        // Always ask: the cell's capture sees every change, including
        // schema changes that do not move total_changes; nothing new costs
        // one capture check.
        self.prove().await
    }

    /// The connection, for a write.
    fn writable(&self) -> Result<&rusqlite::Connection, String> {
        if self.ev.committed {
            return Err(READ_ONLY.into());
        }
        self.conn()
    }

    /// Like `dispatcher`, with streamed bodies.
    fn dispatcher_stream(
        &self,
        scope: Scope,
        event: Event,
        body: Option<SharedBody>,
    ) -> impl std::future::Future<Output = Result<(Reply, Option<BodyStream>), String>> + Send + 'static {
        let node = self.node();
        let chain = self.chain.clone();
        async move {
            node?
                .dispatch_stream(scope, event, chain, body)
                .await
                .map_err(|e| format!("{e:#}"))
        }
    }

    /// Pass this worker's WebSocket upgrade offer to the first actor fetch
    /// that forwards the upgrade request.
    fn claim_offer(&mut self, scope: &Scope, headers: &[(String, String)]) -> Option<WsOffer> {
        let upgrade = headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("upgrade") && v.eq_ignore_ascii_case("websocket"));
        if !upgrade || self.conn.is_some() || self.ev.ws_claim.is_some() {
            return None;
        }
        let offer = self.ev.ws_offer.clone()?;
        self.ev.ws_claim = Some(scope.clone());
        if let Some(slot) = &self.ev.ws_claim_slot {
            *slot.lock().unwrap() = Some(scope.clone());
        }
        Some(offer)
    }

    /// Take the right to answer the current request with a stream. In an
    /// actor this is the commit point: commit, then wait for durability.
    async fn begin_response(&mut self) -> Result<Responder, String> {
        let responder = self
            .ev
            .responder
            .take()
            .ok_or("a response was already started, or this event has no request to answer")?;
        if self.conn.is_some() && !self.ev.committed {
            if let Err(e) = self.commit_point().await {
                self.ev.responder = Some(responder);
                return Err(e);
            }
        }
        Ok(responder)
    }

    async fn commit_point(&mut self) -> Result<(), String> {
        self.check_poison()?;
        {
            let conn = self.conn()?;
            if !conn.is_autocommit() {
                conn.execute_batch("COMMIT").map_err(sqlerr)?;
            }
        }
        self.prove().await?;
        // Only a proven commit point makes the rest of the event read-only
        // and lets the response head go.
        self.ev.committed = true;
        Ok(())
    }

    fn ws_edge_of(&self, id: &str) -> Result<Option<WsEdge>, String> {
        use rusqlite::OptionalExtension;
        self.conn()?
            .query_row(
                "SELECT edge_node, edge_session, edge_addr FROM _cytra_ws WHERE conn = ?",
                [id],
                |r| {
                    Ok(WsEdge {
                        node: r.get(0)?,
                        session: r.get(1)?,
                        addr: r.get(2)?,
                    })
                },
            )
            .optional()
            .map_err(sqlerr)
    }

    fn ws_rows(&self, filter: Option<&str>) -> Result<Vec<WebsocketInfo>, String> {
        let conn = self.conn()?;
        let (q, p): (&str, Vec<String>) = match filter {
            Some(id) => ("SELECT conn, tags, attachment FROM _cytra_ws WHERE conn = ?", vec![id.to_string()]),
            None => ("SELECT conn, tags, attachment FROM _cytra_ws ORDER BY created_ms, conn", vec![]),
        };
        let mut stmt = conn.prepare(q).map_err(sqlerr)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(p), |r| {
                let tags: String = r.get(1)?;
                Ok(WebsocketInfo {
                    id: r.get(0)?,
                    tags: serde_json::from_str(&tags).unwrap_or_default(),
                    attachment: r.get(2)?,
                })
            })
            .map_err(sqlerr)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(sqlerr)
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
CREATE TABLE IF NOT EXISTS _cytra_kv(key TEXT PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _cytra_alarm(id INTEGER PRIMARY KEY CHECK (id = 1), at_ms INTEGER NOT NULL, retries INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS _cytra_ws(conn TEXT PRIMARY KEY, edge_node TEXT NOT NULL, edge_session TEXT NOT NULL, edge_addr TEXT NOT NULL, tags TEXT NOT NULL, attachment BLOB, created_ms INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _cytra_ws_client(conn TEXT PRIMARY KEY, url TEXT NOT NULL) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS _cytra_ws_client_gone AFTER DELETE ON _cytra_ws BEGIN DELETE FROM _cytra_ws_client WHERE conn = old.conn; END;
";

const READ_ONLY: &str = "storage is read-only after a streamed response started (the event committed at that point)";

/// One application statement (`storage::sql`), under the SQL guard
/// (`sqlguard`): no transaction control, ATTACH, reserved tables, or
/// pragmas outside the allowlist; a time limit; bounded results.
pub fn sql_exec(conn: &rusqlite::Connection, query: &str, params: &[SqlValue], read_only: bool) -> Result<SqlResult, String> {
    crate::sqlguard::guarded(conn, || sql_exec_guarded(conn, query, params, read_only))
}

fn sql_exec_guarded(conn: &rusqlite::Connection, query: &str, params: &[SqlValue], read_only: bool) -> Result<SqlResult, String> {
    use crate::sqlguard::{explain, MAX_RESULT_BYTES, MAX_ROWS, MAX_SQL_BYTES};
    if query.len() > MAX_SQL_BYTES {
        return Err(format!("the statement is longer than {MAX_SQL_BYTES} bytes"));
    }
    let mut stmt = crate::sqlguard::single_statement(conn, query)?;
    if read_only && !stmt.readonly() {
        return Err(READ_ONLY.into());
    }
    if stmt.parameter_count() != params.len() {
        return Err(format!(
            "the statement takes {} parameters, {} were given",
            stmt.parameter_count(),
            params.len()
        ));
    }
    for (i, p) in params.iter().enumerate() {
        let v = match p {
            SqlValue::Null => SqlV::Null,
            SqlValue::Integer(i) => SqlV::Integer(*i),
            SqlValue::Real(f) => SqlV::Real(*f),
            SqlValue::Text(s) => SqlV::Text(s.clone()),
            SqlValue::Blob(b) => SqlV::Blob(b.clone()),
        };
        stmt.raw_bind_parameter(i + 1, v).map_err(explain)?;
    }
    let columns: Vec<String> = stmt.column_names().into_iter().map(String::from).collect();
    let before = total_changes(conn);
    let mut rows_out = Vec::new();
    let mut bytes = 0usize;
    {
        let mut rows = stmt.raw_query();
        while let Some(row) = rows.next().map_err(explain)? {
            if rows_out.len() >= MAX_ROWS {
                return Err(format!("the result has more than {MAX_ROWS} rows"));
            }
            let mut out = Vec::with_capacity(columns.len());
            for i in 0..columns.len() {
                let v = row.get_ref(i).map_err(explain)?;
                bytes += match v {
                    ValueRef::Text(t) | ValueRef::Blob(t) => t.len(),
                    _ => 8,
                };
                if bytes > MAX_RESULT_BYTES {
                    return Err(format!("the result is larger than {MAX_RESULT_BYTES} bytes"));
                }
                out.push(match v {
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
    conn.query_row("SELECT at_ms, retries FROM _cytra_alarm WHERE id = 1", [], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })
    .optional()
}

// ---------------------------------------------------------------------------
// Host imports
// ---------------------------------------------------------------------------

impl cytra::app::types::Host for HostState {}

impl cytra::app::storage::Host for HostState {
    async fn sql_exec(&mut self, query: String, params: Vec<SqlValue>) -> Result<SqlResult, String> {
        let committed = self.ev.committed;
        let (r, rolled_back) = {
            let c = self.conn()?;
            let in_txn = !c.is_autocommit();
            let r = sql_exec(c, &query, &params, committed);
            // An interrupted write (the time limit) can make SQLite roll
            // back the whole transaction: the event's earlier writes are
            // gone, so the event must not go on as if they were not.
            (r, in_txn && c.is_autocommit())
        };
        if let (Err(e), true) = (&r, rolled_back) {
            let why = format!("SQLite rolled back the event's transaction: {e}");
            self.ev.poisoned = Some(why.clone());
            return Err(why);
        }
        r
    }

    async fn get(&mut self, key: String) -> Result<Option<Vec<u8>>, String> {
        use rusqlite::OptionalExtension;
        self.conn()?
            .query_row("SELECT value FROM _cytra_kv WHERE key = ?", [&key], |r| r.get(0))
            .optional()
            .map_err(sqlerr)
    }

    async fn put(&mut self, key: String, value: Vec<u8>) -> Result<(), String> {
        self.writable()?
            .execute(
                "INSERT INTO _cytra_kv(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                rusqlite::params![key, value],
            )
            .map(|_| ())
            .map_err(sqlerr)
    }

    async fn delete(&mut self, key: String) -> Result<bool, String> {
        self.writable()?
            .execute("DELETE FROM _cytra_kv WHERE key = ?", [&key])
            .map(|n| n > 0)
            .map_err(sqlerr)
    }

    async fn list(&mut self, prefix: String, limit: u32) -> Result<Vec<(String, Vec<u8>)>, String> {
        let conn = self.conn()?;
        let mut stmt = conn
            .prepare("SELECT key, value FROM _cytra_kv WHERE substr(key, 1, length(?1)) = ?1 ORDER BY key LIMIT ?2")
            .map_err(sqlerr)?;
        let rows = stmt
            .query_map(rusqlite::params![prefix, limit.clamp(1, 10_000)], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(sqlerr)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(sqlerr)
    }

    async fn set_alarm(&mut self, at_ms: i64) -> Result<(), String> {
        self.writable()?
            .execute(
                "INSERT INTO _cytra_alarm(id, at_ms, retries) VALUES (1, ?, 0) ON CONFLICT(id) DO UPDATE SET at_ms = excluded.at_ms, retries = 0",
                [at_ms],
            )
            .map(|_| ())
            .map_err(sqlerr)
    }

    async fn get_alarm(&mut self) -> Result<Option<i64>, String> {
        Ok(read_alarm(self.conn()?).map_err(sqlerr)?.map(|(at, _)| at))
    }

    async fn delete_alarm(&mut self) -> Result<(), String> {
        self.writable()?
            .execute("DELETE FROM _cytra_alarm WHERE id = 1", [])
            .map(|_| ())
            .map_err(sqlerr)
    }
}

impl cytra::app::env::Host for HostState {
    async fn var(&mut self, name: String) -> Option<String> {
        let node = self.node().ok()?;
        let app = node.app()?;
        match app.config.vars.get(&name) {
            Some(v) => Some(v.clone()),
            // The node running this event, unless the app sets the name.
            None if name == NODE_ID_VAR => Some(node.cfg.node_id.clone()),
            None => None,
        }
    }

    async fn actor_fetch(&mut self, id: ActorId, req: HttpRequest) -> Result<HttpResponse, String> {
        self.output_point().await?;
        let scope = Scope::actor(&id.class, &id.name);
        let ws = self.claim_offer(&scope, &req.headers);
        let event = Event::Fetch { req: from_wit_req(req), ws };
        match self.dispatcher_stream(scope, event, None).await? {
            (Reply::Http { mut resp }, Some(body)) => {
                // A buffered call to an actor that streamed its response.
                resp.body = body.collect(body::MAX_BUFFERED).await.map_err(|e| e.to_string())?;
                Ok(to_wit_resp(resp))
            }
            (Reply::Http { resp }, None) => Ok(to_wit_resp(resp)),
            (Reply::Error { message }, _) => Ok(to_wit_resp(HttpResp::text(500, message))),
            (other, _) => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn actor_call(&mut self, id: ActorId, method: String, payload: Vec<u8>) -> Result<Vec<u8>, String> {
        self.output_point().await?;
        match self.dispatcher(Scope::actor(&id.class, &id.name), Event::Call { method, payload }).await? {
            Reply::Bytes { data } => Ok(data),
            Reply::Error { message } => Err(message),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn kv_get(&mut self, namespace: String, key: String) -> Result<Option<Vec<u8>>, String> {
        self.output_point().await?;
        match self.kv(&namespace, KvOp::Get { key }).await? {
            Reply::KvValue { value } => Ok(value),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn kv_put(&mut self, namespace: String, key: String, value: Vec<u8>) -> Result<(), String> {
        self.output_point().await?;
        match self.kv(&namespace, KvOp::Put { key, value }).await? {
            Reply::Unit => Ok(()),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn kv_delete(&mut self, namespace: String, key: String) -> Result<(), String> {
        self.output_point().await?;
        match self.kv(&namespace, KvOp::Delete { key }).await? {
            Reply::Unit => Ok(()),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn kv_list(&mut self, namespace: String, prefix: String, limit: u32) -> Result<Vec<String>, String> {
        self.output_point().await?;
        match self.kv(&namespace, KvOp::List { prefix, limit }).await? {
            Reply::KvKeys { keys } => Ok(keys),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn r2_get(&mut self, bucket: String, key: String) -> Result<Option<Vec<u8>>, String> {
        self.output_point().await?;
        let (node, k) = self.r2_key(&bucket, &key)?;
        node.bucket
            .get(&k)
            .await
            .map(|o| o.map(|(b, _)| b.to_vec()))
            .map_err(|e| format!("{e:#}"))
    }

    async fn r2_put(&mut self, bucket: String, key: String, value: Vec<u8>) -> Result<(), String> {
        self.output_point().await?;
        let (node, k) = self.r2_key(&bucket, &key)?;
        node.bucket.put(&k, value).await.map(|_| ()).map_err(|e| format!("{e:#}"))
    }

    async fn r2_delete(&mut self, bucket: String, key: String) -> Result<(), String> {
        self.output_point().await?;
        let (node, k) = self.r2_key(&bucket, &key)?;
        node.bucket.delete(&k).await.map_err(|e| format!("{e:#}"))
    }

    async fn r2_list(&mut self, bucket: String, prefix: String, limit: u32) -> Result<Vec<String>, String> {
        self.output_point().await?;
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
        self.fetch_buffered(req).await
    }

    async fn http_fetch_with(
        &mut self,
        req: HttpRequest,
        options: cytra::app::env::FetchOptions,
    ) -> Result<HttpResponse, cytra::app::env::FetchError> {
        use cytra::app::env::FetchError;
        // The output point and the egress check come first; the timeout
        // counts from after them.
        let rb = self.fetch_prepare(req).await.map_err(FetchError::Failed)?;
        // Never past the event deadline, which counts from the last
        // progress: the host would cut the call off there and trap the
        // event instead of returning an error the guest can act on. The
        // margin leaves it time to do so.
        // The same clock as the deadline's enforcement (`with_deadline`):
        // milliseconds since the last progress.
        let since = now_ms() - self.progress_ms.load(std::sync::atomic::Ordering::Relaxed);
        let left_ms = self.event_timeout.as_millis() as i64 - since - FETCH_DEADLINE_MARGIN.as_millis() as i64;
        if left_ms <= 0 {
            // Not even the margin is left: refuse before sending anything.
            return Err(FetchError::Timeout("the event's deadline leaves no time for this request; nothing was sent".into()));
        }
        let left = Duration::from_millis(left_ms as u64);
        let wanted = options.timeout_ms.map(|ms| Duration::from_millis(ms.into()));
        let timeout = wanted.map_or(left, |t| t.min(left));
        match tokio::time::timeout(timeout, fetch_exchange(rb)).await {
            Ok(r) => r.map_err(FetchError::Failed),
            Err(_) => Err(FetchError::Timeout(format!(
                "no complete response within {} ms{}",
                timeout.as_millis(),
                if wanted.is_some_and(|w| w <= timeout) { "" } else { " (the rest of the event's deadline)" }
            ))),
        }
    }
    async fn now_ms(&mut self) -> i64 {
        now_ms()
    }

    async fn log(&mut self, level: u8, message: String) {
        let who = self.chain.last().cloned().unwrap_or_else(|| "worker".into());
        match level {
            0 => tracing::debug!(target: "cytra::app", scope = %who, "{message}"),
            1 => tracing::info!(target: "cytra::app", scope = %who, "{message}"),
            2 => tracing::warn!(target: "cytra::app", scope = %who, "{message}"),
            _ => tracing::error!(target: "cytra::app", scope = %who, "{message}"),
        }
    }
}

impl cytra::app::assets::Host for HostState {
    async fn assets_fetch(&mut self, binding: String, req: HttpRequest) -> Result<HttpResponse, String> {
        let node = self.node()?;
        let app = node.app().ok_or("no deployment")?;
        let cfg = app
            .config
            .assets
            .as_ref()
            .filter(|a| a.binding.as_deref() == Some(binding.as_str()))
            .ok_or_else(|| format!("no assets bound as {binding}"))?;
        let manifest = app.assets.as_ref().ok_or("the deployment has no asset manifest")?;
        let req = from_wit_req(req);
        match crate::assets::serve(&node.bucket, &node.asset_cache, cfg, manifest, &req, crate::assets::Caller::Binding).await {
            Ok(Some(resp)) => Ok(to_wit_resp(resp)),
            Ok(None) => Ok(to_wit_resp(HttpResp::text(404, "not found"))),
            Err(e) => Err(format!("{e:#}")),
        }
    }
}

fn to_wire(v: SqlValue) -> types::SqlVal {
    match v {
        SqlValue::Null => types::SqlVal::Null,
        SqlValue::Integer(i) => types::SqlVal::Integer(i),
        SqlValue::Real(f) => types::SqlVal::Real(f),
        SqlValue::Text(s) => types::SqlVal::Text(s),
        SqlValue::Blob(b) => types::SqlVal::Blob(b),
    }
}

fn from_wire(v: types::SqlVal) -> SqlValue {
    match v {
        types::SqlVal::Null => SqlValue::Null,
        types::SqlVal::Integer(i) => SqlValue::Integer(i),
        types::SqlVal::Real(f) => SqlValue::Real(f),
        types::SqlVal::Text(s) => SqlValue::Text(s),
        types::SqlVal::Blob(b) => SqlValue::Blob(b),
    }
}

impl cytra::app::d1::Host for HostState {
    async fn d1_batch(
        &mut self,
        binding: String,
        statements: Vec<cytra::app::d1::D1Statement>,
    ) -> Result<Vec<cytra::app::d1::D1Result>, String> {
        self.output_point().await?;
        let statements = statements
            .into_iter()
            .map(|s| types::D1Statement {
                sql: s.sql,
                params: s.params.into_iter().map(to_wire).collect(),
            })
            .collect();
        match self.d1(&binding, types::D1Op::Batch { statements }).await? {
            Reply::D1Results { results } => Ok(results
                .into_iter()
                .map(|r| cytra::app::d1::D1Result {
                    columns: r.columns,
                    rows: r.rows.into_iter().map(|row| row.into_iter().map(from_wire).collect()).collect(),
                    meta: cytra::app::d1::D1Meta {
                        changes: r.meta.changes,
                        last_row_id: r.meta.last_row_id,
                        duration_ms: r.meta.duration_ms,
                        rows_written: r.meta.rows_written,
                        changed_db: r.meta.changed_db,
                    },
                })
                .collect()),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn d1_exec(&mut self, binding: String, sql: String) -> Result<cytra::app::d1::D1ExecResult, String> {
        self.output_point().await?;
        match self.d1(&binding, types::D1Op::Exec { sql }).await? {
            Reply::D1Results { results } => Ok(cytra::app::d1::D1ExecResult {
                count: results.len() as u32,
                duration_ms: results.iter().map(|r| r.meta.duration_ms).sum(),
            }),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }
}

impl HostState {
    /// Outbound HTTP with a buffered response: `http-fetch` and
    /// `http-fetch-with`. `timeout` bounds the whole exchange, body included.
    /// The output point and the egress check of an outbound request, and the
    /// request ready to send.
    async fn fetch_prepare(&mut self, req: HttpRequest) -> Result<reqwest::RequestBuilder, String> {
        self.output_point().await?;
        let node = self.node()?;
        let method = reqwest::Method::from_bytes(req.method.as_bytes()).map_err(|e| e.to_string())?;
        crate::egress::check(&node, &req.url).await?;
        let mut rb = node.app_http.request(method, &req.url);
        for (k, v) in &req.headers {
            rb = rb.header(k, v);
        }
        Ok(rb.body(req.body))
    }

    /// Outbound HTTP with a buffered response (`http-fetch`).
    async fn fetch_buffered(&mut self, req: HttpRequest) -> Result<HttpResponse, String> {
        let rb = self.fetch_prepare(req).await?;
        fetch_exchange(rb).await
    }
}

/// Send a prepared request and buffer its response (bounded; stream::fetch
/// streams larger ones).
async fn fetch_exchange(rb: reqwest::RequestBuilder) -> Result<HttpResponse, String> {
    let resp = rb.send().await.map_err(|e| e.to_string())?;
    let status = resp.status().as_u16();
    let headers = resp
        .headers()
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
        .collect();
    // Buffered responses are bounded (stream::fetch streams larger ones).
    let mut body = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = futures_util::StreamExt::next(&mut stream).await {
        let chunk = chunk.map_err(|e| e.to_string())?;
        if body.len() + chunk.len() > body::MAX_BUFFERED {
            return Err(format!(
                "the response is larger than {} bytes; use stream::fetch for large bodies",
                body::MAX_BUFFERED
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(HttpResponse { status, headers, body })
}

/// What `http-fetch-with` keeps of the event deadline for the guest to act
/// on a timeout.
const FETCH_DEADLINE_MARGIN: Duration = Duration::from_millis(500);

impl HostState {
    fn d1(&self, binding: &str, op: types::D1Op) -> impl std::future::Future<Output = Result<Reply, String>> + Send + 'static {
        let db = self.node().and_then(|node| {
            let app = node.app().ok_or("no deployment")?;
            app.config
                .d1_database(binding)
                .map(String::from)
                .ok_or_else(|| format!("no d1 database bound as {binding}"))
        });
        let fut = db.map(|database| self.dispatcher(Scope::D1 { database }, Event::D1 { op }));
        async move {
            match fut?.await? {
                Reply::Error { message } => Err(message),
                r => Ok(r),
            }
        }
    }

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
        let found = self.find_instance(binding, id);
        async move { found.await?.ok_or_else(|| "workflow instance not found".into()) }
    }

    /// The cell of a workflow instance, or None when there is no such
    /// instance (no ownership record, or not a valid id).
    fn find_instance(&self, binding: &str, id: &str) -> impl std::future::Future<Output = Result<Option<Scope>, String>> + Send + 'static {
        let resolved = self.workflow_name(binding);
        let id = id.to_string();
        async move {
            let (node, name) = resolved?;
            if !crate::workflow::valid_id(&id) {
                return Ok(None);
            }
            let scope = Scope::Workflow { name, id };
            let key = format!("cells/{}/own.json", scope.key());
            match node.bucket.get(&key).await {
                Ok(Some(_)) => Ok(Some(scope)),
                Ok(None) => Ok(None),
                Err(e) => Err(format!("{e:#}")),
            }
        }
    }
}

impl cytra::app::queue_types::Host for HostState {}
impl cytra::app::workflow_types::Host for HostState {}

impl cytra::app::queues::Host for HostState {
    async fn send(&mut self, binding: String, messages: Vec<OutgoingMessage>) -> Result<(), String> {
        self.output_point().await?;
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

impl cytra::app::workflows::Host for HostState {
    async fn create(&mut self, binding: String, id: Option<String>, params: Vec<u8>) -> Result<String, String> {
        self.output_point().await?;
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
        self.status_of(binding, id).await?.ok_or_else(|| "workflow instance not found".into())
    }

    async fn status_of(&mut self, binding: String, id: String) -> Result<Option<InstanceInfo>, String> {
        self.output_point().await?;
        let Some(scope) = self.find_instance(&binding, &id).await? else { return Ok(None) };
        // The cell answers an absent instance with workflow::NOT_FOUND (the
        // wire shape older nodes also use and expect); only that exact error
        // is absence, any other is a failure to find out.
        match self.service(scope, Event::Workflow { op: types::WorkflowOp::Status }).await {
            Ok(Reply::Bytes { data }) => {
                let info: crate::workflow::Info = serde_json::from_slice(&data).map_err(|e| e.to_string())?;
                Ok(Some(InstanceInfo {
                    status: instance_status(&info.status),
                    output: info.output.map(|v| serde_json::to_vec(&v).unwrap_or_default()),
                    error: info.error,
                }))
            }
            Err(e) if e == crate::workflow::NOT_FOUND => Ok(None),
            Err(e) => Err(e),
            Ok(other) => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn control(&mut self, binding: String, id: String, action: InstanceAction) -> Result<(), String> {
        self.output_point().await?;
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

impl cytra::app::workflow_events::Host for HostState {
    async fn send_event(&mut self, binding: String, id: String, event_type: String, payload: Vec<u8>) -> Result<(), String> {
        self.output_point().await?;
        crate::workflow::check_event(&event_type, &payload)?;
        let scope = self.existing_instance(&binding, &id).await?;
        let op = types::WorkflowOp::SendEvent { event_type, payload };
        match self.service(scope, Event::Workflow { op }).await? {
            Reply::Unit => Ok(()),
            other => Err(format!("workflow event not acknowledged: {other:?}")),
        }
    }

    async fn wait_for_event(&mut self, step: String, event_type: String) {
        self.ev.wf_wait = Some(WaitDecl { step, event_type });
    }

    async fn step_started(&mut self, step: String, retries: RetryPolicy) {
        self.ev.wf_step = Some((step, retries));
    }

    async fn suspend(&mut self, outcome: RunOutcome) {
        self.ev.wf_suspend = Some(outcome);
    }
}

// ---------------------------------------------------------------------------
// Streams
// ---------------------------------------------------------------------------

/// Largest chunk one `incoming-body.read` returns.
const MAX_READ: usize = 4 << 20;

fn table_err(e: wasmtime::component::ResourceTableError) -> String {
    e.to_string()
}

impl HostState {
    fn push_incoming(&mut self, s: BodyStream) -> Result<Resource<IncomingBody>, String> {
        self.table.push(IncomingBody::new(s)).map_err(table_err)
    }

    fn take_incoming(&mut self, r: Resource<IncomingBody>) -> Result<BodyStream, String> {
        Ok(self.table.delete(r).map_err(table_err)?.into_stream())
    }
}

impl cytra::app::streams::HostIncomingBody for HostState {
    async fn read(&mut self, self_: Resource<IncomingBody>, max: u32) -> Result<Option<Vec<u8>>, String> {
        let max = (max as usize).clamp(1, MAX_READ);
        let b = self.table.get_mut(&self_).map_err(table_err)?;
        while b.buf.is_empty() && !b.done {
            match b.stream.next().await {
                Some(Ok(chunk)) => b.buf = chunk,
                Some(Err(e)) => return Err(e.to_string()),
                None => b.done = true,
            }
        }
        if b.buf.is_empty() {
            return Ok(None);
        }
        let n = max.min(b.buf.len());
        let out = b.buf.split_to(n).to_vec();
        self.touch();
        Ok(Some(out))
    }

    async fn drop(&mut self, rep: Resource<IncomingBody>) -> wasmtime::Result<()> {
        self.table.delete(rep)?;
        Ok(())
    }
}

impl cytra::app::streams::HostBodyWriter for HostState {
    async fn write(&mut self, self_: Resource<BodyWriter>, chunk: Vec<u8>) -> Result<(), String> {
        let w = self.table.get(&self_).map_err(table_err)?;
        let tx = w.tx.as_ref().ok_or("the body is already finished")?;
        tx.send(Bytes::from(chunk)).await?;
        self.touch();
        Ok(())
    }

    async fn finish(&mut self, self_: Resource<BodyWriter>) -> Result<(), String> {
        let w = self.table.get_mut(&self_).map_err(table_err)?;
        if let Some(tx) = w.tx.take() {
            tx.finish();
        }
        Ok(())
    }

    async fn drop(&mut self, rep: Resource<BodyWriter>) -> wasmtime::Result<()> {
        // Unfinished: dropping the sender aborts the body.
        self.table.delete(rep)?;
        Ok(())
    }
}

impl cytra::app::streams::Host for HostState {
    async fn request_body(&mut self) -> Option<Resource<IncomingBody>> {
        let s = self.ev.request_body.take()?.take()?;
        self.push_incoming(s).ok()
    }

    async fn respond_streaming(&mut self, head: ResponseHead) -> Result<Resource<BodyWriter>, String> {
        let responder = self.begin_response().await?;
        let (tx, stream) = body::channel();
        responder(resp_of(head), stream);
        self.table.push(BodyWriter { tx: Some(tx) }).map_err(table_err)
    }

    async fn respond_with(&mut self, head: ResponseHead, body: Resource<IncomingBody>) -> Result<(), String> {
        let stream = self.take_incoming(body)?;
        let responder = self.begin_response().await?;
        responder(resp_of(head), stream);
        Ok(())
    }

    async fn actor_fetch_streaming(
        &mut self,
        id: ActorId,
        req: HttpRequest,
        body: Option<Resource<IncomingBody>>,
    ) -> Result<(ResponseHead, Resource<IncomingBody>), String> {
        self.output_point().await?;
        let shared = match body {
            Some(r) => Some(SharedBody::new(self.take_incoming(r)?)),
            None => None,
        };
        let scope = Scope::actor(&id.class, &id.name);
        let ws = self.claim_offer(&scope, &req.headers);
        let mut req = from_wit_req(req);
        if shared.is_some() {
            req.body.clear();
        }
        let (resp, stream) = match self.dispatcher_stream(scope, Event::Fetch { req, ws }, shared).await? {
            (Reply::Http { resp }, Some(s)) => (resp, s),
            (Reply::Http { mut resp }, None) => {
                let b = std::mem::take(&mut resp.body);
                (resp, BodyStream::full(b))
            }
            (Reply::Error { message }, _) => {
                let mut resp = HttpResp::text(500, message);
                let b = std::mem::take(&mut resp.body);
                (resp, BodyStream::full(b))
            }
            (other, _) => return Err(format!("unexpected reply {other:?}")),
        };
        let head = head_of(&resp);
        Ok((head, self.push_incoming(stream)?))
    }

    async fn http_fetch_streaming(
        &mut self,
        req: HttpRequest,
        body: Option<Resource<IncomingBody>>,
    ) -> Result<(ResponseHead, Resource<IncomingBody>), String> {
        self.output_point().await?;
        let node = self.node()?;
        let stream = match body {
            Some(r) => Some(self.take_incoming(r)?),
            None => None,
        };
        let method = reqwest::Method::from_bytes(req.method.as_bytes()).map_err(|e| e.to_string())?;
        crate::egress::check(&node, &req.url).await?;
        let mut rb = node.app_http_stream.request(method, &req.url);
        for (k, v) in &req.headers {
            rb = rb.header(k, v);
        }
        rb = match stream {
            Some(s) => rb.body(reqwest::Body::wrap_stream(s)),
            None => rb.body(req.body),
        };
        let resp = rb.send().await.map_err(|e| e.to_string())?;
        let head = ResponseHead {
            status: resp.status().as_u16(),
            headers: resp
                .headers()
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
                .collect(),
        };
        let s = BodyStream::new(resp.bytes_stream().map(|r| r.map_err(body::io_err)));
        Ok((head, self.push_incoming(s)?))
    }
}

fn resp_of(h: ResponseHead) -> HttpResp {
    HttpResp {
        status: h.status,
        headers: h.headers,
        body: Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// WebSockets
// ---------------------------------------------------------------------------

/// Tags and attachment of a connection an actor accepts or dials.
fn check_ws_meta(tags: &[String], attachment: Option<&[u8]>) -> Result<(), String> {
    if tags.len() > 10 || tags.iter().any(|t| t.is_empty() || t.len() > 256) {
        return Err("at most 10 tags of 1 to 256 bytes each".into());
    }
    if attachment.is_some_and(|a| a.len() > MAX_WS_ATTACHMENT) {
        return Err(format!("attachments are limited to {MAX_WS_ATTACHMENT} bytes"));
    }
    Ok(())
}

fn ws_len(m: &WsMessage) -> usize {
    match m {
        WsMessage::Text(t) => t.len(),
        WsMessage::Binary(b) => b.len(),
    }
}

fn from_wit_msg(m: WsMessage) -> WsMsg {
    match m {
        WsMessage::Text(t) => WsMsg::Text(t),
        WsMessage::Binary(b) => WsMsg::Binary(b),
    }
}

impl cytra::app::websocket_client::Host for HostState {
    async fn connect(
        &mut self,
        url: String,
        headers: Vec<(String, String)>,
        tags: Vec<String>,
        attachment: Option<Vec<u8>>,
    ) -> Result<String, String> {
        check_ws_meta(&tags, attachment.as_deref())?;
        crate::egress::check(&*self.node()?, &url).await?;
        if self.conn.is_none() {
            return Err("connect is only available inside an actor; a worker uses dial".into());
        }
        self.writable()?;
        let scope = self
            .chain
            .last()
            .and_then(|k| Scope::from_key(k))
            .ok_or("no actor is handling this event")?;
        // The handshake is output: what the event wrote so far is made
        // durable before it leaves.
        self.output_point().await?;
        let node = self.node()?;
        let (conn_id, edge) = node.ws_connect(scope, &url, &headers).await?;
        let tags_json = serde_json::to_string(&tags).map_err(|e| e.to_string())?;
        let res = self.writable().and_then(|c| {
            c.execute(
                "INSERT INTO _cytra_ws(conn, edge_node, edge_session, edge_addr, tags, attachment, created_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
                rusqlite::params![conn_id, edge.node, edge.session, edge.addr, tags_json, attachment, now_ms()],
            )
            .and_then(|_| c.execute("INSERT INTO _cytra_ws_client(conn, url) VALUES (?, ?)", rusqlite::params![conn_id, url]))
            .map_err(sqlerr)
        });
        if let Err(e) = res {
            node.ws.close_quiet(&conn_id, 1011, "the actor could not record the connection");
            return Err(e);
        }
        self.ev.ws_dialed.push(conn_id.clone());
        Ok(conn_id)
    }

    async fn dial(
        &mut self,
        url: String,
        headers: Vec<(String, String)>,
    ) -> Result<Resource<crate::ws_client::ClientSocket>, String> {
        if self.conn.is_some() {
            return Err("an actor dials with connect: its connection is held by the owner node and messages arrive as events".into());
        }
        let node = self.node()?;
        crate::egress::check(&node, &url).await?;
        let socket = crate::ws_client::dial(&node, &url, &headers).await?;
        self.touch();
        let s = crate::ws_client::ClientSocket::new(socket, node.rt.clone());
        self.table.push(s).map_err(table_err)
    }
}

impl cytra::app::websocket_client::HostClientSocket for HostState {
    async fn send(&mut self, self_: Resource<crate::ws_client::ClientSocket>, msg: WsMessage) -> Result<(), String> {
        if ws_len(&msg) > MAX_WS_MESSAGE {
            return Err(format!("websocket messages are limited to {MAX_WS_MESSAGE} bytes"));
        }
        let s = self.table.get_mut(&self_).map_err(table_err)?;
        s.send(from_wit_msg(msg)).await?;
        self.touch();
        Ok(())
    }

    async fn receive(
        &mut self,
        self_: Resource<crate::ws_client::ClientSocket>,
        timeout_ms: u32,
    ) -> Result<Option<cytra::app::websocket_client::ClientEvent>, String> {
        use cytra::app::websocket_client::ClientEvent;
        let s = self.table.get_mut(&self_).map_err(table_err)?;
        // Never past the event deadline, which counts from the last
        // progress, not from this call: the host-side deadline would cut
        // the call off (trapping the event) instead of returning `None`.
        // A margin leaves the guest time to act on the `None`.
        let left = self.event_timeout.saturating_sub(self.progress.elapsed());
        let wait = Duration::from_millis(timeout_ms as u64).min(left.saturating_sub(Duration::from_millis(500)));
        let got = s.receive(wait).await?;
        self.touch();
        Ok(got.map(|r| match r {
            crate::ws_client::Received::Message(m) => ClientEvent::Message(to_wit_msg(m)),
            crate::ws_client::Received::Close(code, reason) => ClientEvent::Close((code, reason)),
        }))
    }

    async fn close(&mut self, self_: Resource<crate::ws_client::ClientSocket>, code: u16, reason: String) -> Result<(), String> {
        if !(code == 1000 || (3000..=4999).contains(&code)) {
            return Err("close code must be 1000 or 3000-4999".into());
        }
        if reason.len() > 123 {
            return Err("close reason is limited to 123 bytes".into());
        }
        let s = self.table.get_mut(&self_).map_err(table_err)?;
        s.close(code, reason).await
    }

    async fn drop(&mut self, rep: Resource<crate::ws_client::ClientSocket>) -> wasmtime::Result<()> {
        self.table.delete(rep)?;
        Ok(())
    }
}

impl cytra::app::websockets::Host for HostState {
    async fn accept(&mut self, tags: Vec<String>, attachment: Option<Vec<u8>>) -> Result<String, String> {
        check_ws_meta(&tags, attachment.as_deref())?;
        self.writable()?;
        let offer = self
            .ev
            .ws_offer
            .take()
            .ok_or("this event is not handling a WebSocket upgrade request, or already accepted it")?;
        let tags_json = serde_json::to_string(&tags).map_err(|e| e.to_string())?;
        let res = self.writable()?.execute(
            "INSERT INTO _cytra_ws(conn, edge_node, edge_session, edge_addr, tags, attachment, created_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
            rusqlite::params![offer.conn, offer.edge.node, offer.edge.session, offer.edge.addr, tags_json, attachment, now_ms()],
        );
        if let Err(e) = res {
            self.ev.ws_offer = Some(offer);
            return Err(sqlerr(e));
        }
        self.ev.ws_accepted = Some(offer.conn.clone());
        Ok(offer.conn)
    }

    async fn send(&mut self, id: String, msg: WsMessage) -> Result<(), String> {
        if ws_len(&msg) > MAX_WS_MESSAGE {
            return Err(format!("websocket messages are limited to {MAX_WS_MESSAGE} bytes"));
        }
        let msg = from_wit_msg(msg);
        let edge = self.ws_edge_of(&id)?.ok_or(UNKNOWN_WS)?;
        self.ev.ws_outbox.push(OutFrame {
            edge,
            conn: id,
            out: WsOut::Message { msg },
        });
        Ok(())
    }

    async fn close(&mut self, id: String, code: u16, reason: String) -> Result<(), String> {
        if !(code == 1000 || (3000..=4999).contains(&code)) {
            return Err("close code must be 1000 or 3000-4999".into());
        }
        if reason.len() > 123 {
            return Err("close reason is limited to 123 bytes".into());
        }
        let Some(edge) = self.ws_edge_of(&id)? else { return Ok(()) };
        self.writable()?
            .execute("DELETE FROM _cytra_ws WHERE conn = ?", [&id])
            .map_err(sqlerr)?;
        self.ev.ws_outbox.push(OutFrame {
            edge,
            conn: id,
            out: WsOut::Close { code, reason },
        });
        Ok(())
    }

    async fn set_attachment(&mut self, id: String, attachment: Option<Vec<u8>>) -> Result<(), String> {
        if attachment.as_ref().is_some_and(|a| a.len() > MAX_WS_ATTACHMENT) {
            return Err(format!("attachments are limited to {MAX_WS_ATTACHMENT} bytes"));
        }
        let n = self
            .writable()?
            .execute(
                "UPDATE _cytra_ws SET attachment = ? WHERE conn = ?",
                rusqlite::params![attachment, id],
            )
            .map_err(sqlerr)?;
        if n == 0 {
            return Err(UNKNOWN_WS.into());
        }
        Ok(())
    }

    async fn get(&mut self, id: String) -> Result<Option<WebsocketInfo>, String> {
        Ok(self.ws_rows(Some(&id))?.pop())
    }

    async fn list(&mut self, tag: Option<String>) -> Result<Vec<WebsocketInfo>, String> {
        let mut rows = self.ws_rows(None)?;
        if let Some(t) = tag {
            rows.retain(|r| r.tags.contains(&t));
        }
        Ok(rows)
    }
}
