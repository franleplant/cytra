//! A cell task: the single writer of one cell on this node.
//!
//! The persistence protocol is `cytra_logic::protocol`, run over
//! [`HostEnv`]: acquire own.json at a new epoch, recover what followers of
//! older epochs hold, restore along the epoch chain (wholly or paged), open
//! the epoch with a continuation marker, serve events one at a time, and
//! after an idle period release the record and stop.
//!
//! Every event runs in one SQLite transaction (or, for an actor that calls
//! out, one per segment between outbound calls). When it wrote, the output
//! gate holds the reply until the frame is proven durable: by every follower
//! holding it (the fleet proof) or by the bucket and a re-read of own.json
//! (the bucket proof), whichever comes first. A cell that cannot prove
//! durability fences itself.

use crate::body::{BodyStream, SharedBody};
use crate::engine::{self, EventCtx, Instance, LoadedApp};
use crate::node::{cell_channel, Node};
use crate::replica::{own_key, HostEnv};
use crate::types::{enc, now_ms, Event, HttpResp, KvOp, NodeLease, OwnRecord, QueueOp, Reply, Scope};
use crate::ws::{OutFrame, UNKNOWN_WS};
use anyhow::{anyhow, bail, Result};
use cytra_logic::env::Env;
use cytra_logic::protocol::{self, fenced_at, Activated, Proof, Stage};
use cytra_logic::trace::{Action, Step};
use sha2::Digest;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

#[derive(Clone)]
pub struct CellHandle {
    pub tx: mpsc::Sender<CellMsg>,
    /// Calls from inside the cell's own call chain (re-entrant calls).
    pub reentry: mpsc::Sender<CellMsg>,
    pub gen: u64,
    /// When an event last arrived (Unix ms), for least-recently-used shedding.
    pub last_used: Arc<std::sync::atomic::AtomicI64>,
    /// Linear memory of the actor's instance, for memory-pressure shedding.
    pub memory: Arc<std::sync::atomic::AtomicU64>,
}

#[allow(clippy::large_enum_variant)] // almost every message is an event
pub enum CellMsg {
    Event {
        event: Event,
        chain: Vec<String>,
        /// A streamed request body, taken when the event starts.
        body: Option<SharedBody>,
        reply: oneshot::Sender<CellOutcome>,
    },
    Stop { release: bool },
    StopAndAck { reply: oneshot::Sender<()> },
}

#[derive(Debug)]
pub enum CellOutcome {
    /// The reply, with its HTTP body when that is streamed.
    Done(Reply, Option<BodyStream>),
    /// Another live node owns the cell.
    Remote { addr: String },
    /// This task stopped; dispatch again.
    Retry,
    /// The cell is not active here and the caller asked not to activate it
    /// (`PeerDispatch::active_only`).
    NotActive,
    Failed(String),
}

/// The reply channel of an event. A streamed response answers early, from
/// inside the event; otherwise the cell answers when the event ends.
#[derive(Clone)]
struct SharedReply(Arc<std::sync::Mutex<Option<oneshot::Sender<CellOutcome>>>>);

impl SharedReply {
    fn new(tx: oneshot::Sender<CellOutcome>) -> Self {
        SharedReply(Arc::new(std::sync::Mutex::new(Some(tx))))
    }

    fn send(&self, out: CellOutcome) {
        if let Some(tx) = self.0.lock().unwrap().take() {
            let _ = tx.send(out);
        }
    }
}

/// Most queue sends one transaction (and one durability proof) covers.
const MAX_SEND_BATCH: usize = 256;

/// Most message bytes one group commit covers: its frame must stay well
/// under what a follower accepts in one peer request (`MAX_PEER_JSON`,
/// after base64), or fleet proofs of that frame fail.
const MAX_SEND_BATCH_BYTES: usize = 4 << 20;

/// The message bytes of a queue send that may join a group commit.
fn batchable_send(m: &CellMsg) -> Option<usize> {
    match m {
        CellMsg::Event { event: Event::Queue { op: QueueOp::Send { messages } }, body: None, .. } => {
            Some(messages.iter().map(|m| m.body.len() + m.content_type.len()).sum())
        }
        _ => None,
    }
}

pub fn spawn(node: Arc<Node>, scope: Scope, gen: u64) -> CellHandle {
    let (tx, rx) = cell_channel();
    let (reentry, reentry_rx) = cell_channel();
    let memory = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let m = memory.clone();
    executors().spawn(gen, Box::new(move || Box::pin(run(node, scope, gen, rx, reentry_rx, m))));
    CellHandle {
        tx,
        reentry,
        gen,
        last_used: Arc::new(std::sync::atomic::AtomicI64::new(now_ms())),
        memory,
    }
}

// ---------------------------------------------------------------------------
// Cell executors
//
// A cell's future is not `Send`: celld-ltx holds a `&Db` (a SQLite
// connection) across awaits. Each cell therefore lives on one thread, in a
// current-thread runtime with a LocalSet, and only its constructor crosses
// threads.
// ---------------------------------------------------------------------------

type LocalJob = Box<dyn FnOnce() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()>>> + Send>;

struct Executors {
    senders: Vec<mpsc::UnboundedSender<LocalJob>>,
}

impl Executors {
    fn spawn(&self, key: u64, job: LocalJob) {
        let i = (key as usize) % self.senders.len();
        let _ = self.senders[i].send(job);
    }
}

fn executors() -> &'static Executors {
    static EXEC: std::sync::OnceLock<Executors> = std::sync::OnceLock::new();
    EXEC.get_or_init(|| {
        let n = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4).max(2);
        let senders = (0..n)
            .map(|i| {
                let (tx, mut rx) = mpsc::unbounded_channel::<LocalJob>();
                std::thread::Builder::new()
                    .name(format!("cytra-cells-{i}"))
                    .spawn(move || {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .expect("cell runtime");
                        let local = tokio::task::LocalSet::new();
                        local.block_on(&rt, async move {
                            while let Some(job) = rx.recv().await {
                                tokio::task::spawn_local(job());
                            }
                        });
                    })
                    .expect("cell thread");
                tx
            })
            .collect();
        Executors { senders }
    })
}

/// Answer everything still queued, after removing this task from the node.
async fn drain(node: &Node, scope: &Scope, gen: u64, mut rx: mpsc::Receiver<CellMsg>, outcome: impl Fn() -> CellOutcome + Copy) {
    node.remove_cell(scope, gen);
    rx.close();
    while let Some(msg) = rx.recv().await {
        match msg {
            CellMsg::Event { reply, .. } => {
                let _ = reply.send(outcome());
            }
            CellMsg::StopAndAck { reply } => {
                let _ = reply.send(());
            }
            CellMsg::Stop { .. } => {}
        }
    }
}

/// Answer a message taken from the queue but not served, once the cell
/// has stopped: an event is dispatched again, a stop is acknowledged.
fn answer_held(held: &mut Option<CellMsg>) {
    match held.take() {
        Some(CellMsg::Event { reply, .. }) => {
            let _ = reply.send(CellOutcome::Retry);
        }
        Some(CellMsg::StopAndAck { reply }) => {
            let _ = reply.send(());
        }
        Some(CellMsg::Stop { .. }) | None => {}
    }
}

/// Answer both of a stopping cell's queues.
async fn drain_all(node: &Node, scope: &Scope, gen: u64, rx: mpsc::Receiver<CellMsg>, cell: &mut ActiveCell) {
    let reentry = std::mem::replace(&mut cell.reentry_rx, mpsc::channel(1).1);
    drain(node, scope, gen, reentry, || CellOutcome::Retry).await;
    drain(node, scope, gen, rx, || CellOutcome::Retry).await;
}

async fn run(
    node: Arc<Node>,
    scope: Scope,
    gen: u64,
    mut rx: mpsc::Receiver<CellMsg>,
    reentry_rx: mpsc::Receiver<CellMsg>,
    memory: Arc<std::sync::atomic::AtomicU64>,
) {
    let mut cell = match activate(&node, &scope).await {
        Ok(Activation::Local(mut cell)) => {
            cell.reentry_rx = reentry_rx;
            *cell
        }
        Ok(Activation::Remote(addr)) => {
            let out = || CellOutcome::Remote { addr: addr.clone() };
            drain(&node, &scope, gen, reentry_rx, out).await;
            drain(&node, &scope, gen, rx, out).await;
            return;
        }
        Err(e) => {
            let msg = format!("activating {}: {e:#}", scope.display());
            tracing::warn!("{msg}");
            let out = || CellOutcome::Failed(msg.clone());
            drain(&node, &scope, gen, reentry_rx, out).await;
            drain(&node, &scope, gen, rx, out).await;
            return;
        }
    };
    tracing::debug!(scope = %scope.display(), epoch = cell.epoch, "cell active");
    if matches!(scope, Scope::Actor { .. }) {
        report_stale_clients(&node, &scope, cell.conn());
    }
    // A message taken while gathering a batch of queue sends, served next.
    let mut held: Option<CellMsg> = None;
    loop {
        // Work that waits for no one: upload what the fleet acknowledged,
        // notice a finished hydration, compact, collect old epochs.
        if let Err(e) = cell.background(&node).await {
            tracing::warn!(scope = %scope.display(), "background step failed: {e:#}");
        }
        if cell.fenced {
            node.remove_cell(&scope, gen);
            cell.stop(&node, false).await;
            answer_held(&mut held);
            drain_all(&node, &scope, gen, rx, &mut cell).await;
            return;
        }
        // Re-entrant calls normally arrive while an event waits (and are
        // served inside it); one that arrives late is an ordinary event.
        let msg = match held.take() {
            Some(m) => Ok(Some(m)),
            None => {
                let next = async {
                    tokio::select! {
                        m = rx.recv() => m,
                        Some(m) = cell.reentry_rx.recv() => Some(m),
                    }
                };
                tokio::time::timeout(node.cfg.idle_evict, next).await
            }
        };
        let msg = match msg {
            Ok(Some(m)) => m,
            Ok(None) => break,
            // An actor with outbound connections open stays resident: the
            // connections live on this node and cannot hibernate.
            Err(_) if node.ws.has_clients(&scope) => continue,
            Err(_) => {
                tracing::debug!(scope = %scope.display(), "evicting idle cell");
                node.remove_cell(&scope, gen);
                // Events that raced the removal still run here before release.
                rx.close();
                while let Some(m) = rx.recv().await {
                    if let CellMsg::Event { event, chain, body, reply } = m {
                        let reply = SharedReply::new(reply);
                        let out = cell.handle(&node, event, chain, body, &reply).await;
                        reply.send(out);
                    }
                }
                cell.stop(&node, true).await;
                return;
            }
        };
        match msg {
            CellMsg::Event { event: Event::Queue { op: QueueOp::Send { messages } }, body: None, reply, .. }
                if matches!(cell.kind, Kind::Queue { .. }) =>
            {
                // Sends queued behind this one join it (group commit): the
                // queue cell is one writer for every producer in the fleet.
                let mut bytes: usize = messages.iter().map(|m| m.body.len() + m.content_type.len()).sum();
                let mut sends = vec![messages];
                let mut replies = vec![reply];
                while sends.len() < MAX_SEND_BATCH {
                    let Ok(m) = rx.try_recv() else { break };
                    match batchable_send(&m) {
                        Some(n) if bytes + n <= MAX_SEND_BATCH_BYTES => {
                            let CellMsg::Event { event: Event::Queue { op: QueueOp::Send { messages } }, reply, .. } = m else {
                                unreachable!("batchable_send matched a send")
                            };
                            bytes += n;
                            sends.push(messages);
                            replies.push(reply);
                        }
                        // Not a send, or over the byte budget: served next
                        // (an over-budget send starts the next batch).
                        _ => {
                            held = Some(m);
                            break;
                        }
                    }
                }
                tracing::trace!(scope = %scope.display(), sends = sends.len(), "queue sends in one transaction");
                if sends.len() > 1 {
                    node.group_commit.grouped_sends.fetch_add(sends.len() as u64, Ordering::Relaxed);
                }
                if held.is_some() {
                    node.group_commit.held.fetch_add(1, Ordering::Relaxed);
                }
                let outs = cell.handle_sends(&node, sends).await;
                if cell.fenced {
                    node.remove_cell(&scope, gen);
                }
                for (reply, out) in replies.into_iter().zip(outs) {
                    let _ = reply.send(out);
                }
                if cell.fenced {
                    tracing::error!(scope = %scope.display(), epoch = cell.epoch, "cell fenced: lost ownership or durability");
                    cell.stop(&node, false).await;
                    answer_held(&mut held);
                    drain_all(&node, &scope, gen, rx, &mut cell).await;
                    return;
                }
            }
            CellMsg::Event { event, chain, body, reply } => {
                let reply = SharedReply::new(reply);
                let out = cell.handle(&node, event, chain, body, &reply).await;
                if let Kind::Actor { inst: Some((i, _)), .. } = &cell.kind {
                    memory.store(i.store.data().limits.memory, Ordering::Relaxed);
                }
                if cell.fenced {
                    // Leave the node's map before answering, so nothing new
                    // reaches a cell that can no longer acknowledge.
                    node.remove_cell(&scope, gen);
                }
                reply.send(out);
                if cell.fenced {
                    tracing::error!(scope = %scope.display(), epoch = cell.epoch, "cell fenced: lost ownership or durability");
                    cell.stop(&node, false).await;
                    drain_all(&node, &scope, gen, rx, &mut cell).await;
                    return;
                }
            }
            CellMsg::Stop { release } => {
                cell.stop(&node, release).await;
                drain_all(&node, &scope, gen, rx, &mut cell).await;
                return;
            }
            CellMsg::StopAndAck { reply } => {
                cell.stop(&node, true).await;
                let _ = reply.send(());
                drain_all(&node, &scope, gen, rx, &mut cell).await;
                return;
            }
        }
    }
    cell.stop(&node, true).await;
}

/// Outbound connections recorded in a freshly activated actor were held by
/// an earlier residence of the actor (on this node or another), and closed
/// with it: give the actor a close event for each. The events queue behind
/// whatever reaches the cell first.
fn report_stale_clients(node: &Arc<Node>, scope: &Scope, conn: &rusqlite::Connection) {
    let stale: Vec<String> = match conn
        .prepare("SELECT conn FROM _cytra_ws_client ORDER BY conn")
        .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect())
    {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(scope = %scope.display(), "reading outbound websockets: {e}");
            return;
        }
    };
    for conn in stale {
        let (node2, scope) = (node.clone(), scope.clone());
        node.rt.spawn(async move {
            let ev = Event::WsClose {
                conn,
                code: 1006,
                reason: "the actor moved; outbound connections do not move with it".into(),
                was_clean: false,
            };
            if let Err(e) = node2.dispatch(scope.clone(), ev, vec![]).await {
                tracing::debug!(scope = %scope.display(), "outbound websocket close event: {e:#}");
            }
        });
    }
}

enum Activation {
    Local(Box<ActiveCell>),
    Remote(String),
}

#[allow(clippy::large_enum_variant)] // one per resident cell; boxing buys nothing
enum Kind {
    Actor {
        class: String,
        name: String,
        /// The instance and the app version it was built from.
        inst: Option<(Instance, u64)>,
        /// The connection while no instance holds it.
        conn: Option<rusqlite::Connection>,
    },
    Kv {
        conn: rusqlite::Connection,
    },
    /// A D1 database: the application's own schema, run by the host.
    D1 {
        conn: rusqlite::Connection,
    },
    Queue {
        name: String,
        conn: rusqlite::Connection,
    },
    Workflow {
        name: String,
        conn: rusqlite::Connection,
    },
}

/// Work an event asks for once its writes are durable.
enum Effect {
    /// The cell's alarm is due: dispatch it now instead of waiting for the
    /// next `wake/` scan.
    Kick,
    Deliver(crate::queue::Delivery),
}

pub(crate) struct ActiveCell {
    scope: Scope,
    epoch: u64,
    env: HostEnv,
    proto: protocol::Cell,
    kind: Kind,
    fenced: bool,
    /// The fleet acknowledged frames the bucket does not hold yet.
    untiered: bool,
    /// A wake hint that failed to publish: the alarm to publish (retried in
    /// `background`; activation sets it to reconcile the hints).
    wake_dirty: Option<Option<i64>>,
    /// The alarm could not be read after a durable write: re-read it and
    /// reconcile the hints in `background`.
    wake_recheck: bool,
    /// The wake hints this cell published (their times), as far as it
    /// knows: None until it lists them (after activation or an error).
    wake_published: Option<Vec<i64>>,
    /// Writes in a row the fleet could not prove (a follower stopped
    /// answering): past a few, the cell replaces dead followers.
    fleet_misses: u32,
    frames_since_snapshot: u64,
    last_gc_ms: i64,
    /// The background fill of a paged activation.
    hydrated: Option<Hydration>,
    reentry_rx: mpsc::Receiver<CellMsg>,
}

const KV_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS kv(key TEXT PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID;";

/// Every cell writes this table when it opens, so a fresh cell's first frame
/// exists even when its schema is empty (a new D1 database).
const META_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS _cytra_meta(k TEXT PRIMARY KEY, v BLOB) WITHOUT ROWID; \
INSERT OR IGNORE INTO _cytra_meta(k, v) VALUES ('created', 1);";

fn schema(scope: &Scope) -> String {
    let own = match scope {
        Scope::Actor { .. } => engine::SYSTEM_SCHEMA.to_string(),
        Scope::Kv { .. } => KV_SCHEMA.to_string(),
        Scope::D1 { .. } => String::new(),
        Scope::Queue { .. } => format!("{}\n{}", engine::SYSTEM_SCHEMA, crate::queue::SCHEMA),
        Scope::Workflow { .. } => format!("{}\n{}", engine::SYSTEM_SCHEMA, crate::workflow::SCHEMA),
    };
    format!("{META_SCHEMA}\n{own}")
}

pub fn options(node: &Node) -> protocol::Options {
    protocol::Options {
        followers: node.cfg.followers,
        paged_restore_bytes: node.cfg.paged_restore_bytes,
        gc_grace_ms: node.cfg.gc_grace.as_millis() as u64,
    }
}

/// After a failed activation: what the specs see. A cell fenced at its
/// activation proof stops; any other failure after acquiring abandons the
/// activation (the specs' crash of local state).
fn report_failed_activation(env: &HostEnv, e: &anyhow::Error) {
    let name = env.me().node.clone();
    match fenced_at(e) {
        Some(Stage::ProveOpen) => env.trace(Step::new(Action::Stop, &name)),
        _ if env.acquired() => {
            env.trace(Step::new(Action::Crash, &name));
            env.trace(Step::new(Action::Restart, &name));
        }
        _ => {}
    }
    env.unorder();
}

async fn activate(node: &Arc<Node>, scope: &Scope) -> Result<Activation> {
    match scope {
        Scope::Actor { class, .. } => {
            let app = node.app().ok_or_else(|| anyhow!("no deployment loaded"))?;
            if !app.classes.iter().any(|c| c == class) {
                bail!("the deployment has no actor class {class:?}");
            }
        }
        Scope::Workflow { name, .. } => {
            let app = node.app().ok_or_else(|| anyhow!("no deployment loaded"))?;
            if app.config.workflow_by_name(name).is_none() {
                bail!("the deployment has no workflow {name:?}");
            }
        }
        Scope::Kv { .. } | Scope::D1 { .. } | Scope::Queue { .. } => {}
    }
    let hash = hex::encode(&sha2::Sha256::digest(scope.key().as_bytes())[..10]);
    let cells_dir = node.cfg.data_dir.join("cells");
    // Remove this cell's directories from earlier activations.
    if let Ok(rd) = std::fs::read_dir(&cells_dir) {
        for e in rd.flatten() {
            if e.file_name().to_string_lossy().starts_with(&format!("{hash}-")) {
                let _ = std::fs::remove_dir_all(e.path());
            }
        }
    }
    let dir = cells_dir.join(format!("{hash}-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir)?;
    let env = HostEnv::new(node.clone(), scope.clone(), dir.clone(), schema(scope));
    let proto = match protocol::activate(&env, &options(node)).await {
        Ok(Activated::Local(cell)) => *cell,
        Ok(Activated::Remote) => {
            env.unorder();
            let _ = std::fs::remove_dir_all(&dir);
            let rec = node.bucket.get_json::<OwnRecord>(&own_key(scope)).await?;
            let Some((rec, _)) = rec else { bail!("ownership record vanished") };
            let lease = node.bucket.get_json::<NodeLease>(&crate::node::lease_key(&rec.node)).await?;
            // The protocol judged the owner live (within the lease guard
            // band). Forward there; if it is gone, the forward fails and the
            // dispatch retries until a takeover is allowed.
            return match lease {
                Some((l, _)) if l.session == rec.session => Ok(Activation::Remote(l.advertise)),
                _ => bail!("owner {} is no longer live; retry", rec.node),
            };
        }
        Err(e) => {
            report_failed_activation(&env, &e);
            if let Some(name) = env.local.borrow_mut().paged_vfs.take() {
                let _ = celld_ltx::paged_vfs::unregister_paged_vfs(&name);
            }
            let _ = std::fs::remove_dir_all(&dir);
            return Err(e);
        }
    };
    env.unorder();
    let mut proto = proto;
    // The schema statements may have written a frame after the opener.
    for _ in proto.first + 1..=env.captured() {
        proto.wrote(&env);
    }
    let conn = env.local.borrow_mut().conn.take().ok_or_else(|| anyhow!("no connection after open"))?;
    // Reconcile the wake hints with the stored alarm (a hint that failed to
    // publish before a crash is published now).
    let wake_dirty = match scope {
        Scope::Kv { .. } | Scope::D1 { .. } => None,
        _ => Some(engine::read_alarm(&conn)?.map(|a| a.0)),
    };
    let hydrated = env
        .local
        .borrow()
        .paged_vfs
        .clone()
        .map(|name| Hydration::start(name, env.local.borrow().db_path.clone()));
    let epoch = proto.epoch;
    Ok(Activation::Local(Box::new(ActiveCell {
        scope: scope.clone(),
        epoch,
        env,
        proto,
        kind: match scope {
            Scope::Actor { class, name } => Kind::Actor {
                class: class.clone(),
                name: name.clone(),
                inst: None,
                conn: Some(conn),
            },
            Scope::Kv { .. } => Kind::Kv { conn },
            Scope::D1 { .. } => Kind::D1 { conn },
            Scope::Queue { name } => Kind::Queue { name: name.clone(), conn },
            Scope::Workflow { name, .. } => Kind::Workflow { name: name.clone(), conn },
        },
        fenced: false,
        untiered: false,
        fleet_misses: 0,
        wake_dirty,
        wake_recheck: false,
        wake_published: None,
        frames_since_snapshot: 0,
        last_gc_ms: now_ms(),
        hydrated,
        // Replaced by the cell task's own queue.
        reentry_rx: mpsc::channel(1).1,
    })))
}

/// The background fill of a paged activation.
pub(crate) struct Hydration {
    /// 0 running, 1 complete, 2 failed (restarted by `background`).
    state: Arc<std::sync::atomic::AtomicU8>,
    cancel: Arc<AtomicBool>,
    task: Option<tokio::task::JoinHandle<()>>,
    /// When this fill started (a failed one restarts no sooner than
    /// [`HYDRATION_RETRY_MS`] after).
    started_ms: i64,
}

/// Least time between the starts of two paged fills of one activation.
const HYDRATION_RETRY_MS: i64 = 5_000;

impl Hydration {
    fn start(name: String, path: std::path::PathBuf) -> Self {
        let state = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let cancel = Arc::new(AtomicBool::new(false));
        let (st, c) = (state.clone(), cancel.clone());
        let task = tokio::task::spawn_blocking(move || {
            let r = hydrate(&name, &path, &c);
            st.store(if r { 1 } else { 2 }, Ordering::SeqCst);
        });
        Hydration { state, cancel, task: Some(task), started_ms: now_ms() }
    }

    /// Cancel the fill and wait until it no longer touches the VFS.
    async fn stop(mut self) {
        self.cancel.store(true, Ordering::SeqCst);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for Hydration {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::SeqCst);
    }
}

/// Fault in every page; true when complete. Stops when cancelled (the cell
/// stopped) or on an error.
fn hydrate(name: &str, path: &std::path::Path, cancel: &AtomicBool) -> bool {
    let mut h = match celld_ltx::paged_vfs::Hydrator::open(name, path) {
        Ok(h) => h,
        Err(e) => {
            tracing::warn!("paged hydration could not start: {e}");
            return false;
        }
    };
    while !cancel.load(Ordering::SeqCst) {
        match h.step(256) {
            Ok(p) if p.complete() => return true,
            Ok(_) => {}
            Err(e) => {
                tracing::warn!("paged hydration failed (will retry): {e}");
                return false;
            }
        }
    }
    false
}

/// Capture committed writes and prove them durable (the output gate).
async fn make_durable(env: &HostEnv, proto: &mut protocol::Cell, frames: &mut u64, untiered: &mut bool) -> Result<Proof> {
    let captured = env.capture()?;
    let wrote = !captured.is_empty();
    for _ in captured {
        proto.wrote(env);
        *frames += 1;
    }
    let r = proto.make_durable(env).await;
    env.unorder();
    let proof = r?;
    if proof == Proof::Fleet {
        *untiered = true;
    }
    Ok(if wrote { proof } else { Proof::Fleet })
}

impl ActiveCell {
    fn conn(&mut self) -> &rusqlite::Connection {
        match &mut self.kind {
            Kind::Kv { conn } | Kind::D1 { conn } | Kind::Queue { conn, .. } | Kind::Workflow { conn, .. } => conn,
            Kind::Actor { inst: Some((i, _)), .. } => i.store.data().conn.as_ref().expect("actor conn"),
            Kind::Actor { conn: Some(c), .. } => c,
            Kind::Actor { .. } => unreachable!("actor connection lost"),
        }
    }

    /// Capture, then prove durability (the output gate).
    async fn make_durable(&mut self, _node: &Node) -> Result<()> {
        let proof = make_durable(&self.env, &mut self.proto, &mut self.frames_since_snapshot, &mut self.untiered).await?;
        if !self.proto.ensemble.followers.is_empty() {
            self.fleet_misses = if proof == Proof::Bucket { self.fleet_misses + 1 } else { 0 };
        }
        Ok(())
    }

    /// Between events: tier fleet-acknowledged frames into the bucket, note
    /// a finished hydration, compact, and collect superseded epochs.
    async fn background(&mut self, node: &Arc<Node>) -> Result<()> {
        if self.fenced {
            return Ok(());
        }
        let r = self.background_inner(node).await;
        self.env.unorder();
        if let Err(e) = &r {
            if protocol::is_fenced(e) {
                self.fenced = true;
                return Ok(());
            }
        }
        r
    }

    async fn background_inner(&mut self, node: &Arc<Node>) -> Result<()> {
        if self.untiered {
            self.proto.tier(&self.env).await?;
            self.untiered = false;
            self.env.forget(&self.proto.ensemble.followers, self.epoch, self.proto.proven);
        }
        if self.fleet_misses >= 3 {
            // A follower stopped answering: replace the dead ones, and name
            // the new disk of one that lost its own (after every frame is
            // proven in the bucket; Cell::reconfigure).
            self.fleet_misses = 0;
            let live = self.env.live_nodes().await.unwrap_or_default();
            let gone = |f: &&String| !live.iter().any(|p| p.node == **f);
            let dead: Vec<String> = self.proto.ensemble.followers.iter().filter(gone).cloned().collect();
            if !self.proto.followers_stand(&live) {
                tracing::info!(scope = %self.scope.display(), ?dead, "replacing followers that stopped answering or lost their disk");
                self.proto.reconfigure(&self.env, &dead, node.cfg.followers).await?;
            }
        }
        match self.hydrated.as_ref().map(|h| (h.state.load(Ordering::SeqCst), h.started_ms)) {
            Some((1, _)) => {
                self.proto.hydrated(&self.env);
                self.hydrated = None;
            }
            Some((2, started)) if now_ms() - started >= HYDRATION_RETRY_MS => {
                // A failed fill (a fault that could not be read) restarts,
                // with a pause so a lasting fault does not spin.
                let (name, path) = {
                    let l = self.env.local.borrow();
                    (l.paged_vfs.clone(), l.db_path.clone())
                };
                self.hydrated = name.map(|n| Hydration::start(n, path));
            }
            _ => {}
        }
        if self.wake_recheck {
            match engine::read_alarm(self.conn()) {
                Ok(a) => {
                    self.wake_dirty = Some(a.map(|a| a.0));
                    self.wake_recheck = false;
                }
                Err(e) => tracing::debug!(scope = %self.scope.display(), "alarm still unreadable: {e:#}"),
            }
        }
        if let Some(alarm) = self.wake_dirty {
            // A hint that still cannot be published must not hold up the
            // compaction and GC below; it is tried again next time.
            match self.publish_wake(node, alarm).await {
                Ok(()) => self.wake_dirty = None,
                Err(e) => tracing::debug!(scope = %self.scope.display(), "wake hint still not published: {e:#}"),
            }
        }
        // A snapshot after a long chain (restores read every span); a short
        // chain is compacted by the ordinary frame count.
        let long_chain = self.proto.chain_len > 4 && self.proto.snapshot.is_none() && !self.proto.paged;
        if self.frames_since_snapshot >= node.cfg.compact_every || (long_chain && self.frames_since_snapshot > 0) {
            self.proto.compact(&self.env).await?;
            self.frames_since_snapshot = 0;
        }
        if now_ms() - self.last_gc_ms >= node.cfg.gc_grace.as_millis() as i64 / 2 {
            self.last_gc_ms = now_ms();
            let deleted = self.proto.collect(&self.env, node.cfg.gc_grace.as_millis() as u64).await?;
            if !deleted.is_empty() {
                tracing::debug!(scope = %self.scope.display(), ?deleted, "epoch GC");
            }
        }
        Ok(())
    }

    async fn handle(
        &mut self,
        node: &Arc<Node>,
        event: Event,
        chain: Vec<String>,
        body: Option<SharedBody>,
        reply: &SharedReply,
    ) -> CellOutcome {
        match self.handle_inner(node, event, chain, body, reply).await {
            Ok(reply) => CellOutcome::Done(reply, None),
            Err(e) => CellOutcome::Failed(format!("{}: {e:#}", self.scope.display())),
        }
    }

    async fn handle_inner(
        &mut self,
        node: &Arc<Node>,
        event: Event,
        chain: Vec<String>,
        body: Option<SharedBody>,
        reply: &SharedReply,
    ) -> Result<Reply> {
        let before = engine::total_changes(self.conn());
        let has_alarm = !matches!(self.kind, Kind::Kv { .. } | Kind::D1 { .. });
        let is_actor = matches!(self.kind, Kind::Actor { .. });
        let is_alarm = matches!(event, Event::Alarm);
        let alarm_before = if has_alarm { engine::read_alarm(self.conn())? } else { None };
        // A write that cannot be proven durable is never acknowledged: an
        // HTTP request gets a 503, any other event (KV, D1, queue, workflow,
        // RPC) an error its caller cannot mistake for success.
        let is_fetch = matches!(event, Event::Fetch { .. });
        let not_acked = |why: String| {
            if is_fetch {
                Reply::Http { resp: HttpResp::text(503, why) }
            } else {
                Reply::Error { message: why }
            }
        };
        let mut effects = Vec::new();
        let mut d1_wrote = false;
        let (reply, outbox) = match &mut self.kind {
            Kind::Kv { .. } => {
                let Event::Kv { op } = event else { bail!("non-kv event sent to a kv namespace") };
                (self.kv_event(op)?, Vec::new())
            }
            Kind::D1 { .. } => {
                let Event::D1 { op } = event else { bail!("non-d1 event sent to a d1 database") };
                // Schema changes do not move total_changes; the D1 runner
                // reports them.
                let (reply, wrote) = crate::d1::run(self.conn(), op);
                d1_wrote = wrote;
                (reply, Vec::new())
            }
            Kind::Actor { .. } => self.actor_event(node, event, chain, body, reply).await?,
            Kind::Queue { name, conn } => {
                let mut deliveries = Vec::new();
                let r = crate::queue::event(conn, node, &self.scope, name, event, &chain, &mut deliveries).await?;
                effects.extend(deliveries.into_iter().map(Effect::Deliver));
                (r, Vec::new())
            }
            Kind::Workflow { name, conn } => {
                (crate::workflow::event(conn, node, &self.scope, name, event, &chain).await?, Vec::new())
            }
        };
        let _ = (d1_wrote, before);
        let alarm_before = alarm_before.map(|a| a.0);
        match self.finish(node, has_alarm, is_alarm, is_actor, alarm_before, effects, outbox).await? {
            Some(why) => Ok(not_acked(why)),
            None => Ok(reply),
        }
    }

    /// After an event's (or a batch's) writes: prove them durable (the output
    /// gate), keep the wake hints in step with the alarm, start the effects,
    /// and release WebSocket output. `Some(why)` when the writes are not
    /// acknowledged (the cell is fenced).
    #[allow(clippy::too_many_arguments)]
    async fn finish(
        &mut self,
        node: &Arc<Node>,
        has_alarm: bool,
        is_alarm: bool,
        is_actor: bool,
        alarm_before: Option<i64>,
        mut effects: Vec<Effect>,
        outbox: Vec<OutFrame>,
    ) -> Result<Option<String>> {
        if self.fenced {
            // A commit point inside the event could not prove durability.
            return Ok(Some("write not acknowledged: durability was not proven".into()));
        }
        // Whatever the event committed (including schema changes) shows up
        // as captured frames.
        if let Err(e) = self.make_durable(node).await {
            self.fenced = true;
            // Never acknowledge (and start nothing): the write may not
            // survive.
            return Ok(Some(format!("write not acknowledged: {e:#}")));
        }
        // The writes are durable from here on: whatever fails below is a
        // wake-hint problem, never a reason to fail (and have the caller
        // retry) an event whose writes stand.
        let alarm_after = if has_alarm {
            match engine::read_alarm(self.conn()) {
                Ok(a) => Some(a.map(|a| a.0)),
                Err(e) => {
                    tracing::warn!(scope = %self.scope.display(), "reading the alarm after a durable write failed, will retry: {e:#}");
                    self.wake_recheck = true;
                    None
                }
            }
        } else {
            None
        };
        if let Some(alarm_after) = alarm_after {
            let changed = alarm_after != alarm_before;
            // Service cells reconcile their hints on every alarm event, as an
            // actor does for a stale one.
            if changed || (is_alarm && !is_actor) {
                // A failed hint must not lose the alarm: retried between
                // events (the alarm itself is already durable).
                if let Err(e) = self.publish_wake(node, alarm_after).await {
                    tracing::warn!(scope = %self.scope.display(), "wake hint not published, will retry: {e:#}");
                    self.wake_dirty = Some(alarm_after);
                } else {
                    self.wake_dirty = None;
                }
            }
            if !is_actor && (changed || is_alarm) && alarm_after.is_some_and(|at| at <= now_ms()) {
                effects.push(Effect::Kick);
            }
        }
        for effect in effects {
            match effect {
                Effect::Kick => node.kick(self.scope.clone()),
                Effect::Deliver(d) => crate::queue::spawn_delivery(node, d),
            }
        }
        // The output gate is open: the event's writes are durable.
        node.ws_flush(&self.scope, outbox);
        Ok(None)
    }

    /// Queue sends that waited behind one another: one transaction, one
    /// frame and one durability proof for all of them. Each reply is sent
    /// only after that proof, as for a single send.
    async fn handle_sends(&mut self, node: &Arc<Node>, sends: Vec<Vec<crate::types::QueueSend>>) -> Vec<CellOutcome> {
        let n = sends.len();
        let failed = |scope: &Scope, e: &anyhow::Error| CellOutcome::Failed(format!("{}: {e:#}", scope.display()));
        let alarm_before = match engine::read_alarm(self.conn()) {
            Ok(a) => a.map(|a| a.0),
            Err(e) => {
                let e = anyhow::Error::from(e);
                return (0..n).map(|_| failed(&self.scope, &e)).collect();
            }
        };
        let results = {
            let Kind::Queue { name, conn } = &self.kind else { unreachable!("sends batched for a queue cell only") };
            crate::queue::send_batch(conn, node, name, &sends)
        };
        let results = match results {
            Ok(r) => r,
            Err(e) => return (0..n).map(|_| failed(&self.scope, &e)).collect(),
        };
        match self.finish(node, true, false, false, alarm_before, Vec::new(), Vec::new()).await {
            Ok(None) => results
                .into_iter()
                .map(|r| match r {
                    Ok(()) => CellOutcome::Done(Reply::Unit, None),
                    Err(e) => failed(&self.scope, &e),
                })
                .collect(),
            Ok(Some(why)) => (0..n).map(|_| CellOutcome::Done(Reply::Error { message: why.clone() }, None)).collect(),
            Err(e) => (0..n).map(|_| failed(&self.scope, &e)).collect(),
        }
    }

    fn kv_event(&mut self, op: KvOp) -> Result<Reply> {
        use rusqlite::OptionalExtension;
        let conn = self.conn();
        Ok(match op {
            KvOp::Get { key } => Reply::KvValue {
                value: conn
                    .query_row("SELECT value FROM kv WHERE key = ?", [&key], |r| r.get(0))
                    .optional()?,
            },
            KvOp::Put { key, value } => {
                conn.execute(
                    "INSERT INTO kv(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    rusqlite::params![key, value],
                )?;
                Reply::Unit
            }
            KvOp::Delete { key } => {
                conn.execute("DELETE FROM kv WHERE key = ?", [&key])?;
                Reply::Unit
            }
            KvOp::List { prefix, limit } => {
                let mut stmt = conn.prepare(
                    "SELECT key FROM kv WHERE substr(key, 1, length(?1)) = ?1 ORDER BY key LIMIT ?2",
                )?;
                let keys = stmt
                    .query_map(rusqlite::params![prefix, limit.clamp(1, 1000)], |r| r.get(0))?
                    .collect::<Result<Vec<String>, _>>()?;
                Reply::KvKeys { keys }
            }
        })
    }

    async fn ensure_instance(&mut self, node: &Arc<Node>, app: &Arc<LoadedApp>) -> Result<()> {
        let Kind::Actor { inst, conn, .. } = &mut self.kind else { unreachable!() };
        if let Some((i, v)) = inst {
            if *v == app.version {
                return Ok(());
            }
            // A new deployment: rebuild the instance (in-memory state resets,
            // storage carries over).
            *conn = i.store.data_mut().conn.take();
            *inst = None;
        }
        let c = conn.take().ok_or_else(|| anyhow!("actor connection lost"))?;
        match app.instantiate(engine::HostState::actor(node, c)).await {
            Ok(i) => {
                *inst = Some((i, app.version));
                Ok(())
            }
            Err(e) => Err(e.context("instantiating actor")),
        }
    }

    async fn actor_event(
        &mut self,
        node: &Arc<Node>,
        event: Event,
        mut chain: Vec<String>,
        body: Option<SharedBody>,
        reply: &SharedReply,
    ) -> Result<(Reply, Vec<OutFrame>)> {
        let app = node.app().ok_or_else(|| anyhow!("no deployment loaded"))?;
        self.ensure_instance(node, &app).await?;
        let is_alarm = matches!(event, Event::Alarm);
        if is_alarm {
            match engine::read_alarm(self.conn())? {
                Some((at, _)) if at <= now_ms() => {}
                // Not due (or gone): a stale hint. Reconcile the hints only,
                // from a fresh listing: the hint that fired may be one this
                // cell never published (a deposed owner's late write, the
                // scan's migration of an old-format hint), which the
                // remembered list would never delete.
                current => {
                    self.wake_published = None;
                    self.publish_wake(node, current.map(|a| a.0)).await?;
                    return Ok((Reply::Unit, Vec::new()));
                }
            }
        }
        let scope_key = self.scope.key();
        let ActiveCell {
            kind,
            env,
            proto,
            fenced,
            frames_since_snapshot,
            untiered,
            reentry_rx,
            ..
        } = self;
        let Kind::Actor { class, name, inst, conn } = kind else { unreachable!() };
        let (class_s, name_s) = (class.clone(), name.clone());
        let (instance, _) = inst.as_mut().expect("instance");
        let c = instance.store.data().conn.as_ref().expect("conn");
        c.execute_batch("BEGIN IMMEDIATE")?;
        let txn_changes = engine::total_changes(c);
        // The alarm being fired, kept so a failed handler can re-arm it even
        // after an output point committed the clear below.
        let fired = if is_alarm { engine::read_alarm(c)? } else { None };
        if is_alarm {
            // As on Cloudflare, the alarm is cleared before the handler runs;
            // the handler may set a new one.
            c.execute("DELETE FROM _cytra_alarm WHERE id = 1", [])?;
        }
        // WebSocket events for connections the actor no longer has.
        match &event {
            Event::WsMessage { conn: id, .. } | Event::WsError { conn: id, .. } | Event::WsClose { conn: id, .. } => {
                let known: bool =
                    c.query_row("SELECT EXISTS(SELECT 1 FROM _cytra_ws WHERE conn = ?)", [id], |r| r.get(0))?;
                if !known {
                    c.execute_batch("ROLLBACK")?;
                    // A close for a connection already gone is a no-op.
                    let reply = match event {
                        Event::WsClose { .. } => Reply::Unit,
                        _ => Reply::Error { message: UNKNOWN_WS.into() },
                    };
                    return Ok((reply, Vec::new()));
                }
            }
            _ => {}
        }
        chain.push(scope_key);
        let (dtx, mut drx) = mpsc::unbounded_channel();
        {
            let responder: Option<engine::Responder> = match &event {
                Event::Fetch { .. } => {
                    let r = reply.clone();
                    Some(Box::new(move |head, stream| {
                        r.send(CellOutcome::Done(Reply::Http { resp: head }, Some(stream)));
                    }))
                }
                _ => None,
            };
            let st = instance.store.data_mut();
            st.chain = chain;
            st.ev = EventCtx {
                request_body: body,
                responder,
                durability: Some(dtx),
                txn_changes,
                ws_offer: match &event {
                    Event::Fetch { ws, .. } => ws.clone(),
                    _ => None,
                },
                ..Default::default()
            };
        }
        let id = engine::cytra::app::types::ActorId {
            class: class.clone(),
            name: name.clone(),
        };
        let mut result = {
            let fut = instance.actor_event(&id, &event, app.limits.event_timeout);
            tokio::pin!(fut);
            loop {
                tokio::select! {
                    r = &mut fut => break r,
                    // A commit point: a streamed response, or an outbound call.
                    Some(ack) = drx.recv() => {
                        let res = make_durable(env, proto, frames_since_snapshot, untiered).await.map(|_| ());
                        if res.is_err() {
                            *fenced = true;
                        }
                        let _ = ack.send(res.map_err(|e| format!("write not acknowledged: {e:#}")));
                    }
                    // A call back into this actor from inside the outbound
                    // call this event waits on.
                    Some(m) = reentry_rx.recv() => {
                        let mut ctx = Reentry { node, app: &app, env, proto, frames: frames_since_snapshot, untiered, fenced, rx: reentry_rx, class: &class_s, name: &name_s };
                        run_reentrant(&mut ctx, m).await;
                    }
                }
            }
        };
        let ev = std::mem::take(&mut instance.store.data_mut().ev);
        // A poisoned event (lost writes, an unproven commit) fails even if
        // the handler swallowed the error.
        if let (Some(why), Ok(r)) = (&ev.poisoned, &mut result) {
            if !matches!(r, Reply::Error { .. }) {
                *r = Reply::Error { message: why.clone() };
            }
        }
        let ok = matches!(result, Ok(ref r) if !matches!(r, Reply::Error { .. }));
        let trapped = result.is_err();
        if trapped {
            // A trapped instance cannot be re-entered: keep the connection,
            // drop the instance. The next event builds a fresh one.
            let (mut i, _) = inst.take().expect("instance");
            *conn = i.store.data_mut().conn.take();
        }
        let c: &rusqlite::Connection = match (inst.as_ref(), conn.as_ref()) {
            (Some((i, _)), _) => i.store.data().conn.as_ref().expect("conn"),
            (None, Some(c)) => c,
            _ => unreachable!(),
        };
        if let Event::WsClose { conn: id, .. } = &event {
            // The connection is gone whatever the handler did; its row
            // stays readable (attachment, tags) until the handler returns.
            if !ev.committed && ok {
                c.execute("DELETE FROM _cytra_ws WHERE conn = ?", [id])?;
            }
        }
        if ev.committed {
            // A streamed response committed the transaction at its start; the
            // rest of the event could not write.
        } else if ok {
            if let (Event::Fetch { .. }, Ok(Reply::Http { resp })) = (&event, &mut result) {
                match &ev.ws_accepted {
                    Some(conn_id) if resp.status == 101 => {
                        resp.headers
                            .push((crate::server::WS_ACCEPT_HEADER.into(), conn_id.clone()));
                    }
                    // Accepted, but not answered with 101: undo the accept.
                    Some(conn_id) => {
                        c.execute("DELETE FROM _cytra_ws WHERE conn = ?", [conn_id])?;
                    }
                    None if resp.status == 101 => {
                        *resp = HttpResp::text(500, "status 101 without accepting the websocket");
                    }
                    None => {}
                }
            }
            // After an output point the last segment may already be committed.
            if !c.is_autocommit() {
                c.execute_batch("COMMIT")?;
            }
        } else {
            if !c.is_autocommit() {
                c.execute_batch("ROLLBACK")?;
            }
            if is_alarm {
                retry_alarm(c, fired)?;
            }
            if let Event::WsClose { conn: id, .. } = &event {
                c.execute("DELETE FROM _cytra_ws WHERE conn = ?", [id])?;
            }
        }
        // Output of a failed event is dropped, like its writes, and the
        // connections it dialed close (their rows rolled back).
        let outbox = if ok { ev.ws_outbox } else { Vec::new() };
        if !ok {
            for c in &ev.ws_dialed {
                node.ws.close_quiet(c, 1011, "the event that opened the connection failed");
            }
        }
        let reply = match result {
            Ok(r) => r,
            Err(trap) => Reply::Error {
                message: format!("actor trapped: {trap:#}"),
            },
        };
        Ok((reply, outbox))
    }

    /// Make the bucket's wake hints for this cell cover its SQLite alarm
    /// (see [`wake_plan`]). The hints it published are remembered, so the
    /// bucket is listed only when that is unknown.
    async fn publish_wake(&mut self, node: &Node, alarm: Option<i64>) -> Result<()> {
        let known = self.wake_published.take();
        let published = publish_wake(node.bucket.clone(), self.scope.clone(), self.epoch, known, alarm).await?;
        self.wake_published = Some(published);
        Ok(())
    }

    async fn stop(&mut self, node: &Node, release: bool) {
        if let Kind::Actor { inst, .. } = &mut self.kind {
            *inst = None;
            // Outbound connections cannot outlive the actor's residence on
            // this node. They close without close events; the actor's next
            // activation reports them (`stale_clients`).
            node.ws.close_clients(&self.scope, 1001, "actor stopped");
        }
        // Stop the background fill (and wait for it) before the VFS goes away.
        if let Some(h) = self.hydrated.take() {
            h.stop().await;
        }
        if release && !self.fenced {
            // Collect superseded epochs while the cell still owns its record
            // (an intermittently active cell would otherwise never reach the
            // GC period while resident).
            let r = self.proto.collect(&self.env, node.cfg.gc_grace.as_millis() as u64).await;
            self.env.unorder();
            if let Err(e) = r {
                tracing::debug!(scope = %self.scope.display(), "epoch GC before release: {e:#}");
            }
            // Idle eviction: every frame into the bucket, then the release.
            let r = self.proto.release(&self.env).await;
            self.env.unorder();
            if let Err(e) = r {
                tracing::warn!(scope = %self.scope.display(), "release failed: {e:#}");
            }
        } else if self.fenced {
            self.env.trace(Step::new(Action::Stop, &node.cfg.node_id));
        } else {
            // The node stops without releasing (fenced node, shutdown of a
            // test fleet): its local state is gone.
            self.env.trace(Step::new(Action::Crash, &node.cfg.node_id));
            self.env.trace(Step::new(Action::Restart, &node.cfg.node_id));
        }
        let (db, vfs, dir) = {
            let mut l = self.env.local.borrow_mut();
            (l.db.take(), l.paged_vfs.take(), l.dir.clone())
        };
        // Connections first, then the replicated db, then the VFS.
        self.kind = Kind::Kv {
            conn: match rusqlite::Connection::open_in_memory() {
                Ok(c) => c,
                Err(_) => return,
            },
        };
        if let Some(db) = db {
            let _ = db.close();
        }
        if let Some(name) = vfs {
            let _ = celld_ltx::paged_vfs::unregister_paged_vfs(&name);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// What a re-entrant event needs from the cell whose event it re-enters.
struct Reentry<'a> {
    node: &'a Arc<Node>,
    app: &'a Arc<LoadedApp>,
    env: &'a HostEnv,
    proto: &'a mut protocol::Cell,
    frames: &'a mut u64,
    untiered: &'a mut bool,
    fenced: &'a mut bool,
    rx: &'a mut mpsc::Receiver<CellMsg>,
    class: &'a str,
    name: &'a str,
}

/// Run a re-entrant event (cytra_logic::reentry): its own instance, its
/// own connection and transaction, its own durability proof. It may itself
/// call out and be re-entered, up to the admission depth.
fn run_reentrant<'a, 'b>(ctx: &'b mut Reentry<'a>, msg: CellMsg) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'b>> {
    Box::pin(async move {
        let CellMsg::Event { event, chain, body, reply } = msg else { return };
        let out: Result<Reply> = async {
            let conn = ctx.env.open_connection()?;
            let mut inst = ctx.app.instantiate(engine::HostState::actor(ctx.node, conn)).await?;
            let (dtx, mut drx) = mpsc::unbounded_channel();
            {
                let st = inst.store.data_mut();
                let mut chain = chain;
                chain.push(Scope::actor(ctx.class, ctx.name).key());
                st.chain = chain;
                let c = st.conn.as_ref().expect("conn");
                c.execute_batch("BEGIN IMMEDIATE")?;
                let txn_changes = engine::total_changes(c);
                st.ev = EventCtx {
                    durability: Some(dtx),
                    txn_changes,
                    request_body: body,
                    ..Default::default()
                };
            }
            let id = engine::cytra::app::types::ActorId {
                class: ctx.class.to_string(),
                name: ctx.name.to_string(),
            };
            let result = {
                let fut = inst.actor_event(&id, &event, ctx.app.limits.event_timeout);
                tokio::pin!(fut);
                loop {
                    tokio::select! {
                        r = &mut fut => break r,
                        Some(ack) = drx.recv() => {
                            let res = make_durable(ctx.env, ctx.proto, ctx.frames, ctx.untiered).await.map(|_| ());
                            if res.is_err() {
                                *ctx.fenced = true;
                            }
                            let _ = ack.send(res.map_err(|e| format!("write not acknowledged: {e:#}")));
                        }
                        Some(m) = ctx.rx.recv() => run_reentrant(ctx, m).await,
                    }
                }
            };
            let ok = matches!(result, Ok(ref r) if !matches!(r, Reply::Error { .. }));
            {
                let c = inst.store.data().conn.as_ref().expect("conn");
                if !c.is_autocommit() {
                    c.execute_batch(if ok { "COMMIT" } else { "ROLLBACK" })?;
                }
            }
            if !ok {
                for c in &inst.store.data().ev.ws_dialed {
                    ctx.node.ws.close_quiet(c, 1011, "the event that opened the connection failed");
                }
            }
            make_durable(ctx.env, ctx.proto, ctx.frames, ctx.untiered).await.inspect_err(|_| *ctx.fenced = true)?;
            // The output gate is open: release the event's WebSocket output
            // (a failed event's output is dropped, like its writes).
            let ev = std::mem::take(&mut inst.store.data_mut().ev);
            if ok {
                ctx.node.ws_flush(&Scope::actor(ctx.class, ctx.name), ev.ws_outbox);
            }
            Ok(match result {
                Ok(r) => r,
                Err(trap) => Reply::Error {
                    message: format!("actor trapped: {trap:#}"),
                },
            })
        }
        .await;
        let _ = reply.send(match out {
            Ok(r) => CellOutcome::Done(r, None),
            Err(e) => CellOutcome::Failed(format!("re-entrant event: {e:#}")),
        });
    })
}

/// After a failed alarm handler: retry with exponential backoff, at most six
/// times, as Cloudflare does.
fn retry_alarm(c: &rusqlite::Connection, fired: Option<(i64, i64)>) -> Result<()> {
    let Some((fired_at, fired_retries)) = fired else { return Ok(()) };
    let retries = match engine::read_alarm(c)? {
        // The rollback restored the fired alarm.
        Some((at, retries)) if at == fired_at => retries,
        // A committed segment of the handler set a new alarm: keep it.
        Some(_) => return Ok(()),
        // An output point committed the clear before the handler failed.
        None => fired_retries,
    };
    if retries >= 6 {
        c.execute("DELETE FROM _cytra_alarm WHERE id = 1", [])?;
    } else {
        let at = now_ms() + 1000 * (1i64 << retries);
        c.execute(
            "INSERT INTO _cytra_alarm(id, at_ms, retries) VALUES (1, ?1, ?2) \
             ON CONFLICT(id) DO UPDATE SET at_ms = excluded.at_ms, retries = excluded.retries",
            rusqlite::params![at, retries + 1],
        )?;
    }
    Ok(())
}

/// Make the bucket's wake hints for a cell match its SQLite alarm.
/// Which wake hints to write and delete so that the published hints (their
/// times) cover `alarm` at `now`. A hint makes some node's scan dispatch the
/// cell's alarm once its time has passed; the cell re-checks the deadline,
/// so a hint that fires early only costs a reconcile.
///
/// - No alarm: delete every hint.
/// - An alarm that is already due: any due hint covers it (a scan would
///   dispatch the cell now either way), so keep the hints as they are. A
///   workflow sets its alarm to "now" after every step and kicks itself;
///   rewriting the hint each time cost three bucket round trips per step.
/// - A future alarm: exactly one hint, at its time, and no other (a due
///   hint left behind would fire, find the alarm not due, and come back
///   here; an earlier future one would fire early for nothing).
pub fn wake_plan(published: &[i64], alarm: Option<i64>, now: i64) -> (Option<i64>, Vec<i64>) {
    match alarm {
        None => (None, published.to_vec()),
        Some(at) if at <= now && published.iter().any(|&p| p <= now) => (None, Vec::new()),
        Some(at) => {
            let put = (!published.contains(&at)).then_some(at);
            (put, published.iter().copied().filter(|&p| p != at).collect())
        }
    }
}

/// Publish the hints [`wake_plan`] asks for; returns the cell's hints after.
/// `known` is what the cell last published, or None to list the bucket.
async fn publish_wake(bucket: crate::bucket::Bucket, scope: Scope, epoch: u64, known: Option<Vec<i64>>, alarm: Option<i64>) -> Result<Vec<i64>> {
    // One directory per cell: listing a cell's hints lists only them
    // (object_store lists whole path segments).
    let base = format!("wake/{}/", enc(&scope.key()));
    // Hints in the older `wake/<cell>@<at>` form are rewritten into this
    // layout by the node's `wake/` scan (node.rs scan_alarms), so this list
    // stays one directory.
    let published: Vec<i64> = match known {
        Some(k) => k,
        None => bucket.list(&base).await?.iter().filter_map(|(k, _)| k[base.len()..].parse().ok()).collect(),
    };
    let (put, delete) = wake_plan(&published, alarm, now_ms());
    let mut after: Vec<i64> = published.iter().copied().filter(|p| !delete.contains(p)).collect();
    if let Some(at) = put {
        bucket.put(&format!("{base}{at}"), epoch.to_string()).await?;
        after.push(at);
    }
    for at in delete {
        bucket.delete(&format!("{base}{at}")).await?;
    }
    Ok(after)
}

#[cfg(test)]
mod wake_tests {
    use super::wake_plan;

    #[test]
    fn a_due_alarm_keeps_a_due_hint() {
        // A workflow step after step: the alarm is "now" each time.
        assert_eq!(wake_plan(&[1_000], Some(2_000), 2_000), (None, vec![]));
        assert_eq!(wake_plan(&[1_000], Some(1_500), 2_000), (None, vec![]));
    }

    #[test]
    fn a_due_alarm_without_a_due_hint_gets_one() {
        assert_eq!(wake_plan(&[], Some(2_000), 2_000), (Some(2_000), vec![]));
        // Only a future hint: it would fire too late.
        assert_eq!(wake_plan(&[9_000], Some(2_000), 2_000), (Some(2_000), vec![9_000]));
    }

    #[test]
    fn a_future_alarm_gets_exactly_its_hint() {
        assert_eq!(wake_plan(&[1_000], Some(9_000), 2_000), (Some(9_000), vec![1_000]));
        assert_eq!(wake_plan(&[9_000], Some(9_000), 2_000), (None, vec![]));
        assert_eq!(wake_plan(&[5_000, 9_000], Some(9_000), 2_000), (None, vec![5_000]));
    }

    #[test]
    fn no_alarm_deletes_every_hint() {
        assert_eq!(wake_plan(&[1_000, 9_000], None, 2_000), (None, vec![1_000, 9_000]));
        assert_eq!(wake_plan(&[], None, 2_000), (None, vec![]));
    }
}
