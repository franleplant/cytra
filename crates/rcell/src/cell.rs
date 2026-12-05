//! A cell task: the single writer of one cell on this node.
//!
//! Lifecycle: acquire the ownership record (conditional write, new epoch) →
//! restore the newest self-contained epoch from the bucket → upload a full
//! snapshot into the new epoch prefix → serve events one at a time → after an
//! idle period, release the record and stop.
//!
//! Every event runs in one SQLite transaction. When it wrote, the output gate
//! holds the reply until the LTX segment is in the bucket AND the ownership
//! record still names this node at this epoch (celld's bucket proof). A cell
//! that cannot prove durability fences itself.

use crate::body::{BodyStream, SharedBody};
use crate::bucket::Cas;
use crate::engine::{self, EventCtx, Instance, LoadedApp};
use crate::node::{cell_channel, Node};
use crate::types::{enc, now_ms, Event, HttpResp, KvOp, OwnRecord, Reply, Scope};
use crate::ws::{OutFrame, UNKNOWN_WS};
use anyhow::{anyhow, bail, Context, Result};
use celld_ltx::{Db, ObjectStoreClient, ObjectStoreConfig, Pos, Replica, TXID};
use sha2::Digest;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

#[derive(Clone)]
pub struct CellHandle {
    pub tx: mpsc::Sender<CellMsg>,
    pub gen: u64,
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

pub fn spawn(node: Arc<Node>, scope: Scope, gen: u64) -> CellHandle {
    let (tx, rx) = cell_channel();
    executors().spawn(gen, Box::new(move || Box::pin(run(node, scope, gen, rx))));
    CellHandle { tx, gen }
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
                    .name(format!("rcell-cells-{i}"))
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
async fn drain(node: &Node, scope: &Scope, gen: u64, mut rx: mpsc::Receiver<CellMsg>, outcome: impl Fn() -> CellOutcome) {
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

async fn run(node: Arc<Node>, scope: Scope, gen: u64, mut rx: mpsc::Receiver<CellMsg>) {
    let mut cell = match activate(&node, &scope).await {
        Ok(Activation::Local(cell)) => *cell,
        Ok(Activation::Remote(addr)) => {
            drain(&node, &scope, gen, rx, || CellOutcome::Remote { addr: addr.clone() }).await;
            return;
        }
        Err(e) => {
            let msg = format!("activating {}: {e:#}", scope.display());
            tracing::warn!("{msg}");
            drain(&node, &scope, gen, rx, || CellOutcome::Failed(msg.clone())).await;
            return;
        }
    };
    tracing::debug!(scope = %scope.display(), epoch = cell.epoch, "cell active");
    loop {
        let msg = match tokio::time::timeout(node.cfg.idle_evict, rx.recv()).await {
            Ok(Some(m)) => m,
            Ok(None) => break,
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
            CellMsg::Event { event, chain, body, reply } => {
                let reply = SharedReply::new(reply);
                let out = cell.handle(&node, event, chain, body, &reply).await;
                if cell.fenced {
                    // Leave the node's map before answering, so nothing new
                    // reaches a cell that can no longer acknowledge.
                    node.remove_cell(&scope, gen);
                }
                reply.send(out);
                if cell.fenced {
                    tracing::error!(scope = %scope.display(), epoch = cell.epoch, "cell fenced: lost ownership or durability");
                    cell.stop(&node, false).await;
                    drain(&node, &scope, gen, rx, || CellOutcome::Retry).await;
                    return;
                }
            }
            CellMsg::Stop { release } => {
                cell.stop(&node, release).await;
                drain(&node, &scope, gen, rx, || CellOutcome::Retry).await;
                return;
            }
            CellMsg::StopAndAck { reply } => {
                cell.stop(&node, true).await;
                let _ = reply.send(());
                drain(&node, &scope, gen, rx, || CellOutcome::Retry).await;
                return;
            }
        }
    }
    cell.stop(&node, true).await;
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

struct ActiveCell {
    scope: Scope,
    epoch: u64,
    own_key: String,
    own_etag: String,
    dir: PathBuf,
    replica: Option<Replica<ObjectStoreClient>>,
    kind: Kind,
    fenced: bool,
}

fn own_key(scope: &Scope) -> String {
    format!("cells/{}/own.json", scope.key())
}

fn ltx_prefix(scope: &Scope) -> String {
    format!("cells/{}/ltx/", scope.key())
}

fn ltx_client(node: &Node, scope: &Scope, epoch: u64) -> ObjectStoreClient {
    ObjectStoreClient::with_store(
        ObjectStoreConfig {
            bucket: node.bucket.name.clone(),
            path: node.bucket.full_key(&format!("{}e{epoch}", ltx_prefix(scope))),
            ..Default::default()
        },
        node.bucket.store.clone(),
    )
}

const KV_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS kv(key TEXT PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID;";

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
    let key = own_key(scope);
    let mine = |epoch| OwnRecord {
        node: node.cfg.node_id.clone(),
        session: node.session.clone(),
        epoch,
    };
    let mut acquired = None;
    for _ in 0..10 {
        let cas = match node.bucket.get_json::<OwnRecord>(&key).await? {
            None => {
                // LTX without a record means the record was lost (e.g. to a
                // lifecycle rule). Starting at epoch 1 would serve an empty
                // database, so refuse, as celld does.
                if !node.bucket.list(&ltx_prefix(scope)).await?.is_empty() {
                    bail!("ownership record lost: {key} is missing but LTX data exists");
                }
                (1, node.bucket.create_json(&key, &mine(1)).await?)
            }
            Some((rec, etag)) => {
                let ours = rec.node == node.cfg.node_id && rec.session == node.session;
                if !rec.node.is_empty() && !ours {
                    let lease = node
                        .bucket
                        .get_json::<crate::types::NodeLease>(&crate::node::lease_key(&rec.node))
                        .await?;
                    if let Some((lease, _)) = lease {
                        if lease.session == rec.session && lease.expires_ms > now_ms() {
                            return Ok(Activation::Remote(lease.advertise));
                        }
                    }
                    tracing::info!(scope = %scope.display(), from = %rec.node, epoch = rec.epoch + 1, "taking over cell from a dead owner");
                }
                // Every activation advances the epoch, so an epoch never has
                // two writers.
                (rec.epoch + 1, node.bucket.update_json(&key, &etag, &mine(rec.epoch + 1)).await?)
            }
        };
        if let (epoch, Cas::Applied(etag)) = cas {
            acquired = Some((epoch, etag));
            break;
        }
    }
    let (epoch, own_etag) = acquired.ok_or_else(|| anyhow!("ownership record contended"))?;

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
    let dir = cells_dir.join(format!("{hash}-e{epoch}"));
    std::fs::create_dir_all(&dir)?;
    let db_path = dir.join("db.sqlite");
    restore_latest(node, scope, epoch, &db_path).await?;

    // celld-ltx's Db must open before any other writer.
    let db = Db::open(&db_path).map_err(|e| anyhow!("opening replicated db: {e}"))?;
    let conn = rusqlite::Connection::open(&db_path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    match scope {
        Scope::Actor { .. } => conn.execute_batch(engine::SYSTEM_SCHEMA)?,
        Scope::Kv { .. } => conn.execute_batch(KV_SCHEMA)?,
        Scope::D1 { .. } => {}
        Scope::Queue { .. } => {
            conn.execute_batch(engine::SYSTEM_SCHEMA)?;
            conn.execute_batch(crate::queue::SCHEMA)?;
        }
        Scope::Workflow { .. } => {
            conn.execute_batch(engine::SYSTEM_SCHEMA)?;
            conn.execute_batch(crate::workflow::SCHEMA)?;
        }
    }
    let mut replica = Replica::new(db, ltx_client(node, scope, epoch));
    replica.seed_pos(Pos::ZERO);
    let mut cell = ActiveCell {
        scope: scope.clone(),
        epoch,
        own_key: key,
        own_etag,
        dir,
        replica: Some(replica),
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
    };
    // The first sync uploads the whole database: the epoch is self-contained.
    cell.make_durable(node).await.context("initial snapshot")?;
    Ok(Activation::Local(Box::new(cell)))
}

/// Restore the newest epoch below `epoch` that holds data. An epoch with
/// objects must restore successfully: falling back past it could lose
/// acknowledged writes.
async fn restore_latest(node: &Node, scope: &Scope, epoch: u64, out: &Path) -> Result<()> {
    let mut epochs: Vec<u64> = node
        .bucket
        .list_dirs(&ltx_prefix(scope))
        .await?
        .iter()
        .filter_map(|d| d.trim_end_matches('/').rsplit('/').next()?.strip_prefix('e')?.parse().ok())
        .filter(|e| *e < epoch)
        .collect();
    epochs.sort_unstable_by(|a, b| b.cmp(a));
    for e in epochs {
        let prefix = format!("{}e{e}/", ltx_prefix(scope));
        if node.bucket.list(&prefix).await?.is_empty() {
            continue;
        }
        let client = ltx_client(node, scope, e);
        celld_ltx::restore(&client, out, TXID(0))
            .await
            .map_err(|err| anyhow!("restoring {} from epoch {e}: {err}", scope.display()))?;
        tracing::debug!(scope = %scope.display(), from_epoch = e, epoch, "restored");
        return Ok(());
    }
    Ok(())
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

    /// Capture, upload, then prove ownership (the output gate).
    async fn make_durable(&mut self, node: &Node) -> Result<()> {
        make_durable(&mut self.replica, &self.own_key, self.epoch, node).await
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
        let wrote = d1_wrote || engine::total_changes(self.conn()) != before;
        if self.fenced {
            // A commit point inside the event could not prove durability.
            return Ok(Reply::Http {
                resp: HttpResp::text(503, "write not acknowledged: durability was not proven"),
            });
        }
        if wrote {
            if let Err(e) = self.make_durable(node).await {
                self.fenced = true;
                // Never acknowledge (and start nothing): the write may not
                // survive.
                return Ok(Reply::Http {
                    resp: HttpResp::text(503, format!("write not acknowledged: {e:#}")),
                });
            }
        }
        if has_alarm {
            let alarm_after = engine::read_alarm(self.conn())?.map(|a| a.0);
            let changed = alarm_after != alarm_before.map(|a| a.0);
            // Service cells reconcile their hints on every alarm event, as an
            // actor does for a stale one.
            if changed || (is_alarm && !is_actor) {
                self.publish_wake(node, alarm_after).await?;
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
        Ok(reply)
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
                // Not due (or gone): a stale hint. Reconcile the hints only.
                current => {
                    self.publish_wake(node, current.map(|a| a.0)).await?;
                    return Ok((Reply::Unit, Vec::new()));
                }
            }
        }
        let scope_key = self.scope.key();
        let ActiveCell {
            kind,
            replica,
            own_key,
            epoch,
            fenced,
            ..
        } = self;
        let Kind::Actor { class, name, inst, conn } = kind else { unreachable!() };
        let (instance, _) = inst.as_mut().expect("instance");
        let c = instance.store.data().conn.as_ref().expect("conn");
        c.execute_batch("BEGIN IMMEDIATE")?;
        let txn_changes = engine::total_changes(c);
        if is_alarm {
            // As on Cloudflare, the alarm is cleared before the handler runs;
            // the handler may set a new one.
            c.execute("DELETE FROM _rcell_alarm WHERE id = 1", [])?;
        }
        // WebSocket events for connections the actor no longer has.
        match &event {
            Event::WsMessage { conn: id, .. } | Event::WsError { conn: id, .. } | Event::WsClose { conn: id, .. } => {
                let known: bool =
                    c.query_row("SELECT EXISTS(SELECT 1 FROM _rcell_ws WHERE conn = ?)", [id], |r| r.get(0))?;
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
        let id = engine::rcell::app::types::ActorId {
            class: class.clone(),
            name: name.clone(),
        };
        let mut result = {
            let fut = instance.actor_event(&id, &event, app.limits.event_timeout);
            tokio::pin!(fut);
            loop {
                tokio::select! {
                    r = &mut fut => break r,
                    // A streamed response's commit point.
                    Some(ack) = drx.recv() => {
                        let res = make_durable(replica, own_key, *epoch, node).await;
                        if res.is_err() {
                            *fenced = true;
                        }
                        let _ = ack.send(res.map_err(|e| format!("write not acknowledged: {e:#}")));
                    }
                }
            }
        };
        let ev = std::mem::take(&mut instance.store.data_mut().ev);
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
                c.execute("DELETE FROM _rcell_ws WHERE conn = ?", [id])?;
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
                        c.execute("DELETE FROM _rcell_ws WHERE conn = ?", [conn_id])?;
                    }
                    None if resp.status == 101 => {
                        *resp = HttpResp::text(500, "status 101 without accepting the websocket");
                    }
                    None => {}
                }
            }
            c.execute_batch("COMMIT")?;
        } else {
            c.execute_batch("ROLLBACK")?;
            if is_alarm {
                retry_alarm(c)?;
            }
            if let Event::WsClose { conn: id, .. } = &event {
                c.execute("DELETE FROM _rcell_ws WHERE conn = ?", [id])?;
            }
        }
        // Output of a failed event is dropped, like its writes.
        let outbox = if ok { ev.ws_outbox } else { Vec::new() };
        let reply = match result {
            Ok(r) => r,
            Err(trap) => Reply::Error {
                message: format!("actor trapped: {trap:#}"),
            },
        };
        Ok((reply, outbox))
    }

    /// Make the bucket's wake hints for this cell match its SQLite alarm.
    fn publish_wake(&self, node: &Node, alarm: Option<i64>) -> impl std::future::Future<Output = Result<()>> + Send + 'static {
        publish_wake(node.bucket.clone(), self.scope.clone(), self.epoch, alarm)
    }

    async fn stop(&mut self, node: &Node, release: bool) {
        if let Kind::Actor { inst, .. } = &mut self.kind {
            *inst = None;
        }
        if let Some(replica) = self.replica.take() {
            if let Some(db) = replica.into_db() {
                let _ = db.close();
            }
        }
        if release && !self.fenced {
            let rec = OwnRecord {
                node: String::new(),
                session: String::new(),
                epoch: self.epoch,
            };
            match node.bucket.update_json(&self.own_key, &self.own_etag, &rec).await {
                Ok(Cas::Applied(_)) => {}
                Ok(Cas::Conflict) => tracing::debug!(scope = %self.scope.display(), "release skipped: record moved"),
                Err(e) => tracing::warn!(scope = %self.scope.display(), "release failed: {e:#}"),
            }
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Capture, upload, then prove ownership (the output gate).
async fn make_durable(replica: &mut Option<Replica<ObjectStoreClient>>, own_key: &str, epoch: u64, node: &Node) -> Result<()> {
    let replica = replica.as_mut().ok_or_else(|| anyhow!("cell closed"))?;
    replica
        .db_mut()
        .expect("db")
        .sync()
        .map_err(|e| anyhow!("capture: {e}"))?;
    replica.sync().await.map_err(|e| anyhow!("upload: {e}"))?;
    let (rec, _) = node
        .bucket
        .get_json::<OwnRecord>(own_key)
        .await?
        .ok_or_else(|| anyhow!("ownership record lost"))?;
    if rec.node != node.cfg.node_id || rec.session != node.session || rec.epoch != epoch {
        bail!(
            "ownership moved to {} at epoch {} (this node held epoch {})",
            rec.node,
            rec.epoch,
            epoch
        );
    }
    Ok(())
}

/// After a failed alarm handler: retry with exponential backoff, at most six
/// times, as Cloudflare does.
fn retry_alarm(c: &rusqlite::Connection) -> Result<()> {
    let Some((_, retries)) = engine::read_alarm(c)? else { return Ok(()) };
    if retries >= 6 {
        c.execute("DELETE FROM _rcell_alarm WHERE id = 1", [])?;
    } else {
        let at = now_ms() + 1000 * (1i64 << retries);
        c.execute(
            "UPDATE _rcell_alarm SET at_ms = ?, retries = retries + 1 WHERE id = 1",
            [at],
        )?;
    }
    Ok(())
}

/// Make the bucket's wake hints for a cell match its SQLite alarm.
async fn publish_wake(bucket: crate::bucket::Bucket, scope: Scope, epoch: u64, alarm: Option<i64>) -> Result<()> {
    let base = format!("wake/{}@", enc(&scope.key()));
    let existing = bucket.list(&base).await?;
    let want = alarm.map(|at| format!("{base}{at}"));
    if let Some(w) = &want {
        if !existing.iter().any(|(k, _)| k == w) {
            bucket.put(w, epoch.to_string()).await?;
        }
    }
    for (k, _) in existing {
        if Some(&k) != want.as_ref() {
            bucket.delete(&k).await?;
        }
    }
    Ok(())
}
