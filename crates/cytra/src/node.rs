//! A node: one cytra process. It holds a lease in the bucket, owns cells,
//! routes events to the owner of each cell, and runs the deployment, alarm
//! and cron loops. Nodes share nothing but the bucket.

use crate::body::{self, BodyStream, SharedBody};
use crate::bucket::{Bucket, Cas};
use crate::cell::{self, CellHandle, CellMsg, CellOutcome};
use crate::engine::{Engine, Limits, LoadedApp};
use crate::types::{enc, now_ms, Event, NodeLease, PeerDispatch, PeerOutcome, PeerReplyHead, Reply, Scope};
use futures_util::StreamExt;
use anyhow::{anyhow, bail, Context, Result};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};

#[derive(Clone, Debug)]
pub struct NodeConfig {
    pub node_id: String,
    pub data_dir: PathBuf,
    /// Address peers use to reach this node's internal listener.
    pub advertise: String,
    /// Node lease lifetime; renewed every third of it.
    pub ttl: Duration,
    /// A cell with no events for this long is evicted and released.
    pub idle_evict: Duration,
    /// Period of the deployment poll, alarm scan and cron check.
    pub tick: Duration,
    /// Exit the process with code 3 when the lease is lost (production);
    /// in-process test fleets set this false.
    pub exit_on_fence: bool,
    pub limits: Limits,
    /// Bound on the in-memory static asset cache.
    pub asset_cache_bytes: usize,
    /// Followers per cell epoch for fleet durability (0: bucket proof only).
    pub followers: usize,
    /// Chains larger than this restore paged (pages fault in on demand).
    pub paged_restore_bytes: u64,
    /// Snapshot a cell's database after this many frames since the last one.
    pub compact_every: u64,
    /// Epoch GC leaves epochs whose newest object is younger than this.
    pub gc_grace: Duration,
    /// Most resident cells (0: unlimited); the least recently used are shed.
    pub max_resident: usize,
    /// Most bytes of wasm memory across resident actors (0: unlimited).
    pub max_memory: u64,
    /// Hand idle cells to less loaded nodes.
    pub rebalance: bool,
    /// Write spec traces of every protocol step here (see `spectrace`).
    pub trace_dir: Option<PathBuf>,
    /// Fault injection for tests: while set, this node's LTX uploads fail
    /// (a bucket outage seen from one node).
    pub fail_uploads: Option<Arc<AtomicBool>>,
    /// Refuse application requests to private addresses (see `egress`).
    pub deny_private_egress: bool,
}

impl NodeConfig {
    pub fn new(node_id: impl Into<String>, data_dir: impl Into<PathBuf>) -> Self {
        NodeConfig {
            node_id: node_id.into(),
            data_dir: data_dir.into(),
            advertise: String::new(),
            ttl: Duration::from_secs(10),
            idle_evict: Duration::from_secs(60),
            tick: Duration::from_secs(1),
            exit_on_fence: true,
            limits: Limits::default(),
            asset_cache_bytes: 64 << 20,
            followers: 1,
            paged_restore_bytes: 64 << 20,
            compact_every: 512,
            gc_grace: Duration::from_secs(60),
            max_resident: 0,
            max_memory: 0,
            rebalance: true,
            trace_dir: None,
            fail_uploads: None,
            deny_private_egress: false,
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Deployment {
    pub version: u64,
    pub name: String,
    pub wasm_key: String,
    pub wasm_sha256: String,
    pub config: crate::config::AppConfig,
    pub created_ms: i64,
    /// Static assets: URL path → content-addressed body (`deploy-assets/`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assets: Option<crate::assets::AssetManifest>,
}

pub struct Node {
    pub cfg: NodeConfig,
    pub session: String,
    pub bucket: Bucket,
    pub http: reqwest::Client,
    /// For streamed bodies (peer dispatch, streaming fetch): no total
    /// timeout, only connect and per-read ones.
    pub http_stream: reqwest::Client,
    /// Application requests (`fetch`, streamed fetch): with
    /// `deny_private_egress`, they cannot reach private addresses, redirects
    /// included (see `egress`).
    pub app_http: reqwest::Client,
    pub app_http_stream: reqwest::Client,
    pub engine: Arc<Engine>,
    pub asset_cache: crate::assets::AssetCache,
    /// WebSocket connections this node holds as the edge.
    pub ws: crate::ws::WsHub,
    /// Frames this node holds for other owners (fleet durability).
    pub follower: crate::follower::FollowerStore,
    pub spec_trace: Option<Arc<crate::spectrace::Sink>>,
    /// Nonces of signed requests seen in the last two minutes, and when
    /// expired ones were last pruned.
    seen_nonces: Mutex<(HashMap<String, i64>, i64)>,
    /// Live nodes, their load and internal address (refreshed every tick).
    peers: RwLock<Vec<(cytra_logic::placement::NodeLoad, String)>>,
    app: RwLock<Option<Arc<LoadedApp>>>,
    cells: Mutex<HashMap<Scope, CellHandle>>,
    /// Where cells owned elsewhere were last served: a routing hint, so a
    /// dispatch goes straight to the owner instead of activating locally
    /// (which reads own.json and the owner's lease) to find it. Only a
    /// hint: the forward asks the peer to serve the event only if the cell
    /// is already active there (`PeerDispatch::active_only`); otherwise the
    /// peer answers NotOwner without activating anything, and the dispatch
    /// takes the ordinary path. Dispatches with a streamed body skip hints,
    /// since a refused forward may already have consumed the body.
    owner_hints: Mutex<HashMap<Scope, String>>,
    /// Queue group-commit counters (observability and tests).
    pub group_commit: GroupCommitStats,
    /// Queue batches this node handed out and has not seen finish, per
    /// node that runs them (see `queue::spawn_delivery`).
    deliveries: Arc<Mutex<HashMap<String, usize>>>,
    /// Rotates ties between equally loaded delivery targets.
    delivery_turn: AtomicU64,
    /// Peers that refused or failed a hand-over recently, and until when
    /// they get no batches (ms).
    delivery_backoff: Mutex<HashMap<String, i64>>,
    /// Live peers whose lease says they are still starting.
    starting_peers: RwLock<HashSet<String>>,
    /// For queue hand-overs (`queue::spawn_delivery`): a short connect
    /// timeout, TCP keepalive, and no read timeout, since the answer comes
    /// when the batch has run.
    pub http_deliver: reqwest::Client,
    /// Set once `start` has loaded the deployment (or found none): until
    /// then the lease says `starting` and `/peer/deliver` refuses.
    serving: AtomicBool,
    /// Wakes the lease loop for a renewal now (to publish `serving`).
    lease_now: tokio::sync::Notify,
    next_gen: AtomicU64,
    fenced: AtomicBool,
    /// The published lease's expiry (wall clock, Unix ms) as peers judge it.
    lease_expires: AtomicI64,
    /// The same expiry on the monotonic clock (send instant + TTL), so a
    /// wall-clock step or a suspended machine cannot stretch the lease
    /// locally. The node treats its lease as expired at the earlier of the two.
    lease_deadline: Mutex<std::time::Instant>,
    lease_etag: tokio::sync::Mutex<String>,
    peer_secret: Vec<u8>,
    shutdown_tx: watch::Sender<bool>,
    pub started_ms: i64,
    /// The runtime the node was started on: background work spawned from
    /// cell threads (deliveries, alarm kicks) runs here.
    pub rt: tokio::runtime::Handle,
}

/// Counts one queue batch in [`Node::delivery_started`] while alive.
pub struct DeliveryGuard {
    map: Arc<Mutex<HashMap<String, usize>>>,
    node: String,
}

impl Drop for DeliveryGuard {
    fn drop(&mut self) {
        let mut m = self.map.lock().unwrap();
        if let Some(n) = m.get_mut(&self.node) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                m.remove(&self.node);
            }
        }
    }
}

/// `fleet/peer-auth.json`: the HMAC secret for peer and operator requests.
#[derive(Serialize, Deserialize)]
pub struct PeerAuth {
    pub secret: String,
}

/// Headers that sign a request to the internal listener at `to` (its
/// advertised address): HMAC-SHA256 over timestamp, a fresh nonce, the
/// destination, the path and the body. The receiver checks all of them and
/// refuses a nonce it has seen, so a captured request cannot be replayed,
/// against this node or any other.
pub fn signed_headers(secret: &[u8], to: &str, path: &str, body: &[u8]) -> [(&'static str, String); 4] {
    let ts = now_ms().to_string();
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let sig = sign(secret, &format!("{ts}\n{nonce}\n{to}"), path, body);
    [("x-cytra-ts", ts), ("x-cytra-nonce", nonce), ("x-cytra-to", to.to_string()), ("x-cytra-sig", sig)]
}

/// HMAC-SHA256 over `ts \n path \n body`, hex encoded.
pub fn sign(secret: &[u8], ts: &str, path: &str, body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("hmac key");
    mac.update(ts.as_bytes());
    mac.update(b"\n");
    mac.update(path.as_bytes());
    mac.update(b"\n");
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

type HmacSha256 = Hmac<Sha256>;

impl Node {
    /// Run the storage self-test, join the fleet (peer secret + lease), and
    /// start the background loops. `cfg.advertise` must already be set.
    pub async fn start(cfg: NodeConfig, bucket: Bucket, engine: Arc<Engine>) -> Result<Arc<Node>> {
        let node = Node::join(cfg, bucket, engine).await?;
        node.finish_start().await;
        Ok(node)
    }

    /// The first half of [`Node::start`]: the storage self-test, the peer
    /// secret, and a lease that says `starting`, renewed from here on. The
    /// node can answer peers now (refusing queue batches); call
    /// [`Node::finish_start`] to load the deployment and serve.
    pub async fn join(cfg: NodeConfig, bucket: Bucket, engine: Arc<Engine>) -> Result<Arc<Node>> {
        if cfg.advertise.is_empty() {
            bail!("advertise address is not set");
        }
        std::fs::create_dir_all(cfg.data_dir.join("cells"))?;
        // Before the lease, which names its disk.
        let follower = crate::follower::FollowerStore::new(cfg.data_dir.join("follower"))?;
        bucket
            .self_test()
            .await
            .context("bucket storage test failed (conditional writes and ranged reads are required)")?;

        // The first node creates the fleet's peer secret.
        let secret_hex = hex::encode(rand::random::<[u8; 32]>());
        let _ = bucket
            .create_json("fleet/peer-auth.json", &PeerAuth { secret: secret_hex })
            .await?;
        let (auth, _) = bucket
            .get_json::<PeerAuth>("fleet/peer-auth.json")
            .await?
            .ok_or_else(|| anyhow!("fleet/peer-auth.json vanished"))?;

        let session = uuid::Uuid::new_v4().simple().to_string();
        let etag = claim_lease(&bucket, &cfg).await?;
        let sent_at = std::time::Instant::now();
        let started_ms = now_ms();
        let lease = NodeLease {
            node: cfg.node_id.clone(),
            session: session.clone(),
            advertise: cfg.advertise.clone(),
            expires_ms: started_ms + cfg.ttl.as_millis() as i64,
            started_ms,
            resident_cells: 0,
            capacity: cfg.max_resident,
            starting: true,
            disk: Some(follower.disk().to_string()),
        };
        // The new session replaces the previous one conditionally: if the
        // previous process is somehow still renewing, one of the two loses
        // the race and fences. Cells the previous session owned are then
        // taken over (their records name the old session).
        let key = lease_key(&cfg.node_id);
        let etag = match etag {
            Some(old) => bucket.update_json(&key, &old, &lease).await?,
            None => bucket.create_json(&key, &lease).await?,
        };
        let Cas::Applied(etag) = etag else {
            bail!("node id {} was claimed by another session while this one started", cfg.node_id)
        };
        let (shutdown_tx, _) = watch::channel(false);
        let (app_http, app_http_stream) = crate::egress::app_clients(cfg.deny_private_egress)?;
        let node = Arc::new(Node {
            session,
            app_http,
            app_http_stream,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .build()?,
            http_stream: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .read_timeout(Duration::from_secs(90))
                .build()?,
            engine,
            asset_cache: crate::assets::AssetCache::new(cfg.asset_cache_bytes),
            ws: Default::default(),
            follower,
            spec_trace: cfg.trace_dir.as_deref().map(crate::spectrace::sink),
            peers: RwLock::new(Vec::new()),
            seen_nonces: Mutex::new((HashMap::new(), 0)),
            app: RwLock::new(None),
            cells: Mutex::new(HashMap::new()),
            owner_hints: Mutex::new(HashMap::new()),
            group_commit: GroupCommitStats::default(),
            deliveries: Default::default(),
            delivery_turn: AtomicU64::new(0),
            delivery_backoff: Mutex::new(HashMap::new()),
            starting_peers: RwLock::new(HashSet::new()),
            http_deliver: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(2))
                .tcp_keepalive(Duration::from_secs(10))
                .build()?,
            serving: AtomicBool::new(false),
            lease_now: tokio::sync::Notify::new(),
            next_gen: AtomicU64::new(1),
            fenced: AtomicBool::new(false),
            lease_expires: AtomicI64::new(lease.expires_ms),
            lease_deadline: Mutex::new(sent_at + cfg.ttl),
            lease_etag: tokio::sync::Mutex::new(etag),
            peer_secret: hex::decode(auth.secret)?,
            shutdown_tx,
            started_ms,
            rt: tokio::runtime::Handle::current(),
            bucket,
            cfg,
        });
        // Renew the lease before anything slow (compiling the deployment).
        tokio::spawn(node.clone().lease_loop());
        tokio::spawn(node.clone().lease_watchdog());
        Ok(node)
    }

    /// The second half of [`Node::start`]: load the deployment (compiling
    /// it can take seconds), then say so in the lease and start the tick.
    pub async fn finish_start(self: &Arc<Self>) {
        let node = self;
        // A node that finds no deployment (none published yet, or the
        // bucket failed) serves anyway, so a fleet can start before its
        // first deploy; the tick keeps polling. Until one loads, peers'
        // batches are refused (no deployment) and cells it is asked to run
        // answer "no deployment loaded".
        if let Err(e) = node.poll_deployment().await {
            tracing::warn!("no deployment loaded yet: {e:#}");
        }
        // From the next lease renewal, peers may hand this node batches.
        node.serving.store(true, Ordering::SeqCst);
        node.lease_now.notify_one();
        tokio::spawn(node.clone().tick_loop());
        tracing::info!(node = %node.cfg.node_id, session = %node.session, advertise = %node.cfg.advertise, "node started");
    }

    pub fn app(&self) -> Option<Arc<LoadedApp>> {
        self.app.read().unwrap().clone()
    }

    /// `start` has loaded the deployment (or found none).
    pub fn is_serving(&self) -> bool {
        self.serving.load(Ordering::SeqCst)
    }

    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::SeqCst)
    }

    fn shutdown_rx(&self) -> watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    /// New work is accepted only while the node may answer.
    pub(crate) fn check_live(&self) -> Result<()> {
        self.may_answer()
    }

    /// Whether this node may still let an answer or other output leave: it
    /// is not fenced (a graceful shutdown fences first) and its lease is
    /// unexpired.
    pub(crate) fn may_answer(&self) -> Result<()> {
        if self.is_fenced() {
            bail!("node is fenced");
        }
        if self.lease_left().is_zero() {
            self.fence("node_lease_watchdog_fence");
            bail!("node lease expired");
        }
        Ok(())
    }

    /// The time left on this node's lease: the earlier of the wall-clock and
    /// the monotonic deadline; zero once either passed.
    pub(crate) fn lease_left(&self) -> Duration {
        let wall = Duration::from_millis((self.lease_expires.load(Ordering::SeqCst) - now_ms()).max(0) as u64);
        let mono = self.lease_deadline.lock().unwrap().saturating_duration_since(std::time::Instant::now());
        wall.min(mono)
    }

    /// Stop every cell without releasing it and refuse all work. Peers see
    /// the lease as dead or replaced and take the cells over.
    pub fn fence(&self, cause: &str) {
        if self.fenced.swap(true, Ordering::SeqCst) {
            return;
        }
        eprintln!("SELF-FENCE: {cause} (node {})", self.cfg.node_id);
        // Client connections this node holds close; their actors are not
        // told (this node can no longer dispatch). Owners learn it when a
        // send to this node fails.
        self.ws.close_all(1012, "node stopped");
        let handles: Vec<_> = self.cells.lock().unwrap().drain().map(|(_, h)| h).collect();
        for h in handles {
            let _ = h.tx.try_send(CellMsg::Stop { release: false });
        }
        let _ = self.shutdown_tx.send(true);
        if self.cfg.exit_on_fence {
            std::process::exit(3);
        }
    }

    /// Graceful shutdown: close client WebSockets, stop serving, release
    /// every cell, and release the lease so peers can take over immediately.
    /// Events still running fail ("node is fenced"); they are not answered.
    pub async fn shutdown(self: &Arc<Self>) {
        if self.is_fenced() {
            return;
        }
        // Client WebSockets first, while the node can still dispatch: their
        // actors get the close events.
        self.ws_shutdown().await;
        // Then stop serving at once: no new work, and no answer leaves from
        // here on (an event still running fails with "node is fenced").
        // local() checks the fence under the cells lock, so no cell is
        // spawned after this; the lease loop, the watchdog and the tick loop
        // stop.
        if self.fenced.swap(true, Ordering::SeqCst) {
            return;
        }
        let _ = self.shutdown_tx.send(true);
        // Stop every cell, releasing it, within a deadline: a cell that does
        // not stop in time keeps its record, and the lease is left to lapse.
        let deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN;
        let mut all_stopped = true;
        loop {
            let handles: Vec<_> = self.cells.lock().unwrap().drain().map(|(_, h)| h).collect();
            if handles.is_empty() {
                break;
            }
            for h in handles {
                let stop = async {
                    let (tx, rx) = oneshot::channel();
                    h.tx.send(CellMsg::StopAndAck { reply: tx }).await.ok()?;
                    rx.await.ok()
                };
                let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                if !matches!(tokio::time::timeout(left.min(Duration::from_secs(10)), stop).await, Ok(Some(()))) {
                    all_stopped = false;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                all_stopped = false;
                break;
            }
        }
        let clean = all_stopped && self.cells.lock().unwrap().is_empty() && !self.lease_left().is_zero();
        if !clean {
            tracing::warn!(node = %self.cfg.node_id, "not every cell stopped in time (or the lease ran out); leaving the lease to lapse");
            tracing::info!(node = %self.cfg.node_id, "node stopped");
            return;
        }
        // Release the lease by replacing the record this session holds with
        // an expired one: conditional on its ETag, so a new session that has
        // already claimed the node id keeps its record (an unconditional
        // delete would remove it, and peers would take its cells while it
        // still serves them). The lease loop has stopped, and a renewal it
        // had in flight held this lock, so no renewal follows the release.
        let etag = self.lease_etag.lock().await;
        let tombstone = NodeLease {
            node: self.cfg.node_id.clone(),
            session: self.session.clone(),
            advertise: self.cfg.advertise.clone(),
            expires_ms: 0,
            started_ms: self.started_ms,
            resident_cells: 0,
            capacity: self.cfg.max_resident,
            starting: false,
            disk: Some(self.follower.disk().to_string()),
        };
        let (bucket, key) = (self.bucket.for_leases(), lease_key(&self.cfg.node_id));
        match tokio::time::timeout(Duration::from_secs(2), bucket.update_json(&key, &etag, &tombstone)).await {
            Ok(Ok(Cas::Applied(_))) => {}
            Ok(Ok(Cas::Conflict)) => tracing::info!(node = %self.cfg.node_id, "the lease record changed hands; not releasing it"),
            Ok(Err(e)) => tracing::warn!(node = %self.cfg.node_id, "releasing the lease: {e:#}"),
            Err(_) => tracing::warn!(node = %self.cfg.node_id, "releasing the lease timed out; it expires on its own"),
        }
        tracing::info!(node = %self.cfg.node_id, "node stopped");
    }

    pub fn resident(&self) -> Vec<Scope> {
        self.cells.lock().unwrap().keys().cloned().collect()
    }

    pub(crate) fn remove_cell(&self, scope: &Scope, gen: u64) {
        let mut cells = self.cells.lock().unwrap();
        if cells.get(scope).map(|h| h.gen) == Some(gen) {
            cells.remove(scope);
        }
    }

    // -----------------------------------------------------------------------
    // Routing
    // -----------------------------------------------------------------------

    /// Deliver `event` to the cell `scope`, wherever it lives in the fleet.
    /// A streamed HTTP reply is collected (up to [`body::MAX_BUFFERED`]).
    pub async fn dispatch(self: &Arc<Self>, scope: Scope, event: Event, chain: Vec<String>) -> Result<Reply> {
        match self.dispatch_stream(scope, event, chain, None).await? {
            (Reply::Http { mut resp }, Some(b)) => {
                resp.body = b.collect(body::MAX_BUFFERED).await?;
                Ok(Reply::Http { resp })
            }
            (r, _) => Ok(r),
        }
    }

    /// Deliver `event` with an optional streamed request body; an HTTP
    /// reply may come back with a streamed body.
    pub async fn dispatch_stream(
        self: &Arc<Self>,
        scope: Scope,
        event: Event,
        chain: Vec<String>,
        body: Option<SharedBody>,
    ) -> Result<(Reply, Option<BodyStream>)> {
        let key = scope.key();
        if let cytra_logic::reentry::Admit::Refuse(why) = cytra_logic::reentry::admit(&chain, &key) {
            bail!("{why}");
        }
        // Long enough to outlive a dead owner's lease, after which we take over.
        let deadline = tokio::time::Instant::now() + self.cfg.ttl + Duration::from_secs(5);
        let mut attempt = 0u32;
        loop {
            self.check_live()?;
            if attempt > 0 {
                if tokio::time::Instant::now() > deadline {
                    bail!("could not reach the owner of {}", scope.display());
                }
                tokio::time::sleep(Duration::from_millis((25 * attempt as u64).min(500))).await;
            }
            attempt += 1;
            if body.as_ref().is_some_and(|b| b.is_taken()) {
                bail!(
                    "the owner of {} changed while a streamed request body was in flight; not retried",
                    scope.display()
                );
            }
            // A cell owned elsewhere goes to where it was last served.
            if attempt == 1 && body.is_none() {
                if let Some(addr) = self.owner_hint(&scope) {
                    match self.forward(&addr, &scope, &event, &chain, None, true).await {
                        Ok((PeerOutcome::Done { reply }, s)) => return Ok((reply, s)),
                        Ok((PeerOutcome::Failed { message }, _)) => bail!("{message}"),
                        Ok((PeerOutcome::NotOwner, _)) | Err(ForwardError::BeforeSend(_)) => {
                            self.forget_owner_hint(&scope, &addr);
                        }
                        // The owner may have run the handler; never replay it.
                        Err(ForwardError::AfterSend(e)) => {
                            self.forget_owner_hint(&scope, &addr);
                            bail!("lost the connection to the owner of {}: {e:#}", scope.display())
                        }
                    }
                }
            }
            // A cell nobody owns is activated where placement puts it.
            if attempt == 1 && !chain.contains(&key) {
                if let Some(addr) = self.placement_target(&scope).await {
                    match self.forward(&addr, &scope, &event, &chain, body.clone(), false).await {
                        Ok((PeerOutcome::Done { reply }, s)) => {
                            self.set_owner_hint(&scope, &addr);
                            return Ok((reply, s));
                        }
                        Ok((PeerOutcome::Failed { message }, _)) => bail!("{message}"),
                        Ok((PeerOutcome::NotOwner, _)) | Err(ForwardError::BeforeSend(_)) => {
                            // The refused forward may have consumed the body.
                            if body.as_ref().is_some_and(|b| b.is_taken()) {
                                bail!(
                                    "the owner of {} changed while a streamed request body was in flight; not retried",
                                    scope.display()
                                );
                            }
                        }
                        Err(ForwardError::AfterSend(e)) => {
                            bail!("lost the connection to the placement target of {}: {e:#}", scope.display())
                        }
                    }
                }
            }
            match self.local(&scope, event.clone(), chain.clone(), body.clone(), false).await {
                CellOutcome::Done(r, s) => return Ok((r, s)),
                CellOutcome::Failed(m) => bail!("{m}"),
                // Not asked for here (the local path may activate).
                CellOutcome::Retry | CellOutcome::NotActive => continue,
                CellOutcome::Remote { addr } => match self.forward(&addr, &scope, &event, &chain, body.clone(), false).await {
                    Ok((PeerOutcome::Done { reply }, s)) => {
                        self.set_owner_hint(&scope, &addr);
                        return Ok((reply, s));
                    }
                    Ok((PeerOutcome::Failed { message }, _)) => bail!("{message}"),
                    Ok((PeerOutcome::NotOwner, _)) => continue,
                    Err(ForwardError::BeforeSend(e)) => {
                        tracing::debug!("owner {addr} unreachable: {e:#}");
                        continue;
                    }
                    // The owner may have run the handler; never replay it.
                    Err(ForwardError::AfterSend(e)) => {
                        bail!("lost the connection to the owner of {}: {e:#}", scope.display())
                    }
                },
            }
        }
    }

    /// Dispatch `scope`'s alarm in the background, without waiting for the
    /// next `wake/` scan. The cell re-checks the deadline, so an extra kick
    /// is harmless.
    pub fn kick(self: &Arc<Self>, scope: Scope) {
        let node = self.clone();
        self.rt.spawn(async move {
            match node.dispatch(scope.clone(), Event::Alarm, vec![]).await {
                Ok(Reply::Error { message }) => tracing::warn!(scope = %scope.display(), "alarm failed: {message}"),
                Err(e) if !node.is_fenced() => tracing::warn!(scope = %scope.display(), "alarm dispatch failed: {e:#}"),
                _ => {}
            }
        });
    }

    /// Deliver to the local cell task for `scope`, starting it if needed.
    /// Deliver `event` to this node's task for `scope`, starting one unless
    /// `active_only` (then a cell not active here is `NotActive`).
    async fn local(
        self: &Arc<Self>,
        scope: &Scope,
        event: Event,
        chain: Vec<String>,
        body: Option<SharedBody>,
        active_only: bool,
    ) -> CellOutcome {
        let handle = {
            let mut cells = self.cells.lock().unwrap();
            if self.is_fenced() {
                return CellOutcome::Failed("node is fenced".into());
            }
            if active_only {
                match cells.get(scope) {
                    Some(h) => h.clone(),
                    None => return CellOutcome::NotActive,
                }
            } else {
                cells
                    .entry(scope.clone())
                    .or_insert_with(|| {
                        let gen = self.next_gen.fetch_add(1, Ordering::Relaxed);
                        cell::spawn(self.clone(), scope.clone(), gen)
                    })
                    .clone()
            }
        };
        handle.last_used.store(now_ms(), Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        // A call from inside this cell's own call chain re-enters it: it
        // runs inside the waiting event (cytra_logic::reentry), not behind it.
        let reentrant = chain.contains(&scope.key());
        if reentrant && !matches!(scope, Scope::Actor { .. }) {
            // Only actor events serve calls from inside their own chain; a
            // workflow, queue, KV or D1 cell would wait on itself forever.
            return CellOutcome::Failed(format!(
                "{} is already handling this call chain and cannot be called back into",
                scope.display()
            ));
        }
        let queue = if reentrant { &handle.reentry } else { &handle.tx };
        if queue.send(CellMsg::Event { event, chain, body, reply: tx }).await.is_err() {
            return CellOutcome::Retry;
        }
        let out = rx.await.unwrap_or(CellOutcome::Retry);
        // An answer from this node's cell leaves only while the node may
        // still serve: events queued or running when it fenced (or when its
        // lease ran out) are not answered, whatever they computed.
        match (&out, self.may_answer()) {
            (CellOutcome::Done(..), Err(e)) => CellOutcome::Failed(format!("{}: {e}", scope.display())),
            _ => out,
        }
    }

    /// Serve a dispatch from a peer: only this node's own cells, no forwarding.
    pub async fn handle_peer(self: &Arc<Self>, d: PeerDispatch, body: Option<SharedBody>) -> (PeerOutcome, Option<BodyStream>) {
        if let Err(e) = self.check_live() {
            return (PeerOutcome::Failed { message: e.to_string() }, None);
        }
        // A hinted dispatch never activates a cell here: that would undo a
        // shed, rebalance or release, or repopulate a draining node. The
        // check is made under the cells lock on every attempt, so a cell that
        // leaves the map while a hinted event waits (and is answered Retry)
        // is not started again by the next attempt.
        for _ in 0..5 {
            if body.as_ref().is_some_and(|b| b.is_taken()) {
                break;
            }
            match self.local(&d.scope, d.event.clone(), d.chain.clone(), body.clone(), d.active_only).await {
                CellOutcome::Done(reply, s) => return (PeerOutcome::Done { reply }, s),
                CellOutcome::Failed(message) => return (PeerOutcome::Failed { message }, None),
                CellOutcome::Remote { .. } | CellOutcome::NotActive => return (PeerOutcome::NotOwner, None),
                CellOutcome::Retry => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
        (PeerOutcome::NotOwner, None)
    }

    /// Send an event to its owner over signed peer HTTP. The request and
    /// response are framed (`u32 length | JSON head | body`), so streamed
    /// bodies cross nodes without being buffered. The HMAC covers the head;
    /// a streamed body is not covered (keep the internal listener private).
    async fn forward(
        &self,
        addr: &str,
        scope: &Scope,
        event: &Event,
        chain: &[String],
        body: Option<SharedBody>,
        active_only: bool,
    ) -> Result<(PeerOutcome, Option<BodyStream>), ForwardError> {
        let head = serde_json::to_vec(&PeerDispatch {
            scope: scope.clone(),
            event: event.clone(),
            chain: chain.to_vec(),
            stream: body.is_some(),
            active_only,
        })
        .map_err(|e| ForwardError::BeforeSend(e.into()))?;
        let signed = self.signed(addr, "/peer/dispatch", &head);
        let framed = body::frame(head, body.map(|b| b.lazy()));
        let mut rb = self.http_stream.post(format!("http://{addr}/peer/dispatch"));
        for (k, v) in signed {
            rb = rb.header(k, v);
        }
        let resp = rb
            .header("content-type", "application/octet-stream")
            .body(reqwest::Body::wrap_stream(framed))
            .send()
            .await
            .map_err(|e| {
                if e.is_connect() {
                    ForwardError::BeforeSend(e.into())
                } else {
                    ForwardError::AfterSend(e.into())
                }
            })?;
        if resp.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            // The peer refused before running anything (fenced/starting).
            return Ok((PeerOutcome::NotOwner, None));
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(ForwardError::AfterSend(anyhow!("peer answered {status}: {text}")));
        }
        let stream = BodyStream::new(resp.bytes_stream().map(|r| r.map_err(body::io_err)));
        let (json, rest) = body::read_frame(stream, MAX_FRAME_HEAD)
            .await
            .map_err(|e| ForwardError::AfterSend(e.into()))?;
        let head: PeerReplyHead = serde_json::from_slice(&json).map_err(|e| ForwardError::AfterSend(e.into()))?;
        Ok((head.outcome, head.stream.then_some(rest)))
    }

    pub fn sign(&self, ts: &str, path: &str, body: &[u8]) -> String {
        sign(&self.peer_secret, ts, path, body)
    }

    /// A signed JSON request to a peer's internal listener.
    pub async fn peer_call<Q: Serialize, R: serde::de::DeserializeOwned>(&self, addr: &str, path: &str, req: &Q) -> Result<R> {
        let body = serde_json::to_vec(req)?;
        let mut rb = self.http.post(format!("http://{addr}{path}"));
        for (k, v) in self.signed(addr, path, &body) {
            rb = rb.header(k, v);
        }
        let resp = rb
            .header("content-type", "application/json")
            .timeout(Duration::from_secs(10))
            .body(body)
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status();
            bail!("{path} answered {status}: {}", resp.text().await.unwrap_or_default());
        }
        Ok(resp.json().await?)
    }

    /// Report a protocol step to the spec trace, if tracing.
    pub fn trace(&self, scope: &Scope, step: cytra_logic::trace::Step) {
        if let Some(t) = &self.spec_trace {
            t.write(&scope.key(), &step);
        }
    }


    /// The signing headers for a request to the peer at `to`.
    pub fn signed(&self, to: &str, path: &str, body: &[u8]) -> [(&'static str, String); 4] {
        signed_headers(&self.peer_secret, to, path, body)
    }

    /// Verify a signed request (see [`signed_headers`]): the HMAC, a 60 s
    /// clock window, this node as the destination, and a nonce not seen
    /// within the window.
    pub fn verify_headers(&self, headers: &axum::http::HeaderMap, path: &str, body: &[u8]) -> bool {
        let h = |n: &str| headers.get(n).and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
        let (ts, nonce, to, sig) = (h("x-cytra-ts"), h("x-cytra-nonce"), h("x-cytra-to"), h("x-cytra-sig"));
        let Ok(t) = ts.parse::<i64>() else { return false };
        let now = now_ms();
        if (now - t).abs() > 60_000 || nonce.is_empty() || to != self.cfg.advertise {
            return false;
        }
        let Ok(sig) = hex::decode(sig) else { return false };
        let mut mac = HmacSha256::new_from_slice(&self.peer_secret).expect("hmac key");
        mac.update(format!("{ts}\n{nonce}\n{to}").as_bytes());
        mac.update(b"\n");
        mac.update(path.as_bytes());
        mac.update(b"\n");
        mac.update(body);
        if mac.verify_slice(&sig).is_err() {
            return false;
        }
        let mut guard = self.seen_nonces.lock().unwrap();
        let (seen, pruned) = &mut *guard;
        // Prune at most once a second: a full scan on every request would
        // cost time proportional to two minutes of peer traffic each.
        if now - *pruned >= 1_000 {
            seen.retain(|_, at| now - *at <= 120_000);
            *pruned = now;
        }
        seen.insert(nonce, now).is_none()
    }

    // -----------------------------------------------------------------------
    // Placement (cytra_logic::placement)
    // -----------------------------------------------------------------------

    async fn refresh_peers(&self) -> Result<()> {
        let mut peers = Vec::new();
        let mut starting = HashSet::new();
        for (k, _) in self.bucket.list("nodes/").await? {
            // The clock before the read, as in `Replica::owner_live`.
            let asked = now_ms();
            let Some((l, _)) = self.bucket.get_json::<NodeLease>(&k).await? else { continue };
            if l.expires_ms <= asked {
                continue;
            }
            if l.starting {
                starting.insert(l.node.clone());
            }
            let resident = if l.node == self.cfg.node_id {
                self.cells.lock().unwrap().len()
            } else {
                l.resident_cells
            };
            peers.push((
                cytra_logic::placement::NodeLoad {
                    node: l.node.clone(),
                    resident: resident as u32,
                    capacity: l.capacity as u32,
                },
                l.advertise,
            ));
        }
        *self.peers.write().unwrap() = peers;
        *self.starting_peers.write().unwrap() = starting;
        Ok(())
    }

    /// Where to run the next queue batch: the live node with the fewest
    /// batches this node has handed out and not seen finish, ties rotated.
    /// Peers still starting, and peers backed off after a failed hand-over,
    /// are skipped. `None` for the address means this node.
    pub fn delivery_target(&self) -> (String, Option<String>) {
        let me = self.cfg.node_id.clone();
        let now = now_ms();
        let starting = self.starting_peers.read().unwrap().clone();
        let backoff = {
            let mut b = self.delivery_backoff.lock().unwrap();
            b.retain(|_, until| *until > now);
            b.clone()
        };
        let mut live: Vec<(String, String)> = self
            .peers
            .read()
            .unwrap()
            .iter()
            .filter(|(l, _)| l.node == me || (!starting.contains(&l.node) && !backoff.contains_key(&l.node)))
            .map(|(l, a)| (l.node.clone(), a.clone()))
            .collect();
        if !live.iter().any(|(n, _)| *n == me) {
            live.push((me.clone(), String::new()));
        }
        live.sort();
        let turn = self.delivery_turn.fetch_add(1, Ordering::Relaxed) as usize;
        let running = self.deliveries.lock().unwrap();
        let load = |n: &str| running.get(n).copied().unwrap_or(0);
        let least = live.iter().map(|(n, _)| load(n)).min().unwrap_or(0);
        let ties: Vec<&(String, String)> = live.iter().filter(|(n, _)| load(n) == least).collect();
        let (node, addr) = ties[turn % ties.len()].clone();
        let addr = (node != me).then_some(addr);
        (node, addr)
    }

    /// Hand `peer` no batches for `for_ms` (after it refused or failed one).
    pub fn back_off_delivery(&self, peer: &str, for_ms: i64) {
        self.delivery_backoff.lock().unwrap().insert(peer.to_string(), now_ms() + for_ms);
    }

    /// Count a batch running on `target` until the guard drops.
    pub fn delivery_started(&self, target: &str) -> DeliveryGuard {
        *self.deliveries.lock().unwrap().entry(target.to_string()).or_insert(0) += 1;
        DeliveryGuard { map: self.deliveries.clone(), node: target.to_string() }
    }

    /// Queue batches this node handed out and has not seen finish, per node.
    pub fn deliveries_running(&self) -> HashMap<String, usize> {
        self.deliveries.lock().unwrap().clone()
    }

    /// A live peer's internal address, from the view refreshed every tick
    /// (no bucket request: peer calls must work while the bucket does not).
    pub fn peer_addr(&self, node: &str) -> Option<String> {
        self.peers.read().unwrap().iter().find(|(l, _)| l.node == node).map(|(_, a)| a.clone())
    }

    /// Where an unowned cell should activate, when that is another node.
    /// The peer that last served `scope`, unless the cell is resident here.
    fn owner_hint(&self, scope: &Scope) -> Option<String> {
        if self.cells.lock().unwrap().contains_key(scope) {
            return None;
        }
        self.owner_hints.lock().unwrap().get(scope).cloned()
    }

    fn set_owner_hint(&self, scope: &Scope, addr: &str) {
        let mut h = self.owner_hints.lock().unwrap();
        if h.len() >= MAX_OWNER_HINTS && !h.contains_key(scope) {
            h.clear();
        }
        h.insert(scope.clone(), addr.to_string());
    }

    fn forget_owner_hint(&self, scope: &Scope, addr: &str) {
        let mut h = self.owner_hints.lock().unwrap();
        if h.get(scope).is_some_and(|a| a == addr) {
            h.remove(scope);
        }
    }

    async fn placement_target(&self, scope: &Scope) -> Option<String> {
        if self.cells.lock().unwrap().contains_key(scope) {
            return None;
        }
        // A peer still starting cannot run a cell yet.
        let starting = self.starting_peers.read().unwrap().clone();
        let peers: Vec<_> = self.peers.read().unwrap().iter().filter(|(l, _)| !starting.contains(&l.node)).cloned().collect();
        if peers.len() < 2 {
            return None;
        }
        // Only a cell nobody owns is placed; an owned one goes to its owner.
        match self.bucket.get_json::<crate::types::OwnRecord>(&format!("cells/{}/own.json", scope.key())).await {
            Ok(Some((rec, _))) if !rec.released() => return None,
            Ok(_) => {}
            Err(_) => return None,
        }
        let loads: Vec<_> = peers.iter().map(|(l, _)| l.clone()).collect();
        let target = cytra_logic::placement::place(&scope.key(), &loads)?;
        if target.node == self.cfg.node_id {
            return None;
        }
        peers.into_iter().find(|(l, _)| l.node == target.node).map(|(_, a)| a)
    }

    fn residents(&self) -> Vec<cytra_logic::placement::Resident<Scope>> {
        let now = now_ms();
        self.cells
            .lock()
            .unwrap()
            .iter()
            .map(|(scope, h)| cytra_logic::placement::Resident {
                key: scope.clone(),
                idle_ms: (now - h.last_used.load(Ordering::Relaxed)).max(0) as u64,
                memory: h.memory.load(Ordering::Relaxed),
                // Outbound WebSockets pin an actor to this node.
                busy: self.ws.has_clients(scope),
            })
            .collect()
    }

    fn stop_cells(&self, scopes: &[Scope], why: &str) {
        let cells = self.cells.lock().unwrap();
        for s in scopes {
            if let Some(h) = cells.get(s) {
                tracing::debug!(scope = %s.display(), "{why}");
                let _ = h.tx.try_send(CellMsg::Stop { release: true });
            }
        }
    }

    /// Release least recently used cells above the resident or memory limit.
    fn shed(&self) {
        if self.cfg.max_resident == 0 && self.cfg.max_memory == 0 {
            return;
        }
        let victims = cytra_logic::placement::shed(&self.residents(), self.cfg.max_resident, self.cfg.max_memory);
        self.stop_cells(&victims, "shedding under pressure");
    }

    /// Hand idle cells whose placement target is another node back to the
    /// fleet when this node holds more than its share.
    fn rebalance(&self) {
        // A peer still starting cannot run a cell yet: hand it none.
        let starting = self.starting_peers.read().unwrap().clone();
        let loads: Vec<_> =
            self.peers.read().unwrap().iter().filter(|(l, _)| !starting.contains(&l.node)).map(|(l, _)| l.clone()).collect();
        let cells: Vec<cytra_logic::placement::Resident<String>> = self
            .residents()
            .into_iter()
            .map(|r| cytra_logic::placement::Resident {
                key: r.key.key(),
                idle_ms: r.idle_ms,
                memory: r.memory,
                busy: r.busy,
            })
            .collect();
        let min_idle = (self.cfg.tick.as_millis() as u64 * 5).max(1_000);
        let keys = cytra_logic::placement::rebalance(&self.cfg.node_id, &loads, &cells, 0.25, min_idle, 8);
        let scopes: Vec<Scope> = keys.iter().filter_map(|k| Scope::from_key(k)).collect();
        self.stop_cells(&scopes, "rebalancing");
    }

    // -----------------------------------------------------------------------
    // Background loops
    // -----------------------------------------------------------------------

    async fn lease_loop(self: Arc<Self>) {
        let mut shutdown = self.shutdown_rx();
        // Renewals start every third of the TTL, counted from the start of
        // the previous one, not from its end: a renewal's lease runs from
        // when it started, so pausing a full period after a slow write would
        // spend the lease's margin on the wait. A renewal slower than the
        // period is abandoned at the period (so three attempts fit in a
        // lease), and the next one starts at once.
        let period = self.cfg.ttl / 3;
        let mut ticks = tokio::time::interval(period);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await; // the first tick is immediate; start() wrote the lease
        // Expiries this session sent: a renewal whose answer was lost may
        // have been applied, and the record then holds one of these.
        let mut sent: std::collections::VecDeque<(i64, std::time::Instant)> = Default::default();
        loop {
            tokio::select! {
                _ = ticks.tick() => {}
                _ = self.lease_now.notified() => {}
                _ = shutdown.changed() => return,
            }
            if self.is_fenced() {
                return;
            }
            let sent_at = std::time::Instant::now();
            let expires = now_ms() + self.cfg.ttl.as_millis() as i64;
            let lease = NodeLease {
                node: self.cfg.node_id.clone(),
                session: self.session.clone(),
                advertise: self.cfg.advertise.clone(),
                expires_ms: expires,
                started_ms: self.started_ms,
                resident_cells: self.cells.lock().unwrap().len(),
                capacity: self.cfg.max_resident,
                starting: !self.is_serving(),
                disk: Some(self.follower.disk().to_string()),
            };
            let mut etag = self.lease_etag.lock().await;
            // A renewal must land while the lease it extends is still valid:
            // once that lease expires, peers may take the node's cells over
            // (a guard band later), and a renewal accepted after that would
            // let the node go on serving cells it no longer owns. So a
            // renewal gets at most the time left on the current lease.
            let left = self.lease_left();
            if left.is_zero() {
                drop(etag);
                self.fence("node_lease_watchdog_fence");
                return;
            }
            sent.push_back((expires, sent_at));
            if sent.len() > 16 {
                sent.pop_front();
            }
            let t0 = std::time::Instant::now();
            let (bucket, key) = (self.bucket.for_leases(), lease_key(&self.cfg.node_id));
            let res = match tokio::time::timeout(left.min(period), bucket.update_json(&key, &etag, &lease)).await {
                Ok(res) => res,
                Err(_) => Err(anyhow!("no answer within {} ms", t0.elapsed().as_millis())),
            };
            tracing::debug!(node = %self.cfg.node_id, ms = t0.elapsed().as_millis() as u64, ok = res.is_ok(), "node_lease_write");
            match res {
                Ok(Cas::Applied(_)) if self.lease_left().is_zero() => {
                    // Applied after the lease it extends expired (a clock
                    // stepped under the timeout): peers may have moved on.
                    drop(etag);
                    self.fence("node_lease_watchdog_fence");
                    return;
                }
                Ok(Cas::Applied(new)) => {
                    *etag = new;
                    self.lease_expires.store(expires, Ordering::SeqCst);
                    *self.lease_deadline.lock().unwrap() = sent_at + self.cfg.ttl;
                }
                Ok(Cas::Conflict) => {
                    // The record changed under us. If it holds a renewal of
                    // this session whose answer was lost, adopt it. Anything
                    // else means another session took the node id: fence.
                    let left = self.lease_left();
                    let read = tokio::time::timeout(left.min(period), bucket.get_json::<NodeLease>(&key)).await;
                    match read {
                        Ok(Ok(Some((l, tag)))) if l.session == self.session && sent.iter().any(|(e, _)| *e == l.expires_ms) => {
                            *etag = tag;
                            // The renewal was applied before this read, and
                            // the read finished while our lease was still
                            // valid, so it extended a valid lease: adopt its
                            // expiry on both clocks, and renew again at once.
                            if !self.lease_left().is_zero() {
                                let at = sent.iter().find(|(e, _)| *e == l.expires_ms).map(|(_, at)| *at).expect("found above");
                                self.lease_expires.store(l.expires_ms, Ordering::SeqCst);
                                *self.lease_deadline.lock().unwrap() = at + self.cfg.ttl;
                            }
                            tracing::info!(node = %self.cfg.node_id, "a lease renewal was applied but its answer was lost; adopted it");
                            ticks.reset_immediately();
                        }
                        Ok(Ok(_)) => {
                            drop(etag);
                            self.fence("node_lease_record_mismatch_fence");
                            return;
                        }
                        // No answer: try again on the next tick (the watchdog
                        // fences at the expiry if none comes).
                        _ => tracing::warn!(node = %self.cfg.node_id, "lease record unreadable after a conflict"),
                    }
                }
                Err(e) => tracing::warn!("lease renewal failed: {e:#}"),
            }
        }
    }

    /// Fence when the lease expires unrenewed, whether or not a request
    /// arrives to notice it: a node that keeps cells resident past its lease
    /// could serve them after a peer took them over. The sleep is capped so
    /// that a clock step or a suspend is noticed within a quarter second.
    async fn lease_watchdog(self: Arc<Self>) {
        let mut shutdown = self.shutdown_rx();
        loop {
            if self.is_fenced() {
                return;
            }
            let left = self.lease_left();
            if left.is_zero() {
                self.fence("node_lease_watchdog_fence");
                return;
            }
            tokio::select! {
                _ = tokio::time::sleep(left.min(Duration::from_millis(250))) => {}
                _ = shutdown.changed() => return,
            }
        }
    }

    async fn tick_loop(self: Arc<Self>) {
        let mut shutdown = self.shutdown_rx();
        let mut cron_from = now_ms();
        let mut last_claim_gc = 0i64;
        let mut alarms_in_flight: Arc<Mutex<HashSet<String>>> = Default::default();
        loop {
            tokio::select! {
                _ = tokio::time::sleep(self.cfg.tick) => {}
                _ = shutdown.changed() => return,
            }
            if self.is_fenced() {
                return;
            }
            if let Err(e) = self.poll_deployment().await {
                tracing::warn!("deployment poll: {e:#}");
            }
            if let Err(e) = self.refresh_peers().await {
                tracing::debug!("peer refresh: {e:#}");
            }
            self.shed();
            if self.cfg.rebalance {
                self.rebalance();
            }
            if let Err(e) = self.scan_alarms(&mut alarms_in_flight).await {
                tracing::warn!("alarm scan: {e:#}");
            }
            let now = now_ms();
            if let Err(e) = self.run_crons(cron_from, now).await {
                tracing::warn!("cron: {e:#}");
            }
            cron_from = now;
            // Claims only guard against a second run of the same occurrence;
            // a day later nobody can race for it.
            if now - last_claim_gc >= 600_000 {
                last_claim_gc = now;
                if let Err(e) = self.gc_cron_claims(now - 86_400_000).await {
                    tracing::debug!("cron claim GC: {e:#}");
                }
            }
        }
    }

    /// Load `deploy/current.json` when it names a newer version.
    pub async fn poll_deployment(self: &Arc<Self>) -> Result<()> {
        let Some((dep, _)) = self.bucket.get_json::<Deployment>("deploy/current.json").await? else {
            bail!("no deployment in the bucket (run `cytra deploy`)");
        };
        if self.app().map(|a| a.version) >= Some(dep.version) {
            return Ok(());
        }
        let (wasm, _) = self
            .bucket
            .get(&dep.wasm_key)
            .await?
            .ok_or_else(|| anyhow!("deployment blob {} missing", dep.wasm_key))?;
        let mut app = self.engine.load(dep.version, &wasm, dep.config.clone()).await?;
        if let Some(a) = Arc::get_mut(&mut app) {
            a.limits = self.cfg.limits.clone();
            a.assets = dep.assets.clone().map(Arc::new);
        }
        tracing::info!(version = dep.version, name = %dep.name, classes = ?app.classes, "deployment loaded");
        let previous = self.app.write().unwrap().replace(app.clone());
        crate::queue::deployment_loaded(self, previous.as_deref(), &app);
        Ok(())
    }

    /// Dispatch an alarm event for every due wake hint. SQLite holds the
    /// truth: the cell re-checks the deadline before running the handler, so
    /// duplicate or stale hints are harmless.
    async fn scan_alarms(self: &Arc<Self>, in_flight: &mut Arc<Mutex<HashSet<String>>>) -> Result<()> {
        let now = now_ms();
        for (key, _) in self.bucket.list("wake/").await? {
            // `wake/<cell>/<at>`. A hint in the older `wake/<cell>@<at>` form
            // is rewritten once into the new layout (cells reconcile only
            // their own directory).
            let rest = key.trim_start_matches("wake/");
            let (scope_enc, at) = match rest.rsplit_once('/') {
                Some(p) => p,
                None => {
                    let Some((enc_scope, at)) = rest.rsplit_once('@') else { continue };
                    let new = format!("wake/{enc_scope}/{at}");
                    if self.bucket.put(&new, "migrated").await.is_ok() {
                        let _ = self.bucket.delete(&key).await;
                    }
                    continue;
                }
            };
            let Ok(at) = at.parse::<i64>() else { continue };
            if at > now {
                continue;
            }
            let Some(scope) = Scope::from_key(&crate::types::dec(scope_enc)) else { continue };
            if !in_flight.lock().unwrap().insert(scope.key()) {
                continue;
            }
            let node = self.clone();
            let set = in_flight.clone();
            tokio::spawn(async move {
                let k = scope.key();
                match node.dispatch(scope.clone(), Event::Alarm, vec![]).await {
                    Ok(Reply::Error { message }) => tracing::warn!(scope = %scope.display(), "alarm handler failed: {message}"),
                    Err(e) => tracing::warn!(scope = %scope.display(), "alarm dispatch failed: {e:#}"),
                    Ok(_) => {}
                }
                set.lock().unwrap().remove(&k);
            });
        }
        Ok(())
    }

    /// Delete cron claims for occurrences before `before` (Unix ms).
    async fn gc_cron_claims(&self, before: i64) -> Result<()> {
        for (key, _) in self.bucket.list("cron/").await? {
            let at = key.rsplit('/').next().and_then(|a| a.parse::<i64>().ok());
            if at.is_some_and(|at| at < before) {
                self.bucket.delete(&key).await?;
            }
        }
        Ok(())
    }

    /// Run each cron occurrence in `(from, to]` exactly once across the fleet:
    /// the node whose conditional create of the claim object wins runs it.
    async fn run_crons(self: &Arc<Self>, from: i64, to: i64) -> Result<()> {
        let Some(app) = self.app() else { return Ok(()) };
        for expr in &app.config.triggers.crons {
            let cron = croner::Cron::new(expr).with_seconds_optional().parse()?;
            let mut t = chrono::DateTime::from_timestamp_millis(from).unwrap_or_default();
            loop {
                let next = cron.find_next_occurrence(&t, false)?;
                let at = next.timestamp_millis();
                if at > to {
                    break;
                }
                let hash = hex::encode(&<Sha256 as sha2::Digest>::digest(expr.as_bytes())[..8]);
                let claim = format!("cron/{hash}/{at}");
                if let Cas::Applied(_) = self.bucket.create(&claim, self.cfg.node_id.clone()).await? {
                    let (app, node, expr) = (app.clone(), self.clone(), expr.clone());
                    tokio::spawn(async move {
                        if let Err(e) = app.scheduled(&node, &expr, at).await {
                            tracing::warn!(cron = %expr, "scheduled handler failed: {e:#}");
                        }
                    });
                }
                t = next;
            }
        }
        Ok(())
    }
}

/// Largest JSON head of a peer frame (it may carry a buffered body).
pub const MAX_FRAME_HEAD: usize = 160 << 20;

enum ForwardError {
    BeforeSend(anyhow::Error),
    AfterSend(anyhow::Error),
}

/// How long a graceful shutdown waits for its cells to stop.
const SHUTDOWN_DRAIN: Duration = Duration::from_secs(30);

pub fn lease_key(node_id: &str) -> String {
    format!("nodes/{}.json", enc(node_id))
}

/// Before a new session takes over a node id, wait out the previous
/// session's lease plus the guard band: peers judge that session's cells by
/// its lease, and the previous process may still be alive. Returns the ETag
/// of the record to replace, or `None` when there is none. A lease that is
/// still being renewed after three TTLs means another process runs with
/// this node id: an error.
async fn claim_lease(bucket: &Bucket, cfg: &NodeConfig) -> Result<Option<String>> {
    let key = lease_key(&cfg.node_id);
    let give_up = std::time::Instant::now() + cfg.ttl * 3 + Duration::from_millis(crate::replica::LEASE_GUARD_MS as u64);
    loop {
        // The clock before the read: a lease that had expired (plus the
        // guard band) before we asked cannot be valid when the answer comes.
        let asked = now_ms();
        let Some((l, tag)) = bucket.get_json::<NodeLease>(&key).await? else { return Ok(None) };
        let until = l.expires_ms + crate::replica::LEASE_GUARD_MS;
        if until <= asked {
            return Ok(Some(tag));
        }
        if std::time::Instant::now() > give_up {
            bail!("node id {} is held by a live session; is another process running with it?", cfg.node_id);
        }
        tracing::info!(node = %cfg.node_id, wait_ms = until - asked, "waiting out the previous session's lease");
        tokio::time::sleep(Duration::from_millis((until - asked).clamp(1, 500) as u64)).await;
    }
}

/// A cell's channel capacity; senders wait when it is full (backpressure).
pub(crate) const CELL_QUEUE: usize = 1024;

/// Queue group commits on this node's queue cells.
#[derive(Default, Debug)]
pub struct GroupCommitStats {
    /// Sends committed in one transaction with at least one other send.
    pub grouped_sends: AtomicU64,
    /// Messages taken while gathering a batch and served after it.
    pub held: AtomicU64,
}

/// Most owner hints a node keeps (the map is cleared when full).
const MAX_OWNER_HINTS: usize = 100_000;

pub(crate) fn cell_channel() -> (mpsc::Sender<CellMsg>, mpsc::Receiver<CellMsg>) {
    mpsc::channel(CELL_QUEUE)
}
