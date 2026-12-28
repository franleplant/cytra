//! The node's implementation of [`cytra_logic::env::Env`]: one cell's view
//! of the bucket, its local replicated database (celld-ltx), and the
//! follower nodes. The protocol in `cytra_logic::protocol` drives it; this
//! module only performs the steps.
//!
//! Frames are celld-ltx's local L0 files: every capture (`Db::sync`) writes
//! one LTX file per txid. The same bytes are uploaded to the epoch prefix
//! and streamed to followers.

use crate::follower::{FetchReq, ForgetReq, FrameReq, FrameResp, SealReq};
use crate::node::{lease_key, Node};
use crate::types::{now_ms, NodeLease, Scope};
use anyhow::{anyhow, Context, Result};
use celld_ltx::client::epochs::EpochChain;
use celld_ltx::paged::{EpochChainReader, PageSource, RangeReader};
use celld_ltx::replica::SNAPSHOT_LEVEL;
use celld_ltx::{Db, FileInfo, ObjectStoreClient, ObjectStoreConfig, ReplicaClient, TXID};
use object_store::ObjectStore;
use cytra_logic::env::{Chain, ChainView, Env, FrameAnswer, Opening};
use cytra_logic::fleet::{Fragment, Peer};
use cytra_logic::gc::ListedEpoch;
use cytra_logic::trace::Step;
use cytra_logic::{Cas, Epoch, Me, Own, Txid};
use std::cell::RefCell;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// How long past a lease's expiry a takeover waits (clock disagreement
/// between nodes). Reads served by a deposed owner are bounded by its lease
/// plus this; acknowledged writes never depend on it.
pub const LEASE_GUARD_MS: i64 = 1_000;

/// How long a takeover waits for another node's lease record.
const LEASE_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

pub fn own_key(scope: &Scope) -> String {
    format!("cells/{}/own.json", scope.key())
}

pub fn ltx_prefix(scope: &Scope) -> String {
    format!("cells/{}/ltx/", scope.key())
}

/// The local side of one activation.
pub struct Local {
    pub dir: PathBuf,
    pub db_path: PathBuf,
    pub db: Option<Db>,
    /// The connection the application (or the host's service cell) uses.
    pub conn: Option<rusqlite::Connection>,
    pub epoch: Epoch,
    /// The chain listed for the restore, kept for the restore itself.
    chain: Option<(EpochChain<ObjectStoreClient>, Vec<FileInfo>)>,
    /// The paged VFS registration of a paged activation.
    pub paged_vfs: Option<String>,
    paged_commit: u32,
}

pub struct HostEnv {
    pub node: Arc<Node>,
    pub scope: Scope,
    me: Me,
    schema: String,
    pub local: RefCell<Local>,
    /// Trace mode: the order lock, held from a traced store request until
    /// its step is reported.
    order: RefCell<Option<tokio::sync::OwnedMutexGuard<()>>>,
    acquired: std::cell::Cell<bool>,
    /// The latest forget notice (followers, epoch, through), read by this
    /// cell's one forget task; started on first use, it ends with the cell.
    forget_tx: RefCell<Option<tokio::sync::watch::Sender<ForgetNotice>>>,
}

type ForgetNotice = Option<(Vec<String>, Epoch, Txid)>;

impl HostEnv {
    pub fn new(node: Arc<Node>, scope: Scope, dir: PathBuf, schema: String) -> Self {
        let me = Me {
            node: node.cfg.node_id.clone(),
            session: node.session.clone(),
        };
        HostEnv {
            scope,
            me,
            schema,
            local: RefCell::new(Local {
                db_path: dir.join("db.sqlite"),
                dir,
                db: None,
                conn: None,
                epoch: 0,
                chain: None,
                paged_vfs: None,
                paged_commit: 0,
            }),
            order: RefCell::new(None),
            acquired: std::cell::Cell::new(false),
            forget_tx: RefCell::new(None),
            node,
        }
    }

    /// Run a store request the trace orders (see `spectrace`).
    async fn ordered<T, F, Fut>(&self, f: F) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        if let Some(sink) = &self.node.spec_trace {
            drop(self.order.borrow_mut().take());
            let g = sink.order.clone().lock_owned().await;
            *self.order.borrow_mut() = Some(g);
        }
        f().await
    }

    /// Another connection to the cell's database (a re-entrant event runs
    /// on its own instance and connection).
    pub fn open_connection(&self) -> Result<rusqlite::Connection> {
        let l = self.local.borrow();
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
            | rusqlite::OpenFlags::SQLITE_OPEN_URI
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = match &l.paged_vfs {
            Some(name) => rusqlite::Connection::open_with_flags_and_vfs(&l.db_path, flags, name.as_str())?,
            None => rusqlite::Connection::open_with_flags(&l.db_path, flags)?,
        };
        conn.busy_timeout(Duration::from_secs(5))?;
        crate::sqlguard::configure(&conn);
        Ok(conn)
    }

    /// The outcome of a CAS on own.json whose answer may have been lost: an
    /// error (a timeout, a reset) does not say whether the write landed.
    /// Re-read the record: if it is the one we wrote (it carries our
    /// session), the CAS applied, and the protocol reports its step
    /// (`Acquire`, `Settle`, ...) as for any applied CAS, so a later
    /// `Resume` always follows a traced `Acquire`. Any other record is a
    /// conflict. If the re-read fails too, the error stands: the attempt is
    /// abandoned (reported as a crash of local state), and conformance would
    /// flag a resume of a record whose acquire it never saw.
    async fn cas_outcome(&self, own: &Own, r: Result<crate::bucket::Cas>) -> Result<Cas> {
        match r {
            Ok(crate::bucket::Cas::Applied(t)) => Ok(Cas::Applied(t)),
            Ok(crate::bucket::Cas::Conflict) => Ok(Cas::Conflict),
            Err(e) => {
                let key = own_key(&self.scope);
                match self.ordered(|| self.node.bucket.get_json::<Own>(&key)).await {
                    Ok(Some((cur, etag))) if cur == *own => Ok(Cas::Applied(etag)),
                    Ok(_) => Ok(Cas::Conflict),
                    Err(_) => Err(e),
                }
            }
        }
    }

    /// Whether this activation holds own.json (reported `Acquire` or `Resume`).
    pub fn acquired(&self) -> bool {
        self.acquired.get()
    }

    /// Release the trace order lock (after a protocol call that ended
    /// without reporting a step).
    pub fn unorder(&self) {
        drop(self.order.borrow_mut().take());
    }

    pub fn client(&self, epoch: Epoch) -> ObjectStoreClient {
        ObjectStoreClient::with_store(
            ObjectStoreConfig {
                bucket: self.node.bucket.name.clone(),
                path: self.epoch_path(epoch),
                ..Default::default()
            },
            self.node.bucket.store.clone(),
        )
    }

    fn epoch_path(&self, epoch: Epoch) -> String {
        self.node.bucket.full_key(&format!("{}e{epoch}", ltx_prefix(&self.scope)))
    }

    async fn epochs(&self) -> Result<Vec<Epoch>> {
        let mut v: Vec<Epoch> = self
            .node
            .bucket
            .list_dirs(&ltx_prefix(&self.scope))
            .await?
            .iter()
            .filter_map(|d| d.trim_end_matches('/').rsplit('/').next()?.strip_prefix('e')?.parse().ok())
            .collect();
        v.sort_unstable();
        Ok(v)
    }

    /// Capture committed writes into the next local frame. Returns the txids
    /// captured by this call.
    pub fn capture(&self) -> Result<std::ops::RangeInclusive<Txid>> {
        let mut l = self.local.borrow_mut();
        let db = l.db.as_mut().ok_or_else(|| anyhow!("cell closed"))?;
        let before = db.pos().map(|p| p.txid.0).unwrap_or(0);
        db.sync().map_err(|e| anyhow!("capture: {e}"))?;
        let after = db.pos().map(|p| p.txid.0).unwrap_or(0);
        Ok(before + 1..=after)
    }

    fn frame(&self, txid: Txid) -> Result<Vec<u8>> {
        let l = self.local.borrow();
        let db = l.db.as_ref().ok_or_else(|| anyhow!("cell closed"))?;
        db.read_ltx_file(0, TXID(txid), TXID(txid))
            .map_err(|e| anyhow!("reading local frame {txid}: {e}"))
    }

    /// A follower's address: from the node's peer view (refreshed every
    /// tick, no bucket request), else from its lease record. Liveness is not
    /// judged here: the follower's own answer (or silence) is the judgement,
    /// so the fleet proof keeps working while the bucket does not.
    async fn peer_addr(&self, node: &str) -> Result<String> {
        if let Some(a) = self.node.peer_addr(node) {
            return Ok(a);
        }
        let (lease, _) = self
            .node
            .bucket
            .get_json::<NodeLease>(&lease_key(node))
            .await?
            .ok_or_else(|| anyhow!("node {node} has no lease"))?;
        Ok(lease.advertise)
    }

    /// Tell followers the bucket holds `epoch` through `through`, in the
    /// background: storage cleanup the cell does not wait for. One task per
    /// cell sends the notices, and a newer notice replaces one not yet sent,
    /// so a busy cell never piles up tasks. A late, skipped or lost notice
    /// only keeps frames longer (followers only ever advance a fragment's
    /// base, and a later notice covers an earlier one).
    pub fn forget(&self, followers: &[String], epoch: Epoch, through: Txid) {
        let notice = Some((followers.to_vec(), epoch, through));
        let mut tx = self.forget_tx.borrow_mut();
        if let Some(tx) = tx.as_ref() {
            if tx.send(notice.clone()).is_ok() {
                return;
            }
        }
        let (sender, mut rx) = tokio::sync::watch::channel(notice);
        rx.mark_changed();
        *tx = Some(sender);
        let (node, cell) = (self.node.clone(), self.scope.key());
        self.node.rt.spawn(async move {
            // Ends when the cell drops its sender.
            while rx.changed().await.is_ok() {
                let Some((followers, epoch, through)) = rx.borrow_and_update().clone() else { continue };
                for f in followers {
                    let addr = match node.peer_addr(&f) {
                        Some(a) => a,
                        None => match node.bucket.get_json::<NodeLease>(&lease_key(&f)).await {
                            Ok(Some((lease, _))) => lease.advertise,
                            _ => continue,
                        },
                    };
                    let req = ForgetReq { cell: cell.clone(), epoch, through };
                    let _: Result<()> = node.peer_call(&addr, "/peer/forget", &req).await;
                }
            }
        });
    }
}

impl Env for HostEnv {
    fn me(&self) -> &Me {
        &self.me
    }

    fn now_ms(&self) -> u64 {
        now_ms() as u64
    }

    fn trace(&self, step: Step) {
        if matches!(step.action, cytra_logic::trace::Action::Acquire | cytra_logic::trace::Action::Resume) {
            self.acquired.set(true);
        }
        self.node.trace(&self.scope, step);
        self.unorder();
    }

    async fn own_get(&self) -> Result<Option<(Own, String)>> {
        let key = own_key(&self.scope);
        self.ordered(|| self.node.bucket.get_json::<Own>(&key)).await
    }

    async fn own_create(&self, own: &Own) -> Result<Cas> {
        let key = own_key(&self.scope);
        let r = self.ordered(|| self.node.bucket.create_json(&key, own)).await;
        self.cas_outcome(own, r).await
    }

    async fn own_update(&self, etag: &str, own: &Own) -> Result<Cas> {
        let key = own_key(&self.scope);
        let r = self.ordered(|| self.node.bucket.update_json(&key, etag, own)).await;
        self.cas_outcome(own, r).await
    }

    async fn owner_live(&self, own: &Own) -> Result<bool> {
        // The clock is read before the request: the record that comes back
        // was current at some moment after `asked`, so a lease that had
        // expired (plus the guard band) by `asked` was expired when it was
        // read, and its owner refuses any renewal that lands after its own
        // expiry. Comparing with the clock after a slow answer would instead
        // depose an owner whose renewals all landed in time. A slow answer
        // is cut off: the activation fails and is tried again.
        let asked = now_ms();
        let key = lease_key(&own.node);
        let read = self.node.bucket.get_json::<NodeLease>(&key);
        let lease = tokio::time::timeout(LEASE_READ_TIMEOUT, read)
            .await
            .map_err(|_| anyhow::anyhow!("reading the lease of {} took over {LEASE_READ_TIMEOUT:?}", own.node))??;
        // A guard band past the expiry: the owner stops serving at its own
        // expiry, and the two clocks may disagree by up to this much.
        Ok(matches!(lease, Some((l, _)) if l.session == own.session && l.expires_ms + LEASE_GUARD_MS > asked))
    }

    async fn any_data(&self) -> Result<bool> {
        Ok(!self.node.bucket.list(&ltx_prefix(&self.scope)).await?.is_empty())
    }

    async fn chain(&self, top: Epoch) -> Result<ChainView> {
        let epochs: Vec<Epoch> = self.epochs().await?.into_iter().filter(|e| *e <= top).collect();
        let clients = epochs.iter().map(|e| (*e, self.client(*e))).collect();
        let chain = self.ordered(|| async {
                match EpochChain::build(clients).await {
                    Ok(c) => Ok(Some(c)),
                    Err(celld_ltx::Error::TxNotAvailable) => Ok(None),
                    Err(e) => Err(anyhow!("listing the epoch chain: {e}")),
                }
            })
            .await?;
        let Some(chain) = chain else { return Ok(ChainView::Empty) };
        let spans: Vec<(Epoch, Txid)> = chain.spans().into_iter().map(|(e, lo)| (e, lo.0)).collect();
        if spans.first().map(|s| s.1) != Some(1) {
            return Ok(ChainView::Unrestorable(format!("the chain {spans:?} does not reach txid 1")));
        }
        let plan = match celld_ltx::replica::calc_restore_plan(&chain, TXID(0)).await {
            Ok(p) => p,
            Err(e) => return Ok(ChainView::Unrestorable(format!("no restore plan over {spans:?}: {e}"))),
        };
        let cut = chain.max_txid().0;
        let bytes = plan.iter().map(|f| f.size.max(0) as u64).sum();
        self.local.borrow_mut().chain = Some((chain, plan));
        Ok(ChainView::Chain(Chain { spans, cut, bytes }))
    }

    async fn restore(&self, chain: &Chain, paged: bool) -> Result<()> {
        let (ec, plan) = self
            .local
            .borrow_mut()
            .chain
            .take()
            .ok_or_else(|| anyhow!("restore without a listed chain"))?;
        let db_path = self.local.borrow().db_path.clone();
        if !paged {
            celld_ltx::replica::restore_from_plan_with_download_slots(&ec, &db_path, plan, Arc::new(tokio::sync::Semaphore::new(4)))
                .await
                .map_err(|e| anyhow!("restoring {}: {e}", self.scope.display()))?;
            return Ok(());
        }
        let map = celld_ltx::paged::build_page_map(&ec, &plan)
            .await
            .map_err(|e| anyhow!("paged map: {e}"))?;
        let readers: Vec<(TXID, Box<dyn RangeReader>)> = chain
            .spans
            .iter()
            .map(|(e, lo)| {
                let r: Box<dyn RangeReader> = Box::new(BucketRangeReader {
                    store: self.node.bucket.fault_store.clone(),
                    root: self.epoch_path(*e),
                });
                (TXID(*lo), r)
            })
            .collect();
        let commit = map.commit;
        let source = PageSource::new(map, Box::new(EpochChainReader::new(readers)));
        let name = celld_ltx::paged_vfs::next_registration_name();
        celld_ltx::paged_vfs::register_paged_vfs(&name, None, &db_path, Arc::new(source))
            .map_err(|e| anyhow!("registering the paged vfs: {e}"))?;
        let mut l = self.local.borrow_mut();
        l.paged_vfs = Some(name);
        l.paged_commit = commit;
        Ok(())
    }

    async fn open(&self, epoch: Epoch, how: Opening) -> Result<()> {
        let mut l = self.local.borrow_mut();
        l.epoch = epoch;
        let vfs = l.paged_vfs.clone();
        // celld-ltx's Db opens before any other writer of the file.
        let mut db = match &vfs {
            Some(name) => Db::open_with_host_and_vfs(&l.db_path, celld_ltx::LtxHost::default(), name),
            None => Db::open(&l.db_path),
        }
        .map_err(|e| anyhow!("opening the replicated db: {e}"))?;
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
            | rusqlite::OpenFlags::SQLITE_OPEN_CREATE
            | rusqlite::OpenFlags::SQLITE_OPEN_URI
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = match &vfs {
            Some(name) => rusqlite::Connection::open_with_flags_and_vfs(&l.db_path, flags, name.as_str())?,
            None => rusqlite::Connection::open_with_flags(&l.db_path, flags)?,
        };
        conn.busy_timeout(Duration::from_secs(5))?;
        crate::sqlguard::configure(&conn);
        conn.execute_batch(&self.schema).context("schema")?;
        match how {
            Opening::Fresh => {
                db.sync().map_err(|e| anyhow!("capturing the opener: {e}"))?;
            }
            Opening::Continue { cut } => {
                let commit = if vfs.is_some() {
                    l.paged_commit
                } else {
                    conn.query_row("PRAGMA page_count", [], |r| r.get::<_, u32>(0))?
                };
                db.seed_continuation(TXID(cut + 1), commit)
                    .map_err(|e| anyhow!("seeding the continuation: {e}"))?;
                // The schema statements above, if they wrote, follow the
                // marker as the epoch's next frame.
                db.sync().map_err(|e| anyhow!("capture: {e}"))?;
            }
        }
        l.db = Some(db);
        l.conn = Some(conn);
        Ok(())
    }

    fn captured(&self) -> Txid {
        let mut l = self.local.borrow_mut();
        l.db.as_mut().and_then(|d| d.pos().ok()).map_or(0, |p| p.txid.0)
    }

    async fn upload(&self, epoch: Epoch, txid: Txid) -> Result<()> {
        if self.node.cfg.fail_uploads.as_ref().is_some_and(|f| f.load(std::sync::atomic::Ordering::SeqCst)) {
            anyhow::bail!("upload {txid}: injected bucket outage");
        }
        let data = self.frame(txid)?;
        let client = self.client(epoch);
        self
            .ordered(|| async {
                client
                    .write_ltx_file(0, TXID(txid), TXID(txid), &data)
                    .await
                    .map_err(|e| anyhow!("upload {txid}: {e}"))
            })
            .await?;
        Ok(())
    }

    async fn snapshot(&self, epoch: Epoch) -> Result<Txid> {
        let (buf, txid) = {
            let mut l = self.local.borrow_mut();
            let db = l.db.as_mut().ok_or_else(|| anyhow!("cell closed"))?;
            let mut buf = Vec::new();
            let pos = db.snapshot_to_writer(&mut buf).map_err(|e| anyhow!("snapshot: {e}"))?;
            (buf, pos.txid.0)
        };
        let client = self.client(epoch);
        self
            .ordered(|| async {
                client
                    .write_ltx_file(SNAPSHOT_LEVEL, TXID(1), TXID(txid), &buf)
                    .await
                    .map_err(|e| anyhow!("snapshot upload: {e}"))
            })
            .await?;
        Ok(txid)
    }

    async fn prune(&self, epoch: Epoch, snap: Txid) -> Result<()> {
        let client = self.client(epoch);
        let mut doomed: Vec<FileInfo> = client
            .ltx_files(0, TXID(0))
            .await
            .map_err(|e| anyhow!("listing L0: {e}"))?
            .into_iter()
            .filter(|f| f.max_txid.0 <= snap)
            .collect();
        doomed.extend(
            client
                .ltx_files(SNAPSHOT_LEVEL, TXID(0))
                .await
                .map_err(|e| anyhow!("listing snapshots: {e}"))?
                .into_iter()
                .filter(|f| f.max_txid.0 < snap),
        );
        self
            .ordered(|| async { client.delete_ltx_files(&doomed).await.map_err(|e| anyhow!("prune: {e}")) })
            .await
    }

    async fn list_epochs(&self) -> Result<Vec<ListedEpoch>> {
        let mut out = Vec::new();
        for e in self.epochs().await? {
            let objs = self.node.bucket.list_times(&format!("{}e{e}/", ltx_prefix(&self.scope))).await?;
            if let Some(newest) = objs.iter().map(|(_, t)| *t).max() {
                out.push(ListedEpoch { epoch: e, newest_ms: newest });
            }
        }
        Ok(out)
    }

    async fn delete_epoch(&self, epoch: Epoch) -> Result<()> {
        let prefix = format!("{}e{epoch}/", ltx_prefix(&self.scope));
        let keys = self.node.bucket.list(&prefix).await?;
        self
            .ordered(|| async {
                for (k, _) in &keys {
                    self.node.bucket.delete(k).await?;
                }
                Ok(())
            })
            .await
    }

    async fn epoch_end(&self, epoch: Epoch) -> Result<Txid> {
        let client = self.client(epoch);
        let l0 = client.ltx_files(0, TXID(0)).await.map_err(|e| anyhow!("{e}"))?;
        let snap = client
            .ltx_files(SNAPSHOT_LEVEL, TXID(0))
            .await
            .map_err(|e| anyhow!("{e}"))?
            .iter()
            .map(|f| f.max_txid.0)
            .max()
            .unwrap_or(0);
        let held: std::collections::BTreeSet<Txid> = l0.iter().map(|f| f.max_txid.0).collect();
        let mut t = if snap > 0 { 1 } else { held.iter().next().copied().unwrap_or(1) };
        if snap == 0 && held.is_empty() {
            return Ok(0);
        }
        while t <= snap || held.contains(&t) {
            t += 1;
        }
        Ok(t - 1)
    }

    async fn live_nodes(&self) -> Result<Vec<Peer>> {
        let mut out = Vec::new();
        for (k, _) in self.node.bucket.list("nodes/").await? {
            // The clock before the read, as in `owner_live`.
            let asked = now_ms();
            if let Some((l, _)) = self.node.bucket.get_json::<NodeLease>(&k).await? {
                if l.expires_ms > asked {
                    out.push(Peer { node: l.node, disk: l.disk });
                }
            }
        }
        Ok(out)
    }

    async fn send_frame(&self, follower: &Peer, epoch: Epoch, base: Txid, txid: Txid) -> Result<FrameAnswer> {
        let addr = self.peer_addr(&follower.node).await?;
        let req = FrameReq {
            cell: self.scope.key(),
            owner: self.me.node.clone(),
            owner_session: self.me.session.clone(),
            disk: follower.disk.clone(),
            epoch,
            base,
            txid,
            data: self.frame(txid)?,
        };
        let r: FrameResp = self.node.peer_call(&addr, "/peer/frame", &req).await?;
        Ok(match r {
            FrameResp::Held(end) => FrameAnswer::Held(end),
            FrameResp::Sealed => FrameAnswer::Sealed,
            FrameResp::Gap(end) => FrameAnswer::Gap(end),
        })
    }

    async fn seal(&self, follower: &Peer, epoch: Epoch, seal: bool) -> Result<Option<Fragment>> {
        let addr = self.peer_addr(&follower.node).await?;
        let req = SealReq {
            cell: self.scope.key(),
            epoch,
            seal,
            disk: follower.disk.clone(),
        };
        self.node.peer_call(&addr, "/peer/seal", &req).await
    }

    async fn recover(&self, follower: &str, epoch: Epoch, frag: Fragment, bucket_end: Txid) -> Result<Txid> {
        if frag.base > bucket_end {
            return Ok(bucket_end);
        }
        let addr = self.peer_addr(follower).await?;
        let client = self.client(epoch);
        for t in bucket_end + 1..=frag.end {
            let req = FetchReq {
                cell: self.scope.key(),
                epoch,
                txid: t,
            };
            let data: Option<Vec<u8>> = self
                .node
                .peer_call::<_, Option<crate::types::Bytes64>>(&addr, "/peer/fetch", &req)
                .await?
                .map(|b| b.0);
            let data = data.ok_or_else(|| anyhow!("follower {follower} lost frame {t} of epoch {epoch}"))?;
            client
                .write_ltx_file(0, TXID(t), TXID(t), &data)
                .await
                .map_err(|e| anyhow!("uploading recovered frame {t}: {e}"))?;
        }
        Ok(bucket_end.max(frag.end))
    }
}

/// Page faults read through the bucket's dedicated fault client, on a
/// runtime of their own: SQLite's `xRead` is synchronous and blocks the
/// calling thread (often a cell thread) until the page arrives.
struct BucketRangeReader {
    store: Arc<dyn ObjectStore>,
    root: String,
}

fn fault_runtime() -> &'static tokio::runtime::Runtime {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("cytra-page-fault")
            .enable_all()
            .build()
            .expect("page fault runtime")
    })
}

impl RangeReader for BucketRangeReader {
    fn read_range(&self, info: &FileInfo, offset: u64, len: u64) -> celld_ltx::Result<Vec<u8>> {
        // celld-ltx's object store layout: `{path}/{level:04x}/{min}-{max}.ltx`.
        let key = format!("{}/{:04x}/{}-{}.ltx", self.root, info.level, info.min_txid, info.max_txid);
        let store = self.store.clone();
        let fut = async move {
            let path = object_store::path::Path::from(key);
            store.get_range(&path, offset..offset + len).await.map(|b| b.to_vec())
        };
        // A fresh OS thread may block on the dedicated runtime whatever
        // thread SQLite called from.
        std::thread::spawn(move || fault_runtime().block_on(fut))
            .join()
            .map_err(|_| celld_ltx::Error::Other("page fault thread panicked".to_string().into()))?
            .map_err(|e| {
                tracing::warn!("page fault read failed: {e}");
                celld_ltx::Error::Other(format!("page fault read: {e}").into())
            })
    }
}
