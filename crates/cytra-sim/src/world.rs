//! The simulated world: bucket, nodes, followers, ghost state, invariants,
//! traces, and the node drivers that run `cytra_logic::protocol`.

use crate::exec::{now, poll_once, yield_now, Rng, Task, NOW};
use anyhow::{anyhow, bail, Result};
use cytra_logic::env::{Chain, ChainView, Env, FrameAnswer, Opening};
use cytra_logic::fleet::{same_disk, FollowerCell, Fragment, Peer, Refusal};
use cytra_logic::gc::ListedEpoch;
use cytra_logic::protocol::{self, fenced_at, Activated, Options, Stage};
use cytra_logic::trace::{self, Action, Prefix, Spec, Step};
use cytra_logic::{Cas, Epoch, Me, Mutations, Own, Txid};
use serde_json::Value;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

/// What a run exercises.
#[derive(Clone, Debug)]
pub struct Config {
    pub nodes: usize,
    pub steps: usize,
    /// Followers per epoch (0: bucket proof only).
    pub followers: usize,
    pub compaction: bool,
    pub gc: bool,
    /// Restore paged (every chain counts as large).
    pub paged: bool,
    /// Per-mille chances per scheduling step.
    pub crash: u64,
    pub restart: u64,
    pub pause: u64,
    /// Per-mille chance that a crash also loses the node's disk: it comes
    /// back under its name with an empty one.
    pub disk_loss: u64,
    /// Per-mille chances per store request.
    pub fail: u64,
    pub lost: u64,
    pub mutations: Mutations,
    /// Stop acquiring above this epoch (keeps traces within spec bounds).
    pub max_epoch: Epoch,
    /// Stop writing above this txid.
    pub max_txid: Txid,
    pub trace: bool,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            nodes: 3,
            steps: 3_000,
            followers: 0,
            compaction: true,
            gc: true,
            paged: false,
            crash: 4,
            restart: 30,
            pause: 3,
            disk_loss: 0,
            fail: 20,
            lost: 10,
            mutations: Mutations::default(),
            max_epoch: 12,
            max_txid: 40,
            trace: false,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Violation {
    pub invariant: &'static str,
    pub detail: String,
    pub step: usize,
}

#[derive(Clone, Debug, Default)]
pub struct Report {
    pub seed: u64,
    pub violation: Option<Violation>,
    pub steps: usize,
    pub max_epoch: Epoch,
    pub max_txid: Txid,
    pub crashes: u64,
    pub disks_lost: u64,
    pub acked: usize,
    pub fleet_acks: u64,
    pub takeovers: u64,
    /// JSON Lines for specs/CellPersistence.tla (valid without followers).
    pub trace_cp: Vec<String>,
    /// JSON Lines for specs/FleetDurability.tla (valid without compaction
    /// and GC).
    pub trace_fd: Vec<String>,
}

#[derive(Default, Clone)]
struct EpochObjs {
    l0: BTreeSet<Txid>,
    snaps: BTreeSet<Txid>,
    newest_ms: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    Idle,
    Acquired,
    Opening,
    Active,
    Fenced,
}

struct NodeState {
    name: String,
    up: bool,
    session: u64,
    lease_until: u64,
    paused_until: usize,
    follower: FollowerCell,
    /// How many disks the node lost: the identity of the one it has.
    disk: u64,
    /// The node's current activation, as the ghost checks see it.
    epoch: Epoch,
    log: Option<Vec<(Epoch, Txid)>>,
    pinned: Vec<Epoch>,
    /// The spec's view of this node (CellPersistence `st`).
    phase: Phase,
}

struct World {
    cfg: Config,
    rng: Rng,
    own: Option<(Own, u64)>,
    next_etag: u64,
    epochs: BTreeMap<Epoch, EpochObjs>,
    wlog: BTreeMap<Epoch, Vec<(Epoch, Txid)>>,
    nodes: Vec<NodeState>,
    writers: BTreeMap<Epoch, BTreeSet<String>>,
    acked: BTreeSet<(Epoch, Txid)>,
    violation: Option<Violation>,
    step: usize,
    crashes: u64,
    disks_lost: u64,
    fleet_acks: u64,
    takeovers: u64,
    trace_cp: Vec<String>,
    trace_fd: Vec<String>,
}

const LEASE_MS: u64 = 400;
const NONE: &str = "None";

impl World {
    fn violate(&mut self, invariant: &'static str, detail: String) {
        if self.violation.is_none() {
            self.violation = Some(Violation {
                invariant,
                detail,
                step: self.step,
            });
        }
    }

    fn node_named(&self, name: &str) -> Option<usize> {
        self.nodes.iter().position(|n| n.name == name)
    }

    fn mine(&self, i: usize) -> bool {
        let n = &self.nodes[i];
        matches!(&self.own, Some((o, _)) if o.node == n.name && o.session == n.session.to_string() && o.epoch == n.epoch)
    }

    /// The last txid the bucket holds contiguously from the epoch's first
    /// object (a snapshot covers 1..=s).
    fn epoch_end(&self, e: Epoch) -> Txid {
        let Some(o) = self.epochs.get(&e) else { return 0 };
        let snap = o.snaps.iter().max().copied().unwrap_or(0);
        let lo = if snap > 0 { 1 } else {
            match o.l0.iter().next() {
                Some(&t) => t,
                None => return 0,
            }
        };
        let mut t = lo;
        while t <= snap || o.l0.contains(&t) {
            t += 1;
        }
        t - 1
    }

    /// EpochChain::build's rule (specs/CellPersistence.tla, `Walk`).
    fn chain(&self, top: Epoch) -> ChainView {
        // (epoch, lo, hi, snapshot, L0 txids), newest first.
        type Span = (Epoch, Txid, Txid, Option<Txid>, BTreeSet<Txid>);
        let mut spans: Vec<Span> = vec![];
        let mut above: Option<Txid> = None;
        for (&e, o) in self.epochs.range(..=top).rev() {
            let clip = |t: Txid| above.is_none_or(|a| t < a);
            let l0: BTreeSet<Txid> = o.l0.iter().copied().filter(|t| clip(*t)).collect();
            let snap = o.snaps.iter().copied().filter(|t| clip(*t)).max();
            let lo = if snap.is_some() { Some(1) } else { l0.iter().next().copied() };
            let Some(lo) = lo else { continue };
            let hi = snap.unwrap_or(0).max(l0.iter().next_back().copied().unwrap_or(0));
            if let Some(a) = above {
                if hi != a - 1 {
                    continue;
                }
            }
            spans.push((e, lo, hi, snap, l0));
            if lo == 1 {
                break;
            }
            above = Some(lo);
        }
        if spans.is_empty() {
            return if self.epochs.range(..=top).any(|(_, o)| !o.l0.is_empty() || !o.snaps.is_empty()) {
                ChainView::Unrestorable("objects exist but no chain".into())
            } else {
                ChainView::Empty
            };
        }
        if spans.last().unwrap().1 != 1 {
            return ChainView::Unrestorable("the chain does not reach txid 1".into());
        }
        let cut = spans[0].2;
        // Every txid inside the newest span that starts at or below it.
        for t in 1..=cut {
            let s = spans.iter().find(|s| s.1 <= t).unwrap();
            let covered = s.3.is_some_and(|snap| t <= snap) || s.4.contains(&t);
            if !covered {
                return ChainView::Unrestorable(format!("txid {t} is missing from epoch {}", s.0));
            }
        }
        spans.reverse();
        ChainView::Chain(Chain {
            spans: spans.iter().map(|s| (s.0, s.1)).collect(),
            cut,
            bytes: spans.iter().map(|s| s.4.len() as u64 + s.3.map_or(0, |_| 1)).sum(),
        })
    }

    fn assemble(&self, chain: &Chain) -> Result<Vec<(Epoch, Txid)>> {
        let mut out = Vec::with_capacity(chain.cut as usize);
        for t in 1..=chain.cut {
            let (e, _) = chain.spans.iter().rev().find(|(_, lo)| *lo <= t).unwrap();
            let id = self
                .wlog
                .get(e)
                .and_then(|l| l.get(t as usize - 1))
                .ok_or_else(|| anyhow!("epoch {e} has no content at txid {t}"))?;
            out.push(*id);
        }
        Ok(out)
    }

    /// The node a request to `peer` reaches, if it is up and still has the
    /// disk the request is meant for.
    fn follower(&self, peer: &Peer) -> Result<usize> {
        let f = self.node_named(&peer.node).ok_or_else(|| anyhow!("no node {}", peer.node))?;
        if !self.nodes[f].up {
            bail!("follower {} is down", peer.node);
        }
        if !same_disk(peer.disk.as_deref(), &self.nodes[f].disk.to_string()) {
            bail!("follower {} lost its disk", peer.node);
        }
        Ok(f)
    }

    // -- traces ------------------------------------------------------------

    fn emit(&mut self, mut step: Step, cp: bool, fd: bool) {
        if let Some((e, from, to)) = step.ack {
            for t in from..=to {
                self.acked.insert((e, t));
            }
            if step.action == Action::FleetAck {
                self.fleet_acks += 1;
            }
        }
        // The spec's view of the node.
        if let Some(i) = self.node_named(&step.node) {
            let mine = self.mine(i);
            let n = &mut self.nodes[i];
            n.phase = match (&step.action, n.phase) {
                (Action::Acquire | Action::Resume, _) => Phase::Acquired,
                (Action::Restore, _) => Phase::Opening,
                (Action::ProveOpen, _) => {
                    if mine {
                        Phase::Active
                    } else {
                        Phase::Fenced
                    }
                }
                (Action::Prove, p) if !mine && !self.cfg.mutations.skip_ack_reread => {
                    let _ = p;
                    Phase::Fenced
                }
                (Action::Release | Action::Stop | Action::Crash, _) => Phase::Idle,
                (_, p) => p,
            };
        }
        if !self.cfg.trace {
            return;
        }
        step.own = Some(self.own.as_ref().map(|(o, _)| o.clone()).unwrap_or_default());
        if step.own.as_ref().is_some_and(|o| o.epoch == 0) {
            // No record yet: the spec's initial value.
            step.own = Some(Own::default());
        }
        step.acked = Some(self.acked.clone());
        let prefixes: Vec<(Epoch, Prefix)> = self
            .epochs
            .iter()
            .map(|(e, o)| {
                let l0lo = o.l0.iter().next().copied().unwrap_or(0);
                let l0hi = o.l0.iter().next_back().copied().unwrap_or(0);
                (
                    *e,
                    Prefix {
                        l0lo,
                        l0hi,
                        snaps: o.snaps.clone(),
                    },
                )
            })
            .collect();
        step.prefixes = Some(prefixes);
        step.bucket = Some(self.epochs.keys().map(|e| (*e, self.epoch_end(*e))).collect());
        if cp {
            if let Some(mut v) = step.line(Spec::CellPersistence, NONE) {
                open_ended(&mut v, "prefix");
                self.trace_cp.push(v.to_string());
            }
        }
        if fd {
            if let Some(mut v) = step.line(Spec::FleetDurability, NONE) {
                open_ended(&mut v, "bucket");
                self.trace_fd.push(v.to_string());
            }
        }
    }

    // -- invariants ----------------------------------------------------------

    fn check(&mut self) {
        for (e, w) in &self.writers {
            if w.len() > 1 {
                let d = format!("epoch {e} acquired by {w:?}");
                self.violate("OneWriterPerEpoch", d);
                return;
            }
        }
        for i in 0..self.nodes.len() {
            let n = &self.nodes[i];
            if !matches!(n.phase, Phase::Opening | Phase::Active) || !self.mine(i) {
                continue;
            }
            let Some(log) = &n.log else { continue };
            let have: BTreeSet<_> = log.iter().copied().collect();
            if let Some(lost) = self.acked.iter().find(|a| !have.contains(a)) {
                let d = format!("owner {} at epoch {} lacks acknowledged write {lost:?}", n.name, n.epoch);
                self.violate("NoLostAck", d);
                return;
            }
        }
    }
}

/// Mark a logged map as partial: epochs not listed are empty.
fn open_ended(v: &mut Value, key: &str) {
    if let Some(Value::Object(m)) = v.get_mut("state").and_then(|s| s.get_mut(key)) {
        m.insert("...".into(), Value::from(0));
    }
}

// ---------------------------------------------------------------------------
// The environment one node's protocol runs against.
// ---------------------------------------------------------------------------

struct SimEnv {
    w: Rc<RefCell<World>>,
    i: usize,
    me: Me,
    epoch: RefCell<Epoch>,
    /// The last upload re-sent a frame that had already landed.
    reupload: std::cell::Cell<bool>,
}

impl SimEnv {
    fn new(w: Rc<RefCell<World>>, i: usize) -> Self {
        let me = {
            let ww = w.borrow();
            Me {
                node: ww.nodes[i].name.clone(),
                session: ww.nodes[i].session.to_string(),
            }
        };
        SimEnv {
            w,
            i,
            me,
            epoch: RefCell::new(0),
            reupload: std::cell::Cell::new(false),
        }
    }

    /// A store request: scheduling points for latency, then maybe a failure
    /// before it reaches the store, then the effect.
    async fn request(&self) -> Result<()> {
        let extra = self.w.borrow_mut().rng.below(3);
        for _ in 0..=extra {
            yield_now().await;
        }
        let failed = {
            let mut w = self.w.borrow_mut();
            let p = w.cfg.fail;
            w.rng.chance(p)
        };
        if failed {
            bail!("request failed before reaching the store");
        }
        Ok(())
    }

    /// After a mutation landed: maybe its response is lost. The node then
    /// gives up its activation; the step it made is still reported.
    fn lost(&self, step: Option<Action>) -> Result<()> {
        let mut w = self.w.borrow_mut();
        let p = w.cfg.lost;
        if w.rng.chance(p) {
            if let Some(a) = step {
                w.emit(Step::new(a, &self.me.node), true, true);
            }
            bail!("response lost");
        }
        Ok(())
    }

    /// The spec action a CAS performed, for a CAS whose answer was lost (the
    /// protocol never reports it). Settle is the activation's CAS, before
    /// the restore: a node still in `Acquired`. An active cell's follower
    /// change is Reconfigure, even from no followers (all of them were
    /// replaced away).
    fn infer_cas(old: Option<&Own>, new: &Own, phase: Phase) -> Action {
        match old {
            None => Action::Acquire,
            Some(o) if new.epoch > o.epoch => Action::Acquire,
            Some(_) if new.released() => Action::Release,
            Some(_) if phase == Phase::Acquired => Action::Settle,
            Some(_) => Action::Reconfigure,
        }
    }
}

impl Env for SimEnv {
    fn me(&self) -> &Me {
        &self.me
    }
    fn mutations(&self) -> Mutations {
        self.w.borrow().cfg.mutations
    }
    fn now_ms(&self) -> u64 {
        now()
    }
    fn trace(&self, mut step: Step) {
        if step.action == Action::Upload && self.reupload.replace(false) {
            step.stutter = true;
        }
        self.w.borrow_mut().emit(step, true, true);
    }

    async fn own_get(&self) -> Result<Option<(Own, String)>> {
        self.request().await?;
        Ok(self.w.borrow().own.as_ref().map(|(o, t)| (o.clone(), t.to_string())))
    }

    async fn own_create(&self, own: &Own) -> Result<Cas> {
        self.request().await?;
        {
            let mut w = self.w.borrow_mut();
            if w.own.is_some() || own.epoch > w.cfg.max_epoch {
                return Ok(Cas::Conflict);
            }
            w.next_etag += 1;
            let t = w.next_etag;
            w.own = Some((own.clone(), t));
            w.writers.entry(own.epoch).or_default().insert(self.me.node.clone());
            *self.epoch.borrow_mut() = own.epoch;
            w.nodes[self.i].epoch = own.epoch;
        }
        self.lost(Some(Action::Acquire))?;
        Ok(Cas::Applied(self.w.borrow().next_etag.to_string()))
    }

    async fn own_update(&self, etag: &str, own: &Own) -> Result<Cas> {
        self.request().await?;
        let action;
        let tag;
        {
            let mut w = self.w.borrow_mut();
            let Some((cur, t)) = w.own.clone() else { return Ok(Cas::Conflict) };
            if t.to_string() != etag || own.epoch > w.cfg.max_epoch {
                return Ok(Cas::Conflict);
            }
            action = Self::infer_cas(Some(&cur), own, w.nodes[self.i].phase);
            if own.epoch > cur.epoch {
                w.writers.entry(own.epoch).or_default().insert(self.me.node.clone());
                if !cur.released() && cur.node != self.me.node {
                    w.takeovers += 1;
                }
                *self.epoch.borrow_mut() = own.epoch;
                w.nodes[self.i].epoch = own.epoch;
            }
            w.next_etag += 1;
            tag = w.next_etag;
            w.own = Some((own.clone(), tag));
        }
        self.lost(Some(action))?;
        Ok(Cas::Applied(tag.to_string()))
    }

    async fn owner_live(&self, own: &Own) -> Result<bool> {
        self.request().await?;
        let w = self.w.borrow();
        Ok(w.nodes
            .iter()
            .any(|n| n.name == own.node && n.session.to_string() == own.session && n.lease_until > now()))
    }

    async fn any_data(&self) -> Result<bool> {
        self.request().await?;
        Ok(self.w.borrow().epochs.values().any(|o| !o.l0.is_empty() || !o.snaps.is_empty()))
    }

    async fn chain(&self, top: Epoch) -> Result<ChainView> {
        self.request().await?;
        let mut w = self.w.borrow_mut();
        let v = w.chain(top);
        // Only the current owner's view counts: an activation lists above
        // every epoch, and so does GC by the owner. A deposed node's view at
        // its old top may legitimately lie below a newer base.
        if let ChainView::Unrestorable(why) = &v {
            if w.mine(self.i) {
                let d = format!("owner {} found the cell unrestorable at top {top}: {why}", self.me.node);
                w.violate("Restorable", d);
            }
        }
        Ok(v)
    }

    async fn restore(&self, chain: &Chain, paged: bool) -> Result<()> {
        // Reads (and a paged fault-in plan); content checked by assembly.
        self.request().await?;
        let mut w = self.w.borrow_mut();
        let log = w.assemble(chain)?;
        let n = &mut w.nodes[self.i];
        n.log = Some(log);
        n.pinned = if paged { chain.epochs() } else { vec![] };
        Ok(())
    }

    async fn open(&self, epoch: Epoch, how: Opening) -> Result<()> {
        let mut w = self.w.borrow_mut();
        let n = &mut w.nodes[self.i];
        let mut log = match how {
            Opening::Fresh => vec![],
            Opening::Continue { .. } => n.log.take().unwrap_or_default(),
        };
        log.push((epoch, log.len() as Txid + 1));
        n.log = Some(log.clone());
        n.epoch = epoch;
        w.wlog.insert(epoch, log);
        Ok(())
    }

    fn captured(&self) -> Txid {
        self.w.borrow().nodes[self.i].log.as_ref().map_or(0, |l| l.len() as Txid)
    }

    async fn upload(&self, epoch: Epoch, txid: Txid) -> Result<()> {
        self.request().await?;
        {
            let mut w = self.w.borrow_mut();
            let o = w.epochs.entry(epoch).or_default();
            // A frame whose earlier upload landed (its answer was lost).
            self.reupload.set(!o.l0.insert(txid));
            o.newest_ms = now();
        }
        self.lost(Some(Action::Upload))
    }

    async fn snapshot(&self, epoch: Epoch) -> Result<Txid> {
        self.request().await?;
        let t = self.captured();
        {
            let mut w = self.w.borrow_mut();
            let o = w.epochs.entry(epoch).or_default();
            o.snaps.insert(t);
            o.newest_ms = now();
        }
        self.lost(Some(Action::CompactUpload))?;
        Ok(t)
    }

    async fn prune(&self, epoch: Epoch, snap: Txid) -> Result<()> {
        self.request().await?;
        {
            let mut w = self.w.borrow_mut();
            if let Some(o) = w.epochs.get_mut(&epoch) {
                o.l0.retain(|t| *t > snap);
                o.snaps.retain(|t| *t >= snap);
            }
        }
        self.lost(Some(Action::CompactPrune))
    }

    async fn list_epochs(&self) -> Result<Vec<ListedEpoch>> {
        self.request().await?;
        Ok(self
            .w
            .borrow()
            .epochs
            .iter()
            .filter(|(_, o)| !o.l0.is_empty() || !o.snaps.is_empty())
            .map(|(e, o)| ListedEpoch {
                epoch: *e,
                newest_ms: o.newest_ms,
            })
            .collect())
    }

    async fn delete_epoch(&self, epoch: Epoch) -> Result<()> {
        self.request().await?;
        {
            let mut w = self.w.borrow_mut();
            w.epochs.remove(&epoch);
            let victim = (0..w.nodes.len()).find(|&j| {
                let n = &w.nodes[j];
                matches!(n.phase, Phase::Opening | Phase::Active) && n.pinned.contains(&epoch) && w.mine(j)
            });
            if let Some(j) = victim {
                let d = format!("epoch {epoch} deleted while owner {} pages from it", w.nodes[j].name);
                w.violate("PinnedReadable", d);
            }
        }
        self.lost(Some(Action::GCDelete))
    }

    async fn epoch_end(&self, epoch: Epoch) -> Result<Txid> {
        self.request().await?;
        Ok(self.w.borrow().epoch_end(epoch))
    }

    async fn live_nodes(&self) -> Result<Vec<Peer>> {
        self.request().await?;
        let peer = |n: &NodeState| Peer {
            node: n.name.clone(),
            disk: Some(n.disk.to_string()),
        };
        Ok(self.w.borrow().nodes.iter().filter(|n| n.up).map(peer).collect())
    }

    async fn send_frame(&self, follower: &Peer, epoch: Epoch, base: Txid, txid: Txid) -> Result<FrameAnswer> {
        self.request().await?;
        let mut w = self.w.borrow_mut();
        let f = w.follower(follower)?;
        let owner = cytra_logic::fleet::owner_of(&self.me.session);
        match w.nodes[f].follower.accept(epoch, owner, base, txid) {
            Ok(a) => {
                if a.appended {
                    let s = Step::new(
                        Action::StreamFrame {
                            follower: follower.node.clone(),
                        },
                        &self.me.node,
                    );
                    w.emit(s, true, true);
                }
                let p = w.cfg.lost;
                if w.rng.chance(p) {
                    bail!("follower answer lost");
                }
                Ok(FrameAnswer::Held(a.end))
            }
            Err(Refusal::Sealed { .. }) => Ok(FrameAnswer::Sealed),
            Err(Refusal::Gap { end }) => Ok(FrameAnswer::Gap(end)),
        }
    }

    async fn seal(&self, follower: &Peer, epoch: Epoch, seal: bool) -> Result<Option<Fragment>> {
        self.request().await?;
        let mut w = self.w.borrow_mut();
        let f = w.follower(follower)?;
        let cell = &mut w.nodes[f].follower;
        Ok(if seal { cell.seal(epoch) } else { cell.fragments.get(&epoch).copied() })
    }

    async fn recover(&self, follower: &str, epoch: Epoch, frag: Fragment, bucket_end: Txid) -> Result<Txid> {
        self.request().await?;
        let mut w = self.w.borrow_mut();
        let _ = follower;
        if frag.base > bucket_end {
            bail!("the fragment does not continue the bucket");
        }
        let o = w.epochs.entry(epoch).or_default();
        for t in bucket_end + 1..=frag.end {
            o.l0.insert(t);
        }
        o.newest_ms = now();
        Ok(bucket_end.max(frag.end))
    }
}

// ---------------------------------------------------------------------------
// Node drivers
// ---------------------------------------------------------------------------

fn options(cfg: &Config) -> Options {
    Options {
        followers: cfg.followers,
        paged_restore_bytes: if cfg.paged { 0 } else { u64::MAX },
        gc_grace_ms: 0,
    }
}

/// After an activation or a cell step failed: a fenced cell stops; any
/// other failure abandons the activation, which the specs model as a crash
/// of the node's local state (Crash, Restart). A later activation of the
/// same cell either acquires a new epoch or, finding its own unsettled
/// record, resumes it (Resume).
fn give_up(w: &Rc<RefCell<World>>, i: usize, e: &anyhow::Error) {
    let mut ww = w.borrow_mut();
    let name = ww.nodes[i].name.clone();
    let phase = ww.nodes[i].phase;
    match (fenced_at(e), phase) {
        (Some(Stage::ProveOpen | Stage::Prove), Phase::Fenced) => ww.emit(Step::new(Action::Stop, &name), true, false),
        (_, Phase::Idle) => {}
        _ => {
            ww.emit(Step::new(Action::Crash, &name), true, true);
            ww.emit(Step::new(Action::Restart, &name), false, true);
        }
    }
    let n = &mut ww.nodes[i];
    n.log = None;
    n.pinned.clear();
    n.phase = Phase::Idle;
}

async fn renew(w: &Rc<RefCell<World>>, i: usize) {
    yield_now().await;
    let mut ww = w.borrow_mut();
    ww.nodes[i].lease_until = now() + LEASE_MS;
}

async fn driver(w: Rc<RefCell<World>>, i: usize) {
    loop {
        renew(&w, i).await;
        let env = SimEnv::new(w.clone(), i);
        let opts = options(&w.borrow().cfg);
        match protocol::activate(&env, &opts).await {
            Ok(Activated::Remote) => {
                for _ in 0..3 {
                    yield_now().await;
                }
            }
            Ok(Activated::Local(cell)) => {
                if let Err(e) = run_cell(&w, i, &env, *cell, &opts).await {
                    give_up(&w, i, &e);
                }
            }
            Err(e) => give_up(&w, i, &e),
        }
        yield_now().await;
    }
}

async fn run_cell(w: &Rc<RefCell<World>>, i: usize, env: &SimEnv, mut cell: protocol::Cell, opts: &Options) -> Result<()> {
    loop {
        renew(w, i).await;
        let (roll, cfg) = {
            let mut ww = w.borrow_mut();
            (ww.rng.below(100), ww.cfg.clone())
        };
        match roll {
            0..=54 => {
                if env.captured() >= cfg.max_txid {
                    yield_now().await;
                    continue;
                }
                {
                    let mut ww = w.borrow_mut();
                    let n = &mut ww.nodes[i];
                    let log = n.log.as_mut().expect("an active cell has a log");
                    let t = log.len() as Txid + 1;
                    log.push((cell.epoch, t));
                    let l = log.clone();
                    ww.wlog.insert(cell.epoch, l);
                }
                cell.wrote(env);
                cell.make_durable(env).await?;
            }
            55..=62 if cfg.compaction => cell.compact(env).await?,
            63..=70 if cfg.gc => {
                cell.collect(env, opts.gc_grace_ms).await?;
            }
            71..=76 => {
                if cell.paged {
                    cell.hydrated(env);
                    w.borrow_mut().nodes[i].pinned.clear();
                }
            }
            77..=80 if cfg.followers > 0 => {
                // Another node, or (when disks get lost) maybe the same
                // node with the disk it has now.
                let keep = cfg.disk_loss > 0 && w.borrow_mut().rng.below(2) == 0;
                let exclude: Vec<String> = if keep { vec![] } else { cell.ensemble.followers.clone() };
                cell.reconfigure(env, &exclude, cfg.followers).await?;
            }
            81..=86 => {
                cell.release(env).await?;
                let mut ww = w.borrow_mut();
                ww.nodes[i].log = None;
                ww.nodes[i].pinned.clear();
                return Ok(());
            }
            87..=90 => cell.tier(env).await?,
            _ => yield_now().await,
        }
    }
}

// ---------------------------------------------------------------------------
// The run
// ---------------------------------------------------------------------------

pub fn run(seed: u64, cfg: &Config) -> Report {
    NOW.with(|n| n.set(0));
    let w = Rc::new(RefCell::new(World {
        cfg: cfg.clone(),
        rng: Rng::new(seed),
        own: None,
        next_etag: 0,
        epochs: BTreeMap::new(),
        wlog: BTreeMap::new(),
        nodes: (0..cfg.nodes)
            .map(|k| NodeState {
                name: format!("n{}", k + 1),
                up: true,
                session: 1,
                lease_until: 0,
                paused_until: 0,
                follower: FollowerCell::default(),
                disk: 0,
                epoch: 0,
                log: None,
                pinned: vec![],
                phase: Phase::Idle,
            })
            .collect(),
        writers: BTreeMap::new(),
        acked: BTreeSet::new(),
        violation: None,
        step: 0,
        crashes: 0,
        disks_lost: 0,
        fleet_acks: 0,
        takeovers: 0,
        trace_cp: vec![],
        trace_fd: vec![],
    }));
    if cfg.trace {
        let mut ww = w.borrow_mut();
        let mut cp = trace::initial(Spec::CellPersistence, NONE, 0);
        open_ended(&mut cp, "prefix");
        let mut fd = trace::initial(Spec::FleetDurability, NONE, 0);
        open_ended(&mut fd, "bucket");
        ww.trace_cp.push(cp.to_string());
        ww.trace_fd.push(fd.to_string());
    }
    let mut tasks: Vec<Option<Task>> = (0..cfg.nodes).map(|k| Some(Box::pin(driver(w.clone(), k)) as Task)).collect();
    for step in 0..cfg.steps {
        let advance = 1 + w.borrow_mut().rng.below(20);
        NOW.with(|n| n.set(n.get() + advance));
        w.borrow_mut().step = step;
        let k = w.borrow_mut().rng.below(cfg.nodes as u64) as usize;
        let (crash, restart, pause) = {
            let mut ww = w.borrow_mut();
            let c = ww.cfg.clone();
            (ww.rng.chance(c.crash), ww.rng.chance(c.restart), ww.rng.chance(c.pause))
        };
        let up = w.borrow().nodes[k].up;
        if up && crash {
            tasks[k] = None;
            let mut ww = w.borrow_mut();
            ww.crashes += 1;
            let name = ww.nodes[k].name.clone();
            let idle = ww.nodes[k].phase == Phase::Idle;
            ww.emit(Step::new(Action::Crash, &name), !idle, true);
            let n = &mut ww.nodes[k];
            n.up = false;
            n.log = None;
            n.pinned.clear();
            n.phase = Phase::Idle;
            let p = ww.cfg.disk_loss;
            if p > 0 && ww.rng.chance(p) {
                ww.disks_lost += 1;
                let n = &mut ww.nodes[k];
                n.follower = FollowerCell::default();
                n.disk += 1;
                ww.emit(Step::new(Action::LoseDisk, &name), false, true);
            }
            continue;
        }
        if !up {
            if restart {
                let mut ww = w.borrow_mut();
                let name = ww.nodes[k].name.clone();
                ww.emit(Step::new(Action::Restart, &name), false, true);
                let n = &mut ww.nodes[k];
                n.up = true;
                n.session += 1;
                drop(ww);
                tasks[k] = Some(Box::pin(driver(w.clone(), k)));
            }
            continue;
        }
        if pause {
            let mut ww = w.borrow_mut();
            let len = 20 + ww.rng.below(60) as usize;
            ww.nodes[k].paused_until = step + len;
        }
        if w.borrow().nodes[k].paused_until > step {
            continue;
        }
        if let Some(t) = tasks[k].as_mut() {
            if poll_once(t) {
                tasks[k] = None;
            }
        }
        w.borrow_mut().check();
        if w.borrow().violation.is_some() {
            break;
        }
    }
    let ww = w.borrow();
    Report {
        seed,
        violation: ww.violation.clone(),
        steps: ww.step + 1,
        max_epoch: ww.own.as_ref().map_or(0, |(o, _)| o.epoch),
        max_txid: ww.wlog.values().map(|l| l.len() as Txid).max().unwrap_or(0),
        crashes: ww.crashes,
        disks_lost: ww.disks_lost,
        acked: ww.acked.len(),
        fleet_acks: ww.fleet_acks,
        takeovers: ww.takeovers,
        trace_cp: ww.trace_cp.clone(),
        trace_fd: ww.trace_fd.clone(),
    }
}
