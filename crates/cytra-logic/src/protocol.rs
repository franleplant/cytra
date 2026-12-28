//! The per-cell protocol, in the order the specifications check it.
//!
//! | step | spec action |
//! | --- | --- |
//! | [`activate`]: CAS own.json to a new epoch | `Acquire` |
//! | [`activate`]: our own unsettled record, left by an abandoned attempt | `Resume` |
//! | seal one follower per owed epoch, upload its fragment | `Seal`, `RecoverUpload` |
//! | CAS own.json: clear owed recoveries, name followers | `Settle` |
//! | restore along the chain, open the epoch | `Restore` |
//! | upload the opener, re-read own.json | `Upload`, `ProveOpen` |
//! | [`Cell::wrote`]: a committed event | `Write` |
//! | [`Cell::make_durable`]: fleet proof raced with the bucket proof | `FleetAck`, `Upload`, `Prove` (followers report `StreamFrame`) |
//! | [`Cell::compact`]: snapshot, re-read, prune | `CompactUpload`, `CompactCheck`, `CompactPrune` |
//! | [`Cell::collect`]: epoch GC | `GCList`, `GCCheck`, `GCDelete` |
//! | [`Cell::reconfigure`]: replace followers | `Reconfigure` |
//! | [`Cell::release`]: idle eviction | `Release` |
//!
//! A step that finds own.json moved fences the cell: it stops without
//! acknowledging anything more (`Fenced`).

use crate::env::{ChainView, Env, FrameAnswer, Opening};
use crate::fleet::{choose_followers, may_reconfigure, Ensemble, Peer};
use crate::ownership::{self, Acquire};
use crate::trace::{Action, Step};
use crate::{gc, Cas, Epoch, Own, Txid};
use anyhow::{anyhow, bail, Result};
use futures_util::future::{select, Either};
use std::pin::pin;

#[derive(Clone, Debug)]
pub struct Options {
    /// Followers per epoch (0: bucket proof only).
    pub followers: usize,
    /// Chains larger than this restore paged.
    pub paged_restore_bytes: u64,
    /// Epoch GC leaves epochs younger than this.
    pub gc_grace_ms: u64,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            followers: 0,
            paged_restore_bytes: 64 << 20,
            gc_grace_ms: 60_000,
        }
    }
}

/// The cell lost ownership or durability: it must stop without
/// acknowledging anything more. `stage` is the step that found out.
#[derive(Debug)]
pub struct Fenced {
    pub stage: Stage,
    pub why: String,
}

/// Where a cell learned it was deposed (the spec action that fenced it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Settle,
    ProveOpen,
    Prove,
    Reconfigure,
}

impl std::fmt::Display for Fenced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "fenced at {:?}: {}", self.stage, self.why)
    }
}
impl std::error::Error for Fenced {}

pub enum Activated {
    /// A live node owns the cell.
    Remote,
    Local(Box<Cell>),
}

/// An active cell's protocol state.
#[derive(Clone, Debug)]
pub struct Cell {
    pub epoch: Epoch,
    /// own.json as this node last wrote it, and its etag.
    pub own: Own,
    pub etag: String,
    /// The first txid of this epoch (1 fresh, cut + 1 continued).
    pub first: Txid,
    /// Frames of this epoch uploaded, in order.
    pub uploaded: Txid,
    /// Frames proven in the bucket (uploaded, then own.json re-read).
    pub proven: Txid,
    /// Frames acknowledged, by either proof.
    pub acked: Txid,
    pub ensemble: Ensemble,
    /// A paged activation still reading its chain.
    pub paged: bool,
    /// The last snapshot this epoch took.
    pub snapshot: Option<Txid>,
    /// Spans of the chain this activation restored from (0: a fresh cell).
    pub chain_len: usize,
}

fn fenced<T>(stage: Stage, why: impl Into<String>) -> Result<T> {
    Err(anyhow!(Fenced { stage, why: why.into() }))
}

pub fn is_fenced(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Fenced>().is_some()
}

/// The stage a fence happened at, if `e` is one.
pub fn fenced_at(e: &anyhow::Error) -> Option<Stage> {
    e.downcast_ref::<Fenced>().map(|f| f.stage)
}

/// Acquire, recover, settle, restore, open, prove the opener.
pub async fn activate<E: Env>(env: &E, opts: &Options) -> Result<Activated> {
    let me = env.me().clone();
    let m = env.mutations();
    // Acquire.
    let mut acquired = None;
    for _ in 0..10 {
        let current = env.own_get().await?;
        // Our own record, still owing recoveries: an earlier activation of
        // this incarnation acquired it and could not finish recovering
        // (a follower did not answer). Resume it rather than acquiring
        // again: nothing is ever written in an unsettled epoch, and a new
        // epoch per retry only advanced the counter (the spec keeps the
        // node `recovering` until its owed epochs are in the bucket).
        if let Some((o, etag)) = &current {
            if o.node == me.node && o.session == me.session && !o.recs.is_empty() && o.fol.is_empty() {
                env.trace(Step::new(Action::Resume, &me.node).own(o));
                acquired = Some((o.clone(), etag.clone()));
                break;
            }
        }
        let any = if current.is_none() { env.any_data().await? } else { false };
        let live = match &current {
            Some((o, _)) if !o.released() && !(o.node == me.node && o.session == me.session) => env.owner_live(o).await?,
            _ => false,
        };
        let decision = ownership::acquire(current.as_ref().map(|(o, _)| o), &me, live, any, m);
        let (own, cas) = match decision {
            Acquire::Remote => return Ok(Activated::Remote),
            Acquire::RecordLost => bail!("ownership record lost: own.json is missing but LTX data exists"),
            Acquire::Create(own) => {
                let cas = env.own_create(&own).await?;
                (own, cas)
            }
            Acquire::Swap(own) => {
                let etag = &current.as_ref().expect("swap needs a record").1;
                let cas = env.own_update(etag, &own).await?;
                (own, cas)
            }
        };
        if let Cas::Applied(etag) = cas {
            env.trace(Step::new(Action::Acquire, &me.node).own(&own));
            acquired = Some((own, etag));
            break;
        }
    }
    let (own, etag) = acquired.ok_or_else(|| anyhow!("ownership record contended"))?;
    let epoch = own.epoch;

    // Recover every owed epoch: seal every follower that answers and upload
    // the longest fragment that continues the bucket. One sealed follower
    // suffices under write-all: every follower holds every acknowledged
    // frame. A follower that lost its disk is not one of them (its answer is
    // an error, see `fleet::Peer`), so a takeover whose followers all lost
    // their disks refuses here instead of serving without those writes.
    for owed in &own.recs {
        let mut answers = Vec::new();
        let mut silent = Vec::new();
        for f in &owed.fol {
            let peer = Peer::named(f, &owed.disks);
            let frag = match env.seal(&peer, owed.epoch, !m.recover_without_seal).await {
                Ok(frag) => frag,
                Err(e) => {
                    silent.push(format!("{f}: {e:#}"));
                    continue;
                }
            };
            env.trace(Step::new(Action::Seal { follower: f.clone() }, &me.node));
            answers.push((f.clone(), frag));
        }
        if answers.is_empty() {
            bail!(
                "epoch {} may hold acknowledged writes only its followers have, and none of them can answer ({})",
                owed.epoch,
                silent.join("; ")
            );
        }
        let end = env.epoch_end(owed.epoch).await?;
        let held: Vec<(String, crate::fleet::Fragment)> =
            answers.into_iter().filter_map(|(f, frag)| frag.map(|g| (f, g))).filter(|(_, g)| g.end > end).collect();
        if !held.is_empty() {
            // Fail closed: frames beyond the bucket that do not continue it
            // mean bucket objects are missing.
            let best = held.iter().filter(|(_, g)| g.base <= end).max_by_key(|(_, g)| g.end);
            let longest = held.iter().map(|(_, g)| g.end).max().unwrap_or(end);
            // A fragment that does not continue the bucket and reaches past
            // every one that does holds frames no upload can place.
            let Some((f, frag)) = best.filter(|(_, g)| g.end >= longest) else {
                bail!("epoch {}: followers hold frames that do not continue the bucket (it ends at {end}): objects are missing", owed.epoch);
            };
            env.recover(f, owed.epoch, *frag, end).await?;
        }
        env.trace(Step::new(Action::Recover, &me.node));
    }

    // Settle: owed recoveries are in the bucket; name this epoch's followers.
    let followers = if opts.followers > 0 {
        let live = env.live_nodes().await.unwrap_or_default();
        choose_followers(&format!("{}@{}", me.node, epoch), &me.node, &live, opts.followers)
    } else {
        vec![]
    };
    let settled = ownership::settle(&own, &followers, m);
    let etag = match env.own_update(&etag, &settled).await? {
        Cas::Applied(etag) => etag,
        Cas::Conflict => {
            env.trace(Step::new(Action::Settle, &me.node));
            return fenced(Stage::Settle, "own.json moved before the activation settled");
        }
    };
    env.trace(Step::new(Action::Settle, &me.node).own(&settled));

    // Restore along the chain below our epoch, then open. The spec's
    // `Restore` reads the bucket at the listing, so it is reported there.
    let view = env.chain(epoch - 1).await?;
    if let ChainView::Unrestorable(why) = view {
        bail!("refusing to serve: {why}");
    }
    env.trace(Step::new(Action::Restore, &me.node));
    let (first, paged, chain_len) = match view {
        ChainView::Chain(chain) => {
            let paged = chain.bytes > opts.paged_restore_bytes;
            env.restore(&chain, paged).await?;
            env.open(epoch, Opening::Continue { cut: chain.cut }).await?;
            (chain.cut + 1, paged, chain.spans.len())
        }
        _ => {
            env.open(epoch, Opening::Fresh).await?;
            (1, false, 0)
        }
    };

    // The opener (snapshot or marker), then the activation proof.
    let mut cell = Cell {
        epoch,
        ensemble: Ensemble::new(settled.fol.clone(), first),
        own: settled,
        etag,
        first,
        uploaded: first - 1,
        proven: first - 1,
        acked: first - 1,
        paged,
        snapshot: None,
        chain_len,
    };
    cell.upload_through(env, first).await?;
    match env.own_get().await? {
        Some((o, _)) if o.names(&me, epoch) => {}
        _ => {
            env.trace(Step::new(Action::ProveOpen, &me.node));
            return fenced(Stage::ProveOpen, "own.json moved before the activation proof");
        }
    }
    cell.proven = cell.uploaded;
    cell.acked = cell.proven;
    env.trace(Step::new(Action::ProveOpen, &me.node));
    Ok(Activated::Local(Box::new(cell)))
}

/// How a write was proven.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Proof {
    Bucket,
    Fleet,
}

impl Cell {
    /// A committed event captured a new txid.
    pub fn wrote<E: Env>(&mut self, env: &E) {
        env.trace(Step::new(Action::Write, &env.me().node));
    }

    async fn upload_through<E: Env>(&mut self, env: &E, to: Txid) -> Result<()> {
        while self.uploaded < to {
            let t = self.uploaded + 1;
            env.upload(self.epoch, t).await?;
            self.uploaded = t;
            env.trace(Step::new(Action::Upload, &env.me().node));
        }
        Ok(())
    }

    /// The bucket proof: upload every captured frame, then re-read own.json.
    pub async fn prove_bucket<E: Env>(&mut self, env: &E) -> Result<Txid> {
        let to = env.captured();
        self.upload_through(env, to).await?;
        self.reread_and_ack(env).await
    }

    async fn reread_and_ack<E: Env>(&mut self, env: &E) -> Result<Txid> {
        let me = env.me().clone();
        let mine = matches!(env.own_get().await?, Some((o, _)) if o.names(&me, self.epoch));
        if !mine && !env.mutations().skip_ack_reread {
            env.trace(Step::new(Action::Prove, &me.node));
            return fenced(Stage::Prove, "own.json moved: the bucket proof failed");
        }
        let from = self.first;
        self.proven = self.uploaded;
        self.acked = self.acked.max(self.proven);
        env.trace(Step::new(Action::Prove, &me.node).ack(self.epoch, from, self.proven));
        Ok(self.proven)
    }

    /// Stream frames to every follower up to `to`; the highest txid every
    /// follower holds, or `None` when the fleet cannot prove it.
    async fn prove_fleet<E: Env>(&self, env: &E, to: Txid) -> Result<Option<(Ensemble, Txid)>> {
        let mut ens = self.ensemble.clone();
        if ens.followers.is_empty() {
            return Ok(None);
        }
        for f in ens.followers.clone() {
            let peer = self.own.follower(&f);
            let mut next = ens.confirmed.get(&f).copied().unwrap_or(ens.base) + 1;
            while next <= to {
                match env.send_frame(&peer, self.epoch, ens.base, next).await {
                    // The follower reports its own append (`StreamFrame`) when
                    // it happens; an answer may be lost after it.
                    Ok(FrameAnswer::Held(end)) => {
                        ens.confirm(&f, end);
                        next = end + 1;
                    }
                    Ok(FrameAnswer::Gap(end)) if end + 1 < next => next = end + 1,
                    // Sealed, unreachable, or confused: the fleet cannot prove
                    // this write. The bucket proof still can.
                    _ => return Ok(None),
                }
            }
            if env.mutations().ack_one_follower {
                // The broken variant: one follower holding it is enough.
                return Ok(Some((ens, to)));
            }
        }
        let reach = ens.reach(env.mutations()).unwrap_or(ens.base);
        Ok((reach >= to).then_some((ens, reach)))
    }

    /// Make everything captured so far durable before anything that reveals
    /// it leaves. With followers, the fleet proof races the bucket proof and
    /// the first to succeed acknowledges; a fleet ack leaves the upload to
    /// [`Cell::tier`].
    pub async fn make_durable<E: Env>(&mut self, env: &E) -> Result<Proof> {
        let to = env.captured();
        if to <= self.acked {
            return Ok(Proof::Bucket);
        }
        if self.ensemble.followers.is_empty() {
            self.prove_bucket(env).await?;
            return Ok(Proof::Bucket);
        }
        enum Outcome {
            Fleet(Ensemble, Txid),
            Bucket(Result<Txid>),
        }
        let mut bucket_side = self.clone();
        let outcome = {
            let fleet = pin!(self.prove_fleet(env, to));
            let bucket = pin!(bucket_side.prove_bucket(env));
            match select(fleet, bucket).await {
                Either::Left((Ok(Some((ens, reach))), _)) => Outcome::Fleet(ens, reach),
                Either::Left((Ok(None) | Err(_), bucket)) => Outcome::Bucket(bucket.await),
                // The bucket failed (an outage, a throttle): the fleet may
                // still prove the write. A fence is final, though.
                Either::Right((Err(e), fleet)) if !is_fenced(&e) => match fleet.await {
                    Ok(Some((ens, reach))) => Outcome::Fleet(ens, reach),
                    _ => Outcome::Bucket(Err(e)),
                },
                Either::Right((r, _)) => Outcome::Bucket(r),
            }
        };
        // Uploads the bucket side finished count either way (a cancelled
        // upload never reported completion and is simply sent again).
        self.absorb(&bucket_side);
        match outcome {
            Outcome::Fleet(ens, reach) => {
                self.ensemble = ens;
                self.acked = self.acked.max(reach);
                env.trace(Step::new(Action::FleetAck, &env.me().node).ack(self.epoch, self.first, reach));
                Ok(Proof::Fleet)
            }
            Outcome::Bucket(r) => r.map(|_| Proof::Bucket),
        }
    }

    fn absorb(&mut self, other: &Cell) {
        self.uploaded = self.uploaded.max(other.uploaded);
        self.proven = self.proven.max(other.proven);
        self.acked = self.acked.max(other.acked);
    }

    /// Upload and prove whatever the fleet acknowledged ahead of the bucket.
    pub async fn tier<E: Env>(&mut self, env: &E) -> Result<()> {
        if env.captured() > self.proven {
            self.prove_bucket(env).await?;
        }
        Ok(())
    }

    /// Snapshot the whole database into our epoch, re-read own.json, then
    /// prune what the snapshot covers. Never while paged reads continue.
    pub async fn compact<E: Env>(&mut self, env: &E) -> Result<()> {
        if self.paged {
            return Ok(());
        }
        // The snapshot covers exactly what is uploaded, and the tier's proof
        // is a second fence: a deposed cell stops here before it snapshots.
        // (The mutation removes both guards.)
        if !env.mutations().skip_prune_reread {
            self.tier(env).await?;
        }
        let me = env.me().clone();
        let snap = env.snapshot(self.epoch).await?;
        env.trace(Step::new(Action::CompactUpload, &me.node));
        let mine = matches!(env.own_get().await?, Some((o, _)) if o.names(&me, self.epoch));
        env.trace(Step::new(Action::CompactCheck, &me.node));
        if !mine && !env.mutations().skip_prune_reread {
            // Deposed: prune nothing. The next proof fences the cell.
            return Ok(());
        }
        env.prune(self.epoch, snap).await?;
        self.snapshot = Some(snap);
        env.trace(Step::new(Action::CompactPrune, &me.node));
        Ok(())
    }

    /// A paged activation's background fill completed.
    pub fn hydrated<E: Env>(&mut self, env: &E) {
        if self.paged {
            self.paged = false;
            env.trace(Step::new(Action::Hydrate, &env.me().node));
        }
    }

    /// Epoch GC: plan over the chain that includes our epoch, re-read
    /// own.json, delete. Returns the epochs deleted.
    pub async fn collect<E: Env>(&mut self, env: &E, grace_ms: u64) -> Result<Vec<Epoch>> {
        let me = env.me().clone();
        let ChainView::Chain(chain) = env.chain(self.epoch).await? else { return Ok(vec![]) };
        let listed = env.listed_or_empty().await;
        let Some(delete) = gc::plan(self.epoch, &chain.epochs(), &listed, self.paged, env.now_ms(), grace_ms) else {
            return Ok(vec![]);
        };
        env.trace(Step::new(Action::GCList, &me.node));
        let mine = matches!(env.own_get().await?, Some((o, _)) if o.names(&me, self.epoch));
        env.trace(Step::new(Action::GCCheck, &me.node));
        if !mine && !env.mutations().skip_gc_reread {
            // Deposed: delete nothing. The next proof fences the cell.
            return Ok(vec![]);
        }
        for e in &delete {
            env.delete_epoch(*e).await?;
            env.trace(Step::new(Action::GCDelete, &me.node));
        }
        Ok(delete)
    }

    /// Whether own.json still names the followers as `live` has them: each
    /// alive, with the disk it was named with.
    pub fn followers_stand(&self, live: &[Peer]) -> bool {
        self.own.fol.iter().all(|f| live.contains(&self.own.follower(f)))
    }

    /// Replace the followers (one stopped answering, or came back with
    /// another disk). Every frame is first
    /// proven in the bucket, so the old followers hold nothing it lacks and
    /// the new ones start empty at its end.
    pub async fn reconfigure<E: Env>(&mut self, env: &E, exclude: &[String], k: usize) -> Result<()> {
        self.tier(env).await?;
        if !may_reconfigure(env.captured(), self.proven) {
            bail!("frames remain unproven; cannot change followers");
        }
        let me = env.me().clone();
        let live: Vec<Peer> = env
            .live_nodes()
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|p| !exclude.contains(&p.node))
            .collect();
        let fol = choose_followers(&format!("{}@{}", me.node, self.epoch), &me.node, &live, k);
        let next = ownership::with_followers(&self.own, &fol, env.mutations());
        if next == self.own {
            return Ok(());
        }
        match env.own_update(&self.etag, &next).await {
            Ok(Cas::Applied(etag)) => {
                self.etag = etag;
                self.ensemble = Ensemble::new(next.fol.clone(), self.proven);
                self.own = next;
                env.trace(Step::new(Action::Reconfigure, &me.node).own(&self.own));
                Ok(())
            }
            Ok(Cas::Conflict) => {
                env.trace(Step::new(Action::Reconfigure, &me.node));
                fenced(Stage::Reconfigure, "own.json moved before reconfiguring followers")
            }
            // The write may have landed: own.json may name followers this
            // cell no longer streams to. Never fleet-ack again; stop.
            Err(e) => fenced(Stage::Reconfigure, format!("the follower change may or may not have applied: {e:#}")),
        }
    }

    /// Idle eviction: every frame uploaded and proven, then release by CAS.
    pub async fn release<E: Env>(&mut self, env: &E) -> Result<()> {
        self.tier(env).await?;
        let rel = ownership::released(&self.own);
        let applied = matches!(env.own_update(&self.etag, &rel).await?, Cas::Applied(_));
        let mut step = Step::new(Action::Release, &env.me().node);
        if applied {
            step = step.own(&rel);
        }
        env.trace(step);
        Ok(())
    }
}

trait ListedOrEmpty {
    async fn listed_or_empty(&self) -> Vec<gc::ListedEpoch>;
}
impl<E: Env> ListedOrEmpty for E {
    async fn listed_or_empty(&self) -> Vec<gc::ListedEpoch> {
        self.list_epochs().await.unwrap_or_default()
    }
}
