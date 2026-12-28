//! What the protocol needs from the world: one cell's view of the bucket,
//! its local replicated database, follower nodes, and a clock.
//!
//! Every method is one indivisible step as the specifications model it (a
//! store request, a local capture). The node implements it with
//! object_store and celld-ltx; the simulator with a simulated store whose
//! requests interleave under a seeded scheduler.

use crate::fleet::{Fragment, Peer};
use crate::gc::ListedEpoch;
use crate::trace::Step;
use crate::{Cas, Epoch, Me, Mutations, Own, Txid};
use anyhow::Result;

/// The restore chain over the epochs at or below some top epoch, oldest
/// span first (EpochChain::build's rule: see specs/CellPersistence.tla,
/// `Walk`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chain {
    /// (epoch, first txid it serves), oldest first.
    pub spans: Vec<(Epoch, Txid)>,
    /// The chain's last txid.
    pub cut: Txid,
    /// Bytes a full restore would download.
    pub bytes: u64,
}

impl Chain {
    pub fn epochs(&self) -> Vec<Epoch> {
        self.spans.iter().map(|(e, _)| *e).collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChainView {
    /// No epoch holds anything.
    Empty,
    Chain(Chain),
    /// Objects exist but no chain restores from txid 1: never serve.
    Unrestorable(String),
}

/// How a new epoch's database starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    /// A fresh database: the first capture is txid 1, a whole snapshot.
    Fresh,
    /// Continue the restored chain: a marker at `cut + 1` opens the epoch.
    Continue { cut: Txid },
}

/// A follower's answer to one frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameAnswer {
    /// Held on disk through this txid.
    Held(Txid),
    /// The epoch is sealed: a newer owner is recovering it.
    Sealed,
    /// The follower's fragment ends here: resend from the next txid.
    Gap(Txid),
}

#[allow(async_fn_in_trait)] // implementations are not Send (celld-ltx), by design
pub trait Env {
    fn me(&self) -> &Me;
    fn mutations(&self) -> Mutations {
        Mutations::default()
    }
    fn now_ms(&self) -> u64;
    /// Report a protocol step (spec vocabulary). Implementations add the
    /// global state they know and write it to a trace, or ignore it.
    fn trace(&self, step: Step);

    // own.json
    async fn own_get(&self) -> Result<Option<(Own, String)>>;
    async fn own_create(&self, own: &Own) -> Result<Cas>;
    async fn own_update(&self, etag: &str, own: &Own) -> Result<Cas>;
    /// Does the record's owner hold a live lease for that session?
    async fn owner_live(&self, own: &Own) -> Result<bool>;
    /// Does the cell have any LTX object at all?
    async fn any_data(&self) -> Result<bool>;

    // The cell's database and its epoch prefixes.
    /// The chain over epochs `<= top`.
    async fn chain(&self, top: Epoch) -> Result<ChainView>;
    /// Restore the local database from `chain`: wholly, or paged (pages
    /// fault in from the chain's objects until hydration completes).
    async fn restore(&self, chain: &Chain, paged: bool) -> Result<()>;
    /// Open the local database for `epoch`.
    async fn open(&self, epoch: Epoch, how: Opening) -> Result<()>;
    /// The last txid captured locally in this epoch.
    fn captured(&self) -> Txid;
    /// PUT frame `txid` of `epoch` into the epoch prefix (unconditional).
    async fn upload(&self, epoch: Epoch, txid: Txid) -> Result<()>;
    /// PUT a snapshot of the whole database into `epoch`; its txid.
    async fn snapshot(&self, epoch: Epoch) -> Result<Txid>;
    /// Delete the L0 frames and older snapshots `snap` covers.
    async fn prune(&self, epoch: Epoch, snap: Txid) -> Result<()>;
    /// Every epoch prefix that holds objects.
    async fn list_epochs(&self) -> Result<Vec<ListedEpoch>>;
    async fn delete_epoch(&self, epoch: Epoch) -> Result<()>;
    /// The last txid of `epoch` the bucket holds contiguously.
    async fn epoch_end(&self, epoch: Epoch) -> Result<Txid>;

    // Followers.
    /// Every node with a live lease, and its follower disk.
    async fn live_nodes(&self) -> Result<Vec<Peer>>;
    /// Stream one frame. A follower whose disk is not `follower`'s must not
    /// accept it (an error).
    async fn send_frame(&self, follower: &Peer, epoch: Epoch, base: Txid, txid: Txid) -> Result<FrameAnswer>;
    /// Seal `epoch` on the follower (persisted before it answers) and return
    /// its fragment of that epoch. With `seal = false`, only read it (the
    /// `BreakNoSeal` mutation). A follower whose disk is not `follower`'s
    /// must not answer (an error): it cannot say what the lost disk held.
    async fn seal(&self, follower: &Peer, epoch: Epoch, seal: bool) -> Result<Option<Fragment>>;
    /// Upload the follower's frames of `epoch` above `bucket_end`, if its
    /// fragment is contiguous with the bucket. Returns the new end.
    async fn recover(&self, follower: &str, epoch: Epoch, frag: Fragment, bucket_end: Txid) -> Result<Txid>;
}
