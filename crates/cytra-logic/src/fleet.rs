//! Fleet durability: a write is acknowledged when every follower named in
//! own.json holds its frame on disk, without waiting for the bucket.
//!
//! The rules (specs/FleetDurability.tla; each has a pinned counterexample):
//!
//! - write-all: the fleet proof needs every follower of the record
//!   (`BreakAckOne`);
//! - a follower refuses frames of an epoch at or below its persisted seal
//!   mark (`BreakSealCheck`);
//! - recovery seals a follower before reading it (`BreakNoSeal`);
//! - owed recoveries stay in own.json until uploaded (`BreakRecGate`,
//!   see [`crate::ownership::owed_after`]);
//! - followers change only after every frame is proven in the bucket
//!   (`BreakReconfTier`, see [`may_reconfigure`]);
//! - only the disk that was named counts: a follower that lost its disk is
//!   another follower, whatever its name (`BreakDiskId`, see [`Peer`]).
//!
//! The follower side is [`FollowerCell`], the per-cell state a follower node
//! persists. Frames are opaque here (LTX files in the node).

use crate::placement::rendezvous;
use crate::{Disks, Epoch, Mutations, Txid};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// One cell's state on a follower node, persisted before any answer.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FollowerCell {
    /// Highest epoch sealed: appends at or below it are refused forever.
    pub sealed_to: Epoch,
    /// Fragment per epoch: frames `(base, end]` held on disk.
    pub fragments: BTreeMap<Epoch, Fragment>,
    /// Who wrote each epoch's fragment.
    #[serde(default)]
    pub owners: BTreeMap<Epoch, Owner>,
}

/// A node as a follower: its name, and the identity of the disk that holds
/// its frames and seal marks (random, created with the follower store, gone
/// with it).
///
/// Names outlive disks. A node restarted under its name with an empty disk
/// has neither the frames it acknowledged nor its seal marks, and nothing in
/// its answers says so: "no fragment" is also what a follower that was never
/// sent a frame answers. So own.json names the disk too, every request
/// carries it, and a follower with another disk refuses.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Peer {
    pub node: String,
    /// `None` for a follower named by a version without disk identities:
    /// any disk answers for it, as before.
    pub disk: Option<String>,
}

impl Peer {
    pub fn named(node: &str, disks: &Disks) -> Self {
        Peer {
            node: node.to_string(),
            disk: disks.get(node).cloned(),
        }
    }
}

/// Whether a follower whose disk is `actual` may answer a request meant for
/// the disk `named`.
pub fn same_disk(named: Option<&str>, actual: &str) -> bool {
    named.is_none_or(|d| d == actual)
}

/// Frames `(base, end]` of one epoch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fragment {
    pub base: Txid,
    pub end: Txid,
}

/// The owner a fragment's frames came from: its session, hashed. A frame of
/// the same epoch from another session is another incarnation of the cell
/// (a reset bucket, say) and restarts the fragment.
pub type Owner = u64;

/// The [`Owner`] of a node session.
pub fn owner_of(session: &str) -> Owner {
    crate::placement::rendezvous(session, "owner")
}

/// A frame the follower holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Accepted {
    /// The fragment's end after the frame.
    pub end: Txid,
    /// False for a frame it already held (a resend).
    pub appended: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The epoch is sealed: a newer owner recovered it.
    Sealed { sealed_to: Epoch },
    /// The frame does not continue the fragment: send from `end + 1`.
    Gap { end: Txid },
}

impl FollowerCell {
    /// Accept frame `txid` of `epoch`, whose fragment starts at `base` (the
    /// txid the owner proved in the bucket when it named this follower).
    /// A repeated frame is accepted again without changing anything, so an
    /// owner may resend after a lost answer.
    pub fn accept(&mut self, epoch: Epoch, owner: Owner, base: Txid, txid: Txid) -> Result<Accepted, Refusal> {
        if epoch <= self.sealed_to {
            return Err(Refusal::Sealed { sealed_to: self.sealed_to });
        }
        if self.owners.get(&epoch).is_some_and(|o| *o != owner) {
            self.fragments.remove(&epoch);
        }
        self.owners.insert(epoch, owner);
        let f = self.fragments.entry(epoch).or_insert(Fragment { base, end: base });
        // A base above what this follower holds restarts the fragment there:
        // the owner proved everything up to it in the bucket (it reconfigured
        // its followers), so nothing below needs resending.
        if base > f.end {
            *f = Fragment { base, end: base };
        }
        if txid <= f.end {
            return Ok(Accepted { end: f.end, appended: false });
        }
        if txid != f.end + 1 {
            return Err(Refusal::Gap { end: f.end });
        }
        f.end = txid;
        Ok(Accepted { end: f.end, appended: true })
    }

    /// Seal through `epoch` and report the fragment of `epoch`. The seal is
    /// persisted before the answer; from then on no frame of `epoch` (or
    /// older) is accepted, so this answer covers every frame the owner of
    /// `epoch` could ever get acknowledged by this follower.
    pub fn seal(&mut self, epoch: Epoch) -> Option<Fragment> {
        self.sealed_to = self.sealed_to.max(epoch);
        self.fragments.get(&epoch).copied()
    }

    /// Drop fragments the bucket covers: epochs at or below `through`.
    pub fn forget_through(&mut self, through: Epoch) {
        self.fragments.retain(|e, _| *e > through);
        self.owners.retain(|e, _| *e > through);
    }

    /// The bucket holds `epoch` through `txid`: the fragment now starts
    /// there. Returns the frames that may be deleted, `(old base, txid]`.
    pub fn advance(&mut self, epoch: Epoch, txid: Txid) -> Option<(Txid, Txid)> {
        let f = self.fragments.get_mut(&epoch)?;
        let to = txid.min(f.end);
        if to <= f.base {
            return None;
        }
        let freed = (f.base, to);
        f.base = to;
        Some(freed)
    }
}

/// The owner side: confirmations per follower, for one epoch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Ensemble {
    pub followers: Vec<String>,
    /// The fragment base: every txid at or below it is proven in the bucket.
    pub base: Txid,
    pub confirmed: BTreeMap<String, Txid>,
}

impl Ensemble {
    pub fn new(followers: Vec<String>, base: Txid) -> Self {
        Ensemble {
            confirmed: followers.iter().map(|f| (f.clone(), base)).collect(),
            followers,
            base,
        }
    }

    pub fn confirm(&mut self, follower: &str, end: Txid) {
        if let Some(c) = self.confirmed.get_mut(follower) {
            *c = (*c).max(end);
        }
    }

    /// The highest txid the fleet proves: every follower holds it (write-all).
    /// `None` without followers.
    pub fn reach(&self, m: Mutations) -> Option<Txid> {
        let it = self.followers.iter().map(|f| self.confirmed.get(f).copied().unwrap_or(self.base));
        if m.ack_one_follower {
            it.max()
        } else {
            it.min()
        }
    }
}

/// Followers may change only when every captured frame is uploaded and
/// proven in the bucket: the new followers' fragments start there, and the
/// old followers then hold nothing the bucket lacks.
pub fn may_reconfigure(captured: Txid, proven_in_bucket: Txid) -> bool {
    proven_in_bucket >= captured
}

/// Pick up to `k` followers for a cell among live nodes, excluding `me`, by
/// rendezvous hashing on the cell key (stable as nodes come and go).
pub fn choose_followers(cell: &str, me: &str, live: &[Peer], k: usize) -> Vec<Peer> {
    let mut cand: Vec<&Peer> = live.iter().filter(|p| p.node != me).collect();
    cand.sort_by_key(|p| std::cmp::Reverse(rendezvous(cell, &p.node)));
    cand.into_iter().take(k).cloned().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn follower_refuses_sealed_epochs_and_gaps() {
        let mut f = FollowerCell::default();
        assert_eq!(f.accept(3, 1, 10, 11), Ok(Accepted { end: 11, appended: true }));
        assert_eq!(f.accept(3, 1, 10, 13), Err(Refusal::Gap { end: 11 }));
        assert_eq!(f.accept(3, 1, 10, 11), Ok(Accepted { end: 11, appended: false }), "a resend is idempotent");
        assert_eq!(f.seal(3), Some(Fragment { base: 10, end: 11 }));
        assert_eq!(f.accept(3, 1, 10, 12), Err(Refusal::Sealed { sealed_to: 3 }));
        assert_eq!(f.accept(2, 1, 0, 1), Err(Refusal::Sealed { sealed_to: 3 }));
        assert_eq!(f.accept(4, 1, 20, 21).map(|a| a.end), Ok(21));
    }

    #[test]
    fn another_owner_session_restarts_the_fragment() {
        let mut f = FollowerCell::default();
        assert_eq!(f.accept(1, 7, 0, 1).map(|a| a.end), Ok(1));
        assert_eq!(f.accept(1, 7, 0, 2).map(|a| a.end), Ok(2));
        // The bucket was reset: a new incarnation of epoch 1 starts over
        // instead of being told this follower already holds frame 2.
        assert_eq!(f.accept(1, 9, 0, 2), Err(Refusal::Gap { end: 0 }));
        assert_eq!(f.accept(1, 9, 0, 1), Ok(Accepted { end: 1, appended: true }));
    }

    #[test]
    fn a_higher_base_restarts_the_fragment() {
        let mut f = FollowerCell::default();
        assert!(f.accept(3, 1, 9, 10).is_ok());
        // The owner reconfigured: everything through 15 is in the bucket.
        assert_eq!(f.accept(3, 1, 15, 16), Ok(Accepted { end: 16, appended: true }));
        assert_eq!(f.fragments[&3], Fragment { base: 15, end: 16 });
    }

    #[test]
    fn write_all_reach() {
        let mut e = Ensemble::new(vec!["b".into(), "c".into()], 5);
        e.confirm("b", 9);
        assert_eq!(e.reach(Mutations::default()), Some(5));
        e.confirm("c", 7);
        assert_eq!(e.reach(Mutations::default()), Some(7));
        assert_eq!(Ensemble::new(vec![], 5).reach(Mutations::default()), None);
    }

    proptest! {
        /// Whatever the order of appends and seals, a sealed fragment never
        /// grows: everything acknowledged before the seal is in its answer,
        /// and nothing is acknowledged after it.
        #[test]
        fn sealed_fragment_is_final(ops in proptest::collection::vec((0u8..3, 1u64..4, 1u64..8), 0..60)) {
            let mut f = FollowerCell::default();
            let mut sealed: BTreeMap<Epoch, Option<Fragment>> = BTreeMap::new();
            for (op, epoch, txid) in ops {
                match op {
                    0 | 1 => {
                        let r = f.accept(epoch, 1, 0, txid);
                        if let Some(frag) = sealed.iter().filter(|(e, _)| **e >= epoch).map(|(_, v)| v).next() {
                            prop_assert!(r.is_err(), "accepted after a seal");
                            let _ = frag;
                        }
                    }
                    _ => {
                        let got = f.seal(epoch);
                        sealed.entry(epoch).or_insert(got);
                        prop_assert_eq!(got, sealed[&epoch]);
                    }
                }
            }
        }
    }
}
