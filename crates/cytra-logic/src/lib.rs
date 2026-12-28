//! cytra's coordination protocol.
//!
//! Two layers, both free of I/O:
//!
//! - **Decisions** ([`ownership`], [`gc`], [`fleet`], [`placement`],
//!   [`reentry`]): pure functions and small state machines over plain data.
//! - **Orchestration** ([`protocol`]): the order of steps a cell takes (acquire,
//!   recover, restore, prove, compact, collect, release), written once as
//!   async code over the [`env::Env`] trait. The node implements `Env` with the
//!   bucket and celld-ltx; the deterministic simulator (`cytra-sim`)
//!   implements it with a simulated store, injected faults, and a seeded
//!   scheduler. Both run this code.
//!
//! Every step that the TLA+ specifications name (specs/CellPersistence.tla,
//! specs/FleetDurability.tla) is reported through [`env::Env::trace`] as a
//! [`trace::Step`], so a run of either implementation can be checked against
//! the specification with `everystate conform`.

pub mod env;
pub mod fleet;
pub mod gc;
pub mod ownership;
pub mod placement;
pub mod protocol;
pub mod reentry;
pub mod trace;

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type Epoch = u64;
pub type Txid = u64;

/// `cells/<cell>/own.json`.
///
/// `fol` and `recs` are the fleet-durability fields: the followers that hold
/// this epoch's unproven frames, and the older epochs whose followers the
/// current owner must still recover from. A record without them is a cell
/// that uses the bucket proof only.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Own {
    /// Empty when the cell is released.
    pub node: String,
    #[serde(default)]
    pub session: String,
    pub epoch: Epoch,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fol: Vec<String>,
    /// The disk each follower in `fol` was named with (see [`fleet::Peer`]).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub disks: Disks,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recs: Vec<Owed>,
}

/// Follower name to the identity of its disk.
pub type Disks = BTreeMap<String, String>;

impl Own {
    pub fn names(&self, me: &Me, epoch: Epoch) -> bool {
        self.node == me.node && self.session == me.session && self.epoch == epoch
    }
    pub fn released(&self) -> bool {
        self.node.is_empty()
    }
    /// The follower `node` of this epoch, with the disk it was named with.
    pub fn follower(&self, node: &str) -> fleet::Peer {
        fleet::Peer::named(node, &self.disks)
    }
}

/// An epoch whose followers may hold acknowledged frames the bucket lacks.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Owed {
    pub epoch: Epoch,
    pub fol: Vec<String>,
    /// The disks those followers acknowledged frames with. Only these can
    /// answer for the epoch.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub disks: Disks,
}

/// This node, as the ownership record names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Me {
    pub node: String,
    pub session: String,
}

/// Outcome of a conditional write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cas {
    Applied(String),
    Conflict,
}

/// Deliberately broken protocol variants. The simulator turns each on to
/// prove that its checkers detect the fault; production never sets one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Mutations {
    /// Acknowledge after the upload without re-reading own.json.
    pub skip_ack_reread: bool,
    /// Epoch GC deletes without re-reading own.json.
    pub skip_gc_reread: bool,
    /// Compaction snapshots without first proving its uploads, and prunes
    /// without re-reading own.json (both of its fences).
    pub skip_prune_reread: bool,
    /// A fleet ack when any one follower holds the frame.
    pub ack_one_follower: bool,
    /// Recovery reads a follower without sealing it.
    pub recover_without_seal: bool,
    /// A takeover drops owed recoveries.
    pub drop_owed: bool,
    /// Followers are named without their disk, so one that lost its disk
    /// passes for the one that acknowledged.
    pub forget_disks: bool,
}
