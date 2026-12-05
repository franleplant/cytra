//! Deterministic simulation of rcell's coordination protocol.
//!
//! The protocol code under test is `rcell_logic::protocol`, the same code the
//! node runs. This crate supplies its environment:
//!
//! - a linearizable simulated bucket (own.json with etags, node leases, epoch
//!   prefixes of LTX frames and snapshots),
//! - follower nodes with persisted fragments and seal marks,
//! - a seeded scheduler that interleaves the nodes at every store request,
//! - faults: latency (extra scheduling points), requests that fail before
//!   reaching the store, responses lost after the store applied them (the
//!   node then gives up its activation), crashes at any scheduling point,
//!   pauses long enough for a lease to lapse, and restarts.
//!
//! Ghost state checks the promises after every step: one writer per epoch,
//! no lost acknowledged write (the current owner holds every acknowledged
//! write once it has restored), every cell with data restorable, and a
//! paged owner never losing an object it reads. A run also records JSON
//! Lines traces in the vocabulary of specs/CellPersistence.tla and
//! specs/FleetDurability.tla for `everystate conform`.
//!
//! A run is a pure function of its seed and [`Config`].

mod exec;
mod world;

pub use exec::Rng;
pub use world::{Config, Report, Violation};

/// Run one seeded simulation.
pub fn run(seed: u64, cfg: &Config) -> Report {
    world::run(seed, cfg)
}
