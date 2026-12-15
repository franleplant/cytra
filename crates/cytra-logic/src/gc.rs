//! Which superseded epoch prefixes an owner may delete.
//!
//! Adapted from celld's `crates/logic/epoch_gc.rs` (Copyright 2026 Deno Land
//! Inc., Apache-2.0); the rules are the same, the bundle bookkeeping is not
//! carried over.
//!
//! A restore reads only the epochs of its chain: it walks down from the
//! newest epoch and stops at the first span that opens at txid 1, the base.
//! Epochs below the base are never read again. The owner deletes nothing
//! until the chain's newest span is its own epoch: that proves its own opener
//! (a txid-1 snapshot or a continuation marker) is listed, so any successor
//! lists it too and restores from a base at or above this one. The caller
//! re-reads own.json after planning and before deleting; that order is the
//! fence (spec: `GCList`, `GCCheck`, `GCDelete`; the pinned counterexamples
//! `BreakGCReread`, `BreakGCPinned`).
//!
//! Every uncertain fact keeps the epoch: a leak costs bytes, a wrong delete
//! makes a cell unrestorable.

use crate::Epoch;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListedEpoch {
    pub epoch: Epoch,
    /// Upload time of the epoch's newest object.
    pub newest_ms: u64,
}

/// Epoch prefixes to delete, ascending, or `None` when nothing may be
/// decided yet.
///
/// `chain` is the restore chain over every listed epoch including our own,
/// oldest first. `pinned_reads` is true while a paged activation still reads
/// objects of the chain it built. An epoch is deleted only when it is below
/// the base, is neither our epoch nor the one before it, and its newest
/// object is at least `grace_ms` old (both margins against a lagging
/// listing; the re-read is the safety argument).
pub fn plan(own_epoch: Epoch, chain: &[Epoch], listed: &[ListedEpoch], pinned_reads: bool, now_ms: u64, grace_ms: u64) -> Option<Vec<Epoch>> {
    if pinned_reads || chain.last() != Some(&own_epoch) {
        return None;
    }
    let base = *chain.first()?;
    let mut delete: Vec<Epoch> = listed
        .iter()
        .filter(|l| l.epoch < base && l.epoch + 1 < own_epoch)
        .filter(|l| now_ms.saturating_sub(l.newest_ms) >= grace_ms)
        .map(|l| l.epoch)
        .collect();
    delete.sort_unstable();
    (!delete.is_empty()).then_some(delete)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn l(epoch: Epoch) -> ListedEpoch {
        ListedEpoch { epoch, newest_ms: 0 }
    }

    #[test]
    fn deletes_only_below_the_base_when_own_epoch_tops_the_chain() {
        let listed = [l(1), l(2), l(3), l(4), l(5)];
        assert_eq!(plan(5, &[3, 4, 5], &listed, false, 10_000, 1_000), Some(vec![1, 2]));
        // Our epoch is not the chain top: nothing.
        assert_eq!(plan(5, &[3, 4], &listed, false, 10_000, 1_000), None);
        // A paged activation still reads its chain: nothing.
        assert_eq!(plan(5, &[3, 4, 5], &listed, true, 10_000, 1_000), None);
        // The epoch right below ours is kept.
        assert_eq!(plan(3, &[3], &[l(1), l(2), l(3)], false, 10_000, 1_000), Some(vec![1]));
        // Too recent: kept.
        assert_eq!(plan(5, &[3, 4, 5], &listed, false, 500, 1_000), None);
    }
}
