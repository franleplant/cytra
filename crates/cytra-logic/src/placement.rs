//! Placement: which node should own a cell, which cells a node sheds under
//! pressure, and which it hands off to rebalance the fleet.
//!
//! Ownership itself is still taken by conditional write (placement never
//! decides safety, only where a cell is activated). A node that receives a
//! request for a cell nobody owns forwards it to the placement target, which
//! activates it; a node above its share drains idle cells whose target is
//! another node, and the next request activates them there.

use std::hash::{Hash, Hasher};

/// A stable 64-bit score of (cell, node), the same on every node and build.
pub fn rendezvous(cell: &str, node: &str) -> u64 {
    // FNV-1a: deterministic across processes (std's SipHash is keyed).
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in cell.as_bytes().iter().chain([0xffu8].iter()).chain(node.as_bytes()) {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    // Final avalanche (splitmix64), so similar names spread.
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// A live node and its load, as its lease advertises it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct NodeLoad {
    pub node: String,
    pub resident: u32,
    /// The node's resident limit (0: unlimited).
    pub capacity: u32,
}

impl NodeLoad {
    fn full(&self) -> bool {
        self.capacity > 0 && self.resident >= self.capacity
    }
}

/// The node that should activate `cell`: of the two highest rendezvous
/// candidates that are not full, the less loaded (power of two choices:
/// stable for a given fleet, and balanced without coordination). Falls back
/// to the highest candidate when every node is full.
pub fn place<'a>(cell: &str, live: &'a [NodeLoad]) -> Option<&'a NodeLoad> {
    let mut ranked: Vec<&NodeLoad> = live.iter().collect();
    ranked.sort_by_key(|n| std::cmp::Reverse(rendezvous(cell, &n.node)));
    let open: Vec<&NodeLoad> = ranked.iter().copied().filter(|n| !n.full()).take(2).collect();
    match open.as_slice() {
        [] => ranked.first().copied(),
        [one] => Some(one),
        [a, b, ..] => Some(if b.resident < a.resident { b } else { a }),
    }
}

/// A resident cell, as the shedding policy sees it.
#[derive(Clone, Debug)]
pub struct Resident<K> {
    pub key: K,
    pub idle_ms: u64,
    pub memory: u64,
    /// Busy cells (an event running, open streams) are never shed.
    pub busy: bool,
}

/// Cells to evict so the node is within `max_resident` cells and
/// `max_memory` bytes (0: no limit), least recently used first.
pub fn shed<K: Clone>(cells: &[Resident<K>], max_resident: usize, max_memory: u64) -> Vec<K> {
    let mut order: Vec<&Resident<K>> = cells.iter().filter(|c| !c.busy).collect();
    order.sort_by_key(|c| std::cmp::Reverse(c.idle_ms));
    let mut count = cells.len();
    let mut mem: u64 = cells.iter().map(|c| c.memory).sum();
    let mut out = Vec::new();
    for c in order {
        let over_count = max_resident > 0 && count > max_resident;
        let over_mem = max_memory > 0 && mem > max_memory;
        if !over_count && !over_mem {
            break;
        }
        out.push(c.key.clone());
        count -= 1;
        mem = mem.saturating_sub(c.memory);
    }
    out
}

/// Cells this node should hand off to rebalance: only when it holds more
/// than `slack` above the fleet average, only cells idle for at least
/// `min_idle_ms` whose placement target is another node, at most `batch`
/// per round.
pub fn rebalance<K: Clone + AsRef<str>>(
    me: &str,
    live: &[NodeLoad],
    cells: &[Resident<K>],
    slack: f64,
    min_idle_ms: u64,
    batch: usize,
) -> Vec<K> {
    if live.len() < 2 {
        return vec![];
    }
    let total: u32 = live.iter().map(|n| n.resident).sum();
    let avg = total as f64 / live.len() as f64;
    let Some(mine) = live.iter().find(|n| n.node == me) else { return vec![] };
    let excess = mine.resident as f64 - avg * (1.0 + slack);
    if excess < 1.0 {
        return vec![];
    }
    let mut cand: Vec<&Resident<K>> = cells
        .iter()
        .filter(|c| !c.busy && c.idle_ms >= min_idle_ms)
        .filter(|c| place(c.key.as_ref(), live).is_some_and(|t| t.node != me))
        .collect();
    cand.sort_by_key(|c| std::cmp::Reverse(c.idle_ms));
    cand.into_iter().take(batch.min(excess as usize)).map(|c| c.key.clone()).collect()
}

/// A stable hash of anything, for tests and bucketing.
pub fn stable_hash<T: Hash>(t: &T) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    t.hash(&mut h);
    h.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(node: &str, resident: u32, capacity: u32) -> NodeLoad {
        NodeLoad {
            node: node.into(),
            resident,
            capacity,
        }
    }

    #[test]
    fn placement_spreads_cells_and_avoids_full_nodes() {
        let live = [n("a", 0, 0), n("b", 0, 0), n("c", 0, 0)];
        let mut count = std::collections::HashMap::new();
        for i in 0..3000 {
            *count.entry(place(&format!("cell-{i}"), &live).unwrap().node.clone()).or_insert(0) += 1;
        }
        for (_, c) in count {
            assert!((800..1200).contains(&c), "unbalanced: {c}");
        }
        let live = [n("a", 10, 10), n("b", 3, 10)];
        for i in 0..100 {
            assert_eq!(place(&format!("cell-{i}"), &live).unwrap().node, "b");
        }
    }

    #[test]
    fn shedding_is_lru_and_skips_busy_cells() {
        let cells = vec![
            Resident { key: "x", idle_ms: 10, memory: 1, busy: false },
            Resident { key: "y", idle_ms: 500, memory: 1, busy: true },
            Resident { key: "z", idle_ms: 300, memory: 1, busy: false },
        ];
        assert_eq!(shed(&cells, 2, 0), vec!["z"]);
        assert_eq!(shed(&cells, 1, 0), vec!["z", "x"]);
        assert_eq!(shed(&cells, 0, 2), vec!["z"]);
        assert!(shed(&cells, 3, 0).is_empty());
    }

    #[test]
    fn rebalance_hands_off_only_excess_idle_cells_placed_elsewhere() {
        let live = [n("a", 10, 0), n("b", 0, 0)];
        let cells: Vec<Resident<String>> = (0..10)
            .map(|i| Resident { key: format!("cell-{i}"), idle_ms: 60_000, memory: 0, busy: false })
            .collect();
        let out = rebalance("a", &live, &cells, 0.2, 1_000, 100);
        assert!(!out.is_empty() && out.len() <= 4);
        for k in &out {
            assert_eq!(place(k, &live).unwrap().node, "b");
        }
        assert!(rebalance("b", &live, &cells, 0.2, 1_000, 100).is_empty());
    }
}
