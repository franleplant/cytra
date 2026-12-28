//! Deterministic simulation in the test suite: the protocol must keep every
//! promise over many seeds, and each deliberately broken variant must be
//! caught. `CYTRA_DST_SEEDS` raises the seed count (CI soak runs).

use cytra_logic::Mutations;
use cytra_sim::{run, Config};

fn seeds(default: u64) -> u64 {
    std::env::var("CYTRA_DST_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}

fn safe(cfg: Config, n: u64) {
    let (mut acked, mut takeovers, mut fleet) = (0, 0, 0);
    for seed in 0..n {
        let r = run(seed, &cfg);
        if let Some(v) = r.violation {
            panic!("seed {seed}: {} at step {}: {}", v.invariant, v.step, v.detail);
        }
        acked += r.acked;
        takeovers += r.takeovers;
        fleet += r.fleet_acks;
    }
    // The runs must actually exercise the protocol.
    assert!(acked > n as usize * 5, "too few acknowledged writes: {acked}");
    assert!(takeovers > n / 2, "too few takeovers: {takeovers}");
    if cfg.followers > 0 {
        assert!(fleet > n, "too few fleet proofs: {fleet}");
    }
}

#[test]
fn persistence_is_safe() {
    safe(Config::default(), seeds(1500));
}

#[test]
fn paged_persistence_is_safe() {
    safe(Config { paged: true, ..Config::default() }, seeds(1000));
}

#[test]
fn fleet_durability_is_safe() {
    safe(Config { followers: 1, ..Config::default() }, seeds(1000));
    safe(Config { followers: 2, ..Config::default() }, seeds(1000));
}

/// Nodes that come back with an empty disk under their old name. A cell
/// whose followers all lost their disks stays down; none may come up
/// without an acknowledged write.
#[test]
fn losing_follower_disks_never_loses_a_write_silently() {
    let lossy = |followers| Config { followers, disk_loss: 300, ..Config::default() };
    safe(lossy(1), seeds(1000));
    safe(lossy(2), seeds(1000));
}

fn caught(name: &str, cfg: Config, invariant: &str) {
    for seed in 0..20_000 {
        if let Some(v) = run(seed, &cfg).violation {
            assert_eq!(v.invariant, invariant, "{name}: seed {seed}: {}", v.detail);
            return;
        }
    }
    panic!("{name}: no seed found a violation");
}

#[test]
fn every_mutation_is_caught() {
    let base = Config::default();
    let fleet = Config {
        followers: 2,
        compaction: false,
        gc: false,
        ..Config::default()
    };
    let with = |cfg: &Config, f: fn(&mut Mutations)| {
        let mut c = cfg.clone();
        f(&mut c.mutations);
        c
    };
    caught("skip-ack-reread", with(&base, |m| m.skip_ack_reread = true), "NoLostAck");
    // A deposed node deleting an epoch its successor still pages from.
    let paged = Config { paged: true, ..Config::default() };
    caught("skip-gc-reread", with(&paged, |m| m.skip_gc_reread = true), "PinnedReadable");
    // skip-prune-reread is not here: the implementation proves every write
    // before it takes another step, so a deposed node's snapshot never
    // passes its successor's cut and the prune guard is redundant in the
    // code (100,000 seeds find nothing). The spec checks that guard on its
    // own (CellPersistence_BreakPruneReread), where no such ordering holds.
    caught("ack-one-follower", with(&fleet, |m| m.ack_one_follower = true), "NoLostAck");
    caught("recover-without-seal", with(&fleet, |m| m.recover_without_seal = true), "NoLostAck");
    caught("drop-owed", with(&fleet, |m| m.drop_owed = true), "NoLostAck");
    for followers in [1, 2] {
        let lossy = Config { followers, disk_loss: 300, ..fleet.clone() };
        caught("forget-disks", with(&lossy, |m| m.forget_disks = true), "NoLostAck");
    }
}

#[test]
fn a_run_is_a_function_of_its_seed() {
    let cfg = Config { followers: 1, trace: true, ..Config::default() };
    let a = run(42, &cfg);
    let b = run(42, &cfg);
    assert_eq!(a.trace_cp, b.trace_cp);
    assert_eq!(a.trace_fd, b.trace_fd);
}
