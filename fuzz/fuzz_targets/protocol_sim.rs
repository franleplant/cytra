//! Coverage-guided schedules: the fuzzer picks the seed, the fleet shape
//! and the fault rates of a deterministic simulation run, and every run
//! must keep every promise (cytra-sim's invariants). A crash here is a
//! seed that `cytra-sim --seed-start` reproduces exactly.
#![no_main]
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use cytra_sim::{run, Config};

#[derive(Arbitrary, Debug)]
struct Input {
    seed: u64,
    nodes: u8,
    followers: u8,
    compaction: bool,
    gc: bool,
    paged: bool,
    crash: u8,
    pause: u8,
    fail: u8,
    lost: u8,
    disk_loss: u16,
}

fuzz_target!(|i: Input| {
    let nodes = 2 + (i.nodes as usize % 3);
    let cfg = Config {
        nodes,
        steps: 1_500,
        followers: i.followers as usize % nodes,
        compaction: i.compaction,
        gc: i.gc,
        paged: i.paged,
        crash: i.crash as u64 % 40,
        pause: i.pause as u64 % 40,
        fail: i.fail as u64 % 200,
        lost: i.lost as u64 % 100,
        disk_loss: i.disk_loss as u64 % 1_000,
        ..Config::default()
    };
    let r = run(i.seed, &cfg);
    if let Some(v) = r.violation {
        panic!("seed {} {cfg:?}: {} at step {}: {}", i.seed, v.invariant, v.step, v.detail);
    }
});
