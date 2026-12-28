//! `cytra-sim`: run seeded simulations of cytra's coordination protocol.
//!
//!   cytra-sim --seeds 10000                      # safety over many seeds
//!   cytra-sim --seeds 1 --seed-start 42 --trace-dir out/   # traces of one run
//!   cytra-sim --mutation skip-ack-reread --seeds 2000      # must find a violation

use clap::Parser;
use cytra_logic::Mutations;
use cytra_sim::{run, Config};
use std::path::PathBuf;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value_t = 1000)]
    seeds: u64,
    #[arg(long, default_value_t = 0)]
    seed_start: u64,
    #[arg(long, default_value_t = 3)]
    nodes: usize,
    #[arg(long, default_value_t = 3000)]
    steps: usize,
    #[arg(long, default_value_t = 0)]
    followers: usize,
    #[arg(long)]
    no_compaction: bool,
    #[arg(long)]
    no_gc: bool,
    #[arg(long)]
    paged: bool,
    /// Per-mille chance that a crash also loses the node's disk.
    #[arg(long, default_value_t = 0)]
    disk_loss: u64,
    /// One of: skip-ack-reread, skip-gc-reread, skip-prune-reread,
    /// ack-one-follower, recover-without-seal, drop-owed, forget-disks.
    #[arg(long)]
    mutation: Option<String>,
    /// Write <seed>.cp.jsonl and <seed>.fd.jsonl traces here.
    #[arg(long)]
    trace_dir: Option<PathBuf>,
}

fn mutation(name: &str) -> Mutations {
    let mut m = Mutations::default();
    match name {
        "skip-ack-reread" => m.skip_ack_reread = true,
        "skip-gc-reread" => m.skip_gc_reread = true,
        "skip-prune-reread" => m.skip_prune_reread = true,
        "ack-one-follower" => m.ack_one_follower = true,
        "recover-without-seal" => m.recover_without_seal = true,
        "drop-owed" => m.drop_owed = true,
        "forget-disks" => m.forget_disks = true,
        other => panic!("unknown mutation {other}"),
    }
    m
}

fn main() {
    let a = Args::parse();
    let cfg = Config {
        nodes: a.nodes,
        steps: a.steps,
        followers: a.followers,
        compaction: !a.no_compaction,
        gc: !a.no_gc,
        paged: a.paged,
        disk_loss: a.disk_loss,
        mutations: a.mutation.as_deref().map(mutation).unwrap_or_default(),
        trace: a.trace_dir.is_some(),
        ..Config::default()
    };
    let (mut acked, mut fleet, mut takeovers, mut crashes, mut disks) = (0, 0, 0, 0, 0);
    for seed in a.seed_start..a.seed_start + a.seeds {
        let r = run(seed, &cfg);
        acked += r.acked;
        fleet += r.fleet_acks;
        takeovers += r.takeovers;
        crashes += r.crashes;
        disks += r.disks_lost;
        if let Some(dir) = &a.trace_dir {
            std::fs::create_dir_all(dir).unwrap();
            std::fs::write(dir.join(format!("{seed}.cp.jsonl")), r.trace_cp.join("\n") + "\n").unwrap();
            std::fs::write(dir.join(format!("{seed}.fd.jsonl")), r.trace_fd.join("\n") + "\n").unwrap();
            println!("seed {seed}: max_epoch={} max_txid={} crashes={}", r.max_epoch, r.max_txid, r.crashes);
        }
        if let Some(v) = r.violation {
            println!("VIOLATION seed={seed} step={} {}: {}", v.step, v.invariant, v.detail);
            std::process::exit(1);
        }
    }
    println!(
        "{} seeds, no violation; {acked} writes acknowledged ({fleet} fleet proofs), {takeovers} takeovers, {crashes} crashes, {disks} disks lost",
        a.seeds
    );
}
