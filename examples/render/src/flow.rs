//! `RenderJob`: the workflow behind one job.
//!
//!   plan      store the spec in `Job:<id>`, list the job in `Farm:main`
//!   loop      a `dispatch` step: ask the job which tiles to send (never-sent
//!             ones up to WINDOW, centre first, and lost ones), send them,
//!             record them; leave the loop when no tile is missing; else
//!             wait for the job's `rendered` event, at most ROUND
//!   assemble  read the tiles, encode a PNG, put it in the RENDERS bucket
//!   finish    record the image in the job
//!
//! Each job keeps at most WINDOW tiles sent and not stored, so the jobs
//! running at once share the farm instead of queueing behind each other.
//! A tile is lost when its consumer has been silent for DEAD and so has its
//! node: no beat at `Beats:main`, or nothing from that node in this job
//! while other nodes are heard (consumers report progress to the job and
//! beat to `Beats:main` every second while they render, so this is a dead
//! node); when its
//! consumer has been silent for SILENT though its node beats (on a loaded
//! machine, a job's cell can miss a live consumer for a few seconds, so
//! this waits longer); or when nobody has claimed it for UNCLAIMED (its
//! message was dropped). Fresh tiles go on the `tiles` queue; lost ones on
//! `tiles-retry`, which has its own consumers, so they do not wait.
//!
//! Every side effect is in a step, so a replay (after a wait, or a failover
//! of the instance's cell) does none of them twice. A step that dies
//! between sending and recording sends again: duplicate messages, which the
//! job drops.
use crate::farm::Listing;
use crate::fractal::Spec;
use crate::protocol::*;
use cytra_sdk::prelude::*;
use cytra_sdk::serde_json::{json, Value};
use std::time::Duration;

/// How long the workflow waits between dispatch rounds (the `rendered`
/// event ends the wait early).
const ROUND: Duration = Duration::from_secs(1);
/// Tiles a job keeps sent and not stored at once.
const WINDOW: u32 = 8;
/// A claimed tile whose consumer and node have both been silent this long
/// is lost: its node is gone.
pub const DEAD_MS: i64 = 2_500;
/// A claimed tile whose consumer has been silent this long is lost, even
/// though its node still beats.
pub const SILENT_MS: i64 = 8_000;
/// A sent tile nobody has claimed for this long is lost. Longer than a
/// queue lease (32 s): a message leased to a node that died before it
/// claimed the tile comes back on its own when the lease expires, and
/// resending it sooner only adds duplicates.
pub const UNCLAIMED_MS: i64 = 60_000;
/// Give up after this many rounds (half an hour).
const MAX_ROUNDS: u32 = 1800;

fn steady() -> StepConfig {
    StepConfig { retries: RetryPolicy { limit: 30, delay: Duration::from_millis(1000), backoff: Backoff::Constant } }
}

fn send_tiles(queue: &str, job: &str, spec: &Spec, tiles: &[u32], why: &str) -> Result<()> {
    for chunk in tiles.chunks(50) {
        let batch = chunk
            .iter()
            .map(|&i| SendRequest::json(&TileMsg { job: job.to_string(), i, spec: spec.clone(), why: why.to_string() }))
            .collect::<Result<Vec<_>>>()?;
        Queue::new(queue).send_batch(batch)?;
    }
    Ok(())
}

pub struct RenderJob;

impl WorkflowEntrypoint for RenderJob {
    fn new() -> Self {
        RenderJob
    }

    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<Value> {
        let spec: Spec = event.payload_json()?;
        let id = event.instance_id.clone();
        let job = actor("Job", id.as_str());

        let tiles: u32 = step.do_with("plan", steady(), || {
            spec.validate()?;
            let n: u32 = job.call_json("init", &spec)?;
            let listing = Listing { id: id.clone(), title: spec.title.clone(), by: spec.by.clone(), tiles: n };
            actor("Farm", "main").call_json::<_, Value>("add", &listing)?;
            Ok(n)
        })?;

        let mut round = 0;
        let mut requeued = 0;
        loop {
            round += 1;
            if round > MAX_ROUNDS {
                return Err(err!("job {id} was not rendered after {MAX_ROUNDS} rounds"));
            }
            let r: Round = step.do_with("dispatch", steady(), || {
                let req = RoundReq { window: WINDOW, dead_ms: DEAD_MS, silent_ms: SILENT_MS, unclaimed_ms: UNCLAIMED_MS };
                let r: Round = job.call_json("round", &req)?;
                if !r.fresh.is_empty() {
                    send_tiles("TILES", &id, &spec, &r.fresh, "fan-out")?;
                }
                if !r.lost.is_empty() {
                    let lost: Vec<u32> = r.lost.iter().map(|(i, _, _)| *i).collect();
                    send_tiles("RETRIES", &id, &spec, &lost, &format!("requeue {round}"))?;
                }
                if !r.fresh.is_empty() || !r.lost.is_empty() {
                    job.call_json::<_, Value>("sent", &Sent { round, fresh: r.fresh.clone(), lost: r.lost.clone() })?;
                }
                Ok(r)
            })?;
            requeued += r.lost.len();
            if r.missing == 0 {
                break;
            }
            // The event only ends the wait early; the next round decides.
            match step.wait_for_event("rendered", RENDERED, ROUND) {
                Ok(_) => {}
                Err(e) if e.is_timeout() => {}
                Err(e) => return Err(e),
            }
        }

        let image: Assembled = step.do_with("assemble", steady(), || {
            let px = job.call("pixels", b"")?;
            let png = crate::png::encode(spec.width, spec.height, &px);
            let key = format!("renders/{id}.png");
            Bucket::new("RENDERS").put(&key, &png)?;
            Ok(Assembled { key, bytes: png.len(), hash: format!("{:016x}", crate::fractal::fnv64(&px)) })
        })?;
        step.do_with("finish", steady(), || job.call_json::<_, Value>("finish", &image))?;
        Ok(json!({ "image": image.key, "bytes": image.bytes, "hash": image.hash, "tiles": tiles, "rounds": round, "requeued": requeued }))
    }
}
