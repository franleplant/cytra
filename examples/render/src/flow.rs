//! `RenderJob`: the workflow behind one job.
//!
//!   plan      store the spec in `Job:<id>`, list the job in `Farm:main`
//!   fan-out   one message per tile on the `tiles` queue, centre first
//!   loop      wait for the job's `rendered` event, at most WATCHDOG; then
//!             check: claimed tiles whose consumer has been silent for
//!             OVERDUE (their node died, most likely) go on the `tiles-retry` queue, which
//!             has its own consumers and no backlog; leave the loop
//!             when no tile is missing
//!   assemble  read the tiles, encode a PNG, put it in the RENDERS bucket
//!   finish    record the image in the job
//!
//! Every side effect is in a step, so a replay (after a sleep, a wait, or
//! a failover of the instance's cell) does none of them twice. A step that
//! dies between its side effect and its result runs again: a fan-out or a
//! requeue sent twice makes duplicate messages, which the job drops.
use crate::farm::Listing;
use crate::fractal::Spec;
use crate::protocol::*;
use cytra_sdk::prelude::*;
use cytra_sdk::serde_json::{json, Value};
use std::time::Duration;

/// How long the workflow waits for the `rendered` event before it checks.
const WATCHDOG: Duration = Duration::from_secs(3);
/// A claimed tile whose consumer has shown no sign of life (its claim or a
/// progress report) for this long is presumed lost.
pub const OVERDUE_MS: i64 = 8_000;
/// Give up after this many checks (an hour of watchdog rounds).
const MAX_ROUNDS: u32 = 1200;

fn steady() -> StepConfig {
    StepConfig { retries: RetryPolicy { limit: 30, delay: Duration::from_millis(1000), backoff: Backoff::Constant } }
}

/// Tiles from the centre out, so the middle of the view lands first.
fn centre_out(spec: &Spec) -> Vec<u32> {
    let (c, r) = (spec.cols() as i64, (spec.height / spec.tile) as i64);
    let mut order: Vec<u32> = (0..spec.tiles()).collect();
    // Doubled coordinates keep the centre exact for even grids.
    order.sort_by_key(|&i| {
        let (dx, dy) = (2 * (i as i64 % c) + 1 - c, 2 * (i as i64 / c) + 1 - r);
        (dx * dx + dy * dy, i)
    });
    order
}

/// Send tiles to `queue`: TILES for the fan-out, RETRIES (a queue of its
/// own, so a lost tile does not wait behind every job's backlog) for
/// requeues.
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

        step.do_with("fan-out", steady(), || {
            send_tiles("TILES", &id, &spec, &centre_out(&spec), "fan-out")?;
            Ok(tiles)
        })?;

        let mut round = 0;
        loop {
            round += 1;
            if round > MAX_ROUNDS {
                return Err(err!("job {id} was not rendered after {MAX_ROUNDS} checks"));
            }
            // The event only wakes us early; the check below decides.
            match step.wait_for_event("rendered", RENDERED, WATCHDOG) {
                Ok(_) => {}
                Err(e) if e.is_timeout() => {}
                Err(e) => return Err(e),
            }
            let check: Overdue = step.do_with("check", steady(), || {
                let o: Overdue = job.call_json("overdue", &OVERDUE_MS)?;
                if !o.overdue.is_empty() {
                    let lost: Vec<u32> = o.overdue.iter().map(|(i, _)| *i).collect();
                    send_tiles("RETRIES", &id, &spec, &lost, &format!("requeue {round}"))?;
                    job.call_json::<_, Value>("requeued", &Requeued { round, tiles: o.overdue.clone() })?;
                }
                Ok(o)
            })?;
            if check.missing == 0 {
                break;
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
        Ok(json!({ "image": image.key, "bytes": image.bytes, "hash": image.hash, "tiles": tiles, "checks": round }))
    }
}
