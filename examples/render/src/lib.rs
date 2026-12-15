//! Tessera, a render farm on cytra. A job renders a Mandelbrot view in
//! tiles: a workflow fans the tiles out on a queue, consumers on every node
//! render them in wasm, and the job's cell stores each tile once and streams
//! it to the job's viewers as it lands.
//!
//!   Job:<id>       the tiles, the delivery log, the viewers' WebSockets
//!   Farm:main      the list of jobs
//!   RenderJob      the workflow of one job (src/flow.rs)
//!   queue tiles    one message per tile, consumed below
//!
//! Routes (everything else is a static asset):
//!   POST /api/jobs[?id=<id>]       a Spec as JSON -> {id}
//!   GET  /api/jobs                 the list, newest first
//!   GET  /api/jobs/<id>            the job's state and its workflow's status
//!   GET  /api/jobs/<id>/log        every tile and delivery event
//!   GET  /api/jobs/<id>/ws         WebSocket: tiles as they land
//!   GET  /api/jobs/<id>/image.png  the assembled image, once done
//!   GET  /api/jobs/<id>/tile/<i>   one tile's RGB bytes
//!
//! There is no authentication.
mod farm;
mod flow;
mod fractal;
mod job;
mod png;
mod protocol;

use protocol::*;
use cytra_sdk::prelude::*;
use cytra_sdk::serde_json::{self, json, Value};

fn valid_id(id: &str) -> bool {
    (1..=48).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn forward(id: &str, mut req: Request, rest: &[&str]) -> Result<Response> {
    req.url = format!("/{}", rest.join("/"));
    actor("Job", id).fetch(req)
}

fn submit(req: &Request) -> Result<Response> {
    let spec: fractal::Spec = match req.json() {
        Ok(s) => s,
        Err(e) => return Ok(Response::new(400, format!("bad spec: {e}"))),
    };
    if let Err(e) = spec.validate() {
        return Ok(Response::new(400, e.0));
    }
    let id = match req.query("id") {
        Some(id) if valid_id(&id) => id,
        Some(_) => return Ok(Response::new(400, "id must be 1-48 of a-z 0-9 -")),
        None => format!("j{:x}-{:04x}", now_ms(), fractal::fnv64(&req.body) & 0xffff),
    };
    match Workflow::new("RENDER").create(Some(&id), &spec) {
        Ok(inst) => Response::json(&json!({ "id": inst.id })),
        Err(e) => Ok(Response::new(409, e.0)),
    }
}

fn status(id: &str) -> Result<Response> {
    let wf = match Workflow::new("RENDER").get(id).and_then(|w| w.status()) {
        Ok(s) => json!({ "status": s.status.as_str(), "error": s.error, "output": s.output }),
        Err(e) => return Ok(Response::new(404, e.0)),
    };
    let r = actor("Job", id).fetch(Request::get("/summary"))?;
    let job: Value = if r.status == 200 { r.json_body()? } else { Value::Null };
    Response::json(&json!({ "id": id, "workflow": wf, "job": job }))
}

/// Tell `Beats:main` this node is alive. Best effort: a beat that fails
/// (the cell failing over) only makes the node look silent for a moment,
/// and the watchdog then waits longer before it calls a tile lost.
fn beat(node: &str) {
    if let Err(e) = actor("Beats", "main").call_json::<_, Value>("beat", &node) {
        log::warn(format!("beat: {e}"));
    }
}

/// Render one tile: claim it, render it, submit it. The job decides what
/// is a duplicate; a failed call leaves the message to be retried.
fn render(m: &QueueMessage, node: &str) -> Result<()> {
    let t: TileMsg = m.json()?;
    let job = actor("Job", t.job.as_str());
    let claim = Claim { i: t.i, node: node.to_string(), msg: m.id.clone(), attempt: m.attempts };
    let c: Value = job.call_json("claim", &claim)?;
    if c["done"] == true {
        return Ok(());
    }
    let started = now_ms();
    beat(node);
    // Report progress every PROGRESS_MS, checked every BAND rows: the
    // workflow presumes a tile lost when its consumer goes quiet, not when
    // it is merely slow. Each report is a durable event in the job's cell,
    // so not more often. A report answered `done` (another consumer stored
    // the tile) stops the render.
    let mut last = started;
    let mut done = false;
    let rendered = fractal::render_tile_bands(&t.spec, t.i, BAND, |rows| {
        if now_ms() - last < PROGRESS_MS {
            return Ok(());
        }
        last = now_ms();
        beat(node);
        let p = Progress { i: t.i, node: node.to_string(), msg: m.id.clone(), attempt: m.attempts, rows };
        let r: Value = job.call_json("progress", &p)?;
        if r["done"] == true {
            done = true;
            return Err(err!("tile {} of {} is already stored", t.i, t.job));
        }
        Ok(())
    });
    if done {
        return Ok(());
    }
    let (px, iters) = rendered?;
    let head = SubmitHead { i: t.i, node: node.to_string(), msg: m.id.clone(), attempt: m.attempts, iters, ms: now_ms() - started };
    let mut payload = serde_json::to_vec(&head)?;
    payload.push(b'\n');
    payload.extend_from_slice(&px);
    job.call("submit", &payload)?;
    Ok(())
}

/// Rows rendered between two looks at the clock.
const BAND: u32 = 12;
/// The time between two progress reports for a tile.
const PROGRESS_MS: i64 = 1_000;

struct App;

impl Worker for App {
    fn fetch(req: Request) -> Result<Response> {
        let segs: Vec<String> = req.segments().into_iter().map(String::from).collect();
        let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
        match (req.method.as_str(), segs.as_slice()) {
            ("POST", ["api", "jobs"]) => submit(&req),
            ("GET", ["api", "jobs"]) => actor("Farm", "main").fetch(Request::get("/jobs")),
            (_, ["api", "jobs", id, ..]) if !valid_id(id) => Ok(Response::new(400, "bad job id")),
            ("GET", ["api", "jobs", id]) => status(id),
            ("GET", ["api", "jobs", id, "image.png"]) => match Bucket::new("RENDERS").get(&format!("renders/{id}.png"))? {
                Some(png) => Ok(Response::new(200, png).with_header("content-type", "image/png")),
                None => Ok(Response::new(404, "not assembled yet")),
            },
            (_, ["api", "jobs", id, rest @ ..]) if matches!(rest.first(), Some(&"ws" | &"log" | &"tile")) => {
                // Only a listed job: a request for any other id would
                // create an empty Job cell.
                if !actor("Farm", "main").call_json::<_, bool>("has", &id)? {
                    return Ok(Response::new(404, "no such job (yet)"));
                }
                forward(id, req, rest)
            }
            (_, ["api", ..]) => Ok(Response::new(404, "no such API route")),
            _ => Assets::new("ASSETS").fetch(req),
        }
    }

    fn queue(batch: MessageBatch) -> Result<()> {
        let node = var("CYTRA_NODE_ID").unwrap_or_else(|| "?".into());
        for m in &batch.messages {
            match render(m, &node) {
                Ok(()) => m.ack(),
                Err(e) => {
                    log::warn(format!("tile message {} (attempt {}): {e}", m.id, m.attempts));
                    m.retry_after(1);
                }
            }
        }
        Ok(())
    }
}

cytra_sdk::app!(worker = App, actors = [job::Job, farm::Farm, farm::Beats], workflows = [flow::RenderJob]);
