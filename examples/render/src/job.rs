//! `Job:<id>`: one cell per render job. It is the one place a tile is
//! stored, so it is where at-least-once delivery becomes exactly-once
//! storage: the first result for a tile is kept, and every later one is a
//! duplicate, recorded and dropped. Every claim ends in one outcome in the
//! log: `stored`, `discarded` (a second result), `aborted` (stopped because
//! another delivery stored the tile), or none when the consumer died or
//! failed (then the queue delivers the message again). It also decides, for the workflow, which
//! tiles to send next and which are lost, holds the job's viewers'
//! WebSockets, and keeps the log the demo audits.
//!
//! Calls (from the consumer and the workflow):
//!   init(spec) -> tiles           round(RoundReq) -> Round
//!   sent(Sent)                    claim(Claim) -> {done}
//!   progress(Progress) -> {done}  submit(SubmitHead \n px) -> {stored}
//!   pixels -> the whole image     finish(Assembled)
//! Routes: GET /ws, /summary, /log, /tile/<i>.
//!
//! WebSocket frames. The client sends `{"t":"sync","have":"<hex bitmap>"}`;
//! the job answers with a binary `tile` frame for every stored tile not in
//! `have`, then a `state` frame. Live frames: `claim`, `progress`, `tile`,
//! `requeue`, `dupe`, `done`. Binary frames are a 4-byte big-endian header
//! length, the JSON header, then the tile's RGB bytes.
use crate::fractal::{fnv64, Spec};
use crate::protocol::*;
use cytra_sdk::prelude::*;
use cytra_sdk::serde_json::{self, json, Value};
use std::collections::{HashMap, HashSet};

const VIEWER: &str = "viewer";

pub struct Job {
    id: String,
}

fn spec() -> Result<Spec> {
    storage::get_json::<Spec>("spec")?.ok_or_else(|| err!("job not initialised"))
}

fn stored_count() -> Result<u32> {
    Ok(storage::sql("SELECT count(*) FROM tiles", &[])?.scalar_i64().unwrap_or(0) as u32)
}

fn is_stored(i: u32) -> Result<bool> {
    Ok(storage::sql("SELECT 1 FROM tiles WHERE i = ?", params![i as i64])?.rows.first().is_some())
}

fn event(kind: &str, i: u32, node: &str, msg: &str, attempt: u32, info: &str) -> Result<()> {
    storage::sql(
        "INSERT INTO events(at, kind, i, node, msg, attempt, info) VALUES (?, ?, ?, ?, ?, ?, ?)",
        params![now_ms(), kind, i as i64, node, msg, attempt as i64, info],
    )?;
    Ok(())
}

fn broadcast(frame: Value) -> Result<()> {
    let text = frame.to_string();
    for v in websocket::all(Some(VIEWER))? {
        v.send(text.as_str())?;
    }
    Ok(())
}

fn tile_frame(head: Value, px: &[u8]) -> Vec<u8> {
    let h = head.to_string().into_bytes();
    let mut out = Vec::with_capacity(4 + h.len() + px.len());
    out.extend_from_slice(&(h.len() as u32).to_be_bytes());
    out.extend_from_slice(&h);
    out.extend_from_slice(px);
    out
}

/// The latest of each not-stored tile's sends (`sent`, `requeue`) and
/// claims: (kind, node, msg, attempt, at), with a claim's last sign of life
/// (the claim, or that claim's latest progress) as its `at`.
fn latest() -> Result<HashMap<u32, (String, String, String, u32, i64)>> {
    let rows = storage::sql(
        "SELECT e.i, e.kind, e.node, e.msg, e.attempt, max(e.at, coalesce(p.at, 0)) FROM events e
         JOIN (SELECT i, max(seq) AS seq FROM events WHERE kind IN ('sent', 'requeue', 'claim') GROUP BY i) last
           ON e.seq = last.seq
         LEFT JOIN progress p ON p.i = e.i AND p.msg = e.msg AND p.attempt = e.attempt
         WHERE e.i NOT IN (SELECT i FROM tiles)",
        &[],
    )?;
    Ok(rows
        .rows
        .iter()
        .map(|r| {
            let s = |k: usize| r[k].as_str().unwrap_or_default().to_string();
            (r[0].as_i64().unwrap_or(0) as u32, (s(1), s(2), s(3), r[4].as_i64().unwrap_or(0) as u32, r[5].as_i64().unwrap_or(0)))
        })
        .collect())
}

/// Tiles being rendered now: (tile, node, attempt, last sign of life).
fn in_flight() -> Result<Vec<(u32, String, u32, i64)>> {
    let mut v: Vec<_> = latest()?
        .into_iter()
        .filter(|(_, (kind, ..))| kind == "claim")
        .map(|(i, (_, node, _, attempt, at))| (i, node, attempt, at))
        .collect();
    v.sort();
    Ok(v)
}

fn count(kind: &str) -> Result<i64> {
    Ok(storage::sql("SELECT count(*) FROM events WHERE kind = ?", params![kind])?.scalar_i64().unwrap_or(0))
}

impl Job {
    fn state(&self) -> Result<Value> {
        let s = spec()?;
        let inflight: Vec<Value> = in_flight()?.into_iter().map(|(i, n, a, at)| json!([i, n, a, at])).collect();
        // Each requeued tile and the node whose claim was lost ("" when
        // nobody had claimed it).
        let requeued: Vec<Value> = storage::sql(
            "SELECT i, node FROM events WHERE seq IN (SELECT max(seq) FROM events WHERE kind = 'requeue' GROUP BY i) ORDER BY i",
            &[],
        )?
        .rows
        .iter()
        .map(|r| json!([r[0].to_json(), r[1].to_json()]))
        .collect();
        let mut nodes = serde_json::Map::new();
        for r in storage::sql("SELECT node, count(*), sum(iters) FROM tiles GROUP BY node", &[])?.rows {
            nodes.insert(r[0].as_str().unwrap_or("?").to_string(), json!([r[1].as_i64(), r[2].as_i64()]));
        }
        let first = storage::sql("SELECT min(at) FROM events WHERE kind = 'claim'", &[])?.scalar_i64();
        let last = storage::sql("SELECT max(at) FROM tiles", &[])?.scalar_i64();
        Ok(json!({
            "t": "state",
            "id": self.id,
            "spec": s,
            "total": s.tiles(),
            "stored": stored_count()?,
            "inflight": inflight,
            "requeued": requeued,
            "requeues": count("requeue")?,
            "sent": count("sent")?,
            "claims": count("claim")?,
            "skipped": count("skipped")?,
            "aborted": count("aborted")?,
            "discarded": count("discarded")?,
            "differs": storage::sql("SELECT count(*) FROM events WHERE kind = 'discarded' AND info = 'differs'", &[])?.scalar_i64(),
            "nodes": nodes,
            "iters": storage::sql("SELECT coalesce(sum(iters), 0) FROM tiles", &[])?.scalar_i64(),
            "created": storage::get_json::<i64>("created")?,
            "first_claim": first,
            "last_tile": last,
            "assembled": storage::get_json::<Value>("assembled")?,
        }))
    }

    /// Which tiles to send now: never-sent ones up to the window, centre
    /// first, and lost ones (claimed, then silent; or sent and never
    /// claimed). Read-only: the workflow sends them, then records them with
    /// `sent`, so a step that dies in between sends them again.
    fn round(&self, r: RoundReq) -> Result<Round> {
        let s = spec()?;
        let now = now_ms();
        let stored: HashSet<u32> =
            storage::sql("SELECT i FROM tiles", &[])?.rows.iter().filter_map(|r| r[0].as_i64()).map(|i| i as u32).collect();
        let latest = latest()?;
        // How long since each node last beat; asked only when a tile has
        // been silent long enough to matter.
        let mut ages: Option<(HashMap<String, i64>, i64)> = None;
        let mut lost = Vec::new();
        let mut outstanding = 0u32;
        // When this job last heard from each node (a claim, a progress
        // report, a result). If it hears from other nodes but not from X,
        // X is the problem, not this cell (which, on a loaded machine or
        // while it fails over, can miss every consumer for a few seconds).
        let heard: HashMap<String, i64> = storage::sql(
            "SELECT node, max(at) FROM (SELECT node, at FROM progress UNION ALL
                SELECT node, at FROM events WHERE kind IN ('claim', 'stored', 'discarded', 'aborted', 'skipped'))
             GROUP BY node",
            &[],
        )?
        .rows
        .iter()
        .filter_map(|r| Some((r[0].as_str()?.to_string(), r[1].as_i64()?)))
        .collect();
        let quiet_here = |node: &str| -> bool {
            let others = heard.iter().any(|(n, at)| n != node && !n.is_empty() && now - at < r.dead_ms / 2);
            // Longer than the beat threshold: a loaded node's consumers can
            // be slow to reach this cell while it still beats elsewhere.
            others && heard.get(node).is_none_or(|at| now - at > r.dead_ms * 8 / 5)
        };
        for (&i, (kind, node, _, _, at)) in &latest {
            let age = now - at;
            let node_silent = |ages: &mut Option<(HashMap<String, i64>, i64)>| -> bool {
                let (ages, up) = ages.get_or_insert_with(|| {
                    let v: Value = actor("Beats", "main").call_json("ages", &()).unwrap_or(Value::Null);
                    (serde_json::from_value(v["ages"].clone()).unwrap_or_default(), v["up_ms"].as_i64().unwrap_or(0))
                });
                // A node never heard from is silent only if `Beats` has
                // been listening longer than the threshold (it forgets its
                // beats when it fails over, say with the node that died).
                match ages.get(node) {
                    Some(a) => *a > r.dead_ms,
                    None => *up > r.dead_ms,
                }
            };
            if kind == "claim" && age > r.silent_ms {
                lost.push((i, node.clone(), "silent".to_string()));
            } else if kind == "claim" && age > r.dead_ms && (quiet_here(node) || node_silent(&mut ages)) {
                lost.push((i, node.clone(), "node-silent".to_string()));
            } else if kind != "claim" && age > r.unclaimed_ms {
                lost.push((i, String::new(), "unclaimed".to_string()));
            } else {
                outstanding += 1;
            }
        }
        lost.sort();
        let room = r.window.saturating_sub(outstanding + lost.len() as u32) as usize;
        let fresh =
            s.centre_out().into_iter().filter(|i| !stored.contains(i) && !latest.contains_key(i)).take(room).collect();
        Ok(Round { missing: s.tiles() - stored.len() as u32, fresh, lost })
    }

    fn claim(&self, c: Claim) -> Result<Value> {
        spec()?;
        let done = storage::sql("SELECT node FROM tiles WHERE i = ?", params![c.i as i64])?;
        if let Some(by) = done.rows.first().and_then(|r| r[0].as_str()) {
            // A redelivery of a tile already stored: not rendered again.
            event("skipped", c.i, &c.node, &c.msg, c.attempt, by)?;
            broadcast(json!({ "t": "dupe", "i": c.i, "node": c.node, "kind": "skipped" }))?;
            return Ok(json!({ "done": true }));
        }
        event("claim", c.i, &c.node, &c.msg, c.attempt, "")?;
        broadcast(json!({ "t": "claim", "i": c.i, "node": c.node, "attempt": c.attempt, "at": now_ms() }))?;
        Ok(json!({ "done": false }))
    }

    fn submit(&self, payload: &[u8]) -> Result<Value> {
        let s = spec()?;
        let nl = payload.iter().position(|&b| b == b'\n').ok_or_else(|| err!("submit: no header"))?;
        let head: SubmitHead = serde_json::from_slice(&payload[..nl])?;
        let px = &payload[nl + 1..];
        if head.i >= s.tiles() || px.len() != s.tile_bytes() {
            return Err(err!("submit: tile {} with {} bytes does not fit the job", head.i, px.len()));
        }
        let hash = format!("{:016x}", fnv64(px));
        let written = storage::sql(
            "INSERT OR IGNORE INTO tiles(i, node, msg, attempt, hash, iters, ms, at, px) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params![head.i as i64, head.node.as_str(), head.msg.as_str(), head.attempt as i64, hash.as_str(),
                head.iters as i64, head.ms, now_ms(), px.to_vec()],
        )?
        .rows_written;
        if written == 0 {
            // A second result for a stored tile: dropped. Tiles are
            // deterministic, so it should be the same bytes; say if not.
            let kept = storage::sql("SELECT hash FROM tiles WHERE i = ?", params![head.i as i64])?;
            let same = kept.rows.first().and_then(|r| r[0].as_str()) == Some(hash.as_str());
            let info = if same { "same" } else { "differs" };
            event("discarded", head.i, &head.node, &head.msg, head.attempt, info)?;
            broadcast(json!({ "t": "dupe", "i": head.i, "node": head.node, "kind": "discarded", "same": same }))?;
            return Ok(json!({ "stored": false, "same": same }));
        }
        event("stored", head.i, &head.node, &head.msg, head.attempt, &hash)?;
        let frame = tile_frame(
            json!({ "t": "tile", "i": head.i, "node": head.node, "msg": head.msg, "attempt": head.attempt, "hash": hash,
                "ms": head.ms, "iters": head.iters }),
            px,
        );
        for v in websocket::all(Some(VIEWER))? {
            v.send(frame.clone())?;
        }
        if stored_count()? == s.tiles() && !storage::get_json::<bool>("rendered_sent")?.unwrap_or(false) {
            storage::put_json("rendered_sent", &true)?;
            // Wake the workflow. Best effort: its next round finds the job
            // complete anyway if this is lost.
            let sent = Workflow::new("RENDER").get(&self.id).and_then(|w| w.send_event(RENDERED, &json!({ "at": now_ms() })));
            if let Err(e) = sent {
                log::warn(format!("job {}: rendered event not sent: {e}", self.id));
            }
        }
        Ok(json!({ "stored": true }))
    }

    fn pixels(&self) -> Result<Vec<u8>> {
        let s = spec()?;
        if stored_count()? != s.tiles() {
            return Err(err!("job {} is not fully rendered", self.id));
        }
        let (w, t) = (s.width as usize, s.tile as usize);
        let mut img = vec![0u8; w * s.height as usize * 3];
        for r in storage::sql("SELECT i, px FROM tiles", &[])?.rows {
            let i = r[0].as_i64().unwrap_or(0) as usize;
            let px = match &r[1] {
                SqlValue::Blob(b) => b,
                _ => return Err(err!("tile {i} has no pixels")),
            };
            let (tx, ty) = (i % s.cols() as usize, i / s.cols() as usize);
            for y in 0..t {
                let dst = ((ty * t + y) * w + tx * t) * 3;
                img[dst..dst + t * 3].copy_from_slice(&px[y * t * 3..(y + 1) * t * 3]);
            }
        }
        Ok(img)
    }
}

impl Actor for Job {
    fn new(id: ActorId) -> Self {
        storage::sql(
            "CREATE TABLE IF NOT EXISTS tiles(i INTEGER PRIMARY KEY, node TEXT NOT NULL, msg TEXT NOT NULL,
                attempt INTEGER NOT NULL, hash TEXT NOT NULL, iters INTEGER NOT NULL, ms INTEGER NOT NULL,
                at INTEGER NOT NULL, px BLOB NOT NULL)",
            &[],
        )
        .expect("tiles schema");
        storage::sql(
            "CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, at INTEGER NOT NULL, kind TEXT NOT NULL,
                i INTEGER NOT NULL, node TEXT NOT NULL, msg TEXT NOT NULL, attempt INTEGER NOT NULL, info TEXT NOT NULL)",
            &[],
        )
        .expect("events schema");
        storage::sql(
            "CREATE TABLE IF NOT EXISTS progress(i INTEGER NOT NULL, msg TEXT NOT NULL, attempt INTEGER NOT NULL,
                node TEXT NOT NULL, rows INTEGER NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (i, msg, attempt))",
            &[],
        )
        .expect("progress schema");
        Job { id: id.name }
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        let out = match method {
            "init" => {
                let s: Spec = serde_json::from_slice(&payload)?;
                s.validate()?;
                if storage::get("spec")?.is_none() {
                    storage::put_json("spec", &s)?;
                    storage::put_json("created", &now_ms())?;
                }
                json!(spec()?.tiles())
            }
            "round" => json!(self.round(serde_json::from_slice(&payload)?)?),
            "sent" => {
                let r: Sent = serde_json::from_slice(&payload)?;
                for i in &r.fresh {
                    event("sent", *i, "", "", 0, "fan-out")?;
                }
                for (i, node, why) in &r.lost {
                    event("requeue", *i, node, "", 0, &format!("{} {why}", r.round))?;
                    broadcast(json!({ "t": "requeue", "i": i, "from": node, "why": why, "round": r.round }))?;
                }
                json!(r.fresh.len() + r.lost.len())
            }
            "claim" => self.claim(serde_json::from_slice(&payload)?)?,
            "progress" => {
                // A sign of life from a consumer rendering a tile.
                let p: Progress = serde_json::from_slice(&payload)?;
                if is_stored(p.i)? {
                    // Another delivery stored it: this one stops, and that
                    // is its outcome.
                    event("aborted", p.i, &p.node, &p.msg, p.attempt, "")?;
                    broadcast(json!({ "t": "dupe", "i": p.i, "node": p.node, "kind": "aborted" }))?;
                    return Ok(serde_json::to_vec(&json!({ "done": true }))?);
                }
                storage::sql(
                    "INSERT INTO progress(i, msg, attempt, node, rows, at) VALUES (?, ?, ?, ?, ?, ?)
                     ON CONFLICT(i, msg, attempt) DO UPDATE SET rows = excluded.rows, at = excluded.at",
                    params![p.i as i64, p.msg.as_str(), p.attempt as i64, p.node.as_str(), p.rows as i64, now_ms()],
                )?;
                broadcast(json!({ "t": "progress", "i": p.i, "node": p.node, "rows": p.rows }))?;
                json!({ "done": false })
            }
            "submit" => self.submit(&payload)?,
            "pixels" => return self.pixels(),
            "finish" => {
                let a: Assembled = serde_json::from_slice(&payload)?;
                storage::put_json("assembled", &json!({ "key": a.key, "bytes": a.bytes, "hash": a.hash, "at": now_ms() }))?;
                broadcast(json!({ "t": "done", "hash": a.hash, "bytes": a.bytes }))?;
                json!(null)
            }
            _ => return Err(err!("no method {method}")),
        };
        Ok(serde_json::to_vec(&out)?)
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        if storage::get("spec")?.is_none() {
            return Ok(Response::new(404, "no such job"));
        }
        let segs: Vec<String> = req.segments().into_iter().map(String::from).collect();
        match segs.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
            ["ws"] => {
                let ws = websocket::accept(&[VIEWER])?;
                Ok(Response::websocket(&ws))
            }
            ["summary"] => Response::json(&self.state()?),
            ["log"] => {
                let tiles: Vec<Value> = storage::sql("SELECT i, node, msg, attempt, hash, iters, ms, at FROM tiles ORDER BY i", &[])?
                    .rows
                    .iter()
                    .map(|r| json!({ "i": r[0].to_json(), "node": r[1].to_json(), "msg": r[2].to_json(), "attempt": r[3].to_json(),
                        "hash": r[4].to_json(), "iters": r[5].to_json(), "ms": r[6].to_json(), "at": r[7].to_json() }))
                    .collect();
                let events: Vec<Value> = storage::sql("SELECT seq, at, kind, i, node, msg, attempt, info FROM events ORDER BY seq", &[])?
                    .rows
                    .iter()
                    .map(|r| json!([r[0].to_json(), r[1].to_json(), r[2].to_json(), r[3].to_json(), r[4].to_json(),
                        r[5].to_json(), r[6].to_json(), r[7].to_json()]))
                    .collect();
                Response::json(&json!({ "state": self.state()?, "tiles": tiles, "events": events }))
            }
            ["tile", i] => {
                let i: i64 = i.parse().map_err(|_| err!("bad tile index"))?;
                match storage::sql("SELECT px FROM tiles WHERE i = ?", params![i])?.rows.first().map(|r| r[0].clone()) {
                    Some(SqlValue::Blob(b)) => Ok(Response::new(200, b).with_header("content-type", "application/octet-stream")),
                    _ => Ok(Response::not_found()),
                }
            }
            _ => Ok(Response::not_found()),
        }
    }

    fn websocket_message(&mut self, ws: WebSocket, msg: Message) -> Result<()> {
        let Message::Text(text) = msg else { return Ok(()) };
        let frame: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if frame["t"] != "sync" || storage::get("spec")?.is_none() {
            return ws.send(json!({ "t": "error", "message": "send {\"t\":\"sync\",\"have\":\"<hex>\"} to a job that exists" }).to_string());
        }
        // `have`: hex digits, tile i is bit (i % 4) of digit i / 4.
        let have = frame["have"].as_str().unwrap_or("").as_bytes().to_vec();
        let has = |i: usize| have.get(i / 4).and_then(|c| (*c as char).to_digit(16)).is_some_and(|d| d >> (i % 4) & 1 == 1);
        for r in storage::sql("SELECT i, node, msg, attempt, hash, ms, iters, px FROM tiles ORDER BY i", &[])?.rows {
            let i = r[0].as_i64().unwrap_or(0);
            if has(i as usize) {
                continue;
            }
            let SqlValue::Blob(px) = &r[7] else { continue };
            let head = json!({ "t": "tile", "i": i, "node": r[1].to_json(), "msg": r[2].to_json(), "attempt": r[3].to_json(),
                "hash": r[4].to_json(), "ms": r[5].to_json(), "iters": r[6].to_json(), "sync": true });
            ws.send(tile_frame(head, px))?;
        }
        ws.send(self.state()?.to_string())
    }
}
