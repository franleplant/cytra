//! `Job:<id>`: one cell per render job. It is the one place a tile is
//! stored, so it is where at-least-once delivery becomes exactly-once
//! storage: the first result for a tile is kept, and every later one is a
//! duplicate, recorded and dropped. It also holds the job's viewers'
//! WebSockets and the log the demo audits.
//!
//! Calls (from the consumer and the workflow):
//!   init(spec) -> tiles          claim(Claim) -> {done}
//!   submit(SubmitHead \n px)     overdue(ms) -> Overdue
//!   progress(Progress)
//!   requeued(Requeued)           pixels -> the whole image, RGB
//!   finish(Assembled)
//! Routes: GET /ws, /summary, /log, /tile/<i>.
//!
//! WebSocket frames. The client sends `{"t":"sync","have":"<hex bitmap>"}`;
//! the job answers with a binary `tile` frame for every stored tile not in
//! `have`, then a `state` frame. Live frames: `claim`, `progress`, `tile`,
//! `requeue`, `dupe`, `done`. Binary frames are a 4-byte big-endian header length, the
//! JSON header, then the tile's RGB bytes.
use crate::fractal::{fnv64, Spec};
use crate::protocol::*;
use rcell_sdk::prelude::*;
use rcell_sdk::serde_json::{self, json, Value};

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

/// The latest claim of each tile not stored yet, unless a requeue came
/// after it: (tile, node, attempt, last sign of life). A claim's consumer
/// reports progress while it renders, so the last sign of life is the
/// later of the claim and that claim's latest progress.
fn in_flight() -> Result<Vec<(u32, String, u32, i64)>> {
    let rows = storage::sql(
        "SELECT e.i, e.node, e.attempt, max(e.at, coalesce(p.at, 0)), e.kind FROM events e
         JOIN (SELECT i, max(seq) AS seq FROM events WHERE kind IN ('claim', 'requeue') GROUP BY i) last
           ON e.seq = last.seq
         LEFT JOIN progress p ON p.i = e.i AND p.msg = e.msg AND p.attempt = e.attempt
         WHERE e.i NOT IN (SELECT i FROM tiles)",
        &[],
    )?;
    Ok(rows
        .rows
        .iter()
        .filter(|r| r[4].as_str() == Some("claim"))
        .map(|r| {
            (
                r[0].as_i64().unwrap_or(0) as u32,
                r[1].as_str().unwrap_or_default().to_string(),
                r[2].as_i64().unwrap_or(0) as u32,
                r[3].as_i64().unwrap_or(0),
            )
        })
        .collect())
}

fn count(kind: &str) -> Result<i64> {
    Ok(storage::sql("SELECT count(*) FROM events WHERE kind = ?", params![kind])?.scalar_i64().unwrap_or(0))
}

impl Job {
    fn state(&self) -> Result<Value> {
        let s = spec()?;
        let inflight: Vec<Value> = in_flight()?.into_iter().map(|(i, n, a, at)| json!([i, n, a, at])).collect();
        let requeued: Vec<i64> = storage::sql("SELECT DISTINCT i FROM events WHERE kind = 'requeue'", &[])?
            .rows
            .iter()
            .filter_map(|r| r[0].as_i64())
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
            "claims": count("claim")?,
            "skipped": count("skipped")?,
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
            json!({ "t": "tile", "i": head.i, "node": head.node, "attempt": head.attempt, "hash": hash, "ms": head.ms, "iters": head.iters }),
            px,
        );
        for v in websocket::all(Some(VIEWER))? {
            v.send(frame.clone())?;
        }
        if stored_count()? == s.tiles() && !storage::get_json::<bool>("rendered_sent")?.unwrap_or(false) {
            storage::put_json("rendered_sent", &true)?;
            // Wake the workflow. Best effort: its watchdog finds the job
            // complete anyway if this is lost.
            let sent = Workflow::new("RENDER").get(&self.id).and_then(|w| w.send_event(RENDERED, &json!({ "at": now_ms() })));
            if let Err(e) = sent {
                log::warn(format!("job {}: rendered event not sent: {e}", self.id));
            }
        }
        Ok(json!({ "stored": true }))
    }

    fn overdue(&self, older_than_ms: i64) -> Result<Overdue> {
        let s = spec()?;
        let cutoff = now_ms() - older_than_ms;
        Ok(Overdue {
            missing: s.tiles() - stored_count()?,
            overdue: in_flight()?.into_iter().filter(|(_, _, _, at)| *at < cutoff).map(|(i, n, _, _)| (i, n)).collect(),
        })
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
            "CREATE TABLE IF NOT EXISTS progress(i INTEGER PRIMARY KEY, msg TEXT NOT NULL, attempt INTEGER NOT NULL,
                rows INTEGER NOT NULL, at INTEGER NOT NULL)",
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
            "claim" => self.claim(serde_json::from_slice(&payload)?)?,
            "submit" => self.submit(&payload)?,
            "overdue" => json!(self.overdue(serde_json::from_slice(&payload)?)?),
            "progress" => {
                // A sign of life from a consumer rendering a tile: rows done.
                let p: Progress = serde_json::from_slice(&payload)?;
                storage::sql(
                    "INSERT INTO progress(i, msg, attempt, rows, at) VALUES (?, ?, ?, ?, ?)
                     ON CONFLICT(i) DO UPDATE SET msg = excluded.msg, attempt = excluded.attempt, rows = excluded.rows, at = excluded.at",
                    params![p.i as i64, p.msg.as_str(), p.attempt as i64, p.rows as i64, now_ms()],
                )?;
                broadcast(json!({ "t": "progress", "i": p.i, "node": p.node, "rows": p.rows }))?;
                json!(null)
            }
            "requeued" => {
                let r: Requeued = serde_json::from_slice(&payload)?;
                for (i, node) in &r.tiles {
                    event("requeue", *i, node, "", 0, &r.round.to_string())?;
                    broadcast(json!({ "t": "requeue", "i": i, "from": node, "round": r.round }))?;
                }
                json!(r.tiles.len())
            }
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
        let segs: Vec<String> = req.segments().into_iter().map(String::from).collect();
        match segs.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
            ["ws"] => {
                let ws = websocket::accept(&[VIEWER])?;
                Ok(Response::websocket(&ws))
            }
            _ if storage::get("spec")?.is_none() => Ok(Response::new(404, "no such job")),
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
        for r in storage::sql("SELECT i, node, attempt, hash, ms, iters, px FROM tiles ORDER BY i", &[])?.rows {
            let i = r[0].as_i64().unwrap_or(0);
            if has(i as usize) {
                continue;
            }
            let SqlValue::Blob(px) = &r[6] else { continue };
            let head = json!({ "t": "tile", "i": i, "node": r[1].to_json(), "attempt": r[2].to_json(), "hash": r[3].to_json(),
                "ms": r[4].to_json(), "iters": r[5].to_json(), "sync": true });
            ws.send(tile_frame(head, px))?;
        }
        ws.send(self.state()?.to_string())
    }
}
