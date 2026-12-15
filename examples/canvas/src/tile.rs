//! `Tile`: one cell per 64x64 block of the canvas. It owns the block's
//! pixels, the log of every paint applied to them, and the viewers'
//! WebSockets. Paints are last-writer-wins in the tile's commit order.
//!
//! Routes (forwarded by the worker from `/api/tiles/<x-y>/...`):
//!   GET /ws?user=U        WebSocket: sync, paint; receives snap, px, ack
//!   GET /snapshot         {v, px}: the 4096 pixels as 0xRRGGBB
//!   GET /ops?after=N      {v, ops, more}: the paint log after seq N
//!
//! Storage: the pixels as one 12 KiB value, and `ops(seq, cid, by, n, px)`.
//! Both change in the same event, so the log always replays to the pixels.
//!
//! Credits for the leaderboard leave through an outbox: a paint only
//! commits, and the alarm sends every op after the `credited` mark to the
//! queue, then moves the mark. Sending from the paint itself would be a
//! dual write: a crash after the paint commits (at the send's output point)
//! and before the send would lose the credit. The alarm re-arms itself
//! first, so that commits with the send's output point: a crash after the
//! send and before the mark moves fires it again and sends again, and the
//! board counts each (tile, seq) once.
//!
//! Order: a paint names the sender's previous unacknowledged paint, `prev`,
//! and is not applied until `prev` is stored. Without it, a paint lost with
//! a dying owner and resent later would land after the sender's next one.
use crate::protocol::*;
use cytra_sdk::prelude::*;
use serde::{Deserialize, Serialize};

const VIEWER: &str = "viewer";
/// Credits per alarm run.
const CREDIT_BATCH: i64 = 100;
/// How soon after a paint its credit is sent.
const CREDIT_DELAY_MS: i64 = 250;
/// If an alarm run dies after sending, the next run comes this much later.
const CREDIT_WATCHDOG_MS: i64 = 2_000;

#[derive(Serialize, Deserialize)]
struct Who {
    user: String,
}

pub struct Tile {
    name: String,
}

impl Tile {
    fn version() -> Result<i64> {
        Ok(storage::sql("SELECT coalesce(max(seq), 0) FROM ops", &[])?.scalar_i64().unwrap_or(0))
    }

    /// The pixels as 0xRRGGBB, all black until painted.
    fn pixels() -> Result<Vec<u32>> {
        let raw = storage::get("px")?.unwrap_or_else(|| vec![0; PIXELS * 3]);
        Ok(raw.chunks(3).map(|c| (c[0] as u32) << 16 | (c[1] as u32) << 8 | c[2] as u32).collect())
    }

    fn store(px: &[u32]) -> Result<()> {
        let raw: Vec<u8> = px.iter().flat_map(|p| [(p >> 16) as u8, (p >> 8) as u8, *p as u8]).collect();
        storage::put("px", &raw)
    }

    fn reply(ws: &WebSocket, frame: &ServerFrame) -> Result<()> {
        ws.send(frame.encode())
    }

    fn stored(cid: &str) -> Result<Option<i64>> {
        Ok(storage::sql("SELECT seq FROM ops WHERE cid = ?", params![cid.to_string()])?.scalar_i64())
    }

    fn paint(&mut self, ws: &WebSocket, cid: String, prev: Option<String>, px: Vec<(u32, u32)>) -> Result<()> {
        if cid.is_empty() || cid.len() > MAX_CID {
            let head: String = cid.chars().take(MAX_CID).collect();
            return Self::reply(ws, &ServerFrame::Error { cid: Some(&head), message: format!("cid must be 1-{MAX_CID} bytes") });
        }
        let refuse = |message: String| Self::reply(ws, &ServerFrame::Error { cid: Some(&cid), message });
        if px.is_empty() || px.len() > MAX_PAINT {
            return refuse(format!("a paint sets 1-{MAX_PAINT} pixels"));
        }
        if px.iter().any(|&(i, c)| i as usize >= PIXELS || c > 0xFF_FF_FF) {
            return refuse("pixel index or colour out of range".into());
        }
        // A resend of a stored paint: answer the sender, change nothing.
        if let Some(seq) = Self::stored(&cid)? {
            return Self::reply(ws, &ServerFrame::Ack { v: Self::version()?, cid: &cid, seq });
        }
        // The sender's earlier paint first.
        if let Some(prev) = prev.filter(|p| !p.is_empty()) {
            if Self::stored(&prev)?.is_none() {
                return Self::reply(ws, &ServerFrame::Retry { cid: &cid });
            }
        }
        let by = ws.attachment_json::<Who>()?.map(|w| w.user).unwrap_or_default();
        let seq = storage::sql(
            "INSERT INTO ops(cid, by, n, px) VALUES (?, ?, ?, ?) RETURNING seq",
            params![cid.clone(), by.clone(), px.len() as i64, serde_json::to_string(&px)?],
        )?
        .scalar_i64()
        .ok_or_else(|| err!("insert returned no seq"))?;
        let mut pixels = Self::pixels()?;
        for &(i, c) in &px {
            pixels[i as usize] = c;
        }
        Self::store(&pixels)?;
        // The credit goes out from the alarm (the outbox, above).
        if storage::get_alarm()?.is_none() {
            storage::set_alarm(now_ms() + CREDIT_DELAY_MS)?;
        }
        // Frames leave after the event commits.
        let frame = ServerFrame::Px { v: seq, cid: &cid, by: &by, px: &px }.encode();
        for v in websocket::all(Some(VIEWER))? {
            v.send(frame.as_str())?;
        }
        Ok(())
    }
}

impl Actor for Tile {
    fn new(id: ActorId) -> Self {
        storage::sql(
            "CREATE TABLE IF NOT EXISTS ops(
                seq INTEGER PRIMARY KEY,
                cid TEXT NOT NULL UNIQUE,
                by TEXT NOT NULL,
                n INTEGER NOT NULL,
                px TEXT NOT NULL)",
            &[],
        )
        .expect("ops schema");
        Tile { name: id.name }
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        match req.path() {
            "/ws" => {
                let user = req.query("user").unwrap_or_else(|| "viewer".into());
                if !valid_user(&user) {
                    return Ok(Response::new(400, "user must be 1-32 of A-Z a-z 0-9 _ -"));
                }
                let who = serde_json::to_vec(&Who { user })?;
                let ws = websocket::accept_with(&[VIEWER], Some(&who))?;
                Ok(Response::websocket(&ws))
            }
            "/snapshot" => Response::json(&serde_json::json!({ "v": Self::version()?, "px": Self::pixels()? })),
            "/ops" => {
                let after: i64 = req.query("after").and_then(|s| s.parse().ok()).unwrap_or(0);
                let limit: i64 = req.query("limit").and_then(|s| s.parse().ok()).unwrap_or(500).clamp(1, 5000);
                let rows = storage::sql(
                    "SELECT seq, cid, by, px FROM ops WHERE seq > ? ORDER BY seq LIMIT ?",
                    params![after, limit + 1],
                )?;
                let more = rows.rows.len() as i64 > limit;
                let ops: Vec<serde_json::Value> = rows
                    .rows
                    .iter()
                    .take(limit as usize)
                    .map(|r| {
                        let px: serde_json::Value = serde_json::from_str(r[3].as_str().unwrap_or("[]"))?;
                        Ok(serde_json::json!({ "seq": r[0].as_i64(), "cid": r[1].as_str(), "by": r[2].as_str(), "px": px }))
                    })
                    .collect::<Result<_>>()?;
                Response::json(&serde_json::json!({ "v": Self::version()?, "ops": ops, "more": more }))
            }
            _ => Ok(Response::not_found()),
        }
    }

    /// Send the credits of ops after the `credited` mark, then move it.
    fn alarm(&mut self) -> Result<()> {
        // The host clears the alarm before this runs. Re-arm first: the send
        // below is an output point, so this commits before the send leaves.
        storage::set_alarm(now_ms() + CREDIT_WATCHDOG_MS)?;
        let credited = storage::get_json::<i64>("credited")?.unwrap_or(0);
        let rows = storage::sql(
            "SELECT seq, by, n FROM ops WHERE seq > ? ORDER BY seq LIMIT ?",
            params![credited, CREDIT_BATCH],
        )?;
        let Some(last) = rows.rows.last().and_then(|r| r[0].as_i64()) else {
            return storage::delete_alarm();
        };
        let batch = rows
            .rows
            .iter()
            .map(|r| {
                let c = Credit {
                    tile: self.name.clone(),
                    seq: r[0].as_i64().unwrap_or(0),
                    by: r[1].as_str().unwrap_or_default().to_string(),
                    n: r[2].as_i64().unwrap_or(0),
                };
                Ok(SendRequest::new(serde_json::to_vec(&c)?))
            })
            .collect::<Result<Vec<_>>>()?;
        Queue::new("CREDITS").send_batch(batch)?;
        storage::put_json("credited", &last)?;
        if rows.rows.len() as i64 == CREDIT_BATCH {
            storage::set_alarm(now_ms())
        } else {
            // A paint after this point sets its own alarm.
            storage::delete_alarm()
        }
    }

    fn websocket_message(&mut self, ws: WebSocket, msg: Message) -> Result<()> {
        let Message::Text(text) = msg else {
            return Self::reply(&ws, &ServerFrame::Error { cid: None, message: "text frames only".into() });
        };
        match serde_json::from_str::<ClientFrame>(&text) {
            Ok(ClientFrame::Sync { v }) => {
                let current = Self::version()?;
                if v == current {
                    Self::reply(&ws, &ServerFrame::Ok { v: current, h: pixel_hash(&Self::pixels()?) })
                } else {
                    Self::reply(&ws, &ServerFrame::Snap { v: current, px: &Self::pixels()? })
                }
            }
            Ok(ClientFrame::Paint { cid, prev, px }) => self.paint(&ws, cid, prev, px),
            Err(e) => Self::reply(&ws, &ServerFrame::Error { cid: None, message: format!("bad frame: {e}") }),
        }
    }
}
