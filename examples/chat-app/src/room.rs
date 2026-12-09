//! `Room`: one cell per chat room. It owns the room's history and its
//! WebSocket connections, and it is the only writer of both.
//!
//! Routes (forwarded by the worker from `/api/rooms/<name>/...`):
//!   GET /ws?user=U          WebSocket into the room
//!   GET /messages?after=N   committed messages after N, oldest first (JSON)
//!   GET /info               version, members and who is online (JSON)
//!
//! Calls: `preview` (from the preview queue), `digest` (from cron).
use crate::protocol::*;
use rcell_sdk::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Tag on every member connection.
const MEMBER: &str = "member";

/// Stored on each connection, so it survives hibernation.
#[derive(Serialize, Deserialize)]
struct Who {
    user: String,
}

pub struct Room {
    name: String,
}

impl Room {
    /// The room's version: the highest committed seq.
    fn version() -> Result<i64> {
        Ok(storage::sql("SELECT coalesce(max(seq), 0) FROM messages", &[])?.scalar_i64().unwrap_or(0))
    }

    fn msgs(rows: storage::Rows) -> Result<Vec<Msg>> {
        rows.rows
            .iter()
            .map(|r| {
                let preview = match r[5].as_str() {
                    Some(p) => Some(serde_json::from_str(p)?),
                    None => None,
                };
                Ok(Msg {
                    seq: r[0].as_i64().unwrap_or(0),
                    cid: r[1].as_str().unwrap_or_default().to_string(),
                    user: r[2].as_str().unwrap_or_default().to_string(),
                    text: r[3].as_str().unwrap_or_default().to_string(),
                    at: r[4].as_i64().unwrap_or(0),
                    preview,
                })
            })
            .collect()
    }

    /// The newest `limit` messages, oldest first; and whether older ones
    /// were left out.
    fn latest(limit: i64) -> Result<(Vec<Msg>, bool)> {
        let rows = storage::sql(
            "SELECT seq, cid, user, text, at, preview FROM messages ORDER BY seq DESC LIMIT ?",
            params![limit + 1],
        )?;
        let mut msgs = Self::msgs(rows)?;
        let truncated = msgs.len() as i64 > limit;
        msgs.truncate(limit as usize);
        msgs.reverse();
        Ok((msgs, truncated))
    }

    /// The first `limit` messages after `after`, oldest first; and whether
    /// more follow.
    fn after(after: i64, limit: i64) -> Result<(Vec<Msg>, bool)> {
        let rows = storage::sql(
            "SELECT seq, cid, user, text, at, preview FROM messages WHERE seq > ? ORDER BY seq LIMIT ?",
            params![after, limit + 1],
        )?;
        let mut msgs = Self::msgs(rows)?;
        let more = msgs.len() as i64 > limit;
        msgs.truncate(limit as usize);
        Ok((msgs, more))
    }

    fn user_of(ws: &WebSocket) -> Result<String> {
        Ok(ws.attachment_json::<Who>()?.map(|w| w.user).unwrap_or_default())
    }

    /// Users with an open connection, leaving out connection `except`.
    fn online(except: Option<&WebSocket>) -> Result<BTreeSet<String>> {
        Ok(websocket::list(Some(MEMBER))?
            .into_iter()
            .filter(|i| Some(&i.ws) != except)
            .filter_map(|i| i.attachment_json::<Who>().ok().flatten().map(|w| w.user))
            .collect())
    }

    fn broadcast(frame: &ServerFrame, except: Option<&WebSocket>) -> Result<()> {
        let text = frame.encode();
        for ws in websocket::all(Some(MEMBER))? {
            if Some(&ws) != except {
                ws.send(text.as_str())?;
            }
        }
        Ok(())
    }

    fn presence(except: Option<&WebSocket>) -> Result<()> {
        let online = Self::online(except)?.into_iter().collect();
        Self::broadcast(&ServerFrame::Presence { online }, None)
    }

    fn reply(ws: &WebSocket, frame: &ServerFrame) -> Result<()> {
        ws.send(frame.encode())
    }

    fn join(&mut self, req: &Request) -> Result<Response> {
        let user = req.query("user").unwrap_or_default();
        if !valid_user(&user) {
            return Ok(Response::new(400, "user must be 1-32 of A-Z a-z 0-9 _ -"));
        }
        let added = storage::sql(
            "INSERT OR IGNORE INTO members(user, joined) VALUES (?, ?)",
            params![user.clone(), now_ms()],
        )?;
        if added.rows_written > 0 && storage::get_json::<bool>("listed")?.is_none() {
            // The first member lists the room in the directory, once.
            actor("Directory", "main").call_json::<_, ()>("add", &self.name)?;
            storage::put_json("listed", &true)?;
        }
        let who = serde_json::to_vec(&Who { user: user.clone() })?;
        let ws = websocket::accept_with(&[MEMBER, &user], Some(&who))?;
        Self::presence(None)?;
        Ok(Response::websocket(&ws))
    }

    fn post(&mut self, ws: &WebSocket, cid: String, text: String) -> Result<()> {
        let text = text.trim().to_string();
        if cid.is_empty() || cid.len() > MAX_CID {
            return Self::reply(ws, &ServerFrame::Error { message: format!("cid must be 1-{MAX_CID} bytes") });
        }
        if text.is_empty() || text.chars().count() > MAX_TEXT {
            return Self::reply(ws, &ServerFrame::Error { message: format!("text must be 1-{MAX_TEXT} characters") });
        }
        // A resend of a stored message: answer the sender, store nothing.
        let seen = storage::sql("SELECT seq FROM messages WHERE cid = ?", params![cid.clone()])?;
        if let Some(seq) = seen.scalar_i64() {
            return Self::reply(ws, &ServerFrame::Ack { v: Self::version()?, cid: &cid, seq });
        }
        let user = Self::user_of(ws)?;
        let at = now_ms();
        let seq = storage::sql(
            "INSERT INTO messages(cid, user, text, at) VALUES (?, ?, ?, ?) RETURNING seq",
            params![cid.clone(), user.clone(), text.clone(), at],
        )?
        .scalar_i64()
        .ok_or_else(|| err!("insert returned no seq"))?;
        let msg = Msg { seq, cid, user, text, at, preview: None };

        // Follow-up work goes through queues, so this event stays short.
        // Each send waits until the message above is durable.
        let online = Self::online(None)?;
        let offline: Vec<String> = storage::sql("SELECT user FROM members", &[])?
            .rows
            .iter()
            .filter_map(|r| r[0].as_str().map(String::from))
            .filter(|u| !online.contains(u))
            .collect();
        if !offline.is_empty() {
            let job = UnreadJob { room: self.name.clone(), seq, users: offline };
            Queue::new("UNREAD").send_json(&job, SendOptions::default())?;
        }
        if let Some(url) = first_url(&msg.text) {
            let job = PreviewJob { room: self.name.clone(), seq, url: url.to_string() };
            Queue::new("PREVIEWS").send_json(&job, SendOptions::default())?;
        }
        // Frames leave after the event commits.
        Self::broadcast(&ServerFrame::Msg { v: seq, msg: &msg }, None)
    }
}

impl Actor for Room {
    fn new(id: ActorId) -> Self {
        storage::sql(
            "CREATE TABLE IF NOT EXISTS messages(
                seq INTEGER PRIMARY KEY,
                cid TEXT NOT NULL UNIQUE,
                user TEXT NOT NULL,
                text TEXT NOT NULL,
                at INTEGER NOT NULL,
                preview TEXT)",
            &[],
        )
        .expect("messages schema");
        storage::sql("CREATE TABLE IF NOT EXISTS members(user TEXT PRIMARY KEY, joined INTEGER NOT NULL)", &[])
            .expect("members schema");
        Room { name: id.name }
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        match req.path() {
            "/ws" => self.join(&req),
            "/messages" => {
                let after = req.query("after").and_then(|s| s.parse().ok()).unwrap_or(0);
                let limit = req.query("limit").and_then(|s| s.parse().ok()).unwrap_or(BACKLOG).clamp(1, 1000);
                let (messages, more) = Self::after(after.max(0), limit)?;
                Response::json(&serde_json::json!({
                    "v": Self::version()?,
                    "messages": messages,
                    "more": more,
                }))
            }
            "/info" => {
                let members = storage::sql("SELECT count(*) FROM members", &[])?.scalar_i64().unwrap_or(0);
                Response::json(&serde_json::json!({
                    "room": self.name,
                    "v": Self::version()?,
                    "members": members,
                    "online": Self::online(None)?,
                }))
            }
            _ => Ok(Response::not_found()),
        }
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        match method {
            "preview" => {
                let p: SetPreview = serde_json::from_slice(&payload)?;
                let json = serde_json::to_string(&p.preview)?;
                let set = storage::sql(
                    "UPDATE messages SET preview = ? WHERE seq = ? AND preview IS NULL",
                    params![json, p.seq],
                )?;
                if set.rows_written > 0 {
                    let v = Self::version()?;
                    Self::broadcast(&ServerFrame::Preview { v, seq: p.seq, preview: &p.preview }, None)?;
                }
                Ok(serde_json::to_vec(&())?)
            }
            "digest" => {
                let since_ms: i64 = serde_json::from_slice(&payload)?;
                let r = storage::sql(
                    "SELECT count(*), count(DISTINCT user) FROM messages WHERE at >= ?",
                    params![since_ms],
                )?;
                let row = r.rows.first();
                let d = Digest {
                    room: self.name.clone(),
                    since_ms,
                    messages: row.and_then(|r| r[0].as_i64()).unwrap_or(0),
                    authors: row.and_then(|r| r[1].as_i64()).unwrap_or(0),
                };
                Ok(serde_json::to_vec(&d)?)
            }
            _ => Err(err!("no method {method}")),
        }
    }

    fn websocket_message(&mut self, ws: WebSocket, msg: Message) -> Result<()> {
        let Message::Text(text) = msg else {
            return Self::reply(&ws, &ServerFrame::Error { message: "text frames only".into() });
        };
        let frame: ClientFrame = match serde_json::from_str(&text) {
            Ok(f) => f,
            Err(e) => return Self::reply(&ws, &ServerFrame::Error { message: format!("bad frame: {e}") }),
        };
        match frame {
            ClientFrame::Sync { after } => {
                let version = Self::version()?;
                let frame = if after <= 0 {
                    // First load: the newest page only.
                    let (messages, truncated) = Self::latest(BACKLOG)?;
                    (messages, truncated, false)
                } else {
                    // Catching up: page forward, so nothing in the gap is skipped.
                    let (messages, more) = Self::after(after, BACKLOG)?;
                    (messages, false, more)
                };
                let (messages, truncated, more) = frame;
                // `upto`: the client now holds everything up to here.
                let upto = if more { messages.last().map_or(after, |m| m.seq) } else { version };
                Self::reply(&ws, &ServerFrame::Backlog { v: version, upto, messages: &messages, truncated, more })
            }
            ClientFrame::Send { cid, text } => self.post(&ws, cid, text),
            ClientFrame::Typing => {
                let user = Self::user_of(&ws)?;
                Self::broadcast(&ServerFrame::Typing { user: &user }, Some(&ws))
            }
        }
    }

    fn websocket_close(&mut self, ws: WebSocket, _code: u16, _reason: String, _was_clean: bool) -> Result<()> {
        Self::presence(Some(&ws))
    }

    fn websocket_error(&mut self, ws: WebSocket, _error: String) -> Result<()> {
        Self::presence(Some(&ws))
    }
}
