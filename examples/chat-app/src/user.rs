//! `User`: one cell per user. It keeps, per room, the newest seq the user
//! has heard of and the newest seq they have read.
//!
//! Routes (forwarded by the worker from `/api/users/<name>/...`):
//!   GET  /rooms   [{room, last_seq, read_seq, unread}] (JSON)
//!   POST /read    {room, seq}: mark read through seq
//!
//! Calls: `bump` (from the unread queue).
use crate::protocol::*;
use cytra_sdk::prelude::*;

pub struct User;

impl User {
    /// Raise `last_seq` (and `read_seq` when `read`) for `room`. Both only
    /// grow, so a repeated or reordered delivery changes nothing.
    fn advance(room: &str, seq: i64, read: bool) -> Result<()> {
        storage::sql(
            "INSERT INTO rooms(room, last_seq, read_seq) VALUES (?, ?, ?)
             ON CONFLICT(room) DO UPDATE SET
               last_seq = max(last_seq, excluded.last_seq),
               read_seq = max(read_seq, excluded.read_seq)",
            params![room, seq, if read { seq } else { 0 }],
        )?;
        Ok(())
    }
}

impl Actor for User {
    fn new(_id: ActorId) -> Self {
        storage::sql(
            "CREATE TABLE IF NOT EXISTS rooms(
                room TEXT PRIMARY KEY,
                last_seq INTEGER NOT NULL,
                read_seq INTEGER NOT NULL)",
            &[],
        )
        .expect("rooms schema");
        User
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        match (req.method.as_str(), req.path()) {
            ("GET", "/rooms") => {
                let rows = storage::sql("SELECT room, last_seq, read_seq FROM rooms ORDER BY room", &[])?;
                let out: Vec<serde_json::Value> = rows
                    .rows
                    .iter()
                    .map(|r| {
                        let (last, read) = (r[1].as_i64().unwrap_or(0), r[2].as_i64().unwrap_or(0));
                        serde_json::json!({
                            "room": r[0].as_str(),
                            "last_seq": last,
                            "read_seq": read,
                            "unread": (last - read).max(0),
                        })
                    })
                    .collect();
                Response::json(&out)
            }
            ("POST", "/read") => {
                let r: Read = req.json()?;
                if !valid_room(&r.room) {
                    return Ok(Response::new(400, "bad room"));
                }
                Self::advance(&r.room, r.seq.max(0), true)?;
                Ok(Response::status(204))
            }
            _ => Ok(Response::not_found()),
        }
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        match method {
            "bump" => {
                let b: Bump = serde_json::from_slice(&payload)?;
                Self::advance(&b.room, b.seq, false)?;
                Ok(serde_json::to_vec(&())?)
            }
            _ => Err(err!("no method {method}")),
        }
    }
}
