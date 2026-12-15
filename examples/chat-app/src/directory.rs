//! `Directory`: a single cell (`main`) that lists rooms and keeps the
//! hourly digests the cron job collects.
//!
//! Route (forwarded by the worker from `GET /api/rooms`):
//!   GET /rooms   [{room, created, digest}] (JSON)
//!
//! Calls: `add` (a room's first member), `list` and `digest` (cron).
use crate::protocol::*;
use cytra_sdk::prelude::*;

pub struct Directory;

impl Actor for Directory {
    fn new(_id: ActorId) -> Self {
        storage::sql("CREATE TABLE IF NOT EXISTS rooms(room TEXT PRIMARY KEY, created INTEGER NOT NULL)", &[])
            .expect("rooms schema");
        storage::sql(
            "CREATE TABLE IF NOT EXISTS digests(
                room TEXT NOT NULL,
                since_ms INTEGER NOT NULL,
                messages INTEGER NOT NULL,
                authors INTEGER NOT NULL,
                PRIMARY KEY(room, since_ms))",
            &[],
        )
        .expect("digests schema");
        Directory
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        if req.path() != "/rooms" {
            return Ok(Response::not_found());
        }
        let rows = storage::sql(
            "SELECT r.room, r.created, d.since_ms, d.messages, d.authors
             FROM rooms r LEFT JOIN digests d
               ON d.room = r.room AND d.since_ms = (SELECT max(since_ms) FROM digests WHERE room = r.room)
             ORDER BY r.room",
            &[],
        )?;
        let out: Vec<serde_json::Value> = rows
            .rows
            .iter()
            .map(|r| {
                let digest = r[2].as_i64().map(|since| {
                    serde_json::json!({ "since_ms": since, "messages": r[3].as_i64(), "authors": r[4].as_i64() })
                });
                serde_json::json!({ "room": r[0].as_str(), "created": r[1].as_i64(), "digest": digest })
            })
            .collect();
        Response::json(&out)
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        match method {
            "add" => {
                let room: String = serde_json::from_slice(&payload)?;
                if !valid_room(&room) {
                    return Err(err!("bad room name"));
                }
                storage::sql("INSERT OR IGNORE INTO rooms(room, created) VALUES (?, ?)", params![room, now_ms()])?;
                Ok(serde_json::to_vec(&())?)
            }
            "list" => {
                let rows = storage::sql("SELECT room FROM rooms ORDER BY room", &[])?;
                let rooms: Vec<&str> = rows.rows.iter().filter_map(|r| r[0].as_str()).collect();
                Ok(serde_json::to_vec(&rooms)?)
            }
            "digest" => {
                let d: Digest = serde_json::from_slice(&payload)?;
                storage::sql(
                    "INSERT OR REPLACE INTO digests(room, since_ms, messages, authors) VALUES (?, ?, ?, ?)",
                    params![d.room, d.since_ms, d.messages, d.authors],
                )?;
                Ok(serde_json::to_vec(&())?)
            }
            _ => Err(err!("no method {method}")),
        }
    }
}
