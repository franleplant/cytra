//! `Board:main`: the painters' leaderboard, fed by the credits queue.
//! Delivery is at least once, so each credit is keyed by its paint
//! (`tile`, `seq`) and counted once.
//!
//! Calls: `credit` ([Credit] list) -> number newly counted. Route: GET /top.
use crate::protocol::Credit;
use cytra_sdk::prelude::*;

pub struct Board;

impl Actor for Board {
    fn new(_id: ActorId) -> Self {
        storage::sql(
            "CREATE TABLE IF NOT EXISTS credits(tile TEXT NOT NULL, seq INTEGER NOT NULL, by TEXT NOT NULL,
                n INTEGER NOT NULL, PRIMARY KEY (tile, seq))",
            &[],
        )
        .expect("credits schema");
        Board
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        match req.path() {
            "/top" => {
                let rows = storage::sql(
                    "SELECT by, sum(n), count(*) FROM credits GROUP BY by ORDER BY sum(n) DESC",
                    &[],
                )?;
                let top: Vec<serde_json::Value> = rows
                    .rows
                    .iter()
                    .map(|r| serde_json::json!({ "by": r[0].as_str(), "pixels": r[1].as_i64(), "paints": r[2].as_i64() }))
                    .collect();
                let total = storage::sql("SELECT coalesce(sum(n), 0), count(*) FROM credits", &[])?;
                let t = total.rows.first();
                Response::json(&serde_json::json!({
                    "pixels": t.and_then(|r| r[0].as_i64()).unwrap_or(0),
                    "paints": t.and_then(|r| r[1].as_i64()).unwrap_or(0),
                    "top": top,
                }))
            }
            _ => Ok(Response::not_found()),
        }
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        match method {
            "credit" => {
                let credits: Vec<Credit> = serde_json::from_slice(&payload)?;
                let mut added = 0;
                for c in credits {
                    added += storage::sql(
                        "INSERT OR IGNORE INTO credits(tile, seq, by, n) VALUES (?, ?, ?, ?)",
                        params![c.tile, c.seq, c.by, c.n],
                    )?
                    .rows_written;
                }
                Ok(serde_json::to_vec(&added)?)
            }
            _ => Err(err!("no method {method}")),
        }
    }
}
