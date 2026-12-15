//! `Farm:main`: the list of jobs, newest first. A job's workflow adds it in
//! its first step, so a job is listed once it has started.
//!
//! Calls: `add` {id, title, by, tiles} (idempotent), `has` id -> bool.
//! Route: GET /jobs.
use cytra_sdk::prelude::*;
use cytra_sdk::serde_json::{self, json, Value};

pub struct Farm;

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Listing {
    pub id: String,
    pub title: String,
    pub by: String,
    pub tiles: u32,
}

impl Actor for Farm {
    fn new(_id: ActorId) -> Self {
        storage::sql(
            "CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, title TEXT NOT NULL, by TEXT NOT NULL,
                tiles INTEGER NOT NULL, created INTEGER NOT NULL)",
            &[],
        )
        .expect("jobs schema");
        Farm
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        match method {
            "add" => {
                let l: Listing = serde_json::from_slice(&payload)?;
                storage::sql(
                    "INSERT OR IGNORE INTO jobs(id, title, by, tiles, created) VALUES (?, ?, ?, ?, ?)",
                    params![l.id, l.title, l.by, l.tiles as i64, now_ms()],
                )?;
                Ok(b"null".to_vec())
            }
            "has" => {
                let id: String = serde_json::from_slice(&payload)?;
                let n = storage::sql("SELECT count(*) FROM jobs WHERE id = ?", params![id])?.scalar_i64().unwrap_or(0);
                Ok(serde_json::to_vec(&(n > 0))?)
            }
            _ => Err(err!("no method {method}")),
        }
    }

    fn fetch(&mut self, _req: Request) -> Result<Response> {
        let jobs: Vec<Value> = storage::sql("SELECT id, title, by, tiles, created FROM jobs ORDER BY created DESC, id", &[])?
            .rows
            .iter()
            .map(|r| json!({ "id": r[0].to_json(), "title": r[1].to_json(), "by": r[2].to_json(), "tiles": r[3].to_json(), "created": r[4].to_json() }))
            .collect();
        Response::json(&json!({ "jobs": jobs }))
    }
}
