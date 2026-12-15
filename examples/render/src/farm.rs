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

/// `Beats:main`: when each node last showed it is alive, for the workflows'
/// watchdogs. Consumers beat about once a second while they render. The
/// beats are stored, so they survive a failover of this cell (it may die
/// with the node that was killed, and must still know that node went
/// quiet). `up_ms` says how long this cell has existed: a node it has never
/// heard from counts as silent only once that is longer than the threshold.
///
/// While this cell fails over, nobody's beats get through, so a live node
/// would look silent for as long as the outage lasted. Ages are therefore
/// capped by the time since this instance activated: after a failover, every
/// node gets a fresh threshold to beat again.
///
/// Calls: `beat` node, `ages` -> {ages: {node: ms since its last beat}, up_ms}.
pub struct Beats {
    activated: i64,
}

impl Actor for Beats {
    fn new(_id: ActorId) -> Self {
        storage::sql("CREATE TABLE IF NOT EXISTS beats(node TEXT PRIMARY KEY, at INTEGER NOT NULL)", &[]).expect("beats schema");
        Beats { activated: now_ms() }
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        match method {
            "beat" => {
                let node: String = serde_json::from_slice(&payload)?;
                if storage::get("since")?.is_none() {
                    storage::put_json("since", &now_ms())?;
                }
                storage::sql(
                    "INSERT INTO beats(node, at) VALUES (?, ?) ON CONFLICT(node) DO UPDATE SET at = excluded.at",
                    params![node, now_ms()],
                )?;
                Ok(b"null".to_vec())
            }
            "ages" => {
                let now = now_ms();
                let listening = now - self.activated;
                let mut ages = serde_json::Map::new();
                for r in storage::sql("SELECT node, at FROM beats", &[])?.rows {
                    if let (Some(n), Some(at)) = (r[0].as_str(), r[1].as_i64()) {
                        ages.insert(n.to_string(), json!((now - at).min(listening)));
                    }
                }
                let since = storage::get_json::<i64>("since")?.unwrap_or(now);
                Ok(serde_json::to_vec(&json!({ "ages": ages, "up_ms": (now - since).min(listening) }))?)
            }
            _ => Err(err!("no method {method}")),
        }
    }
}
