//! Static assets plus a D1 database.
//!
//! The node serves `public/` before this worker runs (see `assets` in
//! rcell.json). The worker handles `/api/*`:
//!
//!   GET    /api/notes             -> every note (D1 `all()`)
//!   POST   /api/notes             -> insert the body as a note (D1 `run()`)
//!   GET    /api/notes/<id>        -> one note (D1 `first()`), 404 if none
//!   PUT    /api/notes/<id>        -> replace its body
//!   DELETE /api/notes/<id>        -> delete it
//!   POST   /api/batch             -> insert a JSON array of bodies atomically
//!   POST   /api/exec              -> run the body as SQL with `exec()`
//!   POST   /api/query             -> run the body as one statement, rows + meta
//!   GET    /api/asset?path=/x     -> fetch an asset through the ASSETS binding
//!   POST   /api/tally/<name>      -> an actor that writes to D1 and its storage
//!
//! Any other path that reaches the worker answers `worker: <path>`.
use rcell_sdk::prelude::*;
use serde_json::json;

fn db() -> D1 {
    D1::new("DB")
}

fn meta_json(r: &D1Result) -> serde_json::Value {
    json!({
        "changes": r.meta.changes,
        "last_row_id": r.meta.last_row_id,
        "rows_written": r.meta.rows_written,
        "changed_db": r.meta.changed_db,
    })
}

/// An actor that uses D1 next to its own storage.
pub struct Tally {
    name: String,
}

impl Actor for Tally {
    fn new(id: ActorId) -> Self {
        Tally { name: id.name }
    }

    fn fetch(&mut self, _req: Request) -> Result<Response> {
        let hits: i64 = storage::get_json("hits")?.unwrap_or(0) + 1;
        storage::put_json("hits", &hits)?;
        db().prepare("INSERT INTO notes(body, tag) VALUES (?, 'actor')")
            .bind(params![format!("{} #{hits}", self.name)])
            .run()?;
        let total = db()
            .prepare("SELECT count(*) AS n FROM notes WHERE tag = 'actor'")
            .first_value("n")?
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        Response::json(&json!({ "hits": hits, "actor_notes": total }))
    }
}

struct App;

impl App {
    fn api(req: Request, segs: &[&str]) -> Result<Response> {
        match (req.method.as_str(), segs) {
            ("GET", ["notes"]) => {
                let r = db().prepare("SELECT id, body, tag FROM notes ORDER BY id").all()?;
                Response::json(&json!({ "results": r.results(), "meta": meta_json(&r) }))
            }
            ("POST", ["notes"]) => {
                let body = req.text()?;
                match db().prepare("INSERT INTO notes(body) VALUES (?)").bind(params![body]).run() {
                    Ok(r) => Response::json(&meta_json(&r)),
                    Err(e) => Ok(Response::new(409, e.0)),
                }
            }
            ("GET", ["notes", id]) => {
                let id: i64 = id.parse().map_err(|_| err!("bad id"))?;
                match db().prepare("SELECT id, body, tag FROM notes WHERE id = ?").bind(params![id]).first()? {
                    Some(row) => Response::json(&row),
                    None => Ok(Response::not_found()),
                }
            }
            ("PUT", ["notes", id]) => {
                let id: i64 = id.parse().map_err(|_| err!("bad id"))?;
                let r = db()
                    .prepare("UPDATE notes SET body = ?1 WHERE id = ?2")
                    .bind(params![req.text()?, id])
                    .run()?;
                Response::json(&meta_json(&r))
            }
            ("DELETE", ["notes", id]) => {
                let id: i64 = id.parse().map_err(|_| err!("bad id"))?;
                let r = db().prepare("DELETE FROM notes WHERE id = ?").bind(params![id]).run()?;
                Response::json(&meta_json(&r))
            }
            ("POST", ["batch"]) => {
                let bodies: Vec<String> = req.json()?;
                let stmts: Vec<_> = bodies
                    .iter()
                    .map(|b| db().prepare("INSERT INTO notes(body) VALUES (?)").bind(params![b.as_str()]))
                    .collect();
                match db().batch(&stmts) {
                    Ok(results) => Response::json(&json!({ "statements": results.len() })),
                    Err(e) => Ok(Response::new(409, e.0)),
                }
            }
            ("POST", ["exec"]) => match db().exec(&req.text()?) {
                Ok(r) => Response::json(&json!({ "count": r.count })),
                Err(e) => Ok(Response::new(400, e.0)),
            },
            ("POST", ["query"]) => match db().prepare(req.text()?).all() {
                Ok(r) => Response::json(&json!({
                    "columns": r.columns,
                    "results": r.results(),
                    "meta": meta_json(&r),
                })),
                Err(e) => Ok(Response::new(400, e.0)),
            },
            ("GET", ["asset"]) => {
                let path = req.query("path").unwrap_or_else(|| "/".into());
                let mut asset = Request::get(path);
                if let Some(tag) = req.header("if-none-match") {
                    asset = asset.with_header("if-none-match", tag);
                }
                Ok(Assets::new("ASSETS").fetch(asset)?.with_header("x-via", "binding"))
            }
            (_, ["tally", name]) => actor("Tally", name.to_string()).fetch(req),
            _ => Ok(Response::not_found()),
        }
    }
}

impl Worker for App {
    fn fetch(req: Request) -> Result<Response> {
        let path = req.path().to_string();
        let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        match segs.split_first() {
            Some((&"api", rest)) => {
                let rest: Vec<&str> = rest.to_vec();
                App::api(req.clone(), &rest)
            }
            _ => Ok(Response::text(format!("worker: {path}")).with_header("x-served-by", "worker")),
        }
    }
}

rcell_sdk::app!(worker = App, actors = [Tally]);
