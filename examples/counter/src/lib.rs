//! A Durable-Object-style counter, plus an alarm and actor-to-actor calls.
//!
//!   GET  /counter/<name>            -> current value
//!   POST /counter/<name>/inc        -> increments, returns new value
//!   POST /counter/<name>/alarm?in=ms -> schedules an alarm that adds 100
//!   GET  /total/<a>,<b>,...         -> sums counters via actor RPC
//!   GET  /kv/<key> | PUT /kv/<key>  -> KV namespace binding
//!   GET|PUT|DELETE /files/<key>     -> R2 bucket binding
//!   GET  /selfcall/<name>           -> writes, then calls itself (re-entrant): the
//!                                      nested call sees the write
//!   GET  /recurse/<name>/<depth>    -> nested re-entrant calls; too deep is refused
//!   GET  /pingpong/<x>/<y>          -> x writes, calls y, y calls back into x
//!   POST /counter/<name>/flaky-alarm -> an alarm that calls out, then fails once
//!   POST /counter/<name>/sql        -> runs the body as SQL (to test the guard)
//!   GET  /counter/<name>/fetch?url= -> outbound fetch from the actor
//!   cron triggers add 1 to counter "cron"
use cytra_sdk::prelude::*;

pub struct Counter {
    name: String,
    // In-memory state survives between events while the actor is resident.
    hits_since_wake: u64,
}

impl Counter {
    fn value() -> Result<i64> {
        Ok(storage::get_json::<i64>("value")?.unwrap_or(0))
    }
    fn add(n: i64) -> Result<i64> {
        let v = Self::value()? + n;
        storage::put_json("value", &v)?;
        storage::sql("INSERT INTO history(delta, at) VALUES (?, ?)", params![n, now_ms()])?;
        Ok(v)
    }
}

impl Actor for Counter {
    fn new(id: ActorId) -> Self {
        storage::sql(
            "CREATE TABLE IF NOT EXISTS history(id INTEGER PRIMARY KEY, delta INTEGER, at INTEGER)",
            &[],
        )
        .expect("schema");
        Counter { name: id.name, hits_since_wake: 0 }
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        self.hits_since_wake += 1;
        match (req.method.as_str(), req.path()) {
            ("GET", "/") => Response::json(&serde_json::json!({
                "value": Self::value()?,
                "hits_since_wake": self.hits_since_wake,
                "history": storage::sql("SELECT count(*) FROM history", &[])?.scalar_i64(),
            })),
            ("POST", "/inc") => Ok(Response::text(Self::add(1)?.to_string())),
            ("POST", "/fail") => {
                // Writes inside a failed event roll back.
                Self::add(1_000_000)?;
                Err(err!("deliberate failure"))
            }
            ("POST", "/flaky-alarm") => {
                storage::put_json("flaky", &true)?;
                storage::set_alarm(now_ms() + 50)?;
                Ok(Response::text("scheduled"))
            }
            ("POST", "/sql") => {
                let q = String::from_utf8_lossy(&req.body).to_string();
                match storage::sql(&q, &[]) {
                    Ok(_) => Ok(Response::text("ok")),
                    Err(e) => Ok(Response::new(400, e.0)),
                }
            }
            ("GET", "/fetch") => {
                let url = req.query("url").unwrap_or_default();
                let r = fetch(Request::get(&url))?;
                Ok(Response::text(format!("{}", r.status)))
            }
            ("POST", "/alarm") => {
                let delay: i64 = req.query("in").and_then(|v| v.parse().ok()).unwrap_or(1000);
                storage::set_alarm(now_ms() + delay)?;
                Ok(Response::text("scheduled"))
            }
            _ => Ok(Response::not_found()),
        }
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        match method {
            "get" => Ok(serde_json::to_vec(&Self::value()?)?),
            // Calls itself: a re-entrant call (cytra_logic::reentry).
            "selfcall" => {
                // The write commits and is durable before the outbound call
                // leaves; the re-entrant call runs as its own event.
                Self::add(1)?;
                let me = actor("Counter", self.name.clone());
                Ok(me.call("get", b"null")?)
            }
            // X.pingpong(Y): X writes, calls Y, and Y calls back into X
            // (re-entrant across nodes when X and Y live on different ones).
            "pingpong" => {
                let other: String = serde_json::from_slice(&payload)?;
                Self::add(1)?;
                Ok(actor("Counter", other).call("bounce", &serde_json::to_vec(&self.name)?)?)
            }
            "bounce" => {
                let caller: String = serde_json::from_slice(&payload)?;
                Ok(actor("Counter", caller).call("get", b"null")?)
            }
            "recurse" => {
                let depth: u32 = serde_json::from_slice(&payload)?;
                if depth == 0 {
                    return Ok(serde_json::to_vec(&Self::value()?)?);
                }
                let me = actor("Counter", self.name.clone());
                Ok(me.call("recurse", &serde_json::to_vec(&(depth - 1))?)?)
            }
            "add" => {
                let n: i64 = serde_json::from_slice(&payload)?;
                Ok(serde_json::to_vec(&Self::add(n)?)?)
            }
            _ => Err(err!("unknown method {method}")),
        }
    }

    fn alarm(&mut self) -> Result<()> {
        log::info("alarm fired");
        if storage::get_json::<bool>("flaky")?.unwrap_or(false) {
            // Count the attempt, call out (an output point commits it),
            // then fail the first time: the alarm must still be retried.
            let attempts = storage::get_json::<i64>("flaky_attempts")?.unwrap_or(0) + 1;
            storage::put_json("flaky_attempts", &attempts)?;
            let _ = Kv::new("CACHE").get("probe")?;
            if attempts < 2 {
                return Err(err!("first attempt fails after an outbound call"));
            }
            storage::put_json("flaky", &false)?;
        }
        Self::add(100)?;
        Ok(())
    }
}

struct App;

impl Worker for App {
    fn scheduled(cron: &str, at_ms: i64) -> Result<()> {
        App::scheduled(cron, at_ms)
    }

    fn fetch(mut req: Request) -> Result<Response> {
        let segs: Vec<String> = req.segments().into_iter().map(String::from).collect();
        match segs.first().map(String::as_str) {
            Some("counter") if segs.len() >= 2 => {
                req.url = format!("/{}", segs[2..].join("/"))
                    + &req.url.split_once('?').map(|(_, q)| format!("?{q}")).unwrap_or_default();
                actor("Counter", segs[1].clone()).fetch(req)
            }
            Some("total") if segs.len() == 2 => {
                let mut total = 0i64;
                for name in segs[1].split(',') {
                    total += actor("Counter", name).call_json::<_, i64>("get", &())?;
                }
                Ok(Response::text(total.to_string()))
            }
            Some("kv") if segs.len() == 2 => {
                let kv = Kv::new("CACHE");
                match req.method.as_str() {
                    "PUT" => {
                        kv.put(&segs[1], &req.body)?;
                        Ok(Response::status(204))
                    }
                    _ => Ok(match kv.get_text(&segs[1])? {
                        Some(v) => Response::text(v),
                        None => Response::not_found(),
                    }),
                }
            }
            Some("selfcall") if segs.len() == 2 => {
                match actor("Counter", segs[1].clone()).call("selfcall", b"null") {
                    Ok(v) => Ok(Response::new(200, v)),
                    Err(e) => Ok(Response::new(409, e.0)),
                }
            }
            Some("pingpong") if segs.len() == 3 => {
                let payload = serde_json::to_vec(&segs[2])?;
                match actor("Counter", segs[1].clone()).call("pingpong", &payload) {
                    Ok(v) => Ok(Response::new(200, v)),
                    Err(e) => Ok(Response::new(409, e.0)),
                }
            }
            Some("recurse") if segs.len() == 3 => {
                let depth: u32 = segs[2].parse().map_err(|_| err!("bad depth"))?;
                match actor("Counter", segs[1].clone()).call("recurse", &serde_json::to_vec(&depth)?) {
                    Ok(v) => Ok(Response::new(200, v)),
                    Err(e) => Ok(Response::new(409, e.0)),
                }
            }
            Some("files") if segs.len() >= 2 => {
                let files = Bucket::new("FILES");
                let key = segs[1..].join("/");
                match req.method.as_str() {
                    "PUT" => {
                        files.put(&key, &req.body)?;
                        Ok(Response::status(204))
                    }
                    "DELETE" => {
                        files.delete(&key)?;
                        Ok(Response::status(204))
                    }
                    _ if key == "_list" => Ok(Response::text(files.list("", 100)?.join("\n"))),
                    _ => Ok(match files.get(&key)? {
                        Some(b) => Response::new(200, b),
                        None => Response::not_found(),
                    }),
                }
            }
            Some("hello") => Ok(Response::text(format!(
                "hello from {}",
                var("GREETING_TARGET").unwrap_or_else(|| "cytra".into())
            ))),
            _ => Ok(Response::not_found()),
        }
    }
}

impl App {
    fn scheduled(cron: &str, _at_ms: i64) -> Result<()> {
        log::info(format!("cron {cron}"));
        actor("Counter", "cron").call_json::<_, i64>("add", &1)?;
        Ok(())
    }
}

cytra_sdk::app!(worker = App, actors = [Counter]);
