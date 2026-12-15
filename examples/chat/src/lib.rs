//! A chat room on hibernatable WebSockets, plus streamed bodies.
//!
//!   GET  /room/<name>/ws?user=<u>     -> WebSocket into room <name>
//!   GET  /room/<name>/members         -> users connected (JSON)
//!   GET  /room/<name>/history         -> number of stored messages
//!   GET  /room/<name>/closes          -> close events the room received (JSON)
//!   GET  /room/<name>/blob?size=N     -> N streamed bytes from the actor, proxied
//!   POST /room/<name>/upload          -> streams the body to the actor: "bytes=N sum=S"
//!   POST /upload                      -> the worker reads the body as a stream
//!   GET  /gen?size=N                  -> N streamed bytes from the worker
//!   GET  /fetch?url=U                 -> streaming outbound fetch: "bytes=N chunks=K"
//!   GET  /proxy?url=U                 -> outbound fetch passed through to the client
//!   GET  /fetch-twice?url=U&ms=N      -> two such fetches in one event, one line each
//!   GET  /fetch-within?url=U&ms=N     -> buffered fetch with an N ms timeout:
//!                                        "status=S body=B" or "timeout=<bool> error=E"
//!   GET  /wsecho?url=U&text=T         -> the worker dials U, sends T, returns the reply
//!   POST /room/<name>/dial?url=U      -> the room dials a WebSocket server (tag "upstream")
//!   POST /room/<name>/upsend?text=T   -> the room writes, then sends T upstream
//!   POST /room/<name>/upclose         -> the room closes its upstream connections
//!   GET  /room/<name>/upstream        -> messages the room received upstream (JSON)
//!   GET  /room/<name>/upstreams       -> number of open upstream connections
//!
//! Messages on a socket: any text is broadcast as "<user>: <text>";
//! "/to <user> <text>" goes only to sockets tagged <user>; "whoami" answers
//! with the connection's attachment; "/nick <name>" changes it; "/bye" makes
//! the room close the socket. Binary messages are echoed.
use cytra_sdk::prelude::*;
use serde::{Deserialize, Serialize};

/// Byte `i` of a generated body.
fn pattern(i: u64) -> u8 {
    (i % 251) as u8
}

const CHUNK: usize = 256 << 10;

/// Write `size` pattern bytes to `w`.
fn generate(w: &mut stream::BodyWriter, size: u64) -> Result<()> {
    let mut buf = vec![0u8; CHUNK];
    let mut off = 0u64;
    while off < size {
        let n = (size - off).min(CHUNK as u64) as usize;
        for (j, b) in buf[..n].iter_mut().enumerate() {
            *b = pattern(off + j as u64);
        }
        w.write(&buf[..n])?;
        off += n as u64;
    }
    Ok(())
}

/// Read a body as a stream: (bytes, sum of bytes, chunks).
fn consume(mut body: stream::IncomingBody) -> Result<(u64, u64, u64)> {
    let (mut bytes, mut sum, mut chunks) = (0u64, 0u64, 0u64);
    while let Some(chunk) = body.read(1 << 20)? {
        bytes += chunk.len() as u64;
        chunks += 1;
        sum = chunk.iter().fold(sum, |s, b| s.wrapping_add(*b as u64));
    }
    Ok((bytes, sum, chunks))
}

/// The tag of connections the room dialed.
const UPSTREAM: &str = "upstream";

#[derive(Serialize, Deserialize)]
struct Who {
    user: String,
    joined_ms: i64,
}

pub struct Room {
    /// In-memory: events handled since this instance was built. It starts
    /// over after the room is evicted (hibernation) or moves.
    handled: u64,
}

impl Room {
    fn user_of(ws: &WebSocket) -> Result<String> {
        Ok(ws.attachment_json::<Who>()?.map(|w| w.user).unwrap_or_default())
    }

    fn broadcast(text: &str, except: Option<&WebSocket>) -> Result<()> {
        for ws in websocket::all(Some("all"))? {
            if Some(&ws) != except {
                ws.send(text)?;
            }
        }
        Ok(())
    }
}

impl Actor for Room {
    const STREAM_REQUESTS: bool = true;

    fn new(_id: ActorId) -> Self {
        storage::sql(
            "CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY, user TEXT, text TEXT, at INTEGER)",
            &[],
        )
        .expect("schema");
        storage::sql(
            "CREATE TABLE IF NOT EXISTS closes(id INTEGER PRIMARY KEY, user TEXT, code INTEGER, clean INTEGER)",
            &[],
        )
        .expect("schema");
        storage::sql("CREATE TABLE IF NOT EXISTS upstream(id INTEGER PRIMARY KEY, text TEXT)", &[]).expect("schema");
        Room { handled: 0 }
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        self.handled += 1;
        match req.path() {
            "/ws" => {
                let user = req.query("user").unwrap_or_else(|| "anon".into());
                let who = serde_json::to_vec(&Who { user: user.clone(), joined_ms: now_ms() })?;
                let ws = websocket::accept_with(&[&user, "all"], Some(&who))?;
                Ok(Response::websocket(&ws))
            }
            "/members" => {
                let mut users: Vec<String> = websocket::list(None)?
                    .iter()
                    .filter_map(|i| i.attachment_json::<Who>().ok().flatten().map(|w| w.user))
                    .collect();
                users.sort();
                Response::json(&users)
            }
            "/history" => {
                let n = storage::sql("SELECT count(*) FROM messages", &[])?.scalar_i64().unwrap_or(0);
                Ok(Response::text(n.to_string()))
            }
            "/closes" => {
                let rows = storage::sql("SELECT user, code, clean FROM closes ORDER BY id", &[])?;
                let out: Vec<serde_json::Value> = rows
                    .rows
                    .iter()
                    .map(|r| {
                        serde_json::json!({
                            "user": r[0].as_str(),
                            "code": r[1].as_i64(),
                            "clean": r[2].as_i64() == Some(1),
                        })
                    })
                    .collect();
                Response::json(&out)
            }
            "/blob" => {
                let size: u64 = req.query("size").and_then(|s| s.parse().ok()).unwrap_or(1 << 20);
                // A write before the stream: the stream's first byte waits
                // until it is durable.
                let n: i64 = storage::get_json("downloads")?.unwrap_or(0) + 1;
                storage::put_json("downloads", &n)?;
                let n = n.to_string();
                let mut w = stream::respond(
                    200,
                    &[("content-type", "application/octet-stream"), ("x-downloads", &n)],
                )?;
                generate(&mut w, size)?;
                w.finish()?;
                Ok(Response::streamed())
            }
            "/upload" => {
                let body = stream::request_body().ok_or_else(|| err!("no request body"))?;
                let (bytes, sum, _) = consume(body)?;
                storage::put_json("last_upload", &bytes)?;
                Ok(Response::text(format!("bytes={bytes} sum={sum}")))
            }
            "/dial" => {
                let url = req.query("url").ok_or_else(|| err!("url required"))?;
                let dials: i64 = storage::get_json("dials")?.unwrap_or(0) + 1;
                storage::put_json("dials", &dials)?;
                let who = serde_json::to_vec(&Who { user: "upstream".into(), joined_ms: now_ms() })?;
                let ws = websocket::connect_with(&url, &[("x-room-dials", &dials.to_string())], &[UPSTREAM], Some(&who))?;
                if req.query("fail").is_some() {
                    // The event fails: the connection it opened closes.
                    return Err(err!("deliberate failure after dialing"));
                }
                Ok(Response::text(ws.id()))
            }
            "/upsend" => {
                // A write, then a send upstream: the send waits until the
                // write is durable.
                let text = req.query("text").unwrap_or_default();
                storage::sql(
                    "INSERT INTO messages(user, text, at) VALUES ('room', ?, ?)",
                    params![text.clone(), now_ms()],
                )?;
                let ups = websocket::all(Some(UPSTREAM))?;
                for ws in &ups {
                    ws.send(text.as_str())?;
                }
                Ok(Response::text(ups.len().to_string()))
            }
            "/upclose" => {
                for ws in websocket::all(Some(UPSTREAM))? {
                    ws.close(1000, "room done")?;
                }
                Ok(Response::text("ok"))
            }
            "/upstreams" => Ok(Response::text(websocket::list(Some(UPSTREAM))?.len().to_string())),
            "/upstream" => {
                let rows = storage::sql("SELECT text FROM upstream ORDER BY id", &[])?;
                let out: Vec<&str> = rows.rows.iter().filter_map(|r| r[0].as_str()).collect();
                Response::json(&out)
            }
            _ => Ok(Response::not_found()),
        }
    }

    fn websocket_message(&mut self, ws: WebSocket, msg: Message) -> Result<()> {
        self.handled += 1;
        if ws.info()?.is_some_and(|i| i.tags.iter().any(|t| t == UPSTREAM)) {
            // A message from a server the room dialed.
            let text = match msg {
                Message::Text(t) => t,
                Message::Binary(b) => format!("{} bytes", b.len()),
            };
            storage::sql("INSERT INTO upstream(text) VALUES (?)", params![text])?;
            return Ok(());
        }
        let text = match msg {
            Message::Binary(b) => return ws.send(b),
            Message::Text(t) => t,
        };
        let user = Self::user_of(&ws)?;
        if text == "whoami" {
            let who: Option<Who> = ws.attachment_json()?;
            let reply = serde_json::json!({
                "user": who.as_ref().map(|w| w.user.clone()),
                "joined_ms": who.map(|w| w.joined_ms),
                "handled": self.handled,
            });
            return ws.send(reply.to_string());
        }
        if text == "/bye" {
            return ws.close(1000, "bye");
        }
        if let Some(nick) = text.strip_prefix("/nick ") {
            let mut who: Who = ws.attachment_json()?.ok_or_else(|| err!("no attachment"))?;
            who.user = nick.to_string();
            return ws.set_attachment_json(&who);
        }
        if let Some(rest) = text.strip_prefix("/to ") {
            let (to, body) = rest.split_once(' ').unwrap_or((rest, ""));
            for peer in websocket::all(Some(to))? {
                peer.send(format!("{user} (private): {body}"))?;
            }
            return Ok(());
        }
        storage::sql(
            "INSERT INTO messages(user, text, at) VALUES (?, ?, ?)",
            params![user.clone(), text.clone(), now_ms()],
        )?;
        Self::broadcast(&format!("{user}: {text}"), None)
    }

    fn websocket_close(&mut self, ws: WebSocket, code: u16, _reason: String, was_clean: bool) -> Result<()> {
        self.handled += 1;
        let user = Self::user_of(&ws)?;
        storage::sql(
            "INSERT INTO closes(user, code, clean) VALUES (?, ?, ?)",
            params![user.clone(), code as i64, was_clean as i64],
        )?;
        Self::broadcast(&format!("* {user} left"), Some(&ws))
    }
}

struct App;

impl Worker for App {
    // Upload routes stream; the others carry no body.
    const STREAM_REQUESTS: bool = true;

    fn fetch(mut req: Request) -> Result<Response> {
        let segs: Vec<String> = req.segments().into_iter().map(String::from).collect();
        let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
        match segs.as_slice() {
            ["room", name, rest @ ..] => {
                let room = actor("Room", *name);
                let query = req.url.split_once('?').map(|(_, q)| format!("?{q}")).unwrap_or_default();
                req.url = format!("/{}{query}", rest.join("/"));
                match rest {
                    // Streamed both ways, never buffered in the worker.
                    ["blob"] | ["upload"] => room.fetch_streaming(req, stream::request_body())?.respond(),
                    // The upgrade request goes to the room, which accepts it.
                    _ => room.fetch(req),
                }
            }
            ["upload"] => {
                let body = stream::request_body().ok_or_else(|| err!("no request body"))?;
                let (bytes, sum, _) = consume(body)?;
                Ok(Response::text(format!("bytes={bytes} sum={sum}")))
            }
            ["gen"] => {
                let size: u64 = req.query("size").and_then(|s| s.parse().ok()).unwrap_or(1 << 20);
                let mut w = stream::respond(200, &[("content-type", "application/octet-stream")])?;
                generate(&mut w, size)?;
                w.finish()?;
                Ok(Response::streamed())
            }
            ["fetch"] => {
                let url = req.query("url").ok_or_else(|| err!("url required"))?;
                let resp = stream::fetch(Request::get(url), None)?;
                let (bytes, sum, chunks) = consume(resp.body)?;
                Ok(Response::text(format!("bytes={bytes} chunks={chunks} sum={sum}")))
            }
            ["proxy"] => {
                let url = req.query("url").ok_or_else(|| err!("url required"))?;
                stream::fetch(Request::get(url), None)?.respond()
            }
            ["fetch-twice"] => {
                // Two fetches in one event; each line: "timeout=<bool> <status or error>".
                let url = req.query("url").ok_or_else(|| err!("url required"))?;
                let ms: u64 = req.query("ms").and_then(|s| s.parse().ok()).unwrap_or(1000);
                let mut out = Vec::new();
                for _ in 0..2 {
                    out.push(match fetch_with(Request::get(url.clone()), FetchOptions::timeout(std::time::Duration::from_millis(ms))) {
                        Ok(r) => format!("timeout=false status={}", r.status),
                        Err(e) => format!("timeout={} error={}", e.is_timeout(), e.0),
                    });
                }
                Ok(Response::text(out.join("\n")))
            }
            ["fetch-within"] => {
                let url = req.query("url").ok_or_else(|| err!("url required"))?;
                let ms: u64 = req.query("ms").and_then(|s| s.parse().ok()).unwrap_or(1000);
                match fetch_with(Request::get(url), FetchOptions::timeout(std::time::Duration::from_millis(ms))) {
                    Ok(r) => Ok(Response::text(format!("status={} body={}", r.status, r.text_body()?))),
                    Err(e) => Ok(Response::text(format!("timeout={} error={}", e.is_timeout(), e.0))),
                }
            }
            ["wsecho"] => {
                // A request-scoped client: send one message, wait for the reply.
                let url = req.query("url").ok_or_else(|| err!("url required"))?;
                let text = req.query("text").unwrap_or_default();
                let ws = websocket::dial(&url, &[])?;
                ws.send(text.as_str())?;
                let reply = ws.receive(std::time::Duration::from_secs(5))?;
                ws.close(1000, "done")?;
                match reply {
                    Some(websocket::ClientEvent::Message(Message::Text(t))) => Ok(Response::text(t)),
                    Some(other) => Ok(Response::new(502, format!("{other:?}"))),
                    None => Ok(Response::new(504, "no reply")),
                }
            }
            _ => Ok(Response::not_found()),
        }
    }
}

cytra_sdk::app!(worker = App, actors = [Room]);
