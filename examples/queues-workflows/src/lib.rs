//! Queues and Workflows on cytra.
//!
//!   POST /send/<BINDING>?delay=s     body -> one message (text)
//!   POST /send-batch/<BINDING>       ["a","b",...] -> one durable batch
//!   GET  /sink                       every delivery and step side effect
//!   POST /wf/<BINDING>?id=<id>       params JSON -> creates an instance
//!   GET  /wf/<BINDING>/<id>          instance status
//!   GET  /wf-find/<BINDING>/<id>     "none", or the status (Workflow::find)
//!   POST /wf/<BINDING>/<id>/<pause|resume|terminate>
//!   POST /wf/<BINDING>/<id>/event/<type>   JSON payload -> sendEvent
//!
//! The consumer records every delivery in the `Sink` actor (with the node
//! that ran it, `var("CYTRA_NODE_ID")`), then settles
//! by body prefix: `retry...` retries the message, `throw...` makes the
//! handler fail (unsettled messages retry), `slow...` takes 1.5 s, anything
//! else is acknowledged. A batch holding a `hold...` message takes 600 ms
//! and is counted in the Sink's `<queue>:in-flight` gauge while it runs,
//! whose peak is the `<queue>:peak` counter. `linger <ms> <ws-url>` holds a
//! WebSocket to the test's server open while the handler runs, waiting
//! <ms> on the first attempt. After `max_retries` a message moves to the
//! dead-letter queue, whose deliveries are recorded and acknowledged.
use cytra_sdk::prelude::*;
use cytra_sdk::serde_json::{self, json, Value};
use std::time::Duration;

/// Records queue deliveries and counts workflow side effects.
pub struct Sink;

impl Actor for Sink {
    fn new(_id: ActorId) -> Self {
        storage::sql(
            "CREATE TABLE IF NOT EXISTS deliveries(seq INTEGER PRIMARY KEY, record TEXT NOT NULL)",
            &[],
        )
        .expect("schema");
        storage::sql(
            "CREATE TABLE IF NOT EXISTS counters(key TEXT PRIMARY KEY, n INTEGER NOT NULL)",
            &[],
        )
        .expect("schema");
        Sink
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        match method {
            "record" => {
                let record = String::from_utf8(payload)?;
                storage::sql("INSERT INTO deliveries(record) VALUES (?)", params![record])?;
                Ok(b"null".to_vec())
            }
            "bump" => {
                let key: String = serde_json::from_slice(&payload)?;
                storage::sql(
                    "INSERT INTO counters(key, n) VALUES (?, 1) ON CONFLICT(key) DO UPDATE SET n = n + 1",
                    params![key.clone()],
                )?;
                let n = storage::sql("SELECT n FROM counters WHERE key = ?", params![key])?
                    .scalar_i64()
                    .unwrap_or(0);
                Ok(serde_json::to_vec(&n)?)
            }
            // A gauge of handlers running at once, and its peak.
            "enter" | "leave" => {
                let key: String = serde_json::from_slice(&payload)?;
                let delta: i64 = if method == "enter" { 1 } else { -1 };
                storage::sql(
                    "INSERT INTO counters(key, n) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET n = n + ?2",
                    params![format!("{key}:in-flight"), delta],
                )?;
                storage::sql(
                    "INSERT INTO counters(key, n) SELECT ?1, n FROM counters WHERE key = ?2 \
                     ON CONFLICT(key) DO UPDATE SET n = max(n, excluded.n)",
                    params![format!("{key}:peak"), format!("{key}:in-flight")],
                )?;
                Ok(b"null".to_vec())
            }
            _ => Err(err!("unknown method {method}")),
        }
    }

    fn fetch(&mut self, _req: Request) -> Result<Response> {
        let deliveries: Vec<Value> = storage::sql("SELECT record FROM deliveries ORDER BY seq", &[])?
            .rows
            .iter()
            .filter_map(|r| r[0].as_str().and_then(|s| serde_json::from_str(s).ok()))
            .collect();
        let mut counters = serde_json::Map::new();
        for r in storage::sql("SELECT key, n FROM counters", &[])?.rows {
            if let (Some(k), Some(n)) = (r[0].as_str(), r[1].as_i64()) {
                counters.insert(k.to_string(), json!(n));
            }
        }
        Response::json(&json!({ "deliveries": deliveries, "counters": counters }))
    }
}

fn sink() -> ActorStub {
    actor("Sink", "main")
}

#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct SignupParams {
    name: String,
    /// Sleep this long between the first and second step.
    sleep_ms: u64,
    /// The `flaky` step panics (traps) this many times first...
    panic_times: i64,
    /// ... then fails this many times before it succeeds.
    fail_times: i64,
    /// Retries allowed for the `flaky` step.
    retries: u32,
    /// A `big` step returns a string this long (0: no such step).
    big: usize,
    /// Handle the final error of `flaky` and `big` instead of returning it.
    catch: bool,
}

/// create-user -> sleep -> flaky (retried) -> [big] -> send-email.
pub struct SignupFlow;

impl WorkflowEntrypoint for SignupFlow {
    fn new() -> Self {
        SignupFlow
    }

    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<Value> {
        let p: SignupParams = event.payload_json()?;
        let id = event.instance_id.clone();
        // Side effects live inside steps; the Sink counts how often each ran.
        let bump = |what: &str| -> Result<i64> { sink().call_json("bump", &format!("{id}:{what}")) };

        let user: String = step.do_("create-user", || {
            bump("create-user")?;
            Ok(format!("user-{}", p.name))
        })?;
        if p.sleep_ms > 0 {
            step.sleep("wait", Duration::from_millis(p.sleep_ms))?;
        }
        let config = StepConfig {
            retries: RetryPolicy {
                limit: p.retries,
                delay: Duration::from_millis(200),
                backoff: Backoff::Constant,
            },
        };
        let mut caught = Vec::new();
        let flaky = step.do_with("flaky", config, || {
            let n = bump("flaky")?;
            if n <= p.panic_times {
                panic!("flaky panic {n}");
            }
            if n <= p.panic_times + p.fail_times {
                Err(err!("flaky failure {n}"))
            } else {
                Ok(n)
            }
        });
        let attempts: i64 = match flaky {
            Ok(n) => n,
            // A step's final error is a value `run` can handle.
            Err(e) if p.catch && e.is_step_failure() => {
                step.do_("fallback", || bump("fallback"))?;
                caught.push(e.0);
                -1
            }
            Err(e) => return Err(e),
        };
        if p.big > 0 {
            match step.do_("big", || Ok("x".repeat(p.big))) {
                Ok(s) => drop(s),
                Err(e) if p.catch && e.is_step_failure() => caught.push(e.0),
                Err(e) => return Err(e),
            }
        }
        step.do_("send-email", || {
            bump("send-email")?;
            Ok(())
        })?;
        let mut out = json!({ "user": user, "flaky_attempts": attempts });
        if p.catch {
            out["caught"] = json!(caught);
        }
        Ok(out)
    }
}

#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct ApprovalParams {
    /// Sleep this long before the first wait.
    sleep_ms: u64,
    /// How long each wait lasts (default: 60 s).
    timeout_ms: u64,
    /// Wait once, handling a timeout (with a default payload) in `run`.
    catch_timeout: bool,
}

/// start -> sleep -> wait "first" -> between -> wait "second" -> finish.
/// Both waits expect a `vote` event, so each consumes one.
pub struct ApprovalFlow;

impl WorkflowEntrypoint for ApprovalFlow {
    fn new() -> Self {
        ApprovalFlow
    }

    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<Value> {
        let p: ApprovalParams = event.payload_json()?;
        let id = event.instance_id.clone();
        let bump = |what: &str| -> Result<i64> { sink().call_json("bump", &format!("{id}:{what}")) };
        let timeout = Duration::from_millis(if p.timeout_ms == 0 { 60_000 } else { p.timeout_ms });

        step.do_("start", || bump("start"))?;
        if p.sleep_ms > 0 {
            step.sleep("before-wait", Duration::from_millis(p.sleep_ms))?;
        }
        if p.catch_timeout {
            let first = match step.wait_for_event("first", "vote", timeout) {
                Ok(ev) => ev.payload,
                Err(e) => {
                    // Outside a step on purpose: this counts every replay
                    // that saw an error here. A wait that suspends the
                    // replay never returns, so only a real timeout does.
                    bump(if e.is_timeout() { "caught-timeout" } else { "caught-other" })?;
                    if !e.is_timeout() {
                        return Err(e);
                    }
                    json!("default")
                }
            };
            step.do_("finish", || bump("finish"))?;
            return Ok(json!({ "first": first }));
        }
        // A timeout fails the step; `?` errors the instance with it.
        let first = step.wait_for_event("first", "vote", timeout)?;
        step.do_("between", || bump("between"))?;
        let second = step.wait_for_event("second", "vote", timeout)?;
        step.do_("finish", || bump("finish"))?;
        Ok(json!({
            "first": first.payload,
            "second": second.payload,
            "type": first.event_type,
            "ordered": first.timestamp_ms <= second.timestamp_ms,
        }))
    }
}

struct App;

impl Worker for App {
    fn fetch(req: Request) -> Result<Response> {
        let segs: Vec<String> = req.segments().into_iter().map(String::from).collect();
        let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
        match (req.method.as_str(), segs.as_slice()) {
            ("POST", ["send", binding]) => {
                let opts = SendOptions {
                    delay_seconds: req.query("delay").and_then(|d| d.parse().ok()),
                    content_type: Some("text".into()),
                };
                Queue::new(binding).send(req.body.clone(), opts)?;
                Ok(Response::new(202, "queued"))
            }
            ("POST", ["send-batch", binding]) => {
                let bodies: Vec<String> = req.json()?;
                Queue::new(binding).send_batch(bodies.into_iter().map(SendRequest::text))?;
                Ok(Response::new(202, "queued"))
            }
            ("GET", ["sink"]) => sink().fetch(Request::get("/")),
            ("POST", ["wf", binding]) => {
                let params: Value = if req.body.is_empty() { json!({}) } else { req.json()? };
                let id = req.query("id");
                match Workflow::new(binding).create(id.as_deref(), &params) {
                    Ok(inst) => Ok(Response::text(inst.id)),
                    Err(e) => Ok(Response::new(409, e.0)),
                }
            }
            ("GET", ["wf-find", binding, id]) => match Workflow::new(binding).find(id)? {
                Some(inst) => Ok(Response::text(inst.status()?.status.as_str())),
                None => Ok(Response::text("none")),
            },
            ("GET", ["wf", binding, id]) => match Workflow::new(binding).get(id) {
                Ok(inst) => {
                    let s = inst.status()?;
                    Response::json(&json!({
                        "status": s.status.as_str(),
                        "output": s.output,
                        "error": s.error,
                    }))
                }
                Err(e) => Ok(Response::new(404, e.0)),
            },
            ("POST", ["wf", binding, id, "event", event_type]) => {
                let payload: Value = if req.body.is_empty() { Value::Null } else { req.json()? };
                let inst = match Workflow::new(binding).get(id) {
                    Ok(i) => i,
                    Err(e) => return Ok(Response::new(404, e.0)),
                };
                match inst.send_event(event_type, &payload) {
                    Ok(()) => Ok(Response::text("sent")),
                    Err(e) => Ok(Response::new(409, e.0)),
                }
            }
            ("POST", ["wf", binding, id, action]) => {
                let inst = match Workflow::new(binding).get(id) {
                    Ok(i) => i,
                    Err(e) => return Ok(Response::new(404, e.0)),
                };
                let r = match *action {
                    "pause" => inst.pause(),
                    "resume" => inst.resume(),
                    "terminate" => inst.terminate(),
                    _ => return Ok(Response::not_found()),
                };
                match r {
                    Ok(()) => Ok(Response::text("ok")),
                    Err(e) => Ok(Response::new(409, e.0)),
                }
            }
            _ => Ok(Response::not_found()),
        }
    }

    fn queue(batch: MessageBatch) -> Result<()> {
        let size = batch.messages.len();
        let hold = batch.messages.iter().any(|m| m.text().unwrap_or_default().starts_with("hold"));
        if hold {
            sink().call_json::<_, ()>("enter", &batch.queue)?;
        }
        let mut fail = false;
        for m in &batch.messages {
            let body = m.text().unwrap_or_default();
            sink().call(
                "record",
                &serde_json::to_vec(&json!({
                    "queue": batch.queue,
                    "id": m.id,
                    "body": body,
                    "attempts": m.attempts,
                    "batch_size": size,
                    "timestamp": m.timestamp_ms,
                    "at": now_ms(),
                    "node": var("CYTRA_NODE_ID"),
                }))?,
            )?;
            if body.starts_with("slow") {
                std::thread::sleep(Duration::from_millis(1500));
            }
            if let Some(rest) = body.strip_prefix("linger ") {
                // `linger <ms> <ws-url>`: hold a WebSocket to
                // `<ws-url>/<queue>/<id>` open for as long as this handler
                // runs (it closes when the instance ends), and on the first
                // attempt wait <ms> in a host call for a message that never
                // comes.
                let (ms, url) = rest.split_once(' ').unwrap_or((rest, ""));
                let sock = websocket::dial(&format!("{url}/{}/{}", batch.queue, m.id), &[])?;
                if m.attempts == 1 {
                    let _ = sock.receive(Duration::from_millis(ms.parse().unwrap_or(0)));
                }
                m.ack();
                continue;
            }
            if batch.queue.ends_with("-dlq") {
                // Dead letters are only recorded.
                m.ack();
            } else if body.starts_with("retry") {
                m.retry();
            } else if body.starts_with("throw") {
                // Left unsettled: the failed handler retries it.
                fail = true;
            } else {
                m.ack();
            }
        }
        if hold {
            std::thread::sleep(Duration::from_millis(600));
            sink().call_json::<_, ()>("leave", &batch.queue)?;
        }
        if fail {
            return Err(err!("deliberate consumer failure"));
        }
        Ok(())
    }
}

cytra_sdk::app!(worker = App, actors = [Sink], workflows = [SignupFlow, ApprovalFlow]);
