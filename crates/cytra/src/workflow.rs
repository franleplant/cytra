//! Workflows: each instance is a host-implemented cell
//! (`workflow/<name>/<id>`) whose replicated SQLite database holds the
//! params, the status, every finished step's result, and the deadlines of
//! sleeps and step retries.
//!
//! Execution is deterministic replay. The instance's alarm means "make
//! progress": the alarm event replays the guest's `run` from the start with
//! the stored results of every finished step. The guest runs at most one
//! new step per replay and reports it (`step-done`, `step-failed`, `sleep`,
//! `complete`, `failed`); the cell stores the outcome in one transaction,
//! makes it durable (bucket proof), and sets the alarm: now to continue,
//! a deadline to sleep or back off, nothing when the instance is finished.
//! Code after a step therefore never runs before the step's result is in
//! the bucket, and a new owner after failover replays from the stored
//! results without re-running finished steps.
//!
//! Each replay is its own cell event, so `status`, `pause` and `terminate`
//! interleave with a running instance between steps.
//!
//! Failures: a step closure that returns an error, and a replay that traps
//! while a step's closure runs (a panic, the event deadline, the memory
//! limit; the guest announces each step with `step-started`), are failed
//! attempts of that step, retried under its policy. After the last attempt
//! the step completes with its failure, which the next replay returns to
//! `run` as an error: the instance errors only if `run` returns an error,
//! as on Cloudflare. A trap outside any step errors the instance, and a
//! replay whose instance cannot be created is tried again with backoff.
//! Stored results are limited to 1 MiB each and [`MAX_TOTAL_RESULTS`]
//! together, since every replay receives all of them.
//!
//! Events (`waitForEvent` / `sendEvent`): `wf_events` holds every event
//! sent to the instance, and `wf_waits` the type each wait step expects. A
//! wait is a step of kind `event` whose `wake_ms` is its timeout. An event
//! and a wait meet in one transaction, whichever comes second: a send that
//! finds a pending wait completes it (and kicks the instance), and a wait
//! that finds a pending event consumes the oldest one. Either way the
//! event's `step` column and the step's result change together, so an
//! acknowledged event is never lost and a consumed one is never given to
//! a second wait, across replays and failovers. A wait whose deadline
//! passes first completes with a timeout result, which the SDK returns to
//! `run` as an error.

use crate::engine;
use crate::node::Node;
use crate::queue::{in_txn, set_alarm};
use crate::types::{now_ms, Event, Reply, Scope, WorkflowOp};
use anyhow::{anyhow, bail, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS wf_instance(
  id INTEGER PRIMARY KEY CHECK (id = 1),
  instance_id TEXT NOT NULL,
  params BLOB NOT NULL,
  status TEXT NOT NULL,
  output BLOB,
  error TEXT,
  created_ms INTEGER NOT NULL,
  updated_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS wf_steps(
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL UNIQUE,
  kind TEXT NOT NULL,
  done INTEGER NOT NULL DEFAULT 0,
  result BLOB,
  attempts INTEGER NOT NULL DEFAULT 0,
  error TEXT,
  wake_ms INTEGER
);
CREATE TABLE IF NOT EXISTS wf_events(
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  type TEXT NOT NULL,
  payload BLOB NOT NULL,
  timestamp_ms INTEGER NOT NULL,
  step TEXT
);
CREATE INDEX IF NOT EXISTS wf_events_pending ON wf_events(type, seq) WHERE step IS NULL;
CREATE TABLE IF NOT EXISTS wf_waits(step TEXT PRIMARY KEY, type TEXT NOT NULL) WITHOUT ROWID;
";

/// A step result, the params and the output are each limited to 1 MiB.
pub const MAX_PAYLOAD: usize = 1 << 20;

/// Every replay hands all stored step results to the guest, so together
/// they (with the events still waiting for a wait step) are limited to
/// 16 MiB: a step result or an event that would pass it is refused.
pub const MAX_TOTAL_RESULTS: usize = 16 << 20;

/// How many times a replay whose instance cannot be created is tried again
/// (with exponential backoff from 1 s) before the instance errors.
const MAX_REPLAY_RETRIES: i64 = 6;

/// The stored result of a step that failed after its last retry: a 0 byte
/// (no JSON value starts with one), then the error. The SDK returns it to
/// `run` as an error.
fn failed_result(error: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(error.len() + 1);
    out.push(0);
    out.extend_from_slice(error.as_bytes());
    out
}

/// Bytes the next replay hands the guest: stored results, plus the
/// payloads of events no wait has consumed yet.
fn stored_bytes(c: &Connection) -> Result<usize> {
    let n: i64 = c.query_row(
        "SELECT (SELECT coalesce(sum(length(result)), 0) FROM wf_steps)
              + (SELECT coalesce(sum(length(payload)), 0) FROM wf_events WHERE step IS NULL)",
        [],
        |r| r.get(0),
    )?;
    Ok(n as usize)
}

/// Why a new step result of `len` bytes cannot be stored, if it cannot.
fn refuse_result(c: &Connection, step: &str, len: usize) -> Result<Option<String>> {
    if len > MAX_PAYLOAD {
        return Ok(Some(format!("step {step}: the result is {len} bytes; the limit is 1 MiB")));
    }
    let total = stored_bytes(c)? + len;
    if total > MAX_TOTAL_RESULTS {
        return Ok(Some(format!(
            "step {step}: the instance's step results would reach {total} bytes; the limit is 16 MiB in total"
        )));
    }
    Ok(None)
}

/// Complete `step` with its failure: the next replay returns `error` to
/// `run`, which may handle it or propagate it (erroring the instance).
fn fail_step(c: &Connection, step: &str, error: &str) -> Result<()> {
    c.execute(
        "INSERT INTO wf_steps(name, kind, done, result, attempts, error) VALUES (?1, 'do', 1, ?2, 1, ?3)
         ON CONFLICT(name) DO UPDATE SET done = 1, result = ?2, error = ?3, wake_ms = NULL",
        params![step, failed_result(error), error],
    )?;
    set_status(c, "running")?;
    set_alarm(c, Some(now_ms()))
}

/// Events an instance keeps before a wait consumes them.
pub const MAX_PENDING_EVENTS: i64 = 10_000;

/// Validate an event before it is sent: the type is 1-100 characters of
/// `[A-Za-z0-9_-]` and the payload is JSON of at most 1 MiB.
pub fn check_event(event_type: &str, payload: &[u8]) -> Result<(), String> {
    if !valid_id(event_type) {
        return Err("an event type is 1-100 characters of [A-Za-z0-9_-]".into());
    }
    if payload.len() > MAX_PAYLOAD {
        return Err("an event payload is at most 1 MiB".into());
    }
    serde_json::from_slice::<serde_json::Value>(payload).map_err(|e| format!("an event payload must be JSON: {e}"))?;
    Ok(())
}

/// The stored result of an event wait whose deadline passed first. It
/// depends only on the step, so every replay sees the same value.
fn timeout_result(step: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({ "timeout": format!("waitForEvent step {step} timed out") }))
        .unwrap_or_default()
}

/// Give the oldest pending event of `event_type` to the wait `step`: the
/// event is marked consumed and the step completes with it, in the caller's
/// transaction. False when no such event is pending.
fn consume(c: &Connection, step: &str, event_type: &str) -> Result<bool> {
    let ev: Option<(i64, Vec<u8>, i64)> = c
        .query_row(
            "SELECT seq, payload, timestamp_ms FROM wf_events WHERE step IS NULL AND type = ? ORDER BY seq LIMIT 1",
            [event_type],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((seq, payload, timestamp)) = ev else { return Ok(false) };
    let payload: serde_json::Value = serde_json::from_slice(&payload).unwrap_or(serde_json::Value::Null);
    let result = serde_json::to_vec(&serde_json::json!({
        "event": { "type": event_type, "payload": payload, "timestamp": timestamp }
    }))?;
    c.execute("UPDATE wf_events SET step = ? WHERE seq = ?", params![step, seq])?;
    c.execute(
        "UPDATE wf_steps SET done = 1, result = ?, wake_ms = NULL WHERE name = ?",
        params![result, step],
    )?;
    Ok(true)
}

/// What `status` reports, as carried between nodes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Info {
    pub status: String,
    #[serde(default)]
    pub output: Option<serde_json::Value>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub steps: Vec<StepInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepInfo {
    pub name: String,
    pub kind: String,
    pub done: bool,
    pub attempts: u32,
    #[serde(default)]
    pub error: Option<String>,
}

const ACTIVE: [&str; 3] = ["queued", "running", "waiting"];

/// A valid instance id: 1-100 characters of `[A-Za-z0-9_-]`, as on
/// Cloudflare.
pub fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 100 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

struct Instance {
    instance_id: String,
    params: Vec<u8>,
    status: String,
    created_ms: i64,
}

fn instance(conn: &Connection) -> Result<Option<Instance>> {
    Ok(conn
        .query_row(
            "SELECT instance_id, params, status, created_ms FROM wf_instance WHERE id = 1",
            [],
            |r| {
                Ok(Instance {
                    instance_id: r.get(0)?,
                    params: r.get(1)?,
                    status: r.get(2)?,
                    created_ms: r.get(3)?,
                })
            },
        )
        .optional()?)
}

fn set_status(conn: &Connection, status: &str) -> Result<()> {
    conn.execute(
        "UPDATE wf_instance SET status = ?, updated_ms = ? WHERE id = 1",
        params![status, now_ms()],
    )?;
    Ok(())
}

fn info(conn: &Connection) -> Result<Option<Info>> {
    let row: Option<(String, Option<Vec<u8>>, Option<String>)> = conn
        .query_row("SELECT status, output, error FROM wf_instance WHERE id = 1", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .optional()?;
    let Some((status, output, error)) = row else { return Ok(None) };
    let mut stmt = conn.prepare("SELECT name, kind, done, attempts, error FROM wf_steps ORDER BY seq")?;
    let steps = stmt
        .query_map([], |r| {
            Ok(StepInfo {
                name: r.get(0)?,
                kind: r.get(1)?,
                done: r.get(2)?,
                attempts: r.get(3)?,
                error: r.get(4)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(Info {
        status,
        output: output.and_then(|b| serde_json::from_slice(&b).ok()),
        error,
        steps,
    }))
}

/// The delay before retry number `attempt` (1-based) of a failed step.
fn backoff_ms(policy: &engine::RetryPolicy, attempt: u32) -> i64 {
    use engine::Backoff;
    let d = policy.delay_ms.min(86_400_000) as i64;
    let ms = match policy.backoff {
        Backoff::Constant => d,
        Backoff::Linear => d.saturating_mul(attempt as i64),
        Backoff::Exponential => d.saturating_mul(1i64 << (attempt.saturating_sub(1)).min(30)),
    };
    ms.min(86_400_000)
}

/// The error a workflow cell answers for an absent instance. Part of the
/// wire protocol between nodes: `status_of` turns exactly this into None.
pub const NOT_FOUND: &str = "workflow instance not found";

fn error(message: impl Into<String>) -> Reply {
    Reply::Error { message: message.into() }
}

/// Handle one event of the workflow instance cell `name/id`.
pub async fn event(
    conn: &Connection,
    node: &Arc<Node>,
    scope: &Scope,
    name: &str,
    event: Event,
    chain: &[String],
) -> Result<Reply> {
    let Event::Workflow { op } = event else {
        return match event {
            Event::Alarm => run(conn, node, scope, name, chain).await,
            other => bail!("unexpected event for a workflow instance: {other:?}"),
        };
    };
    let now = now_ms();
    let current = instance(conn)?;
    Ok(match op {
        WorkflowOp::Create { params } => {
            if current.is_some() {
                return Ok(error("workflow instance already exists"));
            }
            let Scope::Workflow { id, .. } = scope else { unreachable!() };
            in_txn(conn, |c| {
                c.execute(
                    "INSERT INTO wf_instance(id, instance_id, params, status, created_ms, updated_ms) VALUES (1, ?, ?, 'queued', ?, ?)",
                    params![id, params, now, now],
                )?;
                set_alarm(c, Some(now))
            })?;
            Reply::Unit
        }
        // A cell holding no instance (a create that never committed) answers
        // the NOT_FOUND error, the wire shape every node version expects;
        // callers that need absence as a value match it exactly.
        WorkflowOp::Status => match info(conn)? {
            Some(i) => Reply::Bytes { data: serde_json::to_vec(&i)? },
            None => error(NOT_FOUND),
        },
        WorkflowOp::Pause => {
            let Some(inst) = current else { return Ok(error("workflow instance not found")) };
            match inst.status.as_str() {
                "paused" => {}
                s if ACTIVE.contains(&s) => in_txn(conn, |c| {
                    set_status(c, "paused")?;
                    set_alarm(c, None)
                })?,
                s => return Ok(error(format!("cannot pause a {s} instance"))),
            }
            Reply::Unit
        }
        WorkflowOp::Resume => {
            let Some(inst) = current else { return Ok(error("workflow instance not found")) };
            if inst.status == "paused" {
                in_txn(conn, |c| {
                    // Keep pending sleeps and retry back-offs where they were.
                    let pending: Option<i64> =
                        c.query_row("SELECT min(wake_ms) FROM wf_steps WHERE done = 0", [], |r| r.get(0))?;
                    let at = pending.unwrap_or(now).max(now);
                    set_status(c, if at > now { "waiting" } else { "queued" })?;
                    set_alarm(c, Some(at))
                })?;
            }
            Reply::Unit
        }
        WorkflowOp::Terminate => {
            let Some(inst) = current else { return Ok(error("workflow instance not found")) };
            match inst.status.as_str() {
                "terminated" => {}
                s if ACTIVE.contains(&s) || s == "paused" => in_txn(conn, |c| {
                    set_status(c, "terminated")?;
                    set_alarm(c, None)
                })?,
                s => return Ok(error(format!("cannot terminate a {s} instance"))),
            }
            Reply::Unit
        }
        WorkflowOp::SendEvent { event_type, payload } => {
            let Some(inst) = current else { return Ok(error("workflow instance not found")) };
            if let Err(e) = check_event(&event_type, &payload) {
                return Ok(error(e));
            }
            let status = inst.status.as_str();
            if !ACTIVE.contains(&status) && status != "paused" {
                return Ok(error(format!("cannot send an event to a {status} instance")));
            }
            let pending: i64 = conn.query_row("SELECT count(*) FROM wf_events WHERE step IS NULL", [], |r| r.get(0))?;
            if pending >= MAX_PENDING_EVENTS {
                return Ok(error(format!("the instance already holds {pending} undelivered events")));
            }
            if stored_bytes(conn)? + payload.len() > MAX_TOTAL_RESULTS {
                return Ok(error("the instance's step results and pending events would pass 16 MiB"));
            }
            in_txn(conn, |c| {
                c.execute(
                    "INSERT INTO wf_events(type, payload, timestamp_ms) VALUES (?, ?, ?)",
                    params![event_type, payload, now],
                )?;
                // A wait already pending on this type consumes the event in
                // this transaction; otherwise the event waits for one.
                let waiting: Option<String> = c
                    .query_row(
                        "SELECT s.name FROM wf_steps s JOIN wf_waits w ON w.step = s.name
                         WHERE s.kind = 'event' AND s.done = 0 AND w.type = ? ORDER BY s.seq LIMIT 1",
                        [&event_type],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(step) = waiting {
                    if consume(c, &step, &event_type)? && inst.status != "paused" {
                        // Resume now: the cell kicks the alarm once this
                        // transaction is durable.
                        set_status(c, "running")?;
                        set_alarm(c, Some(now))?;
                    }
                }
                Ok(())
            })?;
            Reply::Unit
        }
    })
}

/// One replay: run the guest once and store what it produced.
async fn run(conn: &Connection, node: &Arc<Node>, scope: &Scope, name: &str, chain: &[String]) -> Result<Reply> {
    let now = now_ms();
    match engine::read_alarm(conn)? {
        Some((at, _)) if at <= now => {}
        _ => return Ok(Reply::Unit),
    }
    let Some(inst) = instance(conn)? else {
        set_alarm(conn, None)?;
        return Ok(Reply::Unit);
    };
    if !ACTIVE.contains(&inst.status.as_str()) {
        set_alarm(conn, None)?;
        return Ok(Reply::Unit);
    }
    let app = node.app().ok_or_else(|| anyhow!("no deployment loaded"))?;
    let class = match app.config.workflow_by_name(name) {
        Some(w) => w.class_name.clone(),
        None => {
            in_txn(conn, |c| {
                c.execute(
                    "UPDATE wf_instance SET status = 'errored', error = ?, updated_ms = ? WHERE id = 1",
                    params![format!("workflow {name:?} is not in the current deployment"), now],
                )?;
                set_alarm(c, None)
            })?;
            return Ok(Reply::Unit);
        }
    };
    // Finished steps, plus sleeps and event waits whose deadline has passed
    // (a timed-out wait completes with its timeout result).
    let mut timed_out = Vec::new();
    let completed: Vec<(String, Vec<u8>)> = {
        let mut stmt = conn.prepare(
            "SELECT name, kind, done, coalesce(result, x'') FROM wf_steps
             WHERE done = 1 OR (kind IN ('sleep', 'event') AND wake_ms <= ?)",
        )?;
        let rows = stmt.query_map([now], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, bool>(2)?, r.get::<_, Vec<u8>>(3)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (name, kind, done, result) = row?;
            if !done && kind == "event" {
                out.push((name.clone(), timeout_result(&name)));
                timed_out.push(name);
            } else {
                out.push((name, result));
            }
        }
        out
    };

    let mut chain = chain.to_vec();
    chain.push(scope.key());
    let event = engine::WorkflowEvent {
        instance_id: inst.instance_id.clone(),
        payload: inst.params.clone(),
        timestamp_ms: inst.created_ms,
    };
    let outcome = app.workflow_run(node, chain, &class, &event, &completed).await;
    let (outcome, wait) = match outcome {
        Ok(o) => o,
        Err(e) => {
            // No instance to run the replay in: no step ran, so try the
            // replay again with backoff, then give up.
            let retries = engine::read_alarm(conn)?.map(|(_, r)| r).unwrap_or(0);
            return in_txn(conn, |c| {
                if retries >= MAX_REPLAY_RETRIES {
                    return finish(c, "errored", None, Some(format!("the workflow could not be instantiated: {e:#}")));
                }
                tracing::warn!(scope = %scope.display(), retries, "workflow replay could not start: {e:#}");
                c.execute(
                    "UPDATE _cytra_alarm SET at_ms = ?, retries = retries + 1 WHERE id = 1",
                    [now_ms() + 1000 * (1i64 << retries)],
                )?;
                Ok(())
            })
            .map(|()| Reply::Unit);
        }
    };
    // A sleep the replay declared as an event wait.
    let wait = match (&outcome, wait) {
        (engine::RunOutcome::Sleep((step, until)), Some(w)) if *step == w.step => Some((w, *until)),
        _ => None,
    };

    let now = now_ms();
    in_txn(conn, |c| {
        c.execute(
            "UPDATE wf_steps SET done = 1, result = x'' WHERE kind = 'sleep' AND done = 0 AND wake_ms <= ?",
            [now],
        )?;
        // The waits this replay saw time out keep that result.
        for step in &timed_out {
            c.execute(
                "UPDATE wf_steps SET done = 1, result = ? WHERE name = ? AND done = 0",
                params![timeout_result(step), step],
            )?;
        }
        if let Some((w, until)) = wait {
            // The first deadline and type stored for a wait are its own:
            // replays and failovers never change them.
            c.execute(
                "INSERT INTO wf_steps(name, kind, done, wake_ms) VALUES (?, 'event', 0, ?) ON CONFLICT(name) DO NOTHING",
                params![w.step, until],
            )?;
            c.execute(
                "INSERT INTO wf_waits(step, type) VALUES (?, ?) ON CONFLICT(step) DO NOTHING",
                params![w.step, w.event_type],
            )?;
            let (done, at): (bool, Option<i64>) =
                c.query_row("SELECT done, wake_ms FROM wf_steps WHERE name = ?", [&w.step], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let event_type: String = c.query_row("SELECT type FROM wf_waits WHERE step = ?", [&w.step], |r| r.get(0))?;
            // An event sent before the instance reached the wait is consumed now.
            let done = done || consume(c, &w.step, &event_type)?;
            let at = at.unwrap_or(now);
            if !done && at <= now {
                c.execute(
                    "UPDATE wf_steps SET done = 1, result = ? WHERE name = ?",
                    params![timeout_result(&w.step), w.step],
                )?;
            }
            if done || at <= now {
                set_status(c, "running")?;
                return set_alarm(c, Some(now));
            }
            set_status(c, "waiting")?;
            return set_alarm(c, Some(at));
        }
        match outcome {
            engine::RunOutcome::Complete(out) => {
                if out.len() > MAX_PAYLOAD {
                    return finish(c, "errored", None, Some("the workflow output exceeds 1 MiB".into()));
                }
                finish(c, "complete", Some(out), None)
            }
            engine::RunOutcome::Failed(e) => finish(c, "errored", None, Some(e)),
            engine::RunOutcome::StepDone((step, result)) => {
                // Too large to keep: the step fails for good (running it
                // again would most likely produce the same result).
                if let Some(why) = refuse_result(c, &step, result.len())? {
                    return fail_step(c, &step, &why);
                }
                c.execute(
                    "INSERT INTO wf_steps(name, kind, done, result, attempts) VALUES (?, 'do', 1, ?, 1)
                     ON CONFLICT(name) DO UPDATE SET done = 1, result = excluded.result, attempts = attempts + 1, error = NULL, wake_ms = NULL",
                    params![step, result],
                )?;
                set_status(c, "running")?;
                set_alarm(c, Some(now))
            }
            engine::RunOutcome::StepFailed(f) => {
                c.execute(
                    "INSERT INTO wf_steps(name, kind, done, attempts, error) VALUES (?, 'do', 0, 1, ?)
                     ON CONFLICT(name) DO UPDATE SET attempts = attempts + 1, error = excluded.error",
                    params![f.name, f.error],
                )?;
                let attempts: u32 = c.query_row("SELECT attempts FROM wf_steps WHERE name = ?", [&f.name], |r| r.get(0))?;
                if attempts > f.retries.limit {
                    // The step's last attempt: `run` gets the error on the
                    // next replay, and errors the instance only if it
                    // returns it.
                    let why = format!("step {} failed after {attempts} attempts: {}", f.name, f.error);
                    tracing::info!(scope = %scope.display(), step = %f.name, attempts, "workflow step failed for good: {}", f.error);
                    return fail_step(c, &f.name, &why);
                }
                let at = now + backoff_ms(&f.retries, attempts);
                c.execute("UPDATE wf_steps SET wake_ms = ? WHERE name = ?", params![at, f.name])?;
                tracing::info!(scope = %scope.display(), step = %f.name, attempts, "workflow step failed, retrying: {}", f.error);
                set_status(c, if at > now { "waiting" } else { "running" })?;
                set_alarm(c, Some(at))
            }
            engine::RunOutcome::Sleep((step, until)) => {
                // The first deadline stored for a sleep is the deadline:
                // replays and failovers never move it.
                c.execute(
                    "INSERT INTO wf_steps(name, kind, done, wake_ms) VALUES (?, 'sleep', 0, ?) ON CONFLICT(name) DO NOTHING",
                    params![step, until],
                )?;
                let (done, at): (bool, Option<i64>) =
                    c.query_row("SELECT done, wake_ms FROM wf_steps WHERE name = ?", [&step], |r| Ok((r.get(0)?, r.get(1)?)))?;
                let at = if done { now } else { at.unwrap_or(now) };
                if at <= now {
                    c.execute("UPDATE wf_steps SET done = 1, result = x'' WHERE name = ?", [&step])?;
                    set_status(c, "running")?;
                    set_alarm(c, Some(now))
                } else {
                    set_status(c, "waiting")?;
                    set_alarm(c, Some(at))
                }
            }
        }
    })?;
    Ok(Reply::Unit)
}

fn finish(c: &Connection, status: &str, output: Option<Vec<u8>>, error: Option<String>) -> Result<()> {
    c.execute(
        "UPDATE wf_instance SET status = ?, output = ?, error = ?, updated_ms = ? WHERE id = 1",
        params![status, output, error, now_ms()],
    )?;
    set_alarm(c, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_results_are_capped_per_step_and_in_total() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(SCHEMA).unwrap();
        assert_eq!(refuse_result(&c, "a", MAX_PAYLOAD).unwrap(), None);
        let one = refuse_result(&c, "a", MAX_PAYLOAD + 1).unwrap().unwrap();
        assert!(one.contains("step a") && one.contains("1 MiB"), "{one}");
        // Fifteen 1 MiB results stored, plus a pending event just under 1 MiB.
        for i in 0..15 {
            c.execute(
                "INSERT INTO wf_steps(name, kind, done, result) VALUES (?, 'do', 1, ?)",
                params![format!("s{i}"), vec![b'x'; MAX_PAYLOAD]],
            )
            .unwrap();
        }
        c.execute(
            "INSERT INTO wf_events(type, payload, timestamp_ms) VALUES ('t', ?, 0)",
            [vec![b'x'; MAX_PAYLOAD - 10]],
        )
        .unwrap();
        assert_eq!(stored_bytes(&c).unwrap(), 16 * MAX_PAYLOAD - 10);
        assert_eq!(refuse_result(&c, "b", 10).unwrap(), None);
        let total = refuse_result(&c, "b", 11).unwrap().unwrap();
        assert!(total.contains("16 MiB in total"), "{total}");
        // A failed step's stored result is marked by a leading 0 byte.
        assert_eq!(failed_result("boom"), b"\0boom");
    }
}
