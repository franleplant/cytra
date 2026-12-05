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
";

/// A step result, the params and the output are each limited to 1 MiB.
pub const MAX_PAYLOAD: usize = 1 << 20;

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
        WorkflowOp::Status => match info(conn)? {
            Some(i) => Reply::Bytes { data: serde_json::to_vec(&i)? },
            None => error("workflow instance not found"),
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
    // Finished steps, plus sleeps whose deadline has passed.
    let completed: Vec<(String, Vec<u8>)> = {
        let mut stmt = conn.prepare(
            "SELECT name, coalesce(result, x'') FROM wf_steps WHERE done = 1 OR (kind = 'sleep' AND wake_ms <= ?)",
        )?;
        let rows = stmt.query_map([now], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    let mut chain = chain.to_vec();
    chain.push(scope.key());
    let event = engine::WorkflowEvent {
        instance_id: inst.instance_id.clone(),
        payload: inst.params.clone(),
        timestamp_ms: inst.created_ms,
    };
    let outcome = app.workflow_run(node, chain, &class, &event, &completed).await;
    let outcome = match outcome {
        Ok(o) => o,
        Err(e) => engine::RunOutcome::Failed(format!("workflow trapped: {e:#}")),
    };

    let now = now_ms();
    in_txn(conn, |c| {
        c.execute(
            "UPDATE wf_steps SET done = 1, result = x'' WHERE kind = 'sleep' AND done = 0 AND wake_ms <= ?",
            [now],
        )?;
        match outcome {
            engine::RunOutcome::Complete(out) => {
                if out.len() > MAX_PAYLOAD {
                    return finish(c, "errored", None, Some("the workflow output exceeds 1 MiB".into()));
                }
                finish(c, "complete", Some(out), None)
            }
            engine::RunOutcome::Failed(e) => finish(c, "errored", None, Some(e)),
            engine::RunOutcome::StepDone((step, result)) => {
                if result.len() > MAX_PAYLOAD {
                    return finish(c, "errored", None, Some(format!("step {step}: the result exceeds 1 MiB")));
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
                    return finish(
                        c,
                        "errored",
                        None,
                        Some(format!("step {} failed after {attempts} attempts: {}", f.name, f.error)),
                    );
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
