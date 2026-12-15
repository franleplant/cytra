//! The tenant directory in D1 (`DB`): one row per tenant for the admin
//! view. It is a read model of the Tenant actors, which stay the source of
//! truth.
//!
//! Writers do not write D1 directly. A D1 database is one cell, and a cell
//! commits one event at a time, each durable before the next, so a few
//! hundred workflows writing to it directly would queue behind each other.
//! Instead every change goes into the `directory-updates` queue (sends from
//! the whole fleet share commits), and the consumer applies up to 100
//! updates per D1 transaction.
//!
//! Delivery is at least once and batches can arrive in any order, so each
//! update carries the tenant's version and loses to a newer one: duplicates
//! and late arrivals leave the row at the newest summary.
use crate::tenant::Summary;
use cytra_sdk::prelude::*;
use cytra_sdk::serde_json::{Map, Value};
use serde::{Deserialize, Serialize};

const QUEUE: &str = "DIRECTORY";

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Update {
    /// A signup whose workflow has not provisioned the tenant yet.
    Signup { id: String, name: String, plan: String, at: i64 },
    /// A tenant's latest summary.
    Tenant(Summary),
}

fn db() -> D1 {
    D1::new("DB")
}

pub fn signed_up(id: &str, name: &str, plan: &str) -> Result<()> {
    let u = Update::Signup { id: id.into(), name: name.into(), plan: plan.into(), at: now_ms() };
    Queue::new(QUEUE).send_json(&u, SendOptions::default())
}

/// Queue the summary for the directory. Returns once the update is durable
/// in the queue.
pub fn project(s: &Summary) -> Result<()> {
    Queue::new(QUEUE).send_json(&Update::Tenant(s.clone()), SendOptions::default())
}

fn statement(u: &Update) -> PreparedStatement {
    match u {
        Update::Signup { id, name, plan, at } => db()
            .prepare(
                "INSERT OR IGNORE INTO tenants(id, name, plan, stage, version, created_at, updated_at)
                 VALUES (?, ?, ?, 'signup', 0, ?, ?)",
            )
            .bind(params![id.clone(), name.clone(), plan.clone(), *at, now_ms()]),
        Update::Tenant(s) => db()
            .prepare(
                "INSERT INTO tenants(id, name, plan, stage, version, card, mrr, collected, paid_cycles, attempts,
                    retries, billing_done, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                 ON CONFLICT(id) DO UPDATE SET name = excluded.name, plan = excluded.plan, stage = excluded.stage,
                    version = excluded.version, card = excluded.card, mrr = excluded.mrr,
                    collected = excluded.collected, paid_cycles = excluded.paid_cycles,
                    attempts = excluded.attempts, retries = excluded.retries,
                    billing_done = excluded.billing_done, updated_at = excluded.updated_at
                 WHERE excluded.version > tenants.version",
            )
            .bind(params![
                s.id.clone(),
                s.name.clone(),
                s.plan.clone(),
                s.stage.clone(),
                s.version,
                s.card,
                s.mrr,
                s.collected,
                s.paid_cycles,
                s.attempts,
                s.retries,
                s.billing_done,
                s.created_at,
                now_ms()
            ]),
    }
}

/// The queue consumer: one D1 transaction per batch.
pub fn apply(batch: &MessageBatch) -> Result<()> {
    let mut stmts = Vec::new();
    for m in &batch.messages {
        match m.json::<Update>() {
            Ok(u) => stmts.push(statement(&u)),
            Err(e) => {
                log::error(format!("directory update {} is not readable: {e}", m.id));
                m.ack();
            }
        }
    }
    if !stmts.is_empty() {
        // On an error the whole batch is retried; the version guard makes
        // the second application harmless.
        db().batch(&stmts)?;
    }
    Ok(())
}

/// Every tenant row, oldest signup first.
pub fn all() -> Result<Vec<Map<String, Value>>> {
    Ok(db()
        .prepare(
            "SELECT id, name, plan, stage, version, card, mrr, collected, paid_cycles, attempts, retries,
                billing_done, created_at, updated_at FROM tenants ORDER BY created_at, id",
        )
        .all()?
        .results())
}
