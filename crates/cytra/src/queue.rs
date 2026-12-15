//! Queues: each queue is a host-implemented cell (`queue/<name>`) whose
//! replicated SQLite database holds the messages.
//!
//! - **Send.** A producer call inserts the messages in one transaction; the
//!   reply waits for the bucket proof like any other cell write.
//! - **Delivery.** The queue's alarm (`_cytra_alarm` + a `wake/` hint) is
//!   kept at the next moment a batch is due: now when `max_batch_size`
//!   messages are visible, otherwise the oldest message's visibility time
//!   plus `max_batch_timeout`. The alarm event *leases* a batch: it bumps
//!   each message's `attempts`, hides it until the lease expires, and makes
//!   that durable before the owner node hands the batch to the worker's
//!   `queue` export, on the live node with the fewest batches it has handed
//!   out and not seen finish (itself included), so a queue's consumers
//!   spread over the fleet ([`spawn_delivery`]). The handler's outcome
//!   comes back as a `Settle` event
//!   carrying the lease id: acked messages are deleted, retried ones become
//!   visible again after their delay, and a message past `max_retries`
//!   moves to the dead-letter queue (or is dropped with a log).
//! - **Concurrency.** At most `max_concurrency` batches are leased and
//!   unsettled at once (Cloudflare's cap, 250, when unset); while that many
//!   are in flight the alarm waits for a settle or the first lease expiry.
//! - **At least once, never concurrently.** A leased message stays hidden
//!   for the event deadline plus a margin ([`lease_visibility`]), and the
//!   node running the handler renews the lease (`Renew`) every third of
//!   that while the handler runs, even when a host call (an outbound
//!   fetch, a socket read) holds it past the deadline. A lease expires only
//!   when nobody renews it (the handler's node crashed, or the queue was
//!   unreachable for a whole lease), so a redelivery does not overlap a
//!   handler that is still running, and an unexpired lease keeps its
//!   `max_concurrency` slot. Leasing
//!   runs inside the queue cell, which has one owner fleet-wide; a new owner
//!   restores the leases from the bucket and redelivers when they expire.

use crate::config::QueueConsumer;
use crate::engine;
use crate::node::Node;
use crate::types::{now_ms, Event, QueueOp, QueueSend, Reply, Scope, Settle};
use anyhow::{anyhow, bail, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::sync::Arc;
use std::time::Duration;

pub const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS q_messages(
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  body BLOB NOT NULL,
  content_type TEXT NOT NULL,
  timestamp_ms INTEGER NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  visible_ms INTEGER NOT NULL,
  lease TEXT
);
CREATE INDEX IF NOT EXISTS q_messages_visible ON q_messages(visible_ms);
";

/// Cloudflare's producer limits.
pub const MAX_MESSAGE_BYTES: usize = 128_000;
pub const MAX_BATCH_MESSAGES: usize = 100;
pub const MAX_BATCH_BYTES: usize = 256_000;

/// Extra time a lease outlives the event deadline (clock skew, the settle
/// trip).
pub const LEASE_MARGIN: Duration = Duration::from_secs(2);

/// How long a leased batch stays hidden: the event deadline
/// (`Limits::event_timeout`, the time the engine allows one guest call)
/// plus [`LEASE_MARGIN`]. This is the one place lease visibility is
/// derived; a deadline change moves it with it. While the handler is still
/// running, its delivery task renews the lease every third of this
/// ([`spawn_delivery`]), so a handler held up in a host call longer than
/// the deadline is not redelivered concurrently.
pub fn lease_visibility(limits: &crate::engine::Limits) -> Duration {
    limits.event_timeout + LEASE_MARGIN
}

/// A message handed to the consumer.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Delivered {
    pub id: String,
    #[serde(with = "crate::types::b64")]
    pub body: Vec<u8>,
    pub content_type: String,
    pub timestamp_ms: i64,
    pub attempts: u32,
}

/// Work a queue event asks for once its writes are durable. Also the body
/// of `POST /peer/deliver`, which hands a leased batch to another node.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct Delivery {
    pub queue: String,
    pub lease: String,
    pub messages: Vec<Delivered>,
    /// The deployment version that leased the batch: a peer running another
    /// version refuses it (before starting), so the owner runs it.
    #[serde(default)]
    pub version: u64,
    /// The lease's visibility at the queue's owner, which every renewal
    /// extends it by: the runner renews every third of it.
    #[serde(default)]
    pub visibility_ms: u64,
    /// When the lease expires unless renewed (the owner's clock).
    #[serde(default)]
    pub expires_ms: i64,
}

/// Run `f` in one write transaction.
pub fn in_txn<T>(conn: &Connection, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    conn.execute_batch("BEGIN IMMEDIATE")?;
    match f(conn) {
        Ok(v) => {
            conn.execute_batch("COMMIT")?;
            Ok(v)
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

pub fn set_alarm(conn: &Connection, at: Option<i64>) -> Result<()> {
    match at {
        Some(at) => conn.execute(
            "INSERT INTO _cytra_alarm(id, at_ms, retries) VALUES (1, ?, 0) ON CONFLICT(id) DO UPDATE SET at_ms = excluded.at_ms, retries = 0",
            [at],
        )?,
        None => conn.execute("DELETE FROM _cytra_alarm WHERE id = 1", [])?,
    };
    Ok(())
}

/// The defaults Cloudflare applies, used to settle messages of a queue whose
/// consumer was removed while a batch was in flight.
fn fallback_consumer(queue: &str) -> QueueConsumer {
    QueueConsumer {
        queue: queue.to_string(),
        max_batch_size: 10,
        max_batch_timeout: 5,
        max_retries: 3,
        dead_letter_queue: None,
        retry_delay: 0,
        max_concurrency: None,
    }
}

/// Batches leased and neither settled nor expired at `now`, and the moment
/// the first of their leases expires.
fn in_flight(conn: &Connection, now: i64) -> Result<(i64, Option<i64>)> {
    Ok(conn.query_row(
        "SELECT count(DISTINCT lease), min(visible_ms) FROM q_messages WHERE lease IS NOT NULL AND visible_ms > ?",
        [now],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?)
}

/// When the next batch is due, or `None` with no messages. With
/// `max_concurrency` batches in flight, no batch is due before a slot
/// frees: a settle reschedules the alarm, and an expiring lease frees its
/// slot at its expiry.
fn next_wake(conn: &Connection, c: &QueueConsumer, now: i64) -> Result<Option<i64>> {
    let visible: i64 = conn.query_row("SELECT count(*) FROM q_messages WHERE visible_ms <= ?", [now], |r| r.get(0))?;
    let due = if visible >= c.max_batch_size as i64 {
        Some(now)
    } else {
        let oldest: Option<i64> = conn.query_row("SELECT min(visible_ms) FROM q_messages", [], |r| r.get(0))?;
        oldest.map(|t| t + c.max_batch_timeout as i64 * 1000)
    };
    let (leased, first_expiry) = in_flight(conn, now)?;
    Ok(match (due, first_expiry) {
        (Some(due), Some(expiry)) if leased >= c.concurrency() as i64 => Some(due.max(expiry)),
        (due, _) => due,
    })
}

fn insert_messages(c: &Connection, messages: &[QueueSend], now: i64) -> Result<()> {
    for m in messages {
        c.execute(
            "INSERT INTO q_messages(id, body, content_type, timestamp_ms, attempts, visible_ms) VALUES (?, ?, ?, ?, 0, ?)",
            params![
                uuid::Uuid::new_v4().simple().to_string(),
                m.body,
                m.content_type,
                now,
                now + m.delay_seconds as i64 * 1000
            ],
        )?;
    }
    Ok(())
}

/// Several producers' sends to the queue cell `name`, in arrival order, in
/// one transaction (so one frame and one durability proof cover them all).
/// Each send has its own savepoint: one that fails leaves the others. The
/// outer error is a failure of the whole transaction (nothing committed).
pub fn send_batch(conn: &Connection, node: &Arc<Node>, name: &str, sends: &[Vec<QueueSend>]) -> Result<Vec<Result<()>>> {
    let app = node.app().ok_or_else(|| anyhow!("no deployment loaded"))?;
    let consumer = app.config.queue_consumer(name).cloned();
    let now = now_ms();
    in_txn(conn, |c| {
        let mut out = Vec::with_capacity(sends.len());
        for messages in sends {
            c.execute_batch("SAVEPOINT send")?;
            match insert_messages(c, messages, now) {
                Ok(()) => {
                    c.execute_batch("RELEASE send")?;
                    out.push(Ok(()));
                }
                Err(e) => {
                    c.execute_batch("ROLLBACK TO send; RELEASE send")?;
                    out.push(Err(e));
                }
            }
        }
        if let Some(cons) = &consumer {
            set_alarm(c, next_wake(c, cons, now)?)?;
        }
        Ok(out)
    })
}

/// Handle one event of the queue cell `name`.
pub async fn event(
    conn: &Connection,
    node: &Arc<Node>,
    scope: &Scope,
    name: &str,
    event: Event,
    chain: &[String],
    deliveries: &mut Vec<Delivery>,
) -> Result<Reply> {
    let app = node.app().ok_or_else(|| anyhow!("no deployment loaded"))?;
    let consumer = app.config.queue_consumer(name).cloned();
    let mut chain = chain.to_vec();
    chain.push(scope.key());
    match event {
        Event::Queue { op: QueueOp::Send { messages } } => {
            let now = now_ms();
            in_txn(conn, |c| {
                insert_messages(c, &messages, now)?;
                if let Some(cons) = &consumer {
                    set_alarm(c, next_wake(c, cons, now)?)?;
                }
                Ok(())
            })?;
            Ok(Reply::Unit)
        }
        Event::Queue { op: QueueOp::Settle { lease, settlements } } => {
            let cons = consumer.unwrap_or_else(|| fallback_consumer(name));
            let now = now_ms();
            let mut acks = Vec::new();
            let mut retries = Vec::new();
            let mut exhausted = Vec::new();
            for (id, s) in settlements {
                let row: Option<(u32, Vec<u8>, String)> = conn
                    .query_row(
                        "SELECT attempts, body, content_type FROM q_messages WHERE id = ? AND lease = ?",
                        params![id, lease],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()?;
                // A settle for a lease that expired and was re-leased is stale.
                let Some((attempts, body, content_type)) = row else { continue };
                match s {
                    Settle::Ack => acks.push(id),
                    Settle::Retry { .. } if attempts > cons.max_retries => {
                        exhausted.push((id, body, content_type));
                    }
                    Settle::Retry { delay_seconds } => {
                        retries.push((id, delay_seconds.unwrap_or(cons.retry_delay).min(crate::config::MAX_DELAY_SECONDS)))
                    }
                }
            }
            dead_letter(node, &cons, &exhausted, &chain).await?;
            in_txn(conn, |c| {
                for id in acks.iter().chain(exhausted.iter().map(|(id, _, _)| id)) {
                    c.execute("DELETE FROM q_messages WHERE id = ?", [id])?;
                }
                for (id, delay) in &retries {
                    c.execute(
                        "UPDATE q_messages SET lease = NULL, visible_ms = ? WHERE id = ?",
                        params![now + *delay as i64 * 1000, id],
                    )?;
                }
                set_alarm(c, next_wake(c, &cons, now)?)?;
                Ok(())
            })?;
            Ok(Reply::Unit)
        }
        Event::Queue { op: QueueOp::Renew { lease } } => {
            // Only a lease that has not expired is extended: an expired one
            // has freed its `max_concurrency` slot (and may be leased again
            // under a new id), so reviving it could exceed the bound.
            let now = now_ms();
            let until = now + lease_visibility(&app.limits).as_millis() as i64;
            let renewed = in_txn(conn, |c| {
                let n = c.execute(
                    "UPDATE q_messages SET visible_ms = max(visible_ms, ?) WHERE lease = ? AND visible_ms > ?",
                    params![until, lease, now],
                )?;
                if n > 0 {
                    let cons = consumer.clone().unwrap_or_else(|| fallback_consumer(name));
                    set_alarm(c, next_wake(c, &cons, now)?)?;
                }
                Ok(n)
            })?;
            Ok(if renewed > 0 {
                Reply::Unit
            } else {
                Reply::Error { message: format!("lease {lease} is settled or expired") }
            })
        }
        Event::Queue { op: QueueOp::Stats } => {
            let now = now_ms();
            let mut stmt = conn.prepare(
                "SELECT id, attempts, visible_ms, lease IS NOT NULL, body FROM q_messages ORDER BY seq LIMIT 1000",
            )?;
            let messages = stmt
                .query_map([], |r| {
                    Ok(serde_json::json!({
                        "id": r.get::<_, String>(0)?,
                        "attempts": r.get::<_, i64>(1)?,
                        "visible_ms": r.get::<_, i64>(2)?,
                        "leased": r.get::<_, bool>(3)?,
                        "body": String::from_utf8_lossy(&r.get::<_, Vec<u8>>(4)?),
                    }))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let visible: i64 =
                conn.query_row("SELECT count(*) FROM q_messages WHERE visible_ms <= ?", [now], |r| r.get(0))?;
            let out = serde_json::json!({
                "queue": name,
                "messages": messages.len(),
                "visible": visible,
                "list": messages,
            });
            Ok(Reply::Bytes { data: serde_json::to_vec(&out)? })
        }
        Event::Alarm => {
            let now = now_ms();
            match (engine::read_alarm(conn)?, &consumer) {
                (Some((at, _)), _) if at <= now => {}
                // Nothing scheduled, and a consumer: the kick a deployment
                // that adds the consumer sends ([`deployment_loaded`]).
                // Schedule the messages that waited for it; a due batch
                // kicks the queue again once this is durable.
                (None, Some(cons)) => {
                    set_alarm(conn, next_wake(conn, cons, now)?)?;
                    return Ok(Reply::Unit);
                }
                // Not due, or gone: a stale hint (the cell reconciles hints).
                _ => return Ok(Reply::Unit),
            }
            let Some(cons) = consumer else {
                // Nobody consumes this queue: messages wait for a consumer,
                // and the deployment that adds one wakes the queue.
                set_alarm(conn, None)?;
                return Ok(Reply::Unit);
            };
            // Leases that expired after the last allowed attempt: the handler
            // never settled them (a crash, or a lost settle).
            let exhausted = {
                let mut stmt = conn.prepare(
                    "SELECT id, body, content_type FROM q_messages WHERE visible_ms <= ? AND attempts > ? ORDER BY seq LIMIT 100",
                )?;
                let rows = stmt
                    .query_map(params![now, cons.max_retries], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                    .collect::<Result<Vec<(String, Vec<u8>, String)>, _>>()?;
                rows
            };
            dead_letter(node, &cons, &exhausted, &chain).await?;
            let visibility = lease_visibility(&app.limits);
            let delivery = in_txn(conn, |c| {
                for (id, _, _) in &exhausted {
                    c.execute("DELETE FROM q_messages WHERE id = ?", [id])?;
                }
                let (visible, oldest): (i64, Option<i64>) = c.query_row(
                    "SELECT count(*), min(visible_ms) FROM q_messages WHERE visible_ms <= ? AND attempts <= ?",
                    params![now, cons.max_retries],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                let (leased, _) = in_flight(c, now)?;
                let due = match oldest {
                    Some(t) => visible >= cons.max_batch_size as i64 || t + cons.max_batch_timeout as i64 * 1000 <= now,
                    None => false,
                } && leased < cons.concurrency() as i64;
                let mut delivery = None;
                if due {
                    let lease = uuid::Uuid::new_v4().simple().to_string();
                    let mut stmt = c.prepare(
                        "SELECT id, body, content_type, timestamp_ms, attempts FROM q_messages WHERE visible_ms <= ? AND attempts <= ? ORDER BY seq LIMIT ?",
                    )?;
                    let messages = stmt
                        .query_map(params![now, cons.max_retries, cons.max_batch_size], |r| {
                            Ok(Delivered {
                                id: r.get(0)?,
                                body: r.get(1)?,
                                content_type: r.get(2)?,
                                timestamp_ms: r.get(3)?,
                                attempts: r.get::<_, u32>(4)? + 1,
                            })
                        })?
                        .collect::<Result<Vec<_>, _>>()?;
                    let until = now + visibility.as_millis() as i64;
                    for m in &messages {
                        c.execute(
                            "UPDATE q_messages SET attempts = attempts + 1, lease = ?, visible_ms = ? WHERE id = ?",
                            params![lease, until, m.id],
                        )?;
                    }
                    delivery = Some(Delivery {
                        queue: name.to_string(),
                        lease,
                        messages,
                        version: app.version,
                        visibility_ms: visibility.as_millis() as u64,
                        expires_ms: until,
                    });
                }
                set_alarm(c, next_wake(c, &cons, now)?)?;
                Ok(delivery)
            })?;
            deliveries.extend(delivery);
            Ok(Reply::Unit)
        }
        other => bail!("unexpected event for a queue: {other:?}"),
    }
}

/// After a node loads deployment `app`: wake every queue that `app`
/// consumes and `previous` (the deployment the node ran before, if any) did
/// not. A queue without a consumer holds its messages with no alarm set;
/// the kick makes it schedule them for the new consumer.
pub fn deployment_loaded(node: &Arc<Node>, previous: Option<&crate::engine::LoadedApp>, app: &crate::engine::LoadedApp) {
    for c in &app.config.queues.consumers {
        if previous.is_some_and(|p| p.config.queue_consumer(&c.queue).is_some()) {
            continue;
        }
        node.kick(Scope::Queue { name: c.queue.clone() });
    }
}

/// Send exhausted messages to the consumer's dead-letter queue (durable
/// there before the caller deletes them here), or drop them with a log.
async fn dead_letter(
    node: &Arc<Node>,
    cons: &QueueConsumer,
    exhausted: &[(String, Vec<u8>, String)],
    chain: &[String],
) -> Result<()> {
    if exhausted.is_empty() {
        return Ok(());
    }
    let Some(dlq) = &cons.dead_letter_queue else {
        for (id, _, _) in exhausted {
            tracing::warn!(queue = %cons.queue, message = %id, "message exceeded max_retries and there is no dead_letter_queue: dropped");
        }
        return Ok(());
    };
    let messages = exhausted
        .iter()
        .map(|(_, body, content_type)| QueueSend {
            body: body.clone(),
            content_type: content_type.clone(),
            delay_seconds: 0,
        })
        .collect();
    let reply = node
        .dispatch(
            Scope::Queue { name: dlq.clone() },
            Event::Queue { op: QueueOp::Send { messages } },
            chain.to_vec(),
        )
        .await?;
    match reply {
        Reply::Unit => {
            tracing::info!(queue = %cons.queue, dlq = %dlq, count = exhausted.len(), "moved messages to the dead-letter queue");
            Ok(())
        }
        other => bail!("dead-letter queue {dlq} refused the messages: {other:?}"),
    }
}

/// Renew the lease of a batch whose handler is still running, every
/// `every`, until aborted or the queue refuses (settled or expired).
async fn renew_lease(node: Arc<Node>, queue: String, lease: String, every: Duration) {
    loop {
        tokio::time::sleep(every).await;
        let op = QueueOp::Renew { lease: lease.clone() };
        match node.dispatch(Scope::Queue { name: queue.clone() }, Event::Queue { op }, vec![]).await {
            Ok(Reply::Unit) => {}
            // Only the queue's own refusal ends the renewals; any other
            // error (a write the queue cell could not prove durable, say)
            // leaves the lease alive, so try again at the next tick.
            Ok(Reply::Error { message }) if message.ends_with("is settled or expired") => {
                tracing::warn!(queue = %queue, "lease renewal refused: {message}");
                return;
            }
            Ok(other) => tracing::warn!(queue = %queue, "lease renewal failed, will retry: {other:?}"),
            // Try again at the next tick; the lease may still be alive.
            Err(e) => tracing::warn!(queue = %queue, "lease renewal failed: {e:#}"),
        }
    }
}

/// A task aborted when this handle is dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// How long a peer that refused or failed a hand-over gets no batches.
const DELIVERY_BACKOFF_MS: i64 = 5_000;

/// Hand a leased batch to a consumer, then settle it with the queue cell,
/// wherever that cell lives by then.
///
/// The batch runs on the live node (this one included) with the fewest
/// batches this node has handed out and not seen finish, so one queue's
/// consumers spread over the fleet instead of all running on the queue's
/// owner. Peers whose lease says they are still starting get none. A peer
/// that cannot be reached, or that refuses before starting (still
/// starting, fenced, another deployment version, no consumer for the
/// queue), leaves the batch to this node and gets no batches for a few
/// seconds. When the outcome is unknown (the connection broke while the
/// peer ran it), the batch is left alone: the peer may still be running
/// it, and if it is not, its lease expires and the batch is redelivered.
///
/// Whoever runs a batch first renews its lease ([`run_delivery`]), so a
/// batch whose lease expired while a hand-over was stuck is never run: it
/// has been, or will be, redelivered under a new lease.
///
/// A batch handed to a peer counts against that peer until the peer
/// answers, which it does when the batch has run (the hand-over has no
/// read timeout); a peer that dies mid-batch is noticed when its
/// connection resets, or by TCP keepalive when it vanishes without one.
pub fn spawn_delivery(node: &Arc<Node>, d: Delivery) {
    let node = node.clone();
    node.rt.clone().spawn(async move {
        let (target, addr) = node.delivery_target();
        let _running = node.delivery_started(&target);
        let Some(addr) = addr else {
            return run_delivery(node.clone(), d).await;
        };
        match hand_over(&node, &addr, &d).await {
            HandOver::Done => {}
            HandOver::NotStarted(e) => {
                tracing::debug!(queue = %d.queue, peer = %target, "peer did not take the batch, running it here: {e:#}");
                node.back_off_delivery(&target, DELIVERY_BACKOFF_MS);
                drop(_running);
                let _here = node.delivery_started(&node.cfg.node_id);
                run_delivery(node.clone(), d).await;
            }
            HandOver::Unknown(e) => {
                tracing::warn!(queue = %d.queue, peer = %target, "batch handed over, outcome unknown (its lease decides): {e:#}");
                node.back_off_delivery(&target, DELIVERY_BACKOFF_MS);
            }
        }
    });
}

/// How a hand-over to a peer ended.
#[derive(Debug)]
pub enum HandOver {
    /// The peer ran the batch and settled it (or tried to), or skipped it
    /// because its lease had expired.
    Done,
    /// The peer never started it.
    NotStarted(anyhow::Error),
    /// The peer may have started it.
    Unknown(anyhow::Error),
}

/// `POST /peer/deliver`: the peer answers once the batch has run. Every
/// refusal it sends comes before it starts the batch.
pub async fn hand_over(node: &Node, addr: &str, d: &Delivery) -> HandOver {
    const PATH: &str = "/peer/deliver";
    let body = match serde_json::to_vec(d) {
        Ok(b) => b,
        Err(e) => return HandOver::NotStarted(e.into()),
    };
    let mut rb = node.http_deliver.post(format!("http://{addr}{PATH}"));
    for (k, v) in node.signed(addr, PATH, &body) {
        rb = rb.header(k, v);
    }
    match rb.header("content-type", "application/json").body(body).send().await {
        Ok(resp) if resp.status().is_success() => HandOver::Done,
        Ok(resp) => {
            let status = resp.status();
            HandOver::NotStarted(anyhow!("{PATH} answered {status}: {}", resp.text().await.unwrap_or_default()))
        }
        Err(e) if e.is_connect() => HandOver::NotStarted(e.into()),
        Err(e) => HandOver::Unknown(e.into()),
    }
}

/// Why this node will not run a batch handed to it, if it will not: it is
/// still starting, or runs another deployment version, or that version has
/// no consumer for the queue. Checked before starting, so the sender may
/// run the batch itself.
pub fn refuse_delivery(node: &Node, d: &Delivery) -> Option<String> {
    if !node.is_serving() {
        return Some("still starting".into());
    }
    let Some(app) = node.app() else { return Some("no deployment loaded".into()) };
    if app.version != d.version {
        return Some(format!("runs deployment {}, the batch was leased under {}", app.version, d.version));
    }
    if !app.config.queues.consumers.iter().any(|c| c.queue == d.queue) {
        return Some(format!("deployment {} has no consumer for {}", app.version, d.queue));
    }
    None
}

/// Renew the batch's lease before running it. False when the queue refuses
/// (the lease expired, so the batch has been or will be redelivered), or
/// when the queue cannot be reached before the lease would expire.
async fn lease_alive(node: &Arc<Node>, d: &Delivery) -> bool {
    loop {
        let op = QueueOp::Renew { lease: d.lease.clone() };
        match node.dispatch(Scope::Queue { name: d.queue.clone() }, Event::Queue { op }, vec![]).await {
            Ok(Reply::Unit) => return true,
            Ok(Reply::Error { message }) if message.ends_with("is settled or expired") => return false,
            other => {
                if now_ms() >= d.expires_ms {
                    tracing::warn!(queue = %d.queue, "lease not confirmed before it expired, not running the batch: {other:?}");
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }
    }
}

/// Run a leased batch on this node and settle it with the queue cell. The
/// lease is renewed first, and the batch skipped if it expired; while the
/// handler runs, the lease is renewed every third of its visibility at the
/// queue's owner.
pub async fn run_delivery(node: Arc<Node>, d: Delivery) {
    if !lease_alive(&node, &d).await {
        tracing::warn!(queue = %d.queue, lease = %d.lease, "lease expired before the batch started; it is redelivered instead");
        return;
    }
    let outcome = match node.app() {
        Some(app) => {
            let visibility = match d.visibility_ms {
                0 => lease_visibility(&app.limits),
                ms => Duration::from_millis(ms),
            };
            // Aborted when dropped, so a delivery task that panics or is
            // cancelled never leaves the lease renewed forever.
            let renewal = AbortOnDrop(node.rt.spawn(renew_lease(node.clone(), d.queue.clone(), d.lease.clone(), visibility / 3)));
            let outcome = app.queue_batch(&node, &d.queue, &d.messages).await;
            drop(renewal);
            outcome
        }
        None => Err(anyhow!("no deployment loaded")),
    };
    let mut given = match outcome {
        Ok((s, error)) => {
            if let Some(e) = error {
                tracing::warn!(queue = %d.queue, "queue handler failed: {e}");
            }
            s
        }
        Err(e) => {
            tracing::warn!(queue = %d.queue, "queue handler trapped: {e:#}");
            Vec::new()
        }
    };
    // Every delivered message is settled exactly once; missing ones retry.
    let settlements: Vec<(String, Settle)> = d
        .messages
        .iter()
        .map(|m| {
            let s = given
                .iter()
                .position(|(id, _)| *id == m.id)
                .map(|i| given.swap_remove(i).1)
                .unwrap_or(Settle::Retry { delay_seconds: None });
            (m.id.clone(), s)
        })
        .collect();
    let scope = Scope::Queue { name: d.queue.clone() };
    match node
        .dispatch(scope, Event::Queue { op: QueueOp::Settle { lease: d.lease, settlements } }, vec![])
        .await
    {
        Ok(Reply::Unit) => {}
        Ok(other) => tracing::warn!(queue = %d.queue, "settle failed: {other:?}"),
        // The lease expires and the batch is redelivered.
        Err(e) => tracing::warn!(queue = %d.queue, "settle failed: {e:#}"),
    }
}
