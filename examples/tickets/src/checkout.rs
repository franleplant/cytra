//! `Checkout`: the saga that turns a hold into a ticket, one workflow
//! instance per order. An order id is unique within its section; the
//! instance id and the payment idempotency key are `<section>-<order>`
//! ([`order_key`]), unique across the hall.
//!
//!   hold ──▶ wait for "pay" ──▶ charge ──▶ confirm ──▶ ticket       confirmed
//!                 │                │          │
//!                 │                │          └─ hold expired ──▶ refund              expired
//!                 │                ├─ declined ─────────────────▶ release             declined
//!                 │                └─ no answer after retries ──▶ release ──▶ refund  payment-failed
//!                 └─ no payment before the hold's last seconds ─▶ release             abandoned
//!
//! The buyer has the hold's length, less a margin, to send payment details
//! (`pay`, a workflow event). Meanwhile the instance is `waiting`: it holds
//! no wasm instance and survives failover; the event wakes it. The margin
//! leaves the charge and the confirm time to finish before the hold ends.
//!
//! Each box is a durable step: its result is in the bucket before the next
//! one starts, and a replay (after a crash, a failover, a back-off) returns
//! stored results instead of running a step again. A step can still run
//! more than once: when its node dies after the side effect and before the
//! result is stored, the new owner runs it again. So every step is
//! idempotent, keyed by the order:
//!
//! - `hold`, `confirm` and `release` are calls to the order's `Section`,
//!   which keeps one row per order and answers a repeat with its state;
//! - `charge` and `refund` send the order key as the payment provider's
//!   `Idempotency-Key`: the provider charges a key at most once, answers a
//!   repeat with the first outcome, and answers 409 while a request with
//!   that key is still being processed (retried, never taken as a no);
//! - `ticket` inserts with the primary key (order, section, seat).
//!
//! `charge` is retried with back-off (`do_with`) on errors, 409s and
//! timeouts. A timeout is ambiguous: the provider may charge the card after
//! the client gave up. The retry uses the same key, so it either finds that
//! charge or makes the only one. When every attempt fails, the saga
//! releases the seats and refunds the key, which undoes a charge that went
//! through unseen and does nothing otherwise.
//!
//! Compensation and everything after a charge (release, confirm, ticket,
//! refund) must not give up: each runs in rounds of retried steps with a
//! durable sleep between rounds, until it succeeds. A saga that cannot
//! reach the provider or a section stays `running` (visible), never
//! finished with money kept.
//!
//! Section calls retry from 500 ms (exponential), so a failover of the
//! section's owner (3-5 s) costs seconds, not the hold.
use crate::protocol::*;
use cytra_sdk::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;

#[derive(Serialize, Deserialize, Clone)]
pub struct CheckoutParams {
    pub order: String,
    pub buyer: String,
    pub section: String,
    pub seats: Vec<u32>,
    /// How long to hold the seats (clamped to 5-90 s; default `HOLD_MS`).
    #[serde(default)]
    pub hold_ms: Option<i64>,
}

/// The `pay` event's payload: the card to charge.
#[derive(Serialize, Deserialize)]
pub struct Pay {
    pub card: String,
}

/// An order's key across the hall: its workflow instance id and its
/// payment idempotency key.
pub fn order_key(section: &str, order: &str) -> String {
    format!("{section}-{order}")
}

/// The hold length a checkout asks for.
pub fn hold_ms(p: &CheckoutParams) -> i64 {
    let default = var("HOLD_MS").and_then(|v| v.parse().ok()).unwrap_or(10_000);
    p.hold_ms.unwrap_or(default).clamp(5_000, 90_000)
}

/// Payment details arriving in the hold's last seconds are refused: the
/// charge and the confirm need that time.
pub const PAY_MARGIN_MS: i64 = 4_000;

/// The `charge` step's result. Errors (5xx, 409 in progress, timeouts,
/// refused connections) are not results: they fail the attempt and
/// `do_with` retries it.
#[derive(Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
enum Charge {
    Paid { charge_id: String, amount: i64 },
    /// A final no from the provider: the card was declined.
    Declined { reason: String },
}

#[derive(Serialize, Deserialize)]
struct Refund {
    /// A charge existed and is now refunded (by this call or an earlier one).
    refunded: bool,
    amount: i64,
}

fn payments() -> String {
    var("PAYMENTS_URL").unwrap_or_else(|| "http://127.0.0.1:9501".into())
}

fn post_payments(path: &str, key: &str, body: &Value) -> Result<Response> {
    let timeout = var("PAY_TIMEOUT_MS").and_then(|v| v.parse().ok()).unwrap_or(1500);
    let req = Request::post(format!("{}{path}", payments()), serde_json::to_vec(body)?)
        .with_header("content-type", "application/json")
        .with_header("idempotency-key", key);
    fetch_with(req, FetchOptions::timeout(Duration::from_millis(timeout)))
}

fn charge(key: &str, p: &CheckoutParams, card: &str, amount: i64) -> Result<Charge> {
    let body = json!({ "order": key, "buyer": p.buyer, "card": card, "amount": amount });
    let r = post_payments("/charges", key, &body)?;
    let body: Value = serde_json::from_slice(&r.body).unwrap_or(Value::Null);
    match (r.status, body["code"].as_str()) {
        (200, _) => Ok(Charge::Paid {
            charge_id: body["charge_id"].as_str().unwrap_or_default().to_string(),
            amount: body["amount"].as_i64().unwrap_or(amount),
        }),
        (402, _) => Ok(Charge::Declined { reason: body["reason"].as_str().unwrap_or("declined").to_string() }),
        // The first request with this key is still being processed: no
        // answer yet, so try again.
        (409, code) => Err(err!("payment provider: key in use ({})", code.unwrap_or("conflict"))),
        (s, _) => Err(err!("payment provider answered {s}")),
    }
}

fn refund(key: &str) -> Result<Refund> {
    let r = post_payments("/refunds", key, &json!({ "order": key }))?;
    if r.status != 200 {
        return Err(err!("refund: provider answered {}", r.status));
    }
    let body: Value = serde_json::from_slice(&r.body)?;
    Ok(Refund { refunded: body["refunded"].as_bool().unwrap_or(false), amount: body["amount"].as_i64().unwrap_or(0) })
}

/// Section calls: from 500 ms, doubling, six retries (about 30 s).
fn section_policy() -> StepConfig {
    StepConfig { retries: RetryPolicy { limit: 6, delay: Duration::from_millis(500), backoff: Backoff::Exponential } }
}

/// A step that must succeed: rounds of `do_with` under `policy`, with a
/// durable sleep of `pause` between rounds, for as long as it takes.
fn until_done<T>(step: &mut WorkflowStep, name: &str, policy: StepConfig, pause: Duration, f: impl Fn() -> Result<T>) -> Result<T>
where
    T: Serialize + serde::de::DeserializeOwned,
{
    loop {
        match step.do_with(name, policy.clone(), &f) {
            Ok(v) => return Ok(v),
            Err(e) if e.is_step_failure() => {
                log::warn(format!("{name} failed after retries, trying again in {pause:?}: {}", e.0));
                step.sleep(&format!("{name}-pause"), pause)?;
            }
            Err(e) => return Err(e),
        }
    }
}

pub struct Checkout;

impl WorkflowEntrypoint for Checkout {
    fn new() -> Self {
        Checkout
    }

    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<Value> {
        let p: CheckoutParams = event.payload_json()?;
        let key = order_key(&p.section, &p.order);
        let sec = actor("Section", p.section.clone());
        let pause = Duration::from_secs(5);
        let release = |step: &mut WorkflowStep, reason: &str| -> Result<HoldResult> {
            let req = ReleaseReq { order: p.order.clone(), reason: reason.into() };
            until_done(step, "release", section_policy(), pause, || sec.call_json("release", &req))
        };
        let refund_policy = StepConfig {
            retries: RetryPolicy { limit: 5, delay: Duration::from_millis(500), backoff: Backoff::Exponential },
        };
        let refund_key = |step: &mut WorkflowStep| -> Result<Refund> { until_done(step, "refund", refund_policy.clone(), pause, || refund(&key)) };

        // 1. The hold. The worker placed it before creating this instance;
        //    this step records it (or places it, for a direct create).
        let hold = step.do_with("hold", section_policy(), || {
            let req = HoldReq { order: p.order.clone(), buyer: p.buyer.clone(), seats: p.seats.clone(), ttl_ms: hold_ms(&p) };
            sec.call_json::<_, HoldResult>("hold", &req)
        });
        let (amount, expires_ms) = match hold {
            Ok(HoldResult::Held { amount, expires_ms }) => (amount, expires_ms),
            Ok(HoldResult::Taken { .. }) => return Ok(json!({ "result": "lost", "reason": "taken" })),
            Ok(HoldResult::Released { reason }) => return Ok(json!({ "result": "lost", "reason": reason })),
            // Only this instance confirms the order, and only after this step.
            Ok(HoldResult::Sold { .. }) => return Err(err!("order {key} was sold before its saga charged it")),
            Err(e) if e.is_step_failure() => {
                // The section never answered: give the seats back for sure.
                release(step, "unreachable")?;
                return Ok(json!({ "result": "lost", "reason": e.0 }));
            }
            Err(e) => return Err(e),
        };

        // 2. The buyer's payment details, until the hold's last seconds.
        //    The deadline is fixed the first time this runs.
        let left = Duration::from_millis((expires_ms - PAY_MARGIN_MS - now_ms()).max(0) as u64);
        let card = match step.wait_for_event("payment", "pay", left) {
            Ok(ev) => ev.payload_json::<Pay>()?.card,
            Err(e) if e.is_timeout() => {
                release(step, "abandoned")?;
                return Ok(json!({ "result": "abandoned" }));
            }
            Err(e) => return Err(e),
        };

        // 3. The charge, retried on errors, 409s and timeouts with the same key.
        let policy = StepConfig {
            retries: RetryPolicy { limit: 4, delay: Duration::from_millis(250), backoff: Backoff::Exponential },
        };
        let (charge_id, paid) = match step.do_with("charge", policy, || charge(&key, &p, &card, amount)) {
            Ok(Charge::Paid { charge_id, amount }) => (charge_id, amount),
            Ok(Charge::Declined { reason }) => {
                release(step, "declined")?;
                return Ok(json!({ "result": "declined", "reason": reason }));
            }
            Err(e) if e.is_step_failure() => {
                // No answer we can trust: the card may or may not be charged.
                release(step, "payment-failed")?;
                let r = refund_key(step)?;
                return Ok(json!({ "result": "payment-failed", "error": e.0, "refunded": r.refunded, "refund": r.amount }));
            }
            Err(e) => return Err(e),
        };

        // 4. Seats held -> sold, unless the hold ran out meanwhile.
        let confirmed: ConfirmResult = until_done(step, "confirm", section_policy(), pause, || sec.call_json("confirm", &p.order))?;
        let seats = match confirmed {
            ConfirmResult::Sold { seats, .. } => seats,
            ConfirmResult::Gone { reason } => {
                let r = refund_key(step)?;
                return Ok(json!({ "result": "expired", "reason": reason, "refunded": r.refunded, "refund": r.amount }));
            }
        };

        // 5. The box office's ticket record.
        let price = section(&p.section).map(|s| s.price).unwrap_or(0);
        let ticket_policy = StepConfig {
            retries: RetryPolicy { limit: 6, delay: Duration::from_millis(500), backoff: Backoff::Exponential },
        };
        let tickets: Vec<String> = until_done(step, "ticket", ticket_policy, pause, || {
            let db = D1::new("TICKETS");
            let issued = now_ms();
            let stmts: Vec<_> = seats
                .iter()
                .map(|&seat| {
                    db.prepare(
                        "INSERT OR IGNORE INTO tickets(order_id, section, seat, buyer, price, charge_id, issued_ms)
                         VALUES (?, ?, ?, ?, ?, ?, ?)",
                    )
                    .bind(params![p.order.clone(), p.section.clone(), seat as i64, p.buyer.clone(), price, charge_id.clone(), issued])
                })
                .collect();
            db.batch(&stmts)?;
            Ok(seats.iter().map(|s| format!("{}-{}", p.section, s)).collect())
        })?;
        Ok(json!({ "result": "confirmed", "charge_id": charge_id, "amount": paid, "tickets": tickets }))
    }
}
