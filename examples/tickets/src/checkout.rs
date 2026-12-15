//! `Checkout`: the saga that turns a hold into a ticket, one workflow
//! instance per order (the instance id is the order id).
//!
//!   hold ──▶ wait for "pay" ──▶ charge ──▶ confirm ──▶ ticket       confirmed
//!                 │                │          │
//!                 │                │          └─ hold expired ──▶ refund              expired
//!                 │                ├─ declined ─────────────────▶ release             declined
//!                 │                └─ no answer after retries ──▶ release ──▶ refund  payment-failed
//!                 └─ no payment before the hold expires ────────▶ release             abandoned
//!
//! The buyer has the hold's length to send payment details (`pay`, a
//! workflow event). Meanwhile the instance is `waiting`: it holds no wasm
//! instance and survives failover; the event wakes it.
//!
//! Each box is a durable step: its result is in the bucket before the next
//! one starts, and a replay (after a crash, a failover, a back-off) returns
//! stored results instead of running a step again. A step can still run
//! more than once: when its node dies after the side effect and before the
//! result is stored, the new owner runs it again. So every step is
//! idempotent, keyed by the order id:
//!
//! - `hold`, `confirm` and `release` are calls to the order's `Section`,
//!   which keeps one row per order and answers a repeat with its state;
//! - `charge` and `refund` send the order id as the payment provider's
//!   `Idempotency-Key`: the provider charges a key at most once and answers
//!   a repeat with the first charge, and a refund of a key that was never
//!   charged voids it, so a charge that arrives later is refused;
//! - `ticket` inserts with the primary key (order, section, seat).
//!
//! `charge` is retried with back-off (`do_with`) on errors and timeouts. A
//! timeout is ambiguous: the provider may have charged the card and lost
//! the answer. The retry uses the same key, so it either finds that charge
//! or makes the only one. When every attempt fails, the saga releases the
//! seats and refunds the key, which undoes a charge that went through
//! unseen and is a no-op otherwise.
use crate::protocol::*;
use rcell_sdk::prelude::*;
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

/// The hold length a checkout asks for.
pub fn hold_ms(p: &CheckoutParams) -> i64 {
    let default = var("HOLD_MS").and_then(|v| v.parse().ok()).unwrap_or(10_000);
    p.hold_ms.unwrap_or(default).clamp(5_000, 90_000)
}

/// The `charge` step's result. Errors (5xx, timeouts, refused connections)
/// are not results: they fail the attempt and `do_with` retries it.
#[derive(Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
enum Charge {
    Paid { charge_id: String, amount: i64 },
    /// A final no from the provider (card declined, key voided).
    Refused { reason: String },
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

fn charge(p: &CheckoutParams, card: &str, amount: i64) -> Result<Charge> {
    let body = json!({ "order": p.order, "buyer": p.buyer, "card": card, "amount": amount });
    let r = post_payments("/charges", &p.order, &body)?;
    let body: Value = serde_json::from_slice(&r.body).unwrap_or(Value::Null);
    match r.status {
        200 => Ok(Charge::Paid {
            charge_id: body["charge_id"].as_str().unwrap_or_default().to_string(),
            amount: body["amount"].as_i64().unwrap_or(amount),
        }),
        402 | 409 => Ok(Charge::Refused { reason: body["reason"].as_str().unwrap_or("refused").to_string() }),
        s => Err(err!("payment provider answered {s}")),
    }
}

fn refund(p: &CheckoutParams) -> Result<Refund> {
    let r = post_payments("/refunds", &p.order, &json!({ "order": p.order }))?;
    if r.status != 200 {
        return Err(err!("refund: provider answered {}", r.status));
    }
    let body: Value = serde_json::from_slice(&r.body)?;
    Ok(Refund { refunded: body["refunded"].as_bool().unwrap_or(false), amount: body["amount"].as_i64().unwrap_or(0) })
}

pub struct Checkout;

impl WorkflowEntrypoint for Checkout {
    fn new() -> Self {
        Checkout
    }

    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<Value> {
        let p: CheckoutParams = event.payload_json()?;
        let sec = actor("Section", p.section.clone());
        let release = |step: &mut WorkflowStep, reason: &str| -> Result<HoldResult> {
            let req = ReleaseReq { order: p.order.clone(), reason: reason.into() };
            step.do_("release", || sec.call_json("release", &req))
        };
        let refund_policy = StepConfig {
            retries: RetryPolicy { limit: 10, delay: Duration::from_millis(500), backoff: Backoff::Linear },
        };

        // 1. The hold. The worker placed it before creating this instance;
        //    this step records it (or places it, for a direct create).
        let hold: HoldResult = step.do_("hold", || {
            let req = HoldReq { order: p.order.clone(), buyer: p.buyer.clone(), seats: p.seats.clone(), ttl_ms: hold_ms(&p) };
            sec.call_json("hold", &req)
        })?;
        let (amount, expires_ms) = match hold {
            HoldResult::Held { amount, expires_ms } => (amount, expires_ms),
            HoldResult::Taken { .. } => return Ok(json!({ "result": "lost", "reason": "taken" })),
            HoldResult::Released { reason } => return Ok(json!({ "result": "lost", "reason": reason })),
            // Only this instance confirms the order, and only after this step.
            HoldResult::Sold { .. } => return Err(err!("order {} was sold before its saga charged it", p.order)),
        };

        // 2. The buyer's payment details, until the hold expires. The
        //    deadline is fixed the first time this runs.
        let left = Duration::from_millis((expires_ms - now_ms()).max(0) as u64);
        let card = match step.wait_for_event("payment", "pay", left) {
            Ok(ev) => ev.payload_json::<Pay>()?.card,
            Err(e) if e.is_timeout() => {
                release(step, "abandoned")?;
                return Ok(json!({ "result": "abandoned" }));
            }
            Err(e) => return Err(e),
        };

        // 3. The charge, retried on errors and timeouts with the same key.
        let policy = StepConfig {
            retries: RetryPolicy { limit: 4, delay: Duration::from_millis(250), backoff: Backoff::Exponential },
        };
        let (charge_id, paid) = match step.do_with("charge", policy, || charge(&p, &card, amount)) {
            Ok(Charge::Paid { charge_id, amount }) => (charge_id, amount),
            Ok(Charge::Refused { reason }) => {
                release(step, "declined")?;
                return Ok(json!({ "result": "declined", "reason": reason }));
            }
            Err(e) if e.is_step_failure() => {
                // No answer we can trust: the card may or may not be charged.
                release(step, "payment-failed")?;
                let r: Refund = step.do_with("refund", refund_policy, || refund(&p))?;
                return Ok(json!({ "result": "payment-failed", "error": e.0, "refunded": r.refunded, "refund": r.amount }));
            }
            Err(e) => return Err(e),
        };

        // 4. Seats held -> sold, unless the hold ran out meanwhile.
        let confirmed: ConfirmResult = step.do_("confirm", || sec.call_json("confirm", &p.order))?;
        let seats = match confirmed {
            ConfirmResult::Sold { seats, .. } => seats,
            ConfirmResult::Gone { reason } => {
                let r: Refund = step.do_with("refund", refund_policy, || refund(&p))?;
                return Ok(json!({ "result": "expired", "reason": reason, "refunded": r.refunded, "refund": r.amount }));
            }
        };

        // 5. The box office's ticket record.
        let price = section(&p.section).map(|s| s.price).unwrap_or(0);
        let tickets: Vec<String> = step.do_("ticket", || {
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
