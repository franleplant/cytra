//! `BillingFlow`: one workflow instance per tenant, from signup to the last
//! renewal. The instance id is the tenant id.
//!
//!   provision -> welcome email -> trial (sleep) -> card deadline
//!     -> wait for `card_added` until the deadline -> settle the trial
//!     no card: suspended, done
//!     card:    invoice 0, then every period: meter usage, charge
//!
//! A step can run more than once: a failed attempt is retried, and if the
//! node running the instance dies mid-step, the new owner runs the step
//! again. So every side effect is safe to repeat.
//!
//! The payment provider and the email service keep one result per
//! idempotency key: a request repeated with a key gets the stored result,
//! success or failure, without being executed again. A request that never
//! reached them (the connection failed before an answer) has no result, and
//! repeating it with the same key is safe, since at most one execution per
//! key is recorded. So:
//!
//! - A transport failure (no response) is retried with the same key, as a
//!   retry of the same step.
//! - A response that refuses the request (a decline, a processing error) is
//!   final for that key. The next attempt waits (dunning) and uses a new
//!   key: `inv-<tenant>-<cycle>-a<n>` and `welcome-<tenant>-a<n>`. A new key
//!   is used only after a definite refusal of the previous one, so at most
//!   one attempt per invoice can succeed.
//! - When a step runs out of retries without a response, the workflow asks
//!   the provider for the key's record before giving up on it: a charge
//!   whose responses were all lost is found and counted as paid.
//!
//! The amount is fixed before the charge attempts by the `meter` step, whose
//! result is stored; the card is the tenant's current card, read inside the
//! charge step.
use crate::directory::project;
use crate::tenant::{Charging, Priced, Summary};
use cytra_sdk::prelude::*;
use cytra_sdk::serde_json::{self, json, Value};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Deserialize)]
pub struct Params {
    pub id: String,
    pub name: String,
    pub plan: String,
    pub email: String,
    pub trial_ms: u64,
    pub card_timeout_ms: i64,
    pub period_ms: i64,
    pub cycles: i64,
}

/// Charge attempts per invoice (each with its own key) before past_due.
const CHARGE_ATTEMPTS: i64 = 4;
/// Welcome email attempts (each with its own key).
const EMAIL_ATTEMPTS: i64 = 4;
/// The pause before attempt n is n times this (compressed dunning).
const DUNNING_MS: u64 = 1500;

/// Steps that only touch the tenant and the directory.
fn quick() -> StepConfig {
    StepConfig { retries: RetryPolicy { limit: 10, delay: Duration::from_millis(300), backoff: Backoff::Linear } }
}

/// Calls to the outside world, retried with the same key while no response
/// comes back: 9 attempts, waiting 0.3 s, 0.6 s, ... 2.4 s (11 s in all).
fn outside() -> StepConfig {
    StepConfig { retries: RetryPolicy { limit: 8, delay: Duration::from_millis(300), backoff: Backoff::Linear } }
}

fn tenant(id: &str) -> ActorStub {
    actor("Tenant", id)
}

/// Best effort: tell the operator's telemetry sink (outside the fleet) about
/// a stage change, so a dashboard follows workflows without reading cells
/// that may be on a dead node.
pub fn telemetry(s: &Summary) {
    if let Some(url) = var("TELEMETRY_URL") {
        let body = serde_json::to_vec(s).unwrap_or_default();
        let _ = fetch(Request::post(format!("{url}/stage"), body).with_header("content-type", "application/json"));
    }
}

/// Call the tenant, send the summary it returns to the directory, report it.
fn update(id: &str, method: &str, arg: Value) -> Result<Summary> {
    let s: Summary = tenant(id).call_json(method, &arg)?;
    project(&s)?;
    telemetry(&s);
    Ok(s)
}

fn post(url: String, key: &str, body: Value) -> Result<Response> {
    fetch(
        Request::post(url, serde_json::to_vec(&body)?)
            .with_header("content-type", "application/json")
            .with_header("idempotency-key", key),
    )
}

fn service(var_name: &str) -> Result<String> {
    var(var_name).ok_or_else(|| err!("{var_name} is not set"))
}

/// The answer to one keyed request.
#[derive(Serialize, Deserialize, Clone)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum Outcome {
    Done { id: String, amount: i64 },
    Refused { status: u16, reason: String },
}

#[derive(Deserialize)]
struct Record {
    status: String,
    #[serde(default)]
    id: String,
    #[serde(default)]
    amount: i64,
    #[serde(default)]
    error: String,
}

/// A response that came back is final for its key; `Err` means no answer.
fn outcome(r: Response) -> Result<Outcome> {
    let text = r.text_body().unwrap_or_default();
    if r.status == 200 {
        let rec: Record = serde_json::from_str(&text)?;
        return Ok(Outcome::Done { id: rec.id, amount: rec.amount });
    }
    Ok(Outcome::Refused { status: r.status, reason: text.chars().take(200).collect() })
}

/// The service's record of `key`, for a step that ran out of retries with
/// no answer: what it executed, or a refusal when it never saw the key.
fn reconcile(base: &str, path: &str, key: &str) -> Result<Outcome> {
    let r = fetch(Request::get(format!("{base}{path}?key={key}")))?;
    match r.status {
        200 => {
            let rec: Record = r.json_body()?;
            Ok(match rec.status.as_str() {
                "succeeded" | "delivered" => Outcome::Done { id: rec.id, amount: rec.amount },
                _ => Outcome::Refused { status: 500, reason: rec.error },
            })
        }
        404 => Ok(Outcome::Refused { status: 0, reason: "never reached the service".into() }),
        s => Err(err!("{path} lookup answered {s}")),
    }
}

/// Run a keyed step: retried with the same key while no response comes
/// back, then reconciled with the service by key.
fn keyed(step: &mut WorkflowStep, name: &str, base: &str, path: &str, key: &str, f: impl FnOnce() -> Result<Outcome>) -> Result<Outcome> {
    match step.do_with(name, outside(), f) {
        Ok(o) => Ok(o),
        Err(e) if e.is_step_failure() => {
            // Until the service answers the lookup: moving on without its
            // answer could charge twice. Five rounds of 16 s, 10 s apart.
            let lookup = format!("{name}-reconcile");
            for round in 1..=5 {
                match step.do_with(&lookup, quick(), || reconcile(base, path, key)) {
                    Ok(o) => return Ok(o),
                    Err(e) if e.is_step_failure() && round < 5 => step.sleep("reconcile-wait", Duration::from_secs(10))?,
                    Err(e) => return Err(e),
                }
            }
            unreachable!("the last round returns")
        }
        Err(e) => Err(e),
    }
}

fn send_welcome(p: &Params, key: &str) -> Result<Outcome> {
    let r = post(
        format!("{}/v1/send", service("EMAIL_URL")?),
        key,
        json!({ "to": p.email, "template": "welcome", "tenant": p.id, "name": p.name }),
    )?;
    outcome(r)
}

fn charge(p: &Params, inv: &Priced, attempt: i64, key: &str) -> Result<Outcome> {
    let c: Charging = tenant(&p.id).call_json("charging", &json!({ "cycle": inv.cycle, "attempt": attempt }))?;
    project(&c.summary)?;
    telemetry(&c.summary);
    let r = post(
        format!("{}/v1/charges", service("PAYMENTS_URL")?),
        key,
        json!({
            "customer": p.id,
            "amount": inv.amount,
            "currency": "usd",
            "payment_method": c.card,
            "invoice": format!("{}/{}", p.id, inv.cycle),
            "cycle": inv.cycle,
            "description": format!("Ferrylog {} plan, cycle {}, {} events", p.plan, inv.cycle, inv.events),
        }),
    )?;
    outcome(r)
}

pub struct BillingFlow;

impl WorkflowEntrypoint for BillingFlow {
    fn new() -> Self {
        BillingFlow
    }

    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<Value> {
        let p: Params = event.payload_json()?;
        let id = p.id.as_str();
        let email_base = service("EMAIL_URL")?;
        let pay_base = service("PAYMENTS_URL")?;

        step.do_with("provision", quick(), || {
            update(id, "provision", json!({ "id": p.id, "name": p.name, "plan": p.plan, "email": p.email }))?;
            Ok(())
        })?;

        let mut email = None;
        for attempt in 1..=EMAIL_ATTEMPTS {
            if attempt > 1 {
                step.sleep("email-dunning", Duration::from_millis(DUNNING_MS))?;
            }
            let key = format!("welcome-{id}-a{attempt}");
            match keyed(step, "welcome-email", &email_base, "/v1/send", &key, || send_welcome(&p, &key))? {
                Outcome::Done { id, .. } => {
                    email = Some(id);
                    break;
                }
                Outcome::Refused { .. } => {}
            }
        }

        step.sleep("trial", Duration::from_millis(p.trial_ms))?;
        // The deadline is fixed once (the tenant keeps the first) and both
        // the tenant and the wait below use it.
        let deadline: i64 = step.do_with("card-deadline", quick(), || {
            #[derive(Deserialize)]
            struct D {
                deadline: i64,
                summary: Summary,
            }
            let d: D = tenant(id).call_json("card_deadline", &json!({ "deadline": now_ms() + p.card_timeout_ms }))?;
            project(&d.summary)?;
            telemetry(&d.summary);
            Ok(d.deadline)
        })?;
        // The event only wakes the workflow early; the tenant decides.
        let left = Duration::from_millis((deadline - now_ms()).max(1) as u64);
        match step.wait_for_event("card", "card_added", left) {
            Ok(_) => {}
            Err(e) if e.is_timeout() => {}
            Err(e) => return Err(e),
        }
        let billing: bool = step.do_with("settle-trial", quick(), || {
            #[derive(Deserialize)]
            struct S {
                billing: bool,
                summary: Summary,
            }
            let s: S = tenant(id).call_json("settle_trial", &json!({}))?;
            project(&s.summary)?;
            telemetry(&s.summary);
            Ok(s.billing)
        })?;
        if !billing {
            step.do_with("finish", quick(), || update(id, "finish", json!({})).map(drop))?;
            return Ok(json!({ "outcome": "suspended", "welcome_email": email, "card_deadline": deadline }));
        }

        // Renewals are due at fixed times after the first invoice, however
        // long a charge or a failover took.
        let anchor: i64 = step.do_("anchor", || Ok(now_ms()))?;
        let mut charges = Vec::new();
        for cycle in 0..p.cycles {
            if cycle > 0 {
                step.sleep_until("renewal", anchor + cycle * p.period_ms)?;
            }
            let last = cycle == p.cycles - 1;
            let inv: Priced =
                step.do_with("meter", quick(), || tenant(id).call_json("close_period", &json!({ "cycle": cycle, "last": last })))?;
            let mut paid = None;
            for attempt in 1..=CHARGE_ATTEMPTS {
                if attempt > 1 {
                    step.sleep("dunning", Duration::from_millis(DUNNING_MS * attempt as u64))?;
                }
                let key = format!("inv-{id}-{cycle}-a{attempt}");
                match keyed(step, "charge", &pay_base, "/v1/charges", &key, || charge(&p, &inv, attempt, &key))? {
                    Outcome::Done { id: charge_id, amount } => {
                        step.do_with("paid", quick(), || {
                            update(id, "paid", json!({ "cycle": cycle, "charge_id": charge_id, "amount": amount })).map(drop)
                        })?;
                        paid = Some(charge_id);
                        break;
                    }
                    Outcome::Refused { status, reason } => {
                        step.do_with("attempt-failed", quick(), || {
                            update(id, "attempt_failed", json!({ "cycle": cycle, "attempt": attempt, "reason": format!("{status} {reason}") }))
                                .map(drop)
                        })?;
                    }
                }
            }
            match paid {
                Some(c) => charges.push(c),
                None => {
                    step.do_with("past-due", quick(), || update(id, "payment_failed", json!({ "cycle": cycle })).map(drop))?;
                    step.do_with("finish", quick(), || update(id, "finish", json!({})).map(drop))?;
                    return Ok(json!({ "outcome": "past_due", "cycle": cycle, "charges": charges, "welcome_email": email, "card_deadline": deadline }));
                }
            }
        }
        step.do_with("finish", quick(), || update(id, "finish", json!({})).map(drop))?;
        Ok(json!({ "outcome": "complete", "charges": charges, "welcome_email": email, "card_deadline": deadline }))
    }
}
