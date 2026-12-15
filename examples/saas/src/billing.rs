//! `BillingFlow`: one workflow instance per tenant, from signup to the last
//! renewal. The instance id is the tenant id.
//!
//!   provision -> welcome email -> trial (sleep) -> wait for `card_added`
//!     timeout: suspend, done
//!     card:    invoice 0, then every period: meter usage, charge
//!
//! Each step can run more than once: a failed attempt is retried, and if
//! the node running the instance dies mid-step, the new owner runs the step
//! again. So every step is safe to repeat:
//!
//! - Tenant calls are idempotent (see `tenant.rs`).
//! - The welcome email carries the idempotency key `welcome-<tenant>`; the
//!   email service delivers one message per key.
//! - A charge carries the idempotency key `inv-<tenant>-<cycle>`; the
//!   payment provider charges once per key and answers a repeated key with
//!   the original charge. The amount is fixed before the charge step, by
//!   the `meter` step, whose result is stored, so every attempt sends the
//!   same amount under the same key.
use crate::directory::project;
use crate::tenant::{Priced, Summary};
use rcell_sdk::prelude::*;
use rcell_sdk::serde_json::{self, json, Value};
use serde::Deserialize;
use std::time::Duration;

#[derive(Deserialize)]
pub struct Params {
    pub id: String,
    pub name: String,
    pub plan: String,
    pub email: String,
    pub trial_ms: u64,
    pub card_timeout_ms: u64,
    pub period_ms: i64,
    pub cycles: i64,
}

/// Steps that only touch the tenant and the directory.
fn quick() -> StepConfig {
    StepConfig { retries: RetryPolicy { limit: 10, delay: Duration::from_millis(300), backoff: Backoff::Linear } }
}

/// Calls to the outside world: 13 attempts, waiting 0.3 s, 0.6 s, ... 3.6 s
/// between them (23 s in all).
fn outside() -> StepConfig {
    StepConfig { retries: RetryPolicy { limit: 12, delay: Duration::from_millis(300), backoff: Backoff::Linear } }
}

fn tenant(id: &str) -> ActorStub {
    actor("Tenant", id)
}

/// Call the tenant and write the summary it returns to the directory.
fn update(id: &str, method: &str, arg: Value) -> Result<Summary> {
    let s: Summary = tenant(id).call_json(method, &arg)?;
    project(&s)?;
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

fn send_welcome(p: &Params) -> Result<String> {
    let r = post(
        format!("{}/v1/send", service("EMAIL_URL")?),
        &format!("welcome-{}", p.id),
        json!({ "to": p.email, "template": "welcome", "tenant": p.id, "name": p.name }),
    )?;
    if r.status != 200 {
        return Err(err!("email service answered {}: {}", r.status, r.text_body().unwrap_or_default()));
    }
    #[derive(Deserialize)]
    struct Sent {
        id: String,
    }
    Ok(r.json_body::<Sent>()?.id)
}

fn charge(p: &Params, card: &str, inv: &Priced) -> Result<String> {
    update(&p.id, "charging", json!({ "cycle": inv.cycle }))?;
    let r = post(
        format!("{}/v1/charges", service("PAYMENTS_URL")?),
        &format!("inv-{}-{}", p.id, inv.cycle),
        json!({
            "customer": p.id,
            "amount": inv.amount,
            "currency": "usd",
            "payment_method": card,
            "cycle": inv.cycle,
            "description": format!("Ferrylog {} plan, cycle {}, {} events", p.plan, inv.cycle, inv.events),
        }),
    )?;
    if r.status != 200 {
        return Err(err!("payment provider answered {}: {}", r.status, r.text_body().unwrap_or_default()));
    }
    #[derive(Deserialize)]
    struct Charge {
        id: String,
        amount: i64,
    }
    let c: Charge = r.json_body()?;
    update(&p.id, "paid", json!({ "cycle": inv.cycle, "charge_id": c.id, "amount": c.amount }))?;
    Ok(c.id)
}

pub struct BillingFlow;

impl WorkflowEntrypoint for BillingFlow {
    fn new() -> Self {
        BillingFlow
    }

    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<Value> {
        let p: Params = event.payload_json()?;
        let id = p.id.as_str();

        step.do_with("provision", quick(), || {
            update(id, "provision", json!({ "id": p.id, "name": p.name, "plan": p.plan, "email": p.email }))?;
            Ok(())
        })?;
        let email: String = step.do_with("welcome-email", outside(), || send_welcome(&p))?;

        step.sleep("trial", Duration::from_millis(p.trial_ms))?;
        step.do_with("trial-over", quick(), || update(id, "trial_over", json!({})).map(drop))?;

        let card = match step.wait_for_event("card", "card_added", Duration::from_millis(p.card_timeout_ms)) {
            Ok(ev) => {
                #[derive(Deserialize)]
                struct Card {
                    pm: String,
                }
                ev.payload_json::<Card>()?.pm
            }
            Err(e) if e.is_timeout() => {
                step.do_with("suspend", quick(), || update(id, "suspend", json!({ "reason": "no card" })).map(drop))?;
                step.do_with("finish", quick(), || update(id, "finish", json!({})).map(drop))?;
                return Ok(json!({ "outcome": "suspended", "welcome_email": email }));
            }
            Err(e) => return Err(e),
        };

        // Renewals are due at fixed times after the first invoice, however
        // long a charge or a failover took.
        let anchor: i64 = step.do_("anchor", || Ok(now_ms()))?;
        let mut charges = Vec::new();
        for cycle in 0..p.cycles {
            if cycle > 0 {
                step.sleep_until("renewal", anchor + cycle * p.period_ms)?;
            }
            let inv: Priced = step.do_with("meter", quick(), || tenant(id).call_json("close_period", &json!({ "cycle": cycle })))?;
            match step.do_with("charge", outside(), || charge(&p, &card, &inv)) {
                Ok(c) => charges.push(c),
                Err(e) if e.is_step_failure() => {
                    step.do_with("past-due", quick(), || update(id, "payment_failed", json!({ "cycle": cycle })).map(drop))?;
                    return Ok(json!({ "outcome": "past_due", "cycle": cycle, "error": e.0, "charges": charges }));
                }
                Err(e) => return Err(e),
            }
        }
        step.do_with("finish", quick(), || update(id, "finish", json!({})).map(drop))?;
        Ok(json!({ "outcome": "complete", "charges": charges, "welcome_email": email }))
    }
}
