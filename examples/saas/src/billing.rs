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
//! What the app relies on from the payment provider and the email service
//! (the demo's mocks model exactly this):
//!
//! - A request that reaches the service is executed at most once per
//!   idempotency key, and its result (a success, a decline, a processing
//!   error) is recorded under the key and returned to any later request with
//!   the same key and body.
//! - A lookup by key returns that record. A 404 only means the key has not
//!   been executed *yet*: a request with that key may still be in transit or
//!   held by a stalled client, and execute later.
//!
//! On that:
//!
//! - Each charge attempt's request body is fixed: the amount by the stored
//!   `meter` step, the card by the tenant, which pins the card to the attempt
//!   the first time the attempt starts. So every retry of a key sends the
//!   same body, even when the tenant changes its card meanwhile.
//! - A recorded refusal (402 declined, or a 500 the service reports as
//!   processed) is final for its key. The next attempt waits (dunning) and
//!   uses a new key, `inv-<tenant>-<cycle>-a<n>` (`welcome-<tenant>-a<n>`
//!   for the email). A new key is used only after such a refusal, so at
//!   most one attempt per invoice succeeds.
//! - Anything else (no answer, a 409, an unexpected status) is retried with
//!   the same key. When the retries run out, the workflow looks the key up;
//!   a record settles it, and a 404 sends it back to posting the same key
//!   (which either executes it now or returns what an earlier request did),
//!   with durable pauses between rounds. An unrecorded key is never
//!   abandoned: the workflow never moves on, or errors, while an attempt's
//!   outcome is unknown.
//! - Every step that touches the tenant (recording a charge among them) is
//!   retried without limit, with durable pauses, for the same reason: a
//!   charge made must end up recorded, however long the tenant is
//!   unreachable.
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

/// Calls to the outside world, retried with the same key while no definite
/// answer comes back: 9 attempts, waiting 0.3 s, 0.6 s, ... 2.4 s (11 s in all).
fn outside() -> StepConfig {
    StepConfig { retries: RetryPolicy { limit: 8, delay: Duration::from_millis(300), backoff: Backoff::Linear } }
}

/// One lookup round: a few quick tries.
fn lookup() -> StepConfig {
    StepConfig { retries: RetryPolicy { limit: 3, delay: Duration::from_millis(500), backoff: Backoff::Linear } }
}

fn tenant(id: &str) -> ActorStub {
    actor("Tenant", id)
}

/// Best effort: queue the summary for the operator's telemetry sink, which
/// the queue's consumer posts it to. A slow or silent sink never holds up a
/// billing step (an outbound fetch would, until the event deadline).
pub fn telemetry(s: &Summary) {
    if var("TELEMETRY_URL").is_some() {
        if let Err(e) = Queue::new("TELEMETRY").send_json(s, SendOptions::default()) {
            log::warn(format!("telemetry for {}: {e}", s.id));
        }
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

/// The definite answer to one keyed request.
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

/// A success, or a refusal the service recorded under the key; anything
/// else is not an answer (`Err`: retried with the same key, then looked up).
fn outcome(r: Response) -> Result<Outcome> {
    let text = r.text_body().unwrap_or_default();
    let rec: Option<Record> = serde_json::from_str(&text).ok();
    match (r.status, rec) {
        (200, Some(rec)) if rec.status == "succeeded" || rec.status == "delivered" => Ok(Outcome::Done { id: rec.id, amount: rec.amount }),
        (402 | 500, Some(rec)) if rec.status == "declined" || rec.status == "failed" => {
            Ok(Outcome::Refused { status: r.status, reason: rec.error })
        }
        (s, _) => Err(err!("no definite answer ({s}): {}", text.chars().take(200).collect::<String>())),
    }
}

/// The service's record of `key`, or `None` when it has not executed the key
/// so far (404). Anything else is not an answer.
fn reconcile(base: &str, path: &str, key: &str) -> Result<Option<Outcome>> {
    let r = fetch(Request::get(format!("{base}{path}?key={key}")))?;
    match r.status {
        200 => {
            let rec: Record = r.json_body()?;
            Ok(Some(match rec.status.as_str() {
                "succeeded" | "delivered" => Outcome::Done { id: rec.id, amount: rec.amount },
                _ => Outcome::Refused { status: 500, reason: rec.error },
            }))
        }
        404 => Ok(None),
        s => Err(err!("{path} lookup answered {s}")),
    }
}

/// Run a keyed step until the service gives a definite answer for `key`:
/// posted with retries, then looked up; a lookup that finds no record goes
/// back to posting the same key. The pauses between rounds grow from 5 s to
/// 60 s and are durable sleeps, so a long outage holds no instance and
/// survives failovers. The key is never given up while unrecorded.
fn keyed(step: &mut WorkflowStep, name: &str, base: &str, path: &str, key: &str, f: impl Fn() -> Result<Outcome>) -> Result<Outcome> {
    let lookup_name = format!("{name}-lookup");
    let mut pause = Duration::from_secs(5);
    loop {
        match step.do_with(name, outside(), &f) {
            Ok(o) => return Ok(o),
            Err(e) if e.is_step_failure() => {}
            Err(e) => return Err(e),
        }
        match step.do_with(&lookup_name, lookup(), || reconcile(base, path, key)) {
            Ok(Some(o)) => return Ok(o),
            Ok(None) => {}
            Err(e) if e.is_step_failure() => {}
            Err(e) => return Err(e),
        }
        step.sleep("key-pause", pause)?;
        pause = (pause * 2).min(Duration::from_secs(60));
    }
}

/// Run a step that touches the tenant (and the directory) until it
/// succeeds: retried quickly, then again after durable pauses of 5 s
/// growing to 60 s. A tenant that stays unreachable (a partition, failovers
/// back to back) delays the workflow; it never errors it, so a charge made
/// is always recorded.
fn durable<T>(step: &mut WorkflowStep, name: &str, f: impl Fn() -> Result<T>) -> Result<T>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    let mut pause = Duration::from_secs(5);
    loop {
        match step.do_with(name, quick(), &f) {
            Ok(v) => return Ok(v),
            Err(e) if e.is_step_failure() => {
                log::warn(format!("step {name} keeps failing ({}); trying again in {pause:?}", e.0));
                step.sleep(&format!("{name}-pause"), pause)?;
                pause = (pause * 2).min(Duration::from_secs(60));
            }
            Err(e) => return Err(e),
        }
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

/// One charge attempt. The provider request goes out as soon as the pinned
/// card is known; the directory and telemetry hear of the attempt after it,
/// so a retry after a failover reaches the provider without waiting on
/// those cells.
fn charge(p: &Params, inv: &Priced, attempt: i64, key: &str) -> Result<Outcome> {
    // The pin is durable before the request leaves: the call is an actor
    // event, which the tenant answers only after its writes (the attempts
    // row among them) are durable, and the call is an output point here.
    let c: Charging = tenant(&p.id).call_json("charging", &json!({ "cycle": inv.cycle, "attempt": attempt }))?;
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
            "attempt": attempt,
            "description": format!("Ferrylog {} plan, cycle {}, {} events", p.plan, inv.cycle, inv.events),
        }),
    );
    project(&c.summary)?;
    telemetry(&c.summary);
    outcome(r?)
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

        durable(step, "provision", || {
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
        let deadline: i64 = durable(step, "card-deadline", || {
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
        let billing: bool = durable(step, "settle-trial", || {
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
            durable(step, "finish", || update(id, "finish", json!({})).map(drop))?;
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
                durable(step, "meter", || tenant(id).call_json("close_period", &json!({ "cycle": cycle, "last": last })))?;
            let mut paid = None;
            for attempt in 1..=CHARGE_ATTEMPTS {
                if attempt > 1 {
                    step.sleep("dunning", Duration::from_millis(DUNNING_MS * attempt as u64))?;
                }
                let key = format!("inv-{id}-{cycle}-a{attempt}");
                match keyed(step, "charge", &pay_base, "/v1/charges", &key, || charge(&p, &inv, attempt, &key))? {
                    Outcome::Done { id: charge_id, amount } => {
                        durable(step, "paid", || {
                            update(id, "paid", json!({ "cycle": cycle, "charge_id": charge_id, "amount": amount })).map(drop)
                        })?;
                        paid = Some(charge_id);
                        break;
                    }
                    Outcome::Refused { status, reason } => {
                        durable(step, "attempt-failed", || {
                            update(id, "attempt_failed", json!({ "cycle": cycle, "attempt": attempt, "reason": format!("{status} {reason}") }))
                                .map(drop)
                        })?;
                    }
                }
            }
            match paid {
                Some(c) => charges.push(c),
                None => {
                    durable(step, "past-due", || update(id, "payment_failed", json!({ "cycle": cycle })).map(drop))?;
                    durable(step, "finish", || update(id, "finish", json!({})).map(drop))?;
                    return Ok(json!({ "outcome": "past_due", "cycle": cycle, "charges": charges, "welcome_email": email, "card_deadline": deadline }));
                }
            }
        }
        durable(step, "finish", || update(id, "finish", json!({})).map(drop))?;
        Ok(json!({ "outcome": "complete", "charges": charges, "welcome_email": email, "card_deadline": deadline }))
    }
}
