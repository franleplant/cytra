//! Ferrylog: a small multi-tenant subscription SaaS on cytra (hosted log
//! search, billed per plan plus events ingested).
//!
//! Cells:
//!   Tenant:<id>           account, usage meter, invoices (`tenant.rs`)
//!   workflow billing/<id> the tenant's billing, signup to last renewal (`billing.rs`)
//!   D1 `directory`        one row per tenant for the admin view (`directory.rs`),
//!                         fed by the `directory-updates` queue
//!
//! The worker's API:
//!   POST /api/signup                  {id, name, plan, email} -> starts billing/<id>
//!   GET  /api/tenants/<id>            the tenant's account, invoices and usage
//!   POST /api/tenants/<id>/usage      {id, events}: meter events (each usage id once)
//!   POST /api/tenants/<id>/card       {pm}: store a card and wake the workflow; 410 once the trial ended without one
//!   GET  /api/tenants/<id>/workflow   the workflow instance's status
//!   GET  /api/admin/tenants           the directory
//!   GET  /api/plans                   the price list
//!
//! Everything else is a static asset (`public/`). There is no
//! authentication: this is a demo.
mod billing;
mod directory;
mod plans;
mod tenant;

use cytra_sdk::prelude::*;
use cytra_sdk::serde_json::{self, json, Value};
use serde::Deserialize;

fn var_num<T: std::str::FromStr>(name: &str, default: T) -> T {
    var(name).and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 40 && id.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[derive(Deserialize)]
struct Signup {
    id: String,
    name: String,
    plan: String,
    email: String,
}

fn signup(req: &Request) -> Result<Response> {
    let s: Signup = req.json()?;
    if !valid_id(&s.id) {
        return Ok(Response::new(400, "id: 1-40 characters of a-z, 0-9 and -"));
    }
    if plans::plan(&s.plan).is_err() {
        return Ok(Response::new(400, "plan: starter, team or scale"));
    }
    let billing = Workflow::new("BILLING");
    // A signup retried after a lost response finds its instance.
    if billing.get(&s.id).is_ok() {
        return Response::json(&json!({ "id": s.id, "created": false }));
    }
    directory::signed_up(&s.id, &s.name, &s.plan)?;
    let params = json!({
        "id": s.id, "name": s.name, "plan": s.plan, "email": s.email,
        "trial_ms": var_num("TRIAL_MS", 6_000u64),
        "card_timeout_ms": var_num("CARD_TIMEOUT_MS", 10_000i64),
        "period_ms": var_num("PERIOD_MS", 10_000i64),
        "cycles": var_num("CYCLES", 3i64),
    });
    match billing.create(Some(&s.id), &params) {
        Ok(_) => Response::json(&json!({ "id": s.id, "created": true })),
        // Two signups with one id raced: the other one created it.
        Err(_) if billing.get(&s.id).is_ok() => Response::json(&json!({ "id": s.id, "created": false })),
        Err(e) => Err(e),
    }
}

fn add_card(id: &str, req: &Request) -> Result<Response> {
    #[derive(Deserialize)]
    struct Card {
        pm: String,
    }
    let c: Card = req.json()?;
    let inst = match Workflow::new("BILLING").get(id) {
        Ok(i) => i,
        Err(e) if e.0.contains("not found") => return Ok(Response::new(404, "no such tenant")),
        // Anything else (an owner failing over) is worth a retry.
        Err(e) => return Err(e),
    };
    // The tenant decides whether the card is in time; the event only wakes
    // the workflow early. A retry repeats both: the tenant keeps one card,
    // and a repeated event is never consumed, as the workflow waits once.
    #[derive(Deserialize)]
    struct Added {
        accepted: bool,
        #[serde(default)]
        reason: String,
        summary: tenant::Summary,
    }
    let added: Added = match actor("Tenant", id).call_json("add_card", &json!({ "pm": c.pm })) {
        Ok(a) => a,
        Err(e) if e.0.contains("not provisioned") => return Ok(Response::new(409, "not provisioned yet")),
        Err(e) => return Err(e),
    };
    if !added.accepted {
        return Ok(Response::json(&json!({ "accepted": false, "reason": added.reason }))?.with_status(410));
    }
    let s = added.summary;
    directory::project(&s)?;
    billing::telemetry(&s);
    // A finished instance takes no events: the card is stored, and a retry
    // of a request whose event already arrived must succeed. A running one
    // gets the event; a repeated event is never consumed, as the workflow
    // waits for one.
    let st = inst.status()?.status;
    if !matches!(st, WorkflowStatus::Complete | WorkflowStatus::Errored | WorkflowStatus::Terminated) {
        if let Err(e) = inst.send_event("card_added", &json!({ "pm": c.pm })) {
            // It finished in between: the same answer as above.
            let st = inst.status()?.status;
            if !matches!(st, WorkflowStatus::Complete | WorkflowStatus::Errored | WorkflowStatus::Terminated) {
                return Err(e);
            }
        }
    }
    Response::json(&json!({ "accepted": true, "summary": s }))
}

fn workflow_status(id: &str) -> Result<Response> {
    match Workflow::new("BILLING").get(id) {
        Ok(inst) => {
            let s = inst.status()?;
            Response::json(&json!({ "status": s.status.as_str(), "output": s.output, "error": s.error }))
        }
        Err(e) => Ok(Response::new(404, e.0)),
    }
}

fn plan_list() -> Value {
    json!(plans::PLANS
        .iter()
        .map(|p| json!({ "name": p.name, "price": p.price, "included": p.included }))
        .collect::<Vec<_>>())
}

struct App;

impl Worker for App {
    fn fetch(req: Request) -> Result<Response> {
        let segs: Vec<String> = req.segments().into_iter().map(String::from).collect();
        let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
        match (req.method.as_str(), segs.as_slice()) {
            ("POST", ["api", "signup"]) => signup(&req),
            ("GET", ["api", "plans"]) => Response::json(&json!({
                "plans": plan_list(),
                "overage": { "block": plans::OVERAGE_BLOCK, "cents": plans::OVERAGE_CENTS },
                "cycles": var_num("CYCLES", 3i64),
                "period_ms": var_num("PERIOD_MS", 10_000i64),
            })),
            (_, ["api", "tenants", id, ..]) if !valid_id(id) => Ok(Response::new(400, "bad tenant id")),
            ("GET", ["api", "tenants", id]) => actor("Tenant", *id).fetch(Request::get("/")),
            ("POST", ["api", "tenants", id, "usage"]) => {
                actor("Tenant", *id).fetch(Request::post("/usage", req.body.clone()))
            }
            ("POST", ["api", "tenants", id, "card"]) => add_card(id, &req),
            ("GET", ["api", "tenants", id, "workflow"]) => workflow_status(id),
            ("GET", ["api", "admin", "tenants"]) => Response::json(&json!({ "tenants": directory::all()?, "now": now_ms() })),
            (_, ["api", ..]) => Ok(Response::new(404, "no such API route")),
            _ => Assets::new("ASSETS").fetch(req),
        }
    }

    fn queue(batch: MessageBatch) -> Result<()> {
        match batch.queue.as_str() {
            "directory-updates" => directory::apply(&batch),
            "stage-telemetry" => {
                // Best effort: one post per batch; whatever happens, the
                // batch is done (the queue retries nothing, see cytra.json).
                if let Some(url) = var("TELEMETRY_URL") {
                    let summaries: Vec<Value> = batch.messages.iter().filter_map(|m| m.json::<Value>().ok()).collect();
                    let body = serde_json::to_vec(&summaries)?;
                    if let Err(e) = fetch(Request::post(format!("{url}/stages"), body).with_header("content-type", "application/json")) {
                        log::warn(format!("telemetry: {e}"));
                    }
                }
                batch.ack_all();
                Ok(())
            }
            q => {
                log::error(format!("unexpected queue {q}"));
                batch.ack_all();
                Ok(())
            }
        }
    }
}

cytra_sdk::app!(worker = App, actors = [tenant::Tenant], workflows = [billing::BillingFlow]);
