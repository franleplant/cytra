//! `Tenant:<id>`: one customer organisation. Its account (plan, stage,
//! card), its usage meter and its invoices live in the actor's own SQLite
//! database, so every change to them is one transaction.
//!
//! The billing workflow drives the account through its stages with calls;
//! every call is idempotent, because a workflow step can run more than once
//! (a retry, or a replay after the workflow's owner died):
//!
//!   provision {id,name,plan,email}      create the account (once)
//!   card_deadline {deadline}            the trial is over; a card must arrive by `deadline` (the first one stays)
//!   settle_trial                        decide, once: a card on file -> billing, none -> suspended
//!   add_card {pm}                       store a payment method, unless the trial was settled without one
//!                                       or its deadline passed with none on file
//!   close_period {cycle,last}           close usage period `cycle` and price it (once)
//!   charging {cycle,attempt}            charge attempt `attempt` of invoice `cycle` starts: returns the
//!                                       card pinned to that attempt (the current card, the first time)
//!   attempt_failed {cycle,attempt,reason}  the provider refused that attempt
//!   paid {cycle,charge_id,amount}       invoice `cycle` is paid (the first charge id wins)
//!   payment_failed {cycle}              every attempt failed: past_due
//!   finish                              billing is done
//!   summary                             the account in brief
//!
//! The tenant, not the workflow's event, decides whether a card arrived in
//! time: `add_card` and `settle_trial` run one at a time in this actor, so
//! a card the tenant accepted is always billed and a refused one never is.
//!
//! Every call that changes something bumps `version` and returns the
//! summary, which the caller sends to the directory.
//!
//! HTTP: `POST /usage {id, events}` meters events (each usage id once),
//! refused (402) once the account is suspended, past due, or past its last
//! billed period; `GET /` returns the whole account.
use crate::plans::{invoice_amount, plan};
use cytra_sdk::prelude::*;
use cytra_sdk::serde_json::{self, json, Value};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Account {
    pub id: String,
    pub name: String,
    pub plan: String,
    pub email: String,
    pub stage: String,
    pub card: Option<String>,
    pub created_at: i64,
    pub version: i64,
    /// The open usage period: usage lands here until `close_period(period)`.
    pub period: i64,
    /// The time by which a card must be on file (set when the trial ends).
    pub card_deadline: Option<i64>,
    /// The trial's outcome, once settled: true when billing goes ahead.
    pub trial_settled: Option<bool>,
    /// No more usage is accepted: suspended, past due, or the last period closed.
    pub closed: bool,
    pub billing_done: bool,
    /// `paid` calls that named a different charge id for an invoice
    /// already paid. Each would be a second charge; it must stay 0.
    pub conflicts: i64,
}

/// What the directory holds for a tenant.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Summary {
    pub id: String,
    pub name: String,
    pub plan: String,
    pub stage: String,
    pub version: i64,
    pub card: bool,
    pub mrr: i64,
    pub collected: i64,
    pub paid_cycles: i64,
    /// Charge attempts started, over all invoices.
    pub attempts: i64,
    /// Attempts after an invoice's first.
    pub retries: i64,
    pub billing_done: bool,
    pub created_at: i64,
}

#[derive(Serialize, Deserialize)]
pub struct Priced {
    pub cycle: i64,
    pub events: i64,
    pub amount: i64,
}

/// What `charging` returns: the summary, and the card to charge.
#[derive(Serialize, Deserialize)]
pub struct Charging {
    pub summary: Summary,
    pub card: String,
}

pub struct Tenant;

fn account() -> Result<Option<Account>> {
    storage::get_json("account")
}

fn must_account() -> Result<Account> {
    account()?.ok_or_else(|| err!("tenant not provisioned"))
}

fn save(mut a: Account) -> Result<Summary> {
    a.version += 1;
    storage::put_json("account", &a)?;
    summary(&a)
}

pub fn summary(a: &Account) -> Result<Summary> {
    let r = storage::sql(
        "SELECT coalesce(sum(CASE WHEN status = 'paid' THEN amount END), 0),
                count(CASE WHEN status = 'paid' THEN 1 END),
                coalesce(sum(attempts), 0),
                coalesce(sum(max(attempts - 1, 0)), 0)
         FROM invoices",
        &[],
    )?;
    let row = &r.rows[0];
    let (collected, paid_cycles, attempts, retries) = (
        row[0].as_i64().unwrap_or(0),
        row[1].as_i64().unwrap_or(0),
        row[2].as_i64().unwrap_or(0),
        row[3].as_i64().unwrap_or(0),
    );
    let paying = paid_cycles > 0 && a.stage != "suspended" && a.stage != "past_due";
    Ok(Summary {
        id: a.id.clone(),
        name: a.name.clone(),
        plan: a.plan.clone(),
        stage: a.stage.clone(),
        version: a.version,
        card: a.card.is_some(),
        mrr: if paying { plan(&a.plan)?.price } else { 0 },
        collected,
        paid_cycles,
        attempts,
        retries,
        billing_done: a.billing_done,
        created_at: a.created_at,
    })
}

fn reply<T: Serialize>(v: &T) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(v)?)
}

#[derive(Deserialize)]
struct Provision {
    id: String,
    name: String,
    plan: String,
    email: String,
}

#[derive(Deserialize)]
struct Cycle {
    cycle: i64,
    #[serde(default)]
    attempt: i64,
    #[serde(default)]
    last: bool,
    #[serde(default)]
    reason: String,
}

#[derive(Deserialize)]
struct Paid {
    cycle: i64,
    charge_id: String,
    amount: i64,
}

#[derive(Deserialize)]
struct Usage {
    id: String,
    events: i64,
}

impl Actor for Tenant {
    fn new(_id: ActorId) -> Self {
        for ddl in [
            "CREATE TABLE IF NOT EXISTS usage(id TEXT PRIMARY KEY, period INTEGER NOT NULL,
                events INTEGER NOT NULL, at INTEGER NOT NULL)",
            "CREATE TABLE IF NOT EXISTS invoices(cycle INTEGER PRIMARY KEY, events INTEGER NOT NULL,
                amount INTEGER NOT NULL, status TEXT NOT NULL, charge_id TEXT,
                attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT,
                opened_at INTEGER NOT NULL, paid_at INTEGER)",
            // The card each charge attempt uses, pinned when the attempt
            // starts: every retry of the attempt's key sends the same body.
            "CREATE TABLE IF NOT EXISTS attempts(cycle INTEGER NOT NULL, attempt INTEGER NOT NULL,
                card TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (cycle, attempt))",
        ] {
            storage::sql(ddl, &[]).expect("tenant schema");
        }
        Tenant
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        match method {
            "provision" => {
                if let Some(a) = account()? {
                    return reply(&summary(&a)?);
                }
                let p: Provision = serde_json::from_slice(&payload)?;
                plan(&p.plan)?;
                reply(&save(Account {
                    id: p.id,
                    name: p.name,
                    plan: p.plan,
                    email: p.email,
                    stage: "trial".into(),
                    created_at: now_ms(),
                    ..Default::default()
                })?)
            }
            "card_deadline" => {
                #[derive(Deserialize)]
                struct D {
                    deadline: i64,
                }
                let D { deadline } = serde_json::from_slice(&payload)?;
                let mut a = must_account()?;
                if a.card_deadline.is_none() {
                    a.card_deadline = Some(deadline);
                    if a.card.is_none() && a.stage == "trial" {
                        a.stage = "awaiting_card".into();
                    }
                    save(a.clone())?;
                    a = must_account()?;
                }
                reply(&json!({ "deadline": a.card_deadline, "summary": summary(&a)? }))
            }
            "settle_trial" => {
                let mut a = must_account()?;
                if let Some(ok) = a.trial_settled {
                    return reply(&json!({ "billing": ok, "summary": summary(&a)? }));
                }
                let ok = a.card.is_some();
                a.trial_settled = Some(ok);
                if !ok {
                    a.stage = "suspended".into();
                    a.closed = true;
                }
                let s = save(a)?;
                reply(&json!({ "billing": ok, "summary": s }))
            }
            "add_card" => {
                #[derive(Deserialize)]
                struct Card {
                    pm: String,
                }
                let c: Card = serde_json::from_slice(&payload)?;
                let mut a = must_account()?;
                let late = a.card.is_none() && a.card_deadline.is_some_and(|d| now_ms() > d);
                if a.trial_settled == Some(false) || late {
                    // Decided once, here: the workflow's settle_trial finds
                    // the same answer, and later requests get it too.
                    if a.trial_settled.is_none() {
                        a.trial_settled = Some(false);
                        a.stage = "suspended".into();
                        a.closed = true;
                        save(a.clone())?;
                        a = must_account()?;
                    }
                    return reply(&json!({ "accepted": false, "reason": "the trial ended without a card", "summary": summary(&a)? }));
                }
                if a.card.as_deref() == Some(c.pm.as_str()) {
                    return reply(&json!({ "accepted": true, "summary": summary(&a)? }));
                }
                a.card = Some(c.pm);
                let s = save(a)?;
                reply(&json!({ "accepted": true, "summary": s }))
            }
            "close_period" => {
                let c: Cycle = serde_json::from_slice(&payload)?;
                let cycle = c.cycle;
                let mut a = must_account()?;
                let have = storage::sql("SELECT events, amount FROM invoices WHERE cycle = ?", params![cycle])?;
                if let Some(r) = have.rows.first() {
                    return reply(&Priced { cycle, events: r[0].as_i64().unwrap_or(0), amount: r[1].as_i64().unwrap_or(0) });
                }
                if a.period != cycle {
                    return Err(err!("cannot close period {cycle}: period {} is open", a.period));
                }
                let events = storage::sql("SELECT coalesce(sum(events), 0) FROM usage WHERE period = ?", params![cycle])?
                    .scalar_i64()
                    .unwrap_or(0);
                let amount = invoice_amount(plan(&a.plan)?, events);
                storage::sql(
                    "INSERT INTO invoices(cycle, events, amount, status, opened_at) VALUES (?, ?, ?, 'open', ?)",
                    params![cycle, events, amount, now_ms()],
                )?;
                a.period = cycle + 1;
                // After the last billed period no usage is accepted: none is
                // left unbilled.
                if c.last {
                    a.closed = true;
                }
                save(a)?;
                reply(&Priced { cycle, events, amount })
            }
            "charging" => {
                let c: Cycle = serde_json::from_slice(&payload)?;
                let mut a = must_account()?;
                let current = a.card.clone().ok_or_else(|| err!("no card on file"))?;
                storage::sql(
                    "INSERT OR IGNORE INTO attempts(cycle, attempt, card, at) VALUES (?, ?, ?, ?)",
                    params![c.cycle, c.attempt, current, now_ms()],
                )?;
                let card = storage::sql("SELECT card FROM attempts WHERE cycle = ? AND attempt = ?", params![c.cycle, c.attempt])?
                    .rows
                    .first()
                    .and_then(|r| r[0].as_str().map(String::from))
                    .ok_or_else(|| err!("attempt {} of invoice {} has no card", c.attempt, c.cycle))?;
                let n = storage::sql(
                    "UPDATE invoices SET attempts = ? WHERE cycle = ? AND status = 'open' AND attempts < ?",
                    params![c.attempt, c.cycle, c.attempt],
                )?
                .rows_written;
                let s = if n == 0 {
                    summary(&a)?
                } else {
                    a.stage = if c.attempt > 1 { "retrying" } else { "charging" }.into();
                    save(a)?
                };
                reply(&Charging { summary: s, card })
            }
            "attempt_failed" => {
                let c: Cycle = serde_json::from_slice(&payload)?;
                let a = must_account()?;
                storage::sql(
                    "UPDATE invoices SET last_error = ? WHERE cycle = ? AND status = 'open'",
                    params![format!("attempt {}: {}", c.attempt, c.reason), c.cycle],
                )?;
                reply(&summary(&a)?)
            }
            "paid" => {
                let p: Paid = serde_json::from_slice(&payload)?;
                let mut a = must_account()?;
                let have = storage::sql("SELECT status, charge_id, amount FROM invoices WHERE cycle = ?", params![p.cycle])?;
                let Some(row) = have.rows.first() else {
                    return Err(err!("no invoice {}", p.cycle));
                };
                if row[2].as_i64() != Some(p.amount) {
                    return Err(err!("invoice {} is {:?} cents, the charge {}", p.cycle, row[2].as_i64(), p.amount));
                }
                if row[0].as_str() == Some("paid") {
                    if row[1].as_str() != Some(p.charge_id.as_str()) {
                        a.conflicts += 1;
                        log::error(format!("invoice {} of {} paid twice: {:?} and {}", p.cycle, a.id, row[1], p.charge_id));
                        return reply(&save(a)?);
                    }
                    return reply(&summary(&a)?);
                }
                storage::sql(
                    "UPDATE invoices SET status = 'paid', charge_id = ?, paid_at = ? WHERE cycle = ?",
                    params![p.charge_id, now_ms(), p.cycle],
                )?;
                a.stage = "active".into();
                reply(&save(a)?)
            }
            "payment_failed" => {
                let c: Cycle = serde_json::from_slice(&payload)?;
                let mut a = must_account()?;
                storage::sql("UPDATE invoices SET status = 'failed' WHERE cycle = ? AND status = 'open'", params![c.cycle])?;
                if a.stage == "past_due" {
                    return reply(&summary(&a)?);
                }
                a.stage = "past_due".into();
                a.closed = true;
                reply(&save(a)?)
            }
            "finish" => {
                let mut a = must_account()?;
                if a.billing_done {
                    return reply(&summary(&a)?);
                }
                a.billing_done = true;
                a.closed = true;
                reply(&save(a)?)
            }
            "summary" => reply(&summary(&must_account()?)?),
            _ => Err(err!("no method {method}")),
        }
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        match (req.method.as_str(), req.path()) {
            ("POST", "/usage") => {
                let u: Usage = req.json()?;
                let Some(a) = account()? else {
                    return Ok(Response::new(409, "not provisioned yet"));
                };
                let seen = storage::sql("SELECT period FROM usage WHERE id = ?", params![u.id.clone()])?;
                if let Some(r) = seen.rows.first() {
                    return Response::json(&json!({ "accepted": true, "duplicate": true, "period": r[0].as_i64() }));
                }
                if a.closed {
                    return Ok(Response::new(402, format!("account {}: no usage is accepted", a.stage)));
                }
                if u.events <= 0 || u.events > 1_000_000 {
                    return Ok(Response::new(400, "events must be 1..1000000"));
                }
                storage::sql(
                    "INSERT INTO usage(id, period, events, at) VALUES (?, ?, ?, ?)",
                    params![u.id, a.period, u.events, now_ms()],
                )?;
                Response::json(&json!({ "accepted": true, "duplicate": false, "period": a.period }))
            }
            ("GET", "/") => {
                let Some(a) = account()? else {
                    return Ok(Response::new(404, "no such tenant"));
                };
                let invoices: Vec<Value> = storage::sql(
                    "SELECT cycle, events, amount, status, charge_id, attempts, last_error, opened_at, paid_at FROM invoices ORDER BY cycle",
                    &[],
                )?
                .rows
                .iter()
                .map(|r| {
                    json!({ "cycle": r[0].as_i64(), "events": r[1].as_i64(), "amount": r[2].as_i64(),
                            "status": r[3].as_str(), "charge_id": r[4].as_str(), "attempts": r[5].as_i64(),
                            "last_error": r[6].as_str(), "opened_at": r[7].as_i64(), "paid_at": r[8].as_i64() })
                })
                .collect();
                let periods: Vec<Value> = storage::sql(
                    "SELECT period, sum(events), count(*) FROM usage GROUP BY period ORDER BY period",
                    &[],
                )?
                .rows
                .iter()
                .map(|r| json!({ "period": r[0].as_i64(), "events": r[1].as_i64(), "posts": r[2].as_i64() }))
                .collect();
                let attempts: Vec<Value> = storage::sql("SELECT cycle, attempt, card, at FROM attempts ORDER BY cycle, attempt", &[])?
                    .rows
                    .iter()
                    .map(|r| json!({ "cycle": r[0].as_i64(), "attempt": r[1].as_i64(), "card": r[2].as_str(), "at": r[3].as_i64() }))
                    .collect();
                let s = summary(&a)?;
                Response::json(&json!({ "account": a, "summary": s, "invoices": invoices, "periods": periods, "attempts": attempts }))
            }
            _ => Ok(Response::not_found()),
        }
    }
}
