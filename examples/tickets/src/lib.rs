//! A ticket drop on cytra: Orbit Hall's 516 seats in 12 sections, each
//! section a cell, sold to a rush of buyers through a checkout saga.
//!
//! Cells:
//!   Section:<id>        seats, orders, seat log, seat-map WebSockets
//!   workflow checkout   one Checkout instance per order: hold -> charge -> confirm -> ticket
//!   d1 tickets          the box office's record of issued tickets
//!
//! The worker routes HTTP:
//!   GET  /api/venue                    the sections: rows, seats per row, price
//!   *    /api/sections/<id>/<rest>     forwarded to Section:<id> as /<rest>
//!   POST /api/checkout                 {order, buyer, section, seats, hold_ms?} -> hold, then start the saga
//!   POST /api/orders/<section>/<order>/pay  {card} -> the saga's `pay` event
//!   GET  /api/orders/<section>/<order>      the saga's status and result
//!   GET  /api/tickets                  every issued ticket
//!
//! Everything else is a static asset. There is no authentication: a buyer
//! is whatever name the client sends.
mod checkout;
mod protocol;
mod section;

use checkout::{order_key, CheckoutParams};
use protocol::*;
use cytra_sdk::prelude::*;
use serde_json::json;

fn forward(stub: ActorStub, mut req: Request, rest: &[&str]) -> Result<Response> {
    let query = req.url.split_once('?').map(|(_, q)| format!("?{q}")).unwrap_or_default();
    req.url = format!("/{}{query}", rest.join("/"));
    stub.fetch(req)
}

fn bad(msg: &str) -> Result<Response> {
    Ok(Response::new(400, msg.to_string()))
}

/// Hold the seats, then start the saga. Safe to repeat with the same order
/// id (a client that lost the answer): the hold answers with the order's
/// state, and an instance that exists already is the one to report.
fn start_checkout(req: &Request) -> Result<Response> {
    let Ok(p) = req.json::<CheckoutParams>() else { return bad("body: {order, buyer, section, seats}") };
    if !valid_name(&p.order) || !valid_name(&p.buyer) {
        return bad("order and buyer must be 1-64 of A-Z a-z 0-9 _ -");
    }
    let Some(def) = section(&p.section) else { return bad("no such section") };
    if p.seats.is_empty() || p.seats.len() > MAX_SEATS || p.seats.iter().any(|&s| s >= def.seats()) {
        return bad("1-4 seats of the section");
    }
    let key = order_key(&p.section, &p.order);
    let hold = HoldReq { order: p.order.clone(), buyer: p.buyer.clone(), seats: p.seats.clone(), ttl_ms: checkout::hold_ms(&p) };
    let t0 = now_ms();
    let held: HoldResult = actor("Section", p.section.clone()).call_json("hold", &hold)?;
    let t_hold = now_ms() - t0;
    let (expires_ms, amount) = match held {
        HoldResult::Held { expires_ms, amount } => (expires_ms, amount),
        HoldResult::Taken { seats } => {
            return Ok(Response::json(&json!({ "order": p.order, "key": key, "taken": seats }))?.with_status(409));
        }
        // A repeat of an order that already finished its hold.
        other => return Response::json(&json!({ "order": p.order, "key": key, "hold": other })),
    };
    // The hold commits before this call leaves (an output point). If the
    // worker dies here, nobody starts the saga and the alarm frees the seats.
    let t1 = now_ms();
    let flow = Workflow::new("CHECKOUT");
    if let Err(e) = flow.create(Some(&key), &p) {
        if instance(&key)?.is_none() {
            return Err(e);
        }
    }
    let t_create = now_ms() - t1;
    let pay_by = expires_ms - checkout::pay_margin_ms(checkout::hold_ms(&p));
    Ok(Response::json(&json!({ "order": p.order, "key": key, "expires_ms": expires_ms, "pay_by_ms": pay_by, "amount": amount }))?
        .with_status(202)
        .with_header("server-timing", &format!("hold;dur={t_hold}, create;dur={t_create}")))
}

/// The saga of `key`: None when it does not exist. Any other error (an
/// owner failing over, say) is an error, answered 5xx, so clients retry.
fn instance(key: &str) -> Result<Option<WorkflowInstance>> {
    Workflow::new("CHECKOUT").find(key)
}

fn order_path(section_id: &str, order: &str) -> Option<String> {
    (section(section_id).is_some() && valid_name(order)).then(|| order_key(section_id, order))
}

/// The buyer's payment details: the `pay` event the saga waits for. A
/// repeat sends a second event, which no wait consumes.
fn pay(key: &str, req: &Request) -> Result<Response> {
    let Ok(p) = req.json::<checkout::Pay>() else { return bad("body: {card}") };
    let Some(inst) = instance(key)? else { return Ok(Response::new(404, "no such order")) };
    match inst.send_event("pay", &p) {
        Ok(()) => Ok(Response::json(&json!({ "key": key, "sent": true }))?.with_status(202)),
        // The saga already finished (its hold ran out, say): too late.
        Err(e) if inst.status()?.status == WorkflowStatus::Complete => {
            Ok(Response::json(&json!({ "key": key, "sent": false, "error": e.0 }))?.with_status(409))
        }
        Err(e) => Err(e),
    }
}

fn order_status(key: &str) -> Result<Response> {
    let Some(inst) = instance(key)? else { return Ok(Response::new(404, "no such order")) };
    let s = inst.status()?;
    Response::json(&json!({ "key": key, "status": s.status.as_str(), "output": s.output, "error": s.error }))
}

fn tickets() -> Result<Response> {
    let rows = D1::new("TICKETS")
        .prepare("SELECT order_id, section, seat, buyer, price, charge_id, issued_ms FROM tickets ORDER BY issued_ms, order_id, seat")
        .all()?;
    Response::json(&json!({ "tickets": rows.results() }))
}

struct App;

impl Worker for App {
    fn fetch(req: Request) -> Result<Response> {
        let segs: Vec<String> = req.segments().into_iter().map(String::from).collect();
        let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
        match (req.method.as_str(), segs.as_slice()) {
            ("GET", ["api", "venue"]) => Response::json(&json!({ "name": "Orbit Hall", "sections": VENUE })),
            (_, ["api", "sections", id, rest @ ..]) if section(id).is_some() => forward(actor("Section", *id), req.clone(), rest),
            ("POST", ["api", "checkout"]) => start_checkout(&req),
            ("GET", ["api", "orders", s, o]) => match order_path(s, o) {
                Some(key) => order_status(&key),
                None => bad("no such section or order id"),
            },
            ("POST", ["api", "orders", s, o, "pay"]) => match order_path(s, o) {
                Some(key) => pay(&key, &req),
                None => bad("no such section or order id"),
            },
            ("GET", ["api", "tickets"]) => tickets(),
            (_, ["api", ..]) => Ok(Response::new(404, "no such API route")),
            _ => Assets::new("ASSETS").fetch(req),
        }
    }
}

cytra_sdk::app!(worker = App, actors = [section::Section], workflows = [checkout::Checkout]);
