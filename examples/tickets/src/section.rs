//! `Section:<id>`: one cell per section of the hall. It owns the section's
//! seats, the orders holding or owning them, the log of every seat change,
//! and the seat-map WebSockets of everyone watching.
//!
//! Calls (from the worker and the checkout workflow):
//!   hold    HoldReq     -> HoldResult      free seats -> held, with an expiry
//!   confirm order id    -> ConfirmResult   held -> sold, unless the hold expired
//!   release ReleaseReq  -> HoldResult      held -> free (a declined card, ...)
//!
//! Routes (forwarded by the worker from `/api/sections/<id>/...`):
//!   GET /ws               WebSocket: `sync`; receives `snap`, `ok`, `ch`
//!   GET /state            {v, seats, orders, sold, held, revenue}
//!   GET /log?after=N      {v, log, more}: seat changes after seq N
//!
//! A seat goes free -> held -> sold, or held -> free when its hold is
//! released. Sold is final. Every change is a row in `log` and a `ch`
//! frame, written in the same event as the seat, so the log replays to the
//! seats and a frame never shows a change that did not commit (frames are
//! output: they leave after the commit is durable).
//!
//! Holds expire through the alarm, set to the earliest expiry. `confirm`
//! also checks the expiry itself, so a hold whose alarm is late (its owner
//! node died) still cannot be confirmed after its time.
use crate::protocol::*;
use cytra_sdk::prelude::*;

const VIEWER: &str = "viewer";

pub struct Section {
    /// None for a name that is not a section of the hall: every call fails.
    def: Option<&'static SectionDef>,
}

struct Order {
    buyer: String,
    seats: Vec<u32>,
    amount: i64,
    state: String,
    reason: Option<String>,
    expires_ms: i64,
}

impl Section {
    fn def(&self) -> Result<&'static SectionDef> {
        self.def.ok_or_else(|| err!("no such section"))
    }

    fn version() -> Result<i64> {
        Ok(storage::sql("SELECT coalesce(max(seq), 0) FROM log", &[])?.scalar_i64().unwrap_or(0))
    }

    fn order(id: &str) -> Result<Option<Order>> {
        let rows = storage::sql(
            "SELECT buyer, seats, amount, state, reason, expires_ms FROM orders WHERE order_id = ?",
            params![id.to_string()],
        )?;
        let Some(r) = rows.rows.first() else { return Ok(None) };
        Ok(Some(Order {
            buyer: r[0].as_str().unwrap_or_default().to_string(),
            seats: serde_json::from_str(r[1].as_str().unwrap_or("[]"))?,
            amount: r[2].as_i64().unwrap_or(0),
            state: r[3].as_str().unwrap_or_default().to_string(),
            reason: r[4].as_str().map(String::from),
            expires_ms: r[5].as_i64().unwrap_or(0),
        }))
    }

    /// An existing order's state, as `hold` and `release` report it.
    fn outcome(o: &Order) -> HoldResult {
        match o.state.as_str() {
            "held" => HoldResult::Held { expires_ms: o.expires_ms, amount: o.amount },
            "sold" => HoldResult::Sold { amount: o.amount },
            _ => HoldResult::Released { reason: o.reason.clone().unwrap_or_default() },
        }
    }

    /// Every seat as (state, buyer, order).
    fn seats() -> Result<(Vec<i64>, Vec<Option<String>>, Vec<Option<String>>)> {
        let rows = storage::sql("SELECT state, buyer, order_id FROM seats ORDER BY seat", &[])?;
        let mut st = Vec::with_capacity(rows.rows.len());
        let mut by = Vec::with_capacity(rows.rows.len());
        let mut ord = Vec::with_capacity(rows.rows.len());
        for r in &rows.rows {
            st.push(r[0].as_i64().unwrap_or(FREE));
            by.push(r[1].as_str().map(String::from));
            ord.push(r[2].as_str().map(String::from));
        }
        Ok((st, by, ord))
    }

    /// Set seats to `state` for `order`, log each change, and tell the
    /// viewers. Freed seats keep the order in the log (who let them go) but
    /// not in the seat row.
    fn change(seats: &[u32], state: i64, order: &str, buyer: &str) -> Result<()> {
        let (keep_order, keep_buyer) = if state == FREE { (None, None) } else { (Some(order), Some(buyer)) };
        let mut from = 0;
        let mut v = 0;
        let mut out = Vec::with_capacity(seats.len());
        for &seat in seats {
            storage::sql(
                "UPDATE seats SET state = ?, order_id = ?, buyer = ? WHERE seat = ?",
                params![state, keep_order.map(String::from), keep_buyer.map(String::from), seat as i64],
            )?;
            v = storage::sql(
                "INSERT INTO log(seat, state, order_id, buyer, at) VALUES (?, ?, ?, ?, ?) RETURNING seq",
                params![seat as i64, state, order.to_string(), buyer.to_string(), now_ms()],
            )?
            .scalar_i64()
            .ok_or_else(|| err!("log insert returned no seq"))?;
            if from == 0 {
                from = v;
            }
            out.push((seat, state, keep_buyer.map(String::from), keep_order.map(String::from)));
        }
        let frame = ServerFrame::Ch { from, v, seats: &out }.encode();
        for ws in websocket::all(Some(VIEWER))? {
            ws.send(frame.as_str())?;
        }
        Ok(())
    }

    fn arm_alarm() -> Result<()> {
        match storage::sql("SELECT min(expires_ms) FROM orders WHERE state = 'held'", &[])?.scalar_i64() {
            Some(at) => storage::set_alarm(at),
            None => storage::delete_alarm(),
        }
    }

    fn hold(&mut self, req: HoldReq) -> Result<HoldResult> {
        let def = self.def()?;
        if !valid_name(&req.order) || !valid_name(&req.buyer) {
            return Err(err!("order and buyer must be 1-64 of A-Z a-z 0-9 _ -"));
        }
        let mut seats = req.seats.clone();
        seats.sort_unstable();
        seats.dedup();
        if seats.is_empty() || seats.len() != req.seats.len() || seats.len() > MAX_SEATS {
            return Err(err!("an order holds 1-{MAX_SEATS} distinct seats"));
        }
        if seats.iter().any(|&s| s >= def.seats()) {
            return Err(err!("no such seat in section {}", def.id));
        }
        if let Some(o) = Self::order(&req.order)? {
            return Ok(Self::outcome(&o));
        }
        let list = seats.iter().map(|s| s.to_string()).collect::<Vec<_>>().join(",");
        let taken: Vec<u32> = storage::sql(&format!("SELECT seat FROM seats WHERE state != 0 AND seat IN ({list})"), &[])?
            .rows
            .iter()
            .filter_map(|r| r[0].as_i64().map(|s| s as u32))
            .collect();
        if !taken.is_empty() {
            return Ok(HoldResult::Taken { seats: taken });
        }
        let amount = def.price * seats.len() as i64;
        let now = now_ms();
        let expires_ms = now + req.ttl_ms.clamp(1_000, 600_000);
        storage::sql(
            "INSERT INTO orders(order_id, buyer, seats, amount, state, held_ms, expires_ms) VALUES (?, ?, ?, ?, 'held', ?, ?)",
            params![req.order.clone(), req.buyer.clone(), serde_json::to_string(&seats)?, amount, now, expires_ms],
        )?;
        Self::change(&seats, HELD, &req.order, &req.buyer)?;
        Self::arm_alarm()?;
        Ok(HoldResult::Held { expires_ms, amount })
    }

    /// Release a held order's seats. Sold orders stay sold.
    fn release(order_id: &str, o: &Order, reason: &str) -> Result<()> {
        if o.state != "held" {
            return Ok(());
        }
        storage::sql(
            "UPDATE orders SET state = 'released', reason = ?, done_ms = ? WHERE order_id = ?",
            params![reason.to_string(), now_ms(), order_id.to_string()],
        )?;
        Self::change(&o.seats, FREE, order_id, &o.buyer)?;
        Self::arm_alarm()
    }

    fn confirm(&mut self, order_id: &str) -> Result<ConfirmResult> {
        let Some(o) = Self::order(order_id)? else {
            return Ok(ConfirmResult::Gone { reason: "unknown".into() });
        };
        match o.state.as_str() {
            "sold" => Ok(ConfirmResult::Sold { amount: o.amount, seats: o.seats }),
            "held" if o.expires_ms <= now_ms() => {
                Self::release(order_id, &o, "expired")?;
                Ok(ConfirmResult::Gone { reason: "expired".into() })
            }
            "held" => {
                storage::sql(
                    "UPDATE orders SET state = 'sold', done_ms = ? WHERE order_id = ?",
                    params![now_ms(), order_id.to_string()],
                )?;
                Self::change(&o.seats, SOLD, order_id, &o.buyer)?;
                Self::arm_alarm()?;
                Ok(ConfirmResult::Sold { amount: o.amount, seats: o.seats })
            }
            _ => Ok(ConfirmResult::Gone { reason: o.reason.unwrap_or_default() }),
        }
    }

    fn state(&self) -> Result<serde_json::Value> {
        let (st, by, ord) = Self::seats()?;
        let seats: Vec<_> = (0..st.len()).map(|i| serde_json::json!([st[i], by[i], ord[i]])).collect();
        let orders: Vec<_> = storage::sql(
            "SELECT order_id, buyer, seats, amount, state, reason, held_ms, expires_ms, done_ms FROM orders ORDER BY held_ms",
            &[],
        )?
        .rows
        .iter()
        .map(|r| {
            serde_json::json!({
                "order": r[0].as_str(), "buyer": r[1].as_str(),
                "seats": serde_json::from_str::<serde_json::Value>(r[2].as_str().unwrap_or("[]")).unwrap_or_default(),
                "amount": r[3].as_i64(), "state": r[4].as_str(), "reason": r[5].as_str(),
                "held_ms": r[6].as_i64(), "expires_ms": r[7].as_i64(), "done_ms": r[8].as_i64(),
            })
        })
        .collect();
        let revenue = storage::sql("SELECT coalesce(sum(amount), 0) FROM orders WHERE state = 'sold'", &[])?
            .scalar_i64()
            .unwrap_or(0);
        Ok(serde_json::json!({
            "section": self.def()?.id,
            "v": Self::version()?,
            "seats": seats,
            "orders": orders,
            "sold": st.iter().filter(|&&s| s == SOLD).count(),
            "held": st.iter().filter(|&&s| s == HELD).count(),
            "revenue": revenue,
        }))
    }
}

impl Actor for Section {
    fn new(id: ActorId) -> Self {
        let def = section(&id.name);
        for ddl in [
            "CREATE TABLE IF NOT EXISTS seats(
                seat INTEGER PRIMARY KEY,
                state INTEGER NOT NULL DEFAULT 0,
                order_id TEXT,
                buyer TEXT)",
            "CREATE TABLE IF NOT EXISTS orders(
                order_id TEXT PRIMARY KEY,
                buyer TEXT NOT NULL,
                seats TEXT NOT NULL,
                amount INTEGER NOT NULL,
                state TEXT NOT NULL,
                reason TEXT,
                held_ms INTEGER NOT NULL,
                expires_ms INTEGER NOT NULL,
                done_ms INTEGER)",
            "CREATE TABLE IF NOT EXISTS log(
                seq INTEGER PRIMARY KEY,
                seat INTEGER NOT NULL,
                state INTEGER NOT NULL,
                order_id TEXT NOT NULL,
                buyer TEXT NOT NULL,
                at INTEGER NOT NULL)",
        ] {
            storage::sql(ddl, &[]).expect("schema");
        }
        if let Some(def) = def {
            // All seats free, the first time.
            storage::sql(
                "INSERT INTO seats(seat) WITH RECURSIVE n(x) AS (SELECT 0 UNION ALL SELECT x + 1 FROM n WHERE x + 1 < ?)
                 SELECT x FROM n WHERE NOT EXISTS (SELECT 1 FROM seats)",
                params![def.seats() as i64],
            )
            .expect("seats");
        }
        Section { def }
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
        self.def()?;
        match method {
            "hold" => Ok(serde_json::to_vec(&self.hold(serde_json::from_slice(&payload)?)?)?),
            "confirm" => {
                let order: String = serde_json::from_slice(&payload)?;
                Ok(serde_json::to_vec(&self.confirm(&order)?)?)
            }
            "release" => {
                let req: ReleaseReq = serde_json::from_slice(&payload)?;
                if let Some(o) = Self::order(&req.order)? {
                    Self::release(&req.order, &o, &req.reason)?;
                }
                let out = match Self::order(&req.order)? {
                    Some(o) => Self::outcome(&o),
                    None => HoldResult::Released { reason: "unknown".into() },
                };
                Ok(serde_json::to_vec(&out)?)
            }
            _ => Err(err!("no method {method}")),
        }
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        if self.def.is_none() {
            return Ok(Response::not_found());
        }
        match req.path() {
            "/ws" => {
                let ws = websocket::accept(&[VIEWER])?;
                Ok(Response::websocket(&ws))
            }
            "/state" => Response::json(&self.state()?),
            "/log" => {
                let after: i64 = req.query("after").and_then(|s| s.parse().ok()).unwrap_or(0);
                let limit: i64 = req.query("limit").and_then(|s| s.parse().ok()).unwrap_or(1000).clamp(1, 5000);
                let rows = storage::sql(
                    "SELECT seq, seat, state, order_id, buyer, at FROM log WHERE seq > ? ORDER BY seq LIMIT ?",
                    params![after, limit + 1],
                )?;
                let more = rows.rows.len() as i64 > limit;
                let log: Vec<_> = rows
                    .rows
                    .iter()
                    .take(limit as usize)
                    .map(|r| serde_json::json!([r[0].as_i64(), r[1].as_i64(), r[2].as_i64(), r[3].as_str(), r[4].as_str(), r[5].as_i64()]))
                    .collect();
                Response::json(&serde_json::json!({ "v": Self::version()?, "log": log, "more": more }))
            }
            _ => Ok(Response::not_found()),
        }
    }

    /// Release every hold whose time is up, then re-arm for the next one.
    fn alarm(&mut self) -> Result<()> {
        let due: Vec<String> = storage::sql(
            "SELECT order_id FROM orders WHERE state = 'held' AND expires_ms <= ? ORDER BY expires_ms",
            params![now_ms()],
        )?
        .rows
        .iter()
        .filter_map(|r| r[0].as_str().map(String::from))
        .collect();
        for id in due {
            if let Some(o) = Self::order(&id)? {
                Self::release(&id, &o, "expired")?;
            }
        }
        Self::arm_alarm()
    }

    fn websocket_message(&mut self, ws: WebSocket, msg: Message) -> Result<()> {
        let Message::Text(text) = msg else { return Ok(()) };
        match serde_json::from_str::<ClientFrame>(&text) {
            Ok(ClientFrame::Sync { v }) => {
                let current = Self::version()?;
                let (st, by, ord) = Self::seats()?;
                if v == current {
                    ws.send(ServerFrame::Ok { v, h: seat_hash(&st, &by) }.encode())
                } else {
                    ws.send(ServerFrame::Snap { v: current, st: &st, by: &by, ord: &ord }.encode())
                }
            }
            Err(_) => Ok(()),
        }
    }
}
