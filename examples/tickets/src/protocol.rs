//! The venue, the calls between the worker, the checkout workflow and the
//! `Section` cells, and the seat-map WebSocket frames (JSON, tagged by `t`).
use serde::{Deserialize, Serialize};

/// One section of the hall: `rows` x `per_row` seats at one price.
#[derive(Serialize, Clone, Copy)]
pub struct SectionDef {
    pub id: &'static str,
    pub name: &'static str,
    /// 0: the floor in front of the stage, 1: lower bowl, 2: upper bowl.
    pub ring: u8,
    pub rows: u32,
    pub per_row: u32,
    /// Dollars per seat.
    pub price: i64,
}

impl SectionDef {
    pub const fn seats(&self) -> u32 {
        self.rows * self.per_row
    }
}

const fn s(id: &'static str, name: &'static str, ring: u8, rows: u32, per_row: u32, price: i64) -> SectionDef {
    SectionDef { id, name, ring, rows, per_row, price }
}

/// Orbit Hall: 12 sections, 516 seats. Each section is one cell.
pub const VENUE: [SectionDef; 12] = [
    s("fl", "Floor L", 0, 6, 8, 180),
    s("fr", "Floor R", 0, 6, 8, 180),
    s("101", "101", 1, 4, 12, 120),
    s("102", "102", 1, 4, 12, 120),
    s("103", "103", 1, 4, 12, 120),
    s("104", "104", 1, 4, 12, 120),
    s("105", "105", 1, 4, 12, 120),
    s("201", "201", 2, 3, 12, 75),
    s("202", "202", 2, 3, 12, 75),
    s("203", "203", 2, 3, 12, 75),
    s("204", "204", 2, 3, 12, 75),
    s("205", "205", 2, 3, 12, 75),
];

pub fn section(id: &str) -> Option<&'static SectionDef> {
    VENUE.iter().find(|s| s.id == id)
}

/// Most seats in one order.
pub const MAX_SEATS: usize = 4;

/// Seat states, as stored and as sent.
pub const FREE: i64 = 0;
pub const HELD: i64 = 1;
pub const SOLD: i64 = 2;

/// Buyer names and order ids: 1-64 of `A-Za-z0-9_-` (an order id is also
/// the checkout workflow's instance id and the payment idempotency key).
pub fn valid_name(s: &str) -> bool {
    (1..=64).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// `Section.hold`: hold `seats` for `order` until `ttl_ms` from now.
#[derive(Serialize, Deserialize, Clone)]
pub struct HoldReq {
    pub order: String,
    pub buyer: String,
    pub seats: Vec<u32>,
    pub ttl_ms: i64,
}

/// What `Section.hold` answers. Holding is idempotent per order: asking
/// again for an order that exists reports its state instead.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum HoldResult {
    Held { expires_ms: i64, amount: i64 },
    /// Some seats are not free (the ones listed); nothing was held.
    Taken { seats: Vec<u32> },
    /// The order exists and was already confirmed.
    Sold { amount: i64 },
    /// The order exists and its hold was released (`expired`, `declined`, ...).
    Released { reason: String },
}

/// What `Section.confirm` answers.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ConfirmResult {
    Sold { amount: i64, seats: Vec<u32> },
    /// The hold is gone: released for `reason` (`expired` when its time ran
    /// out first), or never existed (`unknown`).
    Gone { reason: String },
}

/// `Section.release`: give the order's held seats back.
#[derive(Serialize, Deserialize, Clone)]
pub struct ReleaseReq {
    pub order: String,
    pub reason: String,
}

#[derive(Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ClientFrame {
    /// "I hold the section at version `v`": answered with `ok` when that is
    /// current, else with a full snapshot.
    Sync { v: i64 },
}

#[derive(Serialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ServerFrame<'a> {
    /// `h` is [seat_hash] of the current seats.
    Ok { v: i64, h: u32 },
    /// Every seat: state, buyer, order.
    Snap { v: i64, st: &'a [i64], by: &'a [Option<String>], ord: &'a [Option<String>] },
    /// The changes of one event: log seqs `from..=v`, one per seat, as
    /// `[seat, state, buyer, order]`.
    Ch { from: i64, v: i64, seats: &'a [(u32, i64, Option<String>, Option<String>)] },
}

impl ServerFrame<'_> {
    pub fn encode(&self) -> String {
        serde_json::to_string(self).expect("frames serialize")
    }
}

/// FNV-1a over each seat's state and buyer, the same in `seatmap-client.js`.
pub fn seat_hash(st: &[i64], by: &[Option<String>]) -> u32 {
    let mut h = 0x811c_9dc5u32;
    let mut eat = |b: u8| h = (h ^ b as u32).wrapping_mul(0x0100_0193);
    for (s, b) in st.iter().zip(by) {
        eat(*s as u8);
        for c in b.as_deref().unwrap_or("").bytes() {
            eat(c);
        }
        eat(0xff);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn venue() {
        assert_eq!(VENUE.iter().map(|s| s.seats()).sum::<u32>(), 516);
        assert!(section("fl").is_some() && section("999").is_none());
        let mut ids: Vec<_> = VENUE.iter().map(|s| s.id).collect();
        ids.dedup();
        assert_eq!(ids.len(), VENUE.len());
    }

    #[test]
    fn names() {
        assert!(valid_name("fan0001"));
        assert!(valid_name("o-fan0001-1"));
        assert!(!valid_name(""));
        assert!(!valid_name("a b"));
        assert!(!valid_name(&"x".repeat(65)));
    }

    #[test]
    fn hash() {
        assert_eq!(seat_hash(&[], &[]), 0x811c_9dc5);
        let a = seat_hash(&[1, 0], &[Some("ann".into()), None]);
        let b = seat_hash(&[0, 1], &[None, Some("ann".into())]);
        assert_ne!(a, b);
    }

    #[test]
    fn frames() {
        let r: HoldResult = serde_json::from_str(r#"{"t":"taken","seats":[3]}"#).unwrap();
        assert_eq!(r, HoldResult::Taken { seats: vec![3] });
        let f = ServerFrame::Ch { from: 4, v: 4, seats: &[(2, HELD, Some("ann".into()), Some("o1".into()))] }.encode();
        assert_eq!(f, r#"{"t":"ch","from":4,"v":4,"seats":[[2,1,"ann","o1"]]}"#);
    }
}
