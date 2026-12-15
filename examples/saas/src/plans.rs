//! Ferrylog's price list. Amounts are in cents.
//!
//! An invoice is the plan's monthly price plus overage: every started
//! block of 100 events beyond the plan's included events costs 5 cents.
use cytra_sdk::prelude::*;

pub struct Plan {
    pub name: &'static str,
    pub price: i64,
    pub included: i64,
}

pub const PLANS: [Plan; 3] = [
    Plan { name: "starter", price: 1_900, included: 500 },
    Plan { name: "team", price: 4_900, included: 2_000 },
    Plan { name: "scale", price: 19_900, included: 10_000 },
];

pub const OVERAGE_BLOCK: i64 = 100;
pub const OVERAGE_CENTS: i64 = 5;

pub fn plan(name: &str) -> Result<&'static Plan> {
    PLANS.iter().find(|p| p.name == name).ok_or_else(|| err!("no plan {name:?}"))
}

/// What a billing period with `events` metered events costs on `plan`.
pub fn invoice_amount(plan: &Plan, events: i64) -> i64 {
    let over = (events - plan.included).max(0);
    plan.price + (over + OVERAGE_BLOCK - 1) / OVERAGE_BLOCK * OVERAGE_CENTS
}
