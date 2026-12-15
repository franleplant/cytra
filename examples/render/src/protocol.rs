//! Messages between the worker, the workflow and the `Job` cells.
use crate::fractal::Spec;
use serde::{Deserialize, Serialize};

/// One queue message: render tile `i` of `job`. `why` is "fan-out" or
/// "requeue <round>", for the logs.
#[derive(Serialize, Deserialize, Clone)]
pub struct TileMsg {
    pub job: String,
    pub i: u32,
    pub spec: Spec,
    pub why: String,
}

/// Who is about to render a tile: the node, the queue message and its
/// delivery attempt.
#[derive(Serialize, Deserialize, Clone)]
pub struct Claim {
    pub i: u32,
    pub node: String,
    pub msg: String,
    pub attempt: u32,
}

/// A consumer's progress on a tile it claimed: `rows` rendered so far.
#[derive(Serialize, Deserialize, Clone)]
pub struct Progress {
    pub i: u32,
    pub node: String,
    pub msg: String,
    pub attempt: u32,
    pub rows: u32,
}

/// The header of a `submit` call; the tile's RGB bytes follow a newline.
#[derive(Serialize, Deserialize, Clone)]
pub struct SubmitHead {
    pub i: u32,
    pub node: String,
    pub msg: String,
    pub attempt: u32,
    pub iters: u64,
    /// Milliseconds the render took.
    pub ms: i64,
}

/// What `Job.overdue` reports: tiles not stored yet, and those among them
/// whose latest claim has shown no sign of life (the claim, or progress)
/// for longer than the limit.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Overdue {
    pub missing: u32,
    /// (tile, node that claimed it)
    pub overdue: Vec<(u32, String)>,
}

/// Tiles the workflow sent to the queue again.
#[derive(Serialize, Deserialize, Clone)]
pub struct Requeued {
    pub round: u32,
    pub tiles: Vec<(u32, String)>,
}

/// The assembled image.
#[derive(Serialize, Deserialize, Clone)]
pub struct Assembled {
    pub key: String,
    pub bytes: usize,
    /// FNV-1a 64 of the RGB pixels, as 16 hex digits.
    pub hash: String,
}

/// The workflow event a job sends when its last tile is stored.
pub const RENDERED: &str = "rendered";
