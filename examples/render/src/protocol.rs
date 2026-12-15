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

/// A consumer's progress on a tile it claimed: `rows` rendered so far. The
/// job answers `{"done": true}` when the tile is already stored, and the
/// consumer stops.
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

/// One round of the workflow's dispatch loop asks the job what to send.
#[derive(Serialize, Deserialize, Clone)]
pub struct RoundReq {
    /// Tiles a job keeps sent and not stored at once.
    pub window: u32,
    /// A claimed tile whose consumer has been silent this long is lost, if
    /// its node has been silent as long too (no beat from any of its
    /// consumers): the node is gone.
    pub dead_ms: i64,
    /// A claimed tile whose consumer has been silent this long is lost even
    /// though its node still beats (the consumer is stuck, or the job's
    /// cell could not hear it).
    pub silent_ms: i64,
    /// A sent tile nobody has claimed for this long is lost (its message
    /// was dropped, or is stuck).
    pub unclaimed_ms: i64,
}

/// The job's answer: tiles not stored yet, tiles never sent that fit the
/// window (centre first), and tiles lost, as (tile, node or "", why). Why
/// is `node-silent` (its node stopped beating), `silent` (its consumer
/// stopped reporting, its node did not) or `unclaimed`.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Round {
    pub missing: u32,
    pub fresh: Vec<u32>,
    pub lost: Vec<(u32, String, String)>,
}

/// What the workflow sent in a round, recorded by the job.
#[derive(Serialize, Deserialize, Clone)]
pub struct Sent {
    pub round: u32,
    pub fresh: Vec<u32>,
    pub lost: Vec<(u32, String, String)>,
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
