//! Wire format between the page, the bots and the `Tile` cells. JSON frames,
//! tagged by `t`.
use serde::{Deserialize, Serialize};

/// The canvas is `GRID` x `GRID` tiles of `TILE` x `TILE` pixels.
pub const TILE: usize = 64;
pub const GRID: usize = 4;
pub const PIXELS: usize = TILE * TILE;
/// Most pixels one paint may set.
pub const MAX_PAINT: usize = 256;
pub const MAX_CID: usize = 64;

#[derive(Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ClientFrame {
    /// "I hold the tile at version `v`": answered with `ok` when that is
    /// current, else with a full snapshot.
    Sync { v: i64 },
    /// Set pixels: `[index, 0xRRGGBB]` pairs. `cid` makes resends safe.
    /// `prev` is the sender's previous paint still unacknowledged: this one
    /// applies only after it, so a resend can never land out of order.
    Paint {
        cid: String,
        #[serde(default)]
        prev: Option<String>,
        px: Vec<(u32, u32)>,
    },
}

#[derive(Serialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ServerFrame<'a> {
    /// `h` is [pixel_hash] of the tile's pixels, so a client at the same
    /// version can check it holds the same picture.
    Ok { v: i64, h: u32 },
    Snap { v: i64, px: &'a [u32] },
    /// A committed paint; `v` is its seq, the tile's new version.
    Px { v: i64, cid: &'a str, by: &'a str, px: &'a [(u32, u32)] },
    /// A resent cid that is already stored at `seq`.
    Ack { v: i64, cid: &'a str, seq: i64 },
    /// Not applied: `prev` is not stored yet. Resend the pending paints in order.
    Retry { cid: &'a str },
    /// A refused frame; `cid` names the refused paint, which will never apply.
    Error {
        #[serde(skip_serializing_if = "Option::is_none")]
        cid: Option<&'a str>,
        message: String,
    },
}

impl ServerFrame<'_> {
    pub fn encode(&self) -> String {
        serde_json::to_string(self).expect("frames serialize")
    }
}

/// One credit job: `by` painted `n` pixels in paint `tile`/`seq`. The pair
/// makes it idempotent at the leaderboard.
#[derive(Serialize, Deserialize, Clone)]
pub struct Credit {
    pub tile: String,
    pub seq: i64,
    pub by: String,
    pub n: i64,
}

/// FNV-1a over the pixel values, the same in `canvas-client.js`.
pub fn pixel_hash(px: &[u32]) -> u32 {
    px.iter().fold(0x811c_9dc5u32, |h, &p| (h ^ p).wrapping_mul(0x0100_0193))
}

/// `x-y` with both in 0..GRID.
pub fn parse_tile(name: &str) -> Option<(usize, usize)> {
    let (x, y) = name.split_once('-')?;
    let (x, y): (usize, usize) = (x.parse().ok()?, y.parse().ok()?);
    (x < GRID && y < GRID && name == format!("{x}-{y}")).then_some((x, y))
}

/// 1-32 of `A-Za-z0-9_-`.
pub fn valid_user(u: &str) -> bool {
    (1..=32).contains(&u.len()) && u.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tiles() {
        assert_eq!(parse_tile("0-0"), Some((0, 0)));
        assert_eq!(parse_tile("3-2"), Some((3, 2)));
        assert_eq!(parse_tile("4-0"), None);
        assert_eq!(parse_tile("01-2"), None);
        assert_eq!(parse_tile("1-2-3"), None);
        assert_eq!(parse_tile(""), None);
    }

    #[test]
    fn hash() {
        assert_eq!(pixel_hash(&[]), 0x811c_9dc5);
        assert_ne!(pixel_hash(&[1, 2]), pixel_hash(&[2, 1]));
    }

    #[test]
    fn users() {
        assert!(valid_user("bot_1"));
        assert!(!valid_user(""));
        assert!(!valid_user("a b"));
    }

    #[test]
    fn frames() {
        let f: ClientFrame = serde_json::from_str(r#"{"t":"paint","cid":"c","px":[[1,255]]}"#).unwrap();
        assert!(matches!(f, ClientFrame::Paint { ref px, prev: None, .. } if px == &[(1, 255)]));
        let s = ServerFrame::Px { v: 3, cid: "c", by: "u", px: &[(1, 2)] }.encode();
        assert_eq!(s, r#"{"t":"px","v":3,"cid":"c","by":"u","px":[[1,2]]}"#);
    }
}
