//! The render itself: a Mandelbrot view, supersampled, in tiles. Pure
//! integer and IEEE-754 double arithmetic with no transcendental functions,
//! so a tile is the same bytes on every node and in `public/fractal.js`,
//! which the demo uses to render a reference.
//!
//! A view is a centre and a scale (complex units per pixel). They travel as
//! the hex of the f64 bits, so no decimal round trip can move them.
use cytra_sdk::prelude::*;
use serde::{Deserialize, Serialize};

/// Palettes: stops of 0xRRGGBB, cycled every `cycle` iterations.
pub const PALETTES: &[&[u32]] = &[
    // ember
    &[0x000764, 0x206bcb, 0xedffff, 0xffaa00, 0x9c2000, 0x000200],
    // lagoon
    &[0x02111b, 0x0b5563, 0x3fc1c9, 0xf5f3bb, 0xfa8d3a, 0x5c1a33],
    // orchid
    &[0x0d0221, 0x541388, 0xd90368, 0xffd400, 0xf1e9da, 0x2e294e],
];
/// Steps between two palette stops.
const STEP: u32 = 256;

pub const MAX_TILES: u32 = 400;
pub const MAX_TILE: u32 = 128;
pub const MAX_ITER: u32 = 100_000;
pub const MAX_SAMPLES: u32 = 4;
/// The most iterations a tile may take, if every sample ran to `max_iter`:
/// tile² x samples² x max_iter. About 3 s of wasm on an idle core, so a
/// tile stays far below the 30 s event deadline on a busy machine.
pub const MAX_TILE_WORK: u64 = 1_200_000_000;

/// What a job renders.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Spec {
    pub width: u32,
    pub height: u32,
    /// Tiles are `tile` x `tile` pixels.
    pub tile: u32,
    /// The centre and the scale (complex units per pixel), as 16 hex digits
    /// of the f64 bits.
    pub cx: String,
    pub cy: String,
    pub scale: String,
    pub max_iter: u32,
    /// Samples per pixel along each axis (`samples`² per pixel).
    pub samples: u32,
    pub palette: u32,
    /// Iterations per palette cycle.
    pub cycle: u32,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub by: String,
}

pub fn f64_of(hex: &str) -> Result<f64> {
    if hex.len() != 16 {
        return Err(err!("{hex:?} is not 16 hex digits"));
    }
    let v = f64::from_bits(u64::from_str_radix(hex, 16).map_err(|e| err!("{hex:?}: {e}"))?);
    if !v.is_finite() {
        return Err(err!("{hex:?} is not a finite number"));
    }
    Ok(v)
}

impl Spec {
    pub fn cols(&self) -> u32 {
        self.width / self.tile
    }
    pub fn tiles(&self) -> u32 {
        self.cols() * (self.height / self.tile)
    }
    /// The iterations tile could take at most (every sample inside).
    pub fn tile_work(&self) -> u64 {
        let (t, s) = (self.tile as u64, self.samples as u64);
        t * t * s * s * self.max_iter as u64
    }

    /// Tiles from the centre out, so the middle of the view lands first.
    pub fn centre_out(&self) -> Vec<u32> {
        let (c, r) = (self.cols() as i64, (self.height / self.tile) as i64);
        let mut order: Vec<u32> = (0..self.tiles()).collect();
        // Doubled coordinates keep the centre exact for even grids.
        order.sort_by_key(|&i| {
            let (dx, dy) = (2 * (i as i64 % c) + 1 - c, 2 * (i as i64 / c) + 1 - r);
            (dx * dx + dy * dy, i)
        });
        order
    }

    pub fn tile_bytes(&self) -> usize {
        (self.tile * self.tile * 3) as usize
    }

    pub fn validate(&self) -> Result<()> {
        if self.tile == 0 || self.tile > MAX_TILE || self.width % self.tile != 0 || self.height % self.tile != 0 {
            return Err(err!("width and height must be multiples of a tile of 1-{MAX_TILE} px"));
        }
        if self.tiles() == 0 || self.tiles() > MAX_TILES {
            return Err(err!("a job has 1-{MAX_TILES} tiles"));
        }
        if self.max_iter == 0 || self.max_iter > MAX_ITER {
            return Err(err!("max_iter must be 1-{MAX_ITER}"));
        }
        if self.samples == 0 || self.samples > MAX_SAMPLES {
            return Err(err!("samples must be 1-{MAX_SAMPLES}"));
        }
        if self.tile_work() > MAX_TILE_WORK {
            return Err(err!(
                "a tile could take {} iterations (tile² x samples² x max_iter), more than {MAX_TILE_WORK}: lower max_iter",
                self.tile_work()
            ));
        }
        if self.palette as usize >= PALETTES.len() || self.cycle == 0 || self.cycle > 100_000 {
            return Err(err!("unknown palette or bad cycle"));
        }
        if self.title.len() > 80 || self.by.len() > 32 {
            return Err(err!("title or by too long"));
        }
        f64_of(&self.cx)?;
        f64_of(&self.cy)?;
        if f64_of(&self.scale)? <= 0.0 {
            return Err(err!("scale must be positive"));
        }
        Ok(())
    }
}

/// Iterations until |z| > 2, or `max` for a point taken to be inside.
#[inline]
fn escape(x0: f64, y0: f64, max: u32) -> u32 {
    let (mut x, mut y, mut x2, mut y2) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
    let mut i = 0;
    while i < max && x2 + y2 <= 4.0 {
        y = 2.0 * x * y + y0;
        x = x2 - y2 + x0;
        x2 = x * x;
        y2 = y * y;
        i += 1;
    }
    i
}

/// The colour of an escape count: black inside, else the palette, cycled.
#[inline]
fn colour(n: u32, spec: &Spec, stops: &[u32]) -> u32 {
    if n >= spec.max_iter {
        return 0;
    }
    let span = stops.len() as u64 * STEP as u64;
    let t = (n as u64 * span / spec.cycle as u64) % span;
    let (k, f) = ((t / STEP as u64) as usize, (t % STEP as u64) as u32);
    let (a, b) = (stops[k], stops[(k + 1) % stops.len()]);
    let mix = |shift: u32| ((((a >> shift) & 255) * (STEP - f) + ((b >> shift) & 255) * f) / STEP) & 255;
    mix(16) << 16 | mix(8) << 8 | mix(0)
}

/// Render tile `index` (row-major) as RGB bytes. Also returns the
/// iterations it took, for throughput figures.
#[cfg(test)]
pub fn render_tile(spec: &Spec, index: u32) -> Result<(Vec<u8>, u64)> {
    render_tile_bands(spec, index, spec.tile, |_| Ok(()))
}

/// Render tile `index` in bands of `band` rows, calling `after` with the
/// rows done after each band but the last (the consumer reports progress
/// there). The bytes do not depend on the banding.
pub fn render_tile_bands(spec: &Spec, index: u32, band: u32, mut after: impl FnMut(u32) -> Result<()>) -> Result<(Vec<u8>, u64)> {
    if index >= spec.tiles() {
        return Err(err!("tile {index} out of range"));
    }
    let (cx, cy, scale) = (f64_of(&spec.cx)?, f64_of(&spec.cy)?, f64_of(&spec.scale)?);
    let stops = PALETTES[spec.palette as usize];
    let (tx, ty) = (index % spec.cols(), index / spec.cols());
    let s = spec.samples as f64;
    let n = spec.samples * spec.samples;
    let half_w = spec.width as f64 / 2.0;
    let half_h = spec.height as f64 / 2.0;
    let mut out = Vec::with_capacity(spec.tile_bytes());
    let mut iters = 0u64;
    for py in 0..spec.tile {
        if py > 0 && py % band.max(1) == 0 {
            after(py)?;
        }
        let gy = (ty * spec.tile + py) as f64;
        for px in 0..spec.tile {
            let gx = (tx * spec.tile + px) as f64;
            let (mut r, mut g, mut b) = (0u32, 0u32, 0u32);
            for sy in 0..spec.samples {
                let y0 = cy - (gy - half_h + (sy as f64 + 0.5) / s) * scale;
                for sx in 0..spec.samples {
                    let x0 = cx + (gx - half_w + (sx as f64 + 0.5) / s) * scale;
                    let k = escape(x0, y0, spec.max_iter);
                    iters += k as u64;
                    let c = colour(k, spec, stops);
                    r += c >> 16;
                    g += (c >> 8) & 255;
                    b += c & 255;
                }
            }
            out.extend_from_slice(&[(r / n) as u8, (g / n) as u8, (b / n) as u8]);
        }
    }
    Ok((out, iters))
}

/// FNV-1a 64 over bytes, the same in `public/fractal.js`.
pub fn fnv64(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &b| (h ^ b as u64).wrapping_mul(0x0100_0000_01b3))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(v: f64) -> String {
        format!("{:016x}", v.to_bits())
    }

    pub fn spec() -> Spec {
        Spec {
            width: 64,
            height: 32,
            tile: 16,
            cx: hex(-0.75),
            cy: hex(0.0),
            scale: hex(3.0 / 64.0),
            max_iter: 200,
            samples: 2,
            palette: 0,
            cycle: 64,
            title: "t".into(),
            by: "u".into(),
        }
    }

    #[test]
    fn validates() {
        assert!(spec().validate().is_ok());
        assert!(Spec { tile: 0, ..spec() }.validate().is_err());
        assert!(Spec { width: 60, ..spec() }.validate().is_err());
        assert!(Spec { scale: hex(-1.0), ..spec() }.validate().is_err());
        assert!(Spec { cx: "zz".into(), ..spec() }.validate().is_err());
        assert!(Spec { cx: hex(f64::NAN), ..spec() }.validate().is_err());
        assert!(Spec { samples: 9, ..spec() }.validate().is_err());
        // 128 px tiles at 9 samples a pixel allow up to 8,138 iterations.
        let big = Spec { width: 1024, height: 1024, tile: 128, samples: 3, ..spec() };
        assert!(Spec { max_iter: 8_000, ..big.clone() }.validate().is_ok());
        assert!(Spec { max_iter: 40_000, ..big.clone() }.validate().is_err());
        assert_eq!(&big.centre_out()[..4], &[27, 28, 35, 36]);
        assert_eq!(spec().tiles(), 8);
    }

    #[test]
    fn tiles_are_deterministic_and_distinct() {
        let s = spec();
        let (a, ia) = render_tile(&s, 5).unwrap();
        let (b, ib) = render_tile(&s, 5).unwrap();
        assert_eq!((a.len(), &a, ia), (16 * 16 * 3, &b, ib));
        assert_ne!(render_tile(&s, 4).unwrap().0, a);
        assert!(render_tile(&s, 8).is_err());
        let mut seen = Vec::new();
        let banded = render_tile_bands(&s, 5, 4, |rows| Ok(seen.push(rows))).unwrap();
        assert_eq!(banded.0, a);
        assert_eq!(seen, vec![4, 8, 12]);
    }

    #[test]
    fn colours() {
        let s = spec();
        let stops = PALETTES[0];
        assert_eq!(colour(200, &s, stops), 0);
        assert_eq!(colour(0, &s, stops), stops[0]);
        // A full cycle comes back to the first stop.
        assert_eq!(colour(64, &s, stops), stops[0]);
    }

    /// Pinned, so a change to the maths shows up here before the demo's
    /// reference check (public/fractal.js pins the same value).
    #[test]
    fn pinned_hash() {
        let s = spec();
        let all: Vec<u8> = (0..s.tiles()).flat_map(|i| render_tile(&s, i).unwrap().0).collect();
        assert_eq!(format!("{:016x}", fnv64(&all)), PINNED);
    }
    const PINNED: &str = "5e37fd0a183659d1";
}
