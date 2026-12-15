// The render maths of src/fractal.rs, operation for operation, so a tile
// rendered here is byte-for-byte the tile a node renders in wasm. The demo
// renders its reference with it; the page uses it for view arithmetic.
//
// Doubles travel as the 16 hex digits of their bits (hexOf / f64Of), so no
// decimal round trip can move a view.

export const PALETTES = [
  [0x000764, 0x206bcb, 0xedffff, 0xffaa00, 0x9c2000, 0x000200], // ember
  [0x02111b, 0x0b5563, 0x3fc1c9, 0xf5f3bb, 0xfa8d3a, 0x5c1a33], // lagoon
  [0x0d0221, 0x541388, 0xd90368, 0xffd400, 0xf1e9da, 0x2e294e], // orchid
];
export const PALETTE_NAMES = ["ember", "lagoon", "orchid"];
const STEP = 256;

const buf = new DataView(new ArrayBuffer(8));
export function hexOf(v) {
  buf.setFloat64(0, v);
  return buf.getBigUint64(0).toString(16).padStart(16, "0");
}
export function f64Of(hex) {
  buf.setBigUint64(0, BigInt("0x" + hex));
  return buf.getFloat64(0);
}

export const cols = (spec) => spec.width / spec.tile;
export const tileCount = (spec) => cols(spec) * (spec.height / spec.tile);

function colour(n, maxIter, cycle, stops) {
  if (n >= maxIter) return 0;
  // Integers below 2^53: exact in doubles, as u64 arithmetic is in Rust.
  const span = stops.length * STEP;
  const t = Math.floor((n * span) / cycle) % span;
  const k = Math.floor(t / STEP), f = t % STEP;
  const a = stops[k], b = stops[(k + 1) % stops.length];
  const mix = (shift) => Math.floor((((a >> shift) & 255) * (STEP - f) + ((b >> shift) & 255) * f) / STEP) & 255;
  return (mix(16) << 16) | (mix(8) << 8) | mix(0);
}

// Tile `index` as RGB bytes (a Uint8Array), and the iterations it took.
export function renderTile(spec, index) {
  const cx = f64Of(spec.cx), cy = f64Of(spec.cy), scale = f64Of(spec.scale);
  const stops = PALETTES[spec.palette];
  const c = cols(spec), T = spec.tile, S = spec.samples, max = spec.max_iter, cycle = spec.cycle;
  const tx = index % c, ty = Math.floor(index / c);
  const s = S, n = S * S;
  const halfW = spec.width / 2, halfH = spec.height / 2;
  const out = new Uint8Array(T * T * 3);
  let iters = 0, o = 0;
  for (let py = 0; py < T; py++) {
    const gy = ty * T + py;
    for (let px = 0; px < T; px++) {
      const gx = tx * T + px;
      let r = 0, g = 0, b = 0;
      for (let sy = 0; sy < S; sy++) {
        const y0 = cy - (gy - halfH + (sy + 0.5) / s) * scale;
        for (let sx = 0; sx < S; sx++) {
          const x0 = cx + (gx - halfW + (sx + 0.5) / s) * scale;
          let x = 0, y = 0, x2 = 0, y2 = 0, i = 0;
          while (i < max && x2 + y2 <= 4) {
            y = 2 * x * y + y0;
            x = x2 - y2 + x0;
            x2 = x * x;
            y2 = y * y;
            i++;
          }
          iters += i;
          const col = colour(i, max, cycle, stops);
          r += col >> 16; g += (col >> 8) & 255; b += col & 255;
        }
      }
      out[o++] = Math.floor(r / n); out[o++] = Math.floor(g / n); out[o++] = Math.floor(b / n);
    }
  }
  return { px: out, iters };
}

// FNV-1a 64 as 16 hex digits, the same as fnv64 in src/fractal.rs.
export function fnv64(bytes) {
  let h = 0xcbf29ce484222325n;
  const P = 0x100000001b3n, M = (1n << 64n) - 1n;
  for (const b of bytes) h = ((h ^ BigInt(b)) * P) & M;
  return h.toString(16).padStart(16, "0");
}

// A faster FNV-1a 64 over large buffers: 32-bit halves, no BigInt.
export function fnv64fast(bytes) {
  let hi = 0xcbf29ce4, lo = 0x84222325;
  for (let i = 0; i < bytes.length; i++) {
    lo ^= bytes[i];
    // (hi:lo) * 0x100000001b3 mod 2^64 = (hi:lo) * 0x1b3 + (lo << 40)
    const l0 = lo & 0xffff, l1 = lo >>> 16;
    const a0 = l0 * 0x1b3, a1 = l1 * 0x1b3 + (a0 >>> 16);
    const newLo = ((a1 & 0xffff) << 16) | (a0 & 0xffff);
    const carry = Math.floor(a1 / 0x10000);
    hi = (Math.imul(hi, 0x1b3) + carry + (lo << 8)) >>> 0;
    lo = newLo >>> 0;
  }
  return hi.toString(16).padStart(8, "0") + lo.toString(16).padStart(8, "0");
}
