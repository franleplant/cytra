// The picture the demo's painters work toward: a 256x256 synthwave sunset,
// drawn from code so it is the same in Node and in the browser.
// target()[y * 256 + x] = 0xRRGGBB.

const W = 256, H = 256, HORIZON = 150;

const mix = (a, b, t) => {
  const c = (s) => [(s >> 16) & 255, (s >> 8) & 255, s & 255];
  const [x, y] = [c(a), c(b)];
  const k = Math.max(0, Math.min(1, t));
  return x.map((v, i) => Math.round(v + (y[i] - v) * k)).reduce((s, v) => (s << 8) | v, 0);
};

// Deterministic noise, so every run paints the same stars.
function rng(seed) {
  let s = seed >>> 0;
  return () => ((s = (s * 1664525 + 1013904223) >>> 0) / 2 ** 32);
}

// 5x7 letters for the title.
const FONT = {
  r: ["00000", "00000", "10110", "11001", "10000", "10000", "10000"],
  c: ["00000", "00000", "01110", "10000", "10000", "10001", "01110"],
  e: ["00000", "00000", "01110", "10001", "11111", "10000", "01110"],
  l: ["01100", "00100", "00100", "00100", "00100", "00100", "01110"],
};

export function target() {
  const px = new Uint32Array(W * H);
  const rand = rng(7);
  // Sky: deep violet at the top to hot pink at the horizon.
  for (let y = 0; y < HORIZON; y++) {
    const t = y / HORIZON;
    const c = t < 0.6 ? mix(0x0b0630, 0x4a1068, t / 0.6) : mix(0x4a1068, 0xff3d7f, (t - 0.6) / 0.4);
    for (let x = 0; x < W; x++) px[y * W + x] = c;
  }
  // Stars.
  for (let i = 0; i < 140; i++) {
    const x = Math.floor(rand() * W), y = Math.floor(rand() * HORIZON * 0.6);
    px[y * W + x] = mix(0xffffff, 0x9fd8ff, rand());
  }
  // Sun: yellow to magenta, with bands cut out toward its base.
  const cx = 128, cy = 112, r = 58;
  for (let y = cy - r; y < HORIZON; y++) {
    for (let x = cx - r; x <= cx + r; x++) {
      const d = Math.hypot(x - cx, y - cy);
      if (d > r) continue;
      const t = (y - (cy - r)) / (2 * r);
      const band = y > cy - 6 && (y - (cy - 6)) % 9 < Math.max(1, (y - cy + 6) / 7);
      if (band) continue;
      px[y * W + x] = d > r - 1.2 ? mix(0xffd319, 0xff2a6d, t) : mix(0xfff36b, 0xff2a9d, t);
    }
  }
  // Mountains: two ridges in front of the sun.
  const ridge = (base, amp, f, phase, col) => {
    for (let x = 0; x < W; x++) {
      const h = base - amp * (Math.abs(Math.sin(x * f + phase)) * 0.7 + Math.abs(Math.sin(x * f * 2.3 + phase * 1.7)) * 0.3);
      for (let y = Math.floor(h); y < HORIZON; y++) px[y * W + x] = mix(col, 0x12052a, (y - h) / 40);
    }
  };
  ridge(HORIZON, 34, 0.021, 1.2, 0x2a0d4f);
  ridge(HORIZON, 18, 0.037, 0.3, 0x1a0838);
  // Floor: dark, with a neon grid in perspective that fades into the haze.
  const depthRows = new Set();
  for (let z = 0.035; z < 1.2; z *= 1.42) depthRows.add(HORIZON + Math.round(z * (H - HORIZON)));
  for (let y = HORIZON + 1; y < H; y++) {
    const z = (y - HORIZON) / (H - HORIZON);
    const neon = mix(0x3df5ff, 0xff2bd6, z);
    for (let x = 0; x < W; x++) {
      const floor = mix(0x1d0838, 0x07020f, z);
      const u = (x - 128) / (z * 44 + 0.0001);
      const across = Math.abs(u - Math.round(u)) * z * 44 < 0.5 + z * 0.6;
      const lit = depthRows.has(y) || (across && z > 0.12);
      px[y * W + x] = lit ? mix(floor, neon, Math.min(1, (z - 0.03) * 2.2)) : floor;
    }
  }
  // Horizon glow.
  for (let x = 0; x < W; x++) {
    px[HORIZON * W + x] = 0xff8ae2;
    px[(HORIZON + 1) * W + x] = mix(px[(HORIZON + 1) * W + x], 0xff2bd6, 0.6);
  }
  // Title on the floor, with a drop shadow.
  const word = "cytra", scale = 5, gap = 1;
  const width = word.length * (5 + gap) * scale - gap * scale;
  const oy = 200;
  const plot = (sx, sy, col) => {
    let ox = Math.floor((W - width) / 2) + sx;
    for (const ch of word) {
      FONT[ch].forEach((row, ry) =>
        [...row].forEach((bit, rx) => {
          if (bit !== "1") return;
          for (let dy = 0; dy < scale; dy++)
            for (let dx = 0; dx < scale; dx++) {
              const x = ox + rx * scale + dx, y = oy + sy + ry * scale + dy;
              if (x < W && y < H) px[y * W + x] = col ?? mix(0xfff36b, 0xff2a9d, (ry * scale + dy) / (7 * scale));
            }
        }),
      );
      ox += (5 + gap) * scale;
    }
  };
  plot(3, 3, 0x05010c);
  plot(0, 0);
  return px;
}
