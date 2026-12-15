// Orbit Hall's shape, shared by the page, the dashboard and the bots: where
// each seat sits, and how a seat map is drawn. Coordinates are in a unit
// square (0..1 on both axes); callers scale to their canvas.
//
// The stage is at the top. The floor is two blocks in front of it, and two
// bowls wrap around it in arcs: ring 1 (101-105) and ring 2 (201-205), left
// to right.

import { FREE, HELD, SOLD } from "./seatmap-client.js";

const C = { x: 0.5, y: 0.395 };              // centre of the bowls
const ARC = [205, -25];                      // degrees, left to right (y points down)
const GAP = 3;                               // degrees between sections
const RING = { 1: [0.268, 0.025], 2: [0.39, 0.026] }; // first row radius, row step
const FLOOR = { top: 0.335, step: 0.024, aisle: 0.03 };
export const STAGE = { x: 0.5, y: 0.2, w: 0.34, h: 0.075 };

const rad = (d) => (d * Math.PI) / 180;

/**
 * Seat positions and section shapes for a venue from GET /api/venue.
 * Returns { sections: [{ id, name, ring, price, seats: [{x, y, row, col}],
 * label: {x, y}, a0, a1, r0, r1, box }], seatR, total }.
 */
export function layout(venue) {
  const out = [];
  const byRing = { 0: [], 1: [], 2: [] };
  for (const s of venue.sections) byRing[s.ring].push(s);
  // The floor: blocks side by side, centred under the stage.
  const floor = byRing[0];
  floor.forEach((s, i) => {
    const w = (s.per_row - 1) * FLOOR.step;
    const total = floor.length * w + (floor.length - 1) * (FLOOR.aisle + FLOOR.step);
    const x0 = C.x - total / 2 + i * (w + FLOOR.aisle + FLOOR.step);
    const seats = [];
    for (let r = 0; r < s.rows; r++)
      for (let c = 0; c < s.per_row; c++) seats.push({ x: x0 + c * FLOOR.step, y: FLOOR.top + r * FLOOR.step, row: r, col: c });
    const pad = FLOOR.step * 0.75;
    out.push({
      ...s, seats,
      box: { x: x0 - pad, y: FLOOR.top - pad, w: w + 2 * pad, h: (s.rows - 1) * FLOOR.step + 2 * pad },
      label: { x: x0 + w / 2, y: FLOOR.top + (s.rows - 1) * FLOOR.step + FLOOR.step * 1.6 },
    });
  });
  // The bowls: each ring's sections share the arc, left to right.
  for (const ring of [1, 2]) {
    const list = byRing[ring];
    const span = (ARC[0] - ARC[1] - GAP * (list.length - 1)) / list.length;
    const [r0, dr] = RING[ring];
    list.forEach((s, i) => {
      const a0 = ARC[0] - i * (span + GAP);   // left edge
      const a1 = a0 - span;                    // right edge
      const seats = [];
      for (let r = 0; r < s.rows; r++) {
        const radius = r0 + r * dr;
        for (let c = 0; c < s.per_row; c++) {
          const a = rad(a0 - ((c + 0.5) / s.per_row) * span);
          seats.push({ x: C.x + radius * Math.cos(a), y: C.y + radius * Math.sin(a), row: r, col: c });
        }
      }
      const mid = rad((a0 + a1) / 2);
      const rl = ring === 1 ? r0 - dr * 1.05 : r0 + (s.rows - 1) * dr + dr * 1.1;
      out.push({
        ...s, seats, a0, a1, r0: r0 - dr * 0.6, r1: r0 + (s.rows - 1) * dr + dr * 0.6,
        label: { x: C.x + rl * Math.cos(mid), y: C.y + rl * Math.sin(mid) },
      });
    });
  }
  // Back in venue order.
  const order = venue.sections.map((s) => s.id);
  out.sort((a, b) => order.indexOf(a.id) - order.indexOf(b.id));
  return { sections: out, seatR: 0.0068, total: out.reduce((n, s) => n + s.seats.length, 0) };
}

/** Trace a section's outline (an annular sector, or the floor box). */
export function sectionPath(ctx, s, k) {
  ctx.beginPath();
  if (s.box) {
    const r = 0.008 * k;
    ctx.roundRect(s.box.x * k, s.box.y * k, s.box.w * k, s.box.h * k, r);
    return;
  }
  ctx.arc(C.x * k, C.y * k, s.r1 * k, rad(s.a0), rad(s.a1), true);
  ctx.arc(C.x * k, C.y * k, s.r0 * k, rad(s.a1), rad(s.a0), false);
  ctx.closePath();
}

/** A stable colour per buyer, kept to greens, blues and violets: amber means held, red released. */
export function buyerColor(buyer) {
  let h = 0x811c9dc5;
  for (let i = 0; i < buyer.length; i++) h = Math.imul(h ^ buyer.charCodeAt(i), 0x01000193) >>> 0;
  const hue = 150 + (h % 150);
  return `hsl(${hue} 72% ${58 + ((h >> 8) % 12)}%)`;
}

export const COLORS = { free: "#2a3352", freeRing: "#3a4670", held: "#ffb020", released: "#ff4d6d", you: "#ffffff", stage: "#ff2bd6" };

/** The stage: a glowing block with its name. */
export function drawStage(ctx, k, title = "STAGE") {
  const { x, y, w, h } = STAGE;
  const g = ctx.createLinearGradient((x - w / 2) * k, 0, (x + w / 2) * k, 0);
  g.addColorStop(0, "#6c3cff");
  g.addColorStop(1, "#ff2bd6");
  ctx.save();
  ctx.shadowColor = "rgba(255,43,214,.55)";
  ctx.shadowBlur = 40 * (k / 960);
  ctx.fillStyle = g;
  ctx.beginPath();
  ctx.roundRect((x - w / 2) * k, (y - h / 2) * k, w * k, h * k, [4 * (k / 960), 4 * (k / 960), 60 * (k / 960), 60 * (k / 960)]);
  ctx.fill();
  ctx.restore();
  ctx.fillStyle = "rgba(255,255,255,.92)";
  ctx.font = `800 ${Math.round(k * 0.024)}px ui-sans-serif, system-ui, sans-serif`;
  ctx.textAlign = "center";
  ctx.textBaseline = "middle";
  ctx.fillText(title, x * k, y * k);
  ctx.textAlign = "left";
  ctx.textBaseline = "alphabetic";
}

/** One seat: free seats are dim rings, held amber, sold the buyer's colour. */
export function drawSeat(ctx, p, k, r, st, by, opts = {}) {
  ctx.beginPath();
  ctx.arc(p.x * k, p.y * k, r * k, 0, Math.PI * 2);
  if (st === FREE) {
    ctx.fillStyle = COLORS.free;
    ctx.fill();
  } else if (st === HELD) {
    ctx.fillStyle = opts.mine ? COLORS.you : COLORS.held;
    ctx.globalAlpha = opts.pulse ?? 1;
    ctx.fill();
    ctx.globalAlpha = 1;
  } else if (st === SOLD) {
    ctx.fillStyle = opts.mine ? COLORS.you : opts.color ?? buyerColor(by ?? "");
    ctx.fill();
  }
  if (opts.mine) {
    ctx.lineWidth = Math.max(1.5, r * k * 0.45);
    ctx.strokeStyle = st === HELD ? COLORS.held : "#ff2bd6";
    ctx.stroke();
  }
}

/** The seat nearest to (x, y) in unit coordinates, within reach, or null. */
export function seatAt(geo, x, y) {
  let best = null, bestD = (geo.seatR * 2.2) ** 2;
  geo.sections.forEach((s, si) => s.seats.forEach((p, i) => {
    const d = (p.x - x) ** 2 + (p.y - y) ** 2;
    if (d < bestD) { bestD = d; best = { section: si, seat: i }; }
  }));
  return best;
}

export { FREE, HELD, SOLD };
