// The canvas page: 16 tile connections, drawn into one 256x256 bitmap, and
// painting with the mouse. Each tile has at most one paint in flight; pixels
// drawn meanwhile wait in a buffer and go out merged as the next paint, so a
// stroke during an outage is one paint per tile, not hundreds.
import { TileClient, TILE, GRID, SIZE, allTiles } from "/canvas-client.js";

const COLORS = [0x000000, 0xffffff, 0xff2bd6, 0x3df5ff, 0x7dff4d, 0xffe53d, 0xff7a1a, 0xff4d6d,
  0x6c3cff, 0x1d0838, 0x2fe0a0, 0x3f8cff];
const params = new URLSearchParams(location.search);
const user = /^[A-Za-z0-9_-]{1,32}$/.test(params.get("user") ?? "") ? params.get("user") : `guest${Math.floor(Math.random() * 1000)}`;
const $ = (id) => document.getElementById(id);
$("who").textContent = `as ${user}`;

const pic = $("pic").getContext("2d");
const img = pic.createImageData(SIZE, SIZE);
let dirty = false;
const tiles = Object.fromEntries(allTiles().map((t) => [t, new TileClient({ bases: [location.origin], tile: t, user })]));
for (const c of Object.values(tiles)) {
  c.addEventListener("change", () => {
    for (let y = 0; y < TILE; y++)
      for (let x = 0; x < TILE; x++) {
        const p = c.px[y * TILE + x], o = ((c.y * TILE + y) * SIZE + c.x * TILE + x) * 4;
        img.data[o] = p >> 16; img.data[o + 1] = (p >> 8) & 255; img.data[o + 2] = p & 255; img.data[o + 3] = 255;
      }
    dirty = true;
  });
  c.addEventListener("status", status);
  c.connect();
}
window.canvas = { tiles, user }; // for automation and checks

function status() {
  const open = Object.values(tiles).filter((c) => c.open && c.synced).length;
  const missing = GRID * GRID - open;
  $("status").textContent = missing ? `${missing} tile${missing > 1 ? "s" : ""} reconnecting…` : "live";
  $("status").className = `status ${missing ? "wait" : "live"}`;
}

let color = COLORS[2], size = 3;
const swatch = (c) => `#${c.toString(16).padStart(6, "0")}`;
$("palette").innerHTML = COLORS.map((c, i) => `<button data-i="${i}" style="background:${swatch(c)}" aria-label="colour ${swatch(c)}" aria-pressed="${c === color}"></button>`).join("");
$("palette").onclick = (e) => {
  const i = e.target.dataset?.i;
  if (i === undefined) return;
  color = COLORS[i];
  for (const b of $("palette").children) b.setAttribute("aria-pressed", b === e.target);
};
$("sizes").innerHTML = [1, 3, 6].map((s) => `<button data-s="${s}" aria-pressed="${s === size}">${s}</button>`).join("");
$("sizes").onclick = (e) => {
  const s = Number(e.target.dataset?.s);
  if (!s) return;
  size = s;
  for (const b of $("sizes").children) b.setAttribute("aria-pressed", b === e.target);
};

// Pixels under the brush not sent yet, by tile. A later dab over the same
// pixel replaces the earlier colour, which is what the user sees anyway.
const stroke = new Map(); // tile -> Map(index, colour)
function dab(px, py) {
  const r = (size - 1) / 2;
  for (let y = Math.round(py - r); y <= Math.round(py + r); y++)
    for (let x = Math.round(px - r); x <= Math.round(px + r); x++) {
      if (x < 0 || y < 0 || x >= SIZE || y >= SIZE) continue;
      if (size > 2 && Math.hypot(x - px, y - py) > r + 0.5) continue;
      const t = `${Math.floor(x / TILE)}-${Math.floor(y / TILE)}`;
      if (!stroke.has(t)) stroke.set(t, new Map());
      stroke.get(t).set((y % TILE) * TILE + (x % TILE), color);
    }
}
function flush() {
  for (const [t, px] of stroke) {
    if (tiles[t].pending.size) continue; // wait for the paint in flight
    const list = [...px].slice(0, 256);
    for (const [i] of list) px.delete(i);
    if (!px.size) stroke.delete(t);
    tiles[t].paint(list);
  }
}

const cur = $("cursor");
let last = null;
const at = (e) => {
  const r = cur.getBoundingClientRect();
  return [((e.clientX - r.left) / r.width) * SIZE, ((e.clientY - r.top) / r.height) * SIZE];
};
cur.addEventListener("pointerdown", (e) => {
  cur.setPointerCapture(e.pointerId);
  last = at(e);
  dab(...last);
});
cur.addEventListener("pointermove", (e) => {
  if (!last) return;
  const p = at(e), steps = Math.ceil(Math.hypot(p[0] - last[0], p[1] - last[1]));
  for (let s = 1; s <= steps; s++) dab(last[0] + ((p[0] - last[0]) * s) / steps, last[1] + ((p[1] - last[1]) * s) / steps);
  last = p;
});
const up = () => { last = null; };
cur.addEventListener("pointerup", up);
cur.addEventListener("pointercancel", up);

// Pixels not stored yet, drawn as a ghost over the picture: half
// transparent inside a dashed box, until the tile acknowledges them.
const ghost = cur.getContext("2d");
function drawGhost() {
  const k = cur.width / SIZE;
  ghost.clearRect(0, 0, cur.width, cur.height);
  for (const c of Object.values(tiles)) {
    const sets = [...[...c.pending.values()].map((p) => p.px), [...(stroke.get(c.tile) ?? [])]];
    let x0 = Infinity, y0 = Infinity, x1 = -1, y1 = -1;
    for (const px of sets)
      for (const [i, col] of px) {
        const x = c.x * TILE + (i % TILE), y = c.y * TILE + Math.floor(i / TILE);
        ghost.fillStyle = `#${col.toString(16).padStart(6, "0")}88`;
        ghost.fillRect(x * k, y * k, k, k);
        x0 = Math.min(x0, x); y0 = Math.min(y0, y); x1 = Math.max(x1, x); y1 = Math.max(y1, y);
      }
    if (x1 >= 0) {
      ghost.setLineDash([6, 4]); ghost.strokeStyle = "#f5b83d"; ghost.lineWidth = 2;
      ghost.strokeRect(x0 * k - 3, y0 * k - 3, (x1 - x0 + 1) * k + 6, (y1 - y0 + 1) * k + 6);
    }
  }
}

(function loop() {
  if (stroke.size) flush();
  if (dirty) { pic.putImageData(img, 0, 0); dirty = false; }
  drawGhost();
  const n = Object.values(tiles).reduce((s, c) => s + c.pending.size, 0);
  const waiting = [...stroke.values()].reduce((s, m) => s + m.size, 0);
  $("pending").textContent = n || waiting ? `${n} paint${n === 1 ? "" : "s"} in flight${waiting ? ` · ${waiting} px queued` : ""}` : "";
  requestAnimationFrame(loop);
})();
