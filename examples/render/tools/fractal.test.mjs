// node examples/render/tools/fractal.test.mjs
// public/fractal.js renders the test image of src/fractal.rs's pinned_hash
// test to the same hash, so the JavaScript reference and the wasm tiles are
// the same maths. Also checks the fast FNV against the BigInt one, and that
// views.js keeps every view within the tile work cap.
import assert from "node:assert/strict";
import { renderTile, hexOf, fnv64, fnv64fast, tileCount } from "../public/fractal.js";
import { VIEWS, specOf, zoomInto, maxIterFor, MAX_TILE_WORK } from "../public/views.js";

const PINNED = "5e37fd0a183659d1"; // the same as PINNED in src/fractal.rs
const spec = { width: 64, height: 32, tile: 16, cx: hexOf(-0.75), cy: hexOf(0), scale: hexOf(3 / 64), max_iter: 200, samples: 2, palette: 0, cycle: 64 };
const parts = [];
for (let i = 0; i < tileCount(spec); i++) parts.push(...renderTile(spec, i).px);
const all = Uint8Array.from(parts);
assert.equal(fnv64(all), PINNED);
assert.equal(fnv64fast(all), PINNED);

const work = (s) => s.tile * s.tile * s.samples * s.samples * s.max_iter;
for (const v of VIEWS) {
  const s = specOf(v, "test");
  assert.ok(work(s) <= MAX_TILE_WORK, `${v.name}: ${work(s)}`);
  let z = s;
  for (let k = 0; k < 10; k++) z = zoomInto(z, 100, 200, 4, "test");
  assert.ok(work(z) <= MAX_TILE_WORK && z.max_iter === maxIterFor(z), `${v.name} zoomed: ${z.max_iter}`);
}
console.log("fractal.js: pinned hash and work cap ok");
