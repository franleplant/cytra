// A reference renderer for the demo's audit: renders tiles with
// public/fractal.js (JavaScript, not the wasm the nodes run) and returns
// their bytes and hash.
import { parentPort } from "node:worker_threads";
import { renderTile, fnv64fast } from "../public/fractal.js";

parentPort.on("message", ({ key, spec, i }) => {
  const { px } = renderTile(spec, i);
  parentPort.postMessage({ key, i, hash: fnv64fast(px), px }, [px.buffer]);
});
