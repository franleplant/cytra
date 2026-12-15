#!/usr/bin/env node
// The canvas demo: local S3, three rcell nodes behind a front door, and bots
// painting a 256x256 canvas made of 16 tile cells. Painters work toward a
// target picture; vandals splash paint over it; you kill nodes. (16 tiles,
// not more: a browser opens WebSocket handshakes one at a time per host.) At the end,
// `verify` proves the picture, the logs, every view and the leaderboard agree.
//
//   cargo build -p rcell --release
//   (cd examples/canvas && cargo build --release --target wasm32-wasip2)
//   node examples/canvas/tools/demo.mjs [--port 9300] [--door 8100]
//
// Dashboard: http://127.0.0.1:9300. The app itself, through the front door:
// http://127.0.0.1:8100/?user=you. Control over HTTP:
//   POST /paint?on=1|0     painters work toward the target, or stop
//   POST /vandals?on=1|0   vandals splash random paint, or stop
//   POST /kill?node=b      kill -9 a node;  POST /start?node=b  start it again
//   POST /verify           stop the vandals, let the painters finish, check
//   GET  /state            everything the dashboard shows, as JSON
import { spawn, execFile } from "node:child_process";
import { createServer, request as httpRequest } from "node:http";
import { connect as tcpConnect } from "node:net";
import { mkdirSync, readFileSync, openSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { TileClient, TILE, GRID, SIZE, allTiles } from "../public/canvas-client.js";
import { target } from "../public/target.js";

const here = dirname(fileURLToPath(import.meta.url));
const ROOT = resolve(here, "../../..");
const RCELL = join(ROOT, "target/release/rcell");
const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith("--") ? [...acc, [a.slice(2), all[i + 1]]] : acc), []),
);
const PORT = Number(args.port ?? 9300);
const DOOR_PORT = Number(args.door ?? 8100);
const S3_PORT = Number(args.s3 ?? 9100);
const PAINT_MS = Number(args["paint-ms"] ?? 60);   // pause between a painter's paints, per tile
const INFLIGHT = Number(args.inflight ?? 6);       // a painter's unconfirmed paints per tile
const VANDALS = Number(args.vandals ?? 4);
const SPLASH_MS = Number(args["splash-ms"] ?? 350);
const STATE = join(ROOT, `.rcell/canvas-demo-${Date.now().toString(36)}`);
const NODES = [
  { id: "a", port: 8101 },
  { id: "b", port: 8111 },
  { id: "c", port: 8121 },
];
const env = {
  ...process.env,
  RCELL_BUCKET: "s3://canvas",
  RCELL_ENDPOINT: `http://127.0.0.1:${S3_PORT}`,
  RCELL_REGION: "us-east-1",
  AWS_ACCESS_KEY_ID: "rcell",
  AWS_SECRET_ACCESS_KEY: "rcell-local-secret",
  RCELL_TTL_MS: "3000",
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const children = new Set();
const TARGET = target();

function run(name, argv) {
  const log = openSync(join(STATE, `${name}.log`), "a");
  const p = spawn(RCELL, argv, { env, stdio: ["ignore", log, log] });
  children.add(p);
  p.on("exit", () => children.delete(p));
  return p;
}

function rcell(argv) {
  return new Promise((ok, fail) =>
    execFile(RCELL, argv, { env, cwd: ROOT, maxBuffer: 1 << 22 }, (e, out, err) => (e ? fail(new Error(err || e.message)) : ok(out))),
  );
}

async function waitHttp(url, ms = 20_000) {
  const until = Date.now() + ms;
  while (Date.now() < until) {
    try {
      if ((await fetch(url, { signal: AbortSignal.timeout(500) })).ok) return;
    } catch {}
    await sleep(100);
  }
  throw new Error(`timeout waiting for ${url}`);
}

for (const sig of ["SIGINT", "SIGTERM", "exit"]) {
  process.on(sig, () => {
    for (const c of children) c.kill("SIGKILL");
    if (sig !== "exit") process.exit(0);
  });
}

// ----- the fleet ------------------------------------------------------------

mkdirSync(STATE, { recursive: true });
console.log(`state in ${STATE}`);
run("s3", ["s3", "--data", join(STATE, "s3"), "--listen", `127.0.0.1:${S3_PORT}`, "--create-bucket", "canvas"]);
await sleep(500);
await rcell(["deploy", "examples/canvas", "--no-build"]);

function startNode(n) {
  n.proc = run(n.id, [
    "node", "--node-id", n.id, "--data-dir", join(STATE, n.id),
    "--listen", `127.0.0.1:${n.port}`, "--internal-listen", `127.0.0.1:${n.port + 1}`,
  ]);
  n.url = `http://127.0.0.1:${n.port}`;
}
for (const n of NODES) startNode(n);
await Promise.all(NODES.map((n) => waitHttp(`http://127.0.0.1:${n.port + 1}/healthz`)));
console.log(`fleet up: ${NODES.map((n) => `${n.id}=${n.url}`).join(" ")}`);

// ----- state the dashboard shows --------------------------------------------

const TILES = allTiles();
const state = {
  started: Date.now(),
  door: `http://127.0.0.1:${DOOR_PORT}`,
  nodes: Object.fromEntries(NODES.map((n) => [n.id, { up: true, url: n.url }])),
  tiles: Object.fromEntries(TILES.map((t) => [t, { owner: null, epoch: 0 }])),
  events: [],
  rate: [],       // paints confirmed per second
  stats: { paints: 0, pixels: 0, pending: 0, reconnects: 0, gaps: 0, violations: 0, p50: 0, p99: 0, off: SIZE * SIZE },
  painting: false,
  vandals: false,
  board: null,
  verify: null,
};
const event = (text, kind = "info") => {
  state.events.push({ at: Date.now(), text, kind });
  if (state.events.length > 60) state.events.shift();
  console.log(text);
};

async function pollCells() {
  for (;;) {
    try {
      const out = await rcell(["cells", "Tile"]);
      const moved = [];
      for (const line of out.trim().split("\n")) {
        const [scope, owner] = line.split("\t");
        const tile = scope?.split(/[:/]/).pop();
        const t = state.tiles[tile];
        if (!t) continue;
        const m = owner?.match(/^(\S+) \(epoch (\d+)\)/);
        const node = m && m[1] !== "released" ? m[1] : null;
        if (t.owner && node && node !== t.owner) moved.push(`${tile}`);
        if (node && node !== t.owner) t.movedAt = Date.now();
        t.owner = node ?? t.owner;
        t.epoch = m ? Number(m[2]) : 0;
      }
      if (moved.length) event(`${moved.length} tile${moved.length > 1 ? "s" : ""} moved to a live node (new epoch)`, "move");
    } catch {}
    await sleep(500);
  }
}

async function pollHealth() {
  for (;;) {
    await Promise.all(NODES.map(async (n) => {
      let up = false;
      try {
        up = (await fetch(`http://127.0.0.1:${n.port + 1}/healthz`, { signal: AbortSignal.timeout(400) })).ok;
      } catch {}
      state.nodes[n.id].up = up;
    }));
    await sleep(400);
  }
}

async function pollBoard() {
  for (;;) {
    try {
      state.board = await (await fetch(`${state.door}/api/board`, { signal: AbortSignal.timeout(2000) })).json();
    } catch {}
    await sleep(1000);
  }
}

// ----- front door -----------------------------------------------------------

// A load balancer: each request and WebSocket goes to a live node.
let turn = 0;
function liveNodes() {
  const up = NODES.filter((n) => state.nodes[n.id].up);
  const order = up.length ? up : NODES;
  turn++;
  return order.map((_, i) => order[(turn + i) % order.length]);
}

function proxyHttp(req, res, tries = liveNodes()) {
  const n = tries[0];
  if (!n) return res.writeHead(502).end("no live node");
  const up = httpRequest({ host: "127.0.0.1", port: n.port, method: req.method, path: req.url, headers: req.headers }, (r) => {
    res.writeHead(r.statusCode, r.headers);
    r.pipe(res);
  });
  up.on("error", () => (req.method === "GET" || req.method === "HEAD" ? proxyHttp(req, res, tries.slice(1)) : res.writeHead(502).end()));
  req.pipe(up);
}

function proxyUpgrade(req, socket, head, tries = liveNodes()) {
  const n = tries[0];
  if (!n) return socket.destroy();
  const up = tcpConnect(n.port, "127.0.0.1");
  up.once("error", () => proxyUpgrade(req, socket, head, tries.slice(1)));
  up.once("connect", () => {
    up.removeAllListeners("error");
    const lines = [`${req.method} ${req.url} HTTP/1.1`];
    for (let i = 0; i < req.rawHeaders.length; i += 2) lines.push(`${req.rawHeaders[i]}: ${req.rawHeaders[i + 1]}`);
    up.write(lines.join("\r\n") + "\r\n\r\n");
    if (head?.length) up.write(head);
    up.pipe(socket).pipe(up);
    const close = () => { up.destroy(); socket.destroy(); };
    up.on("error", close).on("close", close);
    socket.on("error", close).on("close", close);
  });
}

const door = createServer(proxyHttp);
door.on("upgrade", proxyUpgrade);
door.listen(DOOR_PORT, "127.0.0.1", () => console.log(`front door on ${state.door}`));

// ----- bots -----------------------------------------------------------------

const clients = [];   // every TileClient the demo runs
const latencies = [];
let confirmedThisSecond = 0;
const nodeUrls = NODES.map((n) => n.url);

function client(tile, user, spread) {
  const c = new TileClient({ bases: nodeUrls, tile, user });
  c.baseIndex = spread; // spread connections over the nodes
  c.sent = new Set();
  c.confirmed = new Set();
  c.rejected = new Set();
  c.addEventListener("rejected", (e) => c.rejected.add(e.detail.cid));
  c.addEventListener("confirmed", (e) => {
    c.confirmed.add(e.detail.cid);
    latencies.push({ at: Date.now(), ms: e.detail.ms });
    confirmedThisSecond++;
  });
  c.addEventListener("violation", (e) => event(`violation on ${tile}: ${user} ${JSON.stringify(e.detail)}`, "bad"));
  c.addEventListener("error", (e) => {
    c.lastError = e.detail;
    event(`${tile}: ${user} got an error: ${e.detail}`, "bad");
  });
  c.addEventListener("gap", () => event(`${tile}: ${user} missed a live frame, synced to fill it`, "gap"));
  c.connect();
  clients.push(c);
  return c;
}

function targetOf(c) {
  const out = new Uint32Array(TILE * TILE);
  for (let y = 0; y < TILE; y++)
    for (let x = 0; x < TILE; x++) out[y * TILE + x] = TARGET[(c.y * TILE + y) * SIZE + c.x * TILE + x];
  return out;
}

// Eight painters, two tiles each; each tile gets its own loop.
const painters = TILES.map((tile, i) => {
  const c = client(tile, `painter${(i % 8) + 1}`, i);
  c.goal = targetOf(c);
  return c;
});

function wrong(c) {
  const out = [];
  for (let i = 0; i < c.px.length; i++) if (c.px[i] !== c.goal[i]) out.push(i);
  return out;
}

async function paintLoop(c) {
  await sleep(Math.random() * 1000);
  for (;;) {
    if (!state.painting || !c.synced || c.pending.size >= INFLIGHT) {
      await sleep(50);
      continue;
    }
    const bad = wrong(c);
    if (!bad.length) {
      await sleep(150);
      continue;
    }
    // The 8x8 block around a random wrong pixel: the picture dissolves in.
    const at = bad[Math.floor(Math.random() * bad.length)];
    const bx = (at % TILE) & ~7, by = Math.floor(at / TILE) & ~7;
    const px = [];
    for (let y = by; y < by + 8; y++)
      for (let x = bx; x < bx + 8; x++) {
        const i = y * TILE + x;
        if (c.px[i] !== c.goal[i]) px.push([i, c.goal[i]]);
      }
    c.sent.add(c.paint(px));
    await sleep(PAINT_MS * (0.6 + Math.random() * 0.8));
  }
}
painters.forEach(paintLoop);

// Vandals hold a connection to every tile and splash random discs of neon.
const NEON = [0xff2bd6, 0x3df5ff, 0x7dff4d, 0xffe53d, 0xff7a1a, 0xffffff];
const vandals = Array.from({ length: VANDALS }, (_, v) =>
  Object.fromEntries(TILES.map((tile, i) => [tile, client(tile, `vandal${v + 1}`, i + v + 1)])),
);

async function splashLoop(tiles) {
  await sleep(Math.random() * SPLASH_MS);
  for (;;) {
    if (!state.vandals) {
      await sleep(100);
      continue;
    }
    const cx = Math.floor(Math.random() * SIZE), cy = Math.floor(Math.random() * SIZE);
    const r = 3 + Math.random() * 5, col = NEON[Math.floor(Math.random() * NEON.length)];
    const byTile = new Map();
    for (let y = Math.floor(cy - r); y <= cy + r; y++)
      for (let x = Math.floor(cx - r); x <= cx + r; x++) {
        if (x < 0 || y < 0 || x >= SIZE || y >= SIZE || Math.hypot(x - cx, y - cy) > r) continue;
        const tile = `${Math.floor(x / TILE)}-${Math.floor(y / TILE)}`;
        if (!byTile.has(tile)) byTile.set(tile, []);
        byTile.get(tile).push([(y % TILE) * TILE + (x % TILE), col]);
      }
    for (const [tile, px] of byTile) {
      const c = tiles[tile];
      if (c.pending.size < 4) c.sent.add(c.paint(px));
    }
    await sleep(SPLASH_MS * (0.5 + Math.random()));
  }
}
vandals.forEach(splashLoop);

// A witness watches every tile and never paints: its view is checked too.
const witness = TILES.map((tile, i) => client(tile, "witness", i + 2));

setInterval(() => {
  state.rate.push(confirmedThisSecond);
  confirmedThisSecond = 0;
  if (state.rate.length > 90) state.rate.shift();
  const cutoff = Date.now() - 5000;
  while (latencies.length && latencies[0].at < cutoff) latencies.shift();
  const ms = latencies.map((l) => l.ms).sort((a, b) => a - b);
  const pct = (p) => (ms.length ? Math.round(ms[Math.min(ms.length - 1, Math.floor(p * ms.length))]) : 0);
  const s = state.stats;
  s.paints = clients.reduce((n, c) => n + c.confirmed.size, 0);
  s.pending = clients.reduce((n, c) => n + c.pending.size, 0);
  s.reconnects = clients.reduce((n, c) => n + c.reconnects, 0);
  s.gaps = clients.reduce((n, c) => n + c.gaps, 0);
  s.violations = clients.reduce((n, c) => n + c.violations.length, 0);
  s.p50 = pct(0.5);
  s.p99 = pct(0.99);
  s.off = witness.reduce((n, c) => n + wrong({ px: c.px, goal: painters[TILES.indexOf(c.tile)].goal }).length, 0);
}, 1000);

pollCells();
pollHealth();
pollBoard();

// ----- verification ---------------------------------------------------------

async function viaDoor(path) {
  const r = await fetch(`${state.door}${path}`, { signal: AbortSignal.timeout(10_000) });
  if (!r.ok) throw new Error(`${path}: ${r.status}`);
  return r.json();
}

async function log(tile) {
  const ops = [];
  let after = 0;
  for (;;) {
    const page = await viaDoor(`/api/tiles/${tile}/ops?after=${after}&limit=5000`);
    ops.push(...page.ops);
    if (!page.more) return ops;
    after = page.ops.at(-1).seq;
  }
}

async function until(cond, ms) {
  const end = Date.now() + ms;
  while (!cond() && Date.now() < end) await sleep(200);
  return cond();
}

async function verify() {
  state.verify = { running: true, step: "vandals stopped; painters finishing the picture" };
  state.vandals = false;
  state.painting = true;
  event("verify: vandals stopped, painters finishing", "info");
  const all = () => painters.every((c) => c.synced && !c.pending.size && !wrong(c).length);
  await until(all, 90_000);
  state.painting = false;
  await until(() => clients.every((c) => !c.pending.size), 30_000);
  state.verify.step = "every client catches up";
  for (const c of clients) c.resync();
  await until(() => clients.every((c) => c.synced), 30_000);

  state.verify.step = `checking ${TILES.length} logs, snapshots and views`;
  const r = { tiles: TILES.length, paints: 0, pixels: 0, confirmed: 0, lost: 0, duplicated: 0, unknown: 0,
    replay: 0, off: 0, divergent: 0, pending: 0, board: "", violations: 0, gaps: 0 };
  const ours = new Set(clients.flatMap((c) => [...c.sent]));
  const rejected = new Set(clients.flatMap((c) => [...c.rejected]));
  r.rejected = rejected.size;
  for (const tile of TILES) {
    const [ops, snap] = [await log(tile), await viaDoor(`/api/tiles/${tile}/snapshot`)];
    r.paints += ops.length;
    r.pixels += ops.reduce((n, o) => n + o.px.length, 0);
    // The log replays to the stored pixels.
    const px = new Uint32Array(TILE * TILE);
    for (const o of ops) for (const [i, c] of o.px) px[i] = c;
    if (ops.length !== snap.v || px.some((c, i) => c !== snap.px[i])) r.replay++;
    // Pixel-perfect against the target.
    const goal = painters[TILES.indexOf(tile)].goal;
    r.off += snap.px.filter((c, i) => c !== goal[i]).length;
    // Each confirmed paint is in the log exactly once, at its acked seq.
    const seqOf = new Map();
    for (const o of ops) {
      if (seqOf.has(o.cid)) r.duplicated++;
      seqOf.set(o.cid, o.seq);
      if (/^(painter|vandal)\d+$/.test(o.by) && !ours.has(o.cid)) r.unknown++;
      if (rejected.has(o.cid)) r.unknown++;
    }
    for (const c of clients.filter((c) => c.tile === tile)) {
      r.confirmed += c.confirmed.size;
      r.pending += c.pending.size;
      for (const [cid, seq] of c.acked) if (seqOf.get(cid) !== seq) r.lost++;
      if (c.v !== snap.v || c.px.some((p, i) => p !== snap.px[i])) r.divergent++;
    }
  }
  // The leaderboard, fed through a queue, adds up to the logs.
  state.verify.step = "waiting for the leaderboard queue to drain";
  let board = null;
  for (let i = 0; i < 60 && !(board && board.pixels === r.pixels && board.paints === r.paints); i++) {
    try { board = await viaDoor("/api/board"); } catch {}
    if (board && board.pixels === r.pixels && board.paints === r.paints) break;
    await sleep(500);
  }
  r.board = board ? `${board.paints} paints, ${board.pixels} pixels` : "unreachable";
  const boardOk = board && board.pixels === r.pixels && board.paints === r.paints;
  r.violations = clients.reduce((n, c) => n + c.violations.length, 0);
  r.gaps = clients.reduce((n, c) => n + c.gaps, 0);
  r.ok = !r.lost && !r.duplicated && !r.unknown && !r.replay && !r.off && !r.divergent && !r.pending && !r.violations && boardOk;
  r.boardOk = boardOk;
  r.views = clients.length;
  state.verify = r;
  event(r.ok
    ? `verified: ${r.paints} paints, picture pixel-perfect, every log replays, ${clients.length} views identical, leaderboard exact`
    : `verification FAILED: ${JSON.stringify(r)}`, r.ok ? "good" : "bad");
  return r;
}

// ----- dashboard server -----------------------------------------------------

const file = (p) => readFileSync(join(here, p));
createServer(async (req, res) => {
  const url = new URL(req.url, "http://x");
  const node = NODES.find((n) => n.id === url.searchParams.get("node"));
  const on = url.searchParams.get("on") !== "0";
  const json = (v) => { res.writeHead(200, { "content-type": "application/json" }); res.end(JSON.stringify(v)); };
  const send = (type, body) => { res.writeHead(200, { "content-type": type }); res.end(body); };
  switch (url.pathname) {
    case "/": return send("text/html; charset=utf-8", file("dash.html"));
    case "/canvas-client.js": return send("text/javascript", file("../public/canvas-client.js"));
    case "/target.js": return send("text/javascript", file("../public/target.js"));
    case "/state": return json(state);
    case "/debug":
      return json(clients.filter((c) => c.pending.size).map((c) => ({
        tile: c.tile, user: c.user, open: c.open, synced: c.synced, v: c.v, base: c.base,
        pending: c.pending.size, attempt: c.attempt, lastError: c.lastError ?? null,
      })));
    case "/paint":
      state.painting = on;
      event(on ? "painters start" : "painters stop", "info");
      return json({ ok: true });
    case "/vandals":
      state.vandals = on;
      event(on ? "vandals start splashing" : "vandals stop", on ? "bad" : "info");
      return json({ ok: true });
    case "/kill":
      if (!node) break;
      node.proc.kill("SIGKILL");
      event(`kill -9 node ${node.id}`, "bad");
      return json({ ok: true });
    case "/start":
      if (!node) break;
      startNode(node);
      event(`node ${node.id} started`, "good");
      return json({ ok: true });
    case "/verify": return json(await verify());
  }
  res.writeHead(404).end();
}).listen(PORT, "127.0.0.1", () => console.log(`dashboard on http://127.0.0.1:${PORT}`));
