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
const PAINT_MS = Number(args["paint-ms"] ?? 120);   // pause between a painter's paints, per tile
const INFLIGHT = Number(args.inflight ?? 1);       // a painter's unconfirmed paints per tile
// Kept below the fleet's capacity, so a paint waits on a commit, not a queue.
const VANDALS = Number(args.vandals ?? 3);
const SPLASH_MS = Number(args["splash-ms"] ?? 1200);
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
  failover: null, // { node, at, tiles, done }: the last kill and when its tiles had new owners
  kills: 0,
  bots: { painters: 8, vandals: VANDALS },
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
      for (const line of out.trim().split("\n")) {
        const [scope, owner] = line.split("\t");
        const tile = scope?.split(/[:/]/).pop();
        const t = state.tiles[tile];
        if (!t) continue;
        const m = owner?.match(/^(\S+) \(epoch (\d+)\)/);
        const node = m && m[1] !== "released" ? m[1] : null;
        const epoch = m ? Number(m[2]) : 0;
        if (t.owner && node && node !== t.owner) {
          // A dead owner's tile is taken over; a live owner's is handed over
          // (a restarted node getting its share back, or a lease that lapsed).
          const why = state.nodes[t.owner]?.up ? "handed over" : "taken over";
          t.move = { from: t.owner, to: node, epoch, at: Date.now() };
          if (why === "taken over") t.failovers = (t.failovers ?? 0) + 1;
          else t.rebalances = (t.rebalances ?? 0) + 1;
          event(`tile ${tile}: ${t.owner} → ${node}, epoch ${epoch} (${why === "taken over" ? "owner dead" : "rebalance, no kill"})`, "move");
          t.move.rebalance = why !== "taken over";
        }
        t.owner = node ?? t.owner;
        t.epoch = epoch;
      }
      const f = state.failover;
      if (f && !f.done && f.tiles.every((x) => state.tiles[x].owner !== f.node)) {
        f.done = Date.now();
        state.failoverLog = [...(state.failoverLog ?? []), { node: f.node, tiles: f.tiles.length, s: (f.done - f.at) / 1000 }];
        event(`${f.tiles.length} tiles of node ${f.node} have new owners, ${((f.done - f.at) / 1000).toFixed(1)} s after the kill`, "good");
      }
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

function client(tile, user, spread, bases = nodeUrls) {
  const c = new TileClient({ bases, tile, user });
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
      if (c.pending.size < 1) c.sent.add(c.paint(px));
    }
    await sleep(SPLASH_MS * (0.5 + Math.random()));
  }
}
vandals.forEach(splashLoop);

// A witness watches every tile and never paints: its view is checked too.
// It goes through the front door, the path a browser takes.
const witness = TILES.map((tile) => client(tile, "witness", 0, [state.door]));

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
  s.resends = clients.reduce((n, c) => n + c.resends, 0);
  s.acks = clients.reduce((n, c) => n + c.acks, 0);
  s.retries = clients.reduce((n, c) => n + c.retries, 0);
  s.violations = clients.reduce((n, c) => n + c.violations.length, 0);
  s.p50 = pct(0.5);
  s.p99 = pct(0.99);
  s.off = witness.reduce((n, c) => n + wrong({ px: c.px, goal: painters[TILES.indexOf(c.tile)].goal }).length, 0);
}, 1000);

// ----- live audit -------------------------------------------------------------

// While the chaos runs: every paint a client has seen acknowledged must be
// in its tile's log, at the acknowledged seq, with the pixels and the
// painter it was sent with. Logs only grow, so this holds at any moment.
const audit = { checked: 0, missing: 0, wrong: 0, rolledBack: 0, at: 0 };
let auditRound = 0;
state.audit = audit;
const seen = Object.fromEntries(TILES.map((t) => [t, { after: 0, ops: new Map() }])); // cid -> op
async function auditLoop() {
  for (;;) {
    await sleep(2000);
    try {
      // Each tile on its own: one whose owner is dead must not stall the rest.
      let unreachable = 0;
      // Every fifth round re-reads whole logs, so an op that changed under a
      // seq already read (a lost write the new owner reused) shows up.
      const full = ++auditRound % 5 === 0;
      await Promise.all(TILES.map(async (tile) => {
        const s = seen[tile];
        try {
          if (full) {
            const all = await log(tile);
            for (const o of all) {
              const had = s.ops.get(o.cid);
              if (had && had.seq !== o.seq) audit.rolledBack++;
            }
            const now = new Set(all.map((o) => o.cid));
            for (const cid of s.ops.keys()) if (!now.has(cid)) audit.rolledBack++;
          }
          for (;;) {
            const page = await viaDoor(`/api/tiles/${tile}/ops?after=${s.after}&limit=5000`, 8000);
            if (page.v < s.after) audit.rolledBack++; // the log got shorter
            for (const o of page.ops) s.ops.set(o.cid, o);
            if (page.ops.length) s.after = page.ops.at(-1).seq;
            if (!page.more) break;
          }
        } catch {
          unreachable++;
        }
      }));
      let checked = 0, missing = 0, wrong = 0;
      for (const c of clients) {
        const s = seen[c.tile];
        for (const [cid, seq] of c.acked) {
          if (seq > s.after) continue; // acknowledged after this read
          checked++;
          const o = s.ops.get(cid);
          if (!o || o.seq !== seq) missing++;
          else if (o.by !== c.user || JSON.stringify(o.px) !== c.sentPx.get(cid)) wrong++;
        }
      }
      if (audit.rolledBack) event(`audit: a log lost ops it had shown`, "bad");
      if (missing > audit.missing || wrong > audit.wrong) event(`audit: ${missing} acknowledged paints missing, ${wrong} wrong`, "bad");
      Object.assign(audit, { checked, missing, wrong, unreachable, at: Date.now() });
    } catch {}
  }
}

pollCells();
pollHealth();
auditLoop();
pollBoard();

// ----- verification ---------------------------------------------------------

async function viaDoor(path, ms = 10_000) {
  const r = await fetch(`${state.door}${path}`, { signal: AbortSignal.timeout(ms) });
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
  const timeouts = [];
  const wait = async (what, cond, ms) => { if (!(await until(cond, ms))) timeouts.push(what); };
  state.human = null;
  state.verify = { running: true, step: "vandals stopped; painters finishing the picture" };
  state.vandals = false;
  state.painting = true;
  event("verify: vandals stopped, painters finishing", "info");
  // Read a tile's log and snapshot, retrying while it has no owner, until
  // they agree (a person may still be painting through the door).
  const read = async (tile) => {
    const end = Date.now() + 30_000;
    for (;;) {
      try {
        const ops = await log(tile), snap = await viaDoor(`/api/tiles/${tile}/snapshot`);
        if (ops.length === snap.v || Date.now() > end) return { ops, snap };
      } catch (e) {
        if (Date.now() > end) throw e;
      }
      await sleep(300);
    }
  };
  // Painters stay on until the stored picture itself is right with nothing
  // in flight: a late vandal paint, or one whose frame died, gets repaired.
  const truth = new Map();
  const end = Date.now() + 150_000;
  for (;;) {
    await until(() => painters.every((c) => c.synced && !c.pending.size && !wrong(c).length), 20_000);
    await until(() => clients.every((c) => !c.pending.size), 15_000);
    state.verify.step = `reading ${TILES.length} logs and snapshots`;
    for (const tile of TILES) truth.set(tile, await read(tile));
    const settled = clients.every((c) => !c.pending.size) &&
      painters.every((c) => truth.get(c.tile).snap.px.every((p, i) => p === c.goal[i]));
    if (settled) break;
    if (Date.now() > end) { timeouts.push("picture settling"); break; }
    state.verify.step = "a late paint landed; painters repairing";
  }
  state.painting = false;
  // No forced resync: the clients' own repair (gap fill, idle sync) must
  // bring every view to the stored version.
  state.verify.step = "waiting for every client to catch up on its own";
  const current = (c) => c.synced && c.v === truth.get(c.tile).snap.v;
  await wait("clients catching up", () => clients.every(current), 20_000);

  state.verify.step = "checking logs, acknowledgements and views";
  const r = { tiles: TILES.length, paints: 0, pixels: 0, botPaints: 0, confirmed: 0, lost: 0, wrong: 0, duplicated: 0,
    unknown: 0, rejected: 0, reordered: 0, replay: 0, off: 0, divergent: 0, stuck: 0, pending: 0, others: 0, board: "" };
  const ours = new Set(clients.flatMap((c) => [...c.sent]));
  const rejected = new Set(clients.flatMap((c) => [...c.rejected]));
  r.rejected = rejected.size;
  const acked = new Map(); // cid -> seq, every acknowledgement any bot saw
  for (const c of clients) for (const [cid, seq] of c.acked) acked.set(cid, seq);
  for (const tile of TILES) {
    const { ops, snap } = truth.get(tile);
    r.paints += ops.length;
    r.pixels += ops.reduce((n, o) => n + o.px.length, 0);
    // The log replays to the stored pixels.
    const px = new Uint32Array(TILE * TILE);
    for (const o of ops) for (const [i, c] of o.px) px[i] = c;
    if (ops.length !== snap.v || px.some((c, i) => c !== snap.px[i])) r.replay++;
    const goal = painters[TILES.indexOf(tile)].goal;
    r.off += snap.px.filter((c, i) => c !== goal[i]).length;
    const byCid = new Map(ops.map((o) => [o.cid, o]));
    for (const o of ops) {
      if (!/^(painter|vandal)\d+$/.test(o.by)) { r.others++; continue; }
      r.botPaints++;
      if (!ours.has(o.cid) || rejected.has(o.cid)) r.unknown++;
      // Each bot paint in the log was acknowledged once, at this seq.
      if (acked.get(o.cid) !== o.seq) r.duplicated++;
    }
    for (const c of clients.filter((c) => c.tile === tile)) {
      // Each client's paints were stored in the order it sent them.
      let last = 0;
      for (const cid of c.sent) {
        const seq = c.acked.get(cid);
        if (seq === undefined) continue;
        if (seq <= last) r.reordered++;
        last = seq;
      }
      r.confirmed += c.acked.size;
      r.pending += c.pending.size;
      for (const [cid, seq] of c.acked) {
        const o = byCid.get(cid);
        if (!o || o.seq !== seq) r.lost++;
        else if (o.by !== c.user || JSON.stringify(o.px) !== c.sentPx.get(cid)) r.wrong++;
      }
      if (!c.synced) r.stuck++;
      else if (c.v !== snap.v || c.px.some((p, i) => p !== snap.px[i])) r.divergent++;
    }
  }
  // The leaderboard, fed through a queue, equals the logs per painter.
  state.verify.step = "waiting for the leaderboard queue to drain";
  const perUser = new Map();
  for (const { ops } of truth.values())
    for (const o of ops) {
      const u = perUser.get(o.by) ?? { pixels: 0, paints: 0 };
      u.pixels += o.px.length; u.paints++;
      perUser.set(o.by, u);
    }
  const boardMatches = (b) => b && b.top.length === perUser.size &&
    b.top.every((t) => perUser.get(t.by)?.pixels === t.pixels && perUser.get(t.by)?.paints === t.paints);
  let board = null;
  for (let i = 0; i < 60; i++) {
    try { board = await viaDoor("/api/board"); } catch {}
    if (boardMatches(board)) break;
    await sleep(500);
  }
  r.boardOk = boardMatches(board);
  r.board = board ? `${board.paints} paints, ${board.pixels} pixels, ${board.top.length} painters` : "unreachable";
  const s = state.stats;
  Object.assign(r, {
    views: clients.length, violations: s.violations, gaps: s.gaps, reconnects: s.reconnects,
    resends: clients.reduce((n, c) => n + c.resends, 0), acks: clients.reduce((n, c) => n + c.acks, 0),
    retries: clients.reduce((n, c) => n + c.retries, 0), snaps: clients.reduce((n, c) => n + c.snaps, 0),
    kills: state.kills,
    failovers: Object.values(state.tiles).reduce((n, t) => n + (t.failovers ?? 0), 0),
    rebalances: Object.values(state.tiles).reduce((n, t) => n + (t.rebalances ?? 0), 0),
    painters: perUser.size,
    audit: { ...audit }, timeouts,
  });
  r.ok = !r.lost && !r.wrong && !r.reordered && !r.duplicated && !r.unknown && !r.rejected && !r.replay && !r.off && !r.divergent &&
    !r.stuck && !r.pending && !r.violations && r.boardOk && !audit.missing && !audit.wrong && !audit.rolledBack && !timeouts.length;
  state.verify = r;
  event(r.ok
    ? `verified: ${r.botPaints} bot paints, all acknowledged ones in the logs, ${r.views} connections agree, leaderboard = logs`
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
      state.nodes[node.id].killed = true;
      state.kills++;
      state.nodes[node.id].started = false;
      state.failover = {
        node: node.id, at: Date.now(), done: null,
        tiles: TILES.filter((t) => state.tiles[t].owner === node.id),
      };
      event(`kill -9 node ${node.id}: ${state.failover.tiles.length} tiles lose their owner`, "bad");
      return json({ ok: true });
    case "/start":
      if (!node) break;
      startNode(node);
      state.nodes[node.id].killed = false;
      state.nodes[node.id].started = true;
      event(`node ${node.id} started`, "good");
      return json({ ok: true });
    case "/verify":
      try {
        return json(await verify());
      } catch (e) {
        state.verify = { ok: false, error: String(e) };
        event(`verification could not finish: ${e}`, "bad");
        return json(state.verify);
      }
    case "/human": {
      // A browser's own check of its view, posted by the recording script.
      let body = "";
      for await (const chunk of req) body += chunk;
      state.human = JSON.parse(body);
      return json({ ok: true });
    }
  }
  res.writeHead(404).end();
}).listen(PORT, "127.0.0.1", () => console.log(`dashboard on http://127.0.0.1:${PORT}`));
