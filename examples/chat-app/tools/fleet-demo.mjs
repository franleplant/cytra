#!/usr/bin/env node
// A live fleet demo: local S3, three rcell nodes, the chat app, bots chatting
// in many rooms, and a dashboard that shows which node owns each room.
//
//   cargo build -p rcell --release
//   (cd examples/chat-app && cargo build --release --target wasm32-wasip2)
//   node examples/chat-app/tools/fleet-demo.mjs [--rooms 30] [--bots 3] [--port 9200]
//
// Open http://127.0.0.1:9200 for the dashboard, and the chat itself through
// the front door, http://127.0.0.1:8100/r/fleet-00?user=you. The front door is
// what a load balancer does in production: it sends each request and each
// WebSocket to a live node, so a browser whose node dies reconnects through
// another one at once. Control the demo over HTTP:
//   POST /kill?node=b     kill -9 a node
//   POST /start?node=b    start it again
//   POST /verify          stop the bots, then check every room: each confirmed
//                         message stored exactly once, nothing unknown, and
//                         every bot's view equal to the room's history
//   GET  /state           everything the dashboard shows, as JSON
//
// Nodes use a 3 s lease, so a dead owner's rooms move within a few seconds.
import { spawn, execFile } from "node:child_process";
import { createServer, request as httpRequest } from "node:http";
import { connect as tcpConnect } from "node:net";
import { mkdirSync, readFileSync, openSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { RoomClient } from "../public/chat-client.js";

const here = dirname(fileURLToPath(import.meta.url));
const ROOT = resolve(here, "../../..");
const RCELL = join(ROOT, "target/release/rcell");
const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith("--") ? [...acc, [a.slice(2), all[i + 1]]] : acc), []),
);
const ROOMS = Number(args.rooms ?? 30);
const BOTS = Number(args.bots ?? 3);
const PORT = Number(args.port ?? 9200);
const S3_PORT = 9100;
const DOOR_PORT = Number(args.door ?? 8100);
const STATE = join(ROOT, `.rcell/fleet-demo-${Date.now().toString(36)}`);
const NODES = [
  { id: "a", port: 8101 },
  { id: "b", port: 8111 },
  { id: "c", port: 8121 },
];
const env = {
  ...process.env,
  RCELL_BUCKET: "s3://fleet",
  RCELL_ENDPOINT: `http://127.0.0.1:${S3_PORT}`,
  RCELL_REGION: "us-east-1",
  AWS_ACCESS_KEY_ID: "rcell",
  AWS_SECRET_ACCESS_KEY: "rcell-local-secret",
  RCELL_TTL_MS: "3000",
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const children = new Set();

function run(name, argv) {
  const log = openSync(join(STATE, `${name}.log`), "a");
  const p = spawn(RCELL, argv, { env, stdio: ["ignore", log, log] });
  children.add(p);
  p.on("exit", () => children.delete(p));
  return p;
}

function rcell(argv) {
  return new Promise((ok, fail) =>
    execFile(RCELL, argv, { env, cwd: ROOT, maxBuffer: 1 << 20 }, (e, out, err) => (e ? fail(new Error(err || e.message)) : ok(out))),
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
run("s3", ["s3", "--data", join(STATE, "s3"), "--listen", `127.0.0.1:${S3_PORT}`, "--create-bucket", "fleet"]);
await sleep(500);
await rcell(["deploy", "examples/chat-app", "--no-build"]);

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

// ----- what the dashboard shows ---------------------------------------------

const state = {
  started: Date.now(),
  nodes: Object.fromEntries(NODES.map((n) => [n.id, { up: true, url: n.url }])),
  rooms: {},          // room -> { owner, epoch, messages }
  events: [],         // newest last
  rate: [],           // confirmed per second, last 90 s
  stats: { sent: 0, confirmed: 0, pending: 0, reconnects: 0, violations: 0, p50: 0, p99: 0 },
  sending: true,
  verify: null,
};
const event = (text, kind = "info") => {
  state.events.push({ at: Date.now(), text, kind });
  if (state.events.length > 40) state.events.shift();
  console.log(text);
};

// Ownership, from the bucket: what `rcell cells` prints.
async function pollCells() {
  for (;;) {
    try {
      const out = await rcell(["cells", "Room"]);
      for (const line of out.trim().split("\n")) {
        const [scope, owner] = line.split("\t");
        const room = scope?.split(/[:/]/).pop();
        if (!room || !state.rooms[room]) continue;
        const m = owner?.match(/^(\S+) \(epoch (\d+)\)/);
        const r = state.rooms[room];
        const node = m && m[1] !== "released" ? m[1] : null;
        const epoch = m ? Number(m[2]) : 0;
        if (r.owner && node && node !== r.owner) event(`${room} moved ${r.owner} → ${node} (epoch ${epoch})`, "move");
        r.owner = node ?? r.owner;
        r.epoch = epoch;
      }
    } catch {}
    await sleep(600);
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

// ----- bots -----------------------------------------------------------------

const LINES = [
  "anyone up for lunch?", "pushed the fix", "the deploy looks green", "can you review my PR?",
  "standup in 5", "coffee?", "that test is flaky again", "shipping it", "nice work",
  "looking into it", "brb", "ok that worked", "who owns this?", "merging now", "ha",
];
const rooms = Array.from({ length: ROOMS }, (_, i) => `fleet-${String(i).padStart(2, "0")}`);
const bots = [];
const latencies = [];
let confirmedThisSecond = 0;
for (const [i, room] of rooms.entries()) {
  state.rooms[room] = { owner: null, epoch: 0, messages: 0 };
  for (let j = 0; j < BOTS; j++) {
    const c = new RoomClient({ bases: NODES.map((n) => n.url), room, user: `bot${j + 1}` });
    c.baseIndex = i + j; // spread connections over the nodes
    c.sent = new Set();
    c.confirmed = new Set();
    c.addEventListener("confirmed", (e) => {
      c.confirmed.add(e.detail.cid);
      latencies.push({ at: Date.now(), ms: e.detail.ms });
      confirmedThisSecond++;
    });
    c.addEventListener("gap", (e) =>
      event(`${room}: ${c.user} missed live seq ${e.detail.from + 1}${e.detail.to - 1 > e.detail.from + 1 ? `–${e.detail.to - 1}` : ""}, synced to fill it`, "gap"));
    c.addEventListener("violation", (e) =>
      event(`violation in ${room}: ${c.user} via ${c.base.slice(-4)} ${e.detail.kind} ${JSON.stringify(e.detail.detail ?? e.detail)}`, "bad"));
    c.connect();
    bots.push(c);
  }
}

async function chatter(c) {
  await sleep(Math.random() * 3000);
  while (state.sending) {
    c.sent.add(c.send(LINES[Math.floor(Math.random() * LINES.length)]));
    await sleep(1500 + Math.random() * 2500);
  }
}
bots.forEach(chatter);

setInterval(() => {
  state.rate.push(confirmedThisSecond);
  confirmedThisSecond = 0;
  if (state.rate.length > 90) state.rate.shift();
  const cutoff = Date.now() - 5000;
  while (latencies.length && latencies[0].at < cutoff) latencies.shift();
  const ms = latencies.map((l) => l.ms).sort((a, b) => a - b);
  const pct = (p) => (ms.length ? Math.round(ms[Math.min(ms.length - 1, Math.floor(p * ms.length))]) : 0);
  const s = state.stats;
  s.sent = bots.reduce((n, c) => n + c.sent.size, 0);
  s.confirmed = bots.reduce((n, c) => n + c.confirmed.size, 0);
  s.pending = bots.reduce((n, c) => n + c.pending.size, 0);
  s.reconnects = bots.reduce((n, c) => n + c.reconnects, 0);
  s.violations = bots.reduce((n, c) => n + c.violations.length, 0);
  s.gaps = bots.reduce((n, c) => n + c.gaps, 0);
  s.p50 = pct(0.5);
  s.p99 = pct(0.99);
  for (const room of rooms) {
    state.rooms[room].messages = Math.max(...bots.filter((c) => c.room === room).map((c) => c.messages.size));
  }
}, 1000);

pollCells();
pollHealth();

// ----- front door -----------------------------------------------------------

// Round-robin over the nodes that are up, skipping any that refuse a connection.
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
  // Retrying is safe only before the body was sent: GETs and HEADs.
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
    const u = new URL(req.url, "http://x");
    const room = u.pathname.split("/")[3];
    const user = u.searchParams.get("user");
    if (user) event(`front door: ${user} → node ${n.id} (${room})`, "door");
  });
}

const door = createServer(proxyHttp);
door.on("upgrade", proxyUpgrade);
door.listen(DOOR_PORT, "127.0.0.1", () => console.log(`front door on http://127.0.0.1:${DOOR_PORT}`));
state.door = `http://127.0.0.1:${DOOR_PORT}`;

// ----- verification ---------------------------------------------------------

async function history(room) {
  for (const n of NODES) {
    if (!state.nodes[n.id].up) continue;
    try {
      const out = [];
      let after = 0;
      for (;;) {
        const r = await fetch(`${n.url}/api/rooms/${room}/messages?after=${after}&limit=1000`);
        if (!r.ok) throw new Error(String(r.status));
        const page = await r.json();
        out.push(...page.messages);
        if (!page.more) return out;
        after = page.messages.at(-1).seq;
      }
    } catch {}
  }
  throw new Error(`no node could read ${room}`);
}

async function verify() {
  state.sending = false;
  state.verify = { running: true };
  event("verification: bots stopped, waiting for every send to confirm", "info");
  const until = Date.now() + 60_000;
  while (bots.some((c) => c.pending.size) && Date.now() < until) await sleep(200);
  // Every client catches up, as it would on its next idle check.
  for (const c of bots) c.resync();
  while (bots.some((c) => !c.synced) && Date.now() < until) await sleep(200);
  const result = { rooms: rooms.length, messages: 0, confirmed: 0, lost: 0, duplicated: 0, unknown: 0, divergent: 0, pending: 0 };
  for (const room of rooms) {
    const server = await history(room);
    const mine = bots.filter((c) => c.room === room);
    const sent = new Set(mine.flatMap((c) => [...c.sent]));
    const confirmed = mine.flatMap((c) => [...c.confirmed]);
    const counts = new Map();
    for (const m of server) counts.set(m.cid, (counts.get(m.cid) ?? 0) + 1);
    result.messages += server.length;
    result.confirmed += confirmed.length;
    result.pending += mine.reduce((n, c) => n + c.pending.size, 0);
    for (const cid of confirmed) if (!counts.has(cid)) result.lost++;
    for (const [cid, n] of counts) if (n > 1) result.duplicated += n - 1;
    // Messages from people in the page are not the bots'; judge only the bots'.
    const botNames = new Set(mine.map((c) => c.user));
    for (const m of server) if (botNames.has(m.user) && !sent.has(m.cid)) result.unknown++;
    const truth = server.map((m) => `${m.seq}|${m.cid}`).join(",");
    for (const c of mine) if (c.list().map((m) => `${m.seq}|${m.cid}`).join(",") !== truth) result.divergent++;
  }
  result.violations = state.stats.violations;
  result.gaps = state.stats.gaps;
  result.ok = !result.lost && !result.duplicated && !result.unknown && !result.divergent && !result.pending && !result.violations;
  state.verify = result;
  event(result.ok
    ? `verified: ${result.messages} messages in ${result.rooms} rooms, 0 lost, 0 duplicated, every view identical`
    : `verification FAILED: ${JSON.stringify(result)}`, result.ok ? "good" : "bad");
  return result;
}

// ----- dashboard server -----------------------------------------------------

const page = () => readFileSync(join(here, "fleet-dash.html"));
createServer(async (req, res) => {
  const url = new URL(req.url, "http://x");
  const node = NODES.find((n) => n.id === url.searchParams.get("node"));
  const json = (v) => { res.writeHead(200, { "content-type": "application/json" }); res.end(JSON.stringify(v)); };
  if (url.pathname === "/") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    return res.end(page());
  }
  if (url.pathname === "/state") return json(state);
  if (url.pathname === "/kill" && node) {
    node.proc.kill("SIGKILL");
    event(`kill -9 node ${node.id}`, "bad");
    return json({ ok: true });
  }
  if (url.pathname === "/start" && node) {
    startNode(node);
    event(`node ${node.id} started`, "good");
    return json({ ok: true });
  }
  if (url.pathname === "/verify") return json(await verify());
  res.writeHead(404).end();
}).listen(PORT, "127.0.0.1", () => console.log(`dashboard on http://127.0.0.1:${PORT}`));
