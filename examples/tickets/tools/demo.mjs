#!/usr/bin/env node
// The ticket drop demo: local S3, three cytra nodes behind a front door, a
// mock payment provider, and thousands of bot buyers rushing Orbit Hall's
// 516 seats (12 section cells). You kill nodes while they check out. At the
// end, `verify` checks that no seat was sold twice, every charge is a ticket
// or a refund, no hold leaked, every saga finished, and every view agrees.
//
//   cargo build -p cytra --release
//   (cd examples/tickets && cargo build --release --target wasm32-wasip2)
//   node examples/tickets/tools/demo.mjs [--buyers 2000] [--arrival 25]
//
// Dashboard: http://127.0.0.1:9500 (?stage for the 1400x1080 recording
// layout). The app, through the front door: http://127.0.0.1:8500/?user=you.
// Control over HTTP:
//   POST /rush               open the doors: the buyers arrive
//   POST /arm                the next charge from a person is held by the
//                            provider, and the node that sent it is killed
//                            (kill -9) before it gets an answer
//   POST /kill?node=b        kill -9 a node
//   POST /start?node=b       start it again
//   POST /close              close the doors: no new orders; sagas finish
//   POST /human-view         a person's page reports its view (JSON)
//   POST /verify             close the doors, let every saga finish, check
//   GET  /state              everything the dashboard shows, as JSON
//   GET  /ledger             the payment provider's ledger
import { spawn, execFile } from "node:child_process";
import { createServer, request as httpRequest, Agent } from "node:http";
import { connect as tcpConnect } from "node:net";
import { mkdirSync, readFileSync, openSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { venueClients, seatHash, FREE, HELD, SOLD } from "../public/seatmap-client.js";

const here = dirname(fileURLToPath(import.meta.url));
const ROOT = resolve(here, "../../..");
const CYTRA = join(ROOT, "target/release/cytra");
const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith("--") ? [...acc, [a.slice(2), all[i + 1]]] : acc), []),
);
const num = (k, d) => Number(args[k] ?? d);
const PORT = num("port", 9500);
const DOOR_PORT = num("door", 8500);
const S3_PORT = num("s3", 9510);
const PAY_PORT = num("pay", 9501);
const BUYERS = num("buyers", 2000);
const ARRIVAL_S = num("arrival", 25);        // the buyers arrive over this long; 6% in the first 3 s
const BOT_HOLD_MS = num("hold", 30_000);     // how long a bot's seats are held
const TYPE_MS = [num("type-min", 1000), num("type-max", 5000)]; // a bot typing its card number
const ABANDON = num("abandon", 0.04);        // bots that never pay
const DECLINE = num("decline", 0.08);        // cards the provider declines
const SLOW = num("slow", 0.10);              // charges processed after the client's 1.5 s timeout
const ERRORS = num("errors", 0.04);          // charge requests answered 503 before processing
const FAILED = num("failed", 0.03);          // charges whose processing fails (replayed for the key)
const REFUND_ERRORS = num("refund-errors", 0.25); // refund requests answered 503
const LEASE_MS = num("lease", 4000);         // node leases (the failover time is about this plus 1-2 s)
const SPARE = num("spare", 8);               // Floor L's front row is left to people
const WATCHERS = 4;                          // seat-map views the bots share
const STATE = join(ROOT, `.cytra/tickets-demo-${Date.now().toString(36)}`);
const NODES = [
  { id: "a", port: 8511 },
  { id: "b", port: 8521 },
  { id: "c", port: 8531 },
];
const env = {
  ...process.env,
  CYTRA_BUCKET: "s3://tickets",
  CYTRA_ENDPOINT: `http://127.0.0.1:${S3_PORT}`,
  CYTRA_REGION: "us-east-1",
  AWS_ACCESS_KEY_ID: "cytra",
  AWS_SECRET_ACCESS_KEY: "cytra-local-secret",
  CYTRA_TTL_MS: String(LEASE_MS),
  // The dev shell sets RUST_LOG; TICKETS_LOG overrides it for the nodes.
  ...(process.env.TICKETS_LOG ? { RUST_LOG: process.env.TICKETS_LOG } : {}),
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const rand = (a, b) => a + Math.random() * (b - a);
const children = new Set();
const isBot = (b) => /^fan\d+$/.test(b ?? "");
const keyOf = (section, order) => `${section}-${order}`;

function run(name, argv) {
  const log = openSync(join(STATE, `${name}.log`), "a");
  const p = spawn(CYTRA, argv, { env, stdio: ["ignore", log, log] });
  children.add(p);
  p.on("exit", () => children.delete(p));
  return p;
}

function cytra(argv) {
  return new Promise((ok, fail) =>
    execFile(CYTRA, argv, { env, cwd: ROOT, maxBuffer: 1 << 24 }, (e, out, err) => (e ? fail(new Error(err || e.message)) : ok(out))),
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
run("s3", ["s3", "--data", join(STATE, "s3"), "--listen", `127.0.0.1:${S3_PORT}`, "--create-bucket", "tickets"]);
await sleep(500);
await cytra(["deploy", "examples/tickets", "--no-build"]);

// A node that exits on its own (it fences itself when its lease lapses) is
// restarted at once, as a supervisor would: its follower copies are on its
// disk, and cells whose writes only it holds need it back. Nodes killed on
// purpose stay down until /start.
const fences = [];   // { node, at }: nodes that exited without being killed
function startNode(n) {
  const p = run(n.id, [
    "node", "--node-id", n.id, "--data-dir", join(STATE, n.id),
    "--listen", `127.0.0.1:${n.port}`, "--internal-listen", `127.0.0.1:${n.port + 1}`,
    ...(args.followers !== undefined ? ["--followers", String(args.followers)] : []),
  ]);
  n.proc = p;
  n.url = `http://127.0.0.1:${n.port}`;
  const started = Date.now();
  p.on("exit", (code, signal) => {
    if (n.proc !== p || signal === "SIGKILL" || shuttingDown) return;
    // A node exits with code 3 when it fences itself (its lease lapsed).
    // Anything else is a crash or a failed start, told apart by how long
    // it ran; a failed start is not retried in a loop.
    const kind = code === 3 ? "fence" : Date.now() - started < 10_000 ? "startup failure" : "crash";
    fences.push({ node: n.id, at: Date.now(), code, kind });
    state.nodes[n.id].exits = [...(state.nodes[n.id].exits ?? []), kind];
    if (kind === "fence") state.nodes[n.id].fenced = (state.nodes[n.id].fenced ?? 0) + 1;
    if (kind === "startup failure") {
      event(`node ${n.id} failed to start (exit code ${code}); see ${n.id}.log`, "bad");
      return;
    }
    event(`node ${n.id} exited on its own (${kind === "fence" ? "it fenced itself: lease lapsed" : `crashed, code ${code}`}); restarting it`, "bad");
    setTimeout(() => n.proc === p && startNode(n), 500);
  });
}
let shuttingDown = false;
process.on("exit", () => { shuttingDown = true; });
for (const n of NODES) startNode(n);
await Promise.all(NODES.map((n) => waitHttp(`http://127.0.0.1:${n.port + 1}/healthz`)));
await cytra(["d1", "migrations", "apply", "TICKETS", "--path", "examples/tickets"]);
console.log(`fleet up: ${NODES.map((n) => `${n.id}=${n.url}`).join(" ")}`);

// ----- state the dashboard shows --------------------------------------------

const venue = await (await fetch(`${NODES[0].url}/api/venue`)).json();
const SECTIONS = venue.sections.map((s) => s.id);
const TOTAL = venue.sections.reduce((n, s) => n + s.rows * s.per_row, 0);
const spare = (section, seat) => section === "fl" && seat < SPARE;
const state = {
  started: Date.now(),
  door: `http://127.0.0.1:${DOOR_PORT}`,
  total: TOTAL,
  spare: SPARE,
  nodes: Object.fromEntries(NODES.map((n) => [n.id, { up: true, url: n.url }])),
  sections: Object.fromEntries(SECTIONS.map((s) => [s, { owner: null, epoch: 0, sold: 0, held: 0, revenue: 0 }])),
  events: [],
  stats: { sold: 0, held: 0, revenue: 0 },
  sale: { open: false, closed: false, at: null, firstSaleAt: null, soldOutAt: null },
  orders: { started: 0, inflight: 0, confirmed: 0, declined: 0, expired: 0, failed: 0, abandoned: 0, lost: 0, missing: 0, taken: 0 },
  buyers: { total: BUYERS, arrived: 0, withTickets: 0, gaveUp: 0 },
  provider: null,
  verify: null,
  failover: null,
  kills: 0,
  human: null,
  midCharge: null,     // the armed kill of a person's charge, and what followed
  armed: false,
  config: { lease: LEASE_MS, hold: BOT_HOLD_MS, decline: DECLINE, slow: SLOW, errors: ERRORS, failed: FAILED, abandon: ABANDON },
};
const event = (text, kind = "info") => {
  state.events.push({ at: Date.now(), text, kind });
  if (state.events.length > 80) state.events.shift();
  console.log(text);
};

// A cell's ownership record, read from the bucket (local-s3 checks no
// signatures). `cytra cells Section` would do too; this is cheaper still.
async function ownRecord(key) {
  try {
    const r = await fetch(`http://127.0.0.1:${S3_PORT}/tickets/cells/${key}/own.json`, { signal: AbortSignal.timeout(2000) });
    return r.ok ? await r.json() : null;
  } catch {
    return null;
  }
}

async function pollCells() {
  for (;;) {
    try {
      const recs = await Promise.all(SECTIONS.map((id) => ownRecord(`actor/Section/${id}`)));
      SECTIONS.forEach((id, i) => {
        const t = state.sections[id], rec = recs[i];
        if (!rec) return;
        const node = rec.node || null;
        const epoch = rec.epoch;
        if (t.owner && node && node !== t.owner) {
          const takeover = !state.nodes[t.owner]?.up;
          t.move = { from: t.owner, to: node, epoch, at: Date.now(), rebalance: !takeover };
          if (takeover) t.failovers = (t.failovers ?? 0) + 1;
          else t.rebalances = (t.rebalances ?? 0) + 1;
          event(`section ${id}: ${t.owner} → ${node}, epoch ${epoch} (${takeover ? "owner dead" : "handed over, no kill"})`, "move");
        }
        t.owner = node ?? t.owner;
        t.epoch = epoch;
      });
      const f = state.failover;
      if (f && !f.done && f.sections.every((x) => state.sections[x].owner !== f.node)) {
        f.done = Date.now();
        if (f.sections.length) {
          state.failoverLog = [...(state.failoverLog ?? []), { node: f.node, sections: f.sections.length, s: (f.done - f.at) / 1000 }];
          event(`${f.sections.length} sections of node ${f.node} have new owners, ${((f.done - f.at) / 1000).toFixed(1)} s after the kill`, "good");
        }
      }
    } catch {}
    await sleep(300);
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

// What the dashboard counts as sold and as revenue: the sections' own totals.
async function pollSections() {
  for (;;) {
    await Promise.all(SECTIONS.map(async (id) => {
      try {
        const s = await viaDoor(`/api/sections/${id}/state`, 3000);
        // Sold out counts the seats on sale to everyone: the front row kept
        // for people does not count either way.
        const open = s.seats.filter((_, i) => !spare(id, i));
        Object.assign(state.sections[id], { sold: s.sold, held: s.held, revenue: s.revenue, v: s.v,
          openSold: open.filter((x) => x[0] === SOLD).length, open: open.length });
      } catch {}
    }));
    const all = Object.values(state.sections);
    state.stats = { sold: all.reduce((n, s) => n + s.sold, 0), held: all.reduce((n, s) => n + s.held, 0), revenue: all.reduce((n, s) => n + s.revenue, 0) };
    const openSold = all.reduce((n, s) => n + (s.openSold ?? 0), 0);
    if (state.sale.open && !state.sale.firstSaleAt && state.stats.sold > 0) state.sale.firstSaleAt = Date.now();
    if (state.sale.open && !state.sale.soldOutAt && openSold >= TOTAL - SPARE) {
      state.sale.soldOutAt = Date.now();
      event(`sold out: all ${openSold} seats on general sale, ${((Date.now() - state.sale.at) / 1000).toFixed(1)} s after the doors opened`, "good");
    }
    await sleep(700);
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

// No cap on connections: a capped pool queued requests in the harness
// itself, which counted as checkout latency.
const upstream = new Agent({ keepAlive: true, maxSockets: Infinity });
function proxyHttp(req, res, tries = liveNodes(), body = null) {
  const n = tries[0];
  if (!n) return res.writeHead(502).end("no live node");
  const go = (buf) => {
    const up = httpRequest({ host: "127.0.0.1", port: n.port, method: req.method, path: req.url, headers: req.headers, agent: upstream }, (r) => {
      res.writeHead(r.statusCode, r.headers);
      r.pipe(res);
    });
    // Nothing reached a node: try the next one. (A request that did reach
    // one may have run; the clients' retries carry the same order id.)
    up.on("error", (e) => (e.code === "ECONNREFUSED" ? proxyHttp(req, res, tries.slice(1), buf) : res.headersSent ? res.destroy() : res.writeHead(502).end()));
    up.end(buf);
  };
  if (body) return go(body);
  const chunks = [];
  req.on("data", (c) => chunks.push(c));
  req.on("end", () => go(Buffer.concat(chunks)));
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

// ----- the payment provider ---------------------------------------------------

// A card processor with idempotency keys, modelled on how real ones behave:
//   - A request is processed after a delay; a slow one finishes after the
//     client's 1.5 s timeout, so the card can be charged after the client
//     gave up.
//   - While a request with a key is being processed, another request with
//     that key gets 409 (key in use).
//   - A processed outcome is recorded under the key and replayed to every
//     later request with it: the charge, a decline, or a processing failure
//     (a 500 that stays a 500 for that key).
//   - Some requests are refused with a 503 before any processing; nothing
//     is recorded for those.
//   - A refund has an idempotency key of its own and names the payment (the
//     charge's key). It refunds a charge once, answers 409 while the payment
//     is being processed, and voids a payment that was never charged: a
//     charge that arrives later gets 409 voided (a tombstone), as does a
//     charge after a refund (409 refunded). Refunds fault too (503s, slow
//     processing). People are exempt from injected faults.
const ledger = new Map();   // key -> entry
const pay = { requests: 0, repeats: 0, inUse: 0, slow: 0, slowCharged: 0, errors: 0, declines: 0, failures: 0, refundRequests: 0, refundErrors: 0, refunds: 0, voids: 0 };
let chargeSeq = 0;
const hash = (s) => { let h = 0x811c9dc5; for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 0x01000193) >>> 0; return h; };

function providerStats() {
  let charged = 0, gross = 0, refunded = 0, refundedAmount = 0;
  for (const e of ledger.values()) {
    if (e.charge_id) { charged++; gross += e.amount; }
    if (e.state === "refunded") { refunded++; refundedAmount += e.amount; }
  }
  return { ...pay, keys: ledger.size, charged, gross, refunded, refundedAmount, net: gross - refundedAmount };
}

// Which node sent a request: the process holding the other end of its
// connection (the harness started every node, so it knows their pids).
async function senderNode(remotePort) {
  const out = await new Promise((ok) => execFile("lsof", ["-nP", `-iTCP:${remotePort}`, "-sTCP:ESTABLISHED", "-Fp"], (e, so) => ok(so ?? "")));
  const pids = out.split("\n").filter((l) => l.startsWith("p")).map((l) => Number(l.slice(1)));
  return NODES.find((n) => pids.includes(n.proc?.pid))?.id ?? null;
}

const refundKeys = new Map();   // refund idempotency key -> the payment it refunded
createServer(async (req, res) => {
  const json = (status, v) => { if (!res.destroyed) { res.writeHead(status, { "content-type": "application/json" }); res.end(JSON.stringify(v)); } };
  if (req.method === "GET" && req.url === "/ledger") return json(200, { entries: [...ledger.values()], stats: providerStats() });
  let raw = "";
  for await (const c of req) raw += c;
  const key = req.headers["idempotency-key"];
  if (!key) return json(400, { reason: "an Idempotency-Key header is required" });
  const body = JSON.parse(raw || "{}");
  const remotePort = req.socket.remotePort;
  const at = Date.now();
  // A charge's idempotency key is its payment's key; a refund has a key of
  // its own and names the payment in its body.
  const paymentKey = req.url === "/refunds" ? (refundKeys.get(key) ?? body.payment) : key;
  if (!paymentKey) return json(400, { reason: "a refund names its payment" });
  let e = ledger.get(paymentKey);
  const human = e ? !isBot(e.buyer) : !isBot(body.buyer);
  // A person's requests are traced to the node that sent them.
  const log = (op, outcome, extra = {}) => {
    const entry = { at, op, outcome, ...extra };
    e?.log.push(entry);
    if (human && e && !entry.from) senderNode(remotePort).then((n) => { entry.from ??= n; });
    return entry;
  };
  if (req.url === "/charges") {
    pay.requests++;
    if (!e) { e = { key, buyer: body.buyer, card: body.card, amount: body.amount, state: "new", inflight: false, log: [] }; ledger.set(key, e); }
    if (e.inflight) { pay.inUse++; log("charge", "409 in use"); return json(409, { code: "in_progress", reason: "a request with this key is being processed" }); }
    if (e.state !== "new") {
      // A processed outcome, replayed.
      if (e.state === "charged") {
        pay.repeats++;
        log("charge", `200 ${e.charge_id} (repeat)`, { repeat: true, charge_id: e.charge_id });
        return json(200, { charge_id: e.charge_id, amount: e.amount, status: "paid" });
      }
      if (e.state === "refunded" || e.state === "voided") {
        log("charge", `409 ${e.state}`);
        return json(409, { code: e.state, reason: `this payment was ${e.state}` });
      }
      if (e.state === "declined") { log("charge", "402 (repeat)"); return json(402, { code: "card_declined", reason: "card declined" }); }
      log("charge", "500 (repeat)");
      return json(500, { code: "processing_error", reason: "processing failed" });
    }
    // Refused before processing: nothing recorded. (People are exempt from
    // injected faults, so the person's checkout shows the kill alone.)
    if (!human && Math.random() < ERRORS) { pay.errors++; log("charge", "503"); return json(503, { reason: "try again" }); }
    const slow = !human && Math.random() < SLOW;
    const armedKill = human && state.armed;
    if (armedKill) state.armed = false;
    e.inflight = true;
    const entry = log("charge", "processing");
    await sleep(slow ? rand(2500, 4000) : rand(40, 220));
    e.inflight = false;
    if (e.state !== "new") {
      // Voided while this request was processed: refuse it.
      entry.outcome = `409 ${e.state}`;
      return json(409, { code: e.state, reason: `this payment was ${e.state}` });
    }
    if (!human && (hash(body.card ?? key) % 1000) < DECLINE * 1000) {
      e.state = "declined"; pay.declines++; entry.outcome = "402";
      return json(402, { code: "card_declined", reason: "card declined" });
    }
    if (!human && Math.random() < FAILED) {
      e.state = "failed"; pay.failures++; entry.outcome = "500 processing failed";
      return json(500, { code: "processing_error", reason: "processing failed" });
    }
    Object.assign(e, { state: "charged", charge_id: `ch_${(++chargeSeq).toString().padStart(5, "0")}`, charged_at: Date.now() });
    entry.outcome = `200 ${e.charge_id}`;
    entry.charge_id = e.charge_id;
    if (slow) { pay.slow++; pay.slowCharged++; }
    if (armedKill) {
      // The armed scenario: the card is charged, the answer is held, and
      // the node waiting for it is killed. If the sender cannot be found,
      // nothing is killed and verify says so.
      const node = await senderNode(remotePort);
      entry.from = node;
      state.midCharge = { key, buyer: e.buyer, charge_id: e.charge_id, node, at: Date.now() };
      const n = NODES.find((x) => x.id === node);
      if (!n) {
        event(`${e.buyer}'s charge ${e.charge_id} arrived, but its sending node could not be found: no kill`, "bad");
        return json(200, { charge_id: e.charge_id, amount: e.amount, status: "paid" });
      }
      event(`${e.buyer}'s charge ${e.charge_id} reached the provider from node ${node}; the answer is held`, "human");
      state.midCharge.killed = true;
      await kill(n, `${e.buyer}'s charge was in flight`);
      return; // never answered: the node is gone
    }
    return json(200, { charge_id: e.charge_id, amount: e.amount, status: "paid" });
  }
  if (req.url === "/refunds") {
    pay.refundRequests++;
    refundKeys.set(key, paymentKey);
    if (!e) {
      // No charge with this payment key: void it, so a charge that arrives
      // later is refused (409 voided) instead of kept with no saga left.
      e = { key: paymentKey, buyer: body.buyer ?? null, state: "voided", inflight: false, log: [] };
      ledger.set(paymentKey, e);
      pay.voids++;
      log("refund", "200 voided (no charge)");
      return json(200, { refunded: false, amount: 0, voided: true });
    }
    if (!human && Math.random() < REFUND_ERRORS) { pay.refundErrors++; log("refund", "503"); return json(503, { reason: "try again" }); }
    if (e.inflight) { pay.inUse++; log("refund", "409 in use"); return json(409, { code: "in_progress", reason: "a request for this payment is being processed" }); }
    if (e.state === "charged") {
      e.inflight = true;
      const entry = log("refund", "processing");
      await sleep(Math.random() < SLOW ? rand(2500, 4000) : rand(40, 220));
      e.inflight = false;
      if (e.state === "charged") { e.state = "refunded"; e.refunded_at = Date.now(); pay.refunds++; }
      entry.outcome = "200 refunded";
    } else if (e.state === "new") {
      // Never processed (a charge refused before processing): void it.
      e.state = "voided"; pay.voids++;
      log("refund", "200 voided");
    } else log("refund", e.state === "refunded" ? "200 refunded (repeat)" : `200 no charge (${e.state})`);
    const refunded = e.state === "refunded";
    return json(200, { refunded, amount: refunded ? e.amount : 0 });
  }
  json(404, { reason: "no such route" });
}).listen(PAY_PORT, "127.0.0.1", () => console.log(`payment provider on http://127.0.0.1:${PAY_PORT}`));

// ----- seat-map views ---------------------------------------------------------

// The bots share a few views of the seat map; each is a full client, checked
// like any other. Two connect to nodes directly, two through the front door.
const nodeUrls = NODES.map((n) => n.url);
const views = Array.from({ length: WATCHERS }, (_, w) => {
  const cs = venueClients(venue, w < 2 ? nodeUrls : [state.door]);
  cs.forEach((c, i) => { c.baseIndex = i + w; c.connect(); });
  for (const c of cs) {
    c.addEventListener("violation", (e) => event(`violation in view ${w}: ${JSON.stringify(e.detail)}`, "bad"));
    c.addEventListener("change", (e) => { for (const ch of e.detail.seats) watchHuman(c.section, ch); });
  }
  return cs;
});

// ----- the person ---------------------------------------------------------------

// Anyone who is not a bot is a person using the page. The dashboard follows
// their latest order: its seats from the seat map, its saga's status, and the
// provider's log for its key.
function watchHuman(section, [seat, st, by, ord]) {
  if (!by || isBot(by) || !ord) return;
  if (state.human?.order !== ord || state.human?.section !== section) {
    state.human = { buyer: by, order: ord, section, key: keyOf(section, ord), seats: [], status: null, at: Date.now() };
    event(`${by} holds seats in ${section}`, "human");
  }
  const h = state.human;
  if (!h.seats.includes(seat)) h.seats.push(seat);
  h.seatState = st;
}

async function pollHuman() {
  for (;;) {
    const h = state.human;
    if (h && !h.final) {
      try {
        const r = await viaDoor(`/api/orders/${h.section}/${h.order}`, 3000);
        if (h.status !== r.status) event(`${h.buyer}'s checkout: ${r.status}${r.output?.result ? ` (${r.output.result})` : ""}`, "human");
        h.status = r.status;
        h.output = r.output;
        if (r.status === "complete" || r.status === "errored") h.final = true;
      } catch {}
    }
    if (h) {
      const e = ledger.get(h.key);
      h.log = e?.log.filter((l) => l.op === "charge").map((l) => ({ outcome: l.outcome, from: l.from ?? null, repeat: !!l.repeat })) ?? [];
      h.charge_id = e?.charge_id ?? null;
      h.ledgerState = e?.state ?? null;
    }
    // The armed kill: did a repeat with the same key arrive afterwards from
    // another node, and get the same charge?
    const m = state.midCharge;
    if (m && !m.repeat) {
      const e = ledger.get(m.key);
      const r = e?.log.find((l) => l.op === "charge" && l.at > m.at && l.repeat && l.from && l.from !== m.node);
      if (r) {
        m.repeat = { from: r.from, charge_id: r.charge_id, at: r.at };
        event(`the charge was repeated from node ${r.from} with the same key: answered with ${r.charge_id}${r.charge_id === m.charge_id ? ", the same charge" : ", a DIFFERENT charge"}`, r.charge_id === m.charge_id ? "good" : "bad");
      }
    }
    await sleep(400);
  }
}

// ----- buyers -------------------------------------------------------------------

const http = new Agent({ keepAlive: true, maxSockets: Infinity });
function call(method, path, body, ms = 15_000) {
  return new Promise((ok, fail) => {
    const data = body ? JSON.stringify(body) : null;
    const r = httpRequest({ host: "127.0.0.1", port: DOOR_PORT, method, path, agent: http, timeout: ms,
      headers: data ? { "content-type": "application/json", "content-length": Buffer.byteLength(data) } : {} }, (res) => {
      let raw = "";
      res.on("data", (c) => (raw += c));
      res.on("end", () => { let json = null; try { json = JSON.parse(raw); } catch {} ok({ status: res.statusCode, json, raw, headers: res.headers }); });
      res.on("error", fail);
    });
    r.on("timeout", () => r.destroy(new Error("timeout")));
    r.on("error", fail);
    r.end(data);
  });
}

// Every order any bot started: key -> { key, order, buyer, section, seats, amount, result, ... }.
const botOrders = new Map();
const buyers = Array.from({ length: BUYERS }, (_, i) => ({
  name: `fan${String(i + 1).padStart(4, "0")}`,
  view: views[i % WATCHERS],
  want: [1, 2, 2, 3, 3, 4, 4, 4][Math.floor(Math.random() * 8)],
  tier: Math.random(),   // < 0.25 floor, < 0.65 lower bowl, else anywhere
  n: 0,
  tickets: [],          // seats of confirmed orders, from the saga's output
  done: false,
}));

/** A run of `want` free seats in one row of a section, from the bot's view. */
function choose(b) {
  const ids = venue.sections.map((s, i) => i);
  const pref = (s) => (b.tier < 0.25 ? s.ring === 0 : b.tier < 0.65 ? s.ring === 1 : true);
  ids.sort(() => Math.random() - 0.5);
  ids.sort((x, y) => pref(venue.sections[y]) - pref(venue.sections[x]));
  for (let want = b.want; want >= 1; want--) {
    for (const si of ids) {
      const s = venue.sections[si], c = b.view[si];
      if (!c.synced) continue;
      const runs = [];
      for (let r = 0; r < s.rows; r++)
        for (let col = 0; col + want <= s.per_row; col++) {
          const seats = Array.from({ length: want }, (_, k) => r * s.per_row + col + k);
          if (seats.every((x) => c.st[x] === FREE && !spare(s.id, x))) runs.push(seats);
        }
      if (runs.length) return { section: s.id, seats: runs[Math.floor(Math.random() * runs.length)], price: s.price };
    }
  }
  return null;
}

const freeSeats = (view) => view.reduce((n, c) => n + [...c.st].filter((st, i) => st === FREE && !spare(c.section, i)).length, 0);

/** Nothing left: no free seat (but the spare ones) and nothing held, in a synced view. */
function soldOut(view) {
  return view.every((c) => c.synced && [...c.st].every((st, i) => st === SOLD || (st === FREE && spare(c.section, i))));
}

/** Call until the platform answers below 500 (a 5xx or a dropped connection is retried). */
async function retrying(fn) {
  for (let tries = 0; ; tries++) {
    try {
      const r = await fn();
      if (r.status < 500) return r;
    } catch {}
    await sleep(Math.min(300 * (tries + 1), 2000));
  }
}

async function buyer(b) {
  const at = Math.random() < 0.06 ? rand(0, 3000) : rand(0, ARRIVAL_S * 1000);
  await sleep(at);
  state.buyers.arrived++;
  let fails = 0;
  while (!b.done) {
    if (state.sale.closed) { b.done = true; return; }
    if (soldOut(b.view)) { b.done = true; b.gaveUp = true; state.buyers.gaveUp++; return; }
    // Everyone tries on arrival; after that most of the crowd only watches,
    // and a few of those who see free seats try again (all of them, near
    // the end, so the last seats do not linger).
    const keen = b.n === 0 || Math.random() < (freeSeats(b.view) < 30 ? 0.5 : 0.15);
    const pick = keen ? choose(b) : null;
    if (!pick) { await sleep(rand(400, 1400)); continue; }
    const order = `o-${b.name}-${++b.n}`;
    const key = keyOf(pick.section, order);
    const o = { key, order, buyer: b.name, section: pick.section, seats: pick.seats, amount: pick.price * pick.seats.length, started: Date.now() };
    const asked = Date.now();
    const r = await retrying(() => call("POST", "/api/checkout", { order, buyer: b.name, section: pick.section, seats: pick.seats, hold_ms: BOT_HOLD_MS }));
    timing(r, asked);
    if (r.status === 409) { state.orders.taken++; await sleep(rand(2000, 5000)); continue; }
    if (r.status !== 202 && r.status !== 200) { event(`${b.name}: checkout answered ${r.status} ${r.raw.slice(0, 120)}`, "bad"); await sleep(1000); continue; }
    botOrders.set(key, o);
    state.orders.started++;
    // 200: a resend of an order whose hold already ended (the first answer
    // was lost and the hold expired meanwhile). Nothing is in flight.
    if (r.status === 200 && r.json?.hold?.t === "released") {
      o.result = "lost";
      state.orders.lost++;
      continue;
    }
    state.orders.inflight++;
    // Type the card number, or walk away. Too slow for the hold: walk away.
    // Some have their card ready; the rest take a few seconds.
    const typing = Math.random() < 0.15 ? rand(300, 1200) : rand(...TYPE_MS);
    const payBy = r.json?.pay_by_ms ?? Date.now() + BOT_HOLD_MS - 8000;
    if (Math.random() >= ABANDON && Date.now() + typing < payBy - 500) {
      await sleep(typing);
      o.paid = Date.now();
      const p = await retrying(() => call("POST", `/api/orders/${o.section}/${order}/pay`, { card: `tok_${b.name}_${b.n}` }));
      // 409: the saga ended first; 404: no saga (the worker died between the
      // hold and the start). Both end with the hold released.
      if (p.status !== 202) event(`${b.name}: pay answered ${p.status} ${p.raw.slice(0, 120)}`, [409, 404].includes(p.status) ? "info" : "bad");
    }
    // Watch the seats on the seat map until they stop being held for this
    // order (sold, or back on sale), then ask the saga how it ended.
    const si = SECTIONS.indexOf(o.section);
    const until = Date.now() + BOT_HOLD_MS + 5000;
    while (Date.now() < until && o.seats.some((s) => b.view[si].st[s] === HELD && b.view[si].ord[s] === order)) await sleep(400);
    for (;;) {
      try {
        const s = await call("GET", `/api/orders/${o.section}/${order}`, null, 5000);
        if (s.status === 404 && !o.seats.some((x) => b.view[si].ord[x] === order)) { o.result = "missing"; break; }
        if (s.status === 200) {
          o.status = s.json.status;
          if (["complete", "errored", "terminated"].includes(s.json.status)) {
            o.output = s.json.output;
            o.result = s.json.output?.result ?? s.json.status;
            break;
          }
        }
      } catch {}
      await sleep(rand(1200, 2000));
    }
    state.orders.inflight--;
    const res = o.result;
    if (res === "confirmed") {
      state.orders.confirmed++;
      b.tickets.push(...(o.output?.tickets ?? []));
      b.done = true;
      state.buyers.withTickets++;
      return;
    }
    if (res === "declined") state.orders.declined++;
    else if (res === "expired") state.orders.expired++;
    else if (res === "payment-failed") state.orders.failed++;
    else if (res === "abandoned") { state.orders.abandoned++; b.done = true; return; }
    else if (res === "lost") state.orders.lost++;
    else if (res === "missing") state.orders.missing++;
    else event(`${b.name}: order ${key} ended ${res}`, "bad");
    // Another card, another go, up to three.
    if (++fails >= 3) { b.done = true; b.gaveUp = true; state.buyers.gaveUp++; return; }
    await sleep(rand(500, 1500));
  }
}

function rush() {
  if (state.sale.open) return;
  state.sale.open = true;
  state.sale.at = Date.now();
  event(`doors open: ${BUYERS.toLocaleString()} buyers rush ${TOTAL - SPARE} seats`, "info");
  buyers.forEach(buyer);
}

function closeDoors() {
  if (state.sale.closed) return;
  state.sale.closed = true;
  state.sale.closedAt = Date.now();
  event("doors closed: no new orders; the sagas in flight finish", "info");
}

// ----- live audit ---------------------------------------------------------------

// While the sale runs: read every section's log (it only grows) and check
// each seat's history. A seat goes free -> held -> sold or held -> free, and
// sold is final, so a seat sold twice shows up as a sold seat changing. And
// every sold order must be paid for in the provider's ledger, never
// refunded: the saga confirms only after a charge, and refunds only orders
// it did not confirm. A log that got shorter, or whose entries changed
// under seqs already read, counts as rolled back.
const audit = { seats: 0, soldTwice: 0, badTransitions: 0, unpaid: 0, refundedSold: 0, rolledBack: 0, at: 0 };
const logs = Object.fromEntries(SECTIONS.map((s) => [s, { after: 0, entries: new Map(), last: new Map(), soldBy: new Map() }]));
let auditRound = 0;
async function auditLoop() {
  for (;;) {
    await sleep(2000);
    let unreachable = 0;
    const full = ++auditRound % 5 === 0;
    await Promise.all(SECTIONS.map(async (id) => {
      const L = logs[id];
      try {
        if (full) {
          // Re-read the whole log: what was read must still be there, unchanged.
          for (let after = 0; ;) {
            const page = await viaDoor(`/api/sections/${id}/log?after=${after}&limit=5000`, 6000);
            for (const entry of page.log) {
              const had = L.entries.get(entry[0]);
              if (had && had !== JSON.stringify(entry)) audit.rolledBack++;
            }
            if (!page.more) { if (page.v < L.after) audit.rolledBack++; break; }
            after = page.log.at(-1)[0];
          }
        }
        for (;;) {
          const page = await viaDoor(`/api/sections/${id}/log?after=${L.after}&limit=5000`, 6000);
          if (page.v < L.after) audit.rolledBack++;
          for (const entry of page.log) {
            const [seq, seat, st, order] = entry;
            L.entries.set(seq, JSON.stringify(entry));
            const was = L.last.get(seat) ?? FREE;
            if (was === SOLD) audit.soldTwice++;
            else if (!["0>1", "1>2", "1>0"].includes(`${was}>${st}`)) audit.badTransitions++;
            if (st === SOLD) L.soldBy.set(seat, keyOf(id, order));
            L.last.set(seat, st);
            L.after = seq;
          }
          if (!page.more) break;
        }
      } catch {
        unreachable++;
      }
    }));
    let checked = 0, unpaid = 0, refundedSold = 0;
    for (const L of Object.values(logs))
      for (const key of L.soldBy.values()) {
        checked++;
        const e = ledger.get(key);
        if (!e?.charge_id) unpaid++;
        else if (e.state === "refunded") refundedSold++;
      }
    Object.assign(audit, { seats: checked, unpaid, refundedSold, unreachable, at: Date.now() });
    if (audit.soldTwice || audit.badTransitions || unpaid || refundedSold || audit.rolledBack)
      event(`audit: ${audit.soldTwice} sold twice, ${unpaid} unpaid, ${refundedSold} refunded but sold, ${audit.rolledBack} rolled back`, "bad");
  }
}
state.audit = audit;

// How long checkouts take, as the bots see them (end to end) and as the
// worker reports them (Server-Timing: the hold, the workflow create).
const timings = [];
function timing(r, asked) {
  if (r.status !== 202) return;
  const st = Object.fromEntries((r.headers?.["server-timing"] ?? "").split(",").map((p) => p.trim().match(/^(\w+);dur=(\d+)/)).filter(Boolean).map((m) => [m[1], Number(m[2])]));
  timings.push({ at: Date.now(), total: Date.now() - asked, hold: st.hold ?? null, create: st.create ?? null });
}
const pct = (xs, p) => { const s = xs.filter((x) => x != null).sort((a, b) => a - b); return s.length ? s[Math.min(s.length - 1, Math.floor(p * s.length))] : null; };
setInterval(() => {
  state.provider = providerStats();
  const recent = timings.filter((t) => t.at > Date.now() - 10_000);
  const all = (k, xs) => ({ p50: pct(xs.map((t) => t[k]), 0.5), p90: pct(xs.map((t) => t[k]), 0.9), max: pct(xs.map((t) => t[k]), 1) });
  state.checkoutTiming = { n: timings.length, recent: { total: all("total", recent), hold: all("hold", recent), create: all("create", recent) }, overall: { total: all("total", timings), hold: all("hold", timings), create: all("create", timings) } };
}, 500);
pollCells();
pollHealth();
pollSections();
pollHuman();
auditLoop();

// ----- verification ---------------------------------------------------------------

async function viaDoor(path, ms = 10_000) {
  const r = await fetch(`${state.door}${path}`, { signal: AbortSignal.timeout(ms) });
  if (!r.ok) throw new Error(`${path}: ${r.status}`);
  return r.json();
}

async function until(cond, ms) {
  const end = Date.now() + ms;
  while (!(await cond()) && Date.now() < end) await sleep(300);
  return cond();
}

async function pool(items, n, fn) {
  const out = new Array(items.length);
  let next = 0;
  await Promise.all(Array.from({ length: n }, async () => {
    while (next < items.length) { const i = next++; out[i] = await fn(items[i], i); }
  }));
  return out;
}

/** A read through the front door, retried (a section's owner may be failing over). */
async function viaDoorRetried(path, tries = 10) {
  for (let i = 1; ; i++) {
    try {
      return await viaDoor(path);
    } catch (e) {
      if (i >= tries) throw e;
      await sleep(500 * i);
    }
  }
}

async function readSections() {
  const out = {};
  for (const id of SECTIONS) {
    const st = await viaDoorRetried(`/api/sections/${id}/state`);
    const log = [];
    for (let after = 0; ;) {
      const page = await viaDoorRetried(`/api/sections/${id}/log?after=${after}&limit=5000`);
      log.push(...page.log);
      if (!page.more) break;
      after = page.log.at(-1)[0];
    }
    out[id] = { ...st, log };
  }
  return out;
}

/** The person's page view, posted by the page's driver: compared with storage. */
function humanViewCheck(truth) {
  const view = state.humanView?.view;
  if (!view || (state.humanView.at ?? 0) < (state.humanViewWanted ?? 0)) return null;
  let equal = 0, violations = 0;
  for (const s of view) {
    violations += s.violations;
    const st = truth[s.section];
    const h = seatHash(st.seats.map((x) => x[0]), st.seats.map((x) => x[1]));
    if (s.synced && s.v === st.v && s.h === h) equal++;
  }
  return { sections: view.length, equal, violations };
}

/** The sale is over: every bot done, nothing in flight, nothing held. */
async function settled() {
  if (!(buyers.every((b) => b.done) && state.orders.inflight === 0)) return false;
  if (state.human && !state.human.final) return false;
  try { return Object.values(await readSections()).every((x) => x.held === 0); } catch { return false; }
}

async function verify() {
  const timeouts = [];
  const t0 = Date.now();
  state.verify = { running: true, step: "doors closed; waiting for every saga to finish" };
  if (!state.sale.open) rush();
  closeDoors();
  if (!(await until(settled, 180_000))) {
    timeouts.push(`sale settling (${buyers.filter((b) => !b.done).length} buyers busy, ${state.orders.inflight} orders in flight)`);
  }

  // The person's page reports its view (its driver posts /human-view);
  // only a report made after the sale settled counts.
  const settledAt = Date.now();
  state.humanViewWanted = settledAt;
  if (state.human) {
    state.verify.step = "waiting for the person's page to report its view";
    if (!(await until(() => (state.humanView?.at ?? 0) >= settledAt, 30_000))) timeouts.push("the person's page reporting its view");
  }

  state.verify.step = "reading sections, logs, tickets, the ledger and every saga";
  const truth = await readSections();
  const tickets = (await viaDoor("/api/tickets")).tickets;
  const orders = new Map();   // key -> the order as its section has it
  for (const [id, s] of Object.entries(truth)) for (const o of s.orders) orders.set(keyOf(id, o.order), { ...o, section: id, key: keyOf(id, o.order) });
  const keys = [...new Set([...orders.keys(), ...botOrders.keys()])];
  const where = (key) => orders.get(key) ?? botOrders.get(key);
  const sagas = new Map();
  await pool(keys, 24, async (key) => {
    const o = where(key);
    for (let i = 0; i < 20; i++) {
      try {
        const r = await fetch(`${state.door}/api/orders/${o.section}/${o.order}`, { signal: AbortSignal.timeout(8000) });
        if (r.status === 404) { sagas.set(key, { status: "missing" }); return; }
        if (r.ok) { sagas.set(key, await r.json()); return; }
      } catch {}
      await sleep(500);
    }
    sagas.set(key, { status: "unreachable" });
  });

  state.verify.step = "checking";
  const r = { seats: TOTAL, sold: 0, held: 0, free: 0, freeSpare: 0, orders: orders.size, sagas: keys.length };
  // 1. Never oversold: in each log a seat is sold at most once; each log
  //    replays to its seats; the ticket table has each seat at most once.
  let soldTwice = 0, badTransitions = 0, replay = 0;
  for (const [id, s] of Object.entries(truth)) {
    const last = new Map(), seen = new Map();
    for (const [, seat, st, order, buyer] of s.log) {
      const was = last.get(seat) ?? FREE;
      if (was === SOLD) soldTwice++;
      else if (!["0>1", "1>2", "1>0"].includes(`${was}>${st}`)) badTransitions++;
      last.set(seat, st);
      seen.set(seat, st === FREE ? [FREE, null, null] : [st, buyer, order]);
    }
    s.seats.forEach(([st, by, ord], seat) => {
      const l = seen.get(seat) ?? [FREE, null, null];
      if (l[0] !== st || l[1] !== by || l[2] !== ord) replay++;
      if (st === SOLD) r.sold++;
      else if (st === HELD) r.held++;
      else { r.free++; if (spare(id, seat)) r.freeSpare++; }
    });
  }
  const ticketSeats = new Map();
  for (const t of tickets) {
    const k = `${t.section}-${t.seat}`;
    ticketSeats.set(k, [...(ticketSeats.get(k) ?? []), t]);
  }
  r.tickets = tickets.length;
  r.ticketDup = [...ticketSeats.values()].filter((l) => l.length > 1).length;
  let ticketMismatch = 0;
  for (const [id, s] of Object.entries(truth))
    s.seats.forEach(([st, by, ord], seat) => {
      const t = ticketSeats.get(`${id}-${seat}`);
      if (st === SOLD && !(t?.length === 1 && t[0].order_id === ord && t[0].buyer === by)) ticketMismatch++;
      if (st !== SOLD && t) ticketMismatch++;
    });
  Object.assign(r, { soldTwice, badTransitions, replay, ticketMismatch });

  // 2. The ledger: each charge is one confirmed order or one refund.
  let chargeToTicket = 0, chargeRefunded = 0, chargeUnmatched = 0, refundedButSold = 0, soldUnpaid = 0, amountMismatch = 0;
  for (const e of ledger.values()) {
    if (!e.charge_id) continue;
    const o = orders.get(e.key);
    if (e.state === "refunded") {
      chargeRefunded++;
      if (o?.state === "sold") refundedButSold++;
    } else if (o?.state === "sold") {
      chargeToTicket++;
      const tix = tickets.filter((t) => t.section === o.section && t.order_id === o.order);
      if (o.amount !== e.amount || tix.length !== o.seats.length || tix.some((t) => t.charge_id !== e.charge_id)) amountMismatch++;
    } else chargeUnmatched++;
  }
  for (const o of orders.values()) if (o.state === "sold" && ledger.get(o.key)?.state !== "charged") soldUnpaid++;
  // No double charges: no seat is paid for by two unrefunded charges, and
  // no bot pays for more than one order. Repeats are requests with a key
  // that was already charged, answered with that charge.
  const paidSeats = new Set();
  let seatPaidTwice = 0, botPaidTwice = 0;
  const paidPerBuyer = new Map();
  for (const e of ledger.values()) {
    if (e.state !== "charged") continue;
    const o = orders.get(e.key);
    for (const seat of o?.seats ?? []) {
      const k = `${o.section}-${seat}`;
      if (paidSeats.has(k)) seatPaidTwice++;
      paidSeats.add(k);
    }
    paidPerBuyer.set(e.buyer, (paidPerBuyer.get(e.buyer) ?? 0) + 1);
  }
  for (const [buyer, n] of paidPerBuyer) if (isBot(buyer) && n > 1) botPaidTwice++;
  const P = providerStats();
  Object.assign(r, { charges: P.charged, chargeToTicket, chargeRefunded, chargeUnmatched, refundedButSold, soldUnpaid, amountMismatch,
    seatPaidTwice, botPaidTwice, chargeRequests: P.requests, repeats: P.repeats, inUse: P.inUse, slowCharged: P.slowCharged,
    errors503: P.errors, declines: P.declines, processingFailures: P.failures, refundRequests: P.refundRequests, refundErrors: P.refundErrors,
    gross: P.gross, refundedAmount: P.refundedAmount, net: P.net });

  // 3. No hold leaked: every order is sold or released; no seat is held.
  const byState = {};
  for (const o of orders.values()) byState[o.state] = (byState[o.state] ?? 0) + 1;
  r.orderStates = byState;
  r.heldOrders = byState.held ?? 0;

  // 4. Every saga finished, with a result that matches its order.
  const results = {};
  let unfinished = 0, resultMismatch = 0, sagaMissing = 0, sagaMissingBad = 0;
  for (const key of keys) {
    const s = sagas.get(key), o = orders.get(key);
    if (s.status === "missing") {
      // A hold whose saga never started (the worker died between the two):
      // acceptable only if the alarm released it and nothing was charged.
      sagaMissing++;
      if (o?.state !== "released" || ledger.get(key)?.charge_id) sagaMissingBad++;
      continue;
    }
    if (s.status !== "complete") { unfinished++; results[s.status] = (results[s.status] ?? 0) + 1; continue; }
    const res = s.output?.result;
    results[res] = (results[res] ?? 0) + 1;
    if (!o) { resultMismatch++; continue; }
    if ((res === "confirmed") !== (o.state === "sold")) resultMismatch++;
    if (res === "confirmed" && s.output.amount !== o.amount) resultMismatch++;
    const e = ledger.get(key);
    if (res !== "confirmed" && e?.charge_id && e.state !== "refunded") resultMismatch++;
  }
  Object.assign(r, { results, unfinished, resultMismatch, sagaMissing, sagaMissingBad });

  // 5. Views agree with storage: every bot view, caught up on its own.
  state.verify.step = "waiting for every view to catch up on its own";
  const current = (c) => c.synced && c.v === truth[c.section].v;
  if (!(await until(() => views.every((v) => v.every(current)), 20_000))) timeouts.push("views catching up");
  let divergent = 0, stuck = 0, violations = 0;
  for (const v of views)
    for (const c of v) {
      violations += c.violations.length;
      const s = truth[c.section];
      if (!current(c)) { stuck++; continue; }
      if (s.seats.some(([st, by], i) => c.st[i] !== st || c.by[i] !== by)) divergent++;
    }
  Object.assign(r, { views: views.length * SECTIONS.length, divergent, stuck, violations });

  // 6. Buyers agree with storage: the tickets each bot got in its saga's
  //    output are exactly the seats storage gives it. Counted over the
  //    bots that hold or were told about any seat.
  const owned = new Map();
  for (const [id, s] of Object.entries(truth)) s.seats.forEach(([st, by], seat) => { if (st === SOLD) owned.set(by, [...(owned.get(by) ?? []), `${id}-${seat}`]); });
  let buyerMismatch = 0, buyersHolding = 0;
  for (const b of buyers) {
    const told = [...b.tickets].sort().join(","), has = [...(owned.get(b.name) ?? [])].sort().join(",");
    if (!told && !has) continue;
    buyersHolding++;
    if (told !== has) buyerMismatch++;
  }
  Object.assign(r, { buyerMismatch, buyersHolding });

  // 7. Revenue: the dashboard's number (the sections' totals) = the ledger,
  //    net of refunds = the ticket table.
  await sleep(1000);
  r.dashboardRevenue = state.stats.revenue;
  r.storageRevenue = Object.values(truth).reduce((n, s) => n + s.revenue, 0);
  r.ticketRevenue = tickets.reduce((n, t) => n + t.price, 0);
  r.revenueOk = r.dashboardRevenue === P.net && r.storageRevenue === P.net && r.ticketRevenue === P.net;

  // 8. The person: their page's view equals storage, and an armed mid-charge
  //    kill was followed by a repeat from another node, answered with the
  //    same charge.
  r.humanView = humanViewCheck(truth);
  const m = state.midCharge;
  // An armed kill must have fired: the charge arrived, its sending node was
  // found and killed, and a repeat with the same key came from another node
  // and got the same charge. Armed and never fired fails too.
  r.midCharge = state.armedEver ? {
    armed: true, fired: !!m, key: m?.key ?? null, charge: m?.charge_id ?? null, node: m?.node ?? null, killed: !!m?.killed,
    repeatFrom: m?.repeat?.from ?? null, repeatCharge: m?.repeat?.charge_id ?? null,
  } : null;
  const midChargeOk = !state.armedEver || !!(m && m.node && m.killed && m.repeat && m.repeat.from && m.repeat.from !== m.node && m.repeat.charge_id === m.charge_id);
  const humanViewOk = !state.human || (r.humanView && r.humanView.equal === r.humanView.sections && !r.humanView.violations);

  Object.assign(r, {
    kills: state.kills,
    failovers: Object.values(state.sections).reduce((n, t) => n + (t.failovers ?? 0), 0),
    killLog: state.killLog ?? [],
    // Nodes that fenced themselves (their lease lapsed) and were restarted.
    fences: fences.map((f) => ({ node: f.node, kind: f.kind, code: f.code, atS: Math.round((f.at - state.sale.at) / 1000) })),
    audit: { ...audit },
    human: state.human ? { buyer: state.human.buyer, key: state.human.key, result: state.human.output?.result ?? state.human.status, charges: state.human.log } : null,
    timeouts,
    seconds: Math.round((Date.now() - t0) / 1000),
  });
  r.checks = {
    neverOversold: !soldTwice && !badTransitions && !replay && !r.ticketDup && !ticketMismatch && !audit.soldTwice && !audit.badTransitions && !audit.rolledBack,
    chargesAccounted: chargeToTicket + chargeRefunded === P.charged && !chargeUnmatched && !refundedButSold && !soldUnpaid && !amountMismatch && !audit.unpaid && !audit.refundedSold,
    noDoubleCharge: !seatPaidTwice && !botPaidTwice,
    noHoldLeaked: !r.heldOrders && !r.held,
    sagasFinished: !unfinished && !resultMismatch && !sagaMissingBad,
    viewsAgree: !divergent && !stuck && !violations && !buyerMismatch,
    revenue: r.revenueOk,
    humanView: humanViewOk,
    midCharge: !!midChargeOk,
    noTimeouts: !timeouts.length,
  };
  r.ok = Object.values(r.checks).every(Boolean);
  state.verify = r;
  event(r.ok
    ? `verified: ${r.sold} seats sold once each, ${P.charged} charges = ${chargeToTicket} tickets + ${chargeRefunded} refunds, $${P.net.toLocaleString()} = dashboard`
    : `verification FAILED: ${JSON.stringify(r.checks)}`, r.ok ? "good" : "bad");
  return r;
}

// ----- kills ----------------------------------------------------------------------

async function kill(node, why = "") {
  node.proc.kill("SIGKILL");
  const at = Date.now();
  state.nodes[node.id].killed = true;
  state.nodes[node.id].started = false;
  state.kills++;
  state.failover = { node: node.id, at, done: null, sections: SECTIONS.filter((s) => state.sections[s].owner === node.id), inflight: state.orders.inflight };
  event(`kill -9 node ${node.id}${why ? ` (${why})` : ""}: ${state.failover.sections.length} sections lose their owner, ${state.orders.inflight} checkouts in flight`, "bad");
  // Which running sagas the dead node owned: their ownership records still
  // name it until someone takes them over (read from the bucket).
  try {
    const running = [...botOrders.values()].filter((o) => !o.result && o.started < at).map((o) => o.key);
    if (state.human && !state.human.final) running.push(state.human.key);
    const recs = await pool(running, 16, (key) => ownRecord(`workflow/checkout/${key}`));
    let owned = 0, human = false;
    running.forEach((key, i) => {
      if (recs[i]?.node === node.id) { owned++; if (key === state.human?.key) human = true; }
    });
    state.failover.sagas = owned;
    state.killLog = [...(state.killLog ?? []), { node: node.id, why, sections: state.failover.sections.length, inflight: state.failover.inflight, sagasOnNode: owned, human }];
    event(`${owned} of those checkouts were running on node ${node.id}${human ? `, ${state.human.buyer}'s among them` : ""}`, "bad");
  } catch (e) {
    event(`could not list sagas: ${e.message}`, "bad");
  }
}

// ----- dashboard server -----------------------------------------------------------

const file = (p) => readFileSync(join(here, p));
createServer(async (req, res) => {
  const url = new URL(req.url, "http://x");
  const json = (v) => { res.writeHead(200, { "content-type": "application/json" }); res.end(JSON.stringify(v)); };
  const send = (type, body) => { res.writeHead(200, { "content-type": type }); res.end(body); };
  const node = NODES.find((n) => n.id === url.searchParams.get("node"));
  switch (url.pathname) {
    case "/": return send("text/html; charset=utf-8", file("dash.html"));
    case "/seatmap-client.js": return send("text/javascript", file("../public/seatmap-client.js"));
    case "/venue.js": return send("text/javascript", file("../public/venue.js"));
    case "/state": return json({ ...state, now: Date.now() });
    case "/venue": return json(venue);
    case "/ledger": return json({ entries: [...ledger.values()], stats: providerStats() });
    case "/rush": rush(); return json({ ok: true });
    case "/close": closeDoors(); return json({ ok: true });
    case "/arm":
      state.armed = true;
      state.armedEver = true;
      event("armed: the next charge from a person is held, and its node killed", "info");
      return json({ ok: true });
    case "/kill":
      if (!node) break;
      await kill(node);
      return json({ ok: true, node: node.id });
    case "/start":
      if (!node) break;
      startNode(node);
      state.nodes[node.id].killed = false;
      state.nodes[node.id].started = true;
      event(`node ${node.id} started`, "good");
      return json({ ok: true });
    case "/settled": return json({ settled: await settled() });
    case "/verify":
      try {
        return json(await verify());
      } catch (e) {
        state.verify = { ok: false, error: String(e?.stack ?? e) };
        event(`verification could not finish: ${e}`, "bad");
        return json(state.verify);
      }
    case "/human-view": {
      // [{section, v, synced, h, violations}] from window.tickets.view();
      // verify compares it with storage.
      let body = "";
      for await (const chunk of req) body += chunk;
      state.humanView = { at: Date.now(), view: JSON.parse(body) };
      return json({ ok: true, sections: state.humanView.view.length });
    }
    case "/debug":
      return json({
        buyers: buyers.filter((b) => !b.done).slice(0, 20).map((b) => ({ name: b.name, n: b.n })),
        inflight: [...botOrders.values()].filter((o) => !o.result).slice(0, 30),
        views: views.map((v) => v.map((c) => ({ s: c.section, v: c.v, synced: c.synced, open: c.open }))),
      });
  }
  res.writeHead(404).end();
}).listen(PORT, "127.0.0.1", () => console.log(`dashboard on http://127.0.0.1:${PORT}`));
