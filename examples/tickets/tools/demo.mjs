#!/usr/bin/env node
// The ticket drop demo: local S3, three cytra nodes behind a front door, a
// mock payment provider, and thousands of bot buyers rushing Orbit Hall's
// 516 seats (12 section cells). You kill nodes while they check out. At the
// end, `verify` proves no seat was sold twice, every charge is a ticket or
// a refund, no hold leaked, every saga finished, and every view agrees.
//
//   cargo build -p cytra --release
//   (cd examples/tickets && cargo build --release --target wasm32-wasip2)
//   node examples/tickets/tools/demo.mjs [--buyers 2000] [--arrival 20]
//
// Dashboard: http://127.0.0.1:9500 (?stage for the 1400x1080 recording
// layout). The app, through the front door: http://127.0.0.1:8500/?user=you.
// Control over HTTP:
//   POST /rush               open the doors: the buyers arrive
//   POST /kill?node=b        kill -9 a node (node=human: the node running the
//                            person's checkout, or else owning their section)
//   POST /start?node=b       start it again
//   POST /verify             wait for the sale to settle, then check everything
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
const ARRIVAL_S = num("arrival", 25);        // the buyers arrive over this long; a fifth in the first 3 s
const BOT_HOLD_MS = num("hold", 30_000);     // how long a bot's seats are held
const TYPE_MS = [num("type-min", 2000), num("type-max", 12_000)]; // a bot typing its card number
const ABANDON = num("abandon", 0.06);        // bots that never pay
const DECLINE = num("decline", 0.08);        // cards the provider declines
const TIMEOUTS = num("timeouts", 0.10);      // charge requests that time out (half of them after charging)
const ERRORS = num("errors", 0.05);          // charge requests answered 503
const HUMAN_FIRST = args["human-first"] ?? "timeout"; // a person's first charge attempt: timeout | ok
const LEASE_MS = num("lease", 3000);         // node leases (the failover time is about this plus 1-2 s)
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

function startNode(n) {
  n.proc = run(n.id, [
    "node", "--node-id", n.id, "--data-dir", join(STATE, n.id),
    "--listen", `127.0.0.1:${n.port}`, "--internal-listen", `127.0.0.1:${n.port + 1}`,
  ]);
  n.url = `http://127.0.0.1:${n.port}`;
}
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
  sale: { open: false, at: null, soldOutAt: null },
  orders: { started: 0, inflight: 0, confirmed: 0, declined: 0, expired: 0, failed: 0, abandoned: 0, lost: 0, taken: 0, retriedPosts: 0 },
  buyers: { total: BUYERS, arrived: 0, withTickets: 0, gaveUp: 0 },
  provider: null,
  verify: null,
  failover: null,
  kills: 0,
  human: null,
  config: { lease: LEASE_MS, hold: BOT_HOLD_MS, decline: DECLINE, timeouts: TIMEOUTS, errors: ERRORS, abandon: ABANDON },
};
const event = (text, kind = "info") => {
  state.events.push({ at: Date.now(), text, kind });
  if (state.events.length > 80) state.events.shift();
  console.log(text);
};

// A cell's ownership record, read from the bucket (local-s3 checks no
// signatures). `cytra cells` would do, but it lists every key under cells/.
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
          event(`section ${id}: ${t.owner} → ${node}, epoch ${epoch} (${takeover ? "owner dead" : "rebalance, no kill"})`, "move");
        }
        t.owner = node ?? t.owner;
        t.epoch = epoch;
      });
      const f = state.failover;
      if (f && !f.done && f.sections.every((x) => state.sections[x].owner !== f.node)) {
        f.done = Date.now();
        state.failoverLog = [...(state.failoverLog ?? []), { node: f.node, sections: f.sections.length, s: (f.done - f.at) / 1000 }];
        event(`${f.sections.length} sections of node ${f.node} have new owners, ${((f.done - f.at) / 1000).toFixed(1)} s after the kill`, "good");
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
        Object.assign(state.sections[id], { sold: s.sold, held: s.held, revenue: s.revenue });
      } catch {}
    }));
    const all = Object.values(state.sections);
    state.stats = { sold: all.reduce((n, s) => n + s.sold, 0), held: all.reduce((n, s) => n + s.held, 0), revenue: all.reduce((n, s) => n + s.revenue, 0) };
    if (state.sale.open && !state.sale.soldOutAt && state.stats.sold >= TOTAL - SPARE) {
      state.sale.soldOutAt = Date.now();
      event(`sold out: ${state.stats.sold} seats in ${((Date.now() - state.sale.at) / 1000).toFixed(1)} s`, "good");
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

const upstream = new Agent({ keepAlive: true, maxSockets: 256 });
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

// A card processor with idempotency keys. Each key is charged at most once:
// a repeat gets the first charge back. A refund of a key that was never
// charged voids it, so a late charge for it is refused. Faults are injected
// per request: 503s (nothing charged), and timeouts, where the provider
// holds the answer past the client's 1.5 s timeout; half of the timeouts
// charge the card first, so the client cannot tell which happened.
const ledger = new Map();   // key -> { key, order, buyer, card, amount, state, charge_id, attempts, ... }
const pay = { requests: 0, repeats: 0, timeouts: 0, timeoutsCharged: 0, errors: 0, declines: 0, refundRequests: 0, refunds: 0, voids: 0 };
let chargeSeq = 0;
const hash = (s) => { let h = 0x811c9dc5; for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 0x01000193) >>> 0; return h; };

function providerStats() {
  let charged = 0, gross = 0, refunded = 0, refundedAmount = 0;
  for (const e of ledger.values()) {
    if (e.charge_id) { charged++; gross += e.amount; }
    if (e.state === "refunded") { refunded++; refundedAmount += e.amount; }
  }
  return { ...pay, keys: ledger.size, charged, gross, refunded, refundedAmount, net: gross - refundedAmount, retries: pay.requests - [...ledger.values()].filter((e) => e.attempts > 0).length };
}

createServer(async (req, res) => {
  const json = (status, v) => { res.writeHead(status, { "content-type": "application/json" }); res.end(JSON.stringify(v)); };
  if (req.method === "GET" && req.url === "/ledger") return json(200, { entries: [...ledger.values()], stats: providerStats() });
  let raw = "";
  for await (const c of req) raw += c;
  const key = req.headers["idempotency-key"];
  if (!key) return json(400, { reason: "an Idempotency-Key header is required" });
  const body = JSON.parse(raw || "{}");
  await sleep(rand(40, 220));
  const e = ledger.get(key) ?? { key, order: body.order, buyer: body.buyer, card: body.card, amount: body.amount, state: "new", attempts: 0, log: [] };
  ledger.set(key, e);
  if (req.url === "/charges") {
    pay.requests++;
    e.attempts++;
    const human = !isBot(body.buyer);
    let fault = null;
    if (human && e.attempts === 1 && HUMAN_FIRST === "timeout") fault = "timeout-charged";
    else if (!human) {
      const r = Math.random();
      if (r < ERRORS) fault = "error";
      else if (r < ERRORS + TIMEOUTS) fault = Math.random() < 0.5 ? "timeout-charged" : "timeout";
    }
    e.log.push({ at: Date.now(), op: "charge", fault });
    if (fault === "error") { pay.errors++; return json(503, { reason: "try again" }); }
    if (fault === "timeout") { pay.timeouts++; await sleep(4000); return json(503, { reason: "gave up" }); }
    if (e.state === "voided" || e.state === "refunded") return json(409, { reason: e.state });
    if (e.state === "declined") return json(402, { reason: "card declined" });
    if (e.charge_id) {
      // A repeat (a retry after a timeout, or a new owner re-running the step).
      pay.repeats++;
    } else if (!human && (hash(body.card ?? key) % 1000) < DECLINE * 1000) {
      e.state = "declined";
      pay.declines++;
      return json(402, { reason: "card declined" });
    } else {
      Object.assign(e, { state: "charged", charge_id: `ch_${(++chargeSeq).toString().padStart(5, "0")}`, amount: body.amount, charged_at: Date.now() });
    }
    if (fault === "timeout-charged") { pay.timeouts++; pay.timeoutsCharged++; await sleep(4000); }
    return json(200, { charge_id: e.charge_id, amount: e.amount, status: "paid" });
  }
  if (req.url === "/refunds") {
    pay.refundRequests++;
    e.log.push({ at: Date.now(), op: "refund" });
    if (e.state === "charged") { e.state = "refunded"; e.refunded_at = Date.now(); pay.refunds++; }
    else if (e.state === "new") { e.state = "voided"; pay.voids++; }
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
// provider's attempts for its key.
function watchHuman(section, [seat, st, by, ord]) {
  if (!by || isBot(by) || !ord) return;
  if (state.human?.order !== ord) {
    state.human = { buyer: by, order: ord, section, seats: [], status: null, at: Date.now() };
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
        const r = await viaDoor(`/api/orders/${h.order}`, 3000);
        if (h.status !== r.status) event(`${h.buyer}'s checkout: ${r.status}${r.output?.result ? ` (${r.output.result})` : ""}`, "human");
        h.status = r.status;
        h.output = r.output;
        if (r.status === "complete" || r.status === "errored") h.final = true;
      } catch {}
      const e = ledger.get(h.order);
      h.attempts = e?.attempts ?? 0;
      h.faults = e?.log.filter((l) => l.fault).map((l) => l.fault) ?? [];
      h.charged = !!e?.charge_id;
      h.ledgerState = e?.state ?? null;
    }
    await sleep(400);
  }
}

// ----- buyers -------------------------------------------------------------------

const http = new Agent({ keepAlive: true, maxSockets: 192 });
function call(method, path, body, ms = 15_000) {
  return new Promise((ok, fail) => {
    const data = body ? JSON.stringify(body) : null;
    const r = httpRequest({ host: "127.0.0.1", port: DOOR_PORT, method, path, agent: http, timeout: ms,
      headers: data ? { "content-type": "application/json", "content-length": Buffer.byteLength(data) } : {} }, (res) => {
      let raw = "";
      res.on("data", (c) => (raw += c));
      res.on("end", () => { let json = null; try { json = JSON.parse(raw); } catch {} ok({ status: res.statusCode, json, raw }); });
      res.on("error", fail);
    });
    r.on("timeout", () => r.destroy(new Error("timeout")));
    r.on("error", fail);
    r.end(data);
  });
}

// Every order any bot started: id -> { buyer, section, seats, amount, result, ... }.
const botOrders = new Map();
const buyers = Array.from({ length: BUYERS }, (_, i) => ({
  name: `fan${String(i + 1).padStart(4, "0")}`,
  view: views[i % WATCHERS],
  want: [1, 2, 2, 3, 3, 4, 4, 4][Math.floor(Math.random() * 8)],
  tier: Math.random(),   // < 0.25 floor, < 0.65 lower bowl, else anywhere
  n: 0,
  tickets: [],          // seats from confirmed orders, as the bot was told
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

/** Nothing left: no free seat (but the spare ones) and nothing held, in a synced view. */
function soldOut(view) {
  return view.every((c) => c.synced && [...c.st].every((st, i) => st === SOLD || (st === FREE && spare(c.section, i))));
}

async function retrying(fn, o) {
  for (let tries = 0; ; tries++) {
    try {
      const r = await fn();
      if (r.status < 500) return r;
    } catch {}
    if (tries) state.orders.retriedPosts++;
    await sleep(Math.min(300 * (tries + 1), 2000));
    if (o) o.retries = (o.retries ?? 0) + 1;
  }
}

async function buyer(b) {
  const at = Math.random() < 0.2 ? rand(0, 3000) : rand(0, ARRIVAL_S * 1000);
  await sleep(at);
  state.buyers.arrived++;
  let fails = 0;
  while (!b.done) {
    if (soldOut(b.view)) { b.done = true; b.gaveUp = true; state.buyers.gaveUp++; return; }
    // Everyone tries on arrival; after that most of the crowd only watches,
    // and a few of those who see free seats try again.
    const pick = b.n === 0 || Math.random() < 0.15 ? choose(b) : null;
    if (!pick) { await sleep(rand(400, 1400)); continue; }
    const order = `o-${b.name}-${++b.n}`;
    const o = { order, buyer: b.name, section: pick.section, seats: pick.seats, amount: pick.price * pick.seats.length, started: Date.now() };
    const r = await retrying(() => call("POST", "/api/checkout", { order, buyer: b.name, section: pick.section, seats: pick.seats, hold_ms: BOT_HOLD_MS }), o);
    if (r.status === 409) { state.orders.taken++; await sleep(rand(1000, 3000)); continue; }
    if (r.status !== 202 && r.status !== 200) { event(`${b.name}: checkout answered ${r.status} ${r.raw.slice(0, 120)}`, "bad"); await sleep(1000); continue; }
    // 200: a resend of an order whose hold already ended (the first answer
    // was lost and the hold expired meanwhile). Nothing is in flight.
    if (r.status === 200 && r.json?.hold?.t === "released") {
      botOrders.set(order, { ...o, result: "lost", reason: r.json.hold.reason });
      state.orders.started++;
      state.orders.lost++;
      continue;
    }
    botOrders.set(order, o);
    state.orders.started++;
    state.orders.inflight++;
    // Type the card number, or walk away.
    const abandon = Math.random() < ABANDON;
    if (!abandon) {
      await sleep(rand(...TYPE_MS));
      o.paid = Date.now();
      const p = await retrying(() => call("POST", `/api/orders/${order}/pay`, { card: `tok_${b.name}_${b.n}` }));
      // 409: the hold ran out first (the saga ended); 404: no saga (the
      // worker died between the hold and the start). Both end as released.
      if (p.status !== 202) event(`${b.name}: pay answered ${p.status} ${p.raw.slice(0, 120)}`, [409, 404].includes(p.status) ? "info" : "bad");
    }
    // Watch the seats on the seat map until they stop being held for this
    // order (sold, or back on sale), then ask the saga how it ended.
    const si = SECTIONS.indexOf(o.section);
    const until = Date.now() + BOT_HOLD_MS + 5000;
    while (Date.now() < until && o.seats.some((s) => b.view[si].st[s] === HELD && b.view[si].ord[s] === order)) await sleep(400);
    for (;;) {
      try {
        const s = await call("GET", `/api/orders/${order}`, null, 5000);
        if (s.status !== 200) continue;
        o.status = s.json.status;
        if (s.json.status === "complete" || s.json.status === "errored" || s.json.status === "terminated") {
          o.output = s.json.output;
          o.result = s.json.output?.result ?? s.json.status;
          break;
        }
      } catch {}
      await sleep(rand(1200, 2000));
    }
    state.orders.inflight--;
    const res = o.result;
    if (res === "confirmed") {
      state.orders.confirmed++;
      b.tickets.push(...o.seats.map((seat) => `${o.section}-${seat}`));
      b.done = true;
      state.buyers.withTickets++;
      return;
    }
    if (res === "declined") state.orders.declined++;
    else if (res === "expired") state.orders.expired++;
    else if (res === "payment-failed") state.orders.failed++;
    else if (res === "abandoned") { state.orders.abandoned++; b.done = true; return; }
    else if (res === "lost") state.orders.lost++;
    else event(`${b.name}: order ${order} ended ${res}`, "bad");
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

// ----- live audit ---------------------------------------------------------------

// While the sale runs: read every section's log (it only grows) and check
// each seat's history. A seat goes free -> held -> sold or held -> free, and
// sold is final, so a seat sold twice shows up as a sold seat changing. And
// every sold order must be paid for in the provider's ledger, never
// refunded: the saga confirms only after a charge, and refunds only orders
// it did not confirm.
const audit = { seats: 0, soldTwice: 0, badTransitions: 0, unpaid: 0, refundedSold: 0, checked: 0, at: 0 };
const logs = Object.fromEntries(SECTIONS.map((s) => [s, { after: 0, last: new Map(), soldBy: new Map() }]));
async function auditLoop() {
  for (;;) {
    await sleep(2000);
    let unreachable = 0;
    await Promise.all(SECTIONS.map(async (id) => {
      const L = logs[id];
      try {
        for (;;) {
          const page = await viaDoor(`/api/sections/${id}/log?after=${L.after}&limit=5000`, 6000);
          for (const [seq, seat, st, order] of page.log) {
            const was = L.last.get(seat) ?? FREE;
            if (was === SOLD) audit.soldTwice++;
            else if (!["0>1", "1>2", "1>0"].includes(`${was}>${st}`)) audit.badTransitions++;
            if (st === SOLD) L.soldBy.set(seat, order);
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
      for (const order of L.soldBy.values()) {
        checked++;
        const e = ledger.get(order);
        if (!e?.charge_id) unpaid++;
        else if (e.state === "refunded") refundedSold++;
      }
    Object.assign(audit, { seats: checked, unpaid, refundedSold, unreachable, at: Date.now() });
    if (audit.soldTwice || audit.badTransitions || unpaid || refundedSold) event(`audit: ${audit.soldTwice} sold twice, ${unpaid} unpaid, ${refundedSold} refunded but sold`, "bad");
  }
}
state.audit = audit;

setInterval(() => { state.provider = providerStats(); }, 500);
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

async function readSections() {
  const out = {};
  for (const id of SECTIONS) {
    const st = await viaDoor(`/api/sections/${id}/state`);
    const log = [];
    for (let after = 0; ;) {
      const page = await viaDoor(`/api/sections/${id}/log?after=${after}&limit=5000`);
      log.push(...page.log);
      if (!page.more) break;
      after = page.log.at(-1)[0];
    }
    out[id] = { ...st, log };
  }
  return out;
}

async function verify() {
  const timeouts = [];
  state.verify = { running: true, step: "waiting for the buyers to finish" };
  event("verify: waiting for the sale to settle", "info");
  if (!state.sale.open) rush();
  // The sale settles: every bot done, nothing in flight, no seat held.
  if (!(await until(() => buyers.every((b) => b.done) && state.orders.inflight === 0, 180_000))) timeouts.push("buyers finishing");
  state.verify.step = "waiting for every hold to end";
  if (!(await until(async () => { try { const s = await readSections(); return Object.values(s).every((x) => x.held === 0); } catch { return false; } }, 60_000))) timeouts.push("holds ending");
  // A person's checkout still running, let it finish too.
  if (state.human && !state.human.final) await until(() => state.human.final, 60_000);

  state.verify.step = "reading sections, logs, tickets, the ledger and every saga";
  const truth = await readSections();
  const tickets = (await viaDoor("/api/tickets")).tickets;
  const orders = new Map();   // every order in any section
  for (const [id, s] of Object.entries(truth)) for (const o of s.orders) orders.set(o.order, { ...o, section: id });
  const ids = [...new Set([...orders.keys(), ...botOrders.keys()])];
  const sagas = new Map();
  await pool(ids, 24, async (id) => {
    for (let i = 0; i < 20; i++) {
      try {
        const r = await fetch(`${state.door}/api/orders/${id}`, { signal: AbortSignal.timeout(8000) });
        if (r.status === 404) { sagas.set(id, { status: "missing" }); return; }
        if (r.ok) { sagas.set(id, await r.json()); return; }
      } catch {}
      await sleep(500);
    }
    sagas.set(id, { status: "unreachable" });
  });

  state.verify.step = "checking";
  const r = { seats: TOTAL, sold: 0, held: 0, free: 0, orders: orders.size, sagas: ids.length };
  // 1. Never oversold: in each log a seat is sold at most once; in storage,
  //    sold seats belong to sold orders; in the ticket table, at most once.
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
      if (st === SOLD) r.sold++; else if (st === HELD) r.held++; else r.free++;
    });
  }
  const ticketSeats = new Map();
  for (const t of tickets) {
    const k = `${t.section}-${t.seat}`;
    ticketSeats.set(k, [...(ticketSeats.get(k) ?? []), t]);
  }
  r.tickets = tickets.length;
  r.ticketDup = [...ticketSeats.values()].filter((l) => l.length > 1).length;
  // Tickets = sold seats, with the same order and buyer.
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
      const tix = tickets.filter((t) => t.order_id === e.key);
      if (o.amount !== e.amount || tix.length !== o.seats.length || tix.some((t) => t.charge_id !== e.charge_id)) amountMismatch++;
    } else chargeUnmatched++;
  }
  for (const o of orders.values()) if (o.state === "sold" && !(ledger.get(o.order)?.charge_id && ledger.get(o.order).state === "charged")) soldUnpaid++;
  // No double charges: one charge per key by construction of the provider;
  // the business check is that no buyer paid for more orders than it holds
  // and no seat is paid for twice.
  const paidSeats = new Map();
  let seatPaidTwice = 0, botPaidTwice = 0;
  const paidPerBuyer = new Map();
  for (const e of ledger.values()) {
    if (e.state !== "charged") continue;
    const o = orders.get(e.key);
    for (const seat of o?.seats ?? []) {
      const k = `${o.section}-${seat}`;
      if (paidSeats.has(k)) seatPaidTwice++;
      paidSeats.set(k, e.key);
    }
    paidPerBuyer.set(e.buyer, (paidPerBuyer.get(e.buyer) ?? 0) + 1);
  }
  for (const [buyer, n] of paidPerBuyer) if (isBot(buyer) && n > 1) botPaidTwice++;
  const P = providerStats();
  Object.assign(r, { charges: P.charged, chargeToTicket, chargeRefunded, chargeUnmatched, refundedButSold, soldUnpaid, amountMismatch,
    seatPaidTwice, botPaidTwice, chargeRequests: P.requests, repeats: P.repeats, timeouts: P.timeouts, timeoutsCharged: P.timeoutsCharged,
    errors503: P.errors, declines: P.declines, voids: P.voids, gross: P.gross, refundedAmount: P.refundedAmount, net: P.net });

  // 3. No hold leaked: every order is sold or released; no seat is held.
  const byState = {};
  for (const o of orders.values()) byState[o.state] = (byState[o.state] ?? 0) + 1;
  r.orderStates = byState;
  r.heldOrders = byState.held ?? 0;

  // 4. Every saga finished, with a result that matches its order.
  const results = {};
  let unfinished = 0, resultMismatch = 0, missing = 0;
  for (const id of ids) {
    const s = sagas.get(id), o = orders.get(id);
    if (s.status === "missing") {
      // A hold whose saga never started (the worker died between the two):
      // the alarm must have released it.
      missing++;
      if (o?.state !== "released") resultMismatch++;
      continue;
    }
    if (s.status !== "complete") { unfinished++; results[s.status] = (results[s.status] ?? 0) + 1; continue; }
    const res = s.output?.result;
    results[res] = (results[res] ?? 0) + 1;
    if ((res === "confirmed") !== (o?.state === "sold")) resultMismatch++;
    if (res === "confirmed" && s.output.amount !== o.amount) resultMismatch++;
    const e = ledger.get(id);
    if (["expired", "payment-failed"].includes(res) && e?.charge_id && e.state !== "refunded") resultMismatch++;
  }
  Object.assign(r, { results, unfinished, resultMismatch, sagaMissing: missing });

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

  // 6. Buyers agree with storage: what each bot was told it bought is what
  //    storage says it owns, seat for seat.
  const owned = new Map();
  for (const [id, s] of Object.entries(truth)) s.seats.forEach(([st, by], seat) => { if (st === SOLD) owned.set(by, [...(owned.get(by) ?? []), `${id}-${seat}`]); });
  let buyerMismatch = 0;
  for (const b of buyers) {
    const told = [...b.tickets].sort().join(","), has = [...(owned.get(b.name) ?? [])].sort().join(",");
    if (told !== has) buyerMismatch++;
  }
  r.buyerMismatch = buyerMismatch;
  r.buyersWithTickets = buyers.filter((b) => b.tickets.length).length;

  // 7. Revenue: the dashboard's number (the sections' totals) = the ledger,
  //    net of refunds = the ticket table.
  await sleep(1500);
  r.dashboardRevenue = state.stats.revenue;
  r.storageRevenue = Object.values(truth).reduce((n, s) => n + s.revenue, 0);
  r.ticketRevenue = tickets.reduce((n, t) => n + t.price, 0);
  r.revenueOk = r.dashboardRevenue === P.net && r.storageRevenue === P.net && r.ticketRevenue === P.net;

  Object.assign(r, {
    kills: state.kills,
    failovers: Object.values(state.sections).reduce((n, t) => n + (t.failovers ?? 0), 0),
    rebalances: Object.values(state.sections).reduce((n, t) => n + (t.rebalances ?? 0), 0),
    midCheckout: state.killLog ?? [],
    audit: { ...audit }, timeouts,
    human: state.human ? { buyer: state.human.buyer, order: state.human.order, result: state.human.output?.result ?? state.human.status, attempts: state.human.attempts, faults: state.human.faults } : null,
  });
  r.ok = !soldTwice && !badTransitions && !replay && !r.ticketDup && !ticketMismatch && !chargeUnmatched && !refundedButSold && !soldUnpaid &&
    !amountMismatch && !seatPaidTwice && !botPaidTwice && chargeToTicket + chargeRefunded === P.charged && !r.heldOrders && !r.held &&
    !unfinished && !resultMismatch && !divergent && !stuck && !violations && !buyerMismatch && r.revenueOk &&
    !audit.soldTwice && !audit.badTransitions && !audit.unpaid && !audit.refundedSold && !timeouts.length;
  state.verify = r;
  event(r.ok
    ? `verified: ${r.sold} seats sold once each, ${P.charged} charges = ${chargeToTicket} tickets + ${chargeRefunded} refunds, $${P.net.toLocaleString()} = dashboard`
    : `verification FAILED: ${JSON.stringify(r)}`, r.ok ? "good" : "bad");
  return r;
}

// ----- kills ----------------------------------------------------------------------

async function kill(node) {
  node.proc.kill("SIGKILL");
  const at = Date.now();
  state.nodes[node.id].killed = true;
  state.nodes[node.id].started = false;
  state.kills++;
  state.failover = { node: node.id, at, done: null, sections: SECTIONS.filter((s) => state.sections[s].owner === node.id), inflight: state.orders.inflight };
  event(`kill -9 node ${node.id}: ${state.failover.sections.length} sections lose their owner, ${state.orders.inflight} checkouts in flight`, "bad");
  // Which running sagas the dead node owned: their ownership records still
  // name it until someone takes them over (read from the bucket).
  try {
    const running = [...botOrders.values()].filter((o) => !o.result && o.started < at).map((o) => o.order);
    if (state.human && !state.human.final) running.push(state.human.order);
    const recs = await pool(running, 16, (id) => ownRecord(`workflow/checkout/${id}`));
    let owned = 0, human = false;
    running.forEach((id, i) => {
      if (recs[i]?.node === node.id) { owned++; if (id === state.human?.order) human = true; }
    });
    state.failover.sagas = owned;
    state.killLog = [...(state.killLog ?? []), { node: node.id, sections: state.failover.sections.length, inflight: state.failover.inflight, sagasOnNode: owned, human }];
    event(`${owned} of those checkouts were running on node ${node.id}${human ? `, ${state.human.buyer}'s among them` : ""}`, "bad");
  } catch (e) {
    event(`could not list sagas: ${e.message}`, "bad");
  }
}

async function humanNode() {
  const h = state.human;
  if (!h) return null;
  if (!h.final) {
    const rec = await ownRecord(`workflow/checkout/${h.order}`);
    if (rec?.node) return rec.node;
  }
  return state.sections[h.section]?.owner ?? null;
}

// ----- dashboard server -----------------------------------------------------------

const file = (p) => readFileSync(join(here, p));
createServer(async (req, res) => {
  const url = new URL(req.url, "http://x");
  const json = (v) => { res.writeHead(200, { "content-type": "application/json" }); res.end(JSON.stringify(v)); };
  const send = (type, body) => { res.writeHead(200, { "content-type": type }); res.end(body); };
  let nodeId = url.searchParams.get("node");
  if (nodeId === "human") nodeId = await humanNode();
  const node = NODES.find((n) => n.id === nodeId);
  switch (url.pathname) {
    case "/": return send("text/html; charset=utf-8", file("dash.html"));
    case "/seatmap-client.js": return send("text/javascript", file("../public/seatmap-client.js"));
    case "/venue.js": return send("text/javascript", file("../public/venue.js"));
    case "/state": return json({ ...state, now: Date.now() });
    case "/venue": return json(venue);
    case "/ledger": return json({ entries: [...ledger.values()], stats: providerStats() });
    case "/rush": rush(); return json({ ok: true });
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
    case "/verify":
      try {
        return json(await verify());
      } catch (e) {
        state.verify = { ok: false, error: String(e?.stack ?? e) };
        event(`verification could not finish: ${e}`, "bad");
        return json(state.verify);
      }
    case "/human-view": {
      // A browser's own check of its view, posted by the recording script.
      // [{section, v, synced, h, violations}] from window.tickets.view():
      // compared with each section's stored version and seats.
      let body = "";
      for await (const chunk of req) body += chunk;
      const view = JSON.parse(body);
      let equal = 0, violations = 0;
      for (const s of view) {
        violations += s.violations;
        const st = await viaDoor(`/api/sections/${s.section}/state`);
        const h = seatHash(st.seats.map((x) => x[0]), st.seats.map((x) => x[1]));
        if (s.synced && s.v === st.v && s.h === h) equal++;
      }
      state.humanView = { sections: view.length, equal, violations };
      event(`the person's page: ${equal}/${view.length} sections equal storage, ${violations} violations`, equal === view.length && !violations ? "good" : "bad");
      return json(state.humanView);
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
