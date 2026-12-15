#!/usr/bin/env node
// The SaaS demo: Ferrylog on three cytra nodes behind a front door, with a
// mock payment provider and a mock email service as the outside world.
// A signup storm creates hundreds of tenants; each one's billing runs as a
// workflow instance (provision, welcome email, trial, wait for a card,
// charge, renewals). Bots meter usage and add cards at random times; some
// tenants never add one. The provider fails 30% of charges and loses some
// responses after charging. You kill nodes. `verify` checks the
// application against the provider's and the email service's ledgers.
//
//   cargo build -p cytra --release
//   (cd examples/saas && cargo build --release --target wasm32-wasip2)
//   node examples/saas/tools/demo.mjs [--tenants 240] [--signup-ms 120]
//
// Dashboard: http://127.0.0.1:9400 (?stage for the recording layout). The
// app through the front door: http://127.0.0.1:8400. Control over HTTP:
//   POST /signups?on=1|0             the signup storm (on at start unless --idle)
//   POST /kill?node=b[&midcharge=1]  kill -9 a node (midcharge: wait until it runs a charge)
//   POST /start?node=b               start it again
//   POST /verify                     stop the bots, let every workflow finish, check
//   POST /scenario                   the scripted run: storm, two mid-charge kills, verify
//   GET  /state                      everything the dashboard shows, as JSON
import { spawn, execFile } from "node:child_process";
import { createServer, request as httpRequest } from "node:http";
import { mkdirSync, readFileSync, openSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createHmac, randomUUID } from "node:crypto";
import { paymentProvider, emailService } from "./mocks.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const ROOT = resolve(here, "../../..");
const CYTRA = join(ROOT, "target/release/cytra");
const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith("--") ? [...acc, [a.slice(2), all[i + 1]?.startsWith("--") ? "1" : all[i + 1] ?? "1"]] : acc), []),
);
const PORT = Number(args.port ?? 9400);
const DOOR_PORT = Number(args.door ?? 8400);
const S3_PORT = Number(args.s3 ?? 9410);
// The application's vars (examples/saas/cytra.json) name these two ports.
const PAY_PORT = 9401;
const MAIL_PORT = 9402;
const TENANTS = Number(args.tenants ?? 200);
const SIGNUP_MS = Number(args["signup-ms"] ?? 150);    // between two signups in the storm
const CARD_SHARE = Number(args["card-share"] ?? 0.8);  // tenants that add a card in time
const USAGE_MS = Number(args["usage-ms"] ?? 3000);     // mean pause between a tenant's usage posts
const STATE = join(ROOT, `.cytra/saas-demo-${Date.now().toString(36)}`);
const APP = JSON.parse(readFileSync(join(here, "../cytra.json"), "utf8"));
const TRIAL_MS = Number(APP.vars.TRIAL_MS);
const CARD_TIMEOUT_MS = Number(APP.vars.CARD_TIMEOUT_MS);
const PERIOD_MS = Number(APP.vars.PERIOD_MS);
const CYCLES = Number(APP.vars.CYCLES);
const NODES = [
  { id: "a", port: 8411 },
  { id: "b", port: 8421 },
  { id: "c", port: 8431 },
];
const env = {
  ...process.env,
  CYTRA_BUCKET: "s3://saas",
  CYTRA_ENDPOINT: `http://127.0.0.1:${S3_PORT}`,
  CYTRA_REGION: "us-east-1",
  AWS_ACCESS_KEY_ID: "cytra",
  AWS_SECRET_ACCESS_KEY: "cytra-local-secret",
  CYTRA_TTL_MS: "3000",
  ...(args.log ? { RUST_LOG: args.log } : {}),
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const children = new Set();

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

// ----- the outside world ------------------------------------------------------

const payments = paymentProvider({ port: PAY_PORT, fail: Number(args.fail ?? 0.3), lost: Number(args.lost ?? 0.05) });
const email = emailService({ port: MAIL_PORT });

// ----- the fleet ------------------------------------------------------------

mkdirSync(STATE, { recursive: true });
console.log(`state in ${STATE}`);
// The bucket keeps objects in memory: with three nodes flushing follower
// writes to this machine's disk, a file-backed local S3 can stall for
// seconds, longer than a 3 s lease survives. (The S3 process is never
// killed in this demo; the nodes are.)
run("s3", ["s3", "--memory", "--data", join(STATE, "s3"), "--listen", `127.0.0.1:${S3_PORT}`, "--create-bucket", "saas"]);
await sleep(500);
await cytra(["deploy", "examples/saas", "--no-build"]);

function startNode(n) {
  n.proc = run(n.id, [
    "node", "--node-id", n.id, "--data-dir", join(STATE, n.id),
    "--listen", `127.0.0.1:${n.port}`, "--internal-listen", `127.0.0.1:${n.port + 1}`,
  ]);
  n.url = `http://127.0.0.1:${n.port}`;
}
for (const n of NODES) startNode(n);
await Promise.all(NODES.map((n) => waitHttp(`http://127.0.0.1:${n.port + 1}/healthz`)));
console.log(await cytra(["d1", "migrations", "apply", "DB", "--path", "examples/saas"]));
console.log(`fleet up: ${NODES.map((n) => `${n.id}=${n.url}`).join(" ")}`);

// ----- tenants the bots sign up ---------------------------------------------

const ADJ = ["Amber", "Brisk", "Cobalt", "Dapper", "Ember", "Fable", "Granite", "Harbor", "Indigo", "Juniper", "Kestrel", "Lumen",
  "Maple", "Nimbus", "Onyx", "Pebble", "Quartz", "Russet", "Saffron", "Tundra", "Umber", "Velvet", "Willow", "Zephyr"];
const NOUN = ["Analytics", "Bakery", "Cycles", "Dental", "Freight", "Games", "Health", "Labs", "Media", "Optics", "Robotics",
  "Studio", "Travel", "Ventures", "Works", "Logistics", "Foods", "Audio", "Clinic", "Tools"];
const rnd = (a, b) => a + Math.random() * (b - a);
const bots = [];
for (let i = 0; i < TENANTS; i++) {
  const id = `org-${String(i + 1).padStart(3, "0")}`;
  const name = `${ADJ[i % ADJ.length]} ${NOUN[Math.floor(i / ADJ.length + i * 7) % NOUN.length]}`;
  const r = Math.random();
  const plan = r < 0.6 ? "starter" : r < 0.9 ? "team" : "scale";
  // A card comes between 15% and 65% of the way through trial + wait, or never.
  const cardAfter = Math.random() < CARD_SHARE ? rnd(0.15, 0.65) * (TRIAL_MS + CARD_TIMEOUT_MS) : null;
  bots.push({
    id, name, plan, email: `billing@${id}.example`, cardAfter,
    signup: "queued", signupAck: null, cardAck: null, cardTries: 0, cardBusy: false,
    usage: { seq: 0, pending: null, busy: false, nextAt: 0, acked: new Map(), refused: 0, tries: 0 },
  });
}
const byId = new Map(bots.map((b) => [b.id, b]));

// ----- state the dashboard shows --------------------------------------------

const state = {
  started: Date.now(),
  door: `http://127.0.0.1:${DOOR_PORT}`,
  config: { tenants: TENANTS, cycles: CYCLES, trialMs: TRIAL_MS, cardTimeoutMs: CARD_TIMEOUT_MS, periodMs: PERIOD_MS, cardShare: CARD_SHARE, fail: payments.rates.fail, lost: payments.rates.lost },
  nodes: Object.fromEntries(NODES.map((n) => [n.id, { up: true, url: n.url }])),
  order: bots.map((b) => b.id),
  tenants: Object.fromEntries(bots.map((b) => [b.id, { stage: "queued", owner: null, plan: b.plan, name: b.name, paid: 0, retries: 0 }])),
  totals: {},
  ledger: {},
  audit: { doubleCharges: 0, chargesWithoutCard: 0, duplicateEmails: 0, at: 0 },
  events: [],
  signups: !args.idle,
  usageOn: true,
  cardsOn: true,
  failover: null,
  failoverLog: [],
  kills: 0,
  verify: null,
  scenario: null,
};
const event = (text, kind = "info") => {
  state.events.push({ at: Date.now(), text, kind });
  if (state.events.length > 80) state.events.shift();
  console.log(text);
};

async function viaDoor(path, init = {}, ms = 8000) {
  return fetch(`${state.door}${path}`, { ...init, signal: AbortSignal.timeout(ms) });
}
async function postJson(path, body, ms = 8000) {
  return viaDoor(path, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) }, ms);
}

// The directory (D1), through the app: stages, revenue, retries.
async function pollDirectory() {
  for (;;) {
    try {
      const r = await viaDoor("/api/admin/tenants", {}, 4000);
      if (r.ok) {
        const { tenants } = await r.json();
        for (const row of tenants) {
          const t = state.tenants[row.id];
          if (!t) continue;
          Object.assign(t, {
            stage: row.stage, paid: row.paid_cycles, retries: row.retries, attempts: row.attempts, mrr: row.mrr,
            collected: row.collected, card: !!row.card, done: !!row.billing_done, version: row.version,
          });
        }
        const rows = Object.values(state.tenants);
        const stages = {};
        for (const t of rows) stages[t.stage] = (stages[t.stage] ?? 0) + 1;
        state.totals = {
          stages,
          mrr: tenants.reduce((n, t) => n + t.mrr, 0),
          collected: tenants.reduce((n, t) => n + t.collected, 0),
          retries: tenants.reduce((n, t) => n + t.retries, 0),
          attempts: tenants.reduce((n, t) => n + t.attempts, 0),
          paidInvoices: tenants.reduce((n, t) => n + t.paid_cycles, 0),
          at: Date.now(),
        };
      }
    } catch {}
    await sleep(600);
  }
}

// Which node runs each tenant's workflow instance: every node's resident
// cells, from its internal `/state` route (signed with the fleet secret, as
// `cytra` signs it). Polling the nodes keeps this load off the bucket.
let peerSecret = null;
function signed(n, path) {
  const to = `127.0.0.1:${n.port + 1}`, ts = String(Date.now()), nonce = randomUUID().replaceAll("-", "");
  const sig = createHmac("sha256", peerSecret).update(`${ts}\n${nonce}\n${to}\n${path}\n`).digest("hex");
  return { "x-cytra-ts": ts, "x-cytra-nonce": nonce, "x-cytra-to": to, "x-cytra-sig": sig };
}

async function pollOwners() {
  for (;;) {
    try {
      peerSecret ??= Buffer.from((await (await fetch(`http://127.0.0.1:${S3_PORT}/saas/fleet/peer-auth.json`)).json()).secret, "hex");
      const resident = new Map(); // tenant id -> node
      await Promise.all(NODES.map(async (n) => {
        if (!state.nodes[n.id].up) return;
        try {
          const r = await fetch(`http://127.0.0.1:${n.port + 1}/state`, { headers: signed(n, "/state"), signal: AbortSignal.timeout(1000) });
          const s = await r.json();
          if (s.fenced) return;
          for (const scope of s.resident) {
            const m = scope.match(/^workflow:billing\/(.+)$/);
            if (m) resident.set(m[1], n.id);
          }
        } catch {}
      }));
      for (const [id, node] of resident) {
        const t = state.tenants[id];
        if (!t) continue;
        if (t.owner && node !== t.owner) {
          const dead = !state.nodes[t.owner]?.up;
          t.move = { from: t.owner, to: node, at: Date.now(), failover: dead };
          if (dead) t.failovers = (t.failovers ?? 0) + 1;
        }
        t.owner = node;
      }
      for (const id of state.order) state.tenants[id].resident = resident.has(id);
      // A failover is over when every workflow the dead node ran runs on a
      // live node again, or has finished.
      const f = state.failover;
      if (f && !f.done) {
        f.left = f.tenants.filter((id) => state.tenants[id].owner === f.node && !state.tenants[id].done).length;
        if (!f.left) {
          f.done = Date.now();
          state.failoverLog.push({ node: f.node, tenants: f.tenants.length, s: (f.done - f.at) / 1000 });
          event(`all ${f.tenants.length} workflows node ${f.node} ran are running on live nodes, ${((f.done - f.at) / 1000).toFixed(1)} s after the kill`, "good");
        }
      }
    } catch {}
    await sleep(500);
  }
}

// How long the bucket takes to answer a read: leases are renewed through it.
async function pollBucket() {
  const lat = [];
  for (;;) {
    const t0 = Date.now();
    try {
      await (await fetch(`http://127.0.0.1:${S3_PORT}/saas/nodes/a.json`, { signal: AbortSignal.timeout(10_000) })).arrayBuffer();
    } catch {}
    lat.push(Date.now() - t0);
    if (lat.length > 20) lat.shift();
    state.bucketMs = Math.max(...lat);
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

// The outside world's ledgers, live: no customer charged twice for a cycle,
// no charge without a card, no tenant mailed twice.
function ledgerAudit() {
  const perCycle = new Map();
  for (const { result: c } of payments.results.values()) perCycle.set(`${c.customer}/${c.cycle}`, (perCycle.get(`${c.customer}/${c.cycle}`) ?? 0) + 1);
  const perTenant = new Map();
  for (const { result: m } of email.results.values()) perTenant.set(m.tenant, (perTenant.get(m.tenant) ?? 0) + 1);
  let total = 0;
  for (const { result: c } of payments.results.values()) total += c.amount;
  state.ledger = {
    charges: payments.results.size,
    total,
    requests: payments.stats.requests,
    failed: payments.stats.failed,
    lost: payments.stats.lost,
    replayed: payments.stats.replayed,
    conflicts: payments.stats.conflicts,
    emails: email.results.size,
    emailRequests: email.stats.requests,
    emailReplayed: email.stats.replayed,
  };
  state.audit = {
    doubleCharges: [...perCycle.values()].filter((n) => n > 1).length,
    chargesWithoutCard: [...payments.results.values()].filter(({ result: c }) => !byId.get(c.customer)?.cardTries).length,
    duplicateEmails: [...perTenant.values()].filter((n) => n > 1).length,
    at: Date.now(),
  };
}
setInterval(ledgerAudit, 500);

// ----- front door -----------------------------------------------------------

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
const door = createServer(proxyHttp);
door.keepAliveTimeout = 30_000;
door.listen(DOOR_PORT, "127.0.0.1", () => console.log(`front door on ${state.door}`));

// ----- bots -----------------------------------------------------------------

// Every bot request is retried with the same id until it gets a definite
// answer, so nothing is left in an unknown state.
async function signupLoop() {
  const t0 = Date.now();
  let i = 0;
  for (;;) {
    if (!state.signups || i >= bots.length) {
      await sleep(100);
      continue;
    }
    const b = bots[i++];
    b.signup = "sending";
    state.tenants[b.id].stage = "signup";
    (async () => {
      for (let attempt = 1; ; attempt++) {
        try {
          const r = await postJson("/api/signup", { id: b.id, name: b.name, plan: b.plan, email: b.email }, 15_000);
          if (r.ok) {
            b.signup = "done";
            b.signupAck = Date.now();
            return;
          }
          b.lastError = `${r.status} ${await r.text()}`;
        } catch (e) {
          b.lastError = String(e);
        }
        await sleep(Math.min(2000, 200 * attempt));
      }
    })();
    await sleep(SIGNUP_MS * rnd(0.3, 1.7));
    if (i === bots.length) event(`signup storm done: ${bots.length} tenants in ${((Date.now() - t0) / 1000).toFixed(0)} s`, "info");
  }
}

async function addCard(b) {
  b.cardBusy = true;
  for (;;) {
    b.cardTries++;
    try {
      const r = await postJson(`/api/tenants/${b.id}/card`, { pm: `pm_card_${b.id}` }, 15_000);
      if (r.ok) {
        b.cardAck = Date.now();
        break;
      }
    } catch {}
    await sleep(400);
  }
  b.cardBusy = false;
}

const LIVE = new Set(["trial", "awaiting_card", "charging", "retrying", "active", "past_due"]);
let usageInFlight = 0;
const USAGE_CAP = 48;
async function postUsage(b) {
  const u = b.usage;
  if (!u.pending) u.pending = { id: `${b.id}-u${++u.seq}`, events: Math.floor(rnd(20, 420)) };
  u.busy = true;
  usageInFlight++;
  u.tries++;
  try {
    const r = await postJson(`/api/tenants/${b.id}/usage`, u.pending, 10_000);
    if (r.ok) {
      u.acked.set(u.pending.id, u.pending.events);
      u.pending = null;
    } else if (r.status === 402) {
      u.refused++;
      u.pending = null;
    }
    // Anything else (no owner yet, a dead node): resend the same id.
  } catch {}
  usageInFlight--;
  u.busy = false;
  u.nextAt = Date.now() + USAGE_MS * rnd(0.5, 1.5);
}

function botTick() {
  const now = Date.now();
  for (const b of bots) {
    if (b.signup !== "done") continue;
    const t = state.tenants[b.id];
    if (state.cardsOn && b.cardAfter !== null && !b.cardAck && !b.cardBusy && now >= b.signupAck + b.cardAfter) addCard(b);
    const u = b.usage;
    if (u.busy || usageInFlight >= USAGE_CAP || now < u.nextAt) continue;
    if (u.pending || (state.usageOn && LIVE.has(t.stage) && !t.done)) postUsage(b);
  }
}
setInterval(botTick, 50);

pollHealth();
pollDirectory();
pollOwners();
pollBucket();
signupLoop();

// ----- kills ----------------------------------------------------------------

function inCharge(t) {
  return t.stage === "charging" || t.stage === "retrying";
}

async function kill(node, midcharge) {
  if (midcharge) {
    const until = Date.now() + 30_000;
    while (Date.now() < until && !Object.values(state.tenants).some((t) => t.owner === node.id && inCharge(t))) await sleep(50);
  }
  const charging = state.order.filter((id) => state.tenants[id].owner === node.id && inCharge(state.tenants[id]));
  node.proc.kill("SIGKILL");
  state.nodes[node.id].killed = true;
  state.nodes[node.id].started = false;
  state.nodes[node.id].up = false;
  state.kills++;
  state.failover = {
    node: node.id, at: Date.now(), done: null, charging,
    tenants: state.order.filter((id) => state.tenants[id].owner === node.id),
  };
  // The cycle each one was charging, from the tenant's paid count.
  state.midCharge = [...(state.midCharge ?? []), ...charging.map((id) => ({ id, node: node.id, cycle: state.tenants[id].paid }))];
  event(`kill -9 node ${node.id}: it owned ${state.failover.tenants.length} workflows, ${charging.length} of them mid-charge`, "bad");
  return state.failover;
}

function start(node) {
  startNode(node);
  state.nodes[node.id].killed = false;
  state.nodes[node.id].started = true;
  event(`node ${node.id} started`, "good");
}

// ----- verification ---------------------------------------------------------

async function getJson(path, ms = 8000) {
  const r = await viaDoor(path, {}, ms);
  if (!r.ok) throw new Error(`${path}: ${r.status} ${await r.text()}`);
  return r.json();
}

async function retrying(fn, ms = 60_000) {
  const end = Date.now() + ms;
  for (;;) {
    try {
      return await fn();
    } catch (e) {
      if (Date.now() > end) throw e;
      await sleep(400);
    }
  }
}

async function pool(items, n, fn) {
  const out = new Array(items.length);
  let next = 0;
  await Promise.all(Array.from({ length: n }, async () => {
    while (next < items.length) {
      const i = next++;
      out[i] = await fn(items[i]);
    }
  }));
  return out;
}

const TERMINAL = new Set(["complete", "errored", "terminated"]);

async function verify() {
  const step = (s) => { state.verify = { running: true, step: s }; event(`verify: ${s}`); };
  step("bots stopped; waiting for in-flight requests to get definite answers");
  state.signups = false;
  state.cardsOn = false;
  state.usageOn = false;
  const signedUp = () => bots.filter((b) => b.signup === "done");
  const unsure = () => bots.filter((b) => b.signup === "sending" || b.cardBusy || b.usage.pending || b.usage.busy).length;
  const settleEnd = Date.now() + 90_000;
  while (unsure() && Date.now() < settleEnd) await sleep(200);
  const unresolved = unsure();

  step(`waiting for ${signedUp().length} billing workflows to finish`);
  const ids = signedUp().map((b) => b.id);
  const statuses = new Map();
  const wfEnd = Date.now() + 240_000;
  for (;;) {
    const open = ids.filter((id) => !TERMINAL.has(statuses.get(id)?.status));
    await pool(open, 24, async (id) => {
      try { statuses.set(id, await getJson(`/api/tenants/${id}/workflow`, 5000)); } catch {}
    });
    const left = ids.filter((id) => !TERMINAL.has(statuses.get(id)?.status)).length;
    state.verify.step = `waiting for billing workflows to finish: ${ids.length - left}/${ids.length} done`;
    if (!left || Date.now() > wfEnd) break;
    await sleep(1000);
  }

  step("reading every tenant and both ledgers");
  const tenants = new Map();
  await pool(ids, 24, async (id) => tenants.set(id, await retrying(() => getJson(`/api/tenants/${id}`))));
  const directory = new Map((await retrying(() => getJson("/api/admin/tenants"))).tenants.map((t) => [t.id, t]));
  ledgerAudit();
  const charges = [...payments.results.values()].map((r) => r.result);
  const mails = [...email.results.values()].map((r) => r.result);

  const r = {
    tenants: ids.length, notSignedUp: TENANTS - ids.length, unresolved,
    complete: 0, suspendedOutcome: 0, pastDue: 0, errored: 0, stuck: 0,
    cardInTime: 0, noCard: 0, lateCard: 0, lateBilled: 0, lateSuspended: 0,
    expectedCharges: 0, charges: charges.length, chargedOnce: 0, missingCharges: 0, doubleCharges: 0, extraCharges: 0,
    chargesForSuspended: 0, wrongOutcome: 0, amountMismatch: 0, actorLedgerMismatch: 0, conflicts: 0,
    emails: mails.length, emailRequests: email.stats.requests, emailReplayed: email.stats.replayed, emailFailed: email.stats.failed, tenantsMailedOnce: 0, mailMissing: 0, mailDuplicate: 0,
    paymentRequests: payments.stats.requests, paymentFailed: payments.stats.failed, paymentLost: payments.stats.lost,
    paymentReplayed: payments.stats.replayed, paymentConflicts: payments.stats.conflicts,
    ledgerTotal: charges.reduce((n, c) => n + c.amount, 0), actorTotal: 0, directoryTotal: 0, dashboardTotal: state.totals.collected ?? null,
    mrr: 0, mrrExpected: 0,
    usageAcked: 0, usageMetered: 0, usageMismatch: 0, invoiceEventsMismatch: 0,
    directoryMismatch: 0, retries: 0,
    midCharge: (state.midCharge ?? []).length, midChargeOk: 0,
    kills: state.kills, failovers: Object.values(state.tenants).reduce((n, t) => n + (t.failovers ?? 0), 0),
    problems: [],
  };
  const problem = (s) => { if (r.problems.length < 30) r.problems.push(s); };
  const chargesOf = new Map();
  for (const c of charges) {
    if (!chargesOf.has(c.customer)) chargesOf.set(c.customer, []);
    chargesOf.get(c.customer).push(c);
  }
  for (const c of charges) if (!byId.get(c.customer)?.signupAck) { r.extraCharges++; problem(`charge ${c.id} for unknown customer ${c.customer}`); }
  const mailsOf = new Map();
  for (const m of mails) mailsOf.set(m.tenant, (mailsOf.get(m.tenant) ?? 0) + 1);
  const PRICE = { starter: 1900, team: 4900, scale: 19900 };
  const INCLUDED = { starter: 500, team: 2000, scale: 10000 };
  const amountFor = (plan, events) => PRICE[plan] + Math.ceil(Math.max(0, events - INCLUDED[plan]) / 100) * 5;

  for (const id of ids) {
    const b = byId.get(id), st = statuses.get(id), t = tenants.get(id), d = directory.get(id);
    const out = st?.output?.outcome;
    if (!st || !TERMINAL.has(st.status)) { r.stuck++; problem(`${id}: workflow ${st?.status ?? "unreachable"}`); continue; }
    if (st.status !== "complete") { r.errored++; problem(`${id}: workflow ${st.status}: ${st.error}`); continue; }
    if (out === "complete") r.complete++;
    else if (out === "suspended") r.suspendedOutcome++;
    else if (out === "past_due") r.pastDue++;
    // A card acknowledged before signup + trial + timeout was durable before
    // the wait's deadline (the wait starts after the signup). Later than that
    // is a race either outcome may win.
    // A bot that never sent a card is "none"; one whose card request never
    // got an answer counts with the late ones.
    const bound = b.signupAck + TRIAL_MS + CARD_TIMEOUT_MS;
    const cls = !b.cardTries ? "none" : b.cardAck && b.cardAck < bound ? "in-time" : "late";
    if (cls === "none") r.noCard++; else if (cls === "in-time") r.cardInTime++; else r.lateCard++;
    if (cls === "late") { if (out === "suspended") r.lateSuspended++; else r.lateBilled++; }
    const mine = chargesOf.get(id) ?? [];
    const invoices = t.invoices;
    if (t.account.conflicts) { r.conflicts += t.account.conflicts; problem(`${id}: ${t.account.conflicts} paid-twice conflicts`); }
    if (cls === "none" || (cls === "late" && out === "suspended")) {
      if (out !== "suspended" || t.account.stage !== "suspended") { r.wrongOutcome++; problem(`${id}: no card, but outcome ${out}, stage ${t.account.stage}`); }
      if (mine.length) { r.chargesForSuspended += mine.length; problem(`${id}: suspended but charged ${mine.length} times`); }
    } else {
      if (out === "suspended") { r.wrongOutcome++; problem(`${id}: card acknowledged ${b.cardAck - bound} ms before the earliest deadline, but suspended`); }
      const cycles = out === "past_due" ? st.output.cycle : CYCLES;
      r.expectedCharges += cycles;
      for (let k = 0; k < CYCLES; k++) {
        const ck = mine.filter((c) => c.cycle === k);
        const inv = invoices.find((i) => i.cycle === k);
        if (k < cycles) {
          if (ck.length === 0) { r.missingCharges++; problem(`${id}: cycle ${k} never charged`); continue; }
          if (ck.length > 1) { r.doubleCharges++; problem(`${id}: cycle ${k} charged ${ck.length} times`); }
          else r.chargedOnce++;
          if (!inv || inv.status !== "paid" || inv.charge_id !== ck[0].id || inv.amount !== ck[0].amount) {
            r.actorLedgerMismatch++; problem(`${id}: cycle ${k}: tenant has ${JSON.stringify(inv)}, ledger ${ck[0].id} ${ck[0].amount}`);
          }
          if (inv && inv.amount !== amountFor(t.account.plan, inv.events)) { r.amountMismatch++; problem(`${id}: cycle ${k} amount ${inv.amount} for ${inv.events} events`); }
        } else if (ck.length) { r.extraCharges += ck.length; problem(`${id}: cycle ${k} charged after the workflow stopped`); }
      }
    }
    // Every invoice's events are exactly its period's metered usage.
    for (const inv of invoices) {
      const p = t.periods.find((x) => x.period === inv.cycle);
      if ((p?.events ?? 0) !== inv.events) { r.invoiceEventsMismatch++; problem(`${id}: invoice ${inv.cycle} bills ${inv.events} events, period has ${p?.events ?? 0}`); }
    }
    // Usage: what the API acknowledged is what the meter holds.
    const acked = [...b.usage.acked.values()].reduce((n, e) => n + e, 0);
    const metered = t.periods.reduce((n, p) => n + p.events, 0);
    r.usageAcked += acked; r.usageMetered += metered;
    if (acked !== metered) { r.usageMismatch++; problem(`${id}: ${acked} usage events acknowledged, ${metered} metered`); }
    const paid = invoices.filter((i) => i.status === "paid");
    r.actorTotal += paid.reduce((n, i) => n + i.amount, 0);
    r.retries += t.summary.retries;
    if (t.summary.mrr) r.mrr += t.summary.mrr;
    if (t.account.stage === "active") r.mrrExpected += PRICE[t.account.plan];
    // The directory row is the tenant's latest summary.
    const s = t.summary;
    if (!d || d.stage !== s.stage || d.version !== s.version || d.collected !== s.collected || d.paid_cycles !== s.paid_cycles || d.mrr !== s.mrr) {
      r.directoryMismatch++; problem(`${id}: directory ${JSON.stringify(d && { stage: d.stage, v: d.version })} vs tenant ${s.stage} v${s.version}`);
    }
    if (d) r.directoryTotal += d.collected;
    // Exactly one welcome email.
    const n = mailsOf.get(id) ?? 0;
    if (n === 1) r.tenantsMailedOnce++;
    else if (n === 0) { r.mailMissing++; problem(`${id}: no welcome email`); }
    else { r.mailDuplicate++; problem(`${id}: ${n} welcome emails`); }
  }
  for (const m of mails) if (!byId.get(m.tenant)?.signupAck) { r.mailDuplicate++; problem(`email to unknown tenant ${m.tenant}`); }
  for (const mc of state.midCharge ?? []) {
    const ck = (chargesOf.get(mc.id) ?? []).filter((c) => c.cycle === mc.cycle);
    if (ck.length === 1) r.midChargeOk++;
    else problem(`${mc.id}: mid-charge at the kill of ${mc.node}, cycle ${mc.cycle}: ${ck.length} charges`);
  }
  // The dashboard's revenue, read once more now that everything settled.
  await sleep(1500);
  r.dashboardTotal = state.totals.collected;
  const checks = [
    [!r.stuck && !r.errored && !r.unresolved, `${r.tenants - r.stuck - r.errored}/${r.tenants} billing workflows finished`,
      `${r.complete} complete · ${r.suspendedOutcome} suspended · ${r.pastDue} past due · ${r.errored} errored · ${r.stuck} stuck`],
    [!r.missingCharges && !r.doubleCharges && !r.extraCharges, `${r.chargedOnce}/${r.expectedCharges} invoices charged exactly once`,
      `${r.doubleCharges} charged twice · ${r.missingCharges} missing · ${r.extraCharges} extra, by the provider's ledger`],
    [!r.paymentConflicts && !r.conflicts, `${r.paymentRequests - r.charges} of ${r.paymentRequests} charge requests charged nothing`,
      `${r.paymentFailed} injected 500s · ${r.paymentReplayed} retries answered from the idempotency key · ${r.paymentLost} responses lost after charging`],
    [!r.chargesForSuspended && !r.wrongOutcome, `${r.noCard} tenants without a card: suspended, ${r.chargesForSuspended} charges`,
      `${r.cardInTime} cards acknowledged before the earliest deadline, all billed${r.lateCard ? ` · ${r.lateCard} acknowledged later (either outcome is allowed): ${r.lateBilled} billed, ${r.lateSuspended} suspended` : ""}`],
    [!r.mailMissing && !r.mailDuplicate, `${r.tenantsMailedOnce}/${r.tenants} tenants got exactly one welcome email`,
      `${r.emailRequests} send requests: ${r.emailFailed} injected 500s, ${r.emails} delivered, ${r.emailReplayed} repeats answered from the key`],
    [r.ledgerTotal === r.actorTotal && r.ledgerTotal === r.directoryTotal && r.ledgerTotal === r.dashboardTotal && !r.actorLedgerMismatch,
      `revenue: dashboard = tenants = provider ledger = $${(r.ledgerTotal / 100).toLocaleString("en-US", { minimumFractionDigits: 2 })}`,
      `dashboard $${((r.dashboardTotal ?? 0) / 100).toFixed(2)} · tenants $${(r.actorTotal / 100).toFixed(2)} · ${r.actorLedgerMismatch} invoices disagree with the ledger`],
    [!r.usageMismatch && !r.invoiceEventsMismatch && !r.amountMismatch, `${r.usageAcked.toLocaleString()} usage events acknowledged, ${r.usageMetered.toLocaleString()} metered`,
      `every invoice bills exactly its period's events at the plan's price`],
    [!r.directoryMismatch && r.mrr === r.mrrExpected, `directory agrees with ${r.tenants - r.directoryMismatch}/${r.tenants} tenants`,
      `MRR $${(r.mrr / 100).toFixed(2)} = active tenants' plan prices`],
    [r.midChargeOk === r.midCharge, `${r.midChargeOk}/${r.midCharge} tenants mid-charge at a kill were charged exactly once for that cycle`, ""],
  ];
  r.checks = checks.map(([ok, text, sub]) => ({ ok: !!ok, text, sub }));
  r.ok = r.checks.every((c) => c.ok);
  state.verify = r;
  event(r.ok ? `verified: ${r.chargedOnce} invoices charged exactly once, revenue = ledger` : `verification FAILED: ${r.problems.slice(0, 5).join("; ")}`, r.ok ? "good" : "bad");
  return r;
}

// The scripted run used for recordings: the storm, a mid-charge kill of b,
// b back, a mid-charge kill of c, c back, then verify.
async function scenario() {
  state.scenario = "running";
  state.signups = true;
  const signed = () => bots.filter((b) => b.signup === "done").length;
  const node = (id) => NODES.find((n) => n.id === id);
  while (signed() < TENANTS * 0.35) await sleep(200);
  await kill(node("b"), true);
  await sleep(14_000);
  start(node("b"));
  while (signed() < TENANTS * 0.9) await sleep(200);
  await sleep(4000);
  await kill(node("c"), true);
  await sleep(14_000);
  start(node("c"));
  while (signed() < TENANTS) await sleep(200);
  await sleep(10_000);
  state.scenario = "verifying";
  const r = await verify();
  state.scenario = "done";
  return r;
}

// ----- dashboard server -----------------------------------------------------

createServer(async (req, res) => {
  const url = new URL(req.url, "http://x");
  const node = NODES.find((n) => n.id === url.searchParams.get("node"));
  const on = url.searchParams.get("on") !== "0";
  const json = (v) => { res.writeHead(200, { "content-type": "application/json" }); res.end(JSON.stringify(v)); };
  switch (url.pathname) {
    case "/": res.writeHead(200, { "content-type": "text/html; charset=utf-8" }); return res.end(readFileSync(join(here, "dash.html")));
    case "/state": return json(state);
    case "/signups":
      state.signups = on;
      event(on ? "signup storm on" : "signup storm paused");
      return json({ ok: true });
    case "/kill":
      if (!node) break;
      return json(await kill(node, url.searchParams.get("midcharge") === "1"));
    case "/start":
      if (!node) break;
      start(node);
      return json({ ok: true });
    case "/verify":
      try {
        return json(await verify());
      } catch (e) {
        state.verify = { ok: false, error: String(e.stack ?? e) };
        event(`verification could not finish: ${e}`, "bad");
        return json(state.verify);
      }
    case "/scenario":
      try {
        return json(await scenario());
      } catch (e) {
        state.verify = { ok: false, error: String(e.stack ?? e) };
        return json(state.verify);
      }
    case "/bots":
      return json(bots.map((b) => ({ id: b.id, signup: b.signup, signupAck: b.signupAck, cardAfter: b.cardAfter, cardAck: b.cardAck, cardTries: b.cardTries,
        usage: { acked: b.usage.acked.size, pending: b.usage.pending, refused: b.usage.refused }, lastError: b.lastError })));
    case "/ledger":
      return json({ payments: payments.ledger(), email: email.ledger() });
  }
  res.writeHead(404).end();
}).listen(PORT, "127.0.0.1", () => console.log(`dashboard on http://127.0.0.1:${PORT}`));
