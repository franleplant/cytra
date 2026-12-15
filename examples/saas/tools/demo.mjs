#!/usr/bin/env node
// The SaaS demo: Ferrylog on three cytra nodes behind a front door, with a
// mock payment provider and a mock email service as the outside world.
// A signup storm creates hundreds of tenants; each one's billing runs as a
// workflow instance (provision, welcome email, trial, card deadline,
// charges, renewals). Bots meter usage and add cards at random times; some
// tenants never add one, a few add one too late. The provider drops,
// declines and fails charges and loses some answers after charging. You
// kill nodes, one of them while it holds a charge the provider executed.
// `verify` checks the application against the provider's and the email
// service's ledgers.
//
//   cargo build -p cytra --release
//   (cd examples/saas && cargo build --release --target wasm32-wasip2)
//   node examples/saas/tools/demo.mjs [--tenants 200] [--signup-ms 150]
//        [--drop 0.15 --fail 0.08 --decline 0.07 --lost 0.05] [--outage AT:SECONDS]
//
// Dashboard: http://127.0.0.1:9400 (?stage for the recording layout). The
// app through the front door: http://127.0.0.1:8400. Control over HTTP:
//   POST /signups?on=1|0             the signup storm (on at start unless --idle)
//   POST /kill?node=b[&midcharge=1]  kill -9 a node; midcharge: the provider executes the
//                                    next charge that node sends, holds the answer, and
//                                    the node is killed while it waits for it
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
// The application's vars (examples/saas/cytra.json) name these three ports.
const PAY_PORT = 9401;
const MAIL_PORT = 9402;
const TELEMETRY_PORT = 9403;
const TENANTS = Number(args.tenants ?? 200);
const SIGNUP_MS = Number(args["signup-ms"] ?? 150);    // between two signups in the storm
const CARD_SHARE = Number(args["card-share"] ?? 0.75); // tenants that add a card before the deadline
const LATE_SHARE = Number(args["late-share"] ?? 0.08); // tenants that try only after it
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

const rate = (k) => (args[k] === undefined ? undefined : Number(args[k]));
const payments = paymentProvider({ port: PAY_PORT, drop: rate("drop"), fail: rate("fail"), decline: rate("decline"), lost: rate("lost") });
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
  n.pids = [...(n.pids ?? []), n.proc.pid];
}
for (const n of NODES) startNode(n);
await Promise.all(NODES.map((n) => waitHttp(`http://127.0.0.1:${n.port + 1}/healthz`)));
console.log(await cytra(["d1", "migrations", "apply", "DB", "--path", "examples/saas"]));
console.log(`fleet up: ${NODES.map((n) => `${n.id}=${n.url}`).join(" ")}`);
const nodeOfPid = (pid) => NODES.find((n) => n.pids.includes(pid))?.id ?? null;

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
  const r = Math.random(), c = Math.random();
  const plan = r < 0.6 ? "starter" : r < 0.9 ? "team" : "scale";
  // A card comes between 15% and 65% of the way through trial + wait, or
  // only well after the deadline, or never.
  const cardAfter = c < CARD_SHARE ? rnd(0.15, 0.65) * (TRIAL_MS + CARD_TIMEOUT_MS)
    : c < CARD_SHARE + LATE_SHARE ? TRIAL_MS + CARD_TIMEOUT_MS + rnd(3000, 6000) : null;
  bots.push({
    id, name, plan, email: `billing@${id}.example`, cardAfter,
    signup: "queued", signupAck: null, card: null, cardAt: null, cardTries: 0, cardBusy: false,
    // A third of the tenants with a card replace it once, while billing runs.
    changeAfter: c < CARD_SHARE && Math.random() < 0.33 ? TRIAL_MS + CARD_TIMEOUT_MS + rnd(0, 2.5 * PERIOD_MS) : null, changed: null,
    usage: { seq: 0, pending: null, busy: false, nextAt: 0, acked: new Map(), refused: 0, tries: 0, closed: false },
  });
}
const byId = new Map(bots.map((b) => [b.id, b]));

// ----- state the dashboard shows --------------------------------------------

const state = {
  started: Date.now(),
  door: `http://127.0.0.1:${DOOR_PORT}`,
  config: { tenants: TENANTS, cycles: CYCLES, trialMs: TRIAL_MS, cardTimeoutMs: CARD_TIMEOUT_MS, periodMs: PERIOD_MS, rates: payments.rates },
  nodes: Object.fromEntries(NODES.map((n) => [n.id, { up: true, url: n.url }])),
  order: bots.map((b) => b.id),
  tenants: Object.fromEntries(bots.map((b) => [b.id, { stage: "queued", owner: null, plan: b.plan, name: b.name, paid: 0, retries: 0, version: -1 }])),
  totals: {},
  ledger: {},
  audit: { doubleCharges: 0, duplicateEmails: 0, at: 0 },
  held: [],          // charges the provider executed and held while their sender was killed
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

// Tenant summaries, newest version wins. Two feeds: the telemetry sink the
// workflows report stage changes to (outside the fleet, so it never waits
// on a dead node), and the D1 directory, polled as a backstop.
function applySummary(s) {
  const t = state.tenants[s.id];
  if (!t || (s.version ?? 0) <= t.version) return;
  Object.assign(t, {
    stage: s.stage, paid: s.paid_cycles, retries: s.retries, attempts: s.attempts, mrr: s.mrr,
    collected: s.collected, card: !!s.card, done: !!s.billing_done, version: s.version,
  });
}

function recompute() {
  const rows = Object.values(state.tenants);
  const stages = {};
  for (const t of rows) stages[t.stage] = (stages[t.stage] ?? 0) + 1;
  const sum = (k) => rows.reduce((n, t) => n + (t[k] ?? 0), 0);
  state.totals = { stages, mrr: sum("mrr"), collected: sum("collected"), retries: sum("retries"), attempts: sum("attempts"), paidInvoices: sum("paid"), at: Date.now() };
}
setInterval(recompute, 250);

createServer(async (req, res) => {
  let body = "";
  for await (const c of req) body += c;
  try {
    if (req.method === "POST" && req.url === "/stage") applySummary(JSON.parse(body));
    if (req.method === "POST" && req.url === "/stages") for (const s of JSON.parse(body)) applySummary(s);
  } catch {}
  res.writeHead(204).end();
}).listen(TELEMETRY_PORT, "127.0.0.1");

async function pollDirectory() {
  for (;;) {
    try {
      const r = await viaDoor("/api/admin/tenants", {}, 2000);
      if (r.ok) for (const row of (await r.json()).tenants) applySummary({ ...row, card: row.card, billing_done: row.billing_done });
    } catch {}
    await sleep(1000);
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

// The outside world's ledgers, live: no invoice charged twice, no tenant
// mailed twice, and the held charges' retries.
function ledgerAudit() {
  const succ = [...payments.records.values()].filter((r) => r.http === 200).map((r) => r.body);
  const perInvoice = new Map();
  for (const c of succ) perInvoice.set(c.invoice, (perInvoice.get(c.invoice) ?? 0) + 1);
  const mails = [...email.records.values()].filter((r) => r.http === 200).map((r) => r.body);
  const perTenant = new Map();
  for (const m of mails) perTenant.set(m.tenant, (perTenant.get(m.tenant) ?? 0) + 1);
  const s = payments.stats;
  state.ledger = {
    charges: succ.length, total: succ.reduce((n, c) => n + c.amount, 0),
    requests: s.requests, dropped: s.dropped, failed: s.failed, declined: s.declined, lost: s.lost, replayed: s.replayed, conflicts: s.conflicts,
    emails: mails.length, emailRequests: email.stats.requests, emailReplayed: email.stats.replayed,
  };
  state.audit = {
    doubleCharges: [...perInvoice.values()].filter((n) => n > 1).length,
    duplicateEmails: [...perTenant.values()].filter((n) => n > 1).length,
    at: Date.now(),
  };
  // A held charge pays off when another node retries its key and gets the
  // recorded charge back.
  for (const h of state.held) {
    if (h.retriedAt) continue;
    const r = payments.records.get(h.key);
    if (r && !h.charge) h.charge = r.body.id;
    const retry = r?.requests.find((q) => q.replay && q.pid && q.pid !== h.pid);
    if (retry) {
      h.retriedAt = retry.at;
      h.retriedBy = nodeOfPid(retry.pid);
      h.s = (retry.at - h.at) / 1000;
      if (state.failover?.key === h.key) state.failover.done = retry.at;
      state.failoverLog.push({ node: h.node, by: h.retriedBy, s: h.s, tenant: h.tenant, late: h.late });
      event(`${h.tenant}: the charge held at the kill of ${h.node} was retried from node ${h.retriedBy} ${h.s.toFixed(1)} s later; the provider answered ${r.body.id} from its record`, "good");
    }
  }
  state.replayedAfterKill = state.held.filter((h) => h.retriedAt).length;
  // The lookup case: recovered once the workflow looked the key up after the outage.
  const lc = state.lookup;
  if (lc && !lc.recoveredAt) {
    const r = payments.records.get(lc.key);
    const after = lc.until && (r?.lookups ?? []).find((t) => t >= lc.until);
    if (after) {
      lc.recoveredAt = after;
      event(`${lc.tenant}: after the outage the workflow looked up ${lc.key} and found ${lc.charge}, ${((after - lc.at) / 1000).toFixed(1)} s after its answer was lost`, "good");
    }
  }
}
setInterval(ledgerAudit, 300);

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
  let t0 = null;
  let i = 0;
  for (;;) {
    if (!state.signups || i >= bots.length) {
      await sleep(100);
      continue;
    }
    t0 ??= Date.now();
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

// 200: the tenant took the card (it will be billed); 410: the trial ended
// without one (it stays suspended). Anything else is retried.
async function addCard(b) {
  b.cardBusy = true;
  for (;;) {
    b.cardTries++;
    try {
      const r = await postJson(`/api/tenants/${b.id}/card`, { pm: `pm_card_${b.id}` }, 15_000);
      if (r.ok || r.status === 410) {
        b.card = r.ok ? "accepted" : "refused";
        b.cardAt = Date.now();
        break;
      }
    } catch {}
    await sleep(400);
  }
  b.cardBusy = false;
}

// Replace the card while invoices are being charged: attempts already
// started keep the card pinned to them.
async function changeCard(b) {
  b.cardBusy = true;
  b.changeSent = Date.now();
  for (;;) {
    try {
      const r = await postJson(`/api/tenants/${b.id}/card`, { pm: `pm_card_${b.id}_v2` }, 15_000);
      if (r.ok || r.status === 410) {
        b.changed = { at: Date.now(), ok: r.ok };
        break;
      }
    } catch {}
    await sleep(400);
  }
  b.cardBusy = false;
}

const LIVE = new Set(["trial", "awaiting_card", "charging", "retrying", "active"]);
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
      const { period } = await r.json();
      u.acked.set(u.pending.id, { events: u.pending.events, period });
      u.pending = null;
    } else if (r.status === 402) {
      u.refused++;
      u.closed = true;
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
    if (state.cardsOn && b.cardAfter !== null && !b.card && !b.cardBusy && now >= b.signupAck + b.cardAfter) addCard(b);
    if (state.cardsOn && b.card === "accepted" && b.changeAfter !== null && !b.changed && !b.cardBusy && now >= b.signupAck + b.changeAfter) changeCard(b);
    const u = b.usage;
    if (u.busy || usageInFlight >= USAGE_CAP || now < u.nextAt) continue;
    if (u.pending || (state.usageOn && !u.closed && LIVE.has(t.stage) && !t.done)) postUsage(b);
  }
}
setInterval(botTick, 50);

pollHealth();
pollDirectory();
pollOwners();
signupLoop();

// --outage AT:SECONDS: the provider is down for SECONDS, AT seconds after
// the first signup (a test of retries that run out without an answer).
if (args.outage) {
  const [at, secs] = args.outage.split(":").map(Number);
  (async () => {
    while (!bots.some((b) => b.signupAck)) await sleep(100);
    await sleep(at * 1000);
    payments.rates.down = true;
    event(`payment provider down for ${secs} s`, "bad");
    await sleep(secs * 1000);
    payments.rates.down = false;
    event("payment provider back", "good");
  })();
}

// ----- kills ----------------------------------------------------------------

async function kill(node, midcharge, late = 0) {
  let held = null;
  if (midcharge) {
    // The provider executes the next charge this node sends and holds its
    // answer; the node dies waiting for it. Late: the provider holds the
    // request `late` ms before executing it, past the node's death.
    held = await Promise.race([payments.armKill(node.proc.pid, { executeAfterMs: late }), sleep(60_000).then(() => null)]);
    if (!held) {
      payments.disarm();
      event(`NO CHARGE HELD: node ${node.id} sent no charge in 60 s; this is a plain kill`, "bad");
    }
  }
  node.proc.kill("SIGKILL");
  const at = Date.now();
  state.nodes[node.id].killed = true;
  state.nodes[node.id].started = false;
  state.nodes[node.id].up = false;
  state.kills++;
  // The key names the invoice: inv-<tenant>-<cycle>-a<n>.
  const m = held?.key.match(/^inv-(.+)-(\d+)-a\d+$/);
  const tenant = m?.[1] ?? null, invoice = m ? `${m[1]}/${m[2]}` : null;
  state.failover = { node: node.id, at, done: null, key: held?.key ?? null, tenant, late: !!(held && late) };
  if (held) {
    state.held.push({ key: held.key, tenant, invoice, charge: held.record?.id ?? null, late: !!late, node: node.id, pid: node.proc.pid, at });
    event(held.record
      ? `kill -9 node ${node.id} while it waited for charge ${held.record.id} (${invoice}), which the provider executed`
      : `kill -9 node ${node.id} while the provider held its charge request for ${invoice}, to execute it ${late / 1000} s later`, "bad");
  } else {
    event(`kill -9 node ${node.id}${midcharge ? " (it sent no charge within 30 s)" : ""}`, "bad");
  }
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
const PRICE = { starter: 1900, team: 4900, scale: 19900 };
const INCLUDED = { starter: 500, team: 2000, scale: 10000 };
const amountFor = (plan, events) => PRICE[plan] + Math.ceil(Math.max(0, events - INCLUDED[plan]) / 100) * 5;
const usd = (c) => `$${(c / 100).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;

async function verify() {
  const step = (s) => { state.verify = { running: true, step: s }; event(`verify: ${s}`); };
  step("bots stopped; waiting for in-flight requests to get definite answers");
  state.signups = false;
  state.cardsOn = false;
  state.usageOn = false;
  const unsure = () => bots.filter((b) => b.signup === "sending" || b.cardBusy || b.usage.pending || b.usage.busy).length;
  const settleEnd = Date.now() + 90_000;
  while (unsure() && Date.now() < settleEnd) await sleep(200);
  const unresolved = unsure();

  const ids = bots.filter((b) => b.signup === "done").map((b) => b.id);
  step(`waiting for ${ids.length} billing workflows to finish`);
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

  // A late-held charge request executes on the provider's schedule, not the
  // workflow's: wait for it, so a charge it makes after its workflow moved
  // on is in the ledger verify reads.
  const heldEnd = Date.now() + 90_000;
  while (state.held.some((h) => !payments.records.has(h.key)) && Date.now() < heldEnd) await sleep(500);
  await sleep(1000);
  step("reading every tenant, the directory and both ledgers");
  const tenants = new Map();
  await pool(ids, 24, async (id) => tenants.set(id, await retrying(() => getJson(`/api/tenants/${id}`))));
  // The directory trails the tenants through its queue: wait until it caught up.
  let directory = new Map();
  for (let i = 0; i < 40; i++) {
    directory = new Map((await retrying(() => getJson("/api/admin/tenants"))).tenants.map((t) => [t.id, t]));
    if (ids.every((id) => directory.get(id)?.version === tenants.get(id).summary.version)) break;
    await sleep(500);
  }
  ledgerAudit();
  const records = [...payments.records.entries()].map(([key, r]) => ({ key, http: r.http, ...r.body, requests: r.requests }));
  const charges = records.filter((r) => r.http === 200);
  const mails = [...email.records.values()].filter((r) => r.http === 200).map((r) => r.body);

  const r = {
    tenants: ids.length, notSignedUp: TENANTS - ids.length, unresolved,
    complete: 0, suspendedOutcome: 0, pastDue: 0, errored: 0, stuck: 0,
    cardAccepted: 0, cardRefused: 0, noCard: 0, cardMismatch: 0, cardAfterDeadline: 0,
    invoices: 0, chargedOnce: 0, missingCharges: 0, doubleCharges: 0, strayCharges: 0, chargesForSuspended: 0, unpaidInvoices: 0,
    actorLedgerMismatch: 0, amountMismatch: 0, conflicts: 0,
    payments: { ...payments.stats }, reconciled: 0,
    emails: mails.length, mailedOnce: 0, mailMissing: 0, mailDuplicate: 0, mailIdMismatch: 0, email: { ...email.stats },
    ledgerTotal: charges.reduce((n, c) => n + c.amount, 0), actorTotal: 0, directoryTotal: 0, dashboardTotal: null,
    mrr: 0, mrrExpected: 0,
    usageAcked: 0, usageMetered: 0, usageMismatch: 0, usagePeriodMismatch: 0, invoiceEventsMismatch: 0, usageUnbilled: 0,
    directoryMismatch: 0, retries: 0,
    held: state.held.length, heldOk: 0,
    kills: state.kills, failovers: Object.values(state.tenants).reduce((n, t) => n + (t.failovers ?? 0), 0),
    problems: [],
  };
  const problem = (s) => { if (r.problems.length < 40) r.problems.push(s); };
  const successesOf = new Map(); // invoice id -> successful charges
  for (const c of charges) {
    if (!successesOf.has(c.invoice)) successesOf.set(c.invoice, []);
    successesOf.get(c.invoice).push(c);
  }
  const seen = new Set();
  const mailsOf = new Map();
  for (const m of mails) {
    if (!mailsOf.has(m.tenant)) mailsOf.set(m.tenant, []);
    mailsOf.get(m.tenant).push(m);
  }

  for (const id of ids) {
    const b = byId.get(id), st = statuses.get(id), t = tenants.get(id), d = directory.get(id);
    const out = st?.output?.outcome;
    if (!st || !TERMINAL.has(st.status)) { r.stuck++; problem(`${id}: workflow ${st?.status ?? "unreachable"}`); continue; }
    if (st.status !== "complete") { r.errored++; problem(`${id}: workflow ${st.status}: ${st.error}`); continue; }
    if (out === "complete") r.complete++;
    else if (out === "suspended") r.suspendedOutcome++;
    else if (out === "past_due") r.pastDue++;
    // The card: the tenant's answer to the bot decides, with no exceptions.
    const deadline = st.output.card_deadline;
    if (b.card === "accepted") {
      r.cardAccepted++;
      if (out === "suspended") { r.cardMismatch++; problem(`${id}: card accepted but suspended`); }
    } else if (b.card === "refused") {
      r.cardRefused++;
      if (out !== "suspended") { r.cardMismatch++; problem(`${id}: card refused but billed (${out})`); }
      if (b.cardAt < deadline) { r.cardMismatch++; problem(`${id}: card refused ${deadline - b.cardAt} ms before the deadline`); }
    } else {
      r.noCard++;
      if (out !== "suspended") { r.cardMismatch++; problem(`${id}: no card sent but billed (${out})`); }
    }
    if (out === "suspended" && t.account.stage !== "suspended") { r.cardMismatch++; problem(`${id}: suspended workflow, stage ${t.account.stage}`); }
    if (t.account.conflicts) { r.conflicts += t.account.conflicts; problem(`${id}: ${t.account.conflicts} paid-twice conflicts`); }
    // Invoices against the provider's ledger, by invoice id.
    for (let k = 0; k < CYCLES; k++) {
      const inv = t.invoices.find((i) => i.cycle === k);
      const ok = successesOf.get(`${id}/${k}`) ?? [];
      seen.add(`${id}/${k}`);
      if (!inv) {
        if (ok.length) { r.strayCharges += ok.length; problem(`${id}: cycle ${k} has no invoice but ${ok.length} charges`); }
        continue;
      }
      r.invoices++;
      if (inv.amount !== amountFor(t.account.plan, inv.events)) { r.amountMismatch++; problem(`${id}: cycle ${k} amount ${inv.amount} for ${inv.events} events`); }
      if (ok.length > 1) { r.doubleCharges++; problem(`${id}: cycle ${k} charged ${ok.length} times`); }
      if (inv.status === "paid") {
        if (ok.length === 0) { r.missingCharges++; problem(`${id}: cycle ${k} paid by ${inv.charge_id}, no charge in the ledger`); }
        else if (ok.length === 1) {
          r.chargedOnce++;
          if (ok[0].id !== inv.charge_id || ok[0].amount !== inv.amount) { r.actorLedgerMismatch++; problem(`${id}: cycle ${k}: tenant ${inv.charge_id} ${inv.amount}, ledger ${ok[0].id} ${ok[0].amount}`); }
        }
      } else {
        r.unpaidInvoices++;
        if (ok.length) { r.missingCharges++; problem(`${id}: cycle ${k} is ${inv.status} but the provider charged ${ok.map((c) => c.id)}`); }
      }
    }
    if (out === "suspended") {
      const n = [...successesOf.entries()].filter(([inv]) => inv.startsWith(`${id}/`)).reduce((n, [, cs]) => n + cs.length, 0);
      if (n) { r.chargesForSuspended += n; problem(`${id}: suspended but charged ${n} times`); }
    }
    // Usage: what the API acknowledged, period by period, is what the meter holds.
    const ackPer = new Map();
    for (const { events, period } of b.usage.acked.values()) ackPer.set(period, (ackPer.get(period) ?? 0) + events);
    const acked = [...ackPer.values()].reduce((n, e) => n + e, 0);
    const metered = t.periods.reduce((n, p) => n + p.events, 0);
    r.usageAcked += acked; r.usageMetered += metered;
    if (acked !== metered) { r.usageMismatch++; problem(`${id}: ${acked} usage events acknowledged, ${metered} metered`); }
    for (const p of t.periods) if ((ackPer.get(p.period) ?? 0) !== p.events) { r.usagePeriodMismatch++; problem(`${id}: period ${p.period}: ${ackPer.get(p.period) ?? 0} acknowledged, ${p.events} metered`); }
    for (const inv of t.invoices) {
      const p = t.periods.find((x) => x.period === inv.cycle);
      if ((p?.events ?? 0) !== inv.events) { r.invoiceEventsMismatch++; problem(`${id}: invoice ${inv.cycle} bills ${inv.events} events, period has ${p?.events ?? 0}`); }
    }
    // Usage in a period no invoice bills: only trial usage of suspended tenants, or after a failed charge.
    for (const p of t.periods) if (!t.invoices.some((i) => i.cycle === p.period)) r.usageUnbilled += p.events;
    if (out === "complete" && t.periods.some((p) => p.period >= CYCLES)) { r.usagePeriodMismatch++; problem(`${id}: usage accepted after the last billed period`); }
    r.actorTotal += t.invoices.filter((i) => i.status === "paid").reduce((n, i) => n + i.amount, 0);
    r.retries += t.summary.retries;
    r.mrr += t.summary.mrr;
    if (t.account.stage === "active") r.mrrExpected += PRICE[t.account.plan];
    const s = t.summary;
    if (!d || d.stage !== s.stage || d.version !== s.version || d.collected !== s.collected || d.paid_cycles !== s.paid_cycles || d.mrr !== s.mrr) {
      r.directoryMismatch++; problem(`${id}: directory ${JSON.stringify(d && { stage: d.stage, v: d.version })} vs tenant ${s.stage} v${s.version}`);
    }
    if (d) r.directoryTotal += d.collected;
    // Exactly one welcome email delivered, the one the workflow recorded.
    const ms = mailsOf.get(id) ?? [];
    if (ms.length === 1) {
      r.mailedOnce++;
      if (st.output.welcome_email !== ms[0].id) { r.mailIdMismatch++; problem(`${id}: workflow recorded email ${st.output.welcome_email}, ledger ${ms[0].id}`); }
    } else if (ms.length === 0) { r.mailMissing++; problem(`${id}: no welcome email`); }
    else { r.mailDuplicate++; problem(`${id}: ${ms.length} welcome emails`); }
  }
  for (const [inv, cs] of successesOf) if (!seen.has(inv)) { r.strayCharges += cs.length; problem(`charges ${cs.map((c) => c.id)} for unknown invoice ${inv}`); }
  for (const m of mails) if (!byId.get(m.tenant)?.signupAck) { r.mailDuplicate++; problem(`email to unknown tenant ${m.tenant}`); }
  // The kills: each held charge was retried from another node under its key,
  // answered from the provider's record, and its invoice has one charge.
  // The card of every charge, against what the bots did: it is a card the
  // bot sent and the tenant accepted, and it was the card on file when the
  // attempt was pinned (the replacement if it was acknowledged before the
  // pin, the first card if it was sent after the pin; in between, either).
  // The pin's time is the tenant's (same machine clock); the pinned card
  // itself must equal the charged one too.
  r.cardChanges = bots.filter((b) => b.changed?.ok).length;
  r.wrongCard = 0;
  r.cardRace = 0;
  for (const c of charges) {
    const b = byId.get(c.customer), t = tenants.get(c.customer);
    const n = Number(String(c.key).split("-a").pop());
    const pin = t?.attempts?.find((x) => x.cycle === c.cycle && x.attempt === n);
    const v1 = `pm_card_${b.id}`, v2 = `pm_card_${b.id}_v2`;
    const sent = [b.card === "accepted" && v1, b.changed?.ok && v2].filter(Boolean);
    let expected;
    if (!b.changed?.ok || !pin || pin.at < b.changeSent) expected = [v1];
    else if (pin.at > b.changed.at) expected = [v2];
    else { expected = [v1, v2]; r.cardRace++; }
    const ok = sent.includes(c.payment_method) && expected.includes(c.payment_method) && pin?.card === c.payment_method;
    if (!ok) { r.wrongCard++; problem(`${c.id}: charged ${c.payment_method}; bot sent ${sent}, expected ${expected} at the pin, pinned ${pin?.card}`); }
  }
  // The lookup case: one charge for its invoice, recorded by the tenant.
  r.lookupCase = null;
  if (state.lookup) {
    const lc = state.lookup;
    const n = (successesOf.get(lc.invoice) ?? []).length;
    const [tid, cyc] = lc.invoice.split("/");
    const inv = tenants.get(tid)?.invoices.find((i) => i.cycle === Number(cyc));
    const ok = !!lc.recoveredAt && n === 1 && inv?.status === "paid" && inv.charge_id === lc.charge;
    r.lookupCase = { ...lc, charges: n, invoice_status: inv?.status, ok };
    if (!ok) problem(`lookup case ${lc.key}: recovered ${!!lc.recoveredAt}, ${n} charges, invoice ${inv?.status} ${inv?.charge_id}`);
  }
  r.heldDetail = [];
  for (const h of state.held) {
    const rec = payments.records.get(h.key);
    const retry = rec?.requests.find((q) => q.replay && q.pid && q.pid !== h.pid);
    const n = (successesOf.get(h.invoice) ?? []).length;
    const ok = !!retry && n === 1 && !!rec && rec.body.id === (h.charge ?? rec.body.id);
    h.charge ??= rec?.body.id;
    if (ok) r.heldOk++;
    else problem(`${h.invoice}: held charge ${h.charge}: ${retry ? "retried" : "never retried"} from another node, ${n} charges`);
    r.heldDetail.push({ invoice: h.invoice, charge: h.charge, killed: h.node, retriedBy: retry ? nodeOfPid(retry.pid) : null, s: h.s ?? null, charges: n, late: h.late,
      missed: payments.missedLookups.get(h.key) ?? 0 });
  }
  await sleep(1500);
  recompute();
  r.dashboardTotal = state.totals.collected;
  const p = r.payments;
  const checks = [
    [!r.stuck && !r.errored && !r.unresolved, `${r.tenants - r.stuck - r.errored}/${r.tenants} billing workflows finished`,
      `${r.complete} complete · ${r.suspendedOutcome} suspended · ${r.pastDue} past due · ${r.errored} errored · ${r.stuck} stuck${r.unresolved ? ` · ${r.unresolved} bot requests unresolved` : ""}`],
    [!r.missingCharges && !r.doubleCharges && !r.strayCharges && !r.actorLedgerMismatch && !r.conflicts,
      `${r.chargedOnce} paid invoices, each with exactly one charge in the provider's ledger`,
      `${r.doubleCharges} invoices charged twice · ${r.missingCharges} paid without a charge or charged while unpaid · ${r.strayCharges} stray charges · ${r.unpaidInvoices} past due, uncharged`],
    [true, `${p.requests} charge requests: ${p.dropped} dropped in transit, ${p.failed} processing errors, ${p.declined} declines, ${p.lost} answers lost`,
      `${p.replayed} retries answered from the idempotency record · ${r.retries} new-key attempts after a refusal · ${p.lookups} lookups by key after retries ran out${p.outage ? ` · ${p.outage} connections refused by an outage` : ""} · ${p.inflight} refused while the same key was in progress`],
    [!r.chargesForSuspended && !r.cardMismatch,
      `cards: ${r.cardAccepted} accepted, all billed · ${r.cardRefused} refused after the deadline + ${r.noCard} never sent, all suspended`,
      `${r.chargesForSuspended} charges to suspended tenants · ${r.cardMismatch} disagreements with the tenant's answer`],
    [!r.mailMissing && !r.mailDuplicate && !r.mailIdMismatch, `${r.mailedOnce}/${r.tenants} tenants got exactly one welcome email`,
      `${r.email.requests} send requests: ${r.email.dropped} dropped, ${r.email.failed} processing errors, ${r.email.replayed} answered from the record · ${r.mailIdMismatch} ids differ from the workflow's`],
    [r.ledgerTotal === r.actorTotal && r.ledgerTotal === r.directoryTotal && r.ledgerTotal === r.dashboardTotal,
      `revenue: dashboard ${usd(r.dashboardTotal ?? 0)} · tenants ${usd(r.actorTotal)} · ledger ${usd(r.ledgerTotal)}`, `directory ${usd(r.directoryTotal)}`],
    [!r.usageMismatch && !r.usagePeriodMismatch && !r.invoiceEventsMismatch && !r.amountMismatch,
      `${r.usageAcked.toLocaleString()} usage events acknowledged, ${r.usageMetered.toLocaleString()} metered, each in its acknowledged period`,
      `every invoice bills its period's events at the plan's price · ${r.usageUnbilled.toLocaleString()} events in trials that ended suspended`],
    [!r.directoryMismatch && r.mrr === r.mrrExpected, `directory agrees with ${r.tenants - r.directoryMismatch}/${r.tenants} tenants`,
      `MRR ${usd(r.mrr)} = active tenants' plan prices ${usd(r.mrrExpected)}`],
    [!r.wrongCard, `every charge used the card on file when its attempt started · ${r.cardChanges} cards replaced mid-billing`,
      `checked against the cards the bots sent and when · ${r.wrongCard} charges on another card · ${r.cardRace} pinned while a replacement was in flight`],
    [!r.lookupCase || r.lookupCase.ok, r.lookupCase ? `a charge whose answer was lost before a ${r.lookupCase?.outageS?.toFixed(0)} s outage was found by lookup: ${r.lookupCase.charge}, charged once` : "no lookup case in this run",
      r.lookupCase ? `${r.lookupCase.invoice}: ${r.lookupCase.charges} charge, invoice ${r.lookupCase.invoice_status}${r.lookupCase.recoveredAt ? `, found ${((r.lookupCase.recoveredAt - r.lookupCase.at) / 1000).toFixed(1)} s after the answer was lost` : ""}` : ""],
    [r.held > 0 && r.heldOk === r.held, `${r.heldOk}/${r.held} charges held at a kill were retried from a live node and answered from the record`,
      r.heldDetail.map((h) => `${h.charge} (${h.invoice}): ${h.killed} killed${h.late ? `, executed 25 s later after ${h.missed} lookups found no record` : ""}, retried by ${h.retriedBy ?? "nobody"}${h.s ? ` after ${h.s.toFixed(1)} s` : ""}, ${h.charges} charge`).join(" · ")],
  ];
  r.checks = checks.map(([ok, text, sub]) => ({ ok: !!ok, text, sub }));
  r.ok = r.checks.every((c) => c.ok);
  state.verify = r;
  event(r.ok ? `verified: ${r.chargedOnce} paid invoices with one charge each; revenue = ledger` : `verification FAILED: ${r.problems.slice(0, 5).join("; ")}`, r.ok ? "good" : "bad");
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
  await sleep(12_000);
  start(node("b"));
  // A charge whose answer is lost, then a provider outage longer than the
  // charge step's retries: only a lookup by key can settle it.
  const lc = await payments.armLostThenOutage();
  state.lookup = { key: lc.key, tenant: lc.record.customer, invoice: lc.record.invoice, charge: lc.record.id, at: Date.now(), until: null };
  // The outage lasts until the workflow, out of retries, has tried to look
  // the key up (and been refused), plus 3 s: so the case always reaches the
  // lookup, however slow the machine.
  (async () => {
    const end = Date.now() + 180_000;
    while (!payments.refusedLookups.has(lc.key) && Date.now() < end) await sleep(200);
    await sleep(3000);
    payments.rates.down = false;
    state.lookup.until = Date.now();
    state.lookup.outageS = (state.lookup.until - state.lookup.at) / 1000;
    event(`payment provider back after ${state.lookup.outageS.toFixed(0)} s`, "good");
  })();
  event(`${lc.record.customer}: the provider made ${lc.record.id}, the answer was lost, and the provider is down until the workflow tries a lookup`, "bad");
  while (signed() < TENANTS * 0.9) await sleep(200);
  await sleep(4000);
  // The second kill holds the request 25 s before executing it: longer than
  // the takeover plus the charge step's retries, so the new owner's retries
  // get 409 and its lookups 404 while the old request is still pending.
  await kill(node("c"), true, 25_000);
  await sleep(12_000);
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
      return json(bots.map((b) => ({ id: b.id, signup: b.signup, signupAck: b.signupAck, cardAfter: b.cardAfter, card: b.card, cardAt: b.cardAt, cardTries: b.cardTries,
        usage: { acked: b.usage.acked.size, pending: b.usage.pending, refused: b.usage.refused }, lastError: b.lastError })));
    case "/ledger":
      return json({ payments: payments.ledger(), email: email.ledger() });
  }
  res.writeHead(404).end();
}).listen(PORT, "127.0.0.1", () => console.log(`dashboard on http://127.0.0.1:${PORT}`));
