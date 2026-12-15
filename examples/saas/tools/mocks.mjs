// The outside world of the SaaS demo: a payment provider and an email
// service, run by the harness, outside the fleet. Each keeps its own ledger,
// which is the ground truth `verify` checks the application against.
//
// What they model (a simplification of real payment APIs, chosen to be
// what the app relies on):
//
// - A request that reaches the service is executed once per
//   `Idempotency-Key`, and its result is recorded under the key, whatever it
//   was: a success, a decline (402), or a processing error (500). Repeating
//   the key with the same body returns the recorded result
//   (`idempotent-replayed: true`) without executing again; repeating it with
//   a different body is refused (409, not recorded).
// - A request with a key that another request is still executing is
//   refused (409, not recorded); the client tries again later.
// - A request that never reaches it (here: the connection is dropped before
//   anything is executed) leaves no record, so repeating the key executes it.
// - `GET <route>?key=K` returns the record for K; 404 means K has not been
//   executed so far. A request with K may still be on its way, or held, and
//   execute later (the harness's late kill below does exactly that), so the
//   app never gives up on an unrecorded key.
//
// The provider guarantees one execution per key, not one charge per invoice:
// a client that sends a new key for an invoice can be charged again. The
// application must only move to a new key after a definite refusal.
//
// Injected faults, per request:
//   drop     transport fault: the connection is closed, nothing is executed or recorded
//   fail     processed error: 500, recorded under the key
//   decline  (payments) a declined card: 402, recorded under the key
//   lost     executed and recorded, then the connection is closed before the answer
//   slow     executed, answered after 2.5 s
//   down     (set through /config or by the harness) an outage: every connection is closed
//
// For the demo's kill: `armKill(pid)` makes the next charge sent by that
// process (found from the connection's source port) succeed and hold its
// answer; the promise resolves with the key, the harness kills the process,
// and later requests for that key are logged with the process that sent them.
// `armKill(pid, { executeAfterMs })` holds the request that long *before*
// executing it, past the sender's death and its workflow's takeover: same-key
// requests meanwhile get 409 (in progress) and lookups 404, and then the
// held request executes.
import { createServer } from "node:http";
import { createHash } from "node:crypto";
import { execFile } from "node:child_process";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function body(req) {
  let s = "";
  for await (const chunk of req) s += chunk;
  return s;
}

function json(res, status, value, headers = {}) {
  res.writeHead(status, { "content-type": "application/json", ...headers });
  res.end(JSON.stringify(value));
}

/// The process that holds the client end of a connection to us.
function pidOf(remotePort) {
  return new Promise((ok) =>
    execFile("lsof", ["-nP", `-iTCP:${remotePort}`, "-sTCP:ESTABLISHED", "-Fp"], (e, out) => {
      const pids = String(out ?? "").split("\n").filter((l) => l.startsWith("p")).map((l) => Number(l.slice(1)));
      ok(pids.find((p) => p !== process.pid) ?? null);
    }),
  );
}

function service({ name, port, rates, latency, route, execute, validate, declines }) {
  const records = new Map(); // key -> { hash, http, body, requests: [...] }
  const stats = { inflight: 0, outage: 0, lookups: 0, requests: 0, dropped: 0, failed: 0, declined: 0, lost: 0, slow: 0, replayed: 0, conflicts: 0, executed: 0, invalid: 0 };
  let armed = null; // { pid, resolve }
  let armedOutage = null; // { resolve }: lose the next success's answer, then go down
  const refusedLookups = new Map(); // key -> times a lookup for it was refused by an outage
  const missedLookups = new Map(); // key -> times a lookup for it found no record
  const inflight = new Set();
  const watched = new Map(); // key -> { pid, at }: charges held while their sender was killed
  const server = createServer(async (req, res) => {
    const url = new URL(req.url, "http://x");
    if (req.method === "POST" && url.pathname === "/config") {
      Object.assign(rates, JSON.parse((await body(req)) || "{}"));
      return json(res, 200, rates);
    }
    if (req.method === "GET" && url.pathname === "/ledger") return json(res, 200, ledger());
    // An outage: every connection is closed before anything is executed.
    if (rates.down && url.pathname === route) {
      stats.outage++;
      const k = req.method === "GET" && url.searchParams.get("key");
      if (k) refusedLookups.set(k, [...(refusedLookups.get(k) ?? []), Date.now()]);
      return req.socket.destroy();
    }
    if (req.method === "GET" && url.pathname === route) {
      stats.lookups++;
      const r = records.get(url.searchParams.get("key"));
      if (r) (r.lookups ??= []).push(Date.now());
      if (!r) {
        const k = url.searchParams.get("key");
        missedLookups.set(k, (missedLookups.get(k) ?? 0) + 1);
      }
      return r ? json(res, 200, r.body) : json(res, 404, { error: "no such key" });
    }
    if (req.method !== "POST" || url.pathname !== route) return json(res, 404, { error: "not found" });
    const raw = await body(req);
    const key = req.headers["idempotency-key"];
    const remotePort = req.socket.remotePort;
    stats.requests++;
    if (!key) {
      stats.invalid++;
      return json(res, 400, { error: "Idempotency-Key header required" });
    }
    let parsed;
    try {
      parsed = JSON.parse(raw);
      validate(parsed);
    } catch (e) {
      stats.invalid++;
      return json(res, 400, { error: String(e.message ?? e) });
    }
    if (inflight.has(key)) {
      stats.inflight++;
      return json(res, 409, { error: `${name}: a request with idempotency key ${key} is in progress` });
    }
    inflight.add(key);
    try {
      return await execute_(req, res, key, parsed, remotePort);
    } finally {
      inflight.delete(key);
    }
  });
  async function execute_(req, res, key, parsed, remotePort) {
    await sleep(latency[0] + Math.random() * (latency[1] - latency[0]));
    const hash = createHash("sha256").update(JSON.stringify(parsed)).digest("hex");
    // While a kill is armed, find who sent this. Every await is above this
    // point: from the record lookup to the record, nothing yields.
    const senderPid = armed && !records.has(key) ? await pidOf(remotePort) : null;
    const had = records.get(key);
    if (had) {
      if (had.hash !== hash) {
        stats.conflicts++;
        return json(res, 409, { error: `${name}: idempotency key ${key} was used with a different request` });
      }
      stats.replayed++;
      const entry = { at: Date.now(), replay: true, pid: null };
      had.requests.push(entry);
      if (watched.has(key)) entry.pid = await pidOf(remotePort);
      return json(res, had.http, had.body, { "idempotent-replayed": "true" });
    }
    // A charge from the process the harness is about to kill: execute it,
    // record it, and hold the answer; the process dies holding the request.
    const arm = armed;
    if (arm && senderPid === arm.pid) {
      armed = null;
      if (arm.executeAfterMs) {
        // Late: the sender is killed now; the request executes later.
        arm.resolve({ key, record: null, executesAt: Date.now() + arm.executeAfterMs });
        await sleep(arm.executeAfterMs);
        const result = execute(parsed, key);
        records.set(key, { hash, http: 200, body: result, requests: [{ at: Date.now(), replay: false, pid: arm.pid, held: true, late: true }] });
        stats.executed++;
        watched.set(key, { pid: arm.pid, at: Date.now() });
        return res.socket.destroy();
      }
      const result = execute(parsed, key);
      records.set(key, { hash, http: 200, body: result, requests: [{ at: Date.now(), replay: false, pid: arm.pid, held: true }] });
      stats.executed++;
      watched.set(key, { pid: arm.pid, at: Date.now() });
      arm.resolve({ key, record: result });
      await new Promise((r) => res.socket.once("close", r));
      return;
    }
    const roll = Math.random();
    let t = rates.drop;
    if (roll < t) {
      stats.dropped++;
      return res.socket.destroy();
    }
    const first = { at: Date.now(), replay: false, pid: null };
    if (roll < (t += rates.fail)) {
      stats.failed++;
      const rec = { status: "failed", error: `${name}: processing error`, key };
      records.set(key, { hash, http: 500, body: rec, requests: [first] });
      return json(res, 500, rec);
    }
    if (declines && roll < (t += rates.decline)) {
      stats.declined++;
      const rec = { status: "declined", error: "card_declined", key };
      records.set(key, { hash, http: 402, body: rec, requests: [first] });
      return json(res, 402, rec);
    }
    const result = execute(parsed, key);
    records.set(key, { hash, http: 200, body: result, requests: [first] });
    stats.executed++;
    // The harness's lookup case: this answer is lost, then an outage.
    if (armedOutage) {
      const { resolve } = armedOutage;
      armedOutage = null;
      stats.lost++;
      rates.down = true; // the harness ends the outage
      resolve({ key, record: result });
      return res.socket.destroy();
    }
    if (roll < (t += rates.lost)) {
      stats.lost++;
      await sleep(1500);
      return res.socket.destroy();
    }
    if (roll < (t += rates.slow)) {
      stats.slow++;
      await sleep(2500);
    }
    return json(res, 200, result);
  }
  const ledger = () => ({
    stats: { ...stats },
    rates: { ...rates },
    records: [...records.entries()].map(([key, r]) => ({ key, http: r.http, ...r.body, requests: r.requests })),
    watched: Object.fromEntries(watched),
  });
  const armKill = (pid, { executeAfterMs = 0 } = {}) => new Promise((resolve) => (armed = { pid, resolve, executeAfterMs }));
  const armLostThenOutage = () => new Promise((resolve) => (armedOutage = { resolve }));
  const disarm = () => (armed = null);
  server.listen(port, "127.0.0.1");
  return { server, stats, rates, records, watched, refusedLookups, missedLookups, ledger, armKill, armLostThenOutage, disarm, url: `http://127.0.0.1:${port}` };
}

/// The payment provider: `POST /v1/charges` {customer, amount, currency,
/// payment_method, invoice, cycle, description}.
export function paymentProvider({ port, drop = 0.15, fail = 0.08, decline = 0.07, lost = 0.05, slow = 0.03 }) {
  let seq = 0;
  return service({
    name: "payments",
    port,
    rates: { drop, fail, decline, lost, slow },
    declines: true,
    latency: [80, 400],
    route: "/v1/charges",
    validate: (b) => {
      if (!b.customer || !Number.isInteger(b.amount) || b.amount <= 0 || !b.payment_method || !b.invoice)
        throw new Error("customer, amount (cents), payment_method and invoice are required");
    },
    execute: (b, key) => ({
      id: `ch_${String(++seq).padStart(6, "0")}`,
      object: "charge",
      status: "succeeded",
      key,
      customer: b.customer,
      invoice: b.invoice,
      cycle: b.cycle,
      amount: b.amount,
      currency: b.currency,
      payment_method: b.payment_method,
      at: Date.now(),
    }),
  });
}

/// The email service: `POST /v1/send` {to, template, tenant}; `GET
/// /v1/send?key=` returns a key's record.
export function emailService({ port, drop = 0.08, fail = 0.05, lost = 0.05, slow = 0.02 }) {
  let seq = 0;
  return service({
    name: "email",
    port,
    rates: { drop, fail, decline: 0, lost, slow },
    declines: false,
    latency: [30, 200],
    route: "/v1/send",
    validate: (b) => {
      if (!b.to || !b.template || !b.tenant) throw new Error("to, template and tenant are required");
    },
    execute: (b, key) => ({ id: `msg_${String(++seq).padStart(6, "0")}`, status: "delivered", key, to: b.to, template: b.template, tenant: b.tenant, at: Date.now() }),
  });
}
