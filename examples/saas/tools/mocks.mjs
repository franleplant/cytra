// The outside world of the SaaS demo: a payment provider and an email
// service, run by the harness, outside the fleet. Each keeps its own ledger,
// which is the ground truth `verify` checks the application against.
//
// Both honour an `Idempotency-Key` header the way payment APIs do: the first
// request that gets past the failure injection is executed and its result
// stored under the key; a later request with the same key and the same body
// gets the stored result back (`idempotent-replayed: true`) without being
// executed again, and one with a different body is refused (409).
//
// Failure injection, per request, before anything is executed:
//   fail   answer 500 and execute nothing
// and after the request is executed and recorded:
//   lost   wait, then drop the connection: the caller never learns it worked
//   slow   wait 2.5 s, then answer
import { createServer } from "node:http";
import { createHash } from "node:crypto";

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

// One idempotent service. `execute(parsed, key)` performs the request and
// returns the stored result; it runs once per key.
function service({ name, port, rates, latency, route, execute, validate }) {
  const results = new Map(); // key -> { hash, result }
  const stats = { requests: 0, failed: 0, lost: 0, slow: 0, replayed: 0, conflicts: 0, executed: 0, invalid: 0 };
  const byKey = new Map(); // key -> requests seen
  const server = createServer(async (req, res) => {
    const url = new URL(req.url, "http://x");
    if (req.method === "POST" && url.pathname === "/config") {
      Object.assign(rates, JSON.parse((await body(req)) || "{}"));
      return json(res, 200, rates);
    }
    if (req.method === "GET" && url.pathname === "/ledger") return json(res, 200, ledger());
    if (req.method !== "POST" || url.pathname !== route) return json(res, 404, { error: "not found" });
    const raw = await body(req);
    const key = req.headers["idempotency-key"];
    stats.requests++;
    if (!key) {
      stats.invalid++;
      return json(res, 400, { error: "Idempotency-Key header required" });
    }
    let parsed;
    try {
      parsed = JSON.parse(raw);
      validate?.(parsed);
    } catch (e) {
      stats.invalid++;
      return json(res, 400, { error: String(e.message ?? e) });
    }
    byKey.set(key, (byKey.get(key) ?? 0) + 1);
    await sleep(latency[0] + Math.random() * (latency[1] - latency[0]));
    // From here to the record, nothing awaits: check-and-execute is atomic.
    const hash = createHash("sha256").update(JSON.stringify(parsed)).digest("hex");
    const had = results.get(key);
    if (had) {
      if (had.hash !== hash) {
        stats.conflicts++;
        return json(res, 409, { error: `${name}: idempotency key ${key} was used with a different request` });
      }
      stats.replayed++;
      return json(res, 200, had.result, { "idempotent-replayed": "true" });
    }
    if (Math.random() < rates.fail) {
      stats.failed++;
      return json(res, 500, { error: `${name}: injected failure, nothing executed` });
    }
    const result = execute(parsed, key);
    results.set(key, { hash, result });
    stats.executed++;
    const roll = Math.random();
    if (roll < rates.lost) {
      stats.lost++;
      await sleep(1500);
      return res.socket.destroy();
    }
    if (roll < rates.lost + rates.slow) {
      stats.slow++;
      await sleep(2500);
    }
    return json(res, 200, result);
  });
  const ledger = () => ({ stats: { ...stats }, rates: { ...rates }, keys: Object.fromEntries(byKey), records: [...results.values()].map((r) => r.result) });
  server.listen(port, "127.0.0.1");
  return { server, stats, rates, results, byKey, ledger, url: `http://127.0.0.1:${port}` };
}

/// The payment provider: `POST /v1/charges` {customer, amount, currency,
/// payment_method, cycle, description} charges the card once per key.
export function paymentProvider({ port, fail = 0.3, lost = 0.05, slow = 0.05 }) {
  let seq = 0;
  return service({
    name: "payments",
    port,
    rates: { fail, lost, slow },
    latency: [80, 400],
    route: "/v1/charges",
    validate: (b) => {
      if (!b.customer || !Number.isInteger(b.amount) || b.amount <= 0 || !b.payment_method || !Number.isInteger(b.cycle))
        throw new Error("customer, amount (cents), payment_method and cycle are required");
    },
    execute: (b, key) => ({
      id: `ch_${String(++seq).padStart(6, "0")}`,
      object: "charge",
      status: "succeeded",
      key,
      customer: b.customer,
      cycle: b.cycle,
      amount: b.amount,
      currency: b.currency,
      payment_method: b.payment_method,
      at: Date.now(),
    }),
  });
}

/// The email service: `POST /v1/send` {to, template, tenant} delivers one
/// message per key.
export function emailService({ port, fail = 0.1, lost = 0.05, slow = 0.02 }) {
  let seq = 0;
  return service({
    name: "email",
    port,
    rates: { fail, lost, slow },
    latency: [30, 200],
    route: "/v1/send",
    validate: (b) => {
      if (!b.to || !b.template || !b.tenant) throw new Error("to, template and tenant are required");
    },
    execute: (b, key) => ({ id: `msg_${String(++seq).padStart(6, "0")}`, key, to: b.to, template: b.template, tenant: b.tenant, at: Date.now() }),
  });
}
