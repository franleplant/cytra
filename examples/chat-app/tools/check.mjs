#!/usr/bin/env node
// Correctness and latency run against a live chat-app.
//
//   node tools/check.mjs [--base URL] [--rooms R] [--clients C] [--messages M]
//                        [--chaos P] [--rate N] [--timeout S] [--json]
//
// C clients per room each send M messages (at most N per second each).
// With --chaos P, each client drops its socket with probability P after
// each send, which forces reconnects and resends of pending messages.
//
// Then it checks, per room:
//   - every client saw no invariant violation (see public/chat-client.js);
//   - every message sent was confirmed;
//   - the server stored each cid exactly once, and no others;
//   - every client's view equals the server's history (same seq, cid,
//     user, text).
// It prints confirm latency (send -> own message seen), and exits 1 on any
// failure.
import { RoomClient } from "../public/chat-client.js";

const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => {
    if (a.startsWith("--")) acc.push([a.slice(2), all[i + 1]?.startsWith("--") || all[i + 1] === undefined ? "true" : all[i + 1]]);
    return acc;
  }, []),
);
const base = args.base ?? "http://127.0.0.1:9876";
const ROOMS = Number(args.rooms ?? 2);
const CLIENTS = Number(args.clients ?? 5);
const MESSAGES = Number(args.messages ?? 20);
const CHAOS = Number(args.chaos ?? 0);
const RATE = Number(args.rate ?? 20);
const TIMEOUT_S = Number(args.timeout ?? 120);
const run = Date.now().toString(36);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const failures = [];
const fail = (room, what) => failures.push(`${room}: ${what}`);

function waitFor(pred, ms, what) {
  const until = Date.now() + ms;
  return new Promise((resolve, reject) => {
    const tick = () => {
      if (pred()) return resolve();
      if (Date.now() > until) return reject(new Error(`timed out waiting for ${what}`));
      setTimeout(tick, 50);
    };
    tick();
  });
}

async function history(room) {
  const out = [];
  let after = 0;
  for (;;) {
    const r = await fetch(`${base}/api/rooms/${room}/messages?after=${after}&limit=1000`);
    if (!r.ok) throw new Error(`history ${room}: ${r.status}`);
    const page = await r.json();
    out.push(...page.messages);
    if (page.messages.length < 1000) return out;
    after = page.messages.at(-1).seq;
  }
}

const latencies = [];
const rooms = Array.from({ length: ROOMS }, (_, i) => `check-${run}-${i}`);
const clients = rooms.flatMap((room) =>
  Array.from({ length: CLIENTS }, (_, i) => {
    const c = new RoomClient({ base, room, user: `u${i}` });
    c.addEventListener("confirmed", (e) => latencies.push(e.detail.ms));
    c.sent = [];
    return c;
  }),
);

const t0 = performance.now();
for (const c of clients) c.connect();
await waitFor(() => clients.every((c) => c.state === "open"), 30_000, "all clients to connect");
const connectMs = performance.now() - t0;

let drops = 0;
const t1 = performance.now();
await Promise.all(
  clients.map(async (c) => {
    for (let i = 0; i < MESSAGES; i++) {
      c.sent.push(c.send(`${c.user} #${i} in ${c.room}`));
      if (CHAOS && Math.random() < CHAOS && c.ws) {
        drops++;
        c.drop();
      }
      await sleep(1000 / RATE);
    }
  }),
);
try {
  await waitFor(() => clients.every((c) => c.pending.size === 0), TIMEOUT_S * 1000, "every send to be confirmed");
} catch (e) {
  fail("*", `${e.message}: ${clients.reduce((n, c) => n + c.pending.size, 0)} still pending`);
}
const sendMs = performance.now() - t1;
// Let the last broadcasts land.
const want = ROOMS && CLIENTS * MESSAGES;
await waitFor(() => clients.every((c) => c.messages.size >= want), 10_000, "every view to fill").catch(() => {});

for (const room of rooms) {
  const server = await history(room);
  const mine = clients.filter((c) => c.room === room);
  const sent = new Set(mine.flatMap((c) => c.sent));
  const cids = server.map((m) => m.cid);
  const unique = new Set(cids);
  if (unique.size !== cids.length) fail(room, `server stored a cid twice (${cids.length - unique.size} extra)`);
  for (const cid of sent) if (!unique.has(cid)) fail(room, `sent cid ${cid} missing on the server`);
  for (const cid of unique) if (!sent.has(cid)) fail(room, `server has a cid nobody sent: ${cid}`);
  const key = (m) => `${m.seq}|${m.cid}|${m.user}|${m.text}`;
  const truth = server.map(key).join("\n");
  for (const c of mine) {
    for (const v of c.violations) fail(room, `${c.user}: ${v.kind} ${JSON.stringify(v)}`);
    const view = c.list().map(key).join("\n");
    if (view !== truth) {
      const missing = server.filter((m) => !c.messages.has(m.seq)).map((m) => m.seq);
      const ranges = missing.reduce((acc, s) => {
        const last = acc.at(-1);
        if (last && last[1] === s - 1) last[1] = s; else acc.push([s, s]);
        return acc;
      }, []).map(([a, b]) => (a === b ? `${a}` : `${a}-${b}`));
      fail(room, `${c.user}: view differs from server (${c.messages.size} vs ${server.length} messages; ` +
        `missing ${ranges.join(",")}; v=${c.v} state=${c.state})`);
    }
  }
}

for (const c of clients) c.close();

latencies.sort((a, b) => a - b);
const pct = (p) => (latencies.length ? latencies[Math.min(latencies.length - 1, Math.floor((p / 100) * latencies.length))].toFixed(1) : "-");
const total = ROOMS * CLIENTS * MESSAGES;
const report = {
  base, rooms: ROOMS, clients_per_room: CLIENTS, messages_per_client: MESSAGES, chaos: CHAOS, drops,
  messages: total,
  connect_ms: Math.round(connectMs),
  send_phase_ms: Math.round(sendMs),
  throughput_msg_per_s: Number((total / (sendMs / 1000)).toFixed(1)),
  confirm_ms: { p50: pct(50), p90: pct(90), p99: pct(99), max: pct(100) },
  failures,
};
if (args.json) console.log(JSON.stringify(report));
else {
  console.log(`${total} messages, ${ROOMS} rooms x ${CLIENTS} clients, chaos ${CHAOS} (${drops} drops)`);
  console.log(`connect ${report.connect_ms} ms, send phase ${report.send_phase_ms} ms, ${report.throughput_msg_per_s} msg/s`);
  console.log(`confirm latency ms: p50 ${pct(50)}  p90 ${pct(90)}  p99 ${pct(99)}  max ${pct(100)}`);
  console.log(failures.length ? `FAIL\n  ${failures.join("\n  ")}` : "OK: no violations, every view equals the server");
}
process.exit(failures.length ? 1 : 0);
