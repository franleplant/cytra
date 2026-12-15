#!/usr/bin/env node
// The render farm demo: local S3, three cytra nodes behind a front door,
// render jobs submitted by bots (and by you, from the app), and nodes you
// kill with SIGKILL while tiles are rendering. A live audit renders every
// tile that lands again with public/fractal.js (JavaScript, not the nodes'
// wasm) and compares hashes. At the end, `verify` checks every image, every
// tile, every delivery and every view.
//
//   cargo build -p cytra --release
//   (cd examples/render && cargo build --release --target wasm32-wasip2)
//   node examples/render/tools/demo.mjs [--port 9600] [--door 8600]
//
// Dashboard: http://127.0.0.1:9600 (and /?stage for a 1400x1080 recording
// layout). The app, through the front door: http://127.0.0.1:8600/?user=you.
// Control over HTTP:
//   POST /bots?on=1|0[&max=N]  bots keep three jobs going, up to N in all
//   POST /kill?node=b          kill -9 a node;  POST /start?node=b  start it again
//   POST /verify               stop the bots, let every job finish, check
//   POST /human                a browser page's own check of its views
//   GET  /state                everything the dashboard shows, as JSON
import { spawn, execFile } from "node:child_process";
import { createServer, request as httpRequest } from "node:http";
import { connect as tcpConnect } from "node:net";
import { mkdirSync, readFileSync, openSync } from "node:fs";
import { cpus } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { Worker } from "node:worker_threads";
import { inflateSync } from "node:zlib";
import { JobView } from "../public/render-client.js";
import { tileCount, cols, fnv64fast } from "../public/fractal.js";
import { VIEWS, specOf } from "../public/views.js";

const here = dirname(fileURLToPath(import.meta.url));
const ROOT = resolve(here, "../../..");
const CYTRA = join(ROOT, "target/release/cytra");
const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith("--") ? [...acc, [a.slice(2), all[i + 1]]] : acc), []),
);
const PORT = Number(args.port ?? 9600);
const DOOR_PORT = Number(args.door ?? 8600);
const S3_PORT = Number(args.s3 ?? 9610);
const BOT_ACTIVE = Number(args["bot-active"] ?? 3); // bot jobs rendering at once
const AUDIT_WORKERS = Number(args["audit-workers"] ?? 2);
// A queue lease lasts the event timeout (30 s) plus 2 s: a batch whose node
// died is redelivered that long after. verify waits it out.
const LEASE_MS = 32_000;
// A render lost with a dying node was claimed at most this long before the
// node died: the event deadline (30 s) plus slack.
const RENDER_MAX_MS = 35_000;
const STATE = join(ROOT, `.cytra/render-demo-${Date.now().toString(36)}`);
const NODES = [
  { id: "a", port: 8611 },
  { id: "b", port: 8621 },
  { id: "c", port: 8631 },
];
const env = {
  ...process.env,
  CYTRA_BUCKET: "s3://render",
  CYTRA_ENDPOINT: `http://127.0.0.1:${S3_PORT}`,
  CYTRA_REGION: "us-east-1",
  AWS_ACCESS_KEY_ID: "cytra",
  AWS_SECRET_ACCESS_KEY: "cytra-local-secret",
  CYTRA_TTL_MS: "3000",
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
    execFile(CYTRA, argv, { env, cwd: ROOT, maxBuffer: 1 << 22 }, (e, out, err) => (e ? fail(new Error(err || e.message)) : ok(out))),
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

const workers = [];
for (const sig of ["SIGINT", "SIGTERM", "exit"]) {
  process.on(sig, () => {
    for (const c of children) c.kill("SIGKILL");
    for (const w of workers) w.terminate();
    if (sig !== "exit") process.exit(0);
  });
}

// ----- state the dashboard shows --------------------------------------------

const state = {
  started: Date.now(),
  door: `http://127.0.0.1:${DOOR_PORT}`,
  nodes: Object.fromEntries(NODES.map((n) => [n.id, { up: false, url: `http://127.0.0.1:${n.port}` }])),
  jobs: [],          // in submission order; see jobState()
  cells: {},         // "queue:tiles", "Farm:main", "Job:<id>", "workflow:render/<id>" -> { owner, epoch, move }
  events: [],
  rate: [],          // tiles stored per second
  stats: {},
  failovers: [],     // one per kill: { node, at, orphans: [[job, i]], done, by: { "job/i": node } }
  kills: [],         // { node, at, orphans }
  fences: [],        // nodes that exited without being killed: { node, at }
  bots: { on: false, max: 6, submitted: 0 },
  audit: { checked: 0, bad: 0, queued: 0 },
  verify: null,
  human: null,
};
const event = (text, kind = "info") => {
  state.events.push({ at: Date.now(), text, kind });
  if (state.events.length > 80) state.events.shift();
  console.log(text);
};

// ----- the fleet ------------------------------------------------------------

mkdirSync(STATE, { recursive: true });
console.log(`state in ${STATE}`);
run("s3", ["s3", "--data", join(STATE, "s3"), "--listen", `127.0.0.1:${S3_PORT}`, "--create-bucket", "render"]);
await sleep(500);
await cytra(["deploy", "examples/render", "--no-build"]);

function startNode(n) {
  n.proc = run(n.id, [
    "node", "--node-id", n.id, "--data-dir", join(STATE, n.id),
    "--listen", `127.0.0.1:${n.port}`, "--internal-listen", `127.0.0.1:${n.port + 1}`,
  ]);
  n.url = `http://127.0.0.1:${n.port}`;
  const proc = n.proc;
  // A node that exits without being killed fenced itself: it could not
  // renew its lease in time. Say so, count it, and start it again.
  proc.on("exit", (code) => {
    if (n.proc !== proc || state.nodes[n.id].killed) return;
    state.fences.push({ node: n.id, at: Date.now() });
    event(`node ${n.id} exited by itself (code ${code}): it fenced itself, its lease was not renewed in time; starting it again`, "bad");
    setTimeout(() => !state.nodes[n.id].killed && n.proc === proc && startNode(n), 1000);
  });
}
for (const n of NODES) startNode(n);
await Promise.all(NODES.map((n) => waitHttp(`http://127.0.0.1:${n.port + 1}/healthz`)));
console.log(`fleet up: ${NODES.map((n) => `${n.id}=${n.url}`).join(" ")}`);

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

async function viaDoor(path, ms = 10_000) {
  const r = await fetch(`${state.door}${path}`, { signal: AbortSignal.timeout(ms) });
  if (!r.ok) throw new Error(`${path}: ${r.status} ${await r.text()}`);
  return r;
}

// ----- the reference audit ----------------------------------------------------

// Every tile that lands is rendered again here, in JavaScript, and its hash
// compared with the one the job stored. The reference tiles also make the
// reference image verify compares each PNG with, byte for byte.
const refQueue = [];
const idle = [];
function addWorker() {
  const w = new Worker(join(here, "ref-worker.mjs"));
  w.on("message", ({ key, i, hash, px }) => {
    const job = jobs.get(key);
    job.ref.set(i, { hash, px });
    checkTile(job, i);
    idle.push(w);
    pump();
  });
  workers.push(w);
  idle.push(w);
}
function pump() {
  while (idle.length && refQueue.length) {
    const { job, i } = refQueue.shift();
    idle.pop().postMessage({ key: job.id, spec: job.spec, i });
  }
  state.audit.queued = refQueue.length;
}
for (let k = 0; k < AUDIT_WORKERS; k++) addWorker();

function checkTile(job, i) {
  const got = job.witness.tiles.get(i), ref = job.ref.get(i);
  if (!got || !ref || job.checked.has(i)) return;
  job.checked.add(i);
  state.audit.checked++;
  if (got.hash !== ref.hash) {
    state.audit.bad++;
    job.refBad++;
    event(`audit: ${job.id} tile ${i} from node ${got.node} differs from the reference`, "bad");
  }
}

// ----- jobs -------------------------------------------------------------------

const jobs = new Map(); // id -> job
const submitted = new Map(); // id -> the spec a bot submitted
const nodeUrls = NODES.map((n) => n.url);
let tilesThisSecond = 0, itersThisSecond = 0;

function landed(job, t) {
  // A failover's orphans are done when every one is stored by a node other
  // than the one that died. A tile the dead node itself stored finished
  // before the kill (its frame was still on the way): not an orphan.
  for (const f of state.failovers) {
    if (f.done || !f.orphans.some(([j, i]) => j === job.id && i === t.i)) continue;
    if (t.node === f.node && state.nodes[f.node].killed) {
      f.orphans = f.orphans.filter(([j, i]) => !(j === job.id && i === t.i));
      f.finishedBefore = (f.finishedBefore ?? 0) + 1;
      const k = state.kills.find((k) => k.at === f.at && k.node === f.node);
      if (k) k.orphans = f.orphans.length;
    } else {
      f.by[`${job.id}/${t.i}`] = t.node;
    }
    if (!f.orphans.length) { f.done = f.at; continue; }
    if (f.orphans.every(([j, i]) => jobs.get(j).witness.tiles.has(i))) {
      f.done = Date.now();
      f.elsewhere = f.orphans.every(([j, i]) => jobs.get(j).witness.tiles.get(i).node !== f.node);
      event(`all ${f.orphans.length} tiles node ${f.node} was rendering are stored again ${f.elsewhere ? "by other nodes" : "(one by the restarted node itself)"}, ${((f.done - f.at) / 1000).toFixed(1)} s after the kill`, "good");
    }
  }
}

function track(id, listing) {
  if (jobs.has(id)) return jobs.get(id);
  const job = {
    id, title: listing.title, by: listing.by, at: Date.now(), spec: null,
    wf: "queued", wfError: null, output: null, doneAt: null, summary: null,
    ref: new Map(), checked: new Set(), refBad: 0, refQueued: false,
    // Two viewers per job: one through the front door (the witness), one
    // straight to the nodes, each reconnecting through the next on a drop.
    witness: new JobView({ bases: [state.door], id }),
    direct: new JobView({ bases: nodeUrls.slice(jobs.size % 3).concat(nodeUrls.slice(0, jobs.size % 3)), id }),
  };
  jobs.set(id, job);
  state.jobs.push(id);
  const w = job.witness;
  w.addEventListener("spec", (e) => (job.spec = e.detail));
  w.addEventListener("tile", (e) => {
    const t = e.detail;
    if (!t.sync) { tilesThisSecond++; itersThisSecond += t.iters; }
    if (!job.refQueued) refQueue.push({ job, i: t.i });
    pump();
    checkTile(job, t.i);
    landed(job, t);
  });
  const why = {
    "node-silent": (n) => state.nodes[n]?.up
      ? `node ${n} went silent, but ${n} is up: a false alarm on a loaded machine; its render may still finish, and the later result is dropped`
      : `node ${n} went silent, it is down`,
    silent: (n) => `no progress from node ${n} for 8 s; ${state.nodes[n]?.up ? `${n} is up, so its render may still finish, and the later result is dropped` : `${n} is down`}`,
    unclaimed: () => "its message was never claimed",
  };
  w.addEventListener("requeue", (e) => event(`${id}: tile ${e.detail.i} back on the queue: ${(why[e.detail.why] ?? why.silent)(e.detail.from)}`, "move"));
  for (const v of [w, job.direct]) {
    v.addEventListener("violation", (e) => event(`violation in a view of ${id}: ${JSON.stringify(e.detail)}`, "bad"));
    v.connect();
  }
  event(`job ${id}: "${listing.title}" by ${listing.by}`, "info");
  return job;
}

function jobState(job) {
  const w = job.witness, s = job.summary;
  return {
    id: job.id, title: job.title, by: job.by, at: job.at, doneAt: job.doneAt,
    total: job.spec ? tileCount(job.spec) : 0, stored: w.tiles.size,
    inflight: [...w.inflight].map(([i, f]) => [i, f.node]),
    requeued: [...w.requeued.keys()],
    requeues: Math.max(s?.requeues ?? 0, w.requeues),
    skipped: Math.max(s?.skipped ?? 0, w.dupes.skipped ?? 0), discarded: Math.max(s?.discarded ?? 0, w.dupes.discarded ?? 0),
    aborted: Math.max(s?.aborted ?? 0, w.dupes.aborted ?? 0),
    wf: job.wf, wfError: job.wfError, checked: job.checked.size, refBad: job.refBad,
    cell: state.cells[`Job:${job.id}`] ?? null, wfCell: state.cells[`workflow:render/${job.id}`] ?? null,
  };
}

async function pollJobs() {
  for (;;) {
    try {
      const { jobs: list } = await (await viaDoor("/api/jobs", 4000)).json();
      for (const l of [...list].reverse()) track(l.id, l);
    } catch {}
    // Every job, finished or not: duplicates keep arriving after a job is
    // done (redeliveries of batches whose node died).
    await Promise.all([...jobs.values()].map(async (job) => {
      try {
        const s = await (await viaDoor(`/api/jobs/${job.id}`, 4000)).json();
        if (s.job) job.summary = s.job;
        if (s.workflow.status !== job.wf) {
          job.wf = s.workflow.status;
          if (job.wf === "complete") {
            job.doneAt = Date.now();
            job.output = s.workflow.output;
            event(`job ${job.id} complete: ${s.workflow.output?.bytes?.toLocaleString()} byte PNG after ${s.workflow.output?.rounds} rounds, ${((job.doneAt - job.at) / 1000).toFixed(0)} s`, "good");
          }
          if (job.wf === "errored") {
            job.wfError = s.workflow.error;
            event(`job ${job.id} errored: ${s.workflow.error}`, "bad");
          }
        }
      } catch {}
    }));
    await sleep(1000);
  }
}

async function pollCells() {
  for (;;) {
    try {
      const out = await cytra(["cells"]);
      for (const line of out.trim().split("\n")) {
        const [scope, owner] = line.split("\t");
        const m = owner?.match(/^(\S+) \(epoch (\d+)\)/);
        if (!scope || !m) continue;
        const node = m[1] !== "released" ? m[1] : null, epoch = Number(m[2]);
        const c = (state.cells[scope] ??= { owner: null, epoch: 0 });
        if (c.owner && node && node !== c.owner) {
          const dead = !state.nodes[c.owner]?.up;
          c.move = { from: c.owner, to: node, epoch, at: Date.now(), rebalance: !dead };
          if (dead) event(`${scope}: ${c.owner} → ${node}, epoch ${epoch} (owner dead)`, "move");
        }
        c.owner = node ?? c.owner;
        c.epoch = epoch;
      }
    } catch {}
    await sleep(700);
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

// ----- bots -------------------------------------------------------------------

let nextView = 0;
async function submit(spec, id) {
  const res = await fetch(`${state.door}/api/jobs?id=${id}`, {
    method: "POST", body: JSON.stringify(spec), headers: { "content-type": "application/json" }, signal: AbortSignal.timeout(10_000),
  });
  if (!res.ok) throw new Error(`submit: ${res.status} ${await res.text()}`);
  return (await res.json()).id;
}

async function botLoop() {
  for (;;) {
    await sleep(500);
    if (!state.bots.on || state.verify?.running) continue;
    const active = [...jobs.values()].filter((j) => /^bot\d$/.test(j.by) && j.wf !== "complete" && j.wf !== "errored").length;
    if (active >= BOT_ACTIVE || state.bots.submitted >= state.bots.max) continue;
    const view = VIEWS[nextView % VIEWS.length];
    const n = state.bots.submitted + 1;
    const by = `bot${((n - 1) % 3) + 1}`;
    const id = `bot-${n}-${Date.now().toString(36)}`;
    const spec = specOf(view, by);
    submitted.set(id, spec);
    try {
      await submit(spec, id);
    } catch (e) {
      // The submit may have created the workflow before its answer was
      // lost: count it if it exists.
      const exists = await viaDoor(`/api/jobs/${id}`, 4000).then(() => true, () => false);
      if (!exists) {
        submitted.delete(id);
        event(`bot submit failed: ${e.message}`, "bad");
        await sleep(1000);
        continue;
      }
    }
    state.bots.submitted = n;
    nextView++;
    track(id, { title: view.name, by });
  }
}

setInterval(() => {
  state.rate.push({ tiles: tilesThisSecond, iters: itersThisSecond });
  tilesThisSecond = itersThisSecond = 0;
  if (state.rate.length > 120) state.rate.shift();
  const all = [...jobs.values()];
  const perNode = Object.fromEntries(NODES.map((n) => [n.id, { tiles: 0, inflight: 0 }]));
  for (const j of all) {
    for (const t of j.witness.tiles.values()) if (perNode[t.node]) perNode[t.node].tiles++;
    for (const f of j.witness.inflight.values()) if (perNode[f.node]) perNode[f.node].inflight++;
  }
  for (const n of NODES) Object.assign(state.nodes[n.id], perNode[n.id]);
  state.jobStates = all.map(jobState);
  const js = state.jobStates;
  const last5 = state.rate.slice(-5);
  state.stats = {
    jobs: all.length,
    complete: all.filter((j) => j.wf === "complete").length,
    tiles: js.reduce((n, j) => n + j.stored, 0),
    total: js.reduce((n, j) => n + j.total, 0),
    inflight: js.reduce((n, j) => n + j.inflight.length, 0),
    requeued: js.reduce((n, j) => n + j.requeues, 0),
    skipped: js.reduce((n, j) => n + j.skipped, 0),
    discarded: js.reduce((n, j) => n + j.discarded, 0),
    aborted: js.reduce((n, j) => n + j.aborted, 0),
    tilesPerSec: last5.reduce((n, r) => n + r.tiles, 0) / Math.max(1, last5.length),
    itersPerSec: last5.reduce((n, r) => n + r.iters, 0) / Math.max(1, last5.length),
    violations: all.reduce((n, j) => n + j.witness.violations.length + j.direct.violations.length, 0),
  };
}, 1000);

pollHealth();
pollCells();
pollJobs();
botLoop();

// ----- verification ---------------------------------------------------------

// The pixels of a PNG this app wrote: 8-bit RGB, filter 0 on every row.
function decodePng(buf) {
  if (buf.subarray(0, 8).toString("binary") !== "\x89PNG\r\n\x1a\n") throw new Error("not a PNG");
  let off = 8, w = 0, h = 0;
  const idat = [];
  while (off < buf.length) {
    const len = buf.readUInt32BE(off), type = buf.subarray(off + 4, off + 8).toString("ascii");
    const data = buf.subarray(off + 8, off + 8 + len);
    if (type === "IHDR") { w = data.readUInt32BE(0); h = data.readUInt32BE(4); if (data[8] !== 8 || data[9] !== 2) throw new Error("not 8-bit RGB"); }
    if (type === "IDAT") idat.push(data);
    off += 12 + len;
  }
  const raw = inflateSync(Buffer.concat(idat));
  const out = new Uint8Array(w * h * 3);
  for (let y = 0; y < h; y++) {
    if (raw[y * (w * 3 + 1)] !== 0) throw new Error(`row ${y}: filter ${raw[y * (w * 3 + 1)]}`);
    out.set(raw.subarray(y * (w * 3 + 1) + 1, (y + 1) * (w * 3 + 1)), y * w * 3);
  }
  return { w, h, px: out };
}

function refImage(job) {
  const s = job.spec, T = s.tile, c = cols(s);
  const img = new Uint8Array(s.width * s.height * 3);
  for (const [i, { px }] of job.ref) {
    const tx = i % c, ty = Math.floor(i / c);
    for (let y = 0; y < T; y++) img.set(px.subarray(y * T * 3, (y + 1) * T * 3), ((ty * T + y) * s.width + tx * T) * 3);
  }
  return img;
}

const equal = (a, b) => a.length === b.length && a.every((v, i) => v === b[i]);

async function until(cond, ms) {
  const end = Date.now() + ms;
  while (!(await cond()) && Date.now() < end) await sleep(300);
  return cond();
}

async function verify() {
  const timeouts = [];
  const wait = async (what, cond, ms) => { if (!(await until(cond, ms))) timeouts.push(what); };
  state.human = null;
  state.verify = { running: true, step: "bots stopped; every job finishing" };
  state.bots.on = false;
  event("verify: bots stopped, waiting for every job to finish", "info");

  // Every workflow instance the platform has, not only the jobs the demo
  // learned about.
  const instances = async () => (await cytra(["workflows", "list", "RENDER"])).trim().split("\n").filter(Boolean).map((l) => l.split("\t")[0]);
  for (const id of await instances()) track(id, { title: id, by: "?" });
  const finished = () => [...jobs.values()].every((j) => ["complete", "errored", "terminated"].includes(j.wf));
  await wait("jobs finishing", finished, 300_000);

  // Redeliveries of batches whose node died come a lease after the kill.
  // Wait them out; then for every view to show nothing in flight and the
  // delivery counts to stay the same for 5 s.
  state.verify.step = "waiting out queue leases of killed nodes, then for deliveries to stop";
  const lastLoss = Math.max(state.kills.at(-1)?.at ?? 0, state.fences.at(-1)?.at ?? 0);
  while (Date.now() < lastLoss + LEASE_MS + 3000) await sleep(500);
  const deliveries = async () => {
    let n = 0;
    for (const j of jobs.values()) {
      const s = (await (await viaDoor(`/api/jobs/${j.id}`)).json()).job;
      n += s.claims + s.skipped + s.discarded + s.aborted + s.sent + s.requeues;
      if (s.inflight.length) return -1;
    }
    return n;
  };
  let samples = [];
  await wait("deliveries stopping", async () => {
    samples.push(await deliveries());
    samples = samples.slice(-6);
    await sleep(1000);
    return samples.length === 6 && samples[0] >= 0 && samples.every((n) => n === samples[0]);
  }, 90_000);

  // The rest of the reference, on every core.
  state.verify.step = "rendering the rest of the reference in JavaScript";
  const extra = Math.max(0, cpus().length - 2 - AUDIT_WORKERS);
  for (let k = 0; k < extra; k++) addWorker();
  for (const job of jobs.values()) {
    if (!job.spec) continue;
    job.refQueued = true;
    const queued = new Set(refQueue.filter((q) => q.job === job).map((q) => q.i));
    for (let i = 0; i < tileCount(job.spec); i++) if (!job.ref.has(i) && !queued.has(i)) refQueue.push({ job, i });
  }
  pump();
  await wait("reference renders", () => [...jobs.values()].every((j) => !j.spec || j.ref.size === tileCount(j.spec)), 600_000);

  state.verify.step = "waiting for every view to hold every tile";
  const views = [...jobs.values()].flatMap((j) => [j.witness, j.direct]);
  await wait("views catching up", () => views.every((v) => v.complete && v.done), 30_000);

  state.verify.step = "checking images, tiles, deliveries and views";
  const losses = [...state.kills.map((k) => ({ ...k, kind: "kill" })), ...state.fences.map((f) => ({ ...f, kind: "fence" }))];
  const r = {
    jobs: jobs.size, instances: (await instances()).length, complete: 0, errored: 0, stuck: 0, specsChecked: 0, specBad: 0,
    tiles: 0, images: 0, imageBad: 0, outputBad: 0, storedTwice: 0, tileHashBad: 0, missing: 0,
    seenLive: 0, seenBySyncOnly: 0, writerBad: 0, liveTwice: 0,
    claims: 0, renders: 0, skipped: 0, discarded: 0, aborted: 0, differs: 0, sent: 0, requeues: 0, requeuedLive: 0,
    lostWithKilled: 0, lostWithFenced: 0, lostRetried: 0, lostUnexplained: 0,
    views: views.length, viewBad: 0, violations: 0,
    audit: { ...state.audit }, kills: state.kills.length, killsThatOrphaned: state.kills.filter((k) => k.orphans > 0).length,
    selfFences: state.fences.length, timeouts, perJob: [],
  };
  for (const job of jobs.values()) {
    const pj = { id: job.id, title: job.title, wf: job.wf, ok: true };
    r.perJob.push(pj);
    if (job.wf === "complete") r.complete++;
    else if (job.wf === "errored") { r.errored++; pj.ok = false; }
    else { r.stuck++; pj.ok = false; }
    const log = await (await viaDoor(`/api/jobs/${job.id}/log`, 20_000)).json();
    const total = tileCount(job.spec);
    // The reference is rendered from the spec the job stored; for a bot's
    // job, that is the spec the bot submitted.
    if (submitted.has(job.id)) {
      r.specsChecked++;
      if (!isDeepStrictEqual(submitted.get(job.id), log.state.spec)) { r.specBad++; pj.ok = false; }
    }
    const ref = refImage(job);
    const refHash = fnv64fast(ref);
    // Each tile stored once: one row, one `stored` event, one live frame
    // at the witness, written by the delivery the log names, with the
    // reference's hash.
    const rows = new Map(log.tiles.map((t) => [t.i, t]));
    const storedPer = new Map();
    for (const e of log.events) if (e[2] === "stored") storedPer.set(e[3], (storedPer.get(e[3]) ?? 0) + 1);
    r.tiles += log.tiles.length;
    r.missing += total - rows.size;
    r.storedTwice += [...storedPer.values()].filter((n) => n > 1).length;
    for (const t of log.tiles) {
      if (job.ref.get(t.i)?.hash !== t.hash) r.tileHashBad++;
      const live = job.witness.live.get(t.i) ?? [];
      if (live.length > 1) r.liveTwice++;
      if (!live.length) { r.seenBySyncOnly++; continue; }
      r.seenLive++;
      const w = live[0];
      if (w.node !== t.node || w.msg !== t.msg || w.attempt !== t.attempt || w.hash !== t.hash) r.writerBad++;
    }
    // Deliveries: every claim ends in one outcome (stored, discarded, or
    // aborted because another delivery stored the tile); or its node was
    // killed (or fenced itself) within a render's time after the claim; or
    // its handler failed and the same message came again.
    const outcomes = new Map();
    for (const e of log.events) {
      if (e[2] === "stored" || e[2] === "discarded" || e[2] === "aborted") {
        const k = `${e[5]}#${e[6]}`;
        outcomes.set(k, (outcomes.get(k) ?? 0) + 1);
      }
    }
    r.outcomeTwice = (r.outcomeTwice ?? 0) + [...outcomes.values()].filter((n) => n > 1).length;
    for (const e of log.events) {
      const [, at, kind, , node, msg, attempt, info] = e;
      if (kind === "claim") {
        r.claims++;
        if (outcomes.has(`${msg}#${attempt}`)) continue;
        const lost = losses.find((l) => l.node === node && l.at >= at && l.at - at <= RENDER_MAX_MS);
        const retried = log.events.some((x) => x[5] === msg && x[6] > attempt);
        if (lost?.kind === "kill") r.lostWithKilled++;
        else if (lost) r.lostWithFenced++;
        else if (retried) r.lostRetried++;
        else r.lostUnexplained++;
      }
      if (kind === "stored" || kind === "discarded") r.renders++;
      if (kind === "skipped") r.skipped++;
      if (kind === "discarded") { r.discarded++; if (info !== "same") r.differs++; }
      if (kind === "aborted") r.aborted++;
      if (kind === "sent") r.sent++;
      if (kind === "requeue") {
        r.requeues++;
        // A requeue while the claiming node was up (not killed or fenced
        // around then): a false alarm of the watchdog, harmless.
        const down = losses.some((l) => l.node === node && Math.abs(l.at - at) <= RENDER_MAX_MS);
        if (node && !down) r.requeuedLive++;
      }
    }
    // The image in the bucket, through the front door, byte for byte.
    if (job.wf === "complete") {
      const png = Buffer.from(await (await viaDoor(`/api/jobs/${job.id}/image.png`, 20_000)).arrayBuffer());
      const img = decodePng(png);
      r.images++;
      if (img.w !== job.spec.width || img.h !== job.spec.height || !equal(img.px, ref)) { r.imageBad++; pj.ok = false; }
      if (job.output?.hash !== refHash || log.state.assembled?.hash !== refHash) { r.outputBad++; pj.ok = false; }
    }
    // Every view holds the reference image, byte for byte.
    for (const v of [job.witness, job.direct]) {
      r.violations += v.violations.length;
      if (!v.complete || !equal(v.img, ref)) { r.viewBad++; pj.ok = false; }
    }
    Object.assign(pj, { tiles: log.tiles.length, total, skipped: log.state.skipped, discarded: log.state.discarded, requeues: log.state.requeues });
  }
  r.ok = r.complete === r.jobs && r.instances === r.jobs && !r.errored && !r.stuck && !r.specBad && !r.missing && !r.storedTwice &&
    !r.tileHashBad && !r.liveTwice && !r.writerBad && r.images === r.jobs && !r.imageBad && !r.outputBad && !r.differs &&
    !r.lostUnexplained && !r.outcomeTwice && !r.viewBad && !r.violations && !state.audit.bad && !timeouts.length;
  state.verify = r;
  event(r.ok
    ? `verified: ${r.jobs} jobs, ${r.tiles} tiles stored once each, ${r.skipped + r.discarded + r.aborted} duplicates dropped, ${r.views} views hold the reference image`
    : `verification FAILED: ${JSON.stringify({ ...r, perJob: undefined })}`, r.ok ? "good" : "bad");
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
    case "/render-client.js": return send("text/javascript", file("../public/render-client.js"));
    case "/fractal.js": return send("text/javascript", file("../public/fractal.js"));
    case "/state": return json(state);
    case "/bots":
      state.bots.on = on;
      if (url.searchParams.has("max")) state.bots.max = Number(url.searchParams.get("max"));
      event(on ? `bots start: ${BOT_ACTIVE} jobs at a time, ${state.bots.max} in all` : "bots stop", "info");
      return json({ ok: true });
    case "/kill": {
      if (!node) break;
      node.proc.kill("SIGKILL");
      const at = Date.now();
      state.nodes[node.id].killed = true;
      state.nodes[node.id].started = false;
      const orphans = [];
      for (const j of jobs.values()) for (const [i, f] of j.witness.inflight) if (f.node === node.id) orphans.push([j.id, i]);
      const cells = Object.entries(state.cells).filter(([, c]) => c.owner === node.id).map(([k]) => k);
      state.kills.push({ node: node.id, at, orphans: orphans.length });
      state.failovers.push({ node: node.id, at, orphans, cells: cells.length, done: orphans.length ? null : at, by: {} });
      event(`kill -9 node ${node.id}: ${orphans.length} tiles were rendering there; it owned ${cells.length} cells`, "bad");
      return json({ ok: true, orphans: orphans.length, cells: cells.length });
    }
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
        state.verify = { ok: false, error: String(e.stack ?? e) };
        event(`verification could not finish: ${e}`, "bad");
        return json(state.verify);
      }
    case "/human": {
      let body = "";
      for await (const chunk of req) body += chunk;
      try {
        const h = JSON.parse(body);
        state.human = { views: Number(h.views), equal: Number(h.equal), user: String(h.user ?? ""), at: Date.now() };
      } catch (e) {
        res.writeHead(400).end(`bad check: ${e.message}`);
        return;
      }
      return json({ ok: true });
    }
  }
  res.writeHead(404).end();
}).listen(PORT, "127.0.0.1", () => console.log(`dashboard on http://127.0.0.1:${PORT}`));
