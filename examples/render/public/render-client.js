// A job viewer with no UI: one WebSocket to a job's cell, the image built
// up from the tiles it streams, and checks on everything received. Works in
// the browser and in Node 22+, so the page, the bots and the dashboard
// share it.
//
// Tiles are immutable once stored (the job keeps the first result for each
// and drops the rest), so the view is a set of tiles. Live frames are at
// most once (a job owner that dies after a commit loses the frames it had
// not sent), so the client syncs: on connect, after a reconnect, and every
// few seconds until the job is assembled, sending the bitmap of the tiles it
// has; the job answers with the tiles it lacks and its state.
//
// Invariants checked on what arrives:
//   - intact:    a tile's bytes hash to the hash in its header;
//   - immutable: a tile that arrives again (in a sync) has the same hash
//                and the same writer (node, queue message, attempt);
//   - once:      a tile is announced live once. The job broadcasts a tile
//                only after its write is durable, so a second live frame
//                for the same tile means it was stored twice (say, a write
//                rolled back by a failover and stored again).
// `live` keeps every live tile frame per tile, with its writer, so the
// demo can check the writer against the job's log.

import { fnv64fast, tileCount, cols } from "./fractal.js";

const BACKOFF_MS = [250, 500, 1000, 2000, 4000];
const SYNC_EVERY_MS = 4000;

export class JobView extends EventTarget {
  /**
   * @param {object} o
   * @param {string[]} o.bases  origins to connect through; each reconnect tries the next
   * @param {string} o.id       job id
   */
  constructor({ bases, id }) {
    super();
    this.bases = bases.map((b) => b.replace(/\/$/, ""));
    this.baseIndex = 0;
    this.id = id;
    this.spec = null;
    this.state = null;        // the latest `state` frame
    this.tiles = new Map();   // i -> { node, attempt, hash, ms, iters, at }
    this.inflight = new Map(); // i -> { node, attempt, at }
    this.requeued = new Map(); // i -> { from, round }
    this.live = new Map();     // i -> [{ node, msg, attempt, hash }], every live tile frame
    this.requeues = 0;         // live requeue frames
    this.dupes = { skipped: 0, discarded: 0 };
    this.img = null;          // RGB of the whole image
    this.violations = [];
    this.reconnects = 0;
    this.syncs = 0;
    this.done = null;
    this.ws = null;
    this.closed = true;
    this.attempt = 0;
    this.timer = null;
  }

  get base() {
    return this.bases[this.baseIndex % this.bases.length];
  }
  get open() {
    return this.ws?.readyState === 1;
  }
  get complete() {
    return !!this.spec && this.tiles.size === tileCount(this.spec);
  }

  emit(type, detail) {
    this.dispatchEvent(Object.assign(new Event(type), { detail }));
  }

  violation(kind, detail) {
    this.violations.push({ kind, ...detail });
    this.emit("violation", { kind, ...detail });
  }

  connect() {
    this.closed = false;
    const url = this.base.replace(/^http/, "ws") + `/api/jobs/${this.id}/ws`;
    let ws;
    try {
      ws = new WebSocket(url);
    } catch (e) {
      return this.retry();
    }
    ws.binaryType = "arraybuffer";
    this.ws = ws;
    ws.onopen = () => {
      this.attempt = 0;
      this.sync();
      this.emit("open", {});
    };
    ws.onmessage = (e) => this.onFrame(e.data);
    ws.onclose = () => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.emit("close", {});
      if (!this.closed) this.retry();
    };
    ws.onerror = () => {};
    clearInterval(this.timer);
    this.timer = setInterval(() => {
      if (this.open && !(this.complete && this.done)) this.sync();
    }, SYNC_EVERY_MS);
  }

  retry() {
    if (this.closed) return;
    this.reconnects++;
    this.baseIndex++;
    const ms = BACKOFF_MS[Math.min(this.attempt++, BACKOFF_MS.length - 1)];
    setTimeout(() => !this.closed && this.connect(), ms);
  }

  close() {
    this.closed = true;
    clearInterval(this.timer);
    this.ws?.close();
  }

  // The tiles held, as hex digits: tile i is bit (i % 4) of digit i / 4.
  have() {
    const n = this.spec ? tileCount(this.spec) : 0;
    let out = "";
    for (let d = 0; d < Math.ceil(n / 4); d++) {
      let v = 0;
      for (let b = 0; b < 4; b++) if (this.tiles.has(d * 4 + b)) v |= 1 << b;
      out += v.toString(16);
    }
    return out;
  }

  sync() {
    if (!this.open) return;
    this.syncs++;
    this.ws.send(JSON.stringify({ t: "sync", have: this.have() }));
  }

  setSpec(spec) {
    if (this.spec) return;
    this.spec = spec;
    this.img = new Uint8Array(spec.width * spec.height * 3);
    this.emit("spec", spec);
  }

  onFrame(data) {
    if (typeof data !== "string") return this.onTile(new Uint8Array(data));
    const f = JSON.parse(data);
    switch (f.t) {
      case "state": {
        this.setSpec(f.spec);
        this.state = f;
        this.inflight = new Map(f.inflight.map(([i, node, attempt, at]) => [i, { node, attempt, at }]));
        for (const [i, from] of f.requeued) if (!this.requeued.get(i)?.from) this.requeued.set(i, { from: from || null, round: null });
        this.dupes = { skipped: f.skipped, discarded: f.discarded };
        if (f.assembled && !this.done) this.done = { hash: f.assembled.hash, bytes: f.assembled.bytes };
        this.emit("state", f);
        break;
      }
      case "claim":
        if (!this.tiles.has(f.i)) this.inflight.set(f.i, { node: f.node, attempt: f.attempt, at: f.at });
        this.emit("claim", f);
        break;
      case "progress": {
        const f0 = this.inflight.get(f.i);
        if (!this.tiles.has(f.i)) this.inflight.set(f.i, { ...(f0 ?? { attempt: 0, at: Date.now() }), node: f.node, rows: f.rows });
        break;
      }
      case "requeue":
        this.inflight.delete(f.i);
        this.requeued.set(f.i, { from: f.from || null, round: f.round });
        this.requeues++;
        this.emit("requeue", f);
        break;
      case "dupe":
        this.dupes[f.kind] = (this.dupes[f.kind] ?? 0) + 1;
        this.emit("dupe", f);
        break;
      case "done":
        this.done = { hash: f.hash, bytes: f.bytes };
        this.emit("done", f);
        break;
      case "error":
        this.emit("error", f.message);
        break;
    }
  }

  onTile(buf) {
    const len = new DataView(buf.buffer, buf.byteOffset).getUint32(0);
    const head = JSON.parse(new TextDecoder().decode(buf.subarray(4, 4 + len)));
    const px = buf.subarray(4 + len);
    if (!this.spec) {
      // Tiles of a sync arrive before its state frame: keep them for it.
      (this.early ??= []).push(buf);
      if (!this.waitSpec) {
        this.waitSpec = true;
        this.addEventListener("spec", () => { const e = this.early; this.early = []; e.forEach((b) => this.onTile(b)); }, { once: true });
      }
      return;
    }
    if (fnv64fast(px) !== head.hash) this.violation("intact", { i: head.i, want: head.hash });
    const writer = { node: head.node, msg: head.msg, attempt: head.attempt, hash: head.hash };
    if (!head.sync) {
      const seen = this.live.get(head.i) ?? [];
      seen.push(writer);
      this.live.set(head.i, seen);
      if (seen.length > 1) this.violation("once", { i: head.i, frames: seen });
    }
    const had = this.tiles.get(head.i);
    if (had) {
      if (had.hash !== head.hash || had.msg !== head.msg || had.attempt !== head.attempt)
        this.violation("immutable", { i: head.i, had, got: writer });
      return;
    }
    const s = this.spec, T = s.tile, c = cols(s);
    const tx = head.i % c, ty = Math.floor(head.i / c);
    for (let y = 0; y < T; y++) {
      const dst = ((ty * T + y) * s.width + tx * T) * 3;
      this.img.set(px.subarray(y * T * 3, (y + 1) * T * 3), dst);
    }
    this.tiles.set(head.i, { node: head.node, msg: head.msg, attempt: head.attempt, hash: head.hash, ms: head.ms, iters: head.iters, at: Date.now(), sync: !!head.sync });
    this.inflight.delete(head.i);
    this.emit("tile", { ...head, px });
  }
}
