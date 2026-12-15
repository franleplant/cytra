// The tile protocol, with no UI: one WebSocket per tile, paints resent
// until acknowledged, and checks on everything received. Works in the
// browser and in Node 22+, so the page, the bots and the checks share it.
//
// A tile holds `px` (4096 pixels, 0xRRGGBB) at version `v`, the seq of the
// last paint applied. Live `px` frames apply in seq order. Frames are at
// most once (an owner that dies after a commit loses the frames it had not
// sent), so a gap is filled with a sync, which answers with a snapshot.
//
// Paints from one client apply in the order it sent them: each names the
// previous one still unacknowledged (`prev`), the tile refuses it with
// `retry` until that one is stored, and the client then resends its pending
// paints in order.
//
// Invariants checked on what arrives:
//   - monotonic: a tile's version never goes down, across reconnects;
//   - no-dup:    no seq is applied twice;
//   - one-seq:   a cid is acknowledged at one seq only;
//   - same-view: at the version the client holds, the tile has its pixels
//                (a snapshot's pixels, or the hash in `ok`).

export const TILE = 64;
export const GRID = 4;
export const SIZE = TILE * GRID;
const BACKOFF_MS = [250, 500, 1000, 2000, 5000];
const IDLE_SYNC_MS = 10_000;
const ACK_WAIT_MS = 8_000;

/** FNV-1a over the pixel values, the same as the tile's `pixel_hash`. */
export function pixelHash(px) {
  let h = 0x811c9dc5;
  for (const p of px) h = Math.imul(h ^ p, 0x01000193) >>> 0;
  return h;
}

export class TileClient extends EventTarget {
  /**
   * @param {object} o
   * @param {string[]} o.bases  origins to connect through; each reconnect tries the next
   * @param {string} o.tile     "x-y"
   * @param {string} o.user
   */
  constructor({ bases, tile, user }) {
    super();
    this.bases = bases.map((b) => b.replace(/\/$/, ""));
    this.baseIndex = 0;
    this.tile = tile;
    [this.x, this.y] = tile.split("-").map(Number);
    this.user = user;
    this.px = new Uint32Array(TILE * TILE);
    this.v = 0;
    this.synced = false;
    this.pending = new Map(); // cid -> { px, sentAt, resentAt }
    this.acked = new Map();   // cid -> seq, for this client's paints
    this.violations = [];
    this.gaps = 0;
    this.reconnects = 0;
    this.resends = 0;           // paints sent again (reconnect, retry, late ack)
    this.acks = 0;              // resends the tile recognised as stored
    this.retries = 0;           // paints refused until an earlier one landed
    this.snaps = 0;             // full snapshots received
    this.syncSentAt = 0;
    this.sentPx = new Map();    // cid -> JSON of the pixels, for the audit
    this.attempt = 0;
    this.lastFrame = 0;
    this.ws = null;
    this.closed = true;
    this.timer = null;
  }

  get base() {
    return this.bases[this.baseIndex % this.bases.length];
  }

  get open() {
    return this.ws?.readyState === 1;
  }

  emit(type, detail) {
    this.dispatchEvent(Object.assign(new Event(type), { detail }));
  }

  connect() {
    this.closed = false;
    const url = new URL(`/api/tiles/${this.tile}/ws`, this.base);
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    url.searchParams.set("user", this.user);
    const ws = new WebSocket(url);
    this.ws = ws;
    ws.onopen = () => {
      this.attempt = 0;
      this.lastFrame = Date.now();
      this.#sync();
      this.#resendAll();
      this.emit("status");
    };
    ws.onmessage = (ev) => {
      if (this.ws !== ws) return;
      this.lastFrame = Date.now();
      this.#frame(JSON.parse(ev.data));
    };
    ws.onclose = () => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.synced = false;
      this.emit("status");
      if (this.closed) return;
      this.reconnects++;
      this.baseIndex++;
      const delay = BACKOFF_MS[Math.min(this.attempt++, BACKOFF_MS.length - 1)];
      setTimeout(() => !this.closed && this.connect(), delay);
    };
    ws.onerror = () => {};
    if (!this.timer) {
      this.timer = setInterval(() => this.#idleCheck(), 1000);
      this.timer.unref?.();
    }
  }

  close() {
    this.closed = true;
    clearInterval(this.timer);
    this.timer = null;
    this.ws?.close(1000, "bye");
    this.ws = null;
  }

  /** Set pixels: [[index, 0xRRGGBB], ...] in tile coordinates. Returns the cid. */
  paint(px, cid = crypto.randomUUID()) {
    if (!cid || cid.length > 64) throw new Error("cid must be 1-64 characters");
    if (!px.length || px.length > 256) throw new Error("a paint sets 1-256 pixels");
    const prev = [...this.pending.keys()].at(-1);
    this.pending.set(cid, { px, sentAt: performance.now() });
    this.sentPx.set(cid, JSON.stringify(px));
    if (this.open) this.#send({ t: "paint", cid, prev, px });
    return cid;
  }

  /** Catch up and resend what is unacknowledged. */
  resync() {
    if (!this.open) return;
    this.#sync();
    this.#resendAll();
  }

  /** One resync shortly, however many frames ask for it. The delay doubles
   *  while resyncs confirm nothing, so a stuck head paint cannot storm. */
  #soon() {
    if (this.soonTimer) return;
    this.soonDelay = Math.min((this.soonDelay ?? 50) * 2, 5000);
    this.soonTimer = setTimeout(() => {
      this.soonTimer = null;
      this.resync();
    }, this.soonDelay);
  }

  /** Every pending paint, in order, each naming the one before it. */
  #resendAll() {
    let prev;
    for (const [cid, p] of this.pending) {
      this.resends++;
      this.#send({ t: "paint", cid, prev, px: p.px });
      prev = cid;
    }
  }

  #send(frame) {
    this.ws.send(JSON.stringify(frame));
  }

  #sync() {
    this.synced = false;
    this.syncSentAt = Date.now();
    this.#send({ t: "sync", v: this.v });
  }

  #idleCheck() {
    if (!this.open) return;
    // A sync or its answer can be lost too (frames are at most once).
    if (!this.synced) {
      if (Date.now() - this.syncSentAt > ACK_WAIT_MS) this.resync();
      return;
    }
    const now = performance.now();
    const late = [...this.pending.values()].some((p) => now - (p.resentAt ?? p.sentAt) > ACK_WAIT_MS);
    if (late || Date.now() - this.lastFrame > IDLE_SYNC_MS) {
      for (const p of this.pending.values()) p.resentAt = now;
      this.resync();
    }
  }

  #violation(kind, detail) {
    const v = { kind, tile: this.tile, user: this.user, ...detail };
    this.violations.push(v);
    this.emit("violation", v);
  }

  #confirm(cid, seq) {
    const had = this.acked.get(cid);
    if (had !== undefined && had !== seq) this.#violation("one-seq", { cid, seqs: [had, seq] });
    const p = this.pending.get(cid);
    if (p) {
      this.pending.delete(cid);
      this.acked.set(cid, seq);
      this.soonDelay = 50;
      this.emit("confirmed", { cid, seq, ms: performance.now() - p.sentAt });
    }
  }

  #frame(f) {
    switch (f.t) {
      case "ok":
        if (f.v !== this.v) this.#violation("ok-mismatch", { got: f.v, had: this.v });
        else if (f.h !== undefined && f.h !== pixelHash(this.px)) this.#violation("same-view", { v: f.v });
        this.synced = true;
        break;
      case "snap":
        this.snaps++;
        if (f.v < this.v) this.#violation("monotonic", { got: f.v, had: this.v });
        if (f.v === this.v && this.v > 0 && this.px.some((p, i) => p !== f.px[i])) {
          this.#violation("same-view", { v: f.v });
        }
        this.px.set(f.px);
        this.v = f.v;
        this.synced = true;
        this.emit("change", { all: true });
        break;
      case "px":
        if (this.pending.has(f.cid) || this.acked.has(f.cid)) this.#confirm(f.cid, f.v);
        // Before the snapshot answers, every earlier paint is in it.
        if (!this.synced) break;
        if (f.v <= this.v) {
          this.#violation("dup", { seq: f.v, had: this.v });
        } else if (f.v > this.v + 1) {
          this.gaps++;
          this.emit("gap", { from: this.v, to: f.v });
          this.resync();
        } else {
          for (const [i, c] of f.px) this.px[i] = c;
          this.v = f.v;
          this.emit("change", { px: f.px, by: f.by });
        }
        break;
      case "ack":
        this.acks++;
        this.#confirm(f.cid, f.seq);
        // The paint is stored, but its frame may have died with an owner.
        if (f.v > this.v) this.#soon();
        break;
      case "retry":
        // An earlier paint of ours is not stored yet: resend in order.
        if (!this.pending.has(f.cid)) break;
        this.retries++;
        this.#soon();
        break;
      case "error":
        // A refused paint never applies: stop resending it.
        if (f.cid && this.pending.delete(f.cid)) this.emit("rejected", { cid: f.cid, message: f.message });
        this.emit("error", f.message);
        break;
    }
  }
}

/** Every tile name, row by row. */
export const allTiles = () =>
  Array.from({ length: GRID * GRID }, (_, i) => `${i % GRID}-${Math.floor(i / GRID)}`);
