// The room protocol, with no UI: one WebSocket per room, resends until
// acknowledged, and a trace of every frame for correctness checks.
//
// Works in the browser and in Node 22+ (global WebSocket), so load and
// correctness scripts use the same client as the page.
//
// Two numbers per client:
//   upto  every committed message up to here is held (the sync cursor);
//   seen  the highest room version any frame has reported.
//
// Invariants each client checks on what it receives:
//   - monotonic: `seen` never goes down, across reconnects;
//   - no-dup:    no seq is delivered live twice, and a cid has one seq.
//
// Live frames are at most once: an owner that dies after a commit but before
// its frames leave loses them, while clients on other nodes stay connected.
// So a gap in live seqs is expected, not a violation: the client syncs from
// `upto` to fill it. An idle check does the same when nothing arrives for a
// while, or a send waits too long for its ack, so a missed last message is
// fetched too.

const BACKOFF_MS = [250, 500, 1000, 2000, 5000];
const IDLE_SYNC_MS = 10_000;  // sync when no frame arrived for this long
const ACK_WAIT_MS = 4_000;    // resend and sync when an ack is this late

export class RoomClient extends EventTarget {
  /**
   * @param {object} o
   * @param {string} o.base     http(s) origin, e.g. "http://127.0.0.1:9876"
   * @param {string[]} [o.bases] several origins (fleet nodes): each reconnect
   *                             tries the next one, so a dead node is skipped
   * @param {string} o.room
   * @param {string} o.user
   * @param {(entry: object) => void} [o.trace] called with every frame received
   */
  constructor({ base, bases, room, user, trace }) {
    super();
    this.bases = (bases ?? [base]).map((b) => b.replace(/\/$/, ""));
    this.baseIndex = 0;
    this.reconnects = 0;
    this.room = room;
    this.user = user;
    this.trace = trace ?? (() => {});
    this.upto = 0;
    this.seen = 0;
    this.synced = false;        // the current connection has caught up
    this.messages = new Map();  // seq -> msg
    this.cids = new Map();      // cid -> seq, for every committed message seen
    this.pending = new Map();   // cid -> { text, sentAt }
    this.online = [];
    this.violations = [];
    this.gaps = 0;              // live gaps filled by a sync
    this.lastFrame = 0;
    this.timer = null;
    this.ws = null;
    this.closed = false;
    this.attempt = 0;
    this.truncated = false;     // older history exists that was never loaded
  }

  /** The room version the view reflects. */
  get v() {
    return this.upto;
  }

  /** The origin the next connection goes to. */
  get base() {
    return this.bases[this.baseIndex % this.bases.length];
  }

  get state() {
    return this.ws?.readyState === 1 ? "open" : this.closed ? "closed" : "connecting";
  }

  connect() {
    this.closed = false;
    const url = new URL(`/api/rooms/${encodeURIComponent(this.room)}/ws`, this.base);
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    url.searchParams.set("user", this.user);
    const ws = new WebSocket(url);
    this.ws = ws;
    this.emit("status");
    ws.onopen = () => {
      this.attempt = 0;
      this.synced = false;
      ws.send(JSON.stringify({ t: "sync", after: this.upto }));
      for (const [cid, p] of this.pending) ws.send(JSON.stringify({ t: "send", cid, text: p.text }));
      this.emit("status");
    };
    ws.onmessage = (ev) => {
      if (this.ws !== ws) return;
      this.lastFrame = Date.now();
      this.#frame(JSON.parse(ev.data));
    };
    if (!this.timer) {
      this.timer = setInterval(() => this.#idleCheck(), 1000);
      this.timer.unref?.();
    }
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
  }

  /** Catch up from `upto` on the open connection and resend what is unacked. */
  resync() {
    if (this.ws?.readyState !== 1) return;
    this.synced = false;
    this.lastFrame = Date.now();
    this.ws.send(JSON.stringify({ t: "sync", after: this.upto }));
    for (const [cid, p] of this.pending) this.ws.send(JSON.stringify({ t: "send", cid, text: p.text }));
  }

  #idleCheck() {
    if (!this.synced || this.ws?.readyState !== 1) return;
    const now = performance.now();
    const late = [...this.pending.values()].some((p) => now - (p.resentAt ?? p.sentAt) > ACK_WAIT_MS);
    if (late || Date.now() - this.lastFrame > IDLE_SYNC_MS) {
      for (const p of this.pending.values()) p.resentAt = now;
      this.resync();
    }
  }

  close() {
    clearInterval(this.timer);
    this.timer = null;
    this.closed = true;
    this.ws?.close(1000, "bye");
    this.ws = null;
    this.emit("status");
  }

  /** Drop the connection as a network failure would; it reconnects. */
  drop() {
    const ws = this.ws;
    if (!ws) return;
    ws.onclose?.();
    ws.close();
  }

  /** Post `text`. Returns the cid; the message stays pending until confirmed. */
  send(text, cid = crypto.randomUUID()) {
    this.pending.set(cid, { text, sentAt: performance.now() });
    if (this.ws?.readyState === 1) this.ws.send(JSON.stringify({ t: "send", cid, text }));
    this.emit("change");
    return cid;
  }

  typing() {
    if (this.ws?.readyState === 1) this.ws.send(JSON.stringify({ t: "typing" }));
  }

  /** Messages in seq order. */
  list() {
    return [...this.messages.values()].sort((a, b) => a.seq - b.seq);
  }

  emit(type, detail) {
    this.dispatchEvent(Object.assign(new Event(type), { detail }));
  }

  #violation(kind, detail) {
    const v = { kind, room: this.room, user: this.user, ...detail };
    this.violations.push(v);
    this.emit("violation", v);
  }

  #saw(v, t) {
    if (typeof v !== "number") return;
    if (v < this.seen) this.#violation("monotonic", { t, got: v, had: this.seen });
    this.seen = Math.max(this.seen, v);
  }

  #confirm(cid, seq) {
    const p = this.pending.get(cid);
    if (p) {
      this.pending.delete(cid);
      this.emit("confirmed", { cid, seq, ms: performance.now() - p.sentAt });
    }
  }

  #store(msg) {
    const known = this.cids.get(msg.cid);
    if (known !== undefined && known !== msg.seq) {
      this.#violation("cid-two-seqs", { cid: msg.cid, seqs: [known, msg.seq] });
    }
    const prev = this.messages.get(msg.seq);
    if (prev && prev.cid !== msg.cid) this.#violation("seq-two-cids", { seq: msg.seq, cids: [prev.cid, msg.cid] });
    this.messages.set(msg.seq, { ...msg, preview: msg.preview ?? prev?.preview });
    this.cids.set(msg.cid, msg.seq);
    this.#confirm(msg.cid, msg.seq);
  }

  #frame(f) {
    this.trace({ at: Date.now(), room: this.room, user: this.user, t: f.t, v: f.v, seq: f.msg?.seq ?? f.seq, cid: f.msg?.cid ?? f.cid });
    switch (f.t) {
      case "backlog":
        this.#saw(f.v, f.t);
        for (const m of f.messages) this.#store(m);
        if (f.truncated) this.truncated = true;
        this.upto = Math.max(this.upto, f.upto);
        if (f.more) {
          this.ws?.send(JSON.stringify({ t: "sync", after: this.upto }));
        } else {
          // Caught up. Live messages that arrived while paging are held
          // already; move the cursor over them.
          this.synced = true;
          while (this.messages.has(this.upto + 1)) this.upto++;
        }
        break;
      case "msg":
        this.#saw(f.v, f.t);
        if (this.synced) {
          if (f.msg.seq === this.upto + 1) this.upto = f.msg.seq;
          else if (f.msg.seq <= this.upto) this.#violation("dup-delivery", { seq: f.msg.seq });
        }
        this.#store(f.msg);
        if (this.synced && f.msg.seq > this.upto + 1) {
          this.gaps++;
          this.emit("gap", { from: this.upto, to: f.msg.seq });
          this.resync();
        }
        break;
      case "ack":
        this.#saw(f.v, f.t);
        if (this.cids.has(f.cid) && this.cids.get(f.cid) !== f.seq) {
          this.#violation("cid-two-seqs", { cid: f.cid, seqs: [this.cids.get(f.cid), f.seq] });
        }
        this.cids.set(f.cid, f.seq);
        this.#confirm(f.cid, f.seq);
        break;
      case "preview": {
        this.#saw(f.v, f.t);
        const m = this.messages.get(f.seq);
        if (m) m.preview = f.preview;
        break;
      }
      case "presence":
        this.online = f.online;
        break;
      case "typing":
        this.emit("typing", f.user);
        return;
      case "error":
        this.emit("error", f.message);
        return;
    }
    this.emit("change");
  }
}
