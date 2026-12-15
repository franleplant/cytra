// The seat-map protocol, with no UI: one WebSocket per section, and checks
// on everything received. Works in the browser and in Node 22+, so the
// page, the dashboard, the bots and the checks share it.
//
// A section holds, per seat, a state (0 free, 1 held, 2 sold), a buyer and
// an order, at version `v`: the seq of the last seat change applied. A
// `ch` frame carries one event's changes, seqs `from..v`, and applies only
// right after the version held. Frames are at most once (an owner that dies
// after a commit loses the frames it had not sent), so a gap is filled with
// a sync, which answers with a snapshot.
//
// Invariants checked on what arrives:
//   - monotonic:  a section's version never goes down, across reconnects;
//   - no-dup:     no seq is applied twice;
//   - transition: a seat only goes free -> held, held -> sold or held -> free;
//                 a sold seat never changes (no seat is sold twice);
//   - same-view:  at the version the client holds, the section has its seats
//                 (a snapshot's seats, or the hash in `ok`).

export const FREE = 0, HELD = 1, SOLD = 2;
const BACKOFF_MS = [250, 500, 1000, 2000, 4000];
const IDLE_SYNC_MS = 10_000;
const SYNC_WAIT_MS = 8_000;
const ALLOWED = new Set(["0>1", "1>2", "1>0"]);

/** FNV-1a over each seat's state and buyer, the same as the section's `seat_hash`. */
export function seatHash(st, by) {
  let h = 0x811c9dc5;
  const eat = (b) => { h = Math.imul(h ^ b, 0x01000193) >>> 0; };
  const enc = new TextEncoder();
  for (let i = 0; i < st.length; i++) {
    eat(st[i]);
    for (const b of enc.encode(by[i] ?? "")) eat(b);
    eat(0xff);
  }
  return h;
}

export class SectionClient extends EventTarget {
  /**
   * @param {object} o
   * @param {string[]} o.bases  origins to connect through; each reconnect tries the next
   * @param {string} o.section  section id
   * @param {number} o.seats    seats in the section
   */
  constructor({ bases, section, seats }) {
    super();
    this.bases = bases.map((b) => b.replace(/\/$/, ""));
    this.baseIndex = 0;
    this.section = section;
    this.n = seats;
    this.st = new Uint8Array(seats);
    this.by = new Array(seats).fill(null);
    this.ord = new Array(seats).fill(null);
    this.v = 0;
    this.synced = false;
    this.violations = [];
    this.gaps = 0;
    this.reconnects = 0;
    this.snaps = 0;
    this.applied = 0;
    this.syncSentAt = 0;
    this.lastFrame = 0;
    this.attempt = 0;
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
    const url = new URL(`/api/sections/${this.section}/ws`, this.base);
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    const ws = new WebSocket(url);
    this.ws = ws;
    ws.onopen = () => {
      this.attempt = 0;
      this.lastFrame = Date.now();
      this.#sync();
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

  /** Ask for the current version (answered with `ok` or a snapshot). */
  resync() {
    if (this.open) this.#sync();
  }

  count(state) {
    let n = 0;
    for (const s of this.st) if (s === state) n++;
    return n;
  }

  #sync() {
    this.synced = false;
    this.syncSentAt = Date.now();
    this.ws.send(JSON.stringify({ t: "sync", v: this.v }));
  }

  #idleCheck() {
    if (!this.open) return;
    // A sync or its answer can be lost too (frames are at most once).
    if (!this.synced) {
      if (Date.now() - this.syncSentAt > SYNC_WAIT_MS) this.#sync();
      return;
    }
    if (Date.now() - this.lastFrame > IDLE_SYNC_MS) this.#sync();
  }

  #violation(kind, detail) {
    const v = { kind, section: this.section, ...detail };
    this.violations.push(v);
    this.emit("violation", v);
  }

  #frame(f) {
    switch (f.t) {
      case "ok":
        if (f.v !== this.v) this.#violation("ok-mismatch", { got: f.v, had: this.v });
        else if (f.h !== seatHash(this.st, this.by)) this.#violation("same-view", { v: f.v });
        this.synced = true;
        this.emit("synced");
        break;
      case "snap": {
        this.snaps++;
        if (f.v < this.v) this.#violation("monotonic", { got: f.v, had: this.v });
        if (f.v === this.v && this.v > 0 && seatHash(f.st, f.by) !== seatHash(this.st, this.by)) {
          this.#violation("same-view", { v: f.v });
        }
        // Seats this client saw sold must still be sold, by the same buyer.
        const changes = [];
        for (let i = 0; i < this.n; i++) {
          if (this.st[i] === SOLD && (f.st[i] !== SOLD || f.by[i] !== this.by[i])) {
            this.#violation("transition", { seat: i, from: SOLD, to: f.st[i], via: "snap" });
          }
          if (this.st[i] !== f.st[i] || this.by[i] !== f.by[i]) changes.push([i, f.st[i], f.by[i], f.ord[i], this.st[i]]);
        }
        this.st.set(f.st);
        this.by = f.by.slice();
        this.ord = f.ord.slice();
        this.v = f.v;
        this.synced = true;
        this.emit("change", { seats: changes, snap: true });
        this.emit("synced");
        break;
      }
      case "ch": {
        // Before the snapshot answers, every earlier change is in it.
        if (!this.synced) break;
        if (f.v <= this.v) {
          this.#violation("dup", { seq: f.v, had: this.v });
          break;
        }
        if (f.from !== this.v + 1) {
          this.gaps++;
          this.emit("gap", { from: this.v, to: f.from });
          this.#sync();
          break;
        }
        const changes = [];
        for (const [seat, st, by, ord] of f.seats) {
          const was = this.st[seat];
          if (!ALLOWED.has(`${was}>${st}`)) this.#violation("transition", { seat, from: was, to: st, seq: f.v });
          this.st[seat] = st;
          this.by[seat] = by;
          this.ord[seat] = ord;
          changes.push([seat, st, by, ord, was]);
        }
        this.applied += f.seats.length;
        this.v = f.v;
        this.emit("change", { seats: changes });
        break;
      }
    }
  }
}

/** One client per section of the venue (from GET /api/venue). */
export function venueClients(venue, bases) {
  return venue.sections.map((s) => new SectionClient({ bases, section: s.id, seats: s.rows * s.per_row }));
}
