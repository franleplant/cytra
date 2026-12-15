// The buyer's page: the live seat map (one WebSocket per section), picking
// seats, and following one checkout from hold to ticket. Orders are retried
// with the same order id when an answer is lost, so a retry never buys twice.
import { venueClients, FREE, HELD, SOLD, seatHash } from "/seatmap-client.js";
import { layout, drawStage, drawSeat, sectionPath, seatAt, COLORS } from "/venue.js";

const params = new URLSearchParams(location.search);
const user = /^[A-Za-z0-9_-]{1,32}$/.test(params.get("user") ?? "") ? params.get("user") : `guest${Math.floor(Math.random() * 1000)}`;
const $ = (id) => document.getElementById(id);
$("who").textContent = `buying as ${user}`;

const venue = await (await fetch("/api/venue")).json();
const geo = layout(venue);
const clients = venueClients(venue, [location.origin]);
let dirty = true;
for (const c of clients) {
  c.addEventListener("change", () => { dirty = true; renderPick(); });
  c.addEventListener("status", status);
  c.connect();
}

function status() {
  // A routine idle sync is not a reconnect: count a section only when its
  // socket is closed or its sync has gone unanswered for a while.
  const missing = clients.filter((c) => !c.open || (!c.synced && Date.now() - c.syncSentAt > 3000)).length;
  $("status").textContent = missing ? `${missing} section${missing > 1 ? "s" : ""} reconnecting…` : "live";
  $("status").className = `status ${missing ? "wait" : "live"}`;
}
setInterval(status, 1000);

// ----- picking --------------------------------------------------------------

let pick = { section: -1, seats: [] };   // section index, seat indexes
const canvas = $("seats");
const ctx = canvas.getContext("2d");

function resize() {
  const r = canvas.getBoundingClientRect();
  const px = Math.round(Math.min(r.width, r.height) * devicePixelRatio);
  if (px > 0 && canvas.width !== px) { canvas.width = canvas.height = px; dirty = true; }
}
new ResizeObserver(resize).observe(canvas);

canvas.addEventListener("click", (e) => {
  if (current && !current.done) return;
  const r = canvas.getBoundingClientRect();
  const hit = seatAt(geo, (e.clientX - r.left) / r.width, (e.clientY - r.top) / r.height);
  if (!hit) return;
  const c = clients[hit.section];
  if (c.st[hit.seat] !== FREE) return;
  if (pick.section !== hit.section) pick = { section: hit.section, seats: [] };
  const i = pick.seats.indexOf(hit.seat);
  if (i >= 0) pick.seats.splice(i, 1);
  else if (pick.seats.length < 4) pick.seats.push(hit.seat);
  dirty = true;
  renderPick();
});

const seatName = (si, seat) => {
  const s = geo.sections[si], p = s.seats[seat];
  return `${s.ring === 0 ? s.name : `Section ${s.name}`} · row ${String.fromCharCode(65 + p.row)} · seat ${p.col + 1}`;
};

function renderPick() {
  // Seats someone else took meanwhile drop out of the pick.
  if (pick.section >= 0) pick.seats = pick.seats.filter((s) => clients[pick.section].st[s] === FREE || mineHeld(pick.section, s));
  const s = geo.sections[pick.section];
  $("picked").innerHTML = pick.seats.map((seat) => `<li><span>${seatName(pick.section, seat)}</span><span>$${s.price}</span></li>`).join("");
  const n = pick.seats.length;
  $("buy").disabled = !n || (current && !current.done);
  $("buy").textContent = n ? `Hold ${n} seat${n > 1 ? "s" : ""} · $${n * s.price}` : "Hold seats";
  $("hint").textContent = n ? "We hold them for you while you pay." : "Pick up to 4 seats in one section.";
}

const mineHeld = (si, seat) => current && !current.done && current.section === si && current.seats.includes(seat);

// ----- checkout -------------------------------------------------------------

const HOLD_MS = 45_000; // people get longer than the bots to type a card number
let current = null;  // { order, section, seats, phase: holding | held | paying, ... }
const orders = [];
let nOrders = 0;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function post(path, body) {
  const r = await fetch(path, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  return { status: r.status, body: await r.json().catch(() => null) };
}

async function buy() {
  if (!pick.seats.length) return;
  const s = geo.sections[pick.section];
  const order = `o-${user}-${Date.now().toString(36)}-${++nOrders}`;
  current = { order, section: pick.section, sectionId: s.id, seats: pick.seats.slice().sort((a, b) => a - b), amount: pick.seats.length * s.price,
    phase: "holding", started: Date.now(), tries: 0, done: false };
  orders.push(current);
  pick = { section: -1, seats: [] };
  renderPick();
  renderOrder();
  const o = current;
  // The hold: retried with the same order id until the platform answers.
  for (;;) {
    o.tries++;
    try {
      const r = await post("/api/checkout", { order: o.order, buyer: user, section: s.id, seats: o.seats, hold_ms: HOLD_MS });
      if (r.status === 202 || r.status === 200) { o.phase = "held"; o.expires = r.body?.pay_by_ms ?? r.body?.expires_ms; break; }
      if (r.status === 409) { finish(o, "lost", "Someone held one of those seats first."); return; }
    } catch {}
    o.retrying = true;
    renderOrder();
    await sleep(Math.min(400 * o.tries, 2000));
  }
  o.retrying = false;
  renderOrder();
  follow(o);
}
$("buy").onclick = buy;

/** Send the payment details: the saga's `pay` event, resent until the platform answers. */
async function pay() {
  const o = current;
  if (!o || o.phase !== "held" || o.done) return;
  o.phase = "paying";
  o.paidAt = Date.now();
  renderOrder();
  for (let tries = 1; !o.done; tries++) {
    try {
      const r = await post(`/api/orders/${o.sectionId}/${o.order}/pay`, { card: `tok_${user}` });
      if (r.status === 202) return;
    } catch {}
    o.retrying = true;
    renderOrder();
    await sleep(Math.min(400 * tries, 2000));
  }
}
$("pay").onclick = pay;

/** Follow the saga until it finishes. */
async function follow(o) {
  for (;;) {
    await sleep(400);
    try {
      const r = await fetch(`/api/orders/${o.sectionId}/${o.order}`);
      if (!r.ok) continue;
      const st = await r.json();
      o.status = st.status;
      if (st.status === "complete") {
        o.output = st.output;
        const res = st.output?.result;
        if (res === "confirmed") finish(o, "confirmed");
        else if (res === "declined") finish(o, res, "Your card was declined. The seats are back on sale.");
        else if (res === "expired") finish(o, res, `Your hold ran out before the payment went through.${st.output.refunded ? ` Refunded $${st.output.refund}.` : ""}`);
        else if (res === "payment-failed") finish(o, res, `The payment provider did not answer.${st.output.refunded ? ` The charge that went through was refunded ($${st.output.refund}).` : " You were not charged."}`);
        else if (res === "abandoned") finish(o, res, "The hold ran out before you paid. The seats are back on sale.");
        else finish(o, res ?? "lost", "Those seats were taken.");
        return;
      }
      if (st.status === "errored" || st.status === "terminated") { finish(o, "error", st.error ?? "The checkout failed."); return; }
    } catch {}
    renderOrder();
  }
}

function finish(o, result, note = "") {
  Object.assign(o, { result, note, done: true, finished: Date.now() });
  renderOrder();
  renderPick();
  renderWallet();
  dirty = true;
}

function seatsState(o) {
  const c = clients[o.section];
  return o.seats.map((s) => (c.ord[s] === o.order ? c.st[s] : FREE));
}

function renderOrder() {
  const o = current;
  if (!o) return;
  $("order").hidden = false;
  const st = seatsState(o);
  const held = st.every((x) => x === HELD) || st.every((x) => x === SOLD);
  const sold = st.every((x) => x === SOLD);
  const left = o.expires ? Math.max(0, Math.ceil((o.expires - Date.now()) / 1000)) : null;
  const fail = !["confirmed", undefined].includes(o.result);
  const charging = o.phase === "paying";
  const steps = [
    ["Hold seats", o.phase === "holding" ? (o.retrying ? "no answer yet, asking again with the same order id" : "asking the section") :
      sold ? "held, then sold to you" : held && !o.done && o.phase === "held" ? `held for you · pay within ${left ?? "–"} s` : held && !o.done ? "held for you" : "held", o.phase === "holding" ? "now" : o.result === "lost" ? "fail" : "done"],
    ["Payment details", o.phase === "holding" ? "" : o.phase === "held" ? (o.done ? "not sent in time" : "card ending 4242") : "sent",
      o.phase === "holding" ? "" : o.phase === "held" ? (o.done ? "fail" : "now") : "done"],
    ["Charge card", !charging ? "" : o.result === "declined" ? "declined" : o.result === "payment-failed" ? "no answer after retries" :
      sold || o.result === "confirmed" || o.result === "expired" ? "paid" : "charging, retried with one idempotency key",
      !charging ? "" : ["declined", "payment-failed"].includes(o.result) ? "fail" : sold || o.done ? "done" : "now"],
    ["Confirm seats", o.result === "expired" ? "the hold ran out first" : sold ? "the seats are yours" : "", o.result === "expired" ? "fail" : sold ? "done" : ""],
    ["Issue tickets", o.result === "confirmed" ? (o.output?.tickets ?? []).join(" · ") : fail && o.done ? (o.output?.refunded ? "refunded instead" : "not issued") : "",
      o.result === "confirmed" ? "done" : fail && o.done ? "fail" : sold ? "now" : ""],
  ];
  $("order-title").textContent = `Checkout · $${o.amount}`;
  $("steps").innerHTML = steps.map(([t, sub, cls], i) => `<li class="${cls}"><b>${cls === "done" ? "✓" : cls === "fail" ? "✗" : i + 1}</b><span>${t}<small>${sub}</small></span></li>`).join("");
  $("order-note").textContent = o.done ? (o.result === "confirmed" ? `Done in ${((o.finished - o.started) / 1000).toFixed(1)} s. Enjoy the show.` : o.note) : `order ${o.order}`;
  $("order-note").className = `note ${o.done ? (o.result === "confirmed" ? "good" : "bad") : ""}`;
  $("pay").hidden = !(o.phase === "held" && !o.done);
  $("pay").textContent = `Pay $${o.amount}`;
}
setInterval(renderOrder, 250);

function renderWallet() {
  const mine = orders.filter((o) => o.result === "confirmed");
  $("wallet").hidden = !mine.length;
  $("tickets").innerHTML = mine.flatMap((o) => o.seats.map((seat) => {
    const s = geo.sections[o.section], p = s.seats[seat];
    return `<div class="ticket"><b>${s.ring === 0 ? s.name : `Section ${s.name}`} · ${String.fromCharCode(65 + p.row)}${p.col + 1}</b><span class="price">$${s.price}</span><span>${o.order}</span><span>${o.output?.charge_id ?? ""}</span></div>`;
  })).join("");
}

// ----- drawing --------------------------------------------------------------

function draw(now) {
  if (dirty || (current && !current.done)) {
    dirty = false;
    const k = canvas.width;
    ctx.clearRect(0, 0, k, k);
    drawStage(ctx, k);
    const pulse = 0.6 + 0.4 * Math.sin(now / 160);
    geo.sections.forEach((s, si) => {
      sectionPath(ctx, s, k);
      ctx.fillStyle = "rgba(255,255,255,.035)";
      ctx.fill();
      ctx.fillStyle = "#8f86b3";
      ctx.font = `700 ${Math.round(k * 0.017)}px ui-sans-serif, system-ui`;
      ctx.textAlign = "center";
      ctx.fillText(s.ring === 0 ? `${s.name} · $${s.price}` : s.name, s.label.x * k, s.label.y * k + k * 0.006);
      ctx.textAlign = "left";
      const c = clients[si];
      s.seats.forEach((p, i) => {
        const mine = c.by[i] === user;
        drawSeat(ctx, p, k, geo.seatR, c.st[i], c.by[i], { mine, pulse: mine ? 1 : 0.95 });
        if (pick.section === si && pick.seats.includes(i)) {
          ctx.beginPath();
          ctx.arc(p.x * k, p.y * k, geo.seatR * k * 1.15, 0, Math.PI * 2);
          ctx.fillStyle = COLORS.you;
          ctx.globalAlpha = pulse;
          ctx.fill();
          ctx.globalAlpha = 1;
        }
      });
    });
  }
  requestAnimationFrame(draw);
}
requestAnimationFrame(draw);

// For automation and checks: the page's view of every section.
window.tickets = {
  user, clients, geo, orders,
  get current() { return current; },
  /** Pick seats by section id and seat indexes, as clicks would. */
  select(sectionId, seats) {
    const si = geo.sections.findIndex((s) => s.id === sectionId);
    pick = { section: si, seats: seats.filter((s) => clients[si].st[s] === FREE).slice(0, 4) };
    dirty = true;
    renderPick();
    return pick.seats.length;
  },
  buy,
  pay,
  /** Free seats in a section, in seat order. */
  free(sectionId) {
    const c = clients.find((c) => c.section === sectionId);
    return [...c.st].flatMap((s, i) => (s === FREE ? [i] : []));
  },
  /** This page's view, for comparing with storage: version and hash per section. */
  view() {
    return clients.map((c) => ({ section: c.section, v: c.v, synced: c.synced, h: seatHash(c.st, c.by), violations: c.violations.length }));
  },
};
