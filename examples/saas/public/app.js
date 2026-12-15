// Ferrylog's web app: an admin view of every tenant (from the D1
// directory), a signup form, and a tenant page (from the Tenant actor) with
// its invoices, usage, card and billing workflow.
const main = document.getElementById("main");
const money = (c) => "$" + ((c ?? 0) / 100).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const label = { signup: "signing up", trial: "trial", awaiting_card: "waiting for a card", charging: "charging", retrying: "retrying", active: "active", suspended: "suspended", past_due: "past due" };
const chip = (s) => `<span class="chip ${esc(s)}">${esc(label[s] ?? s)}</span>`;
let timer = null;

async function api(path, body) {
  const r = await fetch(path, body === undefined ? {} : { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  const text = await r.text();
  if (!r.ok) throw new Error(`${r.status}: ${text}`);
  return text ? JSON.parse(text) : null;
}

async function admin() {
  const { tenants } = await api("/api/admin/tenants");
  const sum = (k) => tenants.reduce((n, t) => n + t[k], 0);
  const count = (s) => tenants.filter((t) => t.stage === s).length;
  main.innerHTML = `
    <h2>Tenants</h2>
    <div class="cards">
      <div class="card"><div class="v">${tenants.length}</div><div class="k">tenants</div></div>
      <div class="card"><div class="v">${money(sum("mrr"))}</div><div class="k">MRR</div></div>
      <div class="card"><div class="v">${money(sum("collected"))}</div><div class="k">collected</div></div>
      <div class="card"><div class="v">${count("active")}</div><div class="k">active</div></div>
      <div class="card"><div class="v">${count("trial") + count("awaiting_card")}</div><div class="k">in trial</div></div>
      <div class="card"><div class="v">${sum("retries")}</div><div class="k">charge retries</div></div>
    </div>
    <table>
      <thead><tr><th>tenant</th><th>plan</th><th>stage</th><th class="num">invoices paid</th><th class="num">MRR</th><th class="num">collected</th></tr></thead>
      <tbody>${tenants.map((t) => `
        <tr class="link" data-id="${esc(t.id)}"><td>${esc(t.name)} <span class="muted">${esc(t.id)}</span></td><td>${esc(t.plan)}</td><td>${chip(t.stage)}</td>
        <td class="num">${t.paid_cycles}</td><td class="num">${money(t.mrr)}</td><td class="num">${money(t.collected)}</td></tr>`).join("")}</tbody>
    </table>
    <p class="muted">The directory is a D1 database fed by a queue from each tenant's billing workflow; it may trail the tenants by a second.</p>`;
  for (const tr of main.querySelectorAll("tr.link")) tr.onclick = () => (location.hash = `#/t/${tr.dataset.id}`);
}

async function tenant(id) {
  const [t, wf, plans] = await Promise.all([api(`/api/tenants/${id}`), api(`/api/tenants/${id}/workflow`).catch(() => null), api("/api/plans")]);
  const a = t.account, s = t.summary;
  const plan = plans.plans.find((p) => p.name === a.plan);
  const open = t.periods.find((p) => p.period === a.period);
  main.innerHTML = `
    <h2>${esc(a.name)} <span class="muted">${esc(a.id)}</span></h2>
    <div class="cards">
      <div class="card"><div class="v">${chip(a.stage)}</div><div class="k">stage</div></div>
      <div class="card"><div class="v">${esc(a.plan)}</div><div class="k">${money(plan?.price)}/month, ${plan?.included.toLocaleString()} events included</div></div>
      <div class="card"><div class="v">${money(s.collected)}</div><div class="k">collected over ${s.paid_cycles} invoices</div></div>
      <div class="card"><div class="v">${(open?.events ?? 0).toLocaleString()}</div><div class="k">events in the open period (${a.period})</div></div>
    </div>
    <div class="row">
      <button id="card" ${a.card ? "disabled" : ""}>${a.card ? "Card on file" : "Add a card"}</button>
      <button id="usage" class="ghost" ${a.stage === "suspended" ? "disabled" : ""}>Ingest 250 events</button>
      <span id="msg" class="muted"></span>
    </div>
    <h2>Invoices</h2>
    <table>
      <thead><tr><th>cycle</th><th class="num">events</th><th class="num">amount</th><th>status</th><th>charge</th><th class="num">attempts</th></tr></thead>
      <tbody>${t.invoices.map((i) => `<tr><td>${i.cycle}</td><td class="num">${i.events.toLocaleString()}</td><td class="num">${money(i.amount)}</td>
        <td>${esc(i.status)}</td><td>${esc(i.charge_id ?? "")}</td><td class="num">${i.attempts}</td></tr>`).join("") || `<tr><td colspan="6" class="muted">none yet</td></tr>`}</tbody>
    </table>
    <h2 style="margin-top:18px">Billing workflow</h2>
    <pre>${esc(JSON.stringify(wf, null, 2))}</pre>`;
  const msg = document.getElementById("msg");
  document.getElementById("card").onclick = async () => {
    try { await api(`/api/tenants/${id}/card`, { pm: `pm_card_${id}` }); msg.textContent = "card added"; route(); } catch (e) { msg.textContent = e.message; msg.className = "err"; }
  };
  document.getElementById("usage").onclick = async () => {
    try { await api(`/api/tenants/${id}/usage`, { id: `web-${crypto.randomUUID()}`, events: 250 }); msg.textContent = "250 events metered"; route(); } catch (e) { msg.textContent = e.message; msg.className = "err"; }
  };
}

function signup() {
  main.innerHTML = `
    <h2>Start a trial</h2>
    <form id="f">
      <label>Organisation <input name="name" required placeholder="Acme Analytics"></label>
      <label>Billing email <input name="email" type="email" required placeholder="billing@acme.example"></label>
      <label>Plan <select name="plan"><option value="starter">starter · $19/month</option><option value="team">team · $49/month</option><option value="scale">scale · $199/month</option></select></label>
      <button>Sign up</button>
      <span id="msg" class="muted"></span>
    </form>`;
  document.getElementById("f").onsubmit = async (e) => {
    e.preventDefault();
    const f = new FormData(e.target);
    const slug = String(f.get("name")).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "").slice(0, 28) || "org";
    const id = `${slug}-${Math.random().toString(36).slice(2, 6)}`;
    try {
      await api("/api/signup", { id, name: f.get("name"), email: f.get("email"), plan: f.get("plan") });
      location.hash = `#/t/${id}`;
    } catch (err) {
      document.getElementById("msg").textContent = err.message;
    }
  };
}

async function route() {
  clearTimeout(timer);
  const h = location.hash.slice(1) || "/";
  try {
    if (h === "/signup") return signup();
    const m = h.match(/^\/t\/([a-z0-9-]+)$/);
    if (m) await tenant(m[1]);
    else await admin();
  } catch (e) {
    main.innerHTML = `<p class="err">${esc(e.message)}</p>`;
  }
  timer = setTimeout(route, 2000);
}
window.addEventListener("hashchange", route);
route();
