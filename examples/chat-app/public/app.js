// The page: room list, one open room, composer. All room logic lives in
// chat-client.js; this file only renders it.
import { toast } from "/vendor/ui-sdk/web/toast.js";
import { RoomClient } from "/chat-client.js";

const $ = (s) => document.querySelector(s);
const USER_RE = /^[A-Za-z0-9_-]{1,32}$/;
const ROOM_RE = /^[a-z0-9-]{1,40}$/;

const state = {
  user: null,
  rooms: [],        // [{room, unread}]
  client: null,     // RoomClient for the open room
  trace: [],        // every frame received, for tools and checkers
};

// What a test harness or an agent can drive and inspect.
window.chat = {
  get user() { return state.user; },
  get room() { return state.client?.room ?? null; },
  join: (room) => navigate(room),
  send: (text) => state.client?.send(text),
  messages: () => state.client?.list() ?? [],
  pending: () => [...(state.client?.pending.keys() ?? [])],
  violations: () => state.client?.violations ?? [],
  trace: state.trace,
};

function esc(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
}

function time(ms) {
  return new Date(ms).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

async function api(path, init) {
  const r = await fetch(path, init);
  if (!r.ok) throw new Error(`${path}: ${r.status}`);
  return r.status === 204 ? null : r.json();
}

// ----- rooms ---------------------------------------------------------------

async function refreshRooms() {
  if (!state.user) return;
  try {
    const [dir, mine] = await Promise.all([api("/api/rooms"), api(`/api/users/${state.user}/rooms`)]);
    const unread = new Map(mine.map((r) => [r.room, r.unread]));
    const names = new Set([...dir.map((r) => r.room), ...mine.map((r) => r.room)]);
    if (state.client) names.add(state.client.room);
    state.rooms = [...names].sort().map((room) => ({ room, unread: room === state.client?.room ? 0 : unread.get(room) ?? 0 }));
    renderRooms();
  } catch (e) {
    console.warn(e);
  }
}

function renderRooms() {
  const box = $("#rooms");
  box.innerHTML = state.rooms
    .map(({ room, unread }) => `
      <ui-listbox-item value="${esc(room)}">
        <span># ${esc(room)}</span>
        ${unread ? `<span class="badge" aria-label="${unread} unread">${unread}</span>` : ""}
      </ui-listbox-item>`)
    .join("");
  if (state.client) box.value = state.client.room;
}

$("#rooms").addEventListener("valuechange", (e) => {
  const v = e.detail.value;
  const room = Array.isArray(v) ? v[0] : v;
  if (room && room !== state.client?.room) navigate(room);
});

$("#new-room-form").addEventListener("submit", (e) => {
  const room = new FormData(e.target).get("room").trim();
  if (ROOM_RE.test(room)) navigate(room);
  e.target.reset();
});

// ----- the open room -------------------------------------------------------

let readTimer = 0;
function markRead() {
  clearTimeout(readTimer);
  readTimer = setTimeout(() => {
    const c = state.client;
    if (!c || document.hidden || !c.v) return;
    api(`/api/users/${state.user}/read`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ room: c.room, seq: c.v }),
    }).catch(() => {});
  }, 500);
}

// Set when the view should jump to the newest message on the next render:
// the room was just opened, or this user sent something.
let stickToBottom = true;

function renderMessages() {
  const c = state.client;
  const list = $("#messages");
  const atBottom = stickToBottom || list.scrollHeight - list.scrollTop - list.clientHeight < 40;
  if (c.messages.size || c.pending.size) stickToBottom = false;
  const committed = c.list().map((m) => `
    <li data-seq="${m.seq}">
      <span class="who">${esc(m.user)}<span class="when">${time(m.at)}</span></span>
      <span class="text">${esc(m.text)}</span>
      ${m.preview ? `<div class="preview"><a href="${esc(m.preview.url)}" target="_blank" rel="noopener noreferrer">${esc(m.preview.title)}</a></div>` : ""}
    </li>`);
  const pending = [...c.pending].map(([cid, p]) => `
    <li data-pending data-cid="${esc(cid)}">
      <span class="who">${esc(c.user)}<span class="when">now</span></span>
      <span class="text">${esc(p.text)}</span>
    </li>`);
  const note = c.truncated ? [`<li><span class="truncated">Older messages not shown</span></li>`] : [];
  list.innerHTML = [...note, ...committed, ...pending].join("");
  if (atBottom) list.scrollTop = list.scrollHeight;
}

function renderHead() {
  const c = state.client;
  $("#room-name").textContent = c ? `# ${c.room}` : "Pick a room";
  $("#online").innerHTML = (c?.online ?? []).map((u) => `<span>${esc(u)}</span>`).join("");
  const s = $("#status");
  s.dataset.state = c?.state ?? "idle";
  s.textContent = c ? (c.state === "open" ? "live" : "reconnecting…") : "";
}

const typers = new Map();
function renderTyping() {
  const now = Date.now();
  for (const [u, at] of typers) if (now - at > 3000) typers.delete(u);
  const names = [...typers.keys()];
  $("#typing").textContent = names.length ? `${names.join(", ")} ${names.length > 1 ? "are" : "is"} typing…` : "";
}
setInterval(renderTyping, 1000);

function openRoom(room) {
  state.client?.close();
  stickToBottom = true;
  typers.clear();
  const c = new RoomClient({ base: location.origin, room, user: state.user, trace: (e) => state.trace.push(e) });
  state.client = c;
  let wasOpen = false;
  let everOpen = false;
  c.addEventListener("change", () => { renderMessages(); renderHead(); markRead(); });
  c.addEventListener("status", () => {
    renderHead();
    const isOpen = c.state === "open";
    if (isOpen && !wasOpen && everOpen) toast("Reconnected");
    if (!isOpen && wasOpen && !c.closed) toast("Connection lost", { description: "Unsent messages will be resent." });
    wasOpen = isOpen;
    everOpen ||= isOpen;
  });
  c.addEventListener("typing", (e) => { typers.set(e.detail, Date.now()); renderTyping(); });
  c.addEventListener("error", (e) => toast("Message refused", { description: e.detail }));
  c.addEventListener("violation", (e) => console.error("chat invariant violated", e.detail));
  c.connect();
  renderMessages();
  renderHead();
  refreshRooms();
  $("#composer textarea").focus();
}

function navigate(room) {
  if (!ROOM_RE.test(room)) return;
  if (location.pathname !== `/r/${room}`) history.pushState(null, "", `/r/${room}`);
  openRoom(room);
}

addEventListener("popstate", () => {
  const room = location.pathname.match(/^\/r\/([a-z0-9-]{1,40})$/)?.[1];
  if (room && room !== state.client?.room) openRoom(room);
});

document.addEventListener("visibilitychange", markRead);

const composer = $("#composer");
const input = $("#composer textarea");
composer.addEventListener("submit", (e) => {
  e.preventDefault();
  const text = input.value.trim();
  if (!text || !state.client) return;
  stickToBottom = true;
  state.client.send(text);
  input.value = "";
});
let lastTyping = 0;
input.addEventListener("input", () => {
  if (Date.now() - lastTyping > 2000) {
    lastTyping = Date.now();
    state.client?.typing();
  }
});

// ----- start ---------------------------------------------------------------

function start(user) {
  state.user = user;
  localStorage.setItem("chat.user", user);
  $("#me").textContent = user;
  const room = location.pathname.match(/^\/r\/([a-z0-9-]{1,40})$/)?.[1] ?? "general";
  navigate(room);
  setInterval(refreshRooms, 10_000);
}

function login() {
  const dialog = $("#login");
  $("#login-form").addEventListener("submit", (e) => {
    const user = new FormData(e.target).get("user").trim();
    if (USER_RE.test(user)) start(user);
  });
  dialog.addEventListener("openchange", (e) => {
    // Dismissed without a name: pick one.
    if (!e.detail.value && !state.user) start(`guest-${Math.random().toString(36).slice(2, 7)}`);
  });
  dialog.open = true;
}

const saved = new URLSearchParams(location.search).get("user") ?? localStorage.getItem("chat.user");
customElements.whenDefined("ui-dialog").then(() => {
  if (saved && USER_RE.test(saved)) start(saved);
  else login();
});
