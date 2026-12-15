// The page: pick a place to render, or click an image to render a deeper
// zoom around that point; watch the job's tiles land as nodes render them.
import { JobView } from "./render-client.js";
import { tileCount, cols } from "./fractal.js";
import { VIEWS, specOf, zoomInto } from "./views.js";

const NODE = { a: "#4f9dff", b: "#ffb43a", c: "#c08bff" };
const $ = (id) => document.getElementById(id);
const params = new URLSearchParams(location.search);
const user = (params.get("user") ?? "guest").replace(/[^A-Za-z0-9_-]/g, "").slice(0, 32) || "guest";
$("who").textContent = `you are ${user}`;
$("legend").innerHTML = Object.entries(NODE).map(([n, c]) => `<span><i style="background:${c}"></i>node ${n}</span>`).join("") +
  `<span>outline: the node that rendered the tile · sweep: rendering now</span>`;

const pic = $("pic").getContext("2d");
const views = new Map(); // every job view this page opened
let current = null;      // the JobView on screen
let landed = new Map();

async function submit(spec) {
  const r = await fetch("/api/jobs", { method: "POST", body: JSON.stringify(spec), headers: { "content-type": "application/json" } });
  if (!r.ok) return alert(`not submitted: ${await r.text()}`);
  const { id } = await r.json();
  show(id);
  refresh();
}

$("places").innerHTML = VIEWS.map((v, i) => `<button data-i="${i}">${v.name}</button>`).join("");
$("places").addEventListener("click", (e) => {
  const i = e.target.dataset?.i;
  if (i !== undefined) submit(specOf(VIEWS[i], user));
});

$("pic").addEventListener("click", (e) => {
  if (!current?.spec) return;
  const r = $("pic").getBoundingClientRect();
  const px = ((e.clientX - r.left) / r.width) * current.spec.width;
  const py = ((e.clientY - r.top) / r.height) * current.spec.height;
  submit(zoomInto(current.spec, px, py, 4, user));
});

function show(id) {
  let v = views.get(id);
  if (!v) {
    v = new JobView({ bases: [location.origin], id });
    v.connect();
    views.set(id, v);
  }
  current = v;
  landed = new Map();
  v.onlive ??= (e) => { if (v === current && !e.detail.sync) landed.set(e.detail.i, performance.now()); };
  v.addEventListener("tile", v.onlive);
  history.replaceState(null, "", `?user=${user}&job=${id}`);
  for (const a of document.querySelectorAll(".jobs a")) a.classList.toggle("on", a.dataset.id === id);
}

let idata = null;
function frame(now) {
  const v = current;
  pic.fillStyle = "#0b0e18"; pic.fillRect(0, 0, 768, 768);
  if (v?.spec) {
    const s = v.spec, c = cols(s), n = tileCount(s), T = 768 / c;
    if (!idata || idata.width !== s.width) idata = pic.createImageData(s.width, s.height);
    const d = idata.data, img = v.img;
    for (let p = 0, q = 0; p < img.length; p += 3, q += 4) { d[q] = img[p]; d[q + 1] = img[p + 1]; d[q + 2] = img[p + 2]; d[q + 3] = 255; }
    const off = new OffscreenCanvas(s.width, s.height);
    off.getContext("2d").putImageData(idata, 0, 0);
    pic.drawImage(off, 0, 0, 768, 768);
    for (let i = 0; i < n; i++) {
      const x = (i % c) * T, y = Math.floor(i / c) * T, t = v.tiles.get(i), f = v.inflight.get(i);
      if (!t) {
        pic.fillStyle = "rgba(11,14,24,.9)"; pic.fillRect(x, y, T, T);
        if (f) {
          const col = NODE[f.node] ?? "#888", done = ((f.rows ?? 0) / s.tile) * T;
          pic.fillStyle = col + "55"; pic.fillRect(x, y, T, done);
          pic.fillStyle = col + "33"; pic.fillRect(x, y + done, T, Math.min((12 / s.tile) * T, T - done) * (0.5 + 0.5 * Math.sin(now / 120)));
          pic.strokeStyle = col; pic.lineWidth = 3; pic.strokeRect(x + 1.5, y + 1.5, T - 3, T - 3);
        }
        continue;
      }
      const age = now - (landed.get(i) ?? -1e9);
      if (age < 1500) { pic.strokeStyle = NODE[t.node] ?? "#888"; pic.lineWidth = 6 * (1 - age / 1500) + 1; pic.strokeRect(x + 2, y + 2, T - 4, T - 4); }
    }
    $("title").textContent = s.title || v.id;
    $("status").textContent = v.done ? `done · ${v.tiles.size} tiles · click to zoom ×4` : v.tiles.size || v.inflight.size ? `${v.tiles.size}/${n} tiles · ${v.inflight.size} rendering` : "queued: the farm takes jobs in order";
  }
  requestAnimationFrame(frame);
}
requestAnimationFrame(frame);

async function refresh() {
  try {
    const { jobs } = await (await fetch("/api/jobs")).json();
    const html = jobs.slice(0, 30).map((j) =>
      `<a href="#" data-id="${j.id}" class="${current?.id === j.id ? "on" : ""}"><img src="/api/jobs/${j.id}/image.png" onerror="this.style.visibility='hidden';setTimeout(()=>{this.style.visibility='';this.src=this.src.split('?')[0]+'?r='+Date.now()},4000)" alt="">` +
      `<span>${j.title}<small>${j.by} · ${j.tiles} tiles</small></span></a>`).join("");
    if ($("jobs").dataset.html !== html) { $("jobs").innerHTML = html; $("jobs").dataset.html = html; }
    if (!current && jobs.length) show(params.get("job") ?? jobs[0].id);
  } catch {}
}
$("jobs").addEventListener("click", (e) => {
  const a = e.target.closest("a");
  if (!a) return;
  e.preventDefault();
  show(a.dataset.id);
});
refresh();
setInterval(refresh, 3000);

// The page's own check of its views: each complete view against the PNG
// the farm stored (decoded by the browser). Used by the demo's verify.
window.tesseraCheck = async () => {
  let equal = 0, total = 0;
  for (const v of views.values()) {
    if (!v.spec) continue;
    total++;
    try {
      const bmp = await createImageBitmap(await (await fetch(`/api/jobs/${v.id}/image.png`)).blob(), { colorSpaceConversion: "none", premultiplyAlpha: "none" });
      const cv = new OffscreenCanvas(bmp.width, bmp.height), cx = cv.getContext("2d");
      cx.drawImage(bmp, 0, 0);
      const d = cx.getImageData(0, 0, bmp.width, bmp.height).data;
      let same = v.complete && bmp.width === v.spec.width;
      for (let p = 0, q = 0; same && p < v.img.length; p += 3, q += 4) same = d[q] === v.img[p] && d[q + 1] === v.img[p + 1] && d[q + 2] === v.img[p + 2];
      if (same) equal++;
    } catch {}
  }
  return { views: total, equal, user };
};
