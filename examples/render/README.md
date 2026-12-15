# Tessera: a render farm

Tessera renders deep Mandelbrot zooms on an rcell fleet. A job is a 1024x1024
image in 64 tiles. Each job runs as a workflow, its tiles go out on a queue,
and consumers on every node render them in wasm (supersampled, 16 samples a pixel, up to 8,000
iterations a sample). Each tile is stored once in the job's cell, which also
streams it to the browser as it lands. The image is assembled into a PNG in
the R2 bucket. Tiles are deterministic, so the demo checks every image
against a reference that `public/fractal.js` renders in JavaScript, and the
two must match byte for byte.

```
POST /api/jobs ──▶ workflow RenderJob:<id>
                     plan ─▶ Job:<id> (spec), Farm:main (listing)
                     fan-out ─▶ queue tiles: 64 messages, centre first
                     ┌▶ wait_for_event("rendered", 3 s) ── check ─▶ overdue tiles ─▶ queue tiles-retry
                     └──────────────────────────────────────┘ (until none missing)
                     assemble ─▶ R2 renders/<id>.png;  finish ─▶ Job:<id>

queue tiles / tiles-retry ──▶ worker.queue on any node:
     Job.claim ─▶ render the tile in wasm ─▶ Job.submit (first result kept, later ones dropped)
                                                │
                                   browser ◀── WebSocket: claim, tile, requeue, dupe, done
```

## Shape

- **`RenderJob`** (`src/flow.rs`) is the workflow of one job. Every side
  effect is in a step (`step.do_with`), so replaying the workflow after a
  wait or a failover of its cell repeats none of them. After the fan-out it
  loops: `wait_for_event("rendered", 3 s)`, then a `check` step. The event
  wakes it as soon as the last tile is stored; the timeout turns the wait
  into a watchdog. The check asks the job which claimed tiles have shown no
  sign of life for 8 s. A consumer reports progress to the job every 2 s
  while it renders, so a slow tile (some take 20 s on a busy machine) stays
  alive and only a silent one (its node most likely died) counts. It sends
  those to
  `tiles-retry`, a second queue that has its own consumers, so a lost tile
  does not wait behind every other job's backlog. When no tile is missing
  it assembles the PNG and records it.
- **`Job:<id>`** (`src/job.rs`) is the job's cell: the spec, the tiles
  (`tiles`, primary key the tile index), a log of every delivery
  (`events`: claim, stored, skipped, discarded, requeue), and the viewers'
  WebSockets. It sends the workflow its `rendered` event when the last tile
  lands. That send is best effort: if it is lost, the next check finds
  nothing missing.
- **`Farm:main`** (`src/farm.rs`) lists the jobs.
- **The worker** (`src/lib.rs`) routes `/api/...` and consumes both queues.
  It handles one tile a batch: `Job.claim`, render (with a `Job.progress`
  call every 2 s, checked every 12 rows), `Job.submit`. It names its node
  with `var("RCELL_NODE_ID")`. Progress reports are rare on purpose: each
  is a durable event in the job's cell, which all of the job's consumers
  share. Reporting every 12 rows made renders four times slower.
- **`src/fractal.rs`** is the maths: IEEE doubles and integers only, no
  transcendental functions. `public/fractal.js` does the same operations in
  the same order. A view travels as the hex of its f64 bits, so no decimal
  round trip moves it. Both pin the same hash of a test image
  (`cargo test`).

### At least once in, exactly once stored

Queue delivery is at least once. A tile can arrive more than once for three
reasons. The workflow re-queues a tile whose node died, and the queue later
redelivers the original message when its lease expires (30 s event timeout
plus 2 s). A settle can be lost with a dying queue owner. And a slow render
can look lost. The job's cell is the one writer of the tiles, so it decides:

- `claim` for a tile already stored records a **skipped** duplicate and
  tells the consumer not to render it;
- `submit` is `INSERT OR IGNORE` keyed by the tile index. A second result is
  a **discarded** duplicate. It is compared with the stored bytes and
  logged as `same` or `differs` (`differs` would be a determinism bug).

The farm spreads over the fleet because rcell hands each leased batch to the
live node with the fewest batches in flight (see the root README, Queues).
`max_concurrency` is 9 for `tiles` and 3 for `tiles-retry`.

## Protocol

`GET /api/jobs/<id>/ws`. The client sends `{"t":"sync","have":"<hex>"}`,
where tile `i` is bit `i % 4` of hex digit `i / 4`. The job answers with a
binary `tile` frame for each stored tile not in `have`, then a `state` frame.
Live frames: `claim {i, node, attempt}`, `tile`, `requeue {i, from, round}`,
`dupe {i, node, kind}`, `done {hash, bytes}`. A binary frame is a 4-byte
big-endian header length, the JSON header (`i`, `node`, `hash`, `ms`,
`iters`), then the tile's RGB bytes. Live frames are at most once (an owner
that dies after a commit loses the frames it had not sent), so
`public/render-client.js` syncs on every connect and every 4 s until the job
is assembled. It checks that each tile's bytes hash to its header's hash and
that a tile never changes.

## Demo

```sh
just render-demo
# or:
cargo build -p rcell --release
(cd examples/render && cargo build --release --target wasm32-wasip2)
node examples/render/tools/demo.mjs
```

It starts local S3 (:9610), three nodes with 3 s leases (:8611, :8621,
:8631), and a front door on :8600 that plays the load balancer. Open
http://127.0.0.1:9600 for the dashboard, http://127.0.0.1:9600/?stage for the
1400x1080 recording layout, and http://127.0.0.1:8600/?user=you to submit
jobs (pick a place, or click an image to render a zoom ×4 around that point).

```sh
curl -X POST 'http://127.0.0.1:9600/bots?on=1&max=6'   # bots keep 3 jobs going, 6 in all
curl -X POST 'http://127.0.0.1:9600/kill?node=b'       # kill -9 a node
curl -X POST 'http://127.0.0.1:9600/start?node=b'      # start it again
curl -X POST  http://127.0.0.1:9600/verify             # finish and check
```

The dashboard shows four jobs at a time. A tile is outlined in the colour
of the node that rendered it. A tile that is rendering gets a sweep in that
node's colour, and red hatching when that node is dead. A re-rendered tile
flashes `b → a` and keeps a red corner. While it runs, a live audit renders
every stored tile again in JavaScript (two worker threads) and compares
the bytes.

`verify` stops the bots and waits for every workflow to finish. It then
waits out the queue lease of the last kill (32 s) and for deliveries to
stop, renders the rest of the reference on every core, and checks:

- every workflow is `complete`, none errored or stuck;
- every PNG, read through the front door and decoded, equals the reference
  image pixel for pixel, and the workflow's output hash equals it;
- every tile is stored exactly once (one row, one `stored` event) and its
  hash equals the reference tile's;
- every duplicate was dropped, with the count of skipped and discarded ones,
  and no discarded duplicate differs from the stored tile;
- every claim ended in a stored or discarded result; or its node was killed
  after the claim (counted as renders lost with killed nodes); or its
  handler failed and the queue delivered the same message again (counted
  as renders lost with failed handlers: a call to a cell that was failing
  over, or a render cut off by the 30 s event deadline on a loaded
  machine). Any other unfinished claim fails verify;
- every bot view (two per job: one through the front door, one straight to
  the nodes) holds the reference image, with no invariant violations;
- the browser page's own check (`tesseraCheck()`), when posted to `/human`.

It fails if any wait timed out.
