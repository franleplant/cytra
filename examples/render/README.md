# Tessera: a render farm

Tessera renders deep Mandelbrot zooms on a cytra fleet. A job is a 1024x1024
image in 64 tiles. Each job runs as a workflow, which sends its tiles out on
a queue. Consumers on every node render them in wasm (9 samples a pixel, up
to 8,000 iterations a sample). Each tile is stored once, in the job's cell,
which also streams it to the browser as it lands. The image is assembled into
a PNG in the R2 bucket. Tiles are deterministic, so the demo checks every
image against a reference that `public/fractal.js` renders in JavaScript:
the PNGs and every view must equal it pixel for pixel.

```
POST /api/jobs ──▶ workflow RenderJob:<id>
                     plan ─▶ Job:<id> (spec), Farm:main (listing)
                     ┌▶ dispatch: Job.round ─▶ fresh tiles (window of 8) ─▶ queue tiles
                     │                       └▶ lost tiles ─────────────▶ queue tiles-retry
                     └── wait_for_event("rendered", 1 s) ◀┘ (until none missing)
                     assemble ─▶ R2 renders/<id>.png;  finish ─▶ Job:<id>

queue tiles / tiles-retry ──▶ worker.queue on any node:
     Job.claim ─▶ render in wasm (Job.progress every 1 s) ─▶ Job.submit (first result kept)
                                                │
                       browser ◀── WebSocket: claim, progress, tile, requeue, dupe, done
```

## Shape

- **`RenderJob`** (`src/flow.rs`) is the workflow of one job. Every side
  effect is in a step (`step.do_with`), so replaying the workflow after a
  wait or a failover of its cell repeats none of them. It loops: a
  `dispatch` step asks the job which tiles to send, sends them and records
  them, then `wait_for_event("rendered", 1 s)` waits for the next round (the
  event, sent when the last tile lands, ends the wait early).
  - **Window.** A job keeps at most 8 tiles sent and not stored, so the jobs
    running at once share the farm and render side by side instead of
    queueing behind each other.
  - **Lost tiles.** Consumers report progress to the job and beat to
    `Beats:main` (an actor that stores each node's last beat, so it
    survives a failover)
    about once a second while they render. A claimed tile is lost when its
    consumer has been silent for 2.5 s and so has its node: no beat from
    any of its consumers on any job for 2.5 s, or nothing from it in this
    job for 4 s while the job hears other nodes. Either way the node is gone, not the job's
    cell slow. A tile whose node
    still beats waits 8 s: on a loaded machine a job's cell can miss a live
    consumer for a few seconds (say, while the cell fails over), and such a
    requeue only costs a duplicate, which is dropped. A tile nobody claims
    60 s after it was sent is lost too (its message was dropped; a message
    leased to a node that died before claiming comes back by itself when
    its lease expires after 32 s). Lost
    tiles go to
    `tiles-retry`, a second queue with its own consumers, so they do not
    wait behind fresh work.
  - When no tile is missing, it assembles the PNG and records it.
- **`Job:<id>`** (`src/job.rs`) is the job's cell: the spec, the tiles
  (`tiles`, primary key the tile index), consumers' progress keyed by tile,
  queue message and attempt, a log of every send and delivery (`events`:
  sent, requeue, claim, stored, skipped, discarded), and the viewers'
  WebSockets. `round` decides what to send. A progress report for a tile
  already stored answers `done`, and the consumer stops rendering it.
- **`Farm:main`** (`src/farm.rs`) lists the jobs. The worker forwards
  WebSockets and logs only for listed jobs, so a request for an unknown id
  creates no cell.
- **The worker** (`src/lib.rs`) routes `/api/...` and consumes both queues,
  one tile a batch: `Job.claim`, render, `Job.submit`. It names its node with
  `var("CYTRA_NODE_ID")`.
- **`src/fractal.rs`** is the maths: IEEE doubles and integers only, no
  transcendental functions. `public/fractal.js` does the same operations in
  the same order. A view travels as the hex of its f64 bits, so no decimal
  round trip moves it. Both pin the same hash of a test image (`cargo test`,
  and `node tools/fractal.test.mjs`).
- **Cost cap.** A spec is refused when a tile could take more than 1.2
  billion iterations (tile² x samples² x max_iter), about 3 s of wasm on an
  idle core. Every tile then stays far below the 30 s event deadline, even on
  a busy machine; the page's click-to-zoom raises the limit only up to the
  cap.

### At least once in, exactly once stored

Queue delivery is at least once. A tile can arrive more than once: the
workflow re-sends a lost tile and the queue later redelivers the original
message when its lease expires (30 s event timeout plus 2 s), or a settle is
lost with a dying queue owner. The job's cell is the one writer of the
tiles, so it decides:

- `claim` for a tile already stored records a **skipped** duplicate and
  tells the consumer not to render it;
- `progress` for a tile already stored records an **aborted** duplicate and
  tells the consumer to stop rendering it;
- `submit` is `INSERT OR IGNORE` keyed by the tile index. A second result is
  a **discarded** duplicate. Its hash is compared with the stored one and
  logged as `same` or `differs` (`differs` would be a determinism bug).

The farm spreads over the fleet because cytra hands each leased batch to the
live node with the fewest batches in flight (see the root README, Queues).
`max_concurrency` is 9 for `tiles` and 6 for `tiles-retry`.

## Protocol

`GET /api/jobs/<id>/ws`. The client sends `{"t":"sync","have":"<hex>"}`,
where tile `i` is bit `i % 4` of hex digit `i / 4`. The job answers with a
binary `tile` frame for each stored tile not in `have`, then a `state` frame.
Live frames: `claim {i, node, attempt}`, `progress {i, node, rows}`, `tile`,
`requeue {i, from, why, round}`, `dupe {i, node, kind}`, `done {hash,
bytes}`. A binary frame is a 4-byte big-endian header length, the JSON
header (`i`, `node`, `msg`, `attempt`, `hash`, `ms`, `iters`, and `sync` when
it answers a sync), then the tile's RGB bytes.

Live frames are at most once (an owner that dies after a commit loses the
frames it had not sent), so `public/render-client.js` syncs on every connect
and every 4 s until the job is assembled. It checks that each tile's bytes
hash to its header's hash, that a tile arriving again has the same hash and
writer, and that a tile is announced live once. The job broadcasts a tile
only after its write is durable, so a second live frame for one tile would
mean it was stored twice. The client keeps every live frame's writer (node,
queue message, attempt) for the demo to check against the log.

## Demo

```sh
just render-demo
# or:
cargo build -p cytra --release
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
of the node that rendered it. A tile that is rendering fills with that
node's colour as its rows complete, and gets red hatching when that node is
dead. A lost tile picked up by another node pulses in its colour with
`↻ b → a`, flashes on landing, and keeps a red corner. While it runs, a live
audit renders every stored tile again in JavaScript (two worker threads)
and compares hashes.

`verify` stops the bots and waits for every workflow to finish. It waits
out the queue lease of the last kill or self-fence (32 s), then for every
job to show nothing in flight and the delivery counts to stay the same for
5 s. It renders the rest of the reference on every core, and checks:

- every workflow instance the platform lists (`cytra workflows list
  RENDER`) is a job it checked, and every one is `complete`;
- each bot job's stored spec is the spec the bot submitted;
- every PNG, read through the front door and decoded, equals the reference
  image pixel for pixel, and the workflow's output hash equals the
  reference's;
- every tile is stored once (one row and one `stored` event per tile),
  its hash equals the reference tile's, the witness view saw it announced
  live at most once, and for every tile it saw live, the writer it saw
  (node, queue message, attempt) is the writer in the log;
- every duplicate was dropped, with the count of skipped and discarded ones,
  and no discarded duplicate differs from the stored tile;
- every claim ended in exactly one outcome (stored, discarded, or aborted);
  or its node was killed,
  or fenced itself, within 35 s after the claim; or its handler failed and
  the queue delivered the same message again. Any other unfinished claim
  fails verify;
- every bot view (two per job: one through the front door, one straight to
  the nodes) holds the reference image, pixel for pixel, with no invariant
  violations;
- the browser page's own check (`tesseraCheck()`), when posted to `/human`.

It reports how many kills hit tiles in flight, and fails if any wait timed
out.
