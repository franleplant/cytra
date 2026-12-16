# cytra

Self-hosted, distributed **actors written in Rust**.

[![The canvas demo: 16 actors on 3 nodes, two nodes killed with kill -9, every acknowledged paint verified](docs/media/canvas-preview.gif)](docs/media/canvas.mp4)

*[examples/canvas](examples/canvas): bots and a person paint a shared canvas of
16 actors on 3 nodes while two nodes are killed with `kill -9`. 2,381 paints,
0 lost, 0 duplicated. [Full video (48 s)](docs/media/canvas.mp4).*

More demos, each run on a 3-node fleet with nodes killed mid-flight and every
result checked at the end (click a preview for the full video):

| [![Tessera render farm](docs/media/render-preview.gif)](docs/media/render.mp4) | [![Ferrylog SaaS billing](docs/media/saas-preview.gif)](docs/media/saas.mp4) | [![Orbit Hall ticket drop](docs/media/tickets-preview.gif)](docs/media/tickets.mp4) |
|---|---|---|
| **[Tessera](examples/render)**: a workflow per job fans 256 fractal tiles out on a queue rendered on every node. 2 kills; all 4 images bit-exact against a JavaScript renderer, 0 tiles stored twice. | **[Ferrylog](examples/saas)**: 200 tenants, a billing workflow each, against a payment provider that fails and loses answers. 483 invoices, each charged exactly once by the provider's ledger. | **[Orbit Hall](examples/tickets)**: 2,000 buyers rush 516 seats; checkout is a saga. A node is killed mid-charge and the new owner retries the same charge. 509 sold, 0 sold twice, 241 charges = 241 tickets. |

cytra runs Durable-Object-style actors on your own machines, with celld's fleet
model: nodes share nothing but an S3-compatible bucket, a conditional write gives
one node ownership of an actor under a fencing epoch, every actor is a SQLite
database replicated to the bucket, and a write is acknowledged only after it is
proven durable: on disk at every follower node named in the ownership record
(the fleet proof), or in the bucket with the ownership record re-read (the
bucket proof), whichever comes first.

Like celld, epochs chain (a new owner continues the database instead of
re-uploading it), large actors restore paged (pages fault in on demand),
superseded epochs are garbage collected, outbound calls are output points
and calls back into a busy actor run inside the waiting event, and cells
are placed, shed and rebalanced across the fleet.

The protocol is specified in TLA+ and model-checked with everystate, run in
a deterministic simulator under adversarial schedules, tied to the specs by
trace conformance of both simulator and real-node runs, and fuzzed. See
[docs/verification.md](docs/verification.md).

The difference from [celld](https://github.com/denoland/celld): an application
is a **WebAssembly component compiled from Rust**, run by wasmtime, instead of a
JavaScript Worker bundle run by V8. See [docs/celld-study.md](docs/celld-study.md)
for what was studied, reused, and rebuilt, and why.

Everything can be developed and tested **completely locally**: the repo ships
`local-s3`, a small S3-compatible server with correct conditional writes, and
`cytra dev` embeds it, so you need no cloud account, no Docker, and no emulator.

## Quick start

```sh
nix develop                      # Rust + wasm32-wasip2, wasm-tools, awscli, just
cargo run -p cytra -- dev examples/counter
```

```sh
curl -XPOST localhost:9876/counter/a/inc        # 1
curl -XPOST localhost:9876/counter/a/inc        # 2
curl localhost:9876/counter/a                   # {"value":2,...}
curl localhost:9876/total/a,b                   # actor-to-actor RPC
curl -XPUT -d hi localhost:9876/kv/greeting     # KV namespace
curl -XPOST 'localhost:9876/counter/a/alarm?in=1000'   # alarm adds 100
```

`cytra dev` starts an embedded S3 server (state in `.cytra/dev`), builds the
component, deploys it, starts one node, and rebuilds and redeploys on every
source change while keeping actor state. `--clean` starts from empty state.

## Writing actors

```rust
use cytra_sdk::prelude::*;

pub struct Counter;

impl Actor for Counter {
    fn new(_id: ActorId) -> Self {
        Counter
    }

    fn fetch(&mut self, req: Request) -> Result<Response> {
        let n: i64 = storage::get_json("n")?.unwrap_or(0) + 1;
        storage::put_json("n", &n)?;
        storage::sql("INSERT INTO log(at) VALUES (?)", params![now_ms()])?;
        Ok(Response::text(n.to_string()))
    }

    fn call(&mut self, method: &str, payload: Vec<u8>) -> Result<Vec<u8>> { /* typed RPC */ }
    fn alarm(&mut self) -> Result<()> { /* storage::set_alarm(...) schedules it */ }
    fn websocket_message(&mut self, ws: WebSocket, msg: Message) -> Result<()> { /* ws.send(...) */ }
}

// `/<class>/<name>/...` routes to actors; or bring your own `Worker`.
cytra_sdk::app!(actors = [Counter]);
```

Build with `cargo build --release --target wasm32-wasip2` (`crate-type = ["cdylib"]`).
The full example is [examples/counter](examples/counter/src/lib.rs);
[examples/chat](examples/chat/src/lib.rs) shows WebSockets and streamed bodies.

### WebSockets

A WebSocket is accepted by an actor, as with Durable Objects' hibernation
API. The worker forwards the upgrade request with `stub.fetch(req)`; the
actor accepts it and answers 101:

```rust
fn fetch(&mut self, req: Request) -> Result<Response> {
    let ws = websocket::accept(&["lobby"])?;            // tags
    ws.set_attachment_json(&Who { user: "ana".into() })?; // survives eviction
    Ok(Response::websocket(&ws))
}

fn websocket_message(&mut self, ws: WebSocket, msg: Message) -> Result<()> {
    for peer in websocket::all(Some("lobby"))? {
        peer.send(msg.clone())?;
    }
    Ok(())
}
```

The node that received the upgrade (the edge) holds the connection. Each
message or close is an actor event, routed to the owner like any other event
(over signed peer HTTP when the owner is another node) and run in its own
transaction. Sends are output: they leave only after the event's writes are
durable, and a failed event's sends are dropped. Connection metadata (edge,
tags, attachment) is stored in the actor's database, so the actor need not
stay resident while connections are open, and after a failover the new owner
sends through the same edge. If the edge node dies, its connections close;
the actor gets a close event (code 1006) when it next sends to one of them.

An actor can also dial a WebSocket server (Cloudflare: `fetch()` with
`Upgrade: websocket`, then `accept()`):

```rust
fn fetch(&mut self, _req: Request) -> Result<Response> {
    let up = websocket::connect_with("wss://feed.example/ws", &[("authorization", "Bearer t")], &["feed"], None)?;
    up.send("subscribe")?;                     // leaves once this event is durable
    Ok(Response::text(up.id()))
}

fn websocket_message(&mut self, ws: WebSocket, msg: Message) -> Result<()> {
    // The server's messages arrive here like a client's, one event each.
    Ok(())
}
```

The node that owns the actor holds an outbound connection, and the actor
stays resident while it is open (no idle eviction, shedding or
rebalancing). Its messages, errors and close are the actor's
`websocket_message` / `websocket_error` / `websocket_close` events,
serialized with its other events, one transaction each; sends and closes go
through the same output gate as server-side sockets. Dialing is itself an
output point: the event's earlier writes are durable before the handshake
leaves, and if the event fails the connection closes. An outbound connection
does not move: if the owner fails over, the connection closes and the new
owner gives the actor a close event (code 1006) when it activates, so the
actor can dial again (Cloudflare does not migrate outbound sockets either).
A worker dials a request-scoped socket instead: `websocket::dial(url,
headers)` returns a `ClientSocket` with `send`, `receive(timeout)` and
`close`, closed when dropped or when the request ends.

### Streamed bodies

```rust
// Worker: proxy an actor's streamed response, and stream the upload to it.
const STREAM_REQUESTS: bool = true;   // on Worker or Actor: do not buffer
fn fetch(req: Request) -> Result<Response> {
    actor("Room", "a").fetch_streaming(req, stream::request_body())?.respond()
}

// Actor: generate a large response without holding it in memory.
let mut w = stream::respond(200, &[("content-type", "application/octet-stream")])?;
for chunk in chunks { w.write(&chunk)?; }
w.finish()?;
Ok(Response::streamed())
```

In an actor, starting a streamed response is the event's commit point: the
writes made so far commit, the head is released only after they are durable,
and storage is read-only for the rest of the event. Handlers that do not set
`STREAM_REQUESTS` get `req.body` buffered, as before.

The platform surface, defined in [wit/cytra.wit](wit/cytra.wit):

| | |
| --- | --- |
| Worker | stateless entry point for every public request; `scheduled` for cron |
| Actors | `fetch`, typed `call` RPC, `alarm`; one instance per id fleet-wide, events run one at a time |
| Storage | per-actor SQLite (`storage::sql`), a key/value API in the same database, one alarm |
| Transactions | an event runs in one transaction until it calls out: every outbound call (another actor, KV, R2, D1, queues, workflows, `fetch`, WebSockets) is an output point that commits and proves the writes so far, as Cloudflare's output gate does; `Err` or a trap rolls back the writes since the last output point |
| KV | `Kv::new("BINDING")`; each namespace is itself a replicated cell |
| R2 | `Bucket::new("BINDING")`; objects stored directly in the fleet bucket |
| D1 | `D1::new("DB").prepare(sql).bind(params![..]).all()/first()/run()`, `batch(..)` (one transaction), `exec(sql)`; each database is a replicated cell with one owner, reads never upload |
| Static assets | `assets.directory` served by every node before the worker (ETag/304, `html_handling`, `not_found_handling`, `run_worker_first`, `_headers` and `_redirects` files); `Assets::new("ASSETS").fetch(req)` from the worker |
| Cron | `triggers.crons`, run once per occurrence across the fleet (5 or 6 fields) |
| WebSockets | an actor accepts an upgrade (`websocket::accept(tags)` + `Response::websocket`); messages and closes arrive as events (`websocket_message`, `websocket_close`, `websocket_error`); `ws.send`/`ws.close`, `websocket::all(tag)`, per-connection attachments; hibernatable: the actor may be evicted or fail over while connections stay open; outbound: `websocket::connect(url, headers)` from an actor (events and output gate as above, held by the owner node), `websocket::dial` from a worker (request-scoped) |
| Streams | `stream::request_body()` reads a request incrementally, `stream::respond()` writes a response as it is produced, `stub.fetch_streaming()` and `stream::fetch()` stream both ways, `StreamedResponse::respond()` proxies without copying |
| Queues | `Queue::new("BINDING").send(body, opts)` / `send_batch`, acknowledged once durable; `Worker::queue(batch)` consumes with per-message `ack`/`retry`, batching, delays, retries and a dead-letter queue; at least once, each queue is a replicated cell |
| Workflows | `WorkflowEntrypoint::run(event, step)` with durable `step.do_`, `do_with` (retries, backoff), `sleep`, `sleep_until`, `wait_for_event`; `Workflow::new("BINDING").create/get`, `status`, `pause`, `resume`, `terminate`, `send_event`; each instance is a replicated cell, replayed on resume |
| Other | `var()` (`var("CYTRA_NODE_ID")` names the node running the event, unless the app sets that variable), outbound `fetch()` and `fetch_with(req, FetchOptions::timeout(d))` (buffered responses only; gives up after `d`, head and body, and never past the event's deadline, with `e.is_timeout()`; components that use it need nodes from this release), `log::*`, `now_ms()` |
| Limits | 128 MB memory per instance; 30 s per event without progress, including time spent waiting in host calls (a streamed body resets it on progress); buffered bodies and buffered `fetch` responses up to 100 MB, streamed bodies unlimited; application SQL: one statement per call, 10 s per statement, 100,000 rows and 64 MB per result, no transaction control, ATTACH, temporary tables, virtual tables other than FTS3/4/5 and R-Tree, pragmas outside an allowlist, or `_cytra_`/`_litestream_` tables; re-entrant calls run on a second instance of the actor (shared storage, not in-memory fields), nested up to 4 deep |

Application config is `cytra.json`, the analogue of `wrangler.json`:

```json
{
  "name": "counter",
  "main": "target/wasm32-wasip2/release/counter.wasm",
  "build": "cargo build --release --target wasm32-wasip2",
  "vars": { "GREETING_TARGET": "rust actors" },
  "kv_namespaces": [{ "binding": "CACHE", "id": "cache" }],
  "r2_buckets": [{ "binding": "FILES", "bucket_name": "files" }],
  "d1_databases": [{ "binding": "DB", "database_name": "main", "migrations_dir": "migrations" }],
  "assets": { "directory": "public", "binding": "ASSETS", "not_found_handling": "single-page-application" },
  "triggers": { "crons": ["*/5 * * * *"] },
  "queues": {
    "producers": [{ "binding": "JOBS", "queue": "jobs" }],
    "consumers": [{ "queue": "jobs", "max_batch_size": 10, "max_batch_timeout": 5,
                    "max_retries": 3, "dead_letter_queue": "jobs-dlq", "retry_delay": 0,
                    "max_concurrency": 4 }]
  },
  "workflows": [{ "binding": "SIGNUP", "name": "signup", "class_name": "SignupFlow" }]
}
```

### Queues

A producer sends through a binding; `send` returns once the message is
durable in the queue's cell. The consumer is the worker's `queue` export:

```rust
impl Worker for App {
    fn fetch(req: Request) -> Result<Response> {
        Queue::new("JOBS").send(req.body, SendOptions::delay(30))?;
        Ok(Response::status(202))
    }

    fn queue(batch: MessageBatch) -> Result<()> {
        for m in &batch.messages {
            match process(&m.body) {
                Ok(()) => m.ack(),
                Err(_) => m.retry_after(10 * m.attempts), // or m.retry()
            }
        }
        Ok(()) // unsettled messages: acked on Ok, retried on Err or a trap
    }
}
```

The queue's owner node leases a batch (bumping each message's `attempts` and
hiding it until the lease expires), makes the lease durable, has the
handler run, and settles the batch. The handler runs on the live node with
the fewest batches the owner has handed out and not seen finish (the owner
included), so one queue's consumers spread over the fleet. A node still
starting (compiling the deployment) gets no batches. A peer that cannot be
reached, or refuses before starting (another deployment version, no
consumer for the queue), leaves the batch to the owner and gets none for
5 s; a peer that dies while running it leaves it to its lease. A peer
renews a batch's lease before running it and skips the batch (answering
410) if the lease expired, so a hand-over that stalls past the lease never
runs a batch that has been redelivered. While a handler runs, its node
renews the lease by the queue owner's visibility; when a renewal is
refused, or none gets through before the lease may have expired (the owner
crashed and the takeover is slower than the lease), it stops the handler's
wasm instance and does not settle, so a redelivered batch does not run
beside its first handler. A host call the stopped handler had already made
(a call to an actor, a queue send) may still complete: delivery stays at
least once. A node still starting answers peers with 503 until it has
loaded the deployment, so they run the cell or the batch themselves. A batch is due when `max_batch_size`
messages are visible or `max_batch_timeout` seconds after the oldest one
became visible; delayed and retried messages wake the queue through the same
alarm and `wake/` hints actors use. A message that fails `max_retries + 1`
deliveries moves to `dead_letter_queue`, or is dropped with a log. A crashed
owner's leases expire and the new owner redelivers them, with the attempt
counted; `message.id` is stable across redeliveries. A lease hides a batch
for the event timeout plus 2 s, and the node running the handler renews it
every third of that while the handler runs, so a handler that a host call
(an outbound fetch, a socket read) holds past the event timeout is neither
redelivered concurrently nor dropped from the `max_concurrency` count; a
lease expires only when nobody renews it. Messages sent to a queue
that no deployment consumes wait in its cell; when a node loads a deployment
that adds the consumer, it wakes the queue and they are delivered.

`max_concurrency` (1 to 250) bounds the batches leased to the consumer and
not yet settled, as on Cloudflare; unset, the bound is Cloudflare's cap of
250, and 1 makes delivery strictly serial. While that many batches are in
flight the queue leases nothing new; a settle frees a slot at once, and an
expired lease frees its slot when it expires.

### Workflows

```rust
pub struct SignupFlow;

impl WorkflowEntrypoint for SignupFlow {
    fn new() -> Self { SignupFlow }

    fn run(&mut self, event: WorkflowEvent, step: &mut WorkflowStep) -> Result<serde_json::Value> {
        let p: Params = event.payload_json()?;
        let user: String = step.do_("create-user", || create_user(&p))?;
        step.sleep("cool-off", Duration::from_secs(3600))?;
        let cfg = StepConfig { retries: RetryPolicy { limit: 3, delay: Duration::from_secs(5), backoff: Backoff::Exponential } };
        step.do_with("welcome-email", cfg, || send_email(&user))?;
        Ok(serde_json::json!({ "user": user }))
    }
}

cytra_sdk::app!(worker = App, actors = [], workflows = [SignupFlow]);
// elsewhere: Workflow::new("SIGNUP").create(Some("ann"), &params)?.status()?
```

`run` is replayed from its first line whenever the instance resumes. A
finished step returns its stored result without running again; a replay
runs at most one new step, whose result is durable in the bucket before the
replay that uses it. Put side effects and anything that must stay stable
inside steps. A step call that runs new work (a closure, the start of a
sleep or a wait) ends the replay there and does not return, so `run` never
sees a suspension as an error.

Failures follow Cloudflare. A failed attempt of a step (its closure returns
an error, panics, or the replay hits the event deadline or memory limit
while the closure runs) is retried under the step's `RetryPolicy`. After the
last retry the step returns its error to `run` (`e.is_step_failure()`), on
that replay and every later one; `run` may handle it or propagate it with
`?`, and only an error `run` returns errors the instance. A step result is
at most 1 MiB and an instance's results (plus events not yet consumed) at
most 16 MiB together, since every replay receives all of them; a result over
either limit fails its step the same way, and `send_event` refuses an event
that would pass the total. Sleeps and retry back-offs
store their deadline and arm the instance's alarm, so a waiting instance
holds no wasm instance and survives failover. `cytra workflows list SIGNUP`
and `cytra workflows status SIGNUP <id>` inspect instances.

Events work as on Cloudflare (`step.waitForEvent` / `instance.sendEvent`):

```rust
// In run(): suspend until an `approved` event arrives, or fail after a day.
let ev = step.wait_for_event("approval", "approved", Duration::from_secs(86_400))?;
let by: String = ev.payload_json()?;

// From a worker, an actor or another workflow:
Workflow::new("SIGNUP").get("ann")?.send_event("approved", &"carol")?;
```

`send_event` returns once the event is durable in the instance's cell. An
event sent before the instance reaches its wait is kept, and the first wait
for that type consumes it; each wait consumes exactly one event, oldest
first. The event and the wait meet in one transaction, so a delivered event
survives failover and a consumed one is never given to a second wait. A
waiting instance has status `waiting`, holds no wasm instance, and resumes
at once when the event arrives (the send kicks it) or when the timeout's
wake hint fires; a timeout makes `wait_for_event` return an error with
`e.is_timeout()` true, which `run` may propagate (erroring the instance) or
handle. Replays return the
stored event without waiting again.

## Running a fleet

```sh
export CYTRA_BUCKET=s3://my-bucket            # plus --endpoint for R2/MinIO/local-s3
cytra deploy examples/counter
cytra node --node-id a --listen 0.0.0.0:8080 --internal-listen 10.0.0.12:8081
cytra node --node-id b --listen 0.0.0.0:8080 --internal-listen 10.0.0.13:8081
cytra diagnose      # storage self-test + probe of every live node
cytra cells         # actor instances and their owners
cytra d1 migrations apply DB --path examples/assets-d1
cytra d1 execute DB --command "SELECT * FROM notes"
```

`cytra deploy` uploads each asset once under `deploy-assets/<sha256>` and
records a manifest (path, digest, size, content type, ETag) in the deployment
record. A node keeps asset bodies in a bounded memory cache (64 MiB by
default). Asset routing follows Cloudflare: only `GET` and `HEAD` are looked
up, `auto-trailing-slash` maps `/about` to `about.html` and `/docs/` to
`docs/index.html` and redirects (307) the other spellings, and
`not_found_handling` applies to browser navigations (`Sec-Fetch-Mode:
navigate`) while other misses go to the worker; through the binding it always
applies.

`_redirects` and `_headers` at the top of the asset directory follow
Cloudflare's syntax. `cytra deploy` parses them, stores the rules in the
manifest, and refuses an invalid file with its line number. Patterns are
paths with `:placeholder`s (one segment) and one `*` splat (captured as
`:splat`); destinations and header values substitute them. Patterns match
the percent-decoded path, and a capture is percent-encoded again when it is
substituted (a splat keeps its `/`), so a captured `%3F`, `%23` or `%0D%0A`
stays in the path instead of adding a query, a fragment or a header line, and
a local destination never starts with `//` because of a capture (`/r/*
/:splat` sends `/r//evil.com` to `/evil.com`). Paths longer than 16 KiB match
no rule.

```text
# _redirects: <from> <to> [status], the first matching line wins
/home             /                  301
/blog/*           /docs/:splat
/people/:name     /about             200
```

```text
# _headers: a pattern, then indented headers to add or `! Name` to remove
/app.js
  Cache-Control: public, max-age=31536000, immutable
/docs/*
  X-Robots-Tag: noindex
https://:tenant.example.com/*
  X-Tenant: :tenant
```

Redirects run before the file lookup, even when a file matches. Status 301,
302 (the default), 303, 307 and 308 answer with the destination as
`Location`, carrying the request's query string over unless the destination
has a query of its own (`/home /` sends `/home?ref=x` to `/?ref=x`), as
Cloudflare's asset worker does (its documentation does not state this; the
behaviour is in `workers-shared/asset-worker`, and celld drops the query);
200 serves the asset
at a local destination under the original URL, and a missing destination gets
`not_found_handling`. Every matching `_headers` rule applies, in file order,
to asset responses (including 304s and not-found fallbacks, matched against
the requested path), never to redirects or to worker responses. The first
rule that sets a header replaces its default value, and later ones append to
it with `, `, except `Set-Cookie`, which is sent once per value. Limits follow Cloudflare: 2,000 static and 100 dynamic
redirects, 1,000 characters per redirect line, 100 header rules, 2,000
characters per header line; each file is at most 100 KiB, and a rule cannot
change `connection`, `content-length` or `transfer-encoding`. With
`run_worker_first`, both files apply only to requests made through the
binding.

`cytra d1` finds a live node through the leases in the bucket and sends the
SQL to its internal listener, signed with the fleet secret; the node routes it
to the database's owner as it routes a worker's binding call. `cytra dev`
applies pending migrations at start and after every redeploy, and redeploys
when the sources, the asset directory or a migrations directory change.
Migrations are recorded in `d1_migrations` (wrangler's table), each applied
in one transaction with its record.

A node finds its peers through the bucket; there is no membership service.
Keep the internal listener on a private network: peer requests carry an HMAC
(secret in `fleet/peer-auth.json`), and bucket access is fleet-admin access.

`scripts/local-fleet.sh` (or `just fleet`) runs two node processes against the
bundled S3 server, then `kill -9`s the owner of an actor and shows the other
node take it over with every acknowledged write intact.

Reads are served from the owner's resident state: a deposed owner (its
lease lapsed, another node took over) stops serving at its own lease expiry,
and a takeover waits a 1 s guard band past it, so stale reads are bounded by
the lease and the nodes' clock disagreement. Acknowledged writes never
depend on clocks. `--deny-private-egress` refuses application requests to
loopback, private, link-local and cloud-metadata addresses. The default
router (`app!(actors = [..])`) exposes every actor class at
`/<class>/<name>/...`; bring your own `Worker` to restrict it.

**Upgrading.** Peer requests are signed over a nonce and the destination
since this release, and nodes refuse unsigned or differently signed peer
requests (accepting the old form would reopen replays). Upgrade a fleet
from an earlier version by stopping every node, then starting them on the
new version; later releases keep the wire format or say so here.

Node options for the protocol (`cytra node --help`): followers per cell
epoch (`--followers`, default 1; 0 is the bucket proof only), the chain size
above which a restore is paged, how often a cell snapshots itself, the epoch
GC grace period, and resident-cell and memory limits for shedding.

## Testing locally

```sh
just test     # = cargo test --workspace (includes the simulator and trace conformance)
just verify   # specs, tests, a simulation soak, simulator trace conformance, fuzz smoke
```

- `specs/`: the TLA+ specifications, each configuration with a pinned
  verdict (`just specs`); see [docs/verification.md](docs/verification.md).
- `crates/cytra-sim`: deterministic simulation of the protocol code over
  thousands of seeded adversarial schedules, with every deliberately broken
  variant required to be caught.
- `crates/cytra/tests/hardening.rs`: alarms retried after an outbound call
  and a failure, unproven KV writes refused, the SQL guard, host-call
  deadlines.
- `crates/cytra/tests/protocol.rs`: fleet durability through an owner's
  upload outage
  and an owner crash, a dead follower replaced, epoch GC, paged restore,
  placement, shedding, rebalancing, and spec traces of a fleet run checked
  with `everystate conform`.
- `fuzz/`: local-s3 against a model, follower seals, simulation schedules,
  LTX decoding (`just fuzz <target>`).

- `crates/local-s3/tests/conformance.rs`: the four conditional writes celld's
  storage probe requires, ranged reads, listing with pagination, bulk delete,
  multipart, all through the real `object_store` S3 client.
- `crates/cytra/tests/ltx_spike.rs`: the replication contract cytra relies on
  (every epoch prefix is self-contained after its first sync).
- `crates/cytra/tests/fleet.rs`: real wasm components on in-process fleets:
  storage, rollback, RPC, KV, R2, alarms, re-entrant calls on one node and
  across nodes, two-node single
  ownership under 40 concurrent writes, failover after a crash, idle
  eviction and restore, a fenced owner never acknowledging, cron exactly once
  per occurrence across two nodes, and redeploys that keep state.
- `crates/cytra/tests/assets_d1.rs`: the `examples/assets-d1` component:
  asset serving, 304s, redirects, SPA fallback, nearest 404 page,
  `run_worker_first`, the assets binding, the content-addressed upload; D1
  CRUD from two nodes with one owner, batch rollback, read-only queries that
  upload nothing, migrations applied once, D1 from an actor, the `cytra d1`
  path, and failover with every acknowledged write intact.
- `crates/cytra/tests/websockets_streaming.rs`: examples/chat on in-process
  fleets: a chat room with clients on two nodes, tags, attachments surviving
  hibernation, owner failover with sockets kept open, edge node death, sends
  and streamed responses held by the output gate, a 300 MB streamed response
  across a peer hop with bounded memory, streamed uploads, and streaming
  outbound fetch; outbound WebSockets to an echo server the test runs
  (echoes as events, server and actor closes, a failed dialing event, the
  actor pinned while connected, a worker's request-scoped socket), their
  sends held by the output gate, and the close event after an owner
  failover.
- `crates/cytra/tests/queues_workflows.rs`: the
  [queues-workflows example](examples/queues-workflows/src/lib.rs) on
  in-process fleets: send and consume, batching, retries then the
  dead-letter queue, delayed delivery, redelivery after the owner crashes,
  no double delivery across two nodes, lease renewal keeping a slow
  handler from being redelivered concurrently, messages sent before a
  later deployment added the consumer; workflow steps and sleeps, step
  retries then `errored`, a trap in a step retried as an attempt, a step
  that failed for good handled by `run`, a suspension never seen as an
  error, failover mid-run without re-running finished
  steps, pause, resume and terminate; `wait_for_event` resumed by
  `send_event`, events sent before the wait, a wait timing out, and an
  owner failover between a delivered event and the resume.

To run against another S3-compatible store instead, start nodes with
`--endpoint`; every node runs the conditional-write self-test before serving
and refuses a store that ignores conditions.

## Layout

| path | |
| --- | --- |
| `wit/cytra.wit` | the host/guest contract |
| `crates/cytra-sdk` | the guest SDK actors are written with |
| `crates/cytra` | the node, CLI, and `cytra dev` |
| `crates/cytra-logic` | the coordination protocol: decisions and the per-cell orchestration |
| `crates/cytra-sim` | deterministic simulation of the protocol |
| `specs` | TLA+ specifications, pinned verdicts, conformance configs |
| `fuzz` | cargo-fuzz targets |
| `crates/local-s3` | local S3-compatible server (library + binary) |
| `crates/ltx` | celld's LTX replication crate, vendored unchanged (Apache-2.0) |
| `examples/counter` | an example application |
| `examples/assets-d1` | static assets plus a D1 database |
| `examples/chat` | WebSocket chat rooms and streamed bodies (test fixture) |
| `examples/chat-app` | a complete chat app with a web UI, plus a correctness and latency harness |
| `examples/canvas` | a shared pixel canvas in 16 tile cells, with a fleet demo that kills nodes and proves the picture, logs, views and leaderboard agree |
| `examples/render` | Tessera, a render farm: each job a workflow that fans tiles out on a queue rendered in wasm on every node, with a fleet demo that kills nodes mid-render and checks every image bit-exact against a JavaScript reference |
| `examples/tickets` | a ticket drop: 516 seats in 12 section cells, a checkout saga per order (hold, wait for payment, charge with retries and an idempotency key, confirm, ticket; release and refund on failure), with a fleet demo that kills nodes mid-checkout and checks that no seat is sold twice and every charge is a ticket or a refund |
| `examples/queues-workflows` | a queue consumer and a workflow |
| `examples/saas` | a subscription SaaS whose per-tenant billing is a workflow, with a fleet demo that kills nodes mid-charge and checks every invoice was charged exactly once against a mock payment provider's ledger |

## License

Apache-2.0. `crates/ltx` is vendored from celld with its attribution chain; see
[NOTICE](NOTICE).
