# Studying celld, and how cytra relates to it

This page records what was learned from celld (studied at
`denoland/celld` main, cloned 2026-12-05, v0.6.3), what cytra reuses, what it
rebuilds, and what it does not yet do.

## What celld is

celld is an open-source daemon from Deno Land that runs a Cloudflare Workers
application (Workers, Durable Objects, KV, Queues, D1, R2, Workflows, Cron,
static assets) on your own machines, deployed from an existing
`wrangler.json`. About 116k lines of Rust plus 35k lines of JavaScript
polyfills, in three crates:

| crate | role |
| --- | --- |
| `crates/logic` | a pure decision core: no async, I/O, clocks, or dependencies. `on_event` is called by one serial actor |
| `crates/celld` | the effect executor and adapter host: V8 isolates, Web/Node APIs in JS, HTTP, bucket, replication, CLI |
| `crates/ltx` | in-process SQLite→object-store replication in the LTX format (a port of Litestream v0.5) |

The protocol (from `docs/guarantees.md`):

- **Bucket requirements.** Conditional create, conditional overwrite,
  read-after-write, ranged reads. Every node runs a four-write self-test
  (create, reject-create, update, reject-stale) before serving.
- **Ownership record.** `cells/<cell>/own.json` names the owner node session
  and a fencing epoch. Acquire = conditional create or compare-and-swap.
  Every activation advances the epoch.
- **Epoch prefix.** Each cell's LTX goes to `cells/<cell>/ltx/e<epoch>/` with
  unconditional PUTs. A stale owner can only write into a superseded prefix.
- **Acknowledgement rule (RPO=0).** A gate holds every response that could
  reveal a write until a durability proof covers it. Bucket proof: upload,
  then re-read the ownership record. Fleet proof: one or two follower nodes
  fsync the write (the "ensemble"), with a node-log recovery protocol on
  takeover.
- **Self-fencing.** A node lease `nodes/<node>.json` with a TTL (10 s),
  renewed every third. On expiry or mismatch the node stops all cells and
  exits with code 3.
- **Alarms.** SQLite holds the truth; `wake/` objects are hints that make a
  node read SQLite.
- **Routing.** Signed peer HTTP between nodes; no membership or consensus.

## Licensing

celld is Apache-2.0 (with MIT-licensed code adapted from Tokio, and MPL-2.0
Servo crates pulled in by `lol_html`). Apache-2.0 allows copying, modifying,
and redistributing, including in a separate project, provided the license and
NOTICE attribution are kept and changes are marked. The "no pull requests /
patches by email with a CLA" policy applies only to contributing back
upstream. **Permissions were not a reason to write from scratch.** cytra
vendors `crates/ltx` unchanged and records the attribution chain in
[NOTICE](../NOTICE). It uses none of the MPL crates.

## Why cytra is a new host and not a fork

The goal was actors written in Rust, with the rest of the platform kept.
celld already runs Rust through workers-rs (Rust → wasm, loaded by a JS shim
inside V8; see its `docs/wasm.md`), but that keeps V8 and JavaScript in the
loop. A native path replaces the engine, and in celld the engine is not a
separable layer:

- `js.rs` (12.7k lines), `runtime.rs` (3.6k), `pool.rs`, `actor.rs` (4.4k),
  and `crates/celld/js/*` (~35k lines of JS) are built around V8 isolates.
  The RPC payload type is `RpcData::V8` (structured clone). Even
  `engine_api.rs`, the "engine-neutral" module, is shaped by the JS surface.
- The internal test suites are not in the public repo: `lib.rs` pulls them
  in with `include!(env!("CELLD_INTERNAL_..."))`. A fork could not be
  changed safely against its own tests.
- celld's surface is the Workers API (Request/Response streams, Node compat,
  WebSockets, HTMLRewriter...). A Rust actor API is a different, much smaller
  contract.

So cytra is a new, smaller host built around wasmtime components, following
celld's protocol and bucket layout. It reuses the part that is
engine-independent and hard to get right: LTX replication.

## Concept mapping

| celld | cytra |
| --- | --- |
| Wrangler bundle (JS), `wrangler.json` | one wasm component (`wit/cytra.wit`), `cytra.json` |
| V8 isolate per cell, 128 MB heap | wasmtime instance per resident actor, 128 MB memory limit, epoch deadline |
| Durable Object class | `impl Actor` + `app!` (`crates/cytra-sdk`) |
| `ctx.storage.sql`, KV API, alarms | `storage::sql`, `storage::get/put/...`, `storage::set_alarm` |
| Input/output gates | one SQLite transaction per event, split at outbound calls; reply gated on the fleet or bucket proof (`cell.rs`, `engine.rs`) |
| `cells/<cell>/own.json`, epochs | same key, same CAS/epoch rules (`cell.rs::activate`) |
| `cells/<cell>/ltx/e<epoch>/` | same, via vendored `celld-ltx` (`EpochChain`, paged VFS, continuation markers) |
| node lease + `SELF-FENCE`, exit 3 | same (`node.rs::lease_loop`, `Node::fence`) |
| storage self-test | same four writes + ranged read (`bucket.rs::self_test`), on start and in `cytra diagnose` |
| `fleet/peer-auth.json` HMAC | same file, HMAC-SHA256 over ts + path + body (`node.rs::sign`) |
| `deploy/current.json`, `deploy-blobs/` | same keys, component validated before publish (`deploy.rs`) |
| `wake/` alarm hints, SQLite is truth | same (`cell.rs::publish_wake`, `node.rs::scan_alarms`) |
| Cron: one run per occurrence | conditional create of `cron/<hash>/<occurrence>` (`node.rs::run_crons`) |
| KV namespace = a cell | same: a host-implemented cell with its own SQLite (`cell.rs::kv_event`) |
| R2 binding in the fleet bucket | `r2/<bucket>/<key>` in the fleet bucket |
| D1 database = a cell | same: `cells/d1/<db>/`, a host-implemented cell (`d1.rs`); `cytra d1` goes through a node's signed internal route |
| Static assets, uploaded with the deployment | `deploy-assets/<sha256>` plus a manifest in `deploy/current.json`, with `_headers` and `_redirects` parsed into it at deploy time (celld stores the raw files and parses them when a node loads the index); memory cache instead of celld's disk cache (`assets.rs`, `assets/rules.rs`) |
| Queue = a cell, `queue(batch)` handler | same: cell `queue/<name>` holds the messages; the owner leases a batch durably, runs the worker's `queue` export, and settles it (`queue.rs`) |
| Workflow instance = a cell, replayed `run()` | same: cell `workflow/<name>/<id>` holds params, status, step results and deadlines; one new step per replay, durable before the next; the guest exits at a suspension, a trap in a step is a retried attempt, and a step that fails for good returns its error to `run` (`workflow.rs`) |
| `step.waitForEvent`, `instance.sendEvent`, buffered events | same: events stored in the instance's cell; a send and a pending wait (or a wait and a buffered event) meet in one transaction; the send kicks the instance (`workflow.rs`) |
| `celld dev` with a local store | `cytra dev` with an embedded S3 server (`crates/local-s3`) |
| `ctx.acceptWebSocket`, hibernation, `ws_registry.rs` | `websocket::accept`, connections held by the edge node, metadata in `_cytra_ws` (`ws.rs`) |
| WebSocket sends batched behind the output gate | an event's sends flushed after its durability proof (`cell.rs`, `Node::ws_flush`) |
| Outbound WebSockets (`ws_client.rs`, `new WebSocket()`, `fetch()` upgrade) | `websocket::connect` in an actor (held by the owner node, events and output gate shared with accepted sockets), `websocket::dial` in a worker (request-scoped) (`ws_client.rs`) |
| HTTP streams (`http_streams.rs`) | `streams` WIT interface, framed peer dispatch (`body.rs`) |
| `celld diagnose`, `cell list` | `cytra diagnose`, `cytra cells` |

One implementation detail carried over by necessity: `celld-ltx` holds a
SQLite connection across awaits, so cell futures are not `Send`. cytra runs
each cell on a fixed thread (current-thread runtime + `LocalSet`), as celld
runs cells on its own serial executor.

## The local S3 decision

The goal asked for a local S3 backend or an AWS emulator. Findings:

- MinIO has been removed from nixpkgs ("abandoned upstream"), and celld's own
  docs record a MinIO release that answered a conditional create with
  `NoSuchKey`.
- Garage and SeaweedFS are in nixpkgs, but their `If-Match` / `If-None-Match`
  support on PUT, which fencing depends on, was not verified. LocalStack and
  moto need Docker or Python and add a lot for a small need.
- celld's `celld dev` uses a SQLite-backed object store, not the S3 protocol,
  so local runs do not exercise the production client.

cytra therefore ships `local-s3`: about 700 lines over a directory, speaking
the S3 REST subset that `object_store` uses, with correct conditional writes.
It is checked by a conformance test through the real S3 client, and by the
same storage self-test every node runs. `cytra dev` embeds it, `cytra s3` runs
it standalone for multi-process fleets, and production points `--endpoint` at
R2, AWS S3, or any store that passes the self-test.

## How cytra closes celld's protocol features

| celld | cytra |
| --- | --- |
| fleet durability: follower ensemble, write-all, seal marks, recovery gate | per-cell followers named in own.json (`fol`, and `disks` for the identity of each one's disk), owed recoveries (`recs`), `FollowerCell` seal marks fsynced on the follower, fleet proof raced with the bucket proof (`cytra_logic::fleet`, `crates/cytra/src/follower.rs`) |
| epoch chains, continuation markers, paged restore | celld-ltx's `EpochChain`, `seed_continuation` and paged VFS; pages fault in through a dedicated client, hydration in the background (`replica.rs`) |
| epoch GC (`logic/epoch_gc.rs`) | adapted as `cytra_logic::gc`, run after compaction |
| input and output gates | outbound calls are output points; re-entrant calls run inside the waiting event (`cytra_logic::reentry`) |
| placement, pressure, rebalance | `cytra_logic::placement`: rendezvous with two choices, LRU shedding over resident and memory limits, idle-cell handoff |
| TLA+, deterministic simulation, fault injection | TLA+ specs checked with everystate, `cytra-sim`, trace conformance of simulator and node runs, fuzzing ([verification.md](verification.md)) |

## What cytra does not do yet

These are honest gaps relative to celld, roughly in order of importance:

1. **Fleet durability granularity.** celld streams one write-ahead log per
   node to its followers; cytra keeps one ensemble per cell epoch. A
   follower that stops answering makes writes fall back to the bucket proof
   until the owner replaces it (after three such writes, once its lease has
   lapsed). Fleet-acknowledged frames are tiered into the bucket between
   events, so a cell's next event waits for that upload: the fleet proof
   cuts the latency of an acknowledgement, not a cell's write throughput.
2. **Re-entrancy fidelity.** A re-entrant call runs on a second instance of
   the actor: it shares the database, not the first instance's in-memory
   fields (a component instance cannot be re-entered). Nesting is limited
   to four levels.
3. **Placement inputs.** Memory pressure counts actors' linear memory, not
   the process's resident set; placement does not yet weigh restore cost.
4. **Platform surface.** No containers or dynamic workers. Static assets
   have no `Range` requests, no route-pattern form of `run_worker_first`, and
   no asset-only deployments (a component is required). D1 has no
   `withSession()`, `dump()`, or `migrations list`. Queues lack message
   retention limits, pull consumers and the HTTP API. Workflows lack
   `restart`, `createBatch`, per-step timeouts, retention, and instance
   deletion, and an instance's stored step results are capped at 16 MiB
   in total (every replay receives all of them).
5. **Operations.** No OTLP telemetry, no waker lease (every node scans
   `wake/`), no GC of `cron/` claims, no GCS or Azure backends, and no replay
   protection on peer requests beyond the 60 s clock window.
6. **Verification scope.** No long-running fleet lab against real S3 (celld
   qualifies releases on one); see [verification.md](verification.md) for
   what the model and the simulator abstract.

## WebSockets and streamed bodies: semantics and limits

WebSockets follow Cloudflare's hibernation API and celld's split between the
node that holds a socket and the cell that owns the actor:

- The node that received the upgrade request (the edge) holds the client
  connection. It registers the connection before the worker runs, offers it
  to the first actor fetch that forwards the upgrade, and upgrades only when
  that actor accepted it and the response is a 101.
- Messages, closes and errors are actor events dispatched from the edge like
  any other event, one at a time per connection, so a connection's messages
  arrive in order and each runs in one transaction. After a failover they go
  to the new owner; the socket does not move. (celld cannot move a transport
  to a new owner; cytra can, because the transport never left the edge.)
- `_cytra_ws` in the actor's database holds each connection's edge node,
  session, peer address, tags and attachment. This is what lets the actor be
  evicted while connections are open, and what a new owner uses after a
  failover.
- Sends and closes are collected during the event and flushed only after the
  event's durability proof, in order, to the local socket or through one
  ordered peer sender per edge node (`/peer/ws`). A failed event's sends are
  dropped, as its writes are.
- An edge that no longer holds a connection (closed, node restarted, node
  dead or fenced) reports it, and the owner gives the actor a close event with
  code 1006. This is the only way an owner learns of a dead edge: the actor
  sees the close when it next sends to that connection, not when the edge
  dies. A fenced edge closes its sockets with 1012; a gracefully stopped edge
  closes them with 1001 and tells the actors first.
- A close the actor makes produces no close event. The close handler can
  still read the connection's attachment; the connection leaves
  `websocket::list` when the handler returns.

Outbound connections (an actor's `websocket::connect`):

- The owner node dials, during the event, after an output point (the
  event's earlier writes are durable before the handshake leaves). The
  connection gets a row in `_cytra_ws` naming the owner as its edge, plus a
  row in `_cytra_ws_client`, both in the event's transaction; if the event
  fails, the rows roll back and the connection closes.
- From then on it is served like an accepted connection: the server's
  messages, errors and close are actor events, one at a time and in order,
  each in its own transaction; sends and closes wait for the event's
  durability proof and go to the local socket.
- An outbound connection cannot hibernate: while one is open, the actor is
  not evicted when idle and placement treats it as busy (no shedding or
  rebalancing).
- It does not move. When the actor stops on its node for any reason
  (owner crash or fence, ownership lost), the connection closes without a
  close event, and the actor's next activation, on whichever node, gives it
  a close event with code 1006 for every outbound connection still
  recorded. An actor nothing reaches stays unaware until something
  activates it. celld (and Cloudflare) do not migrate outbound sockets
  either; the actor dials again from its new owner.
- A worker's `websocket::dial` socket belongs to the request: the worker
  sends and receives on it directly (`receive` with a timeout), and it
  closes when dropped or when the request's instance ends.

Streamed bodies:

- Public requests are always streamed into the worker; the SDK buffers them
  (up to 100 MB) for handlers that do not set `STREAM_REQUESTS`. Streamed
  bodies have no size limit; buffered ones keep the 100 MB cap.
- Peer dispatch is framed (`u32 length | JSON head | body`), so request and
  response bodies cross nodes as they are produced. The HMAC covers the head
  only: a streamed body is not authenticated, which is one more reason to
  keep the internal listener on a private network.
- A dispatch with a streamed request body is retried after an ownership
  change only if no byte of the body was consumed; otherwise it fails.
- In an actor, `respond-streaming` / `respond-with` is the event's commit
  point: the transaction commits, the cell runs the durability proof, and the
  head is released only after it succeeds (if it fails, the cell fences and
  the caller gets a 503 with no body bytes). The rest of the event is
  read-only, so no byte is ever released ahead of a write it could reveal.
- An actor is busy for as long as it streams a response: its other events
  wait, as with any long event. The 30 s event deadline restarts on every
  chunk read or written, so a stream that keeps moving is not cut off.
