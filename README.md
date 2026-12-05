# rcell

Self-hosted, distributed **actors written in Rust**.

rcell runs Durable-Object-style actors on your own machines, with celld's fleet
model: nodes share nothing but an S3-compatible bucket, a conditional write gives
one node ownership of an actor under a fencing epoch, every actor is a SQLite
database replicated to the bucket, and a write is acknowledged only after it is
durable in the bucket and the ownership record still names the writer.

The difference from [celld](https://github.com/denoland/celld): an application
is a **WebAssembly component compiled from Rust**, run by wasmtime, instead of a
JavaScript Worker bundle run by V8. See [docs/celld-study.md](docs/celld-study.md)
for what was studied, reused, and rebuilt, and why.

Everything can be developed and tested **completely locally**: the repo ships
`local-s3`, a small S3-compatible server with correct conditional writes, and
`rcell dev` embeds it, so you need no cloud account, no Docker, and no emulator.

## Quick start

```sh
nix develop                      # Rust + wasm32-wasip2, wasm-tools, awscli, just
cargo run -p rcell -- dev examples/counter
```

```sh
curl -XPOST localhost:9876/counter/a/inc        # 1
curl -XPOST localhost:9876/counter/a/inc        # 2
curl localhost:9876/counter/a                   # {"value":2,...}
curl localhost:9876/total/a,b                   # actor-to-actor RPC
curl -XPUT -d hi localhost:9876/kv/greeting     # KV namespace
curl -XPOST 'localhost:9876/counter/a/alarm?in=1000'   # alarm adds 100
```

`rcell dev` starts an embedded S3 server (state in `.rcell/dev`), builds the
component, deploys it, starts one node, and rebuilds and redeploys on every
source change while keeping actor state. `--clean` starts from empty state.

## Writing actors

```rust
use rcell_sdk::prelude::*;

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
rcell_sdk::app!(actors = [Counter]);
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

The platform surface, defined in [wit/rcell.wit](wit/rcell.wit):

| | |
| --- | --- |
| Worker | stateless entry point for every public request; `scheduled` for cron |
| Actors | `fetch`, typed `call` RPC, `alarm`; one instance per id fleet-wide, events run one at a time |
| Storage | per-actor SQLite (`storage::sql`), a key/value API in the same database, one alarm |
| Transactions | each event is one transaction: `Err` or a trap rolls back every write |
| KV | `Kv::new("BINDING")`; each namespace is itself a replicated cell |
| R2 | `Bucket::new("BINDING")`; objects stored directly in the fleet bucket |
| Cron | `triggers.crons`, run once per occurrence across the fleet (5 or 6 fields) |
| WebSockets | an actor accepts an upgrade (`websocket::accept(tags)` + `Response::websocket`); messages and closes arrive as events (`websocket_message`, `websocket_close`, `websocket_error`); `ws.send`/`ws.close`, `websocket::all(tag)`, per-connection attachments; hibernatable: the actor may be evicted or fail over while connections stay open |
| Streams | `stream::request_body()` reads a request incrementally, `stream::respond()` writes a response as it is produced, `stub.fetch_streaming()` and `stream::fetch()` stream both ways, `StreamedResponse::respond()` proxies without copying |
| Other | `var()`, outbound `fetch()`, `log::*`, `now_ms()` |
| Limits | 128 MB memory per instance, 30 s per event (a streamed body resets it on progress), buffered bodies up to 100 MB, streamed bodies unlimited, re-entrant call cycles refused |

Application config is `rcell.json`, the analogue of `wrangler.json`:

```json
{
  "name": "counter",
  "main": "target/wasm32-wasip2/release/counter.wasm",
  "build": "cargo build --release --target wasm32-wasip2",
  "vars": { "GREETING_TARGET": "rust actors" },
  "kv_namespaces": [{ "binding": "CACHE", "id": "cache" }],
  "r2_buckets": [{ "binding": "FILES", "bucket_name": "files" }],
  "triggers": { "crons": ["*/5 * * * *"] }
}
```

## Running a fleet

```sh
export RCELL_BUCKET=s3://my-bucket            # plus --endpoint for R2/MinIO/local-s3
rcell deploy examples/counter
rcell node --node-id a --listen 0.0.0.0:8080 --internal-listen 10.0.0.12:8081
rcell node --node-id b --listen 0.0.0.0:8080 --internal-listen 10.0.0.13:8081
rcell diagnose      # storage self-test + probe of every live node
rcell cells         # actor instances and their owners
```

A node finds its peers through the bucket; there is no membership service.
Keep the internal listener on a private network: peer requests carry an HMAC
(secret in `fleet/peer-auth.json`), and bucket access is fleet-admin access.

`scripts/local-fleet.sh` (or `just fleet`) runs two node processes against the
bundled S3 server, then `kill -9`s the owner of an actor and shows the other
node take it over with every acknowledged write intact.

## Testing locally

```sh
just test     # = cargo test --workspace
```

- `crates/local-s3/tests/conformance.rs`: the four conditional writes celld's
  storage probe requires, ranged reads, listing with pagination, bulk delete,
  multipart, all through the real `object_store` S3 client.
- `crates/rcell/tests/ltx_spike.rs`: the replication contract rcell relies on
  (every epoch prefix is self-contained after its first sync).
- `crates/rcell/tests/fleet.rs`: real wasm components on in-process fleets:
  storage, rollback, RPC, KV, R2, alarms, re-entrancy, two-node single
  ownership under 40 concurrent writes, failover after a crash, idle
  eviction and restore, a fenced owner never acknowledging, cron exactly once
  per occurrence across two nodes, and redeploys that keep state.
- `crates/rcell/tests/websockets_streaming.rs`: examples/chat on in-process
  fleets: a chat room with clients on two nodes, tags, attachments surviving
  hibernation, owner failover with sockets kept open, edge node death, sends
  and streamed responses held by the output gate, a 300 MB streamed response
  across a peer hop with bounded memory, streamed uploads, and streaming
  outbound fetch.

To run against another S3-compatible store instead, start nodes with
`--endpoint`; every node runs the conditional-write self-test before serving
and refuses a store that ignores conditions.

## Layout

| path | |
| --- | --- |
| `wit/rcell.wit` | the host/guest contract |
| `crates/rcell-sdk` | the guest SDK actors are written with |
| `crates/rcell` | the node, CLI, and `rcell dev` |
| `crates/local-s3` | local S3-compatible server (library + binary) |
| `crates/ltx` | celld's LTX replication crate, vendored unchanged (Apache-2.0) |
| `examples/counter` | an example application |
| `examples/chat` | WebSocket chat rooms and streamed bodies |

## License

Apache-2.0. `crates/ltx` is vendored from celld with its attribution chain; see
[NOTICE](NOTICE).
