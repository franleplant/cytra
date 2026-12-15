# canvas

A shared 256x256 pixel canvas on rcell. Everyone with the page open paints
on it live. The canvas is 16 tiles of 64x64 pixels, and each tile is a cell:
one writer, its own log, and its own viewers' WebSockets. A fleet spreads
the tiles over its nodes and moves them when a node dies.

```
browser ── WebSocket per tile ──▶ Tile:<x-y>  pixels · paint log · viewers
                                     │ alarm (outbox)
                                     ▼
                              queue canvas-credits ──▶ worker ──▶ Board:main
```

## Shape

- **`Tile:<x-y>`** (`src/tile.rs`) holds the pixels as one 12 KiB value and
  `ops(seq, cid, by, n, px)`, the log of every paint. Both change in one
  event, so the log always replays to the pixels. Paints are
  last-writer-wins in the tile's commit order.
- **`Board:main`** (`src/board.rs`) counts pixels per painter. Credits reach
  it through a queue, at least once, and it keys each one by its paint
  (`tile`, `seq`), so each counts once.
- **The worker** (`src/lib.rs`) routes `/api/tiles/<x-y>/...` to a tile and
  `/api/board` to the board, and consumes the credits queue in batches.

A tile sends credits through an **outbox**. A paint only commits; an alarm
sends every op after the `credited` mark, then moves the mark. Sending from
the paint itself would be a dual write: the send is an output point, so the
paint would commit before the send, and a crash between the two would lose
the credit.

## Protocol

One WebSocket per tile, `GET /api/tiles/<x-y>/ws?user=U`, JSON frames:

| client | server |
|---|---|
| `sync {v}` | `ok {v}` if `v` is current, else `snap {v, px}` |
| `paint {cid, prev, px: [[i, 0xRRGGBB], ...]}` (1-256 pixels) | `px {v, cid, by, px}` to every viewer, or `ack {v, cid, seq}` for a resent cid, `retry {cid}` until `prev` is stored, or `error {cid, message}` for a refused paint |

`public/canvas-client.js` is the client for the page, the bots and the
checks. Each paint names the sender's previous unacknowledged one
(`prev`); the tile answers `retry {cid}` until that one is stored, so a
paint lost with a dying owner can never land after a later one. It resends
unacknowledged paints in order after a reconnect, applies live
`px` frames in seq order, and syncs when it sees a gap. Live frames are at
most once: a tile owner that dies after a commit loses the frames it had
not sent yet. It also syncs after 10 s of silence or when an ack is 8 s
late. It checks that versions never go down, no seq applies twice and a
cid is acknowledged at one seq.

The page uses 16 tiles, not more, because a browser opens WebSocket
handshakes to a host one at a time.

## Demo

```sh
cargo build -p rcell --release
(cd examples/canvas && cargo build --release --target wasm32-wasip2)
node examples/canvas/tools/demo.mjs
```

It starts local S3, three nodes with 3 s leases, and a front door on :8100
that plays the load balancer. Then it runs painters, vandals and a
witness. Open http://127.0.0.1:9300 for the dashboard and
http://127.0.0.1:8100/?user=you to paint.

```sh
curl -X POST 'http://127.0.0.1:9300/paint?on=1'     # painters work toward the target
curl -X POST 'http://127.0.0.1:9300/vandals?on=1'   # vandals splash paint
curl -X POST 'http://127.0.0.1:9300/kill?node=b'    # kill -9 a node
curl -X POST 'http://127.0.0.1:9300/start?node=b'   # start it again
curl -X POST  http://127.0.0.1:9300/verify          # finish and check
```

While it runs, a live audit reads every tile's log every 2 s and checks
that each paint a bot has seen acknowledged is there, at the acknowledged
seq, with the pixels and painter it was sent with. Logs only grow, so this
holds at any moment, kills included.

`verify` stops the vandals and lets the painters finish. It then waits for
every client to catch up on its own (no forced resync), and checks:

- every acknowledged paint is in its log once, at its seq, unaltered;
- every bot paint in a log was sent by that bot, acknowledged once, and not
  refused;
- each tile's log replays to its stored pixels;
- every bot connection (16 of them through the front door) holds exactly
  the stored pixels at the stored version;
- the leaderboard equals the logs, per painter;
- the picture equals the target, pixel for pixel. That last one holds by
  construction, since the painters work until it does; the others are the
  real checks.

It reports the kills, tile moves, reconnects, resends and snapshots it ran
through, and fails if any wait timed out.

Open the dashboard as http://127.0.0.1:9300/?stage for a recording layout
(1400×1080): the canvas at 960 px, node cards, the failover stopwatch and
the live audit count, with a `kill -9` flash over the picture on each kill.
