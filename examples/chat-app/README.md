# chat-app

A chat app built on cytra as an ordinary user of the platform: rooms,
presence, typing indicators, unread counts, link previews and an hourly
digest, with a web UI made from [ui-sdk](https://ui-sdk.dev/) web components.

```sh
nix develop
cargo build -p cytra --release
./target/release/cytra dev examples/chat-app      # http://127.0.0.1:9876
```

## Shape

| Piece | Kind | Owns |
|---|---|---|
| `Room:<name>` | cell | history (SQL), members, WebSocket connections |
| `User:<name>` | cell | per-room `last_seq` and `read_seq` |
| `Directory:main` | cell | room list, hourly digests |
| worker | stateless | HTTP routing, both queue consumers, the cron job |
| `public/` | assets | the page (`index.html`, `app.js`), the protocol client (`chat-client.js`), ui-sdk |

A message's path: the browser sends `{t:"send", cid, text}` on the room's
WebSocket. The room stores it (`cid` is unique, so a resend stores nothing),
queues follow-up work, and broadcasts `{t:"msg", v, msg}`. Frames leave only
after the write is durable, so a client never sees a message that a crash
could undo.

- **Unread counts:** members without an open connection are sent through
  queue `chat-unread`. The worker calls `User.bump`, which only raises a
  maximum, so a retried delivery is harmless.
- **Link previews:** the first URL goes through queue `chat-previews`. The
  worker fetches it (egress rules apply), reads its `<title>` and calls
  `Room.preview`, which broadcasts it.
- **Digest:** cron `0 * * * *` asks every room for the last hour's message
  and author counts and stores them in the directory.

There is no authentication: the user name is whatever the client sends.

## Protocol

Browser to room: `sync {after}`, `send {cid, text}`, `typing`.

Room to browser:
- `backlog {v, upto, messages, truncated, more}`. With `after: 0` it is the
  newest page. Otherwise it is the next page forward, and `more` means sync
  again from `upto`.
- `msg {v, msg}` and `ack {v, cid, seq}` (a resent cid).
- `preview {v, seq, preview}`, `presence {online}`, `typing {user}`, `error {message}`.

`v` is the room version, the highest committed `seq`. `public/chat-client.js`
implements the client side, for the page and for scripts. It resends pending
messages after a reconnect, pages forward until caught up, and checks what
it receives:

- **monotonic:** the room version it has seen never goes down;
- **no duplicate:** no seq is delivered live twice, and a cid maps to one seq.

Live frames are at most once. If a room's owner dies after committing a
message but before its frames leave, clients connected through other
nodes stay connected and never get that frame. The message itself is
durable. So the client treats a gap in live seqs as a signal, not an
error: it syncs from `upto` to fetch what it missed. It also syncs when
nothing has arrived for 10 s, or when an ack is 4 s late, so a missed
last message or a lost ack is recovered too.

`window.chat` in the page exposes `join`, `send`, `messages`, `pending`,
`violations` and `trace`, for browser automation and agents.

## Checking it

`tools/check.mjs` runs many protocol clients against a live app (Node 22+):

```sh
node tools/check.mjs --base http://127.0.0.1:9876 --rooms 4 --clients 8 --messages 30 --chaos 0.15
```

Each client sends its messages. With `--chaos P` it drops its socket with
probability P after each send, which forces reconnects, resends and
catch-up paging. The script then checks:

- every client reported no violation;
- every send was confirmed;
- the server stored each sent cid exactly once and nothing else;
- every client's view equals the server's history.

It prints confirm latency (send to own message seen) and throughput, and
exits 1 on any failure. `--json` prints one JSON line for scripting.

## Fleet demo

`tools/fleet-demo.mjs` starts local S3 and three nodes with 3 s leases,
deploys the app, and runs bots in 30 rooms, three per room. Each bot can
reconnect through any node. A front door at http://127.0.0.1:8100 plays the
load balancer: it sends each request and WebSocket to a live node, so a
browser whose node dies reconnects through another one at once. Open
http://127.0.0.1:8100/r/fleet-00?user=you to chat in the fleet. A dashboard at http://127.0.0.1:9200 shows
which node owns each room, plus message rate, confirm latency, reconnects
and violations.

```sh
cargo build -p cytra --release
(cd examples/chat-app && cargo build --release --target wasm32-wasip2)
node examples/chat-app/tools/fleet-demo.mjs

curl -X POST 'http://127.0.0.1:9200/kill?node=b'    # kill -9 a node
curl -X POST 'http://127.0.0.1:9200/start?node=b'   # bring it back
curl -X POST  http://127.0.0.1:9200/verify          # stop the bots and check every room
```

After a kill, the dead node's rooms are taken over by the others within a
few seconds, each under a new epoch. Bots connected through other nodes
stay connected. `verify` has every bot catch up, then checks that every confirmed message is stored
exactly once and that every bot's view equals the room's history.
