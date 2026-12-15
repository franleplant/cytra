# tickets

A ticket drop on cytra. Orbit Hall has 516 seats in 12 sections, and The
Velvet Satellites play one night only. Thousands of buyers rush the doors,
grab seats, and pay through a checkout saga. Each section is a cell, so
the hall is spread over the fleet, and the drop keeps going while nodes
are killed.

```
browser ── WebSocket per section ──▶ Section:<id>   seats · orders · seat log · viewers
   │                                     ▲  alarm: holds expire
   │ POST /api/checkout                  │
   └──▶ worker ── hold ──────────────────┤
          │ create                       │ hold · confirm · release
          ▼                              │
     workflow checkout/<order> ──────────┘
          │ charge · refund (Idempotency-Key = order)      ┌──────────────────┐
          ├──────────────────────────────────────────────▶ │ payment provider │
          │ ticket                                         └──────────────────┘
          ▼
     d1 tickets
```

## Shape

- **`Section:<id>`** (`src/section.rs`) owns its seats (`free`, `held`,
  `sold`), one row per order, and `log`, every seat change in commit order.
  A seat goes free → held → sold, or held → free when its hold is released;
  sold is final. Every change is a log row and a `ch` frame to the section's
  viewers, written in the same event. A hold carries an expiry; the
  section's alarm releases expired holds, and `confirm` checks the expiry
  itself too, so a hold whose alarm runs late (its owner died) still cannot
  be confirmed after its time.
- **`Checkout`** (`src/checkout.rs`) is a workflow, one instance per order,
  with the order id as its instance id. It is the saga below.
- **`d1 tickets`** is the box office's record of issued tickets, kept apart
  from the sections so the checks can compare the two. It has no UNIQUE on
  (section, seat), on purpose: a seat sold twice would show up there
  instead of being hidden by a constraint.
- **The worker** (`src/lib.rs`) holds the seats, then starts the saga
  (`POST /api/checkout`), delivers payment details as a workflow event
  (`POST /api/orders/<id>/pay`), reports a saga (`GET /api/orders/<id>`),
  and forwards `/api/sections/<id>/...` to the section.

## The saga

```
hold ──▶ wait for "pay" ──▶ charge ──▶ confirm ──▶ ticket                confirmed
             │                 │          │
             │                 │          └─ hold expired ──▶ refund               expired
             │                 ├─ declined ─────────────────▶ release              declined
             │                 └─ no answer after retries ──▶ release ──▶ refund   payment-failed
             └─ no payment before the hold expires ─────────▶ release              abandoned
```

Each box is a durable step: its result is in the bucket before the next
one starts, and a replay after a crash or a failover returns stored results
instead of running steps again. A step can still run twice: when its node
dies after the side effect and before the result is stored, the new owner
runs it again. So every step is idempotent, keyed by the order id:

- `hold`, `confirm` and `release` are calls to the order's section, which
  answers a repeat with the order's current state;
- `charge` and `refund` send the order id as the provider's
  `Idempotency-Key`. The provider charges a key at most once and answers a
  repeat with the first charge. A refund of a key that was never charged
  voids the key, so a charge that arrives later is refused;
- `ticket` inserts with the primary key (order, section, seat).

The wait is `step.wait_for_event("payment", "pay", <time left on the
hold>)`. While a buyer types a card number the instance is `waiting`: it
holds no wasm instance, survives failover, and the event wakes it.

`charge` runs under `do_with` (4 retries, exponential back-off from 250 ms)
and calls the provider with `fetch_with(req, FetchOptions::timeout(1.5 s))`.
A timeout is ambiguous: the provider may have charged the card and lost
the answer. The retry carries the same key, so it either finds that charge
or makes the only one. If every attempt fails, the saga releases the seats
and refunds the key, which undoes a charge that went through unseen and
does nothing otherwise. A charge that succeeds after the hold expired is
refunded too: `confirm` refuses an expired hold.

## Protocol

One WebSocket per section, `GET /api/sections/<id>/ws`, JSON frames:

| client | server |
|---|---|
| `sync {v}` | `ok {v, h}` if `v` is current (`h` hashes the seats), else `snap {v, st, by, ord}` |
| | `ch {from, v, seats: [[seat, state, buyer, order], ...]}`: one event's changes, log seqs `from..v` |

`public/seatmap-client.js` is the client for the page, the dashboard and
the bots. It applies a `ch` only right after the version it holds, syncs
on a gap, and checks that versions never go down, no seq applies twice,
seats only go free → held → sold or held → free (a sold seat never
changes), and that its seats match the server's hash at the same version.

## Demo

```sh
just tickets-demo
# or:
cargo build -p cytra --release
(cd examples/tickets && cargo build --release --target wasm32-wasip2)
node examples/tickets/tools/demo.mjs
```

It starts local S3 (:9510), three nodes with 3 s leases (:8511, :8521,
:8531), a front door that plays the load balancer (:8500), a mock payment
provider (:9501) and a dashboard (:9500). Open http://127.0.0.1:9500 for the
dashboard (`?stage` for a 1400×1080 recording layout) and
http://127.0.0.1:8500/?user=you to buy seats yourself.

```sh
curl -X POST  http://127.0.0.1:9500/rush              # open the doors
curl -X POST 'http://127.0.0.1:9500/kill?node=b'      # kill -9 a node
curl -X POST 'http://127.0.0.1:9500/kill?node=human'  # ... the one running your checkout
curl -X POST 'http://127.0.0.1:9500/start?node=b'     # start it again
curl -X POST  http://127.0.0.1:9500/verify            # let the sale settle, then check
```

The bots: 2,000 buyers, a fifth in the first 3 s and the rest over 25 s.
Each wants 1-4 adjacent seats, holds them for 30 s, takes 2-12 s to type a
card number (6% never do), and tries again after a declined card or an
expired hold, up to three times. They share four seat-map views (two
connected to nodes directly, two through the front door) and leave the
front row of Floor L to people.

The provider declines 8% of the bots' cards (deterministically per card),
answers 5% of charge requests with a 503, and holds 10% past the client's
timeout, half of those after charging. A person's first charge attempt
always times out after charging, so a checkout from the page shows a retry
finding the first charge. Flags: `--buyers`, `--arrival`, `--hold`,
`--decline`, `--timeouts`, `--errors`, `--abandon`, `--human-first ok`,
`--lease`.

While the sale runs, a live audit reads every section's log every 2 s and
checks that no seat is sold twice and that every sold order is paid in the
ledger and never refunded. For each kill, the harness counts the running
sagas whose ownership record named the dead node.

`verify` waits until every bot is done, nothing is held and every saga has
finished, then checks, with exact counts:

- **never oversold**: in every section log no seat is sold twice and every
  transition is allowed; each log replays to its stored seats; the ticket
  table has each seat at most once and equals the sold seats, order and
  buyer included;
- **every charge is one ticket or one refund**: each charged key in the
  provider's ledger is either a sold order (same amount, a ticket per seat
  with that charge id) or refunded, never both, and every sold order is
  charged;
- **no double charges**: no seat is paid for by two unrefunded charges, and
  no bot is charged for more than one order, despite the repeated charge
  requests that timeouts, 503s and kills caused;
- **no hold leaked**: no seat is held, and every order is sold or released;
- **every saga finished**: each order's workflow is complete, and its
  result agrees with the order (confirmed ↔ sold, and an expired or failed
  payment left no unrefunded charge);
- **views agree**: every bot view, caught up on its own, holds the stored
  seats at the stored version; every bot's tickets, as it was told, are
  exactly the seats storage gives it; and the person's page reports its own
  view, which the harness compares with storage;
- **revenue**: the dashboard's revenue (the sections' totals) equals the
  ledger net of refunds and the ticket table's total.

## A run

The run behind the screenshots in this branch: two kills, node a while it
ran a person's checkout mid-charge (48 running sagas on it), then node b
(9 sections, 107 running sagas).

```
510 seats sold, none twice (510 tickets; 6 of the people's seats left)
269 charges = 261 paid orders + 8 refunds; 0 unmatched; 0 double charges
330 charge requests: 22 declined, 13 answered 503, 11 timed out after charging
320 sagas: 261 confirmed, 22 declined, 29 abandoned, 8 expired (refunded)
0 holds leaked, 0 views divergent, 0 buyers disagreeing with storage
revenue $58,500 = $60,060 charged - $1,560 refunded = ticket table
the person's page: 12/12 sections equal storage
```

## Limits

- On a busy laptop, the bucket (local-s3 writing files, three nodes
  fsyncing followers) can stall a lease renewal past a 3 s lease; a node
  then fences itself, which looks like a kill nobody made. `--lease 5000`
  gives more room at the cost of slower failover.
- The first seconds of the rush are slow: every hold creates a workflow
  instance, a cell of its own, and its first steps queue behind each other.
  A few bots' holds expire before their payment is charged; the saga
  refunds them.
- Rebalancing is slow, so a restarted node gets few sections back during a
  run.
