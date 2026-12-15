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
     workflow checkout/<section>-<order> ┘
          │ charge · refund (Idempotency-Key = <section>-<order>)  ┌──────────────────┐
          ├──────────────────────────────────────────────────────▶ │ payment provider │
          │ ticket                                                 └──────────────────┘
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
- **`Checkout`** (`src/checkout.rs`) is a workflow, one instance per order.
  An order id is unique within its section; the instance id and the
  payment idempotency key are `<section>-<order>`, unique across the hall.
- **`d1 tickets`** is the box office's record of issued tickets, kept apart
  from the sections so the checks can compare the two. It has no UNIQUE on
  (section, seat), on purpose: a seat sold twice would show up there
  instead of being hidden by a constraint.
- **The worker** (`src/lib.rs`) holds the seats, then starts the saga
  (`POST /api/checkout`), delivers payment details as a workflow event
  (`POST /api/orders/<section>/<order>/pay`), reports a saga
  (`GET /api/orders/<section>/<order>`; 404 only when it does not exist,
  5xx for anything transient), and forwards `/api/sections/<id>/...` to the
  section.

## The saga

```
hold ──▶ wait for "pay" ──▶ charge ──▶ confirm ──▶ ticket                confirmed
             │                 │          │
             │                 │          └─ hold expired ──▶ refund               expired
             │                 ├─ declined or voided ───────▶ release              declined
             │                 └─ no answer after retries ──▶ release ──▶ refund   payment-failed
             └─ no payment in the payment window ──────────▶ release              abandoned
```

Each box is a durable step: its result is in the bucket before the next
one starts, and a replay after a crash or a failover returns stored results
instead of running steps again. A step can still run twice: when its node
dies after the side effect and before the result is stored, the new owner
runs it again. So every step is idempotent, keyed by the order:

- `hold`, `confirm` and `release` are calls to the order's section, which
  answers a repeat with the order's current state;
- `charge` sends the order key as the provider's `Idempotency-Key`. The
  provider charges a key at most once, answers a repeat with the first
  outcome, and answers 409 "in progress" while a request with that key is
  still being processed: the saga treats that as "no answer yet" and
  retries. A 402 decline, or a 409 saying the payment was refunded or
  voided, is a final no;
- `refund` has an idempotency key of its own (`<order key>-refund`) and
  names the payment in its body. **Assumption:** the provider voids a
  payment it is asked to refund before charging it, so a charge that
  arrives later is refused (409 voided). The demo's mock keeps that
  tombstone; a provider that did not would need the saga to keep watching
  the payment after refunding it;
- `ticket` inserts with the primary key (order, section, seat).

The payment window is the hold less a quarter of it, at most 8 s off (a
10 s hold takes payment for 7.5 s, a 30 s hold for 22.5 s): the wait is
`step.wait_for_event("payment", "pay", <window left>)`, and the margin
leaves the charge and the confirm time to finish before the hold ends.
`POST /api/checkout` answers with the hold's real expiry and the end of the
window (`pay_by_ms`), and clients stop offering to pay after it. While a
buyer types a card number the instance is `waiting`: it holds no wasm
instance, survives failover, and the event wakes it.

`charge` runs under `do_with` (4 retries, exponential back-off from 250 ms)
and calls the provider with `fetch_with(req, FetchOptions::timeout(1.5 s))`.
A timeout is ambiguous: the provider may charge the card after the client
gave up. The retry carries the same key, so it either finds that charge or
makes the only one. If every attempt fails, the saga releases the seats
and refunds the payment, which undoes a charge that went through unseen
and voids the payment otherwise. A charge that succeeds after the hold
expired is refunded too: `confirm` refuses an expired hold.

Compensation does not give up quietly. Release, refund, and every step
after a charge (confirm, ticket) run in rounds: a step retried with
back-off, then a durable sleep (5 s, doubling to 5 min), then another
round, for up to 200 rounds, about 16 hours. Meanwhile the saga is
unfinished (`running` during a round, `waiting` between rounds), where
verify sees it; after the last round it errors. It never finishes with
the money kept. Section calls retry from 500 ms (exponential), so a 3-5 s
failover of a section's owner costs seconds, not the hold.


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

It starts local S3 (:9510), three nodes with 4 s leases (:8511, :8521,
:8531; internal listeners on the next port up), a front door that plays
the load balancer (:8500), a mock payment provider (:9501) and a dashboard
(:9500). Open http://127.0.0.1:9500 for the dashboard (`?stage` for a
1400×1080 recording layout) and http://127.0.0.1:8500/?user=you to buy
seats yourself.

```sh
curl -X POST  http://127.0.0.1:9500/rush              # open the doors
curl -X POST  http://127.0.0.1:9500/arm               # kill the node that sends a person's next charge
curl -X POST 'http://127.0.0.1:9500/kill?node=b'      # kill -9 a node
curl -X POST 'http://127.0.0.1:9500/start?node=b'     # start it again
curl -X POST  http://127.0.0.1:9500/verify            # close the doors, let every saga finish, check
```

**The bots.** 2,000 buyers, 6% in the first 3 s and the rest over 25 s.
Each wants 1-4 adjacent seats, holds them for 30 s (paying within 22.5 s), and pays after typing
a card number (15% at once, the rest in 1-5 s; 4% never pay, and a bot
whose payment window is too short walks away). After a declined card or an
expired hold a bot tries again, up to three times. The bots share four
seat-map views (two connected to nodes directly, two through the front
door) and leave the front row of Floor L (8 seats) to people.

**The provider** behaves like a card processor with idempotency keys:

- a request is processed after a delay, and 10% of the bots' charges are
  processed after the client's 1.5 s timeout: the card is charged after the
  client gave up;
- a request with a key that is being processed gets 409;
- a processed outcome is recorded under its key and replayed to every later
  request with that key: the charge, a decline (8% of the bots' cards,
  deterministically per card), or a processing failure (3%, a 500 that
  stays a 500 for that key, which drives the saga to `payment-failed`);
- 4% of charge requests and 25% of refund requests are refused with a 503
  before any processing;
- a refund (its own idempotency key, the payment named in the body)
  refunds a charge once, answers 409 while the payment is being processed,
  and voids a payment that was never charged: a later charge for it gets
  409 voided, and a charge after a refund gets 409 refunded.

People are exempt from the injected faults (declines, 503s, failures, slow
processing), so a person's checkout shows the kill and nothing else.

Flags: `--buyers`, `--arrival`, `--hold`, `--decline`, `--slow`,
`--errors`, `--failed`, `--refund-errors`, `--abandon`, `--lease`,
`--followers`.

**The mid-charge kill.** After `POST /arm`, the provider charges the next
card a person pays with and holds the answer. The harness finds the node
that sent the request (the process on the other end of its TCP
connection, from `lsof`), kills it with SIGKILL, and never answers. The
saga's new owner replays the charge step and sends the request again with
the same key; the provider answers with the charge it already made. The
harness traces that key's requests to their nodes, and verify requires a
repeat from another node, answered with the same charge. A kill that was
armed and never fired, or whose sending node could not be found (nothing
is killed then), fails verify.

**Supervision.** A node whose lease lapses fences itself and exits with
code 3. The harness restarts such a node at once, as a supervisor would,
because cells whose acknowledged writes only that node holds as a follower
cannot be recovered without it (activation fails closed until it is back,
retrying in the same epoch). Any other exit is a crash (restarted) or a
failed start (reported, not retried); verify lists every unprompted exit
with its kind.

While the sale runs, a live audit reads every section's log every 2 s and
checks that no seat is sold twice, that every sold order is paid in the
ledger and never refunded, and (every fifth round, re-reading whole logs)
that no log got shorter or changed under seqs it had read. For each kill,
the harness counts the running sagas whose ownership record named the dead
node.

`verify` closes the doors (no new orders), waits until every bot is done,
nothing is held and every saga has finished, then checks, with exact
counts:

- **never oversold**: in every section log no seat is sold twice and every
  transition is allowed; each log replays to its stored seats; the ticket
  table has each seat at most once and equals the sold seats, order and
  buyer included; the live audit saw no rollback;
- **every charge is one ticket or one refund**: each charged key in the
  provider's ledger is either a sold order (same amount, a ticket per seat
  with that charge id) or refunded, never both, and every sold order is
  charged;
- **no double charges**: no seat is paid for by two unrefunded charges, and
  no bot is charged for more than one order. Repeats (requests with a key
  that was already charged, answered with that charge) are counted;
- **no hold leaked**: no seat is held, and every order is sold or released;
- **every saga finished**: each order's workflow is complete, its result
  agrees with the order (confirmed ↔ sold), and a saga that did not confirm
  left no unrefunded charge. A hold with no saga (the worker died between
  the hold and the create) is accepted only if the hold was released and
  nothing was charged, and is counted;
- **views agree**: every bot view, caught up on its own, holds the stored
  seats at the stored version, and every bot that holds or was told about
  a seat holds exactly the tickets its saga's output named;
- **revenue**: the dashboard's revenue (the sections' totals) equals the
  ledger net of refunds and the ticket table's total;
- **the person**: their page's own view (version and seat hash per
  section, posted by the page's driver) equals storage, and an armed
  mid-charge kill was followed by a repeat from another node answered with
  the same charge.

On the dashboard, sold seats take the colour of the node that owned their
section when the screen saw the sale; seats sold while the screen was
reconnecting are grey. A restarted node takes new cells (new checkouts);
sections stay where they are until they are idle, so it gets few sections
back during the sale.

## A run

Two kills, on a laptop at load average 9-12. First node b, while it ran
fran's checkout: the provider held fran's charge `ch_00144`, the harness
killed b (2 sections, 74 running sagas on it), and node a replayed the
charge step and got `ch_00144` back. Then node a (7 sections, 67 running
sagas). No node exited on its own. The first sale landed 11.2 s after the
doors opened, and the sale sold out at 61.6 s; verify took 12 s.

```
510 seats sold, none twice; 510 tickets = the sold seats (6 people-only seats left)
250 charges = 246 paid orders + 4 refunds; 0 unmatched; 0 double charges
407 charge requests: 28 repeats (got the first charge), 28 got 409 in use,
    27 charged after the client gave up, 17 answered 503, 22 declined,
    12 processing failures (replayed); 16 refund requests
309 orders: 246 sold, 63 released; 0 held
309 sagas: 246 confirmed, 25 abandoned, 22 declined, 12 payment-failed,
    4 expired (refunded); 0 unfinished; no hold without a saga
48 views and 245 buyers with tickets agree with storage
revenue $58,500 = $59,700 charged - $1,200 refunded = ticket table
fran's page: 12/12 sections equal storage; mid-charge: killed b, repeat from a, same charge
checkout (POST /api/checkout, end to end): p50 5.5 s, p90 9.8 s, max 20.4 s
    the hold: p50 1.2 s, p90 4.3 s; the workflow create: p50 3.2 s, p90 6.5 s
```

A run of the same rush without kills sold out at 49.4 s with 0 expired
holds and 0 refunds; with the two kills, 4 holds expired while their
section or saga changed owner, and were refunded.

**Where a checkout's time goes.** On an idle fleet a checkout takes about
130 ms: the hold (one section write) and creating the saga, a new cell
whose activation and first commits are about 15 sequential bucket
operations. Under the rush on this laptop those operations slow down,
mostly because the nodes' follower copies are flushed to the drive on
every commit (on macOS each flush is an `F_FULLFSYNC`, which flushes the
drive for every process using it), and local-s3 shares that drive. The
same rush with `--followers 0` (bucket proof only) had creates at p50
1.3 s and the first sales within 5 s. Two platform changes on this branch
cut the work per commit (a follower append now flushes once instead of
twice; a workflow step no longer rewrites its wake hint), and the harness
no longer queues requests in its own connection pools, which had added
several seconds; the demo keeps the default of one follower per cell.


## Limits

- The bucket is local-s3 on a laptop shared with other work, and nodes
  fsync their follower copies. Under the rush a lease renewal can take
  over a second, and a node whose renewal does not land in time fences
  itself. The demo uses 4 s leases (failover in about 5 s) and restarts a
  fenced node; with 3 s leases, runs on a busy machine saw nodes fence.
- The first sales land about 9-12 s after the doors open (about 5 s with
  `--followers 0`): a sale is a hold, a workflow create and four durable
  saga steps, each a proven commit, while some 200 checkouts start at once
  on one laptop (see "Where a checkout's time goes").
- Sold-seat colours are the owner the screen knew when it saw the sale
  (polled every 0.3 s), not a record kept by the section.
