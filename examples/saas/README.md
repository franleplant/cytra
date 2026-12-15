# saas

Ferrylog, a small multi-tenant subscription SaaS on cytra: hosted log
search, billed per plan plus events ingested. Every tenant's billing, from
signup to its last renewal, is a durable workflow. The demo runs it on three
nodes against a mock payment provider that fails 30% of charges and a mock
email service, kills nodes with `kill -9` (one of them while it is charging
cards), and then checks the application against the outside world's
ledgers: every invoice charged exactly once, every tenant mailed once.

```
signup ──▶ worker ──▶ workflow billing/<id> ──▶ Tenant:<id>   account · usage meter · invoices
                          │  steps                    │ summaries
                          ├─▶ email service           ▼
                          └─▶ payment provider   queue directory-updates ──▶ worker ──▶ D1 directory
```

## Shape

- **`Tenant:<id>`** (`src/tenant.rs`) holds the account (plan, stage, card),
  the usage meter (one row per usage post, keyed by its id, so a retried
  post counts once) and the invoices, in the actor's own SQLite database.
  Every call the workflow makes is idempotent and returns the tenant's
  summary with a version.
- **`BillingFlow`** (`src/billing.rs`) is one workflow instance per tenant,
  with the tenant id as the instance id:

  ```
  provision -> welcome email -> sleep (trial) -> wait_for_event("card_added", timeout)
    timeout: suspend, done
    card:    invoice 0; then sleep_until(next period) and invoice 1, 2, ...
  invoice k: meter (close usage period k and price it) -> charge
  ```

  The trial is 6 s, the card wait 10 s, a billing period 10 s and there are
  3 invoices (`vars` in `cytra.json`). A charge that fails 13 times makes
  the tenant `past_due`.
- **The D1 directory** (`src/directory.rs`) has one row per tenant for the
  admin view. Writers send each new summary to the `directory-updates`
  queue, and the consumer writes up to 100 of them per D1 transaction, each
  row only if its version is newer. A D1 database is one cell, which commits
  one event at a time; a few hundred workflows writing it directly would
  queue behind each other, while queue sends from the whole fleet share
  commits.
- **The worker** (`src/lib.rs`) serves the API and the static app in
  `public/` (an admin table, a signup form, a tenant page with its invoices
  and workflow status).

## Steps run more than once; charges do not

A workflow step can run again: its closure failed and is retried, or the
node running it died after the side effect and before the step's result was
durable, and the new owner replays the instance and runs the step again.
So every side effect is made safe to repeat:

- The **charge** step sends `Idempotency-Key: inv-<tenant>-<cycle>`. The
  provider charges once per key; a repeated key with the same body gets the
  original charge back (`idempotent-replayed: true`), and a repeated key
  with a different body is refused. The amount is fixed before the charge,
  by the `meter` step, whose result is stored, so every attempt sends the
  same amount. The provider's injected failures cover both sides: a 500
  that charged nothing, and a response dropped after the charge was made
  (the caller sees a broken connection and retries).
- The **welcome email** step sends `Idempotency-Key: welcome-<tenant>`. The
  step runs at least once; the email service delivers one message per key.
- **Tenant calls** are idempotent: `close_period(k)` returns the stored
  invoice when period k is closed, `paid(k, charge)` keeps the first charge
  id (a second, different one would be counted as a conflict), and so on.
- **Card events**: the worker stores the card on the tenant, then sends
  `card_added`. A retried request may send it twice; the workflow waits
  once, so a second event is never consumed. A request retried after the
  workflow finished stores nothing new and returns 200.

## Demo

```sh
just saas-demo
# or:
cargo build -p cytra --release
(cd examples/saas && cargo build --release --target wasm32-wasip2)
node examples/saas/tools/demo.mjs
```

It starts local S3 on :9410 (objects in memory, see below), three nodes with
3 s leases on :8411, :8421 and :8431, a front door on :8400 that plays the
load balancer, the payment provider on :9401 and the email service on
:9402, and applies the D1 migration. Then the bots start: a signup storm of
200 tenants (one every 150 ms on average), usage posts every 3 s from each
live tenant, and cards added between 15% and 65% of the way through trial
plus wait by 80% of the tenants; the others never add one and are
suspended.

Open http://127.0.0.1:9400 for the dashboard (or
http://127.0.0.1:9400/?stage for the 1400×1080 recording layout: the tenant
grid on the left, node cards, MRR, collected revenue against the provider's
ledger, charge retries and the failover stopwatch on the right, and a red
`kill -9` flash over the grid on each kill). Each tile is a tenant,
coloured by stage, with the node running its workflow in the corner, one
pip per paid invoice, and red hatching while that node is dead. The app is
at http://127.0.0.1:8400.

```sh
curl -X POST 'http://127.0.0.1:9400/kill?node=b&midcharge=1'   # kill -9 b once it runs a charge
curl -X POST 'http://127.0.0.1:9400/start?node=b'              # start it again
curl -X POST  http://127.0.0.1:9400/verify                     # stop the bots, finish, check
curl -X POST  http://127.0.0.1:9400/scenario                   # all of it, scripted
```

`/scenario` runs the storm, kills b mid-charge when a third of the tenants
have signed up, restarts it 14 s later, kills c mid-charge near the end of
the storm, restarts it, and verifies. `--tenants`, `--signup-ms`,
`--usage-ms`, `--card-share` and `--fail` change the bots and the provider.

While it runs, the harness audits the provider's ledger every 0.5 s: no
customer charged twice for one cycle, no charge to a tenant whose bot never
added a card, no tenant mailed twice.

## What verify checks

`verify` stops the bots, waits until every in-flight bot request has a
definite answer (each is retried with the same id until it does), waits for
every billing workflow to finish, reads every tenant, the directory and both
ledgers, and checks:

- every workflow is `complete`, none errored or stuck, and its outcome is
  `complete`, `suspended` or `past_due`;
- each tenant whose card was acknowledged before signup + trial + wait (so
  durable before the wait's deadline) was billed, and each tenant that never
  sent a card was suspended with no charge; a card acknowledged later may go
  either way, and is counted separately;
- for every billed tenant, each cycle the workflow reached has exactly one
  charge in the provider's ledger, and none after (`past_due` stops at the
  failed cycle), and the tenant's invoice names that charge id and amount;
- every invoice bills exactly the usage metered in its period at the plan's
  price, and the usage events the API acknowledged equal the events in the
  tenant's meter;
- every tenant got exactly one welcome email in the email service's ledger
  (the step itself ran at least once: the check reports how many requests
  the key deduplicated);
- revenue on the dashboard = sum of the tenants' paid invoices = the
  provider's ledger total;
- every directory row equals its tenant's latest summary, and MRR equals the
  plan prices of the active tenants;
- each tenant that was mid-charge on a killed node was charged exactly once
  for that cycle.

It also reports the charge requests, injected 500s, lost responses and
idempotent replays the provider saw, and the kills and workflow moves.

## Local S3 in memory

The demo runs `cytra s3 --memory`. With three nodes on one laptop, each
follower flushes the drive cache on its commits (`F_FULLFSYNC`), and a
file-backed local S3 on the same disk then stalls for seconds at a time,
longer than a 3 s lease survives. The S3 process is never killed in the
demo (the nodes are), so keeping its objects in memory changes nothing the
demo checks.
