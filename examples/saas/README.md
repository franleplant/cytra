# saas

Ferrylog, a small multi-tenant subscription SaaS on cytra: hosted log
search, billed per plan plus events ingested. Every tenant's billing, from
signup to its last renewal, is a durable workflow. The demo runs it on three
nodes against a mock payment provider and a mock email service that drop,
refuse and lose requests, kills nodes with `kill -9` (each one while it
waits for the answer to a charge the provider has already made), and then
checks the application against the outside world's ledgers.

```
signup ──▶ worker ──▶ workflow billing/<id> ──▶ Tenant:<id>   account · usage meter · invoices
                          │  steps                    │ summaries
                          ├─▶ email service           ├─▶ queue directory-updates ──▶ worker ──▶ D1 directory
                          ├─▶ payment provider        └─▶ telemetry sink (the dashboard)
```

## Shape

- **`Tenant:<id>`** (`src/tenant.rs`) holds the account (plan, stage, card,
  card deadline), the usage meter (one row per usage post, keyed by its id,
  so a retried post counts once) and the invoices, in the actor's own SQLite
  database. Every call the workflow makes is idempotent and returns the
  tenant's summary with a version.
- **`BillingFlow`** (`src/billing.rs`) is one workflow instance per tenant,
  with the tenant id as the instance id:

  ```
  provision -> welcome email -> sleep (trial) -> card deadline
    -> wait_for_event("card_added") until the deadline -> settle the trial
    no card: suspended, done
    card:    invoice 0; then sleep_until(next period) and invoice 1, 2, ...
  invoice k: meter (close usage period k and price it), then up to 4 charge
             attempts with a dunning pause before each new one
  ```

  The trial is 6 s, the card wait 10 s, a billing period 10 s and there are
  3 invoices (`vars` in `cytra.json`). An invoice whose 4 attempts are all
  refused makes the tenant `past_due`.
- **The D1 directory** (`src/directory.rs`) has one row per tenant for the
  admin view. Writers send each new summary to the `directory-updates`
  queue, and the consumer writes up to 100 of them per D1 transaction, each
  row only if its version is newer. A D1 database is one cell, which commits
  one event at a time; a few hundred workflows writing it directly would
  queue behind each other, while queue sends from the whole fleet share
  commits.
- **Telemetry**: each stage change is also posted, best effort, to
  `TELEMETRY_URL`, an operator's sink outside the fleet. The demo's
  dashboard follows it, so the picture keeps moving while a killed node's
  cells (the directory's among them) wait for a new owner.
- **The worker** (`src/lib.rs`) serves the API and the static app in
  `public/` (an admin table, a signup form, a tenant page with its invoices
  and workflow status).

## What the mocks model, and what the app does

The mock provider and email service (`tools/mocks.mjs`) model a
simplification of real payment APIs, chosen to be what the app relies on:

- A request that reaches the service is executed once per
  `Idempotency-Key`, and its result is recorded under the key, whatever it
  was: a charge, a decline (402) or a processing error (500). The same key
  with the same body gets the recorded result back, without a second
  execution; with a different body it is refused (409, not recorded).
- A request whose key another request is still executing is refused (409,
  not recorded).
- A request that never reaches it (the connection fails first) leaves no
  record; repeating the key executes it.
- `GET /v1/charges?key=K` returns K's record; 404 means K has not been
  executed so far. A request with K may still be in transit, or held by a
  stalled client, and execute later; the harness's second kill makes the
  provider hold one for 25 s before executing it.
- One execution per key is all the provider guarantees. A new key for an
  invoice can charge it again.

The app keeps every invoice to at most one charge on top of that:

- Each attempt's request body is fixed: the amount by the `meter` step
  (its result is stored), the card by the tenant, which pins the card to
  the attempt when the attempt first starts. A retry of the attempt's key
  sends the same body even if the tenant replaced its card meanwhile.
- Only a recorded refusal (402, or a 500 the service reports as processed)
  is final for its key. The next attempt waits (dunning: 3 s, 4.5 s, 6 s)
  and uses a new key, `inv-<tenant>-<cycle>-a<n>`.
- Anything else (no answer, a 409, an unexpected status) is retried with
  the same key for about 11 s. Then the workflow looks the key up: a record
  settles it (a charge whose answers were all lost is found and recorded as
  paid), and a 404 sends the workflow back to posting the same key, which
  either executes it now or returns what an earlier request did. Rounds are
  separated by durable pauses of 5 s growing to 60 s. An unrecorded key is
  never given up, so the workflow never issues a new key, or errors, while
  an attempt's outcome is unknown.
- Every step that touches the tenant (recording a paid charge among them)
  is also retried without limit, with durable pauses: a charge made always
  ends up recorded, however long the tenant stays unreachable.
- The card pin is durable before the request leaves: `charging` is a call
  to the tenant actor, answered only once its writes are durable.
- The welcome email follows the same rules with `welcome-<tenant>-a<n>`, so
  each tenant gets at most one email, and exactly one unless every attempt
  is refused.

**Cards.** The tenant, not the workflow's event, decides whether a card is
in time. When the trial ends, a step stores the card deadline on the tenant
(the first one stays) and the workflow waits for `card_added` until that
deadline; the event only wakes it early. Then `settle_trial` asks the
tenant. `add_card` and `settle_trial` run one at a time in the tenant, so a
card it accepted (200) is always billed. Once the deadline passed with no
card on file, the first `add_card` or `settle_trial` records the decision,
and every later request is refused (410) and the tenant stays suspended.
A tenant that is billing may replace its card; attempts already started
keep the card pinned to them.

**Usage** is refused (402) once a tenant is suspended or past due, and after
its last billed period closes, so no acknowledged usage goes unbilled except
the trial usage of tenants that never paid.

**Telemetry** goes through the `stage-telemetry` queue: its consumer posts
batches to `TELEMETRY_URL` and drops them on any failure, so a slow or
silent sink never holds up a billing step.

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
load balancer, the payment provider on :9401, the email service on :9402 and
the telemetry sink on :9403, and applies the D1 migration. Then the bots
start: a signup storm of 200 tenants (one every 150 ms on average), usage
posts every 3 s from each live tenant, and cards: 75% of the tenants add one
between 15% and 65% of the way through trial plus wait (a third of those
replace it once while billing runs), 8% try only after the deadline, the
rest never do.

The provider's default faults per new key: 15% of requests dropped before
anything happens, 8% processing errors, 7% declines, and 5% charged with
the answer lost. `--drop`, `--fail`, `--decline` and `--lost` change them;
`--outage AT:SECONDS` takes the provider down for a while.

Open http://127.0.0.1:9400 for the dashboard (or
http://127.0.0.1:9400/?stage for the 1400×1080 recording layout). Each tile
is a tenant, coloured by stage, with the node that last ran its workflow in
the corner, one pip per paid invoice, and red hatching while that node is
dead. A tile with a gold ring holds a charge the provider made while its
node was killed; it turns green when a live node retried the key and the
provider answered from its record. A blue ring marks the lookup case
below. The app is at http://127.0.0.1:8400.

```sh
curl -X POST 'http://127.0.0.1:9400/kill?node=b&midcharge=1'   # see below
curl -X POST 'http://127.0.0.1:9400/start?node=b'              # start it again
curl -X POST  http://127.0.0.1:9400/verify                     # stop the bots, finish, check
curl -X POST  http://127.0.0.1:9400/scenario                   # all of it, scripted
```

`/kill?node=b&midcharge=1` arms the provider: the next charge request that
node b sends (the provider finds the sending process from the connection's
source port) is executed and recorded, and its answer held; b is killed with
SIGKILL while it waits. Its workflow resumes on another node, which retries
the same key. The dashboard's stopwatch measures exactly that: from the
kill to the provider seeing the held key again from a live node. If the
node sends no charge within 60 s, the kill goes ahead and the event log
says it held nothing.

`/scenario` runs the storm; when a third of the tenants have signed up it
kills b mid-charge, and restarts it 12 s later. Then it arms the lookup
case: the provider's next charge is made, its answer lost, and the provider
goes down until the workflow, out of retries, has tried to look the key up
(plus 3 s), so only a lookup by key settles that invoice. When 90% have
signed up, plus 4 s, it kills c mid-charge with the late variant: the
provider holds c's charge request 25 s before executing it, longer than
the takeover plus the charge step's retries, so the new owner's retries
get 409 and its lookups 404 while the request is still pending, and the
workflow must keep posting the same key until the held request executes
and is replayed. It restarts c 12 s after the kill and verifies 10 s after
the last signup.

## What verify checks

`verify` stops the bots, waits until every in-flight bot request has a
definite answer (each is retried with the same id until it does), waits for
every billing workflow to finish, waits for the directory to catch up,
reads every tenant and both ledgers, and checks:

- every workflow is `complete`, with outcome `complete`, `suspended` or
  `past_due`, none errored or stuck;
- by invoice id, every paid invoice has exactly one charge in the
  provider's ledger, with the charge id and amount the tenant recorded; no
  invoice has two; an unpaid (past due) invoice has none; no charge belongs
  to an unknown invoice;
- every card the tenant accepted was billed; every refused card was refused
  after the deadline and its tenant is suspended, with no charges, like the
  tenants that never sent one;
- every tenant got exactly one welcome email in the email service's ledger,
  and it is the one the workflow's output names;
- revenue on the dashboard = the tenants' paid invoices = the provider's
  ledger = the directory;
- the usage events acknowledged to the bots equal the tenant's meter, period
  by period as the acknowledgements named them; every invoice bills exactly
  its period's events at the plan's price;
- every directory row equals its tenant's latest summary, and MRR equals the
  plan prices of the active tenants;
- every charge was made on a card the bot sent, the one on file when its
  attempt was pinned (judged from when the bot sent and saw acknowledged
  its replacement), and on the card the tenant pinned to that attempt;
- the lookup case's invoice was found by a lookup after the outage, is paid
  with that charge, and has one charge;
- every charge held at a kill was requested again under its key by another
  node, answered from the provider's record, and its invoice has one charge.

It also reports the provider's dropped requests, processing errors,
declines, lost answers, replays, lookups by key, outage refusals and
same-key requests refused while one was in progress.

## Local S3 in memory

The demo runs `cytra s3 --memory`. With three nodes on one laptop, each
follower flushes the drive cache on its commits (`F_FULLFSYNC`), and a
file-backed local S3 on the same disk then stalls for seconds at a time,
longer than a 3 s lease survives. The S3 process is never killed in the
demo (the nodes are), so keeping its objects in memory changes nothing the
demo checks.
