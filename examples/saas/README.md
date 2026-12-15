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

## What the outside world guarantees, and what the app does

The mock provider and email service (`tools/mocks.mjs`) follow the contract
of real payment APIs:

- A request that reaches the service is executed once per
  `Idempotency-Key`, and its result is recorded under the key, whatever it
  was: a charge, a decline (402) or a processing error (500). The same key
  with the same body gets the recorded result back, without a second
  execution; with a different body it is refused (409).
- A request that never reaches it (the connection fails first) leaves no
  record; repeating the key executes it.
- `GET /v1/charges?key=K` returns K's record, or 404.
- The provider guarantees one execution per key. It does not guarantee one
  charge per invoice: a new key for an invoice can charge it again.

The app keeps every invoice to at most one charge on top of that:

- A step that gets no answer (a dropped connection, a lost answer, a node
  killed mid-request) is retried with the same key, so the provider either
  executes it once or returns what it already did.
- An answer that refuses the request is final for its key. The next attempt
  waits (dunning: 3 s, 4.5 s, 6 s) and uses a new key,
  `inv-<tenant>-<cycle>-a<n>`. A new key is used only after a definite
  refusal of the previous one.
- When a step runs out of retries without any answer (an outage longer than
  its 11 s of retries), the workflow looks the key up before moving on: a
  charge whose answers were all lost is found and recorded as paid. It keeps
  looking until the provider answers.
- The amount is fixed by the `meter` step before the attempts (its result is
  stored); the card charged is the tenant's current card, read inside the
  charge step.
- The welcome email follows the same rules with `welcome-<tenant>-a<n>`, so
  each tenant gets at most one email, and exactly one unless every attempt
  is refused.

**Cards.** The tenant, not the workflow's event, decides whether a card is
in time. When the trial ends, a step stores the card deadline on the tenant
(the first one stays) and the workflow waits for `card_added` until that
deadline; the event only wakes it early. Then `settle_trial` asks the
tenant. `add_card` and `settle_trial` run one at a time in the tenant, so a
card it accepted (200) is always billed, and once the deadline passed with
no card on file, or the trial settled without one, it refuses (410) and the
tenant stays suspended.

**Usage** is refused (402) once a tenant is suspended or past due, and after
its last billed period closes, so no acknowledged usage goes unbilled except
the trial usage of tenants that never paid.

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
between 15% and 65% of the way through trial plus wait, 8% try only after
the deadline, the rest never do.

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
provider answered from its record. The app is at http://127.0.0.1:8400.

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
kill to the provider seeing the held key again from a live node.

`/scenario` runs the storm, kills b mid-charge when a third of the tenants
have signed up, restarts it 12 s later, kills c mid-charge near the end of
the storm, restarts it, and verifies.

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
- every charge held at a kill was requested again under its key by another
  node, answered from the provider's record, and its invoice has one charge.

It also reports the provider's dropped requests, processing errors,
declines, lost answers, replays, lookups by key and outage refusals.

## Local S3 in memory

The demo runs `cytra s3 --memory`. With three nodes on one laptop, each
follower flushes the drive cache on its commits (`F_FULLFSYNC`), and a
file-backed local S3 on the same disk then stalls for seconds at a time,
longer than a 3 s lease survives. The S3 process is never killed in the
demo (the nodes are), so keeping its objects in memory changes nothing the
demo checks.
