# How cytra is verified

cytra makes the promises celld makes:

- **An acknowledged write is durable.** A cell answers only after its write
  is proven: in the bucket with own.json re-read (the bucket proof), or on
  disk at every follower named in own.json (the fleet proof).
- **A cell has one writer at a time.** Every acquire advances the epoch by
  a conditional write (an activation that finds its own unsettled record,
  left by an earlier attempt whose recovery could not finish, resumes it
  instead: nothing was written in that epoch); a stale owner can only write
  into a superseded epoch prefix.
- **A cell with data can always be restored**, and a paged owner never
  loses an object it still reads.

The coordination protocol is checked in four ways that build on each other:
a TLA+ model of the design, a deterministic simulation of the code, trace
conformance that ties the code to the model, and fuzzing. End-to-end tests
on real nodes cover the rest. `just verify` runs all of them.

## 1. TLA+ specifications (specs/)

| spec | what it models |
| --- | --- |
| `CellPersistence.tla` | own.json and fencing epochs, LTX uploads into epoch prefixes, restore along the epoch chain with continuation markers, the bucket proof, paged activations, in-epoch snapshots with L0 pruning, epoch GC, release, crashes |
| `FleetDurability.tla` | follower ensembles named in own.json, write-all fleet acknowledgement, persisted seal marks, recovery that seals before it reads, the recovery gate (owed epochs stay in own.json until uploaded), follower reconfiguration, followers that lose their disk and come back under the same name |

Both grant a linearizable store and allow a takeover at any moment, so
safety rests on conditional writes and re-reads, never on leases or clocks.

`specs/check.sh` (`just specs`) runs every configuration with
[everystate](https://github.com/mattzcarey/everystate), a TLA+ model checker
(TLC-compatible, built by the Nix flake), and compares the result with a
pinned verdict:

| configuration | mode | verdict |
| --- | --- | --- |
| CellPersistence, 2 nodes, 3 epochs, 3 txids, 1 crash | exhaustive | pass (13.7M distinct states) |
| CellPersistence, 4 txids | exhaustive, once | pass (424M distinct states, before the GC-subset refinement) |
| FleetDurability, 3 nodes, 3 epochs, 3 txids, 1 crash | exhaustive | pass (6.0M distinct states) |
| FleetDurability with a lost disk, 3 nodes, 3 epochs, 2 txids, 1 crash | exhaustive | pass |
| larger bounds (two crashes, two followers, two lost disks) | seeded simulation | pass |
| `BlindAcquire` (read, then unconditional write of own.json) | simulation | `OneWriterPerEpoch` violated |
| `BreakReread` (acknowledge without re-reading own.json) | simulation | `NoLostAck` violated |
| `BreakLink` (accept a chain link without clipping to the cut) | simulation, 4 epochs | `NoFault` violated |
| `BreakGCReread`, `BreakGCPinned`, `BreakPruneReread` | simulation | `NoFault` violated |
| `BreakResume` (resume an epoch that already restored, wrote or uploaded) | simulation | `NoLostAck` violated |
| `BreakAckOne`, `BreakNoSeal`, `BreakRecGate`, `BreakReconfTier`, `BreakSealCheck`, `BreakDiskId` | simulation | `NoLostAck` violated |
| `BreakNoMarker` with `BreakGCOwnTop` | simulation | pass (see below) |

Each broken variant must keep producing its counterexample: a checker that
never fails proves nothing.

What the model found while it was written:

- Compaction must not delete older snapshots or L0 objects before
  re-reading own.json. A deposed owner's late snapshot otherwise replaces
  the base its successor's chain links to, and the cell becomes
  unrestorable.
- With atomic listings, the own.json re-read alone keeps epoch GC safe:
  removing both the continuation marker and the own-top guard still passes.
  celld found both necessary in a model with non-atomic listings, which
  this one does not have; the code keeps both.

## 2. Deterministic simulation (crates/cytra-sim)

The protocol lives in `crates/cytra-logic` as pure decisions plus one
orchestration written over the `Env` trait. The node implements `Env` with
the bucket and celld-ltx; the simulator implements it with:

- a linearizable simulated bucket and followers with persisted fragments
  and seal marks;
- a seeded scheduler that interleaves the nodes at every request;
- latency, requests that fail before reaching the store, responses lost
  after the store applied them, crashes at any scheduling point, pauses
  long enough for a lease to lapse, restarts, and restarts with an empty
  follower disk.

Ghost state checks the promises after every step. A run is a function of
its seed. `cargo test` runs thousands of seeds per configuration
(persistence, paged persistence, one and two followers, with and without
lost disks); `just dst 100000`
soaks. Each deliberately broken variant (`Mutations` in cytra-logic) must be
caught:

| mutation | caught by |
| --- | --- |
| skip the own.json re-read before acknowledging | `NoLostAck` |
| skip the re-read before epoch GC | `PinnedReadable` (a paged successor loses an object) |
| fleet ack when one follower holds the frame | `NoLostAck` |
| recovery reads a follower without sealing it | `NoLostAck` |
| a takeover drops owed recoveries | `NoLostAck` |
| own.json names followers without their disks | `NoLostAck` |

The compaction mutation (no proof before the snapshot, no re-read before
pruning) is not caught, and cannot be: the implementation proves every
write before it takes any other step, so a deposed node's snapshot never
passes its successor's cut. The guard is redundant in the code; the spec
checks it on its own (`BreakPruneReread`).

## 3. Trace conformance

Every protocol step is reported in the vocabulary of the specs
(`cytra_logic::trace`). `everystate conform` then checks that a recorded
run is a behaviour of the spec, and that the spec's invariants hold on
every state the run reached.

- `scripts/conform-sim.sh` (`just conform`) checks simulator traces: with
  the simulator's full knowledge of the bucket, every step's `own`,
  `prefix` (or `bucket`) and `acked` are logged.
- `tests/protocol.rs::fleet_traces_conform_to_the_specs` runs a two-node
  fleet in trace mode (`NodeConfig::trace_dir`), with an upload outage at an
  owner, fleet-acknowledged writes, a crash and a takeover, and checks every
  cell's trace against both specs. In trace mode the nodes serialize their
  protocol requests on one lock, so the file order is the bucket's order.

Conformance found four disagreements between the code and the fleet spec:

- recovery is two requests (a follower may crash between the seal and the
  upload): the spec was refined into `Seal` and `RecoverUpload`;
- followers may be added to an epoch that settled with none: the spec now
  allows it;
- after a reconfiguration, a follower holding an old fragment of the same
  epoch made the owner resend frames the bucket already held: the code was
  fixed to restart the fragment at the new base, as the spec does;
- a frame whose upload landed but whose answer was lost is sent again; the
  re-send changes nothing, and is recorded as a stutter step (checked with
  `-stutter`).

## 4. Fuzzing (fuzz/)

| target | property |
| --- | --- |
| `local_s3_model` | create, conditional update with current or stale etags, put, get, ranged get, delete and list through the real S3 client give exactly the answers of an in-memory model |
| `follower_cell` | nothing is accepted at or below a seal; a sealed fragment never changes; fragments stay contiguous |
| `protocol_sim` | coverage-guided simulation schedules (seed, fleet shape, fault rates) keep every invariant |
| `ltx_decode` | celld-ltx's decoders fail cleanly on arbitrary bytes |

`just fuzz <target> <secs>`; `just fuzz-smoke` runs each for a minute.

## 5. End to end

`cargo test --workspace` also runs real wasm components on in-process
fleets: single ownership under concurrent writes, failover after a crash,
a fenced owner never acknowledging, idle eviction and restore, fleet
durability through an owner's upload outage and its crash, a follower that
returns with an empty disk, epoch GC bounding
the bucket, paged restore serving before hydration, re-entrant calls on
one node and across nodes, placement, shedding and rebalancing, plus the
platform surface (KV, R2, D1, queues, workflows, WebSockets, streams,
static assets, cron, alarms).

## What is not covered

- A full bucket outage: the fleet proof keeps acknowledging while one
  node's uploads fail (peer calls use cached addresses), but no node can
  renew its lease without the bucket, so after the lease TTL every node
  fences itself, as in celld.
- Follower disks are assumed to keep what they fsynced, or to be lost whole.
  A follower store has a random identity (`follower/disk.id` in the data
  directory) that own.json records with the follower's name (`disks`), so a
  node that comes back with an empty disk does not answer for the lost one.
  Recovery needs one original disk per owed epoch. When none is left, the
  frames the bucket lacks are gone, and the cell refuses to activate rather
  than serve without them. It stays down until a follower returns with its
  disk, or an operator accepts the loss by removing the epoch from `recs` in
  the cell's own.json. Not detected: a disk restored from an older copy or
  cloned to another machine (the identity comes with it), and followers
  named by a version that did not record disks.
- Reads by a deposed owner are bounded by its lease (plus a 1 s guard
  band at takeover), not by the protocol. The node enforces the bound with
  a timer that fences it at its lease expiry and by refusing a renewal that
  lands after it; `crates/cytra/tests/hardening.rs` tests both. The specs
  and the simulator do not model reads, clocks or in-flight renewals (a
  renewal is instant in the simulator), so this bound is outside what they
  check.

- The models grant a linearizable store and atomic listings. Real S3 is
  strongly consistent for objects and listings, but a chain build is
  several listings in a row.
- Conformance covers recorded runs, not every run.
- The simulator does not run SQLite, celld-ltx or wasm: it abstracts frames
  as write ids. The node runs the same protocol code over the real ones;
  the end-to-end tests and host traces are what check that layer.
- No long-running fleet lab with real S3 latency, kernel faults or memory
  pressure (celld has one).
