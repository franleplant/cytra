--------------------------- MODULE CellPersistence ---------------------------
(***************************************************************************)
(* cytra's per-cell persistence protocol.                                  *)
(*                                                                         *)
(* One cell, a few nodes, a linearizable bucket. The bucket holds the      *)
(* ownership record cells/<c>/own.json and the LTX objects of each epoch   *)
(* prefix cells/<c>/ltx/e<epoch>/. Each epoch is written by one node: its  *)
(* local log is wlog[e], a sequence of write ids <<e, txid>> (or ids it    *)
(* restored from older epochs). An epoch prefix holds an L0 run of txids   *)
(* [l0lo, l0hi] and the snapshots taken in it: snapshot s covers [1, s].   *)
(* Objects are only ever added by a write; removing one is a delete.       *)
(*                                                                         *)
(* What the model grants: a linearizable store, atomic listing of all      *)
(* epochs during a chain build, and nothing about clocks. Any node may     *)
(* take the cell over at any moment (a lease is only a liveness device;    *)
(* safety must not depend on it), and any node may crash at any step.      *)
(*                                                                         *)
(* Code map (crates/cytra-logic, crates/cytra/src/cell.rs):                *)
(*   Acquire        activate(): conditional create / CAS of own.json       *)
(*   Restore        restore over the epoch chain (EpochChain::build rule)  *)
(*                  and seed_continuation's marker at cut + 1              *)
(*   Upload         Replica::sync: unconditional PUT of the next txid      *)
(*   ProveOpen      the activation proof: marker uploaded, own re-read     *)
(*   Write          one event's committed transaction                      *)
(*   Prove          make_durable(): uploads done, then re-read own.json;   *)
(*                  a match acknowledges every uploaded write              *)
(*   CompactUpload/CompactCheck/CompactPrune                               *)
(*                  snapshot into the owner's epoch, re-read, prune L0     *)
(*   Hydrate        paged restore's background fill completed              *)
(*   GCList/GCCheck/GCDelete                                               *)
(*                  logic::epoch_gc::plan, own re-read, delete prefixes    *)
(*   Release        idle eviction: CAS own.json to no owner                *)
(*   Crash          process death: local state is lost                     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
  Nodes, None,
  MaxEpoch, MaxTxid, MaxCrashes,
  \* Deliberately broken variants. Each must produce a counterexample.
  BlindAcquire,     \* read own.json, then write it without a condition
  BreakReread,      \* acknowledge after the upload without re-reading own.json
  BreakLink,        \* chain: accept a lower epoch without clipping to the cut
  BreakNoMarker,    \* continuation without uploading a marker object
  BreakGCReread,    \* epoch GC deletes without re-reading own.json
  BreakGCOwnTop,    \* epoch GC plans when its own epoch is not the chain top
  BreakGCPinned,    \* epoch GC ignores a paged activation still reading
  BreakPruneReread, \* compaction prunes L0 without re-reading own.json
  BreakResume       \* resume an epoch that already restored, wrote or uploaded

Epochs == 1..MaxEpoch
NoObj == [l0lo |-> 0, l0hi |-> 0, snaps |-> {}]
Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b
Range(s) == {s[i] : i \in DOMAIN s}

VARIABLES
  own,      \* [owner: Nodes \cup {None}, epoch: 0..MaxEpoch]
  prefix,   \* [Epochs -> [l0lo, l0hi, snaps]]
  wlog,     \* [Epochs -> Seq(write id)]: the writer's local log per epoch
  acked,    \* acknowledged write ids
  st,       \* node phase
  ep,       \* the epoch a node acquired
  seen,     \* epoch read by a blind acquire (BlindAcquire only)
  upl,      \* last txid of ep[n] the node uploaded (uploads are in order)
  first,    \* first txid the node writes in its epoch (1 fresh, cut+1 continued)
  full,     \* the node holds the whole database locally
  pinned,   \* epochs a paged activation still reads objects from
  cpt,      \* compaction phase: [phase, snap]
  gc,       \* GC phase: [phase, del]
  writers,  \* [Epochs -> SUBSET Nodes]: who ever acquired each epoch
  crashes,
  faults    \* "unrestorable", "pin": events that must never happen

vars == <<own, prefix, wlog, acked, st, ep, seen, upl, first, full, pinned,
          cpt, gc, writers, crashes, faults>>

Phases == {"idle", "acquiring", "acquired", "opening", "active", "fenced"}

TypeOK ==
  /\ own \in [owner : Nodes \cup {None}, epoch : 0..MaxEpoch]
  /\ prefix \in [Epochs -> [l0lo : 0..MaxTxid + 1, l0hi : 0..MaxTxid + 1, snaps : SUBSET (1..MaxTxid)]]
  /\ st \in [Nodes -> Phases]
  /\ ep \in [Nodes -> 0..MaxEpoch]
  /\ faults \subseteq {"unrestorable", "pin"}

Mine(n) == own = [owner |-> n, epoch |-> ep[n]]

(***************************************************************************)
(* The epoch chain, as EpochChain::build walks it. Visit epochs from `top` *)
(* down. Below a span that starts at txid `above`, clip an epoch to txids  *)
(* < above; the link must then end exactly at above - 1, otherwise skip    *)
(* the epoch (a fenced owner's late object). Stop at a span opening at 1.  *)
(* Spans are listed newest first.                                          *)
(***************************************************************************)
Usable(e, above) ==
  LET p == prefix[e]
      c == IF above = 0 THEN MaxTxid + 1 ELSE above - 1
      fit == {s \in p.snaps : BreakLink \/ s <= c}
      snapOK == fit # {}
      snap == IF snapOK THEN CHOOSE s \in fit : \A t \in fit : t <= s ELSE 0
      l0hi == IF BreakLink THEN p.l0hi ELSE Min(p.l0hi, c)
      l0OK == p.l0lo # 0 /\ p.l0lo <= l0hi
      lo == IF snapOK THEN 1 ELSE IF l0OK THEN p.l0lo ELSE 0
      hi == Max(snap, IF l0OK THEN l0hi ELSE 0)
      gap == snapOK /\ l0OK /\ p.l0lo > snap + 1
  IN [ok |-> lo # 0, lo |-> lo, hi |-> hi, gap |-> gap, epoch |-> e]

RECURSIVE Walk(_, _, _)
Walk(e, above, acc) ==
  IF e = 0 THEN acc
  ELSE LET u == Usable(e, above)
           links == above = 0 \/ BreakLink \/ u.hi = above - 1
       IN IF ~u.ok \/ ~links THEN Walk(e - 1, above, acc)
          ELSE IF u.lo = 1 THEN Append(acc, u)
          ELSE Walk(e - 1, u.lo, Append(acc, u))

Chain(top) == Walk(top, 0, <<>>)

\* The chain restores: no span has an inner gap, it reaches txid 1, and every
\* txid up to the cut is inside the newest span that starts at or below it.
SpanFor(ch, i) == CHOOSE k \in 1..Len(ch) :
                    ch[k].lo <= i /\ \A j \in 1..(k - 1) : ch[j].lo > i
Restorable(ch) ==
  /\ Len(ch) > 0
  /\ ch[Len(ch)].lo = 1
  /\ \A k \in 1..Len(ch) : ~ch[k].gap
  /\ \A i \in 1..ch[1].hi : ch[SpanFor(ch, i)].hi >= i
Assemble(ch) == [i \in 1..ch[1].hi |-> wlog[ch[SpanFor(ch, i)].epoch][i]]

HasData(e) == prefix[e].l0lo # 0 \/ prefix[e].snaps # {}

-----------------------------------------------------------------------------
Init ==
  /\ own = [owner |-> None, epoch |-> 0]
  /\ prefix = [e \in Epochs |-> NoObj]
  /\ wlog = [e \in Epochs |-> <<>>]
  /\ acked = {}
  /\ st = [n \in Nodes |-> "idle"]
  /\ ep = [n \in Nodes |-> 0]
  /\ seen = [n \in Nodes |-> 0]
  /\ upl = [n \in Nodes |-> 0]
  /\ first = [n \in Nodes |-> 0]
  /\ full = [n \in Nodes |-> FALSE]
  /\ pinned = [n \in Nodes |-> {}]
  /\ cpt = [n \in Nodes |-> [phase |-> "idle", snap |-> 0]]
  /\ gc = [n \in Nodes |-> [phase |-> "idle", del |-> {}]]
  /\ writers = [e \in Epochs |-> {}]
  /\ crashes = 0
  /\ faults = {}

\* activate(): every activation advances the epoch with a conditional write.
Acquire(n) ==
  /\ st[n] = "idle" /\ ~BlindAcquire
  /\ own.epoch < MaxEpoch
  /\ own' = [owner |-> n, epoch |-> own.epoch + 1]
  /\ ep' = [ep EXCEPT ![n] = own.epoch + 1]
  /\ st' = [st EXCEPT ![n] = "acquired"]
  /\ writers' = [writers EXCEPT ![own.epoch + 1] = @ \cup {n}]
  /\ UNCHANGED <<prefix, wlog, acked, seen, upl, first, full, pinned, cpt, gc, crashes, faults>>

\* The broken acquire: a read, then an unconditional write.
AcquireRead(n) ==
  /\ st[n] = "idle" /\ BlindAcquire
  /\ own.epoch < MaxEpoch
  /\ seen' = [seen EXCEPT ![n] = own.epoch]
  /\ st' = [st EXCEPT ![n] = "acquiring"]
  /\ UNCHANGED <<own, prefix, wlog, acked, ep, upl, first, full, pinned, cpt, gc, writers, crashes, faults>>
AcquireWrite(n) ==
  /\ st[n] = "acquiring"
  /\ own' = [owner |-> n, epoch |-> seen[n] + 1]
  /\ ep' = [ep EXCEPT ![n] = seen[n] + 1]
  /\ st' = [st EXCEPT ![n] = "acquired"]
  /\ writers' = [writers EXCEPT ![seen[n] + 1] = @ \cup {n}]
  /\ UNCHANGED <<prefix, wlog, acked, seen, upl, first, full, pinned, cpt, gc, crashes, faults>>

\* Restore along the chain of epochs below ours, then continue it: the first
\* object of our epoch is a marker at cut + 1. A fresh cell opens at txid 1.
\* The restore is full or paged (the paged one keeps reading the chain).
Restore(n) ==
  /\ st[n] = "acquired"
  /\ LET e == ep[n]
         ch == Chain(e - 1)
     IN IF ch = <<>>
        THEN IF \E d \in 1..(e - 1) : HasData(d)
             THEN /\ faults' = faults \cup {"unrestorable"}
                  /\ st' = [st EXCEPT ![n] = "fenced"]
                  /\ UNCHANGED <<wlog, upl, first, full, pinned>>
             ELSE /\ wlog' = [wlog EXCEPT ![e] = <<<<e, 1>>>>]
                  /\ upl' = [upl EXCEPT ![n] = 0]
                  /\ first' = [first EXCEPT ![n] = 1]
                  /\ full' = [full EXCEPT ![n] = TRUE]
                  /\ pinned' = [pinned EXCEPT ![n] = {}]
                  /\ st' = [st EXCEPT ![n] = "opening"]
                  /\ UNCHANGED faults
        ELSE IF ~Restorable(ch)
             THEN /\ faults' = faults \cup {"unrestorable"}
                  /\ st' = [st EXCEPT ![n] = "fenced"]
                  /\ UNCHANGED <<wlog, upl, first, full, pinned>>
             ELSE LET log == Assemble(ch)
                      cut == Len(log)
                  IN /\ cut < MaxTxid
                     /\ wlog' = [wlog EXCEPT ![e] =
                                   IF BreakNoMarker THEN log ELSE Append(log, <<e, cut + 1>>)]
                     /\ upl' = [upl EXCEPT ![n] = cut]
                     /\ first' = [first EXCEPT ![n] = cut + 1]
                     /\ \E paged \in BOOLEAN :
                          /\ full' = [full EXCEPT ![n] = ~paged]
                          /\ pinned' = [pinned EXCEPT ![n] =
                                          IF paged THEN {ch[k].epoch : k \in 1..Len(ch)} ELSE {}]
                     /\ st' = [st EXCEPT ![n] = "opening"]
                     /\ UNCHANGED faults
  /\ UNCHANGED <<own, prefix, acked, ep, seen, cpt, gc, writers, crashes>>

\* Replica::sync: the next txid, unconditionally, into our epoch prefix.
Upload(n) ==
  /\ st[n] \in {"opening", "active"}
  /\ upl[n] < Len(wlog[ep[n]])
  /\ LET e == ep[n]
         i == upl[n] + 1
         p == prefix[e]
     IN prefix' = [prefix EXCEPT ![e] =
                     IF p.l0lo = 0 THEN [p EXCEPT !.l0lo = i, !.l0hi = i]
                     ELSE [p EXCEPT !.l0hi = i]]
  /\ upl' = [upl EXCEPT ![n] = @ + 1]
  /\ UNCHANGED <<own, wlog, acked, st, ep, seen, first, full, pinned, cpt, gc, writers, crashes, faults>>

\* The activation proof: the epoch's first object is uploaded and own.json
\* still names us. Until then the cell serves nothing.
ProveOpen(n) ==
  /\ st[n] = "opening"
  /\ BreakNoMarker \/ upl[n] >= first[n]
  /\ st' = [st EXCEPT ![n] = IF Mine(n) THEN "active" ELSE "fenced"]
  /\ UNCHANGED <<own, prefix, wlog, acked, ep, seen, upl, first, full, pinned, cpt, gc, writers, crashes, faults>>

Write(n) ==
  /\ st[n] = "active"
  /\ Len(wlog[ep[n]]) < MaxTxid
  /\ wlog' = [wlog EXCEPT ![ep[n]] = Append(@, <<ep[n], Len(@) + 1>>)]
  /\ UNCHANGED <<own, prefix, acked, st, ep, seen, upl, first, full, pinned, cpt, gc, writers, crashes, faults>>

\* make_durable(): after the uploads, re-read own.json. A match proves every
\* uploaded txid of our epoch, and their responses may leave the gate.
Prove(n) ==
  /\ st[n] = "active"
  /\ upl[n] >= first[n]
  /\ IF Mine(n) \/ BreakReread
     THEN /\ acked' = acked \cup {wlog[ep[n]][i] : i \in first[n]..upl[n]}
          /\ UNCHANGED st
     ELSE /\ st' = [st EXCEPT ![n] = "fenced"]
          /\ UNCHANGED acked
  /\ UNCHANGED <<own, prefix, wlog, ep, seen, upl, first, full, pinned, cpt, gc, writers, crashes, faults>>

\* Compaction: a snapshot [1, upl] into our epoch (a new object; the older
\* snapshots stay), a re-read, then the L0 objects and older snapshots it
\* covers are deleted.
CompactUpload(n) ==
  /\ st[n] = "active" /\ full[n] /\ cpt[n].phase = "idle"
  /\ upl[n] >= first[n]
  /\ prefix' = [prefix EXCEPT ![ep[n]].snaps = @ \cup {upl[n]}]
  /\ cpt' = [cpt EXCEPT ![n] = [phase |-> "snapped", snap |-> upl[n]]]
  /\ UNCHANGED <<own, wlog, acked, st, ep, seen, upl, first, full, pinned, gc, writers, crashes, faults>>
CompactCheck(n) ==
  /\ st[n] = "active" /\ cpt[n].phase = "snapped"
  /\ IF Mine(n) \/ BreakPruneReread
     THEN cpt' = [cpt EXCEPT ![n].phase = "prune"]
     ELSE cpt' = [cpt EXCEPT ![n].phase = "idle"]
  /\ UNCHANGED <<own, prefix, wlog, acked, st, ep, seen, upl, first, full, pinned, gc, writers, crashes, faults>>
CompactPrune(n) ==
  /\ st[n] \in {"active", "fenced"} /\ cpt[n].phase = "prune"
  /\ LET p == prefix[ep[n]]
         s == cpt[n].snap
         q == [p EXCEPT !.snaps = {t \in p.snaps : t >= s}]
     IN prefix' = [prefix EXCEPT ![ep[n]] =
                     IF p.l0hi <= s THEN [q EXCEPT !.l0lo = 0, !.l0hi = 0]
                     ELSE [q EXCEPT !.l0lo = Max(p.l0lo, s + 1)]]
  /\ cpt' = [cpt EXCEPT ![n].phase = "idle"]
  /\ UNCHANGED <<own, wlog, acked, st, ep, seen, upl, first, full, pinned, gc, writers, crashes, faults>>

\* A paged activation's background fill completes: it reads nothing more
\* from the chain, and the database is whole locally.
Hydrate(n) ==
  /\ st[n] = "active" /\ pinned[n] # {}
  /\ pinned' = [pinned EXCEPT ![n] = {}]
  /\ full' = [full EXCEPT ![n] = TRUE]
  /\ UNCHANGED <<own, prefix, wlog, acked, st, ep, seen, upl, first, cpt, gc, writers, crashes, faults>>

\* Epoch GC (logic::epoch_gc::plan): only when our own epoch tops the chain,
\* only epochs below the base, never while our paged reads are pinned. Then
\* re-read own.json, then delete.
GCList(n) ==
  /\ st[n] = "active" /\ gc[n].phase = "idle"
  /\ BreakGCPinned \/ pinned[n] = {}
  /\ LET ch == Chain(ep[n])
     IN /\ Len(ch) > 0
        /\ BreakGCOwnTop \/ ch[1].epoch = ep[n]
        /\ LET base == ch[Len(ch)].epoch
               eligible == {d \in Epochs : d < base /\ HasData(d)}
           \* The code keeps some eligible epochs (a grace period, the epoch
           \* right below its own); it deletes any non-empty subset.
           IN \E del \in SUBSET eligible :
                /\ del # {}
                /\ gc' = [gc EXCEPT ![n] = [phase |-> "listed", del |-> del]]
  /\ UNCHANGED <<own, prefix, wlog, acked, st, ep, seen, upl, first, full, pinned, cpt, writers, crashes, faults>>
GCCheck(n) ==
  /\ st[n] = "active" /\ gc[n].phase = "listed"
  /\ gc' = [gc EXCEPT ![n].phase = IF Mine(n) \/ BreakGCReread THEN "go" ELSE "idle"]
  /\ UNCHANGED <<own, prefix, wlog, acked, st, ep, seen, upl, first, full, pinned, cpt, writers, crashes, faults>>
GCDelete(n) ==
  /\ st[n] \in {"active", "fenced"} /\ gc[n].phase = "go"
  /\ \E d \in gc[n].del :
       /\ prefix' = [prefix EXCEPT ![d] = NoObj]
       \* A deposed node's failing page read only fails requests it could not
       \* serve anyway; the current owner must never lose an object it reads.
       /\ faults' = IF \E m \in Nodes : st[m] \in {"opening", "active"} /\ Mine(m) /\ d \in pinned[m]
                    THEN faults \cup {"pin"} ELSE faults
       /\ gc' = [gc EXCEPT ![n] = IF gc[n].del = {d} THEN [phase |-> "idle", del |-> {}]
                                  ELSE [phase |-> "go", del |-> gc[n].del \ {d}]]
  /\ UNCHANGED <<own, wlog, acked, st, ep, seen, upl, first, full, pinned, cpt, writers, crashes>>

\* Idle eviction: everything uploaded and proven, then release by CAS.
Release(n) ==
  /\ st[n] = "active"
  /\ upl[n] = Len(wlog[ep[n]])
  /\ own' = IF Mine(n) THEN [own EXCEPT !.owner = None] ELSE own
  /\ st' = [st EXCEPT ![n] = "idle"]
  /\ pinned' = [pinned EXCEPT ![n] = {}]
  /\ cpt' = [cpt EXCEPT ![n] = [phase |-> "idle", snap |-> 0]]
  /\ gc' = [gc EXCEPT ![n] = [phase |-> "idle", del |-> {}]]
  /\ UNCHANGED <<prefix, wlog, acked, ep, seen, upl, first, full, writers, crashes, faults>>

\* A fenced node stops its cell; it may come back as a new activation.
Stop(n) ==
  /\ st[n] = "fenced"
  /\ cpt[n].phase # "prune" /\ gc[n].phase # "go"
  /\ st' = [st EXCEPT ![n] = "idle"]
  /\ pinned' = [pinned EXCEPT ![n] = {}]
  /\ cpt' = [cpt EXCEPT ![n] = [phase |-> "idle", snap |-> 0]]
  /\ gc' = [gc EXCEPT ![n] = [phase |-> "idle", del |-> {}]]
  /\ UNCHANGED <<own, prefix, wlog, acked, ep, seen, upl, first, full, writers, crashes, faults>>

Crash(n) ==
  /\ st[n] # "idle" /\ crashes < MaxCrashes
  /\ st' = [st EXCEPT ![n] = "idle"]
  /\ pinned' = [pinned EXCEPT ![n] = {}]
  /\ cpt' = [cpt EXCEPT ![n] = [phase |-> "idle", snap |-> 0]]
  /\ gc' = [gc EXCEPT ![n] = [phase |-> "idle", del |-> {}]]
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<own, prefix, wlog, acked, ep, seen, upl, first, full, writers, faults>>

\* An abandoned activation is continued by a later one (FleetDurability's
\* Resume: its recovery could not finish). This spec does not model owed
\* recoveries, so the guard is what they imply: the record is still ours at
\* our epoch, and nothing was restored, written or uploaded in that epoch
\* (the implementation restores only after settling).
Resume(n) ==
  /\ st[n] = "idle" /\ Mine(n)
  /\ BreakResume \/ (prefix[ep[n]] = NoObj /\ wlog[ep[n]] = <<>>)
  /\ st' = [st EXCEPT ![n] = "acquired"]
  /\ UNCHANGED <<own, prefix, wlog, acked, ep, seen, upl, first, full, pinned, cpt, gc, writers, crashes, faults>>

Next ==
  \E n \in Nodes :
    \/ Acquire(n) \/ AcquireRead(n) \/ AcquireWrite(n)
    \/ Restore(n) \/ Upload(n) \/ ProveOpen(n) \/ Write(n) \/ Prove(n)
    \/ CompactUpload(n) \/ CompactCheck(n) \/ CompactPrune(n) \/ Hydrate(n)
    \/ GCList(n) \/ GCCheck(n) \/ GCDelete(n)
    \/ Release(n) \/ Stop(n) \/ Crash(n) \/ Resume(n)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* The promises. *)

\* One writer per epoch: no two nodes ever acquire the same epoch.
OneWriterPerEpoch == \A e \in Epochs : Cardinality(writers[e]) <= 1

\* No lost acknowledged write: the current owner, once it has restored, holds
\* every write that was ever acknowledged.
NoLostAck ==
  \A n \in Nodes :
    (st[n] \in {"opening", "active"} /\ Mine(n)) => acked \subseteq Range(wlog[ep[n]])

\* A cell with data can always be restored, and a paged activation never
\* loses an object it still reads.
NoFault == faults = {}

Perms == Permutations(Nodes)

Safety == OneWriterPerEpoch /\ NoLostAck /\ NoFault
=============================================================================
