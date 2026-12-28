--------------------------- MODULE FleetDurability ---------------------------
(***************************************************************************)
(* cytra's fleet durability: a write may be acknowledged when every        *)
(* follower named in the ownership record holds it on disk (the fleet     *)
(* proof), instead of after a bucket round trip (the bucket proof). Both   *)
(* race; either acknowledges.                                              *)
(*                                                                         *)
(* own.json gains `fol` (the epoch's followers) and `rec` (a recovery the  *)
(* current owner still owes: an older epoch whose followers may hold       *)
(* acknowledged frames the bucket lacks).                                  *)
(*                                                                         *)
(* The rules, each load-bearing (BreakX variants remove one):              *)
(*  - write-all: a fleet ack needs every follower of the record;           *)
(*  - a follower refuses frames of an epoch at or below its seal mark,     *)
(*    persisted on disk;                                                   *)
(*  - recovery seals a follower before reading it, and reads one sealed    *)
(*    follower per owed epoch;                                             *)
(*  - a takeover keeps owed recoveries in the record until they are        *)
(*    uploaded (the recovery gate), so a takeover that crashes midway      *)
(*    cannot drop them;                                                    *)
(*  - changing followers first proves every local frame in the bucket;     *)
(*  - own.json names each follower together with the identity of its       *)
(*    disk, and only that disk may accept its frames or answer a seal.     *)
(*    A node that lost its disk comes back under its name without the      *)
(*    frames it acknowledged and without its seal marks; its empty answer  *)
(*    would otherwise pass for "nothing is owed".                          *)
(*                                                                         *)
(* Bucket contents are simplified to a durable prefix of each epoch's log  *)
(* (the epoch chain itself is checked in CellPersistence.tla).             *)
(*                                                                         *)
(* Code map (crates/cytra-logic/src/fleet.rs, crates/cytra/src/fleet.rs):  *)
(*   Acquire      activate(): CAS own.json, carry owed recoveries          *)
(*   Seal         recovery: a follower persists the seal, sends fragment *)
(*   RecoverUpload upload the fragment read                              *)
(*   Settle       CAS own.json: clear `rec`, name this epoch's followers   *)
(*   Restore      restore from the bucket after every owed recovery        *)
(*   StreamFrame  a follower accepts the next frame (fsync), confirms      *)
(*   FleetAck     write-all acknowledgement                                *)
(*   Upload/Prove the bucket proof                                         *)
(*   Reconfigure  replace followers after the bucket holds every frame     *)
(*   LoseDisk     a node's disk is replaced by an empty one while it is    *)
(*                down (the follower store creates a new identity)         *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Nodes, None, MaxEpoch, MaxTxid, MaxCrashes, MaxFollowers,
  BreakAckOne,       \* fleet ack when any one follower holds the frame
  BreakNoSeal,       \* recovery reads a follower without sealing it
  BreakRecGate,      \* a takeover replaces owed recoveries with its own followers
  BreakReconfTier,   \* reconfigure without first proving frames in the bucket
  BreakSealCheck,    \* a follower accepts frames regardless of its seal mark
  MaxDiskLosses,
  BreakDiskId        \* a follower answers whatever disk own.json named

Epochs == 1..MaxEpoch
Range(s) == {s[i] : i \in DOMAIN s}
Max(a, b) == IF a > b THEN a ELSE b
NoRec == [epoch |-> 0, fol |-> {}]

VARIABLES
  own,      \* [owner, epoch, fol, recs]: recs is a set of owed [epoch, fol]
  bucket,   \* [Epochs -> Nat]: durable prefix length of wlog[e]
  wlog,     \* [Epochs -> Seq]: each epoch's log (write ids <<e, txid>>)
  flog,     \* [Nodes -> [Epochs -> Nat]]: last frame a follower holds (0: none)
  sealed,   \* [Nodes -> 0..MaxEpoch]: persisted seal mark
  flb,      \* [Nodes -> [Epochs -> Nat]]: base of a follower's fragment
  got,      \* [Nodes -> set of [epoch, base, end]]: fragments a recovering
            \* node has read from sealed followers, not yet uploaded
  acked,
  st, ep, upl, first, fbase,
  folOf,    \* the followers a node named for its epoch (its belief)
  conf, owed, up, crashes, writers,
  losses,   \* how many disks were lost
  gone      \* [Epochs -> SUBSET Nodes]: nodes whose disk is not the one that
            \* own.json named for the epoch (different identities, abstracted)

disks == <<losses, gone>>
vars == <<own, bucket, wlog, flog, flb, got, sealed, acked, st, ep, upl, first,
          fbase, folOf, conf, owed, up, crashes, writers, losses, gone>>

Mine(n) == own.owner = n /\ own.epoch = ep[n]
Others(n) == Nodes \ {n}
FolChoices(n) == {s \in SUBSET Others(n) : Cardinality(s) <= MaxFollowers}

\* Which of the followers named now no longer have the disk they are named
\* with: none, or, once disks get lost, any of them (the lease that told the
\* owner about the disk may be out of date).
Gone(fol) == IF losses = 0 THEN {{}} ELSE SUBSET fol
SameDisk(f, e) == BreakDiskId \/ f \notin gone[e]

Init ==
  /\ own = [owner |-> None, epoch |-> 0, fol |-> {}, recs |-> {}]
  /\ bucket = [e \in Epochs |-> 0]
  /\ wlog = [e \in Epochs |-> <<>>]
  /\ flog = [f \in Nodes |-> [e \in Epochs |-> 0]]
  /\ sealed = [f \in Nodes |-> 0]
  /\ flb = [f \in Nodes |-> [e \in Epochs |-> 0]]
  /\ got = [n \in Nodes |-> {}]
  /\ folOf = [n \in Nodes |-> {}]
  /\ acked = {}
  /\ st = [n \in Nodes |-> "idle"]
  /\ ep = [n \in Nodes |-> 0]
  /\ upl = [n \in Nodes |-> 0]
  /\ first = [n \in Nodes |-> 0]
  /\ fbase = [n \in Nodes |-> 0]
  /\ conf = [n \in Nodes |-> [f \in Nodes |-> 0]]
  /\ owed = [n \in Nodes |-> {}]
  /\ up = [n \in Nodes |-> TRUE]
  /\ crashes = 0
  /\ losses = 0
  /\ gone = [e \in Epochs |-> {}]
  /\ writers = [e \in Epochs |-> {}]

\* activate(): the epoch advances; recoveries the previous owner still owed,
\* plus the previous epoch if it had followers, become owed by us.
Acquire(n) ==
  /\ st[n] = "idle" /\ up[n]
  /\ own.epoch < MaxEpoch
  /\ LET prev == IF own.fol = {} THEN {} ELSE {[epoch |-> own.epoch, fol |-> own.fol]}
         recs == IF BreakRecGate THEN prev ELSE own.recs \cup prev
     IN /\ own' = [owner |-> n, epoch |-> own.epoch + 1, fol |-> {}, recs |-> recs]
        /\ owed' = [owed EXCEPT ![n] = recs]
  /\ ep' = [ep EXCEPT ![n] = own.epoch + 1]
  /\ st' = [st EXCEPT ![n] = "recovering"]
  /\ conf' = [conf EXCEPT ![n] = [f \in Nodes |-> 0]]
  /\ writers' = [writers EXCEPT ![own.epoch + 1] = @ \cup {n}]
  /\ got' = [got EXCEPT ![n] = {}]
  /\ UNCHANGED <<bucket, wlog, flog, sealed, acked, upl, first, fbase, up, crashes, flb, folOf, disks>>

\* Recovery of one owed epoch, in two requests. Seal: one of the epoch's
\* followers persists the seal and answers with its fragment (it must be up
\* to answer). With BreakNoSeal the read is not a seal.
Seal(n, f) ==
  /\ st[n] = "recovering" /\ up[n] /\ up[f]
  /\ \E r \in owed[n] :
       /\ f \in r.fol
       /\ SameDisk(f, r.epoch)
       \* Every follower that answers may be sealed and read.
       /\ sealed' = IF BreakNoSeal THEN sealed ELSE [sealed EXCEPT ![f] = Max(@, r.epoch)]
       /\ got' = [got EXCEPT ![n] = @ \cup {[epoch |-> r.epoch, base |-> flb[f][r.epoch], end |-> flog[f][r.epoch]]}]
  /\ UNCHANGED <<own, bucket, wlog, flog, flb, acked, st, ep, upl, first, fbase, conf, owed, up, crashes, writers, folOf, disks>>

\* Upload one fragment read (the code takes the longest): only a fragment
\* that continues what the bucket holds; otherwise recovery fails closed
\* (objects are missing) and the node can only give up. The follower need
\* not be up.
RecoverUpload(n) ==
  /\ st[n] = "recovering" /\ up[n]
  /\ \E g \in got[n], r \in owed[n] :
       /\ r.epoch = g.epoch
       /\ g.base <= bucket[g.epoch] \/ g.end <= bucket[g.epoch]
       /\ bucket' = [bucket EXCEPT ![g.epoch] = Max(@, g.end)]
       /\ owed' = [owed EXCEPT ![n] = @ \ {r}]
       /\ got' = [got EXCEPT ![n] = {x \in @ : x.epoch # g.epoch}]
  /\ UNCHANGED <<own, wlog, flog, flb, sealed, acked, st, ep, upl, first, fbase, conf, up, crashes, writers, folOf, disks>>

\* Every owed recovery is in the bucket: clear `rec` and name this epoch's
\* followers, by CAS. Followers are named before any fleet ack can count.
Settle(n) ==
  /\ st[n] = "recovering" /\ owed[n] = {} /\ up[n]
  /\ IF Mine(n)
     THEN \E fol \in FolChoices(n) :
            /\ own' = [own EXCEPT !.fol = fol, !.recs = {}]
            /\ folOf' = [folOf EXCEPT ![n] = fol]
            /\ \E g \in Gone(fol) : gone' = [gone EXCEPT ![ep[n]] = g]
            /\ st' = [st EXCEPT ![n] = "restoring"]
     ELSE /\ st' = [st EXCEPT ![n] = "idle"]
          /\ UNCHANGED <<own, folOf, got, gone>>
  /\ UNCHANGED <<bucket, wlog, flog, sealed, acked, ep, upl, first, fbase, conf, owed, up, crashes, writers, flb, got, losses>>

\* Restore the newest epoch below ours that the bucket holds; our epoch's
\* first object is the snapshot plus a marker at cut + 1.
Restore(n) ==
  /\ st[n] = "restoring" /\ up[n]
  /\ LET e == ep[n]
         ds == {d \in 1..(e - 1) : bucket[d] > 0}
         log == IF ds = {} THEN <<>>
                ELSE LET d == CHOOSE d \in ds : \A x \in ds : x <= d
                     IN SubSeq(wlog[d], 1, bucket[d])
     IN /\ Len(log) < MaxTxid
        /\ wlog' = [wlog EXCEPT ![e] = Append(log, <<e, Len(log) + 1>>)]
        /\ first' = [first EXCEPT ![n] = Len(log) + 1]
        /\ fbase' = [fbase EXCEPT ![n] = Len(log) + 1]
        /\ upl' = [upl EXCEPT ![n] = 0]
  /\ st' = [st EXCEPT ![n] = "opening"]
  /\ UNCHANGED <<own, bucket, flog, sealed, acked, ep, conf, owed, up, crashes, writers, flb, folOf, got, disks>>

\* The first upload is the whole image through the marker; later ones add
\* one frame. Unconditional, into our epoch.
Upload(n) ==
  /\ st[n] \in {"opening", "active"} /\ up[n]
  /\ upl[n] < Len(wlog[ep[n]])
  /\ LET to == IF upl[n] = 0 THEN first[n] ELSE upl[n] + 1
     IN /\ upl' = [upl EXCEPT ![n] = to]
        /\ bucket' = [bucket EXCEPT ![ep[n]] = Max(@, to)]
  /\ UNCHANGED <<own, wlog, flog, sealed, acked, st, ep, first, fbase, conf, owed, up, crashes, writers, flb, folOf, got, disks>>

ProveOpen(n) ==
  /\ st[n] = "opening" /\ up[n] /\ upl[n] >= first[n]
  /\ st' = [st EXCEPT ![n] = IF Mine(n) THEN "active" ELSE "idle"]
  /\ UNCHANGED <<own, bucket, wlog, flog, sealed, acked, ep, upl, first, fbase, conf, owed, up, crashes, writers, flb, folOf, got, disks>>

Write(n) ==
  /\ st[n] = "active" /\ up[n]
  /\ Len(wlog[ep[n]]) < MaxTxid
  /\ wlog' = [wlog EXCEPT ![ep[n]] = Append(@, <<ep[n], Len(@) + 1>>)]
  /\ UNCHANGED <<own, bucket, flog, sealed, acked, st, ep, upl, first, fbase, conf, owed, up, crashes, writers, flb, folOf, got, disks>>

\* The bucket proof.
Prove(n) ==
  /\ st[n] = "active" /\ up[n]
  /\ IF Mine(n)
     THEN /\ acked' = acked \cup {wlog[ep[n]][i] : i \in first[n]..upl[n]}
          /\ UNCHANGED st
     ELSE /\ st' = [st EXCEPT ![n] = "idle"]
          /\ UNCHANGED acked
  /\ UNCHANGED <<own, bucket, wlog, flog, sealed, ep, upl, first, fbase, conf, owed, up, crashes, writers, flb, folOf, got, disks>>

\* The owner streams the next frame to one of its followers, which appends
\* it (fsync) only if the epoch is above its seal mark. A follower's fragment
\* of an epoch starts at the owner's fragment base, which the bucket holds.
StreamFrame(n, f) ==
  /\ st[n] = "active" /\ up[n] /\ up[f]
  /\ f \in folOf[n]
  /\ LET e == ep[n]
         have == Max(flog[f][e], fbase[n])
     IN /\ have < Len(wlog[e])
        /\ SameDisk(f, e)
        /\ BreakSealCheck \/ e > sealed[f]
        /\ flog' = [flog EXCEPT ![f][e] = have + 1]
        /\ flb' = [flb EXCEPT ![f][e] = IF flog[f][e] = 0 THEN fbase[n] ELSE @]
        /\ conf' = [conf EXCEPT ![n][f] = have + 1]
  /\ UNCHANGED <<own, bucket, wlog, sealed, acked, st, ep, upl, first, fbase, owed, up, crashes, writers, folOf, got, disks>>

\* The fleet proof. Write-all: every follower the owner named confirmed the
\* frame. The owner acts on its belief; safety comes from seal marks and lost
\* CASes, not from re-reading own.json on the ack path.
Lowest(S) == CHOOSE m \in S : \A x \in S : m <= x
Highest(S) == CHOOSE m \in S : \A x \in S : x <= m
FleetAck(n) ==
  /\ st[n] = "active" /\ up[n] /\ folOf[n] # {}
  /\ LET confs == {conf[n][f] : f \in folOf[n]}
         reach == IF BreakAckOne THEN Highest(confs) ELSE Lowest(confs)
     IN /\ reach > first[n]
        /\ acked' = acked \cup {wlog[ep[n]][i] : i \in first[n]..reach}
  /\ UNCHANGED <<own, bucket, wlog, flog, flb, sealed, st, ep, upl, first, fbase, folOf, conf, owed, up, crashes, writers, got, disks>>

\* Replace the followers (one died, or none were live at activation): first
\* every local frame is in the bucket and proven, then a CAS names the new
\* followers, whose fragments start at the bucket's end.
Reconfigure(n) ==
  /\ st[n] = "active" /\ up[n]
  /\ BreakReconfTier \/ (upl[n] = Len(wlog[ep[n]]) /\ bucket[ep[n]] >= Len(wlog[ep[n]]))
  /\ IF Mine(n)
     THEN \E fol \in FolChoices(n) :
            /\ fol # folOf[n] \/ fol \cap gone[ep[n]] # {}
            /\ \E g \in Gone(fol) : gone' = [gone EXCEPT ![ep[n]] = g]
            /\ own' = [own EXCEPT !.fol = fol]
            /\ folOf' = [folOf EXCEPT ![n] = fol]
            /\ fbase' = [fbase EXCEPT ![n] = Len(wlog[ep[n]])]
            /\ conf' = [conf EXCEPT ![n] = [f \in Nodes |-> 0]]
            /\ UNCHANGED st
     ELSE /\ st' = [st EXCEPT ![n] = "idle"]
          /\ UNCHANGED <<own, folOf, fbase, conf, got, gone>>
  /\ UNCHANGED <<bucket, wlog, flog, flb, sealed, acked, ep, upl, first, owed, up, crashes, writers, got, losses>>

\* Idle eviction: everything uploaded, then release by CAS. The bucket holds
\* every frame, so the record names no followers.
Release(n) ==
  /\ st[n] = "active" /\ up[n]
  /\ upl[n] = Len(wlog[ep[n]])
  /\ own' = IF Mine(n) THEN [own EXCEPT !.owner = None, !.fol = {}] ELSE own
  /\ st' = [st EXCEPT ![n] = "idle"]
  /\ folOf' = [folOf EXCEPT ![n] = {}]
  /\ UNCHANGED <<bucket, wlog, flog, flb, sealed, acked, ep, upl, first, fbase, conf, owed, up, crashes, writers, got, disks>>

\* A process dies: its local state is gone, its disk (follower fragments and
\* seal marks) survives. It may come back later.
Crash(n) ==
  /\ up[n] /\ crashes < MaxCrashes
  /\ up' = [up EXCEPT ![n] = FALSE]
  /\ st' = [st EXCEPT ![n] = "idle"]
  /\ folOf' = [folOf EXCEPT ![n] = {}]
  /\ owed' = [owed EXCEPT ![n] = {}]
  /\ got' = [got EXCEPT ![n] = {}]
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<own, bucket, wlog, flog, flb, sealed, acked, ep, upl, first, fbase, conf, writers, disks>>
Restart(n) ==
  /\ ~up[n]
  /\ up' = [up EXCEPT ![n] = TRUE]
  /\ UNCHANGED <<own, bucket, wlog, flog, flb, sealed, acked, st, ep, upl, first, fbase, folOf, conf, owed, crashes, writers, got, disks>>

\* The disk of a node that is down is lost: its fragments and seal marks are
\* gone, and the empty disk it returns with is not the one any epoch named.
LoseDisk(n) ==
  /\ ~up[n] /\ losses < MaxDiskLosses
  /\ losses' = losses + 1
  /\ gone' = [e \in Epochs |-> gone[e] \cup {n}]
  /\ flog' = [flog EXCEPT ![n] = [e \in Epochs |-> 0]]
  /\ flb' = [flb EXCEPT ![n] = [e \in Epochs |-> 0]]
  /\ sealed' = [sealed EXCEPT ![n] = 0]
  /\ UNCHANGED <<own, bucket, wlog, got, acked, st, ep, upl, first, fbase, folOf, conf, owed, up, crashes, writers>>

\* An activation whose recovery could not finish (a follower did not
\* answer) is abandoned, and a later one continues the record it acquired:
\* the record is still ours at our epoch, owes recoveries and names no
\* followers, so nothing was written in that epoch. It recovers the owed
\* epochs again instead of acquiring a new one. The implementation does this
\* only in the incarnation (session) that acquired the record; the spec
\* allows it after a crash too, a superset of the implementation's steps.
Resume(n) ==
  /\ st[n] = "idle" /\ up[n]
  /\ own.owner = n /\ own.epoch = ep[n]
  /\ own.recs # {} /\ own.fol = {}
  /\ st' = [st EXCEPT ![n] = "recovering"]
  /\ owed' = [owed EXCEPT ![n] = own.recs]
  /\ got' = [got EXCEPT ![n] = {}]
  /\ conf' = [conf EXCEPT ![n] = [f \in Nodes |-> 0]]
  /\ UNCHANGED <<own, bucket, wlog, flog, sealed, acked, ep, upl, first, fbase, up, crashes, flb, folOf, writers, disks>>

Next ==
  \/ \E n \in Nodes :
       \/ Acquire(n) \/ RecoverUpload(n) \/ Settle(n) \/ Restore(n) \/ Upload(n)
       \/ ProveOpen(n) \/ Write(n) \/ Prove(n) \/ FleetAck(n)
       \/ Reconfigure(n) \/ Release(n) \/ Crash(n) \/ Restart(n) \/ Resume(n)
       \/ LoseDisk(n)
  \/ \E n, f \in Nodes : StreamFrame(n, f) \/ Seal(n, f)

Spec == Init /\ [][Next]_vars

OneWriterPerEpoch == \A e \in Epochs : Cardinality(writers[e]) <= 1

\* The current owner, once it has restored, holds every acknowledged write.
NoLostAck ==
  \A n \in Nodes :
    (st[n] \in {"opening", "active"} /\ Mine(n)) => acked \subseteq Range(wlog[ep[n]])

Perms == Permutations(Nodes)
=============================================================================
