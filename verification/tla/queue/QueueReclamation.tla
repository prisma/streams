--------------------------- MODULE QueueReclamation ---------------------------
(***************************************************************************)
(* TLA-QR -- a native queue's sealed chunks given back (S3b part 2 step 3,  *)
(* S3b-DESIGN rev 3 §4.3, §5.9, §7.3, §7.4, §11.2).                        *)
(*                                                                         *)
(* One queue in one shard log, one chunk per offset (a queue's chunks tile *)
(* its offsets and never join).  A seal puts the queue's unsealed offsets  *)
(* into a new object; an object of `Shared` also holds another stream's    *)
(* live chunk for good, so it may never be deleted.                         *)
(*                                                                         *)
(* The queue's needed set N = {o < frontier : o referenced} u [frontier,   *)
(* next) only shrinks: the frontier moves on, leasing an offset (a         *)
(* reference) or passing it, and a reference resolves.  Every batch that   *)
(* moves the frontier over sealed offsets, resolves one, or seals, writes  *)
(* a hint naming them.                                                     *)
(*                                                                         *)
(* A reference is one row, which moves while the message lives, each time  *)
(* in one batch (layout 11; `Moves` explores it): a scheduled message's    *)
(* 'm' becomes a lease 'l' when it is claimed, a lease a 'd' row when it   *)
(* is due again or failed, and a 'd' row a lease again.  A small scheduled *)
(* message rides in its own rows and references no chunk.                  *)
(*                                                                         *)
(* The trim pass (gc/trim.rs) runs in steps a committer batch can fall      *)
(* between: it takes `refs` and the hints after its cursor (at most        *)
(* PassHints) and reads the durable frontier (`TrimStart`), then reads     *)
(* every reference from one snapshot of the log taken after it             *)
(* (seal/queue_refs.rs; `TrimCheck`, at most PassChunks chunks examined),  *)
(* and commits one batch: the queue's chunks given back from its prefix     *)
(* up to the first that must stay (`Retired`), so what is released is one  *)
(* prefix; the decrements, the prefix `reclaimed` (the 'H' Trimming row),   *)
(* the hints it read deleted, the next chunk hinted again if the chunk     *)
(* budget alone ended the walk, the cursor at the last hint it read.  A    *)
(* crash loses a pass in progress and nothing else.                        *)
(*                                                                         *)
(* A delete fences the queue (nothing is needed any more); the purge then  *)
(* asks (Trimming -> Requested, the prefix kept), purges (head = the       *)
(* sealed end), and reclaims: it deletes the queue's rows, then decrements *)
(* every chunk in [reclaimed, head).                                       *)
(*                                                                         *)
(* Reads pin the object of a needed sealed chunk while they run; the       *)
(* collector deletes an object at refcount zero that no read pins.         *)
(*                                                                         *)
(* The split's recount reads 'R', 'H', 'K' and 'I' at one sequence (one    *)
(* snapshot of the log, GATE-DECISION-f1b-trim-race), in Preparing and in  *)
(* the pause: the one read of the index's view it is here.                 *)
(*                                                                         *)
(* The index (`idx`): a seal gives each chunk an entry; folds and merges    *)
(* drop the released ones, and a split's seed recounts each object from    *)
(* the entries, both in kept_entries' view.  No consolidation moves a      *)
(* queue's chunk; the cleaner moves one into a new object only if it still *)
(* counts when it commits, read again under `refs`.  A scheduled message's *)
(* row references it from its send (`Rich` explores these).                *)
(*                                                                         *)
(* Mutation points (MC_QueueReclamation.tla): Unreferenced (controls 1     *)
(* and 2), PurgeActsOn (3), QueueChunksMove (4), FrontierAtCommit (5),     *)
(* EntryDropped (6), LeasesReadFirst (7), RequestKeepsPrefix (8),          *)
(* StillLive (9), CursorAfter (10), ReclaimLast (11: the purge's last      *)
(* step never taken, a stuck state Terminated must not mask).              *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    N,            \* offsets 0..N-1
    MaxObjs,      \* seals at most
    Shared,       \* objects that also hold another stream's live chunk
    PassHints,    \* hints one pass reads at most
    PassChunks,   \* chunks one pass examines at most
    MaxReads,     \* reads at once
    MaxCrashes,
    MaxHintId,    \* hint ids drawn at most (a state constraint)
    Rich,         \* scheduled sends, folds and the split's recount are explored
    Moves,        \* references move from row to row
    Cleaner       \* the cleaner's copies are explored

ASSUME /\ N \in Nat \ {0} /\ MaxObjs \in Nat \ {0} /\ Shared \subseteq 1..MaxObjs
       /\ PassHints \in Nat \ {0} /\ PassChunks \in Nat \ {0}
       /\ MaxReads \in Nat /\ MaxCrashes \in Nat /\ MaxHintId \in Nat
       /\ Rich \in BOOLEAN /\ Moves \in BOOLEAN /\ Cleaner \in BOOLEAN

Offs == 0..(N-1)
Objs == 1..MaxObjs
NoPass == [phase |-> "none"]
NoClean == [phase |-> "none"]

VARIABLES
    next, frontier, refs, alive,   \* the committer's queue
    sealed, objOf, nobj,           \* seals: the boundary, each chunk's object
    R, deleted, pins, reads,       \* refcounts, deleted objects, read pins
    hstate, reclaimed,             \* 'H': its state, and the prefix released
    hints, nextHint, cursor,       \* 'Z' and the trim's cursor
    tr,                            \* the trim pass in progress
    ph, phead,                     \* the purge: phase, head
    crashes,
    sched, unl,                    \* the references held by an 'm' row, and by a 'd'
                                   \* row (retrying or failed); a lease's holds the rest
    idx,                           \* the offsets with an index entry ('K' or a run)
    cl, cleaned                    \* the cleaner's copy in progress; a ghost: one committed

vars == <<next, frontier, refs, alive, sealed, objOf, nobj, R, deleted, pins,
          reads, hstate, reclaimed, hints, nextHint, cursor, tr, ph,
          phead, crashes, sched, unl, idx, cl, cleaned>>

Leases == refs \ (sched \cup unl)
Needed(o) == alive /\ o < next /\ (o >= frontier \/ o \in refs)
Released(o) == o < reclaimed
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max(S) == CHOOSE x \in S : \A y \in S : x >= y
Neighbour(b) == IF b \in Shared THEN 1 ELSE 0
LiveOf(b) == {o \in 0..(sealed-1) : objOf[o] = b /\ ~Released(o)}

\* --- Mutation points (baseline definitions) --------------------------------
\* Retire a candidate only when no row references it (queue_refs.rs
\* first_in), as the pass's snapshot holds them: `rows` are its leases, its
\* 'd' rows and its 'm' rows.
Unreferenced(o, rows) == o \notin rows.leases \cup rows.unl \cup rows.sched
\* The leases are read in the same snapshot as the other rows, not before it.
LeasesReadFirst == FALSE
\* The purge acts on Requested and Purged rows, never on Trimming (§7.4).
PurgeActsOn(s) == s \in {"Requested", "Purged"}
\* The frontier is read at the pass's start, before the references (§4.3).
FrontierAtCommit == FALSE
\* A purge request keeps the prefix the trim reached (§5.9).
RequestKeepsPrefix == TRUE
\* The cursor stands at the last hint the pass read.
CursorAfter(taken) == Max({h[1] : h \in taken})
\* No consolidation moves a queue chunk into another object (consolidate.rs
\* is_queue_stream); the cleaner's move is CleanCommit, re-checked.
QueueChunksMove == FALSE
\* The cleaner's commit counts a chunk as still live in the view it reads
\* now, under `refs`: a live queue (not deleting), no other 'H' state than
\* Trimming, nothing released below the prefix (clean.rs still_live ->
\* counted).
StillLive(o) == alive /\ hstate \in {"none", "Trimming"} /\ ~Released(o)
\* The purge's last step is taken (only the deadlock control removes it).
ReclaimLast == TRUE
\* The index's view of a queue's entries (fold.rs kept_entries, which the
\* folds, the merges and the split's recount share): every entry below the
\* prefix is dropped, whatever the 'H' state (a purge request keeps it).
EntryDropped(o) == Released(o)

TypeOK ==
    /\ next \in 0..N /\ frontier \in 0..N /\ refs \subseteq Offs
    /\ sealed \in 0..next /\ objOf \in [Offs -> 0..MaxObjs] /\ nobj \in 0..MaxObjs
    /\ R \in [Objs -> Nat] /\ deleted \subseteq Objs /\ pins \in [Objs -> Nat]
    /\ hstate \in {"none", "Trimming", "Requested", "Purged"}
    /\ reclaimed \in 0..N
    /\ sched \subseteq refs /\ unl \subseteq refs /\ sched \cap unl = {}
    /\ idx \subseteq Offs
    /\ cl.phase \in {"none", "copied"} /\ cleaned \in BOOLEAN

Init ==
    /\ next = 0 /\ frontier = 0 /\ refs = {} /\ alive = TRUE
    /\ sealed = 0 /\ objOf = [o \in Offs |-> 0] /\ nobj = 0
    /\ R = [b \in Objs |-> Neighbour(b)] /\ deleted = {}
    /\ pins = [b \in Objs |-> 0] /\ reads = {}
    /\ hstate = "none" /\ reclaimed = 0
    /\ hints = {} /\ nextHint = 1 /\ cursor = 0
    /\ tr = NoPass /\ ph = "none" /\ phead = 0
    /\ crashes = 0
    /\ sched = {} /\ unl = {} /\ idx = {}
    /\ cl = NoClean /\ cleaned = FALSE

\* A hint naming [lo, hi) (nothing when empty).
Hint(lo, hi) ==
    IF lo < hi
    THEN /\ hints' = hints \cup {<<nextHint, lo, hi>>}
         /\ nextHint' = nextHint + 1
    ELSE UNCHANGED <<hints, nextHint>>

Gc == <<R, deleted, pins, reads, hstate, reclaimed, cursor, tr, ph, phead,
        crashes>>
Extra == <<sched, unl, idx>>

\* ---------------------------------------------------------------------------
\* The committer.

Send ==
    /\ alive /\ next < N
    /\ next' = next + 1
    /\ UNCHANGED <<frontier, refs, alive, sealed, objOf, nobj, hints, nextHint>>
    /\ UNCHANGED Gc /\ UNCHANGED Extra

\* A scheduled send: its 'm' row references it until a claim takes it or it
\* ends; the frontier passes it without leasing it.
SendScheduled ==
    /\ Rich /\ alive /\ next < N
    /\ refs' = refs \cup {next} /\ sched' = sched \cup {next}
    /\ next' = next + 1
    /\ UNCHANGED <<frontier, alive, sealed, objOf, nobj, hints, nextHint, unl, idx>>
    /\ UNCHANGED Gc

Seal ==
    /\ alive /\ sealed < next /\ nobj < MaxObjs
    /\ \E s \in (sealed + 1)..next :
          LET b == nobj + 1 IN
          /\ objOf' = [o \in Offs |-> IF sealed <= o /\ o < s THEN b ELSE objOf[o]]
          /\ R' = [R EXCEPT ![b] = @ + (s - sealed)]
          /\ nobj' = b /\ sealed' = s
          /\ idx' = idx \cup {o \in Offs : sealed <= o /\ o < s}
          /\ Hint(sealed, s)
    /\ UNCHANGED <<next, frontier, refs, alive, deleted, pins, reads, hstate,
                   reclaimed, cursor, tr, ph, phead, crashes, sched, unl>>

\* Skip-sealing a permanently resolved prefix (edge change #288): advances
\* `sealed` over offsets already behind `frontier` and unreferenced, creating
\* no segment object, no directory entry, and no trim hint.
SkipSeal ==
    /\ alive /\ sealed < next
    /\ \E s \in (sealed + 1)..next :
          /\ \A o \in sealed..(s - 1) : ~Needed(o)
          /\ sealed' = s
    /\ UNCHANGED <<next, frontier, refs, alive, objOf, nobj, hints, nextHint,
                   sched, unl, idx>>
    /\ UNCHANGED Gc

\* The frontier steps over its offset, leasing it (a reference) or passing it.
Step ==
    /\ alive /\ frontier < next
    /\ \E lease \in BOOLEAN :
          /\ lease => frontier \notin refs
          /\ refs' = IF lease THEN refs \cup {frontier} ELSE refs
    /\ frontier' = frontier + 1
    /\ IF frontier < sealed /\ objOf[frontier] # 0 THEN Hint(frontier, frontier + 1)
       ELSE UNCHANGED <<hints, nextHint>>
    /\ UNCHANGED <<next, alive, sealed, objOf, nobj>>
    /\ UNCHANGED Gc /\ UNCHANGED Extra

\* A reference moves to another row, in one batch: a claim leases a scheduled
\* or a retrying message, and a lease comes back or fails (a failed one is
\* never leased again; here it may be, which only adds behaviours).
Move(o) ==
    /\ Moves /\ alive /\ o \in refs
    /\ IF o \in Leases
       THEN /\ unl' = unl \cup {o} /\ UNCHANGED sched
       ELSE /\ unl' = unl \ {o} /\ sched' = sched \ {o}
    /\ UNCHANGED <<next, frontier, refs, alive, sealed, objOf, nobj, hints, nextHint, idx>>
    /\ UNCHANGED Gc

\* A reference resolves (an ack, an expiry, a cancel).
Resolve(o) ==
    /\ alive /\ o \in refs
    /\ refs' = refs \ {o} /\ sched' = sched \ {o} /\ unl' = unl \ {o}
    /\ IF o < sealed /\ objOf[o] # 0 THEN Hint(o, o + 1) ELSE UNCHANGED <<hints, nextHint>>
    /\ UNCHANGED <<next, frontier, alive, sealed, objOf, nobj, idx>>
    /\ UNCHANGED Gc

\* The queue's delete fences it: nothing of it is needed any more.
Delete ==
    /\ alive
    /\ alive' = FALSE
    /\ UNCHANGED <<next, frontier, refs, sealed, objOf, nobj, hints, nextHint>>
    /\ UNCHANGED Gc /\ UNCHANGED Extra

Committer == <<next, frontier, refs, alive, sealed, objOf, nobj, hints, nextHint,
               sched, unl, idx>>

\* ---------------------------------------------------------------------------
\* The trim pass (gc/trim.rs), under `refs`: the purge cannot run beside it.

\* The lowest `k` of `ids` (all of them when fewer).
Lowest(ids, k) ==
    IF Cardinality(ids) <= k THEN ids
    ELSE CHOOSE c \in SUBSET ids : Cardinality(c) = k /\ \A x \in c, y \in ids \ c : x < y

\* Whatever offsets its hints name, the pass walks the queue from its prefix
\* (`todo`: every chunk not yet released).
TrimStart ==
    /\ alive /\ tr = NoPass /\ ph = "none" /\ hstate \in {"none", "Trimming"}
    /\ LET after == {h \in hints : h[1] > cursor}
           cut == Lowest({h[1] : h \in after}, PassHints)
           taken == {h \in after : h[1] \in cut}
       IN /\ after # {}
          /\ tr' = [phase |-> "check", fs |-> frontier, taken |-> taken,
                    todo |-> {o \in 0..(sealed-1) : objOf[o] # 0 /\ ~Released(o)},
                    unref |-> {}, early |-> IF LeasesReadFirst THEN Leases ELSE {}]
    /\ UNCHANGED <<ph, phead>>
    /\ UNCHANGED Committer
    /\ UNCHANGED <<R, deleted, pins, reads, hstate, reclaimed, cursor, crashes>>

\* The chunks the budget lets a pass examine: the lowest PassChunks.
Examined == Lowest(tr.todo, PassChunks)

\* The references, all read from one snapshot; the chunks examined against it.
TrimCheck ==
    /\ tr.phase = "check"
    /\ LET rows == [leases |-> IF LeasesReadFirst THEN tr.early ELSE Leases,
                    unl |-> unl, sched |-> sched]
       IN tr' = [tr EXCEPT !.phase = "commit", !.early = {},
                           !.unref = {o \in Examined : Unreferenced(o, rows)}]
    /\ UNCHANGED Committer
    /\ UNCHANGED <<R, deleted, pins, reads, hstate, reclaimed, cursor, ph,
                   phead, crashes>>

\* The retired: from the prefix up to the first chunk that must stay, those
\* unreferenced when checked and behind the frontier the pass read first (a
\* broken FrontierAtCommit reads it now, after the references).
Retired ==
    LET lim == IF FrontierAtCommit THEN frontier ELSE tr.fs
        ok == {o \in tr.unref : o < lim}
        blocked == tr.todo \ ok
    IN IF blocked = {} THEN ok ELSE {o \in ok : o < Min(blocked)}

\* A walk only the budget ended leaves a hint naming the chunk it stopped at;
\* one a held chunk ended leaves none, since what lets that chunk go hints it.
TrimCommit ==
    /\ tr.phase = "commit"
    /\ LET rest == tr.todo \ Examined
       IN /\ R' = [b \in Objs |-> R[b] - Cardinality({o \in Retired : objOf[o] = b})]
          /\ reclaimed' = IF Retired = {} THEN reclaimed ELSE Max(Retired) + 1
          /\ hstate' = IF Retired # {} THEN "Trimming" ELSE hstate
          /\ cursor' = CursorAfter(tr.taken)
          /\ IF Retired = Examined /\ rest # {}
             THEN /\ hints' = (hints \ tr.taken) \cup {<<nextHint, Min(rest), Min(rest) + 1>>}
                  /\ nextHint' = nextHint + 1
             ELSE /\ hints' = hints \ tr.taken
                  /\ UNCHANGED nextHint
    /\ tr' = NoPass
    /\ UNCHANGED <<next, frontier, refs, alive, sealed, objOf, nobj, deleted, pins,
                   reads, ph, phead, crashes, sched, unl, idx>>

\* ---------------------------------------------------------------------------
\* The purge (§5.9; purge.rs), under `refs`: never beside a pass.

PurgeRequest ==
    /\ ~alive /\ ph = "none" /\ tr = NoPass
    /\ ph' = "asked"
    /\ hstate' = "Requested"
    /\ reclaimed' = IF RequestKeepsPrefix THEN reclaimed ELSE 0
    /\ UNCHANGED phead
    /\ UNCHANGED Committer
    /\ UNCHANGED <<R, deleted, pins, reads, cursor, tr, crashes>>

\* Step 1 (the committer): the tail goes; `head` is the sealed end.
PurgeStep ==
    /\ ph = "asked" /\ tr = NoPass /\ PurgeActsOn(hstate)
    /\ ph' = "purged" /\ phead' = sealed /\ hstate' = "Purged"
    /\ UNCHANGED Committer
    /\ UNCHANGED <<R, deleted, pins, reads, reclaimed, cursor, tr, crashes>>

\* A purge pass acting on a live queue's Trimming row (only a broken
\* PurgeActsOn allows it): it reclaims [reclaimed, frontier) as if dead.
PurgeOnTrimming ==
    /\ alive /\ tr = NoPass /\ ph = "none" /\ hstate = "Trimming"
    /\ PurgeActsOn(hstate)
    /\ LET due == {o \in reclaimed..(frontier-1) : o < sealed}
       IN /\ R' = [b \in Objs |-> R[b] - Cardinality({o \in due : objOf[o] = b})]
          /\ reclaimed' = Max({reclaimed, frontier})
    /\ UNCHANGED <<hstate, cursor, tr, ph, phead, deleted, pins, reads, crashes>>
    /\ UNCHANGED Committer

\* Reclaim, first batches: the queue's rows deleted.
ReclaimRows ==
    /\ ph = "purged" /\ tr = NoPass
    /\ ph' = "rows"
    /\ UNCHANGED phead
    /\ UNCHANGED Committer
    /\ UNCHANGED <<R, deleted, pins, reads, hstate, reclaimed, cursor, tr, crashes>>

\* Reclaim, last batch: every chunk in [reclaimed, head) decremented; the
\* prefix at head.
ReclaimDecrement ==
    /\ ph = "rows" /\ tr = NoPass /\ ReclaimLast
    /\ LET due == {o \in reclaimed..(phead-1) : objOf[o] # 0}
       IN R' = [b \in Objs |-> R[b] - Cardinality({o \in due : objOf[o] = b})]
    /\ reclaimed' = Max({reclaimed, phead})
    /\ ph' = "done"
    /\ UNCHANGED <<phead, hstate, cursor, tr, deleted, pins, reads, crashes>>
    /\ UNCHANGED Committer

\* ---------------------------------------------------------------------------
\* The index's other writers (fold.rs, consolidate.rs, the split's seed).

\* A fold or merge drops the entries of released chunks (kept_entries).
Fold ==
    /\ Rich
    /\ idx' = {o \in idx : ~EntryDropped(o)}
    /\ idx' # idx
    /\ UNCHANGED <<next, frontier, refs, alive, sealed, objOf, nobj, hints, nextHint,
                   sched, unl>>
    /\ UNCHANGED Gc

\* A consolidation or cleaner copy moves a chunk into a new object and
\* counts the old one down, without reading 'H' (only a broken guard lets
\* it take a queue's chunk).
Consolidate(o) ==
    /\ QueueChunksMove /\ tr = NoPass /\ ph = "none" /\ nobj < MaxObjs
    /\ o \in idx /\ objOf[o] # 0 /\ objOf[o] \notin deleted
    /\ LET b == nobj + 1 IN
       /\ objOf' = [objOf EXCEPT ![o] = b]
       /\ R' = [R EXCEPT ![b] = 1, ![objOf[o]] = @ - 1]
       /\ nobj' = b
    /\ UNCHANGED <<next, frontier, refs, alive, sealed, hints, nextHint, sched, unl, idx>>
    /\ UNCHANGED <<deleted, pins, reads, hstate, reclaimed, cursor, tr, ph,
                   phead, crashes>>

\* A split's seed recomputes each object's count from the index entries
\* (topology/sentinel.rs child_counts) in the index's view, so skipping the
\* released ones. It waits out a trim pass and runs between the purge's
\* passes (Requested, Purged), never inside the reclaim.
Recount ==
    /\ Rich /\ tr = NoPass /\ ph \in {"none", "asked", "purged", "done"}
    /\ R' = [b \in Objs |->
                IF b \in 1..nobj /\ b \notin deleted
                THEN Cardinality({o \in idx : objOf[o] = b /\ ~EntryDropped(o)}) + Neighbour(b)
                ELSE R[b]]
    /\ R' # R
    /\ UNCHANGED Committer
    /\ UNCHANGED <<deleted, pins, reads, hstate, reclaimed, cursor, tr, ph,
                   phead, crashes>>

\* ---------------------------------------------------------------------------
\* Reads and the collector.

ReadStart(o) ==
    /\ Cardinality(reads) < MaxReads
    /\ Needed(o) /\ o < sealed /\ objOf[o] \notin deleted
    /\ reads' = reads \cup {<<o, objOf[o]>>}
    /\ pins' = [pins EXCEPT ![objOf[o]] = @ + 1]
    /\ UNCHANGED Committer
    /\ UNCHANGED <<R, deleted, hstate, reclaimed, cursor, tr, ph, phead, crashes>>

ReadEnd(r) ==
    /\ r \in reads
    /\ reads' = reads \ {r}
    /\ pins' = [pins EXCEPT ![r[2]] = @ - 1]
    /\ UNCHANGED Committer
    /\ UNCHANGED <<R, deleted, hstate, reclaimed, cursor, tr, ph, phead, crashes>>

Collect(b) ==
    /\ b \in 1..nobj /\ b \notin deleted /\ R[b] = 0 /\ pins[b] = 0
    /\ deleted' = deleted \cup {b}
    /\ UNCHANGED Committer
    /\ UNCHANGED <<R, pins, reads, hstate, reclaimed, cursor, tr, ph, phead, crashes>>

\* A crash loses the pass in progress (its batch was never written).
Crash ==
    /\ crashes < MaxCrashes /\ tr # NoPass
    /\ tr' = NoPass /\ crashes' = crashes + 1
    /\ UNCHANGED Committer
    /\ UNCHANGED <<R, deleted, pins, reads, hstate, reclaimed, cursor, ph, phead>>

\* ---------------------------------------------------------------------------
\* The cleaner (gc/clean.rs; S3b part 2 step 4): it copies a live queue's
\* chunk into a new object, its PUT outside `refs` (CleanGather, the chunk in
\* the live set it read), and commits under `refs` only if the chunk still
\* counts, read again (StillLive, point 9): the old object counted down, the
\* new one up, the chunk never joined with another.  A crash or a chunk that
\* changed abandons the copy.  Explored with Cleaner.

Unmoved == <<next, frontier, refs, alive, sealed, hints, nextHint, deleted, pins,
             reads, hstate, reclaimed, cursor, tr, ph, phead, crashes,
             sched, unl, idx>>

CleanGather(o) ==
    /\ Cleaner /\ cl = NoClean /\ nobj < MaxObjs
    /\ o < sealed /\ objOf[o] # 0 /\ objOf[o] \notin deleted /\ StillLive(o)
    /\ cl' = [phase |-> "copied", o |-> o]
    /\ UNCHANGED <<objOf, nobj, R, cleaned>>
    /\ UNCHANGED Unmoved

\* Under `refs`: beside no trim pass and inside no reclaim.
CleanCommit ==
    /\ cl.phase = "copied" /\ tr = NoPass /\ ph # "rows"
    /\ LET o == cl.o
           b == nobj + 1
       IN IF StillLive(o) /\ nobj < MaxObjs
          THEN /\ objOf' = [objOf EXCEPT ![o] = b]
               /\ R' = [R EXCEPT ![b] = 1, ![objOf[o]] = @ - 1]
               /\ nobj' = b /\ cleaned' = TRUE
          ELSE UNCHANGED <<objOf, R, nobj, cleaned>>
    /\ cl' = NoClean
    /\ UNCHANGED Unmoved

CleanAbandon ==
    /\ cl # NoClean /\ cl' = NoClean
    /\ UNCHANGED <<objOf, nobj, R, cleaned>>
    /\ UNCHANGED Unmoved

Base ==
    \/ Send \/ SendScheduled \/ Seal \/ SkipSeal \/ Step \/ Delete
    \/ \E o \in Offs : Move(o) \/ Resolve(o)
    \/ Fold \/ Recount \/ \E o \in Offs : Consolidate(o)
    \/ TrimStart \/ TrimCheck \/ TrimCommit
    \/ PurgeRequest \/ PurgeStep \/ PurgeOnTrimming \/ ReclaimRows \/ ReclaimDecrement
    \/ \E o \in Offs : ReadStart(o)
    \/ \E r \in reads : ReadEnd(r)
    \/ \E b \in Objs : Collect(b)
    \/ Crash

Next ==
    \/ Base /\ UNCHANGED <<cl, cleaned>>
    \/ \E o \in Offs : CleanGather(o)
    \/ CleanCommit \/ CleanAbandon

\* Settled, the only legitimate end: the queue deleted and purged, no trim
\* or cleaner pass in progress, no read running and no object left to
\* collect.  A finished run stops there; TLC's deadlock check
\* reports any other state with no step (the history models' pattern:
\* nothing here moves on its own, unlike TLA-046's clock).
Settled ==
    /\ ph = "done" /\ tr = NoPass /\ cl = NoClean /\ reads = {}
    /\ \A b \in 1..nobj : b \in deleted \/ R[b] > 0 \/ pins[b] > 0
Terminated == Settled /\ UNCHANGED vars

\* Deadlock checking stays on; Terminated is the only stuttering step.
Spec == Init /\ [][Next \/ Terminated]_vars

\* Bounds the hint ids a behaviour draws (each step, resolution, seal and
\* re-hint takes one).
HintBound == nextHint <= MaxHintId

\* ---------------------------------------------------------------------------
\* Invariants (S3b-DESIGN §11.2).

\* No chunk is given back while it is referenced or ahead of the frontier.
NoChunkTrimmedWhileReferencedOrAhead ==
    \A o \in 0..(sealed-1) : Released(o) => ~Needed(o)

\* Each live object's count is exactly its unreleased chunks plus another
\* stream's.
RefcountExact ==
    \A b \in 1..nobj : b \notin deleted => R[b] = Cardinality(LiveOf(b)) + Neighbour(b)

\* No object is deleted while a chunk of it is needed, another stream holds
\* it, or a read pins it.
NoDeleteWhileReferenced ==
    \A b \in deleted :
       /\ b \notin Shared /\ pins[b] = 0
       /\ \A o \in 0..(sealed-1) : objOf[o] = b => ~Needed(o)

\* Every needed sealed offset lives in a live segment object (SkipSeal never
\* advances `sealed` over a needed offset without uploading an object).
NeededSealedHasObject ==
    \A o \in 0..(sealed-1) : Needed(o) => (objOf[o] # 0 /\ objOf[o] \notin deleted)

\* Every running read's object is there (and never a skip-sealed 0 placeholder).
ReadsServed == \A r \in reads : r[2] # 0 /\ r[2] \notin deleted

\* The prefix stands at a chunk boundary within the sealed chunks.
ReclaimedIsABoundary == reclaimed <= sealed

\* No hint at or below the cursor waits (the cursor never passes one).
CursorBehindEveryHint == \A h \in hints : h[1] > cursor

\* EveryHintHandled, as a safety property: a live queue's first chunk not
\* released, once nothing needs it, is named by a hint after the cursor, or by
\* one the pass in progress took.  The chunks after it wait for it: its walk
\* takes them.
EveryHintHandled ==
    LET unrel == {o \in 0..(sealed-1) : objOf[o] # 0 /\ ~Released(o)}
        names(h) == h[2] <= Min(unrel) /\ Min(unrel) < h[3]
    IN (/\ alive /\ hstate \in {"none", "Trimming"}
        /\ unrel # {} /\ ~Needed(Min(unrel))) =>
          \/ \E h \in hints : h[1] > cursor /\ names(h)
          \/ (tr # NoPass /\ \E h \in tr.taken : names(h))

\* ---------------------------------------------------------------------------
\* Witnesses: each must be violated, showing the behaviour is reachable.

Witness_ChunkRetired == ~(hstate = "Trimming" /\ reclaimed > 0)
Witness_SharedObjectKept == ~(\E b \in Shared : b <= nobj /\ R[b] = 1 /\ LiveOf(b) = {})
Witness_ObjectCollected == ~(deleted # {})
Witness_PurgeReclaimed == ~(ph = "done" /\ phead > 0)
Witness_ChunkCleaned == ~cleaned

\* The deadlock check as an invariant, for its negative control: every
\* state has a step or is Settled.
NoStuck == (ENABLED Next) \/ Settled
=============================================================================
