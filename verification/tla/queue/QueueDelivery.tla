---------------------------- MODULE QueueDelivery ----------------------------
(***************************************************************************)
(* TLA-QD -- a native queue's delivery on its stream's pages (S3b part 1   *)
(* and part 2 step 1, S3b-DESIGN rev 3 §4-§6, §11.1).                      *)
(*                                                                         *)
(* One queue in one shard log.  The committer applies each operation as    *)
(* one commit group, and answers only once the group is durable, so a      *)
(* crash loses no answered state: it loses the handlers' replies in flight *)
(* (a claim's leases the handler had not yet handed out or given back).    *)
(*                                                                         *)
(* A message is an id.  Below `N` it is an offset of the queue's stream    *)
(* (Lane 0), whose page holds its body (`page`: stored; nothing here       *)
(* deletes it, the trim does, TLA-047).  From `N` on it is a small         *)
(* scheduled message (Lane 1, keys.rs INLINE_BIT): its page rides in its   *)
(* own rows and the stream never holds it.  `kind` says what the send was: *)
(* immediate, scheduled in the stream, or scheduled inline.  The state the *)
(* committer keeps (layout 11; native_queue/{keys,rows,delivery}.rs):      *)
(*   - the frontier: every immediate offset below it was leased, cancelled *)
(*     or expired (lane.rs; StateRow.frontier);                            *)
(*   - the markers at or past it, one row each: `skip` ('p', a scheduled   *)
(*     offset) and `cancel` ('c', an immediate one cancelled untaken), and *)
(*     their count `marks` (StateRow.cleanup_markers);                     *)
(*   - the scheduled index 'a' (`aIdx`), an entry until the message is     *)
(*     taken, and its cursor;                                              *)
(*   - one state per taken message (`d`): a lease is its one 'l' row, at   *)
(*     its deadline; a retrying or failed delivery is its 'd' row; each    *)
(*     holds its attempts, releases, internal unleases and generation;     *)
(*   - `redir`, the 'd' row of an extended lease: where the lease is now,  *)
(*     which the client's receipt, naming its first deadline, does not say;*)
(*   - the gauges queued_messages, queued_bytes, failed and scheduled.     *)
(*                                                                         *)
(* A claim (claim.rs) leases the least-keyed due candidate among the due   *)
(* retries, the scheduled index after its cursor and the lane's page at    *)
(* the frontier, keyed (due, offset).  The frontier's step at a page the   *)
(* claim does not lease (lane.rs at_frontier, claim.rs nq_frontier_step)   *)
(* is `LanePass`: a scheduled offset is passed with its marker, a          *)
(* cancelled one with its marker and its bytes, and an expired one enters  *)
(* the gap.  A sweep (sweep.rs) expires                                    *)
(* leases, retries past their cycle, the lane, scheduled entries and       *)
(* failures.                                                               *)
(*                                                                         *)
(* The claim's handler (application/queues/delivery.rs) opens each leased  *)
(* body with the request's key: an unreadable body is failed alone with    *)
(* cause `unreadable` (settle.rs SettleKind::Unreadable), a transient      *)
(* failure gives the lease back (`UnleaseInternal`, settle.rs nq_unlease): *)
(* its attempt back, its releases untouched, failed instead at the         *)
(* UnleaseLimit-th time (INTERNAL_UNLEASES, 8 in code).                    *)
(*                                                                         *)
(* Part 2 seals the queue's stream (§6): `sealed` is its sealed boundary;  *)
(* the committer holds the pages at or above it and none below.  A         *)
(* handler's `Prepare` reads the pages from the frontier up to the         *)
(* boundary, perhaps fewer, into `prep`; the committer serves the lane only *)
(* at its own frontier, from a page it holds or one prepared, and steps    *)
(* the frontier only there (lane.rs nq_lane_run), so a stale window, read  *)
(* at an older frontier, is harmless (§6.3).                               *)
(* A body's size is one byte: queued_bytes and queued_messages differ by   *)
(* the cancelled untaken messages the frontier has not yet passed.         *)
(*                                                                         *)
(* Mutation points (MC_QueueDelivery.tla): ExtendRedirects (control 1),    *)
(* HeadLive (2), CancelMarks (3), SkipMarks (4), GenOK (5),                *)
(* UnleaseReleases (6), LaneServes (7), UnleaseCounts (8),                 *)
(* LeaseCarriesPage (9).                                                   *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    N,              \* Lane 0: the stream's offsets 0..N-1
    M,              \* Lane 1: the inline ids N..N+M-1
    MaxAttempts,    \* the group's max_attempts
    FreeReleases,   \* FREE_RELEASES (2 in code)
    UnleaseLimit,   \* INTERNAL_UNLEASES (8 in code)
    MaxClock,       \* the queue clock runs 0..MaxClock
    Retention,      \* retention: a message's retention end is availableAt + Retention
    FailRetention,  \* failure retention; the hard expiry adds it to the retention end
    LeaseTime,      \* a claim's lease length
    MaxUnreadable,  \* bodies sent that never open
    MaxCrashes,     \* crashes that lose the handlers' replies in flight
    MaxRedirects    \* simultaneous extended-lease redirects in 'd'

ASSUME /\ N \in Nat \ {0} /\ M \in Nat
       /\ MaxAttempts \in Nat \ {0} /\ FreeReleases \in Nat
       /\ UnleaseLimit \in Nat \ {0} /\ MaxClock \in Nat
       /\ Retention \in Nat \ {0} /\ FailRetention \in Nat
       /\ LeaseTime \in Nat \ {0} /\ MaxUnreadable \in Nat /\ MaxCrashes \in Nat
       /\ MaxRedirects \in Nat

Offs == 0..(N-1)
Ids == 0..(N+M-1)
Inline(o) == o >= N
Min(a, b) == IF a <= b THEN a ELSE b
NoRow == [st |-> "none"]
NoKey == <<-1, -1>>
\* Lexicographic order on (time, id) keys: an inline id sorts after every
\* offset.
KeyLess(k1, k2) == k1[1] < k2[1] \/ (k1[1] = k2[1] /\ k1[2] < k2[2])

VARIABLES
    clock,      \* the queue's clock
    next,       \* the next offset a send takes
    nextInl,    \* inline ids given out (StateRow.next_inline_id)
    frontier,   \* StateRow.frontier
    kind,       \* "none" | "imm" | "sched" | "inl", by id (what the send was)
    avail,      \* availableAt: the send time, or the scheduled deliverAt
    unread,     \* the body never opens under the request's key
    page,       \* the page is stored: the row 'p', or in the message's own row
    skip, cancel, \* the markers 'p' and 'c' of the lane, as sets of offsets
    marks,      \* cleanup_markers
    aIdx,       \* the scheduled index 'a'
    cursor,     \* the scheduled cursor (cursor_at, cursor_off), or NoKey
    d,          \* what became of a taken message, by id: Leased ('l', keyed by
                \* `until`), Retrying or Failed ('d'), or NoRow
    redir,      \* the 'd' row of an extended lease: its generation and deadline
    qm, qb, fm, sm, \* queued_messages, queued_bytes, failed, scheduled
    outcome,    \* ghost: "none" until the message is resolved, then "ended"
                \* (acked, discarded, failure-expired), "cancelled" or "expired"
    leases,     \* ghost: leases taken of each body that never opens
    firsts,     \* ghost: first deliveries per offset
    inflight,   \* claim replies the handler has not yet acted on: <<o, gen>>
    tokens,     \* by id, the generation of the newest lease receipt the client
                \* received, 0 for none; it may hold every older one too
                \* (`FirstDeadlines` has the rest of a receipt)
    replayed,   \* ghost: a settle with a stale receipt changed a delivery
    unleaseBroke, \* ghost: an internal unlease touched releases or kept the attempt
    unreadSent, crashes,
    sealed,     \* the queue stream's sealed boundary (absorbed)
    prep,       \* the pages a claim's handler read below it (S3b §6.2)
    sealedLeased \* ghost: a lane lease was served from a sealed page

delivery == <<clock, next, nextInl, frontier, kind, avail, unread, page, skip,
              cancel, marks, aIdx, cursor, d, redir, qm, qb, fm, sm, outcome,
              leases, firsts, inflight, tokens, replayed, unleaseBroke,
              unreadSent, crashes>>
vars == <<delivery, sealed, prep, sealedLeased>>

RetentionEnd(o) == avail[o] + Retention
HardExpiry(o) == RetentionEnd(o) + FailRetention
Held(o) == d[o].st \in {"L", "R", "F"}
\* The lease row at the key (dl, o) (deliveries.rs nq_leased).
LeaseAt(o, dl) == d[o].st = "L" /\ d[o].until = dl

\* --- Mutation points (baseline definitions) --------------------------------
\* An extension writes where the lease went (deliveries.rs nq_extend).
ExtendRedirects(o, row) == [redir EXCEPT ![o] = [st |-> "X", gen |-> row.gen, until |-> row.until]]
\* Whether the page at the frontier is live (lane.rs at_frontier's last arm).
HeadLive(f) == f \notin skip /\ f \notin cancel /\ RetentionEnd(f) > clock
\* A cancel of an untaken immediate message marks it (admin.rs nq_cancel_one).
CancelMarks(o) == cancel \cup {o}
\* A scheduled send into the stream marks its offset for the frontier.
SkipMarks(o) == skip \cup {o}
\* A settle acts only on the lease its receipt names (settle.rs nq_lease_of):
\* the row at the receipt's deadline, else where the redirect says, of the
\* receipt's generation.
GenOK(o, g, dl) ==
    \/ LeaseAt(o, dl) /\ d[o].gen = g
    \/ redir[o].st = "X" /\ LeaseAt(o, redir[o].until) /\ d[o].gen = g
\* The first deadline a receipt of the generation `g` names beside it (keys.rs
\* Token): its lease's while that lease is open; for a stale generation on an
\* open lease, `d[o].until` witnesses `MutGenOK`; otherwise a single dummy value
\* suffices since neither `GenOK` nor `MutGenOK` can hold.
FirstDeadlines(o, g) ==
    IF d[o].st # "L" THEN {1}
    ELSE IF d[o].gen = g THEN {d[o].init}
    ELSE {d[o].until}
\* A lease of an inline message carries its page out of the entry it deletes.
LeaseCarriesPage(o) == page
\* An internal unlease leaves releases as they are.
UnleaseReleases(row) == row.rel
\* An internal unlease counts on the row.
UnleaseCounts(row) == row.iu + 1
\* The lane is served only at the frontier (lane.rs nq_lane_run).
LaneServes(o) == o = frontier

\* The committer holds the page at `o`, or a handler prepared it.
Available(o) == o >= sealed \/ o \in prep

TypeOK ==
    /\ clock \in 0..MaxClock /\ next \in 0..N /\ nextInl \in 0..M /\ frontier \in 0..N
    /\ kind \in [Ids -> {"none", "imm", "sched", "inl"}]
    /\ \A o \in Ids : kind[o] # "none" => (kind[o] = "inl" <=> Inline(o))
    /\ page \in [Ids -> BOOLEAN] /\ unread \in [Ids -> BOOLEAN]
    /\ skip \subseteq Offs /\ cancel \subseteq Offs /\ marks \in Nat
    /\ aIdx \subseteq Ids
    /\ outcome \in [Ids -> {"none", "ended", "cancelled", "expired"}]
    /\ sealed \in 0..next /\ prep \subseteq Offs

Init ==
    /\ clock = 0 /\ next = 0 /\ nextInl = 0 /\ frontier = 0
    /\ kind = [o \in Ids |-> "none"] /\ avail = [o \in Ids |-> 0]
    /\ unread = [o \in Ids |-> FALSE] /\ page = [o \in Ids |-> FALSE]
    /\ skip = {} /\ cancel = {} /\ marks = 0
    /\ aIdx = {} /\ cursor = NoKey
    /\ d = [o \in Ids |-> NoRow] /\ redir = [o \in Ids |-> NoRow]
    /\ qm = 0 /\ qb = 0 /\ fm = 0 /\ sm = 0
    /\ outcome = [o \in Ids |-> "none"]
    /\ leases = [o \in Ids |-> 0] /\ firsts = [o \in Ids |-> 0]
    /\ inflight = {} /\ tokens = [o \in Ids |-> 0]
    /\ replayed = FALSE /\ unleaseBroke = FALSE
    /\ unreadSent = 0 /\ crashes = 0
    /\ sealed = 0 /\ prep = {} /\ sealedLeased = FALSE

\* What a claim's handler and a client hold, and the ghosts of what they did:
\* most actions leave them.
Handler == <<leases, firsts, inflight, tokens, replayed, unleaseBroke, crashes>>

\* ---------------------------------------------------------------------------
\* Sends (send.rs).

SendImmediate(u) ==
    /\ next < N
    /\ u => unreadSent < MaxUnreadable
    /\ kind' = [kind EXCEPT ![next] = "imm"]
    /\ avail' = [avail EXCEPT ![next] = clock]
    /\ unread' = [unread EXCEPT ![next] = u]
    /\ page' = [page EXCEPT ![next] = TRUE]
    /\ next' = next + 1
    /\ qm' = qm + 1 /\ qb' = qb + 1
    /\ unreadSent' = IF u THEN unreadSent + 1 ELSE unreadSent
    /\ UNCHANGED <<clock, nextInl, frontier, skip, cancel, marks, aIdx, cursor, d,
                   redir, fm, sm, outcome>>
    /\ UNCHANGED Handler

\* A scheduled message whose page the stream holds.
SendScheduled(at) ==
    /\ next < N
    /\ at > clock /\ at <= MaxClock
    /\ kind' = [kind EXCEPT ![next] = "sched"]
    /\ avail' = [avail EXCEPT ![next] = at]
    /\ page' = [page EXCEPT ![next] = TRUE]
    /\ aIdx' = aIdx \cup {next}
    /\ skip' = SkipMarks(next) /\ marks' = marks + 1
    /\ next' = next + 1
    /\ qm' = qm + 1 /\ qb' = qb + 1 /\ sm' = sm + 1
    /\ UNCHANGED <<clock, nextInl, frontier, unread, cancel, cursor, d, redir, fm,
                   outcome, unreadSent>>
    /\ UNCHANGED Handler

\* A small one: its page rides in its entry, and the lane never meets it.
SendInline(at) ==
    /\ nextInl < M
    /\ at > clock /\ at <= MaxClock
    /\ LET o == N + nextInl IN
       /\ kind' = [kind EXCEPT ![o] = "inl"]
       /\ avail' = [avail EXCEPT ![o] = at]
       /\ page' = [page EXCEPT ![o] = TRUE]
       /\ aIdx' = aIdx \cup {o}
    /\ nextInl' = nextInl + 1
    /\ qm' = qm + 1 /\ qb' = qb + 1 /\ sm' = sm + 1
    /\ UNCHANGED <<clock, next, frontier, unread, skip, cancel, marks, cursor, d,
                   redir, fm, outcome, unreadSent>>
    /\ UNCHANGED Handler

\* ---------------------------------------------------------------------------
\* The frontier's step at a page it does not lease (claim.rs nq_frontier_step,
\* also the sweep's lane expiry, sweep.rs nq_sweep_lane).

LanePass ==
    /\ frontier < next
    /\ Available(frontier)
    /\ ~HeadLive(frontier)
    /\ LET f == frontier IN
       \/ /\ f \in skip
          /\ skip' = skip \ {f} /\ marks' = marks - 1
          /\ UNCHANGED <<cancel, qm, qb, outcome>>
       \/ /\ f \notin skip /\ f \in cancel
          /\ cancel' = cancel \ {f} /\ marks' = marks - 1
          /\ qb' = qb - 1
          /\ UNCHANGED <<skip, qm, outcome>>
       \/ /\ f \notin skip /\ f \notin cancel
          \* Untaken past its retention end: into the gap.
          /\ qm' = qm - 1 /\ qb' = qb - 1
          /\ outcome' = [outcome EXCEPT ![f] = "expired"]
          /\ UNCHANGED <<skip, cancel, marks>>
    /\ frontier' = frontier + 1
    /\ UNCHANGED <<clock, next, nextInl, kind, avail, unread, page, aIdx, cursor, d,
                   redir, fm, sm, unreadSent>>
    /\ UNCHANGED Handler

\* ---------------------------------------------------------------------------
\* Ending and failing a delivery (deliveries.rs).

\* The page of a message that ended: the stream's stays until its chunk goes
\* (TLA-047), an inline one goes with the row that carries it.
PageAfterEnd(o) == IF Inline(o) THEN [page EXCEPT ![o] = FALSE] ELSE page
\* A message sent for later counts as scheduled until it ends.
Scheduled(o) == IF kind[o] \in {"sched", "inl"} THEN 1 ELSE 0

\* End a message someone took: its rows go (nq_unindex, nq_end_message).
EndHeld(o, how) ==
    /\ d' = [d EXCEPT ![o] = NoRow] /\ redir' = [redir EXCEPT ![o] = NoRow]
    /\ page' = PageAfterEnd(o)
    /\ sm' = sm - Scheduled(o)
    /\ IF d[o].st = "F"
       THEN /\ fm' = fm - 1 /\ UNCHANGED <<qm, qb>>
       ELSE /\ qm' = qm - 1 /\ qb' = qb - 1 /\ UNCHANGED fm
    /\ outcome' = [outcome EXCEPT ![o] = how]

\* End a scheduled message nobody took (nq_end_scheduled).
EndScheduled(o, how) ==
    /\ aIdx' = aIdx \ {o}
    /\ page' = PageAfterEnd(o)
    /\ qm' = qm - 1 /\ qb' = qb - 1 /\ sm' = sm - 1
    /\ outcome' = [outcome EXCEPT ![o] = how]

\* A delivery fails (nq_fail): out of the queued gauges, into failed.  Its 'd'
\* row takes the place of an extended lease's, as a retry's does.
FailRow(o, row) ==
    /\ d' = [d EXCEPT ![o] = [row EXCEPT !.st = "F", !.until = 0, !.due = 0, !.init = 0,
                                         !.fexp = Min(clock + FailRetention, HardExpiry(o))]]
    /\ redir' = [redir EXCEPT ![o] = NoRow]
    /\ qm' = qm - 1 /\ qb' = qb - 1 /\ fm' = fm + 1

\* Due again at `due` (nq_retry_at).
RetryRow(o, row, due) ==
    /\ d' = [d EXCEPT ![o] = [row EXCEPT !.st = "R", !.due = due, !.until = 0, !.init = 0]]
    /\ redir' = [redir EXCEPT ![o] = NoRow]

\* The policy retry, or failure when the attempts or the cycle are spent
\* (nq_retry_or_fail, a one-tick backoff).
RetryOrFail(o, row) ==
    IF row.att >= MaxAttempts \/ clock >= row.cycle
    THEN FailRow(o, row)
    ELSE /\ RetryRow(o, row, Min(clock + 1, row.cycle))
         /\ UNCHANGED <<qm, qb, fm>>

\* ---------------------------------------------------------------------------
\* Claims (claim.rs).

DueRetries == {o \in Ids : d[o].st = "R" /\ d[o].due <= clock}
DueScheduled == {o \in aIdx : avail[o] <= clock /\ KeyLess(cursor, <<avail[o], o>>)
                              /\ d[o].st = "none"}
LaneHead == {o \in Offs : LaneServes(o) /\ o < next /\ Available(o) /\ HeadLive(o)}
KeyOf(o) == IF o \in DueRetries THEN <<d[o].due, o>> ELSE <<avail[o], o>>
Candidates == DueRetries \cup DueScheduled \cup LaneHead
Least(S) == CHOOSE o \in S : \A p \in S : p = o \/ KeyLess(KeyOf(o), KeyOf(p))

\* A new lease of `row`, its attempt counted, its generation moved on.
Leased(o, row) ==
    LET until == Min(clock + LeaseTime, HardExpiry(o)) IN
    [row EXCEPT !.st = "L", !.att = row.att + 1, !.gen = row.gen + 1, !.due = 0,
                !.until = until, !.init = until]
FirstRow(o) == [st |-> "none", att |-> 0, rel |-> 0, iu |-> 0, gen |-> 0, init |-> 0,
                until |-> 0, due |-> 0, fexp |-> 0, cycle |-> RetentionEnd(o)]

LeaseOut(o, row) ==
    LET lease == Leased(o, row) IN
    /\ d' = [d EXCEPT ![o] = lease]
    /\ leases' = IF unread[o] THEN [leases EXCEPT ![o] = @ + 1] ELSE leases
    /\ inflight' = inflight \cup {<<o, lease.gen>>}
    /\ UNCHANGED redir

Claim ==
    /\ Candidates # {}
    /\ LET o == Least(Candidates) IN
       \/ \* A due retry: failed instead at its cycle deadline.
          /\ o \in DueRetries
          /\ IF clock >= d[o].cycle
             THEN /\ FailRow(o, d[o])
                  /\ UNCHANGED <<leases, inflight>>
             ELSE /\ LeaseOut(o, d[o])
                  /\ UNCHANGED <<qm, qb, fm>>
          /\ UNCHANGED <<frontier, page, aIdx, cursor, sm, outcome, firsts>>
       \/ \* A due scheduled entry: the cursor passes it and it goes, its message
          \* leased, or expired into the gap.
          /\ o \in DueScheduled /\ o \notin DueRetries
          /\ cursor' = <<avail[o], o>>
          /\ IF RetentionEnd(o) <= clock
             THEN /\ EndScheduled(o, "expired")
                  /\ UNCHANGED <<d, redir, leases, firsts, inflight>>
             ELSE /\ LeaseOut(o, FirstRow(o))
                  /\ aIdx' = aIdx \ {o}
                  /\ page' = LeaseCarriesPage(o)
                  /\ firsts' = [firsts EXCEPT ![o] = @ + 1]
                  /\ UNCHANGED <<qm, qb, sm, outcome>>
          /\ UNCHANGED <<frontier, fm>>
       \/ \* The lane's live page at the frontier.
          /\ o \in LaneHead /\ o \notin DueRetries /\ o \notin DueScheduled
          /\ LeaseOut(o, FirstRow(o))
          /\ firsts' = [firsts EXCEPT ![o] = @ + 1]
          /\ frontier' = IF o + 1 > frontier THEN o + 1 ELSE frontier
          /\ UNCHANGED <<page, aIdx, cursor, qm, qb, fm, sm, outcome>>
    /\ UNCHANGED <<clock, next, nextInl, kind, avail, unread, skip, cancel, marks,
                   tokens, replayed, unleaseBroke, unreadSent, crashes>>

\* ---------------------------------------------------------------------------
\* The claim's handler (delivery.rs): each reply in flight is handed to the
\* client, failed alone as unreadable, or given back after a transient
\* failure.  A crash loses them all.

\* What no answer of a claim's handler touches.
Queue == <<clock, next, nextInl, frontier, kind, avail, unread, page, skip, cancel,
           marks, aIdx, cursor, sm, outcome, unreadSent>>

HandOut ==
    \E r \in inflight :
       /\ ~unread[r[1]]
       /\ tokens' = [tokens EXCEPT ![r[1]] = r[2]]
       /\ inflight' = inflight \ {r}
       /\ UNCHANGED Queue
       /\ UNCHANGED <<d, redir, qm, qb, fm, leases, firsts, replayed, unleaseBroke,
                      crashes>>

FailUnreadable ==
    \E r \in inflight : \E dl \in FirstDeadlines(r[1], r[2]) :
       /\ unread[r[1]]
       /\ inflight' = inflight \ {r}
       /\ IF GenOK(r[1], r[2], dl)
          THEN FailRow(r[1], d[r[1]])
          ELSE UNCHANGED <<d, redir, qm, qb, fm>>
       /\ UNCHANGED Queue
       /\ UNCHANGED <<leases, firsts, tokens, replayed, unleaseBroke, crashes>>

UnleaseInternal ==
    \E r \in inflight : \E dl \in FirstDeadlines(r[1], r[2]) :
       LET o == r[1] IN
       /\ inflight' = inflight \ {r}
       /\ IF GenOK(o, r[2], dl)
          THEN LET row == [d[o] EXCEPT !.iu = UnleaseCounts(d[o]),
                                       !.rel = UnleaseReleases(d[o])] IN
               /\ IF row.iu >= UnleaseLimit
                  THEN FailRow(o, row)
                  ELSE /\ RetryRow(o, [row EXCEPT !.att = row.att - 1], clock)
                       /\ UNCHANGED <<qm, qb, fm>>
               /\ unleaseBroke' = (unleaseBroke \/ d'[o].rel # d[o].rel
                                   \/ (d'[o].st = "R" /\ d'[o].att # d[o].att - 1))
          ELSE UNCHANGED <<d, redir, qm, qb, fm, unleaseBroke>>
       /\ UNCHANGED Queue
       /\ UNCHANGED <<leases, firsts, tokens, replayed, crashes>>

Crash ==
    /\ crashes < MaxCrashes /\ inflight # {}
    /\ inflight' = {}
    /\ crashes' = crashes + 1
    /\ UNCHANGED Queue
    /\ UNCHANGED <<d, redir, qm, qb, fm, leases, firsts, tokens, replayed, unleaseBroke>>

\* ---------------------------------------------------------------------------
\* Settles (settle.rs), with any receipt the client holds: a stale one is a
\* replay, which the generation check answers without a change.

SettleUnchanged == UNCHANGED <<clock, next, nextInl, frontier, kind, avail, unread,
                               skip, cancel, marks, aIdx, cursor, leases, firsts,
                               inflight, tokens, unleaseBroke, unreadSent, crashes>>

\* The ghost: a settle whose receipt is not the current lease changed it.
Replay(o, g) == replayed' = (replayed \/ d[o].gen # g)

Ack(t) ==
    LET o == t[1] IN
    /\ GenOK(o, t[2], t[3])
    /\ EndHeld(o, "ended")
    /\ Replay(o, t[2])
    /\ SettleUnchanged

Fail(t) ==
    LET o == t[1] IN
    /\ GenOK(o, t[2], t[3])
    /\ FailRow(o, d[o])
    /\ Replay(o, t[2])
    /\ UNCHANGED <<page, sm, outcome>>
    /\ SettleUnchanged

RetryNow(t) ==
    LET o == t[1] IN
    LET row == [d[o] EXCEPT !.rel = 0] IN
    /\ GenOK(o, t[2], t[3])
    /\ IF row.att >= MaxAttempts \/ clock + 1 > row.cycle
       THEN FailRow(o, row)
       ELSE /\ RetryRow(o, row, clock + 1) /\ UNCHANGED <<qm, qb, fm>>
    /\ Replay(o, t[2])
    /\ UNCHANGED <<page, sm, outcome>>
    /\ SettleUnchanged

Release(t) ==
    LET o == t[1] IN
    /\ GenOK(o, t[2], t[3])
    /\ IF d[o].rel < FreeReleases
       THEN /\ RetryRow(o, [d[o] EXCEPT !.att = @ - 1, !.rel = @ + 1],
                        Min(clock + 1, d[o].cycle))
            /\ UNCHANGED <<qm, qb, fm>>
       ELSE RetryOrFail(o, [d[o] EXCEPT !.rel = 0])
    /\ Replay(o, t[2])
    /\ UNCHANGED <<page, sm, outcome>>
    /\ SettleUnchanged

\* The lease row moves to its new deadline; the client's receipt still names
\* the first one, so the redirect says where it went (nq_extend).
Extend(t) ==
    LET o == t[1] IN
    LET row == [d[o] EXCEPT !.until = Min(clock + LeaseTime, HardExpiry(o))] IN
    /\ GenOK(o, t[2], t[3])
    /\ clock <= d[o].until
    /\ redir[o].st = "X" \/ Cardinality({p \in Ids : redir[p].st = "X"}) < MaxRedirects
    /\ redir[o] # [st |-> "X", gen |-> row.gen, until |-> row.until]
    /\ d' = [d EXCEPT ![o] = row]
    /\ redir' = ExtendRedirects(o, row)
    /\ Replay(o, t[2])
    /\ UNCHANGED <<page, sm, outcome, qm, qb, fm>>
    /\ SettleUnchanged

\* Discard a failed delivery (§5.7): it ends.
Discard(o) ==
    /\ d[o].st = "F"
    /\ EndHeld(o, "ended")
    /\ UNCHANGED <<clock, next, nextInl, frontier, kind, avail, unread, skip, cancel,
                   marks, aIdx, cursor, unreadSent>>
    /\ UNCHANGED Handler

\* ---------------------------------------------------------------------------
\* Cancel (admin.rs nq_cancel_one): a held or failed delivery ends; an
\* untaken scheduled message ends, its marker left for the frontier; an
\* untaken immediate one at or past the frontier is marked for it, which
\* passes it with its bytes.

Cancel(o) ==
    /\ kind[o] # "none" /\ outcome[o] = "none"
    /\ \/ /\ Held(o)
          /\ EndHeld(o, "cancelled")
          /\ UNCHANGED <<cancel, marks, aIdx>>
       \/ /\ ~Held(o) /\ o \in aIdx
          /\ EndScheduled(o, "cancelled")
          /\ UNCHANGED <<d, redir, fm, cancel, marks>>
       \/ /\ ~Held(o) /\ kind[o] = "imm"
          /\ o >= frontier /\ o \notin skip /\ o \notin cancel
          /\ cancel' = CancelMarks(o) /\ marks' = marks + 1
          /\ qm' = qm - 1
          /\ outcome' = [outcome EXCEPT ![o] = "cancelled"]
          /\ UNCHANGED <<d, redir, fm, sm, qb, aIdx, page>>
    /\ UNCHANGED <<clock, next, nextInl, frontier, kind, avail, unread, skip, cursor,
                   unreadSent>>
    /\ UNCHANGED Handler

\* ---------------------------------------------------------------------------
\* Sweeps (sweep.rs).

SweepLease(o) ==
    /\ d[o].st = "L" /\ d[o].until <= clock
    /\ RetryOrFail(o, [d[o] EXCEPT !.rel = 0])
    /\ UNCHANGED Queue
    /\ UNCHANGED Handler

SweepRetry(o) ==
    /\ d[o].st = "R" /\ clock >= d[o].cycle
    /\ FailRow(o, d[o])
    /\ UNCHANGED Queue
    /\ UNCHANGED Handler

\* The scheduled cursor's next entry, untaken past retention, into the gap.
ExpireScheduled ==
    LET S == {o \in aIdx : KeyLess(cursor, <<avail[o], o>>)} IN
    /\ S # {}
    /\ LET o == CHOOSE x \in S : \A p \in S : p = x \/ KeyLess(<<avail[x], x>>, <<avail[p], p>>) IN
       /\ RetentionEnd(o) <= clock
       /\ cursor' = <<avail[o], o>>
       /\ EndScheduled(o, "expired")
    /\ UNCHANGED <<clock, next, nextInl, frontier, kind, avail, unread, skip, cancel,
                   marks, d, redir, fm, unreadSent>>
    /\ UNCHANGED Handler

ExpireFailure(o) ==
    /\ d[o].st = "F" /\ d[o].fexp <= clock
    /\ EndHeld(o, "ended")
    /\ UNCHANGED <<clock, next, nextInl, frontier, kind, avail, unread, skip, cancel,
                   marks, aIdx, cursor, unreadSent>>
    /\ UNCHANGED Handler

\* ---------------------------------------------------------------------------
\* Part 2: the sealer and the handler's preparation (S3b-DESIGN §6.2).

\* A seal takes the pages from the boundary up to some later offset.
Seal ==
    /\ sealed < next
    /\ \E s \in (sealed + 1)..next : sealed' = s
    /\ UNCHANGED <<delivery, prep, sealedLeased>>

\* A claim's (or a sweep's) handler reads the sealed pages from the stored
\* frontier on, up to the boundary or fewer (its byte budget).
Prepare ==
    /\ \E c \in frontier..(IF sealed > frontier THEN sealed ELSE frontier) :
          prep' = {o \in Offs : frontier <= o /\ o < c}
    /\ UNCHANGED <<delivery, sealed, sealedLeased>>

Tick ==
    /\ clock < MaxClock
    /\ clock' = clock + 1
    /\ UNCHANGED <<next, nextInl, frontier, kind, avail, unread, page, skip, cancel,
                   marks, aIdx, cursor, d, redir, qm, qb, fm, sm, outcome, unreadSent,
                   sealed, prep, sealedLeased>>
    /\ UNCHANGED Handler

DeliveryStep ==
    \/ \E u \in BOOLEAN : SendImmediate(u)
    \/ \E at \in 1..MaxClock : SendScheduled(at) \/ SendInline(at)
    \/ LanePass
    \/ Claim
    \/ HandOut \/ FailUnreadable \/ UnleaseInternal \/ Crash
    \/ \E o \in Ids : \E g \in 1..tokens[o] : \E dl \in FirstDeadlines(o, g) :
          /\ GenOK(o, g, dl)
          /\ LET t == <<o, g, dl>> IN
             Ack(t) \/ Fail(t) \/ RetryNow(t) \/ Release(t) \/ Extend(t)
    \/ \E o \in Ids : Discard(o) \/ Cancel(o) \/ SweepLease(o) \/ SweepRetry(o)
                      \/ ExpireFailure(o)
    \/ ExpireScheduled

\* A lane lease served below the boundary came from a prepared page.
SealedLease == \E o \in 0..(sealed - 1) : firsts'[o] > firsts[o] /\ kind[o] = "imm"

Next ==
    \/ /\ DeliveryStep
       /\ UNCHANGED <<sealed, prep>>
       /\ sealedLeased' = (sealedLeased \/ SealedLease)
    \/ Seal
    \/ Prepare
    \/ Tick

Spec == Init /\ [][Next]_vars

\* Bounds the state space where a control lets leases repeat without end.
LeaseBound == \A o \in Ids : leases[o] <= MaxAttempts + UnleaseLimit + 1

\* ---------------------------------------------------------------------------
\* Invariants (S3b-DESIGN §4.2, §11.1).

Unresolved == {o \in Ids : kind[o] # "none" /\ outcome[o] = "none"}
FailedSet == {o \in Ids : d[o].st = "F"}

\* Every unresolved message is still deliverable or held, and its body is
\* stored.
NoMessageLost ==
    \A o \in Unresolved :
       /\ page[o]
       /\ \/ Held(o)
          \/ o \in aIdx
          \/ (kind[o] = "imm" /\ o >= frontier)

\* I1: the frontier never passes the next send.
NoSendAtOrBelowFrontier == frontier <= next

ReplayedSettleChangesNothing == ~replayed

\* No lease or failure outlives the message's hard expiry.
NothingOutlivesHardExpiry ==
    \A o \in Ids :
       /\ d[o].st = "L" => d[o].until <= HardExpiry(o)
       /\ d[o].st = "F" => d[o].fexp <= HardExpiry(o)

\* I3: every immediate offset below the frontier was leased, cancelled or
\* expired, and an expired one is past its retention end (the clock only
\* moves on, so it was then too).
FrontierNeverPassesALiveImmediate ==
    \A o \in 0..(frontier-1) :
       kind[o] = "imm" =>
          \/ firsts[o] >= 1
          \/ outcome[o] = "cancelled"
          \/ (outcome[o] = "expired" /\ RetentionEnd(o) <= clock)

\* I4: a cancelled message is never leased, and is leased at most once first.
CancelledNeverLeased ==
    \A o \in Ids :
       /\ firsts[o] <= 1
       /\ outcome[o] = "cancelled" => d[o].st = "none"
       /\ outcome[o] = "cancelled" /\ kind[o] = "imm" /\ firsts[o] = 0 =>
             \/ o \in cancel
             \/ o < frontier

UnleaseKeepsBudgets == ~unleaseBroke

\* A message sent for later is never delivered before its time.
NothingLeasedEarly == \A o \in Ids : firsts[o] >= 1 => avail[o] <= clock

\* I7 (amended, F8).
AccountingExact ==
    /\ qm = Cardinality(Unresolved \ FailedSet)
    /\ qb = qm + Cardinality(cancel)
    /\ fm = Cardinality(FailedSet)
    /\ sm = Cardinality({o \in Unresolved : Scheduled(o) = 1})

\* I6: a marker names an offset the frontier has yet to pass, and the state
\* row counts them all, so a queue that counts none reads none.
MarkersAboveFrontier ==
    /\ \A o \in skip \cup cancel : o >= frontier /\ o < next
    /\ skip \cap cancel = {}
    /\ marks = Cardinality(skip) + Cardinality(cancel)

\* A message's rows are of one state: an entry, or a lease, or a retry or a
\* failure; an extended lease's second row names that lease.
RowsOfOneState ==
    \A o \in Ids :
       /\ o \in aIdx => d[o].st = "none"
       /\ redir[o].st = "X" => /\ LeaseAt(o, redir[o].until)
                                /\ redir[o].gen = d[o].gen

\* The receipt of the lease a claim gave out finds it wherever it is now.
ReceiptFindsItsLease ==
    \A o \in Ids : d[o].st = "L" => GenOK(o, d[o].gen, d[o].init)

\* I9 as a bound: a body that never opens is leased at most MaxAttempts +
\* UnleaseLimit times before it is failed.
PoisonBounded ==
    \A o \in Ids : unread[o] => leases[o] <= MaxAttempts + UnleaseLimit

\* ---------------------------------------------------------------------------
\* Witnesses: each must be violated, showing the behaviour is reachable.

Witness_UnreadableFailed == ~\E o \in Ids : unread[o] /\ d[o].st = "F"
Witness_UnleasedThenFailed == ~\E o \in Ids : d[o].st = "F" /\ d[o].iu >= UnleaseLimit
Witness_CancelledPassed == ~\E o \in Ids : outcome[o] = "cancelled" /\ kind[o] = "imm"
                                           /\ o < frontier /\ firsts[o] = 0
Witness_ExpiredIntoGap == ~\E o \in Ids : outcome[o] = "expired" /\ kind[o] = "imm"
Witness_ScheduledLeasedAndPassed ==
    ~\E o \in Ids : kind[o] = "sched" /\ d[o].st = "L" /\ o < frontier
Witness_StaleReceiptHeld ==
    ~\E o \in Ids : tokens[o] > 0 /\ d[o].st = "L" /\ d[o].gen # tokens[o]
Witness_LeaseMoved == ~\E o \in Ids : d[o].st = "L" /\ d[o].until # d[o].init
Witness_InlineRetried == ~\E o \in Ids : kind[o] = "inl" /\ d[o].st = "R"
Witness_SealedPageLeased == ~sealedLeased

\* The premise of the checks' deadlock_check: false (README): below
\* MaxClock time can always move, through `Tick`, a bare disjunct of `Next`.
\* A guard added to `Tick` breaks it.
TickEnabled == clock < MaxClock => ENABLED Tick
=============================================================================
