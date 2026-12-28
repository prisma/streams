# Native queue models (group `queue`): TLA-046, TLA-047

A native queue's delivery on its stream's pages and in its own rows (S3b part
1 and part 2 step 1,
`~/.streams-k2/analysis/tuning-2026-11-03/S3b-DESIGN.md` §4-§6, §11.1; layout
11's rows, `docs/QUEUES-DESIGN.md` §5). Each
result is a bounded model check of the recorded instance under the recorded
assumptions; the model does not prove that the Rust code refines it.

## TLA-046: `QueueDelivery.tla`

| Model | Code |
|---|---|
| one action = one durable group; `Crash` loses the handlers' replies | `commit_plan.rs` `DurableEffects::native_acks` (ASM-QUEUE-REPLY-DURABLE) |
| an id: Lane 0 below `N`, Lane 1 from it on | a stream offset; a small scheduled message's id, `keys.rs` `INLINE_BIT` with `StateRow.next_inline_id` |
| `SendImmediate`, `SendScheduled` (`SkipMarks`, point 4), `SendInline` | `shard/transaction/native_queue/send.rs` (the page, the marker `'p'`, the entry `'a'` with or without its page) |
| `frontier`, `skip`, `cancel`, `marks` | `StateRow.frontier`; the marker rows `'p'` and `'c'` (`lane.rs` `nq_mark`, `nq_unmark`); `StateRow.cleanup_markers` |
| `d` (Leased, Retrying, Failed), `redir` | `native_queue/delivery.rs`: a lease's one row `'l'` at its deadline, a retrying or failed delivery's `'d'`, an extended lease's redirect under its id |
| `LanePass` (`HeadLive`, mutation point 2) | `native_queue/frontier.rs` `at_frontier` (KANI-110); `claim.rs` `nq_frontier_step`; `sweep.rs` `nq_sweep_lane` |
| `Claim`: the least-keyed due candidate | `claim.rs` `nq_candidates`, `nq_claim_lane`, `nq_claim_scheduled` (the entry goes, `LeaseCarriesPage`, point 9), `nq_claim_retry` |
| `HandOut`, `FailUnreadable`, `UnleaseInternal` (`UnleaseReleases`, `UnleaseCounts`, points 6 and 8) | `application/queues/delivery.rs`; `settle.rs` `SettleKind::Unreadable`, `nq_unlease` |
| `Ack`, `Fail`, `RetryNow`, `Release`, `Extend` (`GenOK`, point 5; `ExtendRedirects`, point 1) | `settle.rs` `nq_lease_of`, `nq_settle_one`, `nq_end_lease`, `nq_retry_or_fail`; `deliveries.rs` `nq_extend` |
| `Cancel` (`CancelMarks`, point 3) | `admin.rs` `nq_cancel_one` |
| `SweepLease`, `SweepRetry`, `ExpireScheduled`, `ExpireFailure`, `Discard` | `sweep.rs`; `deliveries.rs` `nq_end_message`, `nq_fail` |
| `Seal`, `sealed` | `shard/seal/steps.rs` (queue streams sealed like streams), the tail's `absorbed` |
| `Prepare`, `prep`, `Available` | `shard/native_queue_submit/prepare.rs` `prepare_queue_pages` (from the stored frontier); `application/queues/delivery.rs` `prepare_lane`; `queue_maintenance.rs` `sweep_queue` |
| `LaneHead`, `LanePass` at `LaneServes` (point 7) | `lane.rs` `nq_lane_run`: prepared below the boundary, then local, gap-free; `claim.rs` `nq_claim_lane` serves only `page.offset == frontier` |

A body is one byte, so `queued_bytes` and `queued_messages` differ by the
cancelled untaken messages the frontier has not passed (I7 as amended).
The client keeps every receipt it got. A receipt names a generation and the
lease's first deadline (`keys.rs` `Token`); an ended lease's may name any
(`FirstDeadlines`), so a stale receipt is tried at every place a lease can be.
A lease is found at its receipt's deadline, or where the redirect under its id
says (`ReceiptFindsItsLease`), and every message's rows are of one state
(`RowsOfOneState`). An inline message's page rides in its rows alone, so
`NoMessageLost` asks that each move carries it; the stream's pages stay
(`PageAfterEnd`; TLA-047 reclaims them). The stream is sealed at any boundary
up to the next send, and a handler prepares the sealed pages from the
frontier of its time; the window is reused at any later frontier, so a
stale one is checked too. Control 7 serves a prepared page behind the
frontier; the witness `SealedPageLeased` shows a lease served from a
prepared page. I9 (PoisonBounded) is checked as its bound, a body that
never opens is leased at most `MaxAttempts + UnleaseLimit` times, not as a
liveness property.

The clock is bounded, so every run ends where only time could move: `Tick`
is a bare disjunct of `Next` whose only guard is `clock < MaxClock`, and
the three baselines check that as the invariant `TickEnabled` (`clock <
MaxClock => ENABLED Tick`), so a guard added to `Tick` fails them. A
handler's `Prepare` is enabled in every state, so no state is ever a
deadlock. The checks are safety only and run with TLC's deadlock check
off (`deadlock_check: false`, as TLA-045 and TLA-048 do): TLC's deadlock
check could not detect a stuck delivery in this model whether on or off;
TLA-046 makes no claim that a message is eventually delivered or a lease
eventually ended, and I9 is checked as its bound.

Configurations: `small` (2 offsets, one unreadable body, one crash), `lanes`
(2 offsets and one inline id, a shorter clock, no unreadable body or crash),
`expanded` (3 offsets, otherwise as `lanes`). The design's 6 offsets did not converge: 3 offsets with clock 0..3
passed 18 million distinct states at depth 18 in 9 minutes with the queue
still growing.

## TLA-047: `QueueReclamation.tla`

A native queue's sealed chunks given back (S3b part 2 step 3,
S3b-DESIGN §4.3, §5.9, §7.3, §7.4, §11.2).

| Model | Code |
|---|---|
| `Seal` (a new object per seal; `Shared` objects also hold another stream's chunk) | `shard/seal/steps.rs`; `transaction/seal.rs` `stage_seal_hint` |
| `Step`, `Resolve`, `Delete`: the needed set shrinks; `Hint` | the committer's queue operations; `transaction/native_queue/hints.rs` `nq_flush_hints` |
| `TrimStart` (the durable frontier first), `TrimCheck` (every reference from one snapshot, `LeasesReadFirst` point 7; `Unreferenced` point 1), `TrimCommit` (`CursorAfter` point 10) | `shard/seal/queue_refs.rs` `queue_refs`, `first_in`; `shard/seal/gc/trim.rs` `trim_pass`, `trim_queue` (`Examined`, `Retired`: the walk from the prefix), `stage_trim_rows` |
| `PurgeRequest` (`RequestKeepsPrefix` point 8), `PurgeStep` (`PurgeActsOn` point 3), `PurgeOnTrimming` | `gc/purge.rs` `request_purge` (Trimming → Requested, prefix kept), `purge_due`, `purge_stream_at` |
| `ReclaimRows`, `ReclaimDecrement` | `gc/purge.rs` `reclaim_locked`: the row deletes, then the chunks from the prefix on |
| `SendScheduled` (a scheduled message's row references its page; `Unreferenced` point 2 counts taken messages only), `Move` | `queue_refs.rs` (the rows `'m'`, `'l'` and `'d'`), `transaction/native_queue/deliveries.rs` (each transition one batch) |
| `SkipSeal` | `shard/seal/queue_skip.rs` `resolved_queue_prefix` (the same references) |
| `Fold`, `Recount` (`EntryDropped` point 6) | `seal/fold.rs` `kept_entries` (the folds and merges); `topology/sentinel.rs` `child_counts` (the split's seed) |
| `Consolidate` (`QueueChunksMove` point 4) | `gc/clean.rs` (`copy_inputs`: a queue's chunks stay apart in a copy); until layout 10 a read's consolidation, which offered no queue chunk |
| `CleanGather`, `CleanCommit` (`StillLive` point 9), `CleanAbandon` | `gc/clean.rs`: the copy's PUT outside `refs` from the live set `counted_entries` gives; under `refs`, `still_live` reads it again before `commit_copy`; a queue's chunks never joined (`copy_inputs`) |
| `ReadStart`/`ReadEnd`, `Collect`, `Crash` | sealed reads' pins (`gc::pin`); the collector; a lost pass |

One chunk per offset: a queue's chunks tile its offsets and never join, so
what the trim released is the offsets below `reclaimed`. A pass walks from
there and stops at the first chunk that must stay (`Retired`); one past it that
nothing needs any more waits, with no hint of its own. The trim and the purge exclude
each other through `refs`; the committer runs beside both. Point 5,
`FrontierAtCommit`, moves the frontier read after the references. A reference
moves between rows while its message lives, so the pass reads them all from one
snapshot: point 7, `LeasesReadFirst`, reads the leases before the other rows,
and a message claimed again in between is in neither.

The index (`idx`) holds an entry for each sealed chunk. The folds drop the
released ones, and a split's seed recounts each object from the entries;
both use one view, `EntryDropped` (`kept_entries`): the prefix, in every `'H'`
state, because a purge request keeps it. A split may run between the purge's
passes. Two controls break the view:
- point 6 ignores the prefix, so the recount counts a chunk the trim gave back;
- its by-state variant reads it only while Trimming, so a split between
  the purge's request and its reclaim counts the chunk again.

Point 8 starts the prefix over at the purge's request: every chunk the trim
gave back counts as unreleased again, and the reclaim would decrement it a
second time (RefcountExact).

Point 4 lets a consolidation move a queue's chunk into a new object and
count the old one down without reading `'H'`. The cleaner copies a live queue
chunk into a new object only if it still counts when it commits, read again
under `refs` (a live queue, its `'H'` row); point 9 reads the state again but
not the prefix, so a chunk the trim released meanwhile is moved and its old
object counted down twice (RefcountExact).

TLA-047 checks deadlock with `Settled` as its only legitimate end: the queue
deleted and purged, no trim or cleaner pass and no read in flight, nothing
left to collect. A finished run stops there by
`Terminated`; nothing in this model moves on its own, unlike TLA-046's
clock, so TLC's deadlock check stays on and reports any other state with
no step. Control 11 disables the purge's last step: the run stops in the
reclaim, which is not `Settled`, and `NoStuck` (the deadlock check as an
invariant, `ENABLED Next \/ Settled`, since a negative control is recorded
by the property it violates) reports it, so `Terminated` masks no stuck
state.

EveryHintHandled is checked as a safety property, not as liveness: the first
chunk not released, once it is no longer needed, is named by a hint after the
cursor, or by one the pass in progress took. The chunks after it wait for it, and
the walk its hint starts takes them.

Configurations:
- `small`: 3 offsets, object 1 shared, one hint and two chunks a pass, one
  read, one crash; scheduled sends, folds, the recount, the consolidation
  point and the cleaner, with room for one copy (`Rich`).
- `moves`: small's bounds without reads; references moving between their rows
  (`Moves`).
- `clean`: small's bounds without reads or crashes; the cleaner's copies
  (`Cleaner`) beside scheduled sends, folds and the recount.
- `expanded`: 4 offsets, object 2 shared, two hints a pass, no crash;
  immediate sends only.

Hint ids are bounded by the `HintBound` constraint.
