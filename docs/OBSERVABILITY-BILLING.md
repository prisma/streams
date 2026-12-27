# Prisma Streams billing, usage, telemetry, and observability

**Status:** APPROVED (2026-08-06). This document is the NORMATIVE DESIGN — target semantics and invariants. Implementation state, per-item gates, and campaign results live in [OBSERVABILITY-BILLING-STATUS.md](./OBSERVABILITY-BILLING-STATUS.md); where this document and the status matrix disagree about what exists today, the status matrix wins.  
**Target:** pre-launch hard cutover; no compatibility work for `_billing`, `__metrics__`, or their schemas  
**Scope:** monthly billing per container, customer usage dashboards, fleet and storage observability, durable operational event history, alerting, and telemetry-pipeline self-monitoring

---

## 0. Executive decision

Prisma Streams will have **four distinct telemetry planes**, each with a single job:

1. **Billing state in the data plane** — exact, durable ingest and stored-bytes counters, one row a container in each shard log (edge change #315; one a segment before), updated in the same shard `WriteBatch` as the records they count.
2. **The immutable usage ledger** — `_usage`, an internal total-order Durable Stream containing idempotent usage snapshots and read-delivery deltas.
3. **The usage rollup store** — one partitioned SlateDB materialization that maintains current and monthly usage by container; dashboard lookups are point reads, not ledger scans.
4. **Operational telemetry** — `_ops_events` for durable typed events and `_ops_metrics` for low-cardinality numeric series, with a separate operational rollup database and alert evaluator.

The current `_billing` emitter and `__metrics__` flusher are removed. Rate limiting, live debug counters, customer billing, and operational metrics are not treated as the same data structure.

### Guarantees

- **Committed ingest and retained-storage usage are exact and restart-safe.**
- **Read usage is never deliberately dropped or aggregated without container attribution.** It is durably emitted in idempotent batches. An abrupt process loss may undercount at most one configured active flush interval; the default target is 10 seconds. It never re-bills after restart.
- **The container is the billing identity.** No figure is kept for a stream, its name or its incarnation (edge change #315).
- **Internal fan-out, retries, compaction, WAL copies, and telemetry traffic are never customer-billed.**
- **No per-stream object is rewritten every telemetry tick.** Rollup updates are batched through SlateDB.
- **Operational transitions are journaled by deterministic event ID.** CAS-backed transitions use a durable outbox or a reconciled state version, rather than ephemeral process logs alone.

---

## 1. Requirements

### 1.1 Billing

For each container and UTC calendar month, derive:

- committed ingest payload bytes;
- committed ingest record count;
- externally delivered read payload bytes;
- externally delivered record count and operation counts;
- retained canonical storage byte-seconds, convertible to GB-months;
- optional informational dimensions such as requests, queue operations, wire bytes, compression ratio, and logical fork view size.

Invoices and customer dashboards must be derived from durable stored telemetry, not from process-lifetime counters.

### 1.2 Customer lookup

A customer query for one container and one month must require:

- one authenticated API call;
- one rollup point read in the common case;
- no scan of `_usage`;
- no scan of every interval in the month;
- no external hash-to-name join maintained by the customer.

### 1.3 Operations

Operators must be able to answer both:

- **What is happening now?**
- **What happened yesterday, and why?**

This includes:

- stream split and merge history;
- shard ownership changes and rebalancing;
- desired fleet-count changes and their reasons;
- instance live/dark/replacement events;
- fencing, engine opens/closes, stale routing, and replay rates;
- append/read latency, store latency, queueing, saturation, memory, and background-work lag;
- telemetry, billing-ledger, and rollup health;
- SLO breaches and alert resolution history.

---

## 2. Non-goals and explicit trade-offs

### 2.1 No compatibility layer

This is a clean pre-launch switch:

- delete `__metrics__` and its flusher;
- replace `_billing` with `_usage`;
- use fresh internal namespaces and schema version 1;
- do not dual-write old and new formats;
- do not build historical decoders or migration jobs.

### 2.2 Billing is not physical object-store cost allocation

Customer storage billing uses a stable, attributable definition of retained stream data. It does not attempt to assign transient WAL, compaction, manifest, cache, or replica overhead to individual streams.

Physical COGS remains an operational/cost metric by cell, shard, and object class.

### 2.3 Read metering accuracy

Exact synchronous read metering would require waiting for a durable telemetry write before or during every customer response, adding object-store latency and request cost to reads.

The chosen posture is:

- active read deltas flush at the first drain round after their window is 10 seconds old (every 16 s in steady state at the default 8 s drain cadence, at most 18 s), earlier by size/cardinality thresholds;
- graceful shutdown seals the active read window and waits up to min(one drain cadence, 5 s) (`TELEMETRY_DRAIN_SECS` is 8 s by default, so 5 s; edge change #122) for the final batch to reach the spool and the ledger;
- a hard process loss can undercount only the unflushed active interval: at most the 10 s flush interval plus one drain cadence;
- source epochs and batch sequences prevent overbilling after restart;
- the system exposes estimated unflushed read bytes and maximum possible loss.

If finance later requires zero-loss read metering, that is a separate product/cost decision requiring a synchronous durable read-receipt path.

---

## 3. Identity model

Every billing and customer-usage row carries explicit identity. No identity is inferred from a stream-name prefix.

```rust
struct BillingIdentity {
    container_id: ContainerId,
}
```

Ingest and storage also name the shard log that counted them, by its home in
the cell's topology (no two logs share one), and reads their source:

```rust
struct MeterSource {
    cell_id: String,
    region: String,
    instance_id: String,
    boot_id: Uuid,
}
```

### 3.1 Recreation semantics

A stream has no usage of its own, so deleting and recreating `orders` changes only what its container owns: the deleted incarnation's stored bytes are the container's until its purge, the new one's from its first append.

- Replacing a dead incarnation (deleted, or expired while idle) never leaves its storage billing for ever. Before the conditional write that replaces its descriptor, the recreation records a closure debt for it (`registry/v5/replaced/…`, `src/registry/replaced.rs`): the replaced descriptor and the persisted instant it closed at (its deletion stamp, else its expiry; a later writer's later instant wins). Each instance's billing sweep settles the debts after the tombstone walk (`src/billing/replaced.rs`): once the name holds another incarnation, every segment it owns is asked to purge from that instant and marked settled; a segment on a shard the ring gives to another instance is skipped, never waited on, and that instance's sweep settles it; the last settlement removes the debt. A debt whose incarnation is still stored is judged by the stored descriptor: live or retained for its forks, the recreation lost to a renewal and the debt is dropped; dead, the walk purges it on the instance that owns its shard (every instance walks the whole registry and skips, never stops at, a shard another instance owns). Fork-retained incarnations are never replaced, so their storage is never given back this way.

### 3.2 Tenant boundary

The tenant boundary is the container: an explicit `container_id`, supplied by the control plane or authenticated token context and persisted in the descriptor. Usage records no workspace or account (edge #253): a container id is unique, minted by the control plane, and Console maps a container to its project and workspace, keeping the link history that splits an invoice across a move.

A stream naming convention is not a tenant boundary.

---

## 4. Billable dimensions

### 4.1 Ingest

**Billable ingest bytes** are the sum of committed customer record payload bytes:

- after batch-envelope parsing;
- before compression and encryption;
- excluding HTTP headers, JSON-array brackets, commas, SSE framing, and internal metadata;
- counted only for non-duplicate records that become durable;
- counted for initial create content and final seal content;
- not counted for rejected, timed-out-but-uncommitted, or producer-duplicate requests.

```text
ingest_payload_bytes
committed_records
```

Keep `request_wire_bytes` as an operational metric, not the billing basis.

### 4.2 Reads

**Billable read bytes** are the sum of customer payload bytes externally delivered:

- product reads;
- raw Durable Streams reads;
- split-lineage pages;
- scans;
- SSE/subscription chunks;
- consumer deliveries, including redelivery;
- fork reads, attributed to the fork resource requested.

They exclude:

- response framing and headers;
- cursor/control JSON;
- Base64/SSE expansion;
- internal peer relays;
- retries between router and owners;
- HEAD responses and empty long-poll responses.

Zero-byte reads have zero data-read charge, while `read_operations` still records the operation.

Internal relays return an internal payload-byte count; the public request coordinator meters exactly once. Internal endpoints never increment customer usage.

### 4.3 Stored data

The billable storage gauge is:

```text
owned_canonical_frame_bytes
```

Definition:

- encrypted canonical record-frame bytes;
- counted once per record;
- independent of whether the record currently lives in the shard log's unsealed pages or a sealed segment object;
- unchanged by sealing, compaction, WAL deletion, or cache state;
- given back when the stream's incarnation is purged (`shard::seal::gc::purge`), in the same `WriteBatch` that deletes its tail: 10 minutes after it was deleted, replaced, or made a tombstone for its expiry. Until then the bytes are still stored; they bill, and count against `STORED_BYTES_LIMIT` (edge change #315; the gauge closed at the deletion or the expiry before).

Do not use total bucket bytes or temporary physical amplification as the customer billing dimension.

### 4.4 Forks

Fork behavior is explicit:

- inherited prefix bytes remain owned and billed to the source incarnation;
- a fork is billed for bytes appended to its own suffix;
- a source its forks still read, deleted or expired, is not purged, so its bytes stay the container's until the last of them is gone (edge change #315: an expired source stopped billing at its expiry before);

This avoids double-billing copy-on-write data while preserving cost attribution.

### 4.5 Non-priced dimensions retained for product and operations

```text
append_requests
read_operations
read_records
watch_operations
producer_duplicates
rejected_requests_by_code
request_wire_bytes
response_wire_bytes
compression_ratio
```

These may support future packaging, abuse detection, and support investigations but are not required invoice dimensions in v1.

### 4.6 Queue operations

A project is billed for its native queues in queue operations and in nothing
else: what a queue stores, sends and returns is no ingest, read or storage of
§4.1-§4.3 (edge change #325). An operation is 64 KiB, or part of it, of one
message as it is stored (its sealed page, encrypted and compressed), each time
the message is

- **written**: each new message of a send, a batch or a republish; a duplicate
  is none;
- **returned**: each message of a claim, a `failed` or `pending` page or a
  `GET` by id, and each message a republish reads; a message whose envelope
  will not open is none in a claim, which does not return it;
- **ended**: by an `ack` or a `discard`, a cancel, a discard of a failed
  message, or its expiry unread or failed. One message ends once.

So a message of up to 64 KiB sent, claimed and acked is 3 operations, and a
retry adds 1. An empty claim, a settle that ends nothing (`retry`, `extend`,
`release`, `fail`, a stale or expired token), a redrive, a refused request, the
queue's own requests (create, update, delete, stats, list, pause, resume,
wake-up) and the messages a deleted queue still held are none.

- A request's operations are metered once what they counted is durable or in
  its answer. The settles of a claim that is then refused stand, and count.
- An untaken message a cancel names ends where the queue's frontier passes it:
  the committer does not know the size of a page it no longer holds, so its
  operation is counted by the claim or the sweep that passes it.
- The sweep ends messages no request asks about. Its shard notes their
  operations by the container digest in the queue's rows, in memory
  (`shard::layout::swept_ops`); each usage drain names the project, from the
  requests this instance metered or else from one listing of the catalog's
  containers, and meters them (`billing::queue_ops`). A store that fails leaves
  them noted. A process that dies, or a shard that moves away, before the next
  drain (8 s) loses them: never billed twice, at most once.

---

## 5. Metering coverage matrix

| operation | ingest bytes | read bytes | storage gauge | ops count |
|---|---:|---:|---:|---:|
| single append | committed payload | — | + canonical frame bytes | append |
| appendMany | committed payload sum | — | + canonical frame bytes | append |
| duplicate append | 0 | — | 0 | duplicate |
| create with initial content | committed payload | — | + frame bytes | create + append |
| seal with final content | committed payload | — | + frame bytes | seal + append |
| product read page | — | returned payload sum | — | read |
| split-lineage read | — | returned payload sum | — | read |
| raw default-key read | — | returned payload sum | — | read |
| scan page | — | returned payload sum | — | scan |
| SSE/subscription | — | each emitted payload | — | subscribe |
| consumer pull | — | delivered payload sum | — | pull |
| consumer redelivery | — | delivered payload sum again | — | pull/redelivery |
| queue send, republish | 0 | 0 | 0 | queue op a chunk written |
| queue claim, views, message by id | 0 | 0 | 0 | queue op a chunk returned |
| queue ack, discard, cancel, expiry | 0 | 0 | 0 | queue op a chunk ended |
| empty long-poll/HEAD | — | 0 | — | read op |
| watch notification | — | 0 in v1 | — | watch op |
| fork creation | 0 | — | 0 owned bytes | fork |
| sealing/compaction | 0 | 0 | unchanged | background ops |
| hard delete | 0 | 0 | closes accrual at deletion time | lifecycle |
| internal owner relay | 0 | 0 | 0 | internal only |
| `_usage`/`_ops_*` traffic | excluded | excluded | excluded | system only |

Every public operation gets a single metering choke point and a focused test. No billing logic is duplicated between raw, product, lineage, or internal relay implementations.

---

## 6. Durable data-plane billing state

### 6.1 A container's counters in a shard log

Each shard log holds one row for each container whose records it stores
(layout 10, `src/billing/project_usage.rs`):

```text
FF×16 'B' <home u32 BE> <container>   the container's counters in the log of `home`
FF×16 'B'                             when a split or a merge made this log, until its
                                      streams are counted (§6.4)
```

```rust
struct ProjectUsage {
    seq: u64,                 // the log's change that wrote the row last
    month: Month,
    payload_bytes: u64,       // of the month
    records: u64,             // of the month
    storage_byte_ms: i128,    // of the month, accrued through `through_ms`
    owned_bytes: i64,         // the stored bytes its streams own now
    through_ms: i64,
    closed: Vec<ClosedMonth>, // the months the last rollover closed, exact
}
```

A billed stream's tail row carries its container and the stored bytes it owns
(`'F' <owned varint> <container>`, `src/billing/tail_usage.rs`).

On every commit group that appends billed records or purges a stream, in the
group's own `WriteBatch`:

1. advance each changed container's storage byte-time to commit time, splitting at UTC month boundaries;
2. add the committed payload and record counts, and the canonical frame bytes to the bytes owned (a purge subtracts its stream's);
3. write each changed row once, under the log's next `seq`, whatever the number of streams and appends in the group.

A duplicate does none of these. The committer holds the rows in memory after
its first read of them; a group that needs them and cannot read them is
refused.

### 6.2 Storage clock behavior

- Sealing, tier movement, and compaction do not change what a container owns.
- A purge advances the clock and gives the stream's bytes back.
- The rollup extends the last row it was sent to a month's end, so a container nobody writes costs no row and no record.

### 6.3 What the ledger is sent

The counters are absolute, so the newest row holds the whole state. The drain
reads every open log's durable rows and sends the ones whose `seq` is past the
change `_usage` acknowledged of that log, with the months they closed since. It
keeps that watermark in the instance's memory and writes nothing back to the
log.

Crash cases:

- the append fails: the rows are sent again the next round;
- the append succeeds and its answer is lost: the same rows are sent again, and the rollup, which keeps the greatest `seq` of a log, adds nothing;
- the owner moves or the process restarts: the next owner knows no watermark and sends each log's rows once more.

### 6.4 Splits and merges

A split or a merge retires its source logs at one instant. Each source's rows
are closed there, owning nothing after it, and handed to one child, which sends
them to `_usage` and then deletes them. Every child is marked with the instant
and counts its own streams from it: one scan of its tails, off the pause, adds
what each container's streams own as if since the split. Until the count is
committed the child's own rows are not sent. So the stored bytes of a container
over a cell's logs are the same before and after.

---

## 7. Read-delivery meter

### 7.1 Metering location

Meter only at the external response coordinator:

- internal owner RPCs return payload-byte and record counts;
- the coordinator increments usage once after accepting the page/chunk for external delivery;
- SSE increments as each chunk is yielded;
- owner relays and router retries do not increment billing.

### 7.2 Accumulator

A dedicated `ReadUsageAccumulator` is separate from admission/rate-limit maps.

It is keyed by `BillingIdentity`, rotates rather than falling back to an unattributed overflow bucket, and flushes on any of:

```text
10 seconds active interval
64 KiB of encoded rows (READ_BATCH_ROW_BYTES)
shutdown/drain
```

A sealed batch is one record of the drain's `_usage` append, and an append with one record over the per-record ceiling (`MAX_RECORD_PAYLOAD_BYTES`, 131,072 bytes by default and in the release profile) is refused whole. Each row is charged an upper bound of its encoded size (its identity strings as JSON-escaped, its five counters at `u64::MAX` width), and a new identity whose row would take the map past 64 KiB seals the map first, so a batch is at most 64 KiB of rows plus its envelope (under 1 KiB). A map that grew past the bound while sealing paused (a full sealed queue) seals as several batches. No container's attribution is discarded.

Until 2026-10-19 the map sealed at an estimated 1 MiB, which a window with more than about 560 identities passed: the ledger refused the batch, and the drain retried it forever, so no usage of any project on the cell reached `_usage` again.

The interval is checked by the drain round (§6.3), every `TELEMETRY_DRAIN_SECS` (8 s by default; 2 s before edge change #117): a window seals at the first round after it is 10 s old, so a window that opens just after a round seals two rounds later (16 s), and no window lasts longer than the interval plus one cadence (18 s). The round that seals a window spools it in the same pass.

### 7.3 Source identity and idempotence

Each process boot has:

```text
source = cell / instance / boot-id
sequence = monotonically increasing batch number
```

A read batch carries absolute source-batch identity and deltas:

```json
{
  "v": 1,
  "kind": "read_batch",
  "source": {"cell": "...", "instance": "...", "boot": "..."},
  "seq": 42,
  "from_ms": 1786000000000,
  "to_ms": 1786000010000,
  "rows": [
    {
      "container_id": "...",
      "read_payload_bytes": 123456,
      "read_records": 120,
      "read_operations": 13,
      "queue_operations": 2
    }
  ]
}
```

The producer retries the same sequence after an ambiguous append. The rollup tracks the last processed sequence per source boot and ignores duplicates.

A spooled batch whose record would exceed the per-record ceiling (one sealed by a binary from before 2026-10-19) is emitted as consecutive runs of at most 64 KiB of rows: run `i` carries `source.boot` = `<boot>/<seq>` and `seq` = `i` (event id `read/<boot>/<seq>/<i>`), so the rollup deduplicates a second emission run by run. The runs depend only on the batch's spooled row order, so every emission is the same. One drain round appends at most 4 MiB of read batches (always at least one); the rest stays spooled for the next round.

A restart creates a new boot ID; counters restart from zero without re-billing prior batches.

### 7.4 Accuracy contract

- Graceful stops seal the active read window and drain it in one terminal round bounded by one drain cadence and at most 5 s (`TELEMETRY_DRAIN_SECS`; edge change #122, one cadence before), so it ends inside the 10 s supervisor grace whatever the cadence; what the spool accepted is durable, and a store that does not answer inside that bound leaves the batch under the same custody as an interrupted round.
- A deploy's or restart's two processes share their instance's read spool, and the newer boot opening it fences the older one's handle (`detected newer DB client`), so the older process can spool nothing more. When its terminal round is refused, whatever it could not spool it writes, within 2 s more, as one object `telemetry/read-handoff/<instance>/<boot>.json` beside the spool; the spool's holder moves it into the spool at its next outbox sweep (`OUTBOX_SWEEP_SECS`, 300 s, and at boot) and deletes it. The batches keep their source boot and sequence, so an import repeated after a lost delete is deduplicated by the rollup (§7.3). Before 2026-10-19 that window was lost on every deploy and restart. A round its bound cuts still keeps its batches in memory, as an interrupted round does.
- Hard process loss may undercount at most one active flush interval plus one drain cadence (18 s at the defaults), the oldest a window gets before the round that seals and spools it.
- No restart path can overcount an already emitted batch.
- `/operator` exposes current unflushed read bytes and the maximum possible loss window.
- The invoice report states the read-meter interval used during the month.

---

## 8. The `_usage` ledger

### 8.1 Resource

`_usage` is a reserved internal raw Durable Stream per cell:

- total ordered;
- invisible to customer catalog and limits;
- authenticated with an internal telemetry credential;
- encrypted with a mandatory system key;
- production startup fails readiness if the usage ledger or key is unavailable.

It replaces `_billing`. `__metrics__` is removed.

### 8.2 Record types

```text
shard_project      a container's exact durable ingest/storage state in one shard log
read_batch         externally delivered read deltas
usage_correction   explicit post-close correction, never silent mutation
```

Common envelope:

```rust
struct UsageEnvelope<T> {
    schema_version: u16,
    event_id: String,
    event_time_ms: i64,
    emitted_ms: i64,
    cell_id: String,
    payload: T,
}
```

`event_id` is deterministic for snapshots. Read batches use source boot plus sequence.

### 8.3 Required fields in a snapshot

```text
container_id
shard_home
usage_version
month
month_final
ingest_payload_bytes_month
ingest_records_month
owned_frame_bytes_current
storage_byte_ms_month
storage_accounted_through_ms
```

### 8.4 Self-metering

All reserved system streams and rollup databases are excluded from customer usage, rate limits, and catalog cardinality. The server's own reads of its ledgers (`billing::system_read`, the usage and ops rollup steps) are internal reads that meter nothing, so under enforce they count no `unowned_meter_events_total` either (edge change #160, the owner's round-4 decision of 2026-10-14: `docs/reviews/2026-09-hardening/README.md`, "Owner decisions", row "Public-beta calls, round 4 (decided 2026-10-14)", item 2).

Their object-store requests and bytes remain visible as system COGS metrics.

---

## 9. Usage rollup service

### 9.1 Storage engine

Do not write one JSON object per active stream every 5–15 minutes.

Use one partitioned SlateDB rollup database:

```text
telemetry/usage-rollup/v4/<partition>
```

The active writer is fenced by SlateDB. Read replicas use `DbReader` and a shared cache.

### 9.2 Keyspace

```text
source/<boot-id>                                     → last processed read-batch seq
shard-proj/<container>/<home>                        → latest absolute state of the container in a log
month/<YYYY-MM>/<container>                          → monthly rollup, by log
container/<YYYY-MM>/<container>                      → container aggregate
stored-seg/<container>/<home>                        → the snapshot the stored index counts
stored/<container>                                   → the container's stored bytes now and written
corr-pending/... , corr-done/...                     → correction-artifact outbox
meta/usage-cursor                                    → consumed `_usage` cursor
meta/oldest-unclosed-month                           → ordered month-close marker
```

The two `stored` families are the stored index (stored-cap, edge change
#157; `src/rollup/stored_index.rs`). They count each (container, log) once, by
its latest snapshot (the greater usage version, or the same version accounted
through a later instant). Each page's batch walks each advanced log's snapshots
in that order from the one the index held: `stored/<container>.bytes` moves by
each step and `written` adds each increase, so a page holding several drain
rounds of a log (a rollup behind its ledger) writes what one page a round
would. A drain round sends a row as it then stands, so bytes stored and freed
between two rounds of its shard never reach `written`: it bounds the bucket
bytes a container left behind only as far as a drain round saw them. The rollup
step then publishes the moved figures into admission's table, and the rollup's
install publishes every `stored/` row. A database with `shard-proj/` rows and
no `stored-seg/` row predates the index: its install logs an error and is never
backfilled.

### 9.3 Transactional processing

For each `_usage` page, one rollup `WriteBatch` updates:

- source deduplication state;
- log state;
- monthly container rows;
- container aggregate rows;
- the stored index's rows;
- the `_usage` cursor.

The batch is durable before the consumer advances. A crash replays the page safely.

### 9.4 Storage integration

For each container in each log, maintain:

```text
last_stored_bytes
last_storage_observed_ms
storage_byte_ms
```

Snapshots carry exact current-month storage accumulators from the data plane. The rollup uses the larger, newer `usage_version` only; it never adds two snapshots of the same version.

For the current month, the API returns a provisional byte-time value extrapolated from the last gauge to `now`.

At month close, the closer advances every active gauge to the exact UTC boundary, then marks the month finalized after the grace period.

### 9.5 Month close and late data

- Calendar: UTC.
- Current month: provisional.
- Default close grace: 24 hours.
- Late records before close update the provisional month.
- Late records after finalization create a versioned `usage_correction`; finalized rows are never silently rewritten.
- A late snapshot after finalization states what its log owes for the month: a month-final its own figure, any other its figure extended to the month's end from its own gauge. The floor of its log becomes that figure and the correction carries the signed difference, negative for storage the carry had extrapolated past. So for every finalized row, frozen storage plus its storage corrections is the sum of its logs' floors.
- It also restates, in the same page, every later month already carried from the gauge it supersedes: one correction (`corr/snap/<event id>/<month>`) on a finalized month, or in place (floor and aggregates, no correction) on a month whose carry committed before its freeze. After the month was finalized, the log state's accounted-through instant never moves back from what the carries accounted.
- An unreadable carried month, or a carried span beyond the month close's 600-month cap, fails the rollup page whole.
- A read batch is split across at most the same 600 UTC months: one spanning more fails the rollup page whole (edge change #139, ratified by the owner on 2026-10-11).
- Invoice generation stores the rollup version and correction set used; a negative `storage_byte_ms_delta` is a credit.

### 9.6 Immutable month artifacts

At finalization, write one immutable object per billable container:

```text
telemetry/usage-monthly/<container>/<YYYY-MM>.json
```

This is one PUT per active container per month, not per telemetry tick.
Corrections applied after finalization publish as their own immutable
objects under `<YYYY-MM>.corrections/<correction-id>.json`, next to the
monthly artifact; the monthly object itself is never rewritten.

### Tenancy

A cell serves many containers (a shared cell) or one (a dedicated cell).
Billing identity comes ONLY from the container persisted in the stream's
descriptor at creation, from the authenticated principal, never from
stream names, client headers, or any other request-derived value, and
usage records no workspace or account (edge #253): Console maps a
container to its project and workspace. The deployment's own
`CONTAINER_ID` is reserved and never placed. `BILLING_MODE=required`
refuses to boot on the placeholder `CONTAINER_ID` and `CELL_ID`.

It is the invoice/audit artifact. The live dashboard reads the rollup DB; historical finalized months may be served from the immutable object or cache.

---

## 10. Customer usage API

### 10.1 Endpoints

```http
GET /v1/containers/{project}/usage?month=YYYY-MM
```

Per-stream usage (`GET /v1/streams/{name}/usage`) is retired: `404 unknown_route` (edge change #315).

Authorization uses the container's bearer context, `streams.usage.read` and an unrestricted stream grant. The customer encryption key is not required because usage is control-plane metadata, not record content.

### 10.2 Response

```json
{
  "containerId": "p_123",
  "month": "2026-08",
  "ingestPayloadBytes": 123456789,
  "ingestRecords": 456789,
  "readPayloadBytes": 987654321,
  "readRecords": 765432,
  "readOperations": 12345,
  "queueOperations": 67,
  "appendRequests": 45678,
  "storageByteSeconds": "123456789012345",
  "ownedStoredBytesNow": 5200000,
  "correctionTotals": { "...": "the deltas of corrections to a finalized month" },
  "effective": { "...": "the figures above with the corrections applied" }
}
```

### 10.4 Performance target

```text
p50 API latency: <= 25 ms inside the control plane
remote object GETs: <= 1 on a cold rollup block
ledger scans: 0
LIST requests: 0
```

### 10.5 Freshness

The answers are the rollup's view of `_usage`, so they trail the meters:

- Ingest, records and storage: a write's usage is in its log's row (§6.1) when the write is acknowledged. The next drain round, every `TELEMETRY_DRAIN_SECS` (8 s by default; 2 s before edge change #117), appends it to `_usage`, and the rollup applies it within about 2 s (its poll when idle). An answer trails an acknowledged write by up to about 10 s.
- Reads: a delivery reaches `_usage` when its read window seals and is drained (§7.2), up to 18 s after the window opened, then the rollup's 2 s: up to about 20 s.
- One round sends at most 512 envelopes, from at most 4 shards; the rest wait for the next, which runs at once after a round that sent 500 or more.

---

## 11. Operational telemetry architecture

Operational telemetry is deliberately separate from customer billing.

### 11.1 Live plane

Retain and normalize:

- `/operator`;
- authenticated `/v1/debug/*`;
- fleet heartbeat state;
- router stats;
- shard, sealer, queue, memory, and store gauges.

The live plane is for immediate diagnosis, not historical truth.

### 11.2 `_ops_metrics`

Every active instance emits a low-cardinality snapshot every 60 seconds (`METRICS_INTERVAL_SECS`, checked by the drain round: 64 s at its 8 s default), or earlier on a size threshold. Until edge change #187 the cadence was 15 seconds; on an otherwise idle cell each point is an append, so a WAL object and its flush, manifest and compaction writes: at 15 s about 1,300 Class A requests an hour, $3.5 of a shared cell's $14.8 monthly floor (the cost report of 2026-10-24, §5.3). The alert evaluator keeps its own 15-second cadence (§13.2) on a snapshot of its own, which `/operator/data.json` serves and this ledger does not store; that collection's peak-since-scrape gauges (`rss_peak_since_scrape_mb`, `history_flush_wait_ms_max`) are carried to the next stored snapshot, so a stored point still holds every peak since the previous one.

A snapshot the ledger refuses (a shed write while the instance drains, a store error) is kept and sent again at the next drain round (`TELEMETRY_DRAIN_SECS`, 8 s), together with the next snapshot when one is due, oldest first. Only the newest refused snapshot is kept, so a refusal loses a snapshot only when it lasts past the next one; a resent snapshot whose first append's outcome was unknown may be stored twice (edge change #164).

Use counters and mergeable histograms, not instance p50 values that cannot be aggregated.

Recommended dimensions:

```text
cell
region
instance
role (router/server/rollup)
operation class
store path class
HTTP status class
```

Do not use stream name, routing key, producer ID, or consumer name as time-series labels.

### 11.3 Required metric families

#### Request and customer experience

```text
append/read/scan/pull rate
success/error/throttle rate by code
latency exponential histograms
infrastructure 503 vs semantic 404
ownership replay count and latency
SSE connections and delivered bytes
```

#### Commit and storage pipeline

```text
committer queue depth and wait
records/requests/bytes per group
WAL PUT count, bytes, p50/p99 histogram
encode/write/durable-wait histograms
L0 count and compaction backlog
manifest/CAS conflicts
object-store operation count, bytes, status and latency
served-from PoP distribution
```

#### Routing and fleet

```text
live/desired instance count
owned shards per instance
ownership moves/returns
rebalance duration
router replay rate
override age
URL-map freshness
instance dark/live transitions
cross-owner relay rate, bytes and latency
```

#### Sealer and read path

```text
unsealed backlog bytes/streams/age (the maintenance ledger)
seals, failures, deadline flushes, object bytes
sealed reads, sealed GETs, key-summary skips and misses
ring hit rate
```

#### Consumers and lifecycle

```text
active leases
stale lease tokens
consumer delete steps/rows/time
consumer fence cardinality
seal fence cardinality
fork cleanup debt
initializing/sealing/deleting resource counts
```

#### Runtime and capacity

```text
CPU
cgroup memory.current
RSS/footprint
memory shed/purge count and duration
event-loop delay histogram
inflight requests
open engines/handles/tasks
```

#### Telemetry pipeline

```text
usage outbox dirty entries and age
_usage append failures and lag
unflushed read bytes
usage rollup cursor lag
month-close lag
ops event outbox lag
ops metrics rollup lag
telemetry bytes and Class A/B request count
```

---

## 12. Durable operational event journal

### 12.1 Resource

`_ops_events` is a reserved, encrypted, total-order internal stream per cell.

Events are typed, versioned, and deduplicated by `event_id`.

### 12.2 Event schema

```rust
struct OpsEvent {
    schema_version: u16,
    event_id: String,
    event_time_ms: i64,
    observed_ms: i64,
    cell_id: String,
    region: String,
    event_type: String,
    severity: Severity,
    instance_id: Option<String>,
    project_id: Option<ProjectId>,
    stream_id: Option<StreamEpoch>,
    stream_name: Option<String>,
    shard: Option<String>,
    segment_id: Option<u32>,
    state_version: Option<u64>,
    cause: Option<String>,
    fields: serde_json::Value,
}
```

Routing keys, record payloads, encryption keys, bearer tokens, producer IDs, and consumer tokens never appear in ops events.

### 12.3 Event types

#### Stream and topology

```text
stream_created
stream_sealing
stream_sealed
stream_soft_deleted
stream_hard_deleted
stream_expired
fork_created
fork_deleted
split_pending
split_committed
merge_pending
merge_committed
hot_key_detected
ineffective_split_avoided
```

#### Ownership and fleet

```text
instance_live
instance_dark
instance_replaced
desired_changed
rebalance_move
rebalance_return
ownership_changed
override_created
override_removed
peer_url_changed
router_upstream_ejected
router_upstream_recovered
```

#### Shard and storage

```text
engine_opened
engine_closed
engine_fenced
WAL_stall_detected
WAL_stall_recovered
reopen_started
reopen_failed
GC_backlog
compaction_backlog
```

#### Billing and telemetry

```text
usage_ledger_unavailable
usage_outbox_lag
rollup_lag
month_finalized
usage_correction
telemetry_gap
alert_opened
alert_resolved
```

### 12.4 Durability model

Operational events never block the product transition they describe, but they are not merely best-effort logs.

For CAS-backed transitions:

- the durable state object contains a small pending-event outbox with deterministic event IDs;
- the CAS that commits the transition also records the event envelope;
- a drainer appends the event to `_ops_events` and then clears the exact outbox entry;
- repeated emission is safe because the event ID is deterministic;
- outbox depth and age are monitored.

For state that is naturally versioned but not descriptor-backed, such as fleet `desired.json` and `overrides.json`, the same pending-event array is part of the CAS object.

For instance live/dark and router observations:

- the detector maintains a durable detector epoch and deterministic transition ID;
- duplicate events are ignored downstream.

An outbox cap protects object size. If the cap is exhausted, the transition still proceeds, a durable `events_dropped` count increases, and a `telemetry_gap` event is emitted once capacity returns. Operations telemetry must not stop the product data plane.

### 12.5 Operator use

The operator UI gains:

- recent events;
- filters by type, stream, shard, instance, and severity;
- topology timeline for a stream;
- ownership/rebalance timeline for a shard;
- links from alerts to the supporting metric window and runbook.

---

## 13. Operational metrics rollup and alerts

### 13.1 Rollup database

A dedicated SlateDB rollup store consumes `_ops_metrics` and `_ops_events`.

Retention tiers:

```text
raw 60-second points:     7 days
1-minute rollups:         30 days
5-minute rollups:         180 days
1-hour rollups:           24 months
ops events hot:           90 days
ops events archived:      13 months
```

Billing retention is separate:

```text
_usage raw ledger:        at least 18 months
finalized monthly usage:  accounting retention policy, default 7 years
```

### 13.2 Alert evaluator

Evaluate every 15 seconds to 1 minute depending on the alert. The in-process rules run every 15 seconds (16 s on the 8 s drain round), on every stored `_ops_metrics` snapshot and on a snapshot of their own between them, so their latency does not follow the 60-second metrics cadence (§11.2).

Initial alert rules:

```text
append ack p50/p99 SLO breach
customer error-rate breach
infrastructure 404/503 spike
router replay rate sustained above baseline
store/WAL latency breach
WAL or compaction stall
memory shed or OOM pressure
event-loop lag
sealer stall (maintenance lag)
fleet desired/live mismatch
ownership imbalance or override age
peer URL map stale
usage outbox lag
usage ledger unavailable
rollup lag or month-close failure
telemetry outbox overflow
fork cleanup debt stale (fork_debt_stale: oldest pending marker or last circle older than 3 sweep periods)
```

Alerts have a fingerprint, `opened_at`, `last_seen`, and `resolved_at`. Open and resolved transitions are appended to `_ops_events`.

External notification targets such as webhook, email, PagerDuty, Prometheus, or OpenTelemetry exporters can subscribe later. The stored internal record remains the audit trail.

---

## 14. Billing and telemetry pipeline self-observability

The telemetry system must expose its own health as first-class state.

### 14.1 Readiness

In production billing mode, readiness fails when any of these is unavailable beyond its configured grace period:

- system telemetry key;
- `_usage` append path;
- rollup writer lease/fencing;
- usage-rollup database;
- container identity source.

Customer data operations continue through brief telemetry outages because the shard logs' rows hold ingest and storage state. Read responses may backpressure when the read accumulator cannot rotate safely; they never silently discard attribution.

### 14.2 Lag metrics

```text
rows the ledger has not acknowledged
read batches pending
_usage end minus rollup cursor
month-close pending containers
ops event outbox age
_ops_metrics end minus rollup cursor
```

### 14.3 Reconciliation

Run scheduled reconciliation:

- compare the latest row versions with the rollup's;
- verify all hard-deleted streams are purged;
- compare each container's aggregate with its month row's logs;
- verify source-batch sequences have no unexplained gaps;
- verify finalized monthly objects match rollup DB rows and invoice exports;
- sample customer dashboard responses against ledger replay.

Invoices are generated only after reconciliation passes or a correction is recorded.

---

## 15. Security, privacy, and access

- `_usage`, `_ops_metrics`, and `_ops_events` use a separate fleet-internal credential and mandatory system encryption keys.
- They are not reachable through the customer catalog or standard stream APIs.
- Customer usage APIs require the container's authorization but not the customer record-encryption key.
- Containers' usage and stream names are not exposed on the unsecured operator page.
- Ops metrics are low-cardinality and exclude customer identifiers.
- Ops events may contain stream names only on authenticated operator surfaces; a deployment may store only stream IDs/hashes if policy requires.
- Financial rollups survive customer data deletion according to accounting retention policy.
- Secrets, routing keys, record content, producer identities, lease tokens, and signed watch capabilities are prohibited telemetry fields.

---

## 16. Failure semantics

| failure | expected behavior |
|---|---|
| shard process crashes after append commit before usage emit | the log's rows are sent by its next owner; no ingest/storage loss |
| `_usage` append response lost | the next round emits the same event IDs again; `_usage` may hold the copy twice, and the rollup bills it once |
| usage append succeeds, the instance stops before it notes it | the rows are sent again; the rollup deduplicates by version |
| rollup crashes after row updates before cursor commit | one atomic rollup batch prevents split state; page replays safely |
| rollup writer split-brain | SlateDB fencing leaves one writer; loser retries as reader/candidate |
| read-meter process crash | at most one active interval undercount; new boot ID prevents re-bill |
| month-close worker crashes | finalized flag is absent; retry resumes from rollup state |
| event append fails | durable event outbox remains; product transition is not rolled back |
| telemetry event outbox overflows | product proceeds; durable gap counter/event; operator alert |
| customer stream deletes/recreates same name | the old incarnation is purged and gives its bytes back; the new one's count from its first append |
| ownership move | the rows move with the shard log; the new owner sends each once more and the rollup deduplicates them |
| internal fan-out retries | no customer usage increment until public coordinator delivery |

---

## 17. Cost posture

The telemetry design must not add a per-stream object-store request tax.

### 17.1 Default cadences

```text
usage drain:              8 s (TELEMETRY_DRAIN_SECS): one _usage append per round with content
read usage batches:       10 s active, sealed at the next drain round (16-18 s); early at 64 KiB of rows
row snapshots:            included in the same instance usage batch
ops metrics snapshots:    60 s (64 s on the drain round; 15 s before edge change #187)
alert evaluation:         15 s (16 s on the drain round), no _ops_metrics append of its own
usage rollup flush:       1–5 s, batched across rows
ops rollup flush:         5–15 s, batched
monthly JSON artifact:    once per active container per month
```

### 17.2 Request budgets

Initial acceptance budgets:

```text
_usage appends             <= 360 per active instance-hour
_ops_metrics appends       <= 60 per active instance-hour
per-stream PUTs per tick   = 0
LIST requests steady state = 0
monthly artifacts          <= 1 PUT per active container-month
customer usage lookup      <= 1 cold rollup block GET
```

At public Tigris list prices, a 10-second active usage cadence is roughly $1.30 of Class A request cost per continuously active instance-month before group-commit sharing. This cost is explicit and monitored.

---

## 18. Implementation plan

### Phase 0 — schema and clean cutover

1. Add the container and immutable stream identity to the descriptor context.
2. Reserve and hide `_usage`, `_ops_metrics`, and `_ops_events`.
3. Define schemas and versioned codecs.
4. Remove `metrics.rs`, `__metrics__`, and the old `_billing` emitter.
5. Start with a fresh telemetry namespace; no compatibility layer.

### Phase 1 — complete and unify metering

1. Implement one central public-response read meter.
2. Cover split reads, forks, scans, SSE, and consumer pulls.
3. Add operation counters without using them as billing truth.
4. Exclude internal relays and system streams.
5. Add the full metering coverage matrix tests.

### Phase 2 — durable ingest/storage state and outbox

1. Extend segment tail metadata with `SegmentBillingMetaV1`.
2. Update it atomically on committed appends and logical deletion/retention.
3. Add the usage outbox and the dirty set (since layout 10, one row a container that the drain reads and never writes back; §6).
4. Add owner-open dirty discovery and idempotent drain.
5. Verify split, merge, owner move, crash, and sealing behavior.

### Phase 3 — `_usage` and rollup

1. Create the mandatory internal usage stream.
2. Implement the segment-snapshot drainer and read accumulator.
3. Build the usage rollup SlateDB and cursor transaction.
4. Implement current and monthly usage APIs.
5. Implement month close, immutable monthly artifacts, and corrections.
6. Add invoice reconciliation.

### Phase 4 — durable ops events

1. Add deterministic event schemas and IDs.
2. Add outbox fields to registry/fleet CAS state.
3. Emit split, merge, ownership, desired, instance, fence, and lifecycle events.
4. Add recent events and topology timelines to the operator UI.

### Phase 5 — operational metrics and alerts

1. Emit mergeable `_ops_metrics` snapshots.
2. Build operational rollups and retention tiers.
3. Implement initial SLO alerts and alert events.
4. Add optional standard exporters.

### Phase 6 — cleanup and release gates

1. Delete old telemetry code and environment variables.
2. Update runbooks, security inventory, and SLO documentation.
3. Run cost campaigns for telemetry overhead.
4. Run multi-instance failure and reconciliation campaigns.
5. Tag the first telemetry-layout release only after month-close and invoice replay pass.

---

## 19. Test and acceptance plan

### 19.1 Billing correctness

- append and appendMany committed bytes exactly match record payloads;
- duplicates and rejected appends add zero;
- split/merge does not reset or double ingest/storage totals;
- sealing does not alter the storage gauge;
- a purge ends storage accrual at its own instant;
- fork creation does not double owned storage;
- restart and owner movement do not lose usage or bill it twice;
- monthly boundary split is correct;
- late events create explicit corrections;
- a recreated name's dead incarnation gives back exactly its own bytes.

### 19.2 Read coverage

- single-segment product and raw reads;
- split-lineage reads;
- fork reads;
- scan pagination;
- SSE chunks and cancellation;
- consumer pull and redelivery;
- empty long poll and HEAD;
- cross-owner fan-out with one logical customer increment;
- infrastructure retries with zero duplicate metering.

### 19.3 Rollup durability

- duplicate `_usage` events;
- out-of-order source batches;
- rollup crash before/after cursor update;
- writer fencing/failover;
- current-month provisional query;
- month close with idle streams;
- finalized artifact and rollup equality;
- correction after close.

### 19.4 Operations

- every split/merge produces one deterministic event;
- rebalancing and desired changes survive process loss;
- instance dark/live and URL replacement timeline;
- outbox append failure and retry;
- event-gap behavior at cap;
- alert open/dedup/resolve;
- histogram aggregation across instances.

### 19.5 Cost gates

- zero per-stream telemetry PUTs per interval;
- no steady-state LIST loops;
- usage and ops append cadence within budget;
- dashboard point read without ledger scan;
- telemetry traffic excluded from customer invoices;
- telemetry COGS visible by cell and month.

### 19.6 DST scenarios

Add deterministic crash points at:

```text
after record+usage-row write, before usage emit
after usage emit, before the acknowledgement is noted
after rollup row updates, before cursor advance
at UTC month rollover
before/after a purge
after CAS transition with event outbox, before event emit
cross-owner read relay before coordinator meters
```

---

## 20. Operational dashboards

### 20.1 Customer dashboard

Per container:

- current-month ingest/read/storage;
- prior finalized months;
- bytes stored now;
- corrections to finalized months;
- last update and metering accuracy window.

### 20.2 Fleet operator dashboard

Overview:

- SLO health;
- request/error/latency histograms;
- instance live/desired/ownership distribution;
- store and WAL latency;
- memory and event-loop health;
- sealer lag (unsealed backlog and stall);
- usage/event/rollup pipeline lag;
- open alerts.

Timelines:

- stream topology events;
- shard ownership/rebalance history;
- fleet desired-count history with reasons;
- instance live/dark/replacement history;
- engine fences and reopen failures;
- billing and telemetry incidents.

---

## 21. Decisions made by this design

1. **Tenant boundary:** explicit container identity, never stream-name prefixes.
2. **Ingest billing:** committed logical payload bytes before compression/encryption.
3. **Read billing:** externally delivered logical payload bytes; zero-byte reads are free in the data dimension.
4. **Storage billing:** canonical encrypted frame bytes owned by the stream; no WAL/index/compaction amplification.
5. **Fork storage:** shared prefix remains billed to its source; forks pay only for their own suffix.
6. **Fan-out:** internal relay is unmetered; public response coordinator meters once.
7. **Legacy metrics:** `__metrics__`, `metrics.rs`, and old `_billing` are deleted.
8. **Read accuracy:** maximum hard-crash undercount equals the active read-flush interval, default 10 seconds; no overbilling from restart.
9. **Billing retention:** raw usage 18 months; finalized monthly records follow accounting retention, default 7 years.
10. **Ops retention:** 7 days raw, 30 days one-minute, 180 days five-minute, 24 months hourly; events 90 days hot and 13 months archived.
11. **Dashboard storage:** live rollups in SlateDB; one immutable JSON artifact per active container-month at finalization.
12. **Ops events:** deterministic, durable outbox/reconciliation; not process-log-only.

---

## 22. Final architecture summary

```text
                         CUSTOMER DATA PLANE

 append commit ──────┐
                     │ same shard WriteBatch
                     ▼
          one row a container in the shard log
                     │
                     │ batched, idempotent drain
                     ▼
                 _usage ledger  ◀──── read batches from public coordinators
                     │
                     │ exactly-once cursor + SlateDB WriteBatch
                     ▼
               usage rollup DB
                  │          │
        point-read API       monthly immutable artifacts / invoices


                         OPERATIONAL PLANE

 live counters + histograms ───────▶ _ops_metrics ─────▶ ops rollup DB
 CAS transitions + event outboxes ─▶ _ops_events  ─────▶ timelines/alerts

 /operator and /v1/debug remain the live diagnostic surface.
```

The billing ledger is immutable and replayable. The rollup is a derived materialization. Customer lookup is a point read. Operational events are durable and typed. Time-series are mergeable and retained at explicit resolutions. Internal telemetry has a measured request-cost budget and is itself observable.
