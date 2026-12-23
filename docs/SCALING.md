# Stream auto-scaling: Pravega-style segment splits, merges, and host rebalancing

Status: design accepted for implementation (task #53). Validation ladder:
unit tests → 1 GB docker containers (s3lite + real fleet of N server
containers) → 4-instance Prisma Compute cluster. Nothing ships to Compute
until the docker ladder is fully green.

## 1. Model

Terminology maps Pravega concepts onto what the codebase already has:

| Pravega | here | exists today? |
|---|---|---|
| Stream | stream (registry `StreamDesc`) | yes |
| Segment | **segment**: a contiguous routing-key hash range `[lo, hi)` of one stream | partially (`seg_ord` per-key segments are a fixed power-of-two split) |
| Segment store | shard (one SlateDB log); a segment is pinned to exactly one shard | yes (hash-first keyspace) |
| Controller | **scaler**: a per-cell controller loop (leader-elected via CAS on an object) | no (new) |
| Epoch / segment lineage | **segment map v(N)**: successor/predecessor records per split/merge | no (new) |
| Auto-scale policy | per-segment target = the per-shard service limits (5 MB/s, 1 000 req/s, 5 000 rec/s) | limits + telemetry exist |

Key space: `k = be_u64(SHA256(routing_key)[..8]) / 2^64 ∈ [0,1)`
(`segmap::key_point`). A stream's **segment
map** is a total partition of `[0,1)` into segments, each with:

```
SegmentDesc { seg_id (monotonic u32), range [lo, hi), shard_prefix,
              created_ms, predecessors: Vec<seg_id>, sealed_ms: Option }
```

The map lives in the registry (`streams/<hash>/segmap.json`, CAS-updated,
version-numbered). Appends and reads carry the map version; a stale
client/router gets `409 + Streams-Replay-To`-style correction exactly as
ring ownership does today (that machinery is reused verbatim).

Ordering contract (unchanged from PROFILES.md): total order per routing
key. A key's order is preserved across splits because a split **seals**
the parent segment first (no more appends), then opens children; a
reader of key k drains parent offsets before switching to the child
whose range contains k — the successor pointers make the handoff exact.
This is Pravega's epoch transition, minus their multi-reader group
coordination (our readers are per-key or per-segment already).

## 2. Scale-out (split)

Trigger — evaluated by the scaler every 10 s from the usage telemetry
(`/v1/debug/usage` counters aggregated into 2-minute EWMA rates, exactly
Pravega's two-minute-rate style):

- **hot**: EWMA(bytes_in) > 75 % of `LIMIT_BYTES_PER_SEC`, OR
  EWMA(requests) > 75 % of `LIMIT_REQS_PER_SEC`, OR EWMA(records) > 75 %
  of `LIMIT_RECS_PER_SEC`, sustained for ≥ 2 consecutive evaluations.
- Guard: the stream opted in (`Stream-Scaling: auto` at create, or
  default-on for per-key streams; total-order streams CANNOT split — a
  single total order is definitionally one segment, enforced at create).
  There is no cap on the number of segments.
- Gate (edge change #119, lifted by edge change #308 on 2026-12-18): the
  interim fleet-mode split gate (`Controller::declines`) has been removed
  after landing cross-server producer/`Stream-Seq` lanes (A1, #305),
  cross-server consumer groups and DLQ relay (A2/A3, #306), cross-server merge
  heat probes (A5, #307), per-segment rate admission (A6, #300), batched
  lineage archive pages (A7, #304), bit-`d` placement and cut-separable
  `Hold::HotEntity` (#301), `live:wait` tail ancestor proxying (#302), and
  watch retirement (#303). Hot partitioned streams now split autonomously
  across shards and servers in fleet mode.

Mechanics (all steps CAS-guarded, crash-resumable; the scaler is the only
writer of segmap.json):

1. Pick split point: median of the observed per-key byte distribution if
   key stats exist (usage.rs gains a tiny per-segment key-range sketch —
   16-bucket histogram over k), else range midpoint (Pravega defaults to
   even splits too).
2. Write segmap v(N+1): parent marked `sealing`, two children created
   (new seg_ids, shard assignment per §4).
3. Seal parent on its owning shard: a `Sealed` commit op (like `close`)
   — subsequent appends to the parent get `410 segment_sealed` +
   `Streams-Segment-Map: v(N+1)` header; clients re-route to children.
4. Children accept appends immediately (they're empty logs — no data
   movement, ever; the parent's unsealed pages are sealed into segment
   objects by its shard's sealer like any other stream's).
5. Readers: per-key readers finish the parent range (bounded — it's
   sealed), then follow `successors[k]`.

Scale-in (merge) is the mirror image: two adjacent **cold** segments seal
both parents and open one child covering the union range. As implemented
(`src/scaler3.rs`), a segment is cold while every rate is below 5 % of the
hot threshold (3.75 % of the limit at `SCALE_HOT_PCT=75`), and a stream
merges after every one of its segments stayed cold for four times
`SCALE_HOT_EVALS` evaluations (8 at the default, about 80 s). There is no
separate cold threshold or cold patience setting, and no cap on the
number of segments: the 15 % / 180-evaluation / 64-segment policy this
document once listed was never implemented (edge record #74). Merge only
when both live on shards whose host is below 50 % aggregate utilization,
and never within `SCALE_COOLDOWN` (default 10 min) of the segment's
creation — Pravega's anti-flap rules.

## 3. Why this is cheap here

Pravega moves no data on scale events and neither do we: a segment's
records live in the shard log where they were written; splitting only
changes WHERE NEW WRITES GO. The shard's sealer keeps moving a sealed
parent's unsealed pages into segment objects; a fully sealed parent
segment is a tombstone in the segment map plus the chunks its shard's
seal directory names.

## 4. Placement & host rebalancing

Two independent loops, deliberately separated (Pravega separates
controller scaling from segment-container balancing the same way):

- **Scaler** (above): decides the segment map. Placement of NEW segments:
  least-loaded shard on the least-loaded host (load = Σ segment EWMA
  bytes / host ingest capacity ~14 MB/s per 1 GB instance, from fleet
  heartbeats).
- **Rebalancer**: moves whole SHARDS between hosts when a host is
  unhealthy: `absorb_lag_max_secs > 60` (the agreed signal: since layout 6
  the longest sealer stall, seconds since a shard's sealer last retired
  unsealed bytes while some are held, or the worst commit wedge if longer)
  or RSS/CPU sustained hot. Shard moves already exist operationally (fencing +
  reopen + Streams-Replay-To); the rebalancer just chooses WHEN, via the
  ring: write a new `ring_active` assignment, the losing host closes the
  shard on fence, the gaining host opens it lazily on first routed
  request. Move budget: one shard per host per minute (churn guard).

**Fleet reads (item 8).** Each instance's tick reads the desired document,
its own heartbeat, every counted ordinal it does not yet hold and the
drain marker `fleet/drains.json` at every tick (2 s), and every other
member's heartbeat on one tick in three (`PEER_READ_TICKS`, 6 s).
Liveness is judged at 30 s and every scale decision sustains 20 s, so the
slower peer read changes no decision; a heartbeat is rewritten every beat,
so each peer GET is a billed 200, and the cadence cuts them to a third
((N-1)/6 per second per instance instead of (N-1)/2: about $6 a month per
instance at 64 instances, from $18, at Class B $0.1875/M). A planned drain
names its instance and boot in the marker as it begins; a peer reads a
member the marker names at every tick until it holds a draining beat of
that boot (an entry for another boot is stale and reads nothing), so the
drain's 144 s bound is unchanged. The marker is created empty as a runtime
joins and costs one conditional GET per tick per instance, answered 304
while unchanged: unbilled, pending the 304 probe of the measurement plan.
If 304s prove billed, the aggregate document (item 8 step 2) replaces it.

**Autoscale on what fills (item 6, prisma/streams#149 half 1).** A
heartbeat also carries what the tiny-stream ramp exhausted while CPU stayed
low:
- **Refusals** since its previous beat, and how many beats in a row
  counted one (`refusals`, `refusal_beats`). Counted: reads refused for read
  memory (429 `container_memory_pressure`, 503 `read_memory_busy`), projects
  the tracker refused (503 `container_tracker_capacity`), and admission's
  in-flight, RSS and survival sheds. A quota, per-stream, wedged-shard or
  fair shed is not counted: another instance would not relieve it. The
  publisher counts the streak, so a peer reading one beat in three judges it
  whole.
- **Occupancy**: its descriptor-cache entries (`cached_streams`, of
  `REGISTRY_CACHE_MAX`) and the projects its quota tracker holds
  (`tracked_projects`, of 32,768); its resident handles, summed and in the
  fullest shard (`resident_streams`, `resident_streams_max_shard`, of the
  per-shard `HANDLE_MAX_RESIDENT`). A shard's fill for split is not these but
  its own `shard_loads[].resident_streams`: the most handles it held that
  nothing could evict, since a clean one is a cache entry it gives up at its
  cap (edge change #312).
- **Store wait**: the touch path's store-read p50/p99 over 15 s
  (`store_read_p50_ms`; GETs of SSTs, segments and registry objects, not WAL,
  manifest or fleet documents; 0 below 20 reads).

The planner (`planning::Demand::plan`) adds three dimensions to the others:
- **hot**, sustained like the cpu-hot line: a member reporting three refusal
  beats in a row, or one whose RSS is at 80 % of its `ADMIT_RSS_SHED_MB`,
  wants live + 1. RSS is judged per member, never summed: every instance's
  idle floor would make a large fleet look full.
- **occupancy**, at any request rate: ceil(total / (target × capacity)) for
  the fleet's cached descriptors and tracked projects (scale-in at the
  conservative divisor).
- **store wait**: a loaded member's store-read p50 joins the ack p50 in the
  latency dimension (`SCALE_LATENCY_MS`, sustained): a slow or refused read
  is not an ack.

A sustained hot or latency breach also holds the shrink target up, so the
fleet does not scale in while it lasts. The desired count is clamped to the
topology's shards as well as to `FLEET_MAX`: a fleet past its shards adds
nothing. The demand past the shards, within `FLEET_MAX`, is the split demand,
published on every beat (`split_demand`) for shard split (item 7) to
consume; the clamp stays until split lands.

Scale-out vs rebalance decision: if a HOST is hot but its segments are
individually under 75 % of per-segment limits → rebalance (spread
shards). If a SEGMENT is hot → split it. Both loops read the same
telemetry; the scaler runs strictly after the rebalancer each tick so a
freshly-moved shard isn't double-treated.

## 5. Client/API surface

- Append/read requests gain optional `Streams-Segment-Map-Version`; the
  server answers `409 stale_segment_map` + the current version when the
  client's map is behind AND the routing outcome would differ (same
  convergence contract as ring ownership).
- `GET /v1/stream/{name}/segments` returns the segment map (+ lineage)
  for SDKs; SDKs cache it and re-fetch on 409/410.
- New error codes: `segment_sealed` (410, includes successor ids),
  `stale_segment_map` (409).
- Billing/usage: counters keyed by (stream, segment) so limits remain
  per SEGMENT — the per-shard limits become per-segment limits, which is
  what "Kinesis-like but more generous" means post-split.

## 6. Failure analysis

- Scaler crash mid-split: segmap is CAS-versioned; every step idempotent
  and resumable from the persisted map state (`sealing` parents are
  re-driven to sealed; children re-announced). Two scalers: CAS loser
  aborts (leader lease object, 30 s TTL, renewed at 10 s).
- Seal race: appends in flight when the seal commits are decided by the
  shard's committer order — before the Sealed op → accepted; after →
  410. The committer is already the single serialization point.
- Reader at split boundary: parent is sealed hence bounded; the
  `next_offset` at seal is recorded in the segmap entry so a reader can
  prove it drained the parent before switching (exactly-once handoff).
- Merge with a stalled sealer: merging only changes future writes; the
  parents' seals are independent. No interaction with the maintenance lag
  beyond the placement guard.

## 7. Env / knobs

| env | default | |
|---|---|---|
| `SCALE_EVAL_SECS` | 10 | scaler tick |
| `SCALE_RATE_WINDOW_SECS` | 120 | EWMA window for segment rates |
| `SCALE_HOT_PCT` | 75 | split above this % of the per-segment limits; cold below 5% of it |
| `SCALE_HOT_EVALS` | 2 | consecutive hot evals before a split; merge after four times as many cold evals |
| `SCALE_COOLDOWN_SECS` | 600 | min segment age before re-scale |
| `REBALANCE_LAG_SECS` | 60 | maintenance-lag threshold (sustained 2 fleet ticks) |
| `REBALANCE_MOVE_COOLDOWN_SECS` | 60 | churn guard: min gap between moves per host |

### Crash resumability (implemented)

The only non-atomic transition is split = seal, then CAS map-save. A
scaler that dies between the two leaves a sealed segment that the map
still shows live; routed appends bounce off `stream_closed`. The append
wrapper self-heals: after one failed map refresh it re-seals the child
(idempotent — `Closed` returns the frozen offset) and publishes the
missing transition itself (`scaler::resume_split`, CAS-raced safely).
The crashed transition was never published, so completing it with a
fresh midpoint is correct regardless of what the dead scaler intended.

### Known v1 limitations

- **Merges require co-located pairs.** A merge seals BOTH parents, and
  seals run through the local engine; each instance only evaluates
  segments whose shards it serves. An adjacent cold pair split across
  two instances is never merged (correct, just not compacted). The
  fix, if it earns its keep, is seal-by-owner over instance-to-instance
  HTTP (heartbeats would carry a `self_url`) or explicit child placement
  via the segmap's `shard_prefix` field (schema already carries it —
  placement is hash-random today).
- **Segmap cache refresh is synchronous**: one request per stream per
  2 s TTL pays a ~25–50 ms store GET (measured: p99 +53 ms on a 25 ms
  store, p50 +0.4 ms). Stale-while-revalidate would erase it.
- **The segment map retains sealed lineage and only grows** (~200 B
  JSON per transition; production cooldowns bound growth to ~KB/day,
  but it is unbounded in principle). Mitigations: the append-path TTL
  refresh revalidates by etag (`If-None-Match` → 304), so map SIZE
  never taxes routing — only actual transitions pay a full download;
  `SegmentMap::prune()` exists and removes drained sealed entries, but
  its trigger is retention semantics (an entry must outlive its
  segment's READABLE data, which today is retained indefinitely). Wire
  prune when stream retention lands; revisit encoding (binary/zstd or
  an archive chain for cold lineage) only if transition volume ever
  outpaces pruning.
- **Producer sessions do not survive a split.** Producer idempotence
  state (Producer-Id → epoch/seq) is per SEGMENT: after a split the
  fresh child expects seq 0, so a producer must resync on
  `producer_seq_gap` (`Producer-Expected-Seq` header carries the
  target). Consequence: a batch whose outcome was ambiguous (e.g. 408)
  exactly when its segment sealed can commit on the parent AND, after
  resync, again on the child — the dedup window reopens at the
  boundary. Ladder D2 (pass 2b) demonstrated the underlying failure
  without producer headers at all: two 408-ambiguous batches were
  retried as new content and duplicated per-key sequences. The ladder
  driver is now an idempotent producer (retry same seq until
  unambiguous, resync on gap), which closes everything except the
  seal-coincident window. Production fix candidates: seed the child's
  producer table from the parent at split (map-save already knows the
  sealed offset), or reader-side (producer-id, seq) dedup across the
  lineage.

### Rebalancer (implemented)

Self-initiated: the laggard instance knows its own per-shard maintenance
lag (the sealer's stall, or the commit wedge if longer), so it initiates
the move (no leader). When `absorb_lag_max > 
REBALANCE_LAG_SECS` for 2 fleet ticks and the move cooldown passed, it
CAS-appends `{shard -> coolest fresh, healthy member of the active ring}`
to `fleet/overrides.json` and drops the shard from its serving map.
Everyone mirrors overrides.json into routing each fleet tick;
`effective_owner()` = override (if its target is in the active ring) else
rendezvous. An override to a non-member is void: it is never written, and
its target never opens the shard. The instance the ring assigns an
overridden shard opens it at its next tick (eager handoff), fencing the
previous holder's shard log — existing R2/R3 machinery.

Count balance (edge change #236): the rendezvous hash spreads shards
unevenly over members whose names differ in one digit (FNV-1a scores are
correlated: 64 shards over 8 members gave one member 33), and a lag move
needs a stalled shard. So each instance runs a count-balance task beside
its fleet tick, on the tick's period. An instance that is not lagging and
owns more than the fair share ceil(shards / members), with owners read
from `fleet/overrides.json` itself, writes the same override a lag move
writes for one of its shards that has no override naming a member (an
override to a non-member is void), to an active member
below the share whose lag is under half the lag threshold (the lag move's
target rule). It moves only after two consecutive reads saw the
imbalance (a hold restarts the count), once its own move cooldown has passed (counted from its boot
until its first move), and while no override in the document is younger
than the cooldown: the fleet makes at most one count move per cooldown,
and no count move within a cooldown of any move (a lag move keys on its
own mover's last move only). Targets are drawn from the active members
only, so a heartbeat outside the ring never receives a shard. An instance within the share in its mirror of the ring
reads nothing for it, and a read that finds no move holds the next for a
cooldown. Instances past the share take different targets: each
its own rank, by name, among them, of the members below the share
ordered by fewest shards. Return-home admits a return only within the
same share, so the two passes never undo each other.
`src/fleet/count_balance.rs`.

## 8. Validation plan

Docker ladder (all on this machine, 1 GB-limited containers to mirror
Compute). Since edge change #119 a fleet splits nothing (the gate in §2),
so D1, D2 and D4 take their splits on streams-1 alone outside fleet mode
(`bench/docker/compose.solo.yml`, `harness/phases.sh`) and run their order
checks through the fleet formed afterwards over the same PATH_PREFIX:

- D1: 3 servers + s3lite + 1 scaler; one per-key stream driven past 75 %
  → observe exactly one split, zero append errors during seal (clients
  retry the 410 within one round-trip), per-key order verified by the
  conformance checker across the boundary.
- D2: drive 4× limit → recursive splits to 4 segments; then idle →
  merges back respecting cooldowns; order verified continuously.
- D3: hot HOST, cool segments → rebalancer moves shards (no splits);
  maintenance lag injected → move fires at 60 s (the 2026-07 ladder
  injected it with the absorber pause, which layout 6 removed with the
  absorber; `bench/docker` still sets `ABSORB_PAUSE`, which the binary
  no longer reads, so D3 needs a new lag injection).
- D4: kill the scaler mid-split at every step (fault-point loop) →
  resumability; kill a server mid-move → fencing correctness.
- D5: 30-minute soak at mixed load with chaos (random container
  restarts), RSS ≤ envelope, zero data loss (checker), zero stuck
  segments.

Only after D1–D5 are green twice consecutively: the 4-instance Compute
cluster repeat of D1/D3/D5. Its C1 takes its splits the same way (the
owner's decision of 2026-10-08, T7): `harness/cluster-deploy.sh solo`
deploys streams-1 alone outside fleet mode, `harness/cluster-run.sh solo`
drives C1's load there, then `cluster-deploy.sh up` redeploys all four in
fleet mode over the same PATH_PREFIX and `cluster-run.sh` checks C1's
order through the fleet before C3 and C5.

## 9. Validation results (2026-07-24 / 25)

Full run journal: [bench/docker/LADDER-LOG.md](../bench/docker/LADDER-LOG.md).

The docker ladder ran eight passes. Every red rung converted into a
real fix; the harness itself needed as much hardening as the code.

**Product defects the ladder caught (all fixed):**

| defect | rung | consequence if shipped |
|---|---|---|
| zombie Db after a shard move (`begin_close` never closed slatedb) | p3 D2 | GC of a fenced owner deleted live SSTs — **data loss** |
| scaler `owns()` was ring-only; possession is the truth | p5 D1 | grandfathered shards evaluated by nobody — no stream ever split |
| absorb lag re-derived a shard from the WRONG hash (storage vs stream) | p6b D3 | rebalancer had no victim — shard moves never fired |
| in-flight work hung on a move | p1 D3 | one client batch lost per worker at each move |
| absorb-lag gauge froze after fencing | p1 D3 | phantom lag on an instance serving nothing |
| split crash between seal and map-save | design | sealed-but-live segment; appends bounce forever |
| backpressure starves the lag signal (sheds before commit) | p4b D3 | a wedged instance never rebalances |

**Harness defects (results-invalidating, all fixed):** fleet mode was
never enabled (`FLEET_PREFIX` unset) so early passes ran effectively
single-instance; an idle fleet shrank `desired` to 1 and collapsed the
ring (`FLEET_MIN`); the fresh-world preamble wiped the bucket while old
servers were still writing manifests into it (poisoned world); the
emulator OOM'd twice under cumulative load; the D3 stream hunt assumed
a fixed owner and sampled one port during the ownership settling
window; the D3 ownership probe polluted the stream it measured; and the
run monitor piped through `head`, which block-buffers and swallowed
every progress event.

**Rung evidence at its best (pass 7b/8, current build):**

- D1: 1,548,800/1,548,800 at 4,300 rec/s through a live split, zero
  errors, producer sessions resynced across the seal boundary.
- D2: 5.1–5.7 M records at 12–13.5 k rec/s against a 5 k/segment limit
  — recursive splits, then merges converging (map v10, 4 live/12
  sealed), full-lineage order verified.
- D3: `moving shard 010 -> streams-3 (absorb lag 64s)` → **eager open
  2 s later** → `returned 1 shard(s) to rendezvous owners` 62 s later.
  Trigger, handoff, and return-home in one rung.
- D4: injected crash in the seal→save window healed by `resume_split`
  in 527 ms; 1,292,800/1,292,800, zero client errors.
- D5: 30-min soak, 8 chaos restarts, 5,401,600/5,401,600, RSS inside
  the 1 GB envelope.

Production measurement on real Tigris (SIN): history reads (consumer
catch-up) **84 → 3,528 rec/s (42×)** with the scan-readahead fix, and
the 1 s producer→consumer guarantee re-validated on the scaling-era
binary (35/36 windows < 1 s, median p99 256 ms at 735 req/s).

Routing overhead for scaled streams: p50 +0.4 ms, p99 +53 ms (segmap
cache refresh — now etag-revalidated, so map size stays off the append
path).

Gate for the 4-instance Compute cluster: two consecutive fully green
passes — **met** (passes 13 and 14).

## 10. Prisma Compute cluster results (2026-07-25)

Four 1 GB instances in ap-southeast-1 against real Tigris, on the binary
built from the exact tree the docker gate certified.

| rung | transition | result |
|---|---|---|
| C1 | segment split under load | **PASS** 1,548,800 / 1,548,800 |
| C3 | one shard move (controlled) | **PASS** 601,600 / 601,600 |
| C5 | none — 30-minute soak | **PASS** 5,401,600 / 5,401,600 |

**~7.5 M records verified with zero loss**, including a real split, a
real rebalance (lag → move → eager open → drain → return-home) and a
half-hour soak at 3,000 rec/s with zero errors.

### Operational requirement: do not route traffic during ring convergence

Compute cold-starts instances one at a time. The ring is derived from
live heartbeats, so while the fleet is still coming up the ownership map
changes under load and shards move repeatedly mid-write. Load applied
~4 minutes after deploy (with `desired.json` still reporting `live=1`)
lost 371,900 acknowledged records; the identical workload on a stable
ring was clean:

| | converging ring | stable ring |
|---|---|---|
| accepted | 1,531,200 | 1,548,800 |
| abandoned | 17,600 | 0 |
| redirects | 3,107 | 47 |
| cold-start 404s | 148 | 0 |
| order check | FAIL | **PASS** |

Deploy procedure must wait for all N instances live and the ring
unchanged before routing traffic (the harness gates on 60 s of
stability). Related: Compute scales idle instances to zero and the
platform answers 404 while one wakes — clients must reach the fleet
through the LB, which wakes instances out-of-band.

Known cosmetic issue: `PUT /v1/stream/{name}` answers `409
not_ring_owner` instead of following `Streams-Replay-To`; the registry
descriptor is written first, so the stream is created regardless.

## 11. Future work (designed, not implemented)

### 11.1 Demand-proportional splitting

Today a hot segment splits in TWO, and one split per stream per scaler
tick. Reaching 1 GB/s from 1 MB/s therefore needs ~8 doublings, each
gated by `SCALE_COOLDOWN_SECS` (600), plus per-tick serialization of the
individual CAS transitions — **roughly 1.5–2 hours**, during which the
stream accepts a doubling staircase and 429-throttles the rest.

Pravega instead derives a split FACTOR from `rate / target`. We can do
the same, and the missing input already exists: the usage counters track
throttled requests, so demand is observable even while acceptance is
capped. Two changes:

- `split_factor ≈ ceil((accepted + throttled_estimate) / per-segment
  target)`, capped per round, splitting a segment into *k* children in
  one map transition (segmap already supports arbitrary split points).
- Lift the one-split-per-tick rule: split every eligible hot segment in
  a single map write, removing the serialization tail.

A pegged 1 MB/s → 1 GB/s stream then reaches 200+ segments in 2–3
rounds — **~10–20 minutes**, cooldown-dominated instead of
doubling-dominated. Note this is a policy-layer change over machinery
the ladder already validated (multi-way transitions use the same
seal → save → route path).

Why it matters: the throttle blinds the current signal. The scaler's
EWMA sees *accepted* bytes, and acceptance is capped at segment count ×
limit, so a 1 GB/s producer looks exactly like a 5 MB/s producer plus a
mountain of 429s. Kinesis has the same doubling behaviour, so this would
be a genuine differentiator rather than parity work.

### 11.3 Deterministic simulation testing — step 1 shipped

Most defects this campaign found were races and crash windows, which a
90-minute integration pass explores badly (several hid for multiple
passes because the race did not happen to fire). `src/dst.rs` now runs
our real `ShardEngine` against a seeded fault-injecting object store and
asserts four invariants, including a fencing-handoff scenario covering
the class that produced the pass-3 zombie-GC data loss. Remaining steps
(injectable clock, seeded fail points, multi-instance simulation) and the
honest limits of what simulation replaces: [DST.md](./DST.md).

### 11.2 Opt-in server-side request forwarding

Ring misses today return `409 + Streams-Replay-To`, so every client must
know how to reach each instance. That is deployment-specific (Compute
service IDs, k8s pod DNS, …) and leaks fleet topology into every SDK —
the cluster validation needed an explicit instance→URL map for exactly
this reason.

Proposal: keep replay-to as the default (fast, self-correcting, no
resource amplification) and add forwarding behind a request header or
server flag, so clients that cannot route still work. Requirements:

- hop counter; refuse to forward twice (ring transitions can briefly
  disagree — see the possession-vs-ring settling windows in §9)
- pass producer headers through verbatim: a forwarded-then-timed-out
  append is the same at-least-once ambiguity that corrupted ladder pass
  2b, now with two hops
- separate admission budget so proxied traffic cannot starve local
  commits
- still return the replay-to hint, so smart clients converge to direct
  routing
- **appends and point reads only.** Forwarding a long-poll or SSE read
  would pin a slot on two instances for the poll's full duration, and
  the platform edge admits only ~48–50 concurrent requests per instance

Costs to weigh: a forwarded request consumes an admission slot on both
instances (worst case halves effective fleet capacity), competes with
the ~50-concurrent outbound object-store budget that gates the WAL PUT
path, and turns a fast local failure into a cross-instance dependency —
a wedged instance could then consume slots fleet-wide. The current 409
keeps backpressure local.

Note the architecture already assumes a router tier (`routers/*.json`,
`SCALE_EDGE_LATENCY_MS`), so this is about collapsing an existing
component, not adding a concept.
