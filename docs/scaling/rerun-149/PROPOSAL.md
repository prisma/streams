# Engineering Proposal: Closing the `100k–10M` Cost, Burst-Reshaping, and Multi-Tenant Gaps After `prisma/streams#149`

**Date:** 2026-12-13  
**Companion Report:** [`REPORT.md`](./REPORT.md) (*Entity-Count Ramp Rerun After `prisma/streams#149`*)  
**Evaluated Commit:** `6c747e67371fbf8f9c2ed943df2789b0c27b0a02` (`origin/slate`)  
**Target Audience:** Prisma Streams Engineering Team  
**Pricing & Cost Basis (Owner's Compute / Tigris Basis, 2026-11-01):**
- **Infrastructure cost:** `$30.00 / instance-month` (`1 vCPU, 1 GiB RAM, 1 GB NVMe`); Tigris Class A `$2.50 / million` (`$0.0025 / 1k`); Tigris Class B `$0.25 / million` (`$0.00025 / 1k`); Tigris storage `$0.015 / GB-month` (`2,592,000 s/month`).
- **Workload revenue (1 touch/hour = 720 touches/month):**
  - **Streams** (`1 × 400 B` append billed at `1 KB` min produced @ `$0.04/GB` + `400 B` consumed @ `$0.04/GB` + `400 B` retained @ `$0.02/GB-mo`): **`$0.0000461 / stream-month`** (`$46.10 / mo` at `1M` streams).
  - **Queues** (`send` + `claim` + `ack` = `3` ops × `720` @ `$0.30 / million`): **`$0.000648 / queue-month`** (`$648.00 / mo` at `1M` queues).

---

## 1. Executive Context: What `6c747e67` Proved Under Real WAN Load

Before examining the remaining scale and unit-economics bottlenecks, it is worth stating clearly how much architectural ground `origin/slate` at `6c747e67` closed compared to the 2026-11-02 manual ramp:

1. **Zero admission sheds and zero OOM kills across all 24 WAN steps.** Under live dual-edge traffic (`edge-london` at `43 ms` RTT and `edge-kansas` at `143 ms` RTT), cells grew autonomously from `1 → 36` shards / `1 → 36` instances (`stream one`) and `1 → 39` shards / `1 → 12 → 7` instances (`queue one`) with **0 OOMs** and **0 steady-window sheds**. Memory governance (`compute-1g.env` bulk-transfer gating, single-subcompaction prefetch limits, mimalloc with THP disabled, and admission shed lines) held cleanly.
2. **Native Queues + `#149` single-fleet consolidation delivered a major latency and compute win.** Running `queue one 1,000,000` on one autoscaling fleet (`#284`, `#285`, S3b) required **4× fewer instances** (`7.99` mean live instances vs `32` separate single-instance cells on 2026-11-02) and cut **p99 latency by 45%** (`850 ms` vs `1,554 ms`, and `895 ms` vs `1,158 ms` at `100,000`). Once queues were created at `100,000`, `57,321` steady-window touches completed with **0 touch errors** (`99.71%` first-attempt window held).
3. **Transport and admission readiness worked out of the box.** `STORE_HTTP2=1`, dual HTTP/1.1 + prior-knowledge HTTP/2 serving (`7e682dd7`), and `ADMIT_MAX_INFLIGHT=4096` (`66560765`) required zero server patches.
4. **The Dec 10–12 billing-rollup optimizations (`d3bb0d03`, `3c4516f6`, `bcfa5aee`, `2de7e4c9`, `5c5602ac`, `6c747e67`) made baseline metering very cheap.** At `100` and `10,000` streams, enabling `BILLING_MODE=required` + `ROLLUP=1` added only **`+$1.92/mo`** (`+0.001` cores, `+3.7 MB` RSS) and **`+$5.65/mo`** (`+0.003` cores, `+23.0 MB` RSS), respectively. For queues, `telemetry` store cost stayed under **`$4.37/mo` (`0.1%` of cell cost)** even at `1,000,000` queues.

### Summary of Findings Addressed in This Proposal

All remaining gaps trace to seven specific mechanisms in `6c747e67` that only become visible under **uncompressed real-time timers**, **10× unpaced onboarding shocks**, **100k–1M low-rate entity populations**, and **WAN object-store RTTs**:

| # | Area | Measured Symptom in `REPORT.md` | Primary Root Cause in `6c747e67` | Target Outcome After Fix |
|---|---|---|---|---|
| **P1** | **Steady-state unit economics & 36–39 shard fan-out** | `stream one 1M`: **`$3,927/mo`** (`85.2×` rev, 34.6 inst / 36 shards). `queue one 1M`: **`$4,706/mo`** (`7.26×` rev, 7.99 inst / 39 shards, `2,804/s` SST GETs). | `HANDLE_MAX_RESIDENT=8192` couples clean handle residency to `Axis::Streams` splitting; `streams-1..3` trap at `414–425 MB` RSS between `rss_hot` (`400 MB`) and `pressure_release` (`475 MB`), oscillating `32↔36` instances; unpinned SST Bloom/index blocks + unmerged sealed spans amplify cold Class B reads. | `stream one 1M`: **`~$310–$360/mo`** (`>10×` cut). `queue one 1M`: **`~$450–$650/mo`** (**`~0.7×–1.0×` rev — profitable**). |
| **P2** | **10× burst creation failures (`one` tenancy)** | Uncreated entities: `401` (`queue one 100k`), `8,190` (`stream one 1M`), `15,144` (`queue one 1M`) via `119k–200k` `503 forward_failed` & `7.5k` `503 shard_opening`. | Single global topology intent serializes splits (`~75 s/split`); `.http1_only()` peer forwarding + `unanswered(read=false)` marks idempotent `PUT` creates non-retryable `503 forward_failed`; queue creates block on `ShardEngine` open without waiting out child cutover. | **`100%` creation success** on 10× bursts (`900k` entities); topology `1→32` doubling in **`~4–5 min`** vs `~38 min`. |
| **P3** | **Multi-tenant (`each`) `100k` tracker ceiling** | `stream each 100k`: `32,063/90k` created (`582k` `503 container_tracker_capacity`). `queue each 100k`: `62,670/90k` (`285k` `503`s). | `MAX_TRACKED_PROJECTS=32,768` pins every single-request create for `IDLE_EVICT_MS=300 s` (`in_use`), while `split_demand` waits `600 s` before splitting `1` shard. | **`100%` burst onboarding** at `100k+` tenants on 1–2 instances with **zero `container_tracker_capacity` refusals** and intact rate-limit security. |
| **P4** | **Multi-tenant (`each`) auth feeds toward `1M`** | `100k` tenants = `91.5 MB` JSON on `/tmp` (`tmpfs`), `42–63 s` reload. `1M` tenants (`~915 MB` JSON) cannot fit in a `1 GiB` VM. | Triple RAM copy (`deploy/app-server/feeds.ts` Bun `JSON.parse` + `/tmp` tmpfs files + Rust `HashMap` with inline 88-byte `ProjectQuotas`) + `O(N log N)` `Debug`-string SHA-256 digest on reload. | `1M` tenants in **`~85–95 MiB` RAM** and **`< 300 ms` reload** (binary indexed feed + deltas); `10M` via signed claims + revocation delta feed. |
| **P5** | **Autoscaler `1↔2` instance sawtooth at `100k`** | `1→2→1→2` oscillation across all four `100k` runs (`stream/queue`, `one/each`); masked locally by `--scale-in-secs 0` + `10 s` split sustain. | Timer inversion (`SCALE_IN_SECS=300 < SHARD_SPLIT_SUSTAIN_SECS=600`), no `split_sustaining` shrink veto, and `SOLO_SPLIT_LINE_PCT=50%` (`live=1`) vs `70%` (`live=2`) limit cycle on multi-shard solo instances. | Monotonic scale-out and settle (**0 sawtooth cycles**); local compressed ramp validates real timer ratios (`60×` across all timers). |
| **P6** | **`N=1` fleet baseline (`$12/mo`) & telemetry scale polish** | `fleet` tier costs `$12.02/mo` at `N=1` (`$301.83/mo` at `N=35`). `stream one 100k` `telemetry` Class B jumped to `29.5/s` (`$21.08/mo`); `stream one 1M` billing drain stalled (`lastOkAgeSecs=8,400 s`). | 1 Hz `GET /operator/data.json` calls `peek_heartbeat_set()` (`store.list("fleet")` + `N` unconditional `GET`s every second!); `UsageRollup` SSTs (`74 MiB` at `100k`) thrash `16 MiB` `TELEMETRY_CACHE_BYTES`; `drain_once` runs `1,000` sequential `registry.get()` calls and `system_append` has only 1 un-retried relay hop. | `N=1` fleet overhead **`$12.02 → ~$1.50/mo`** (`-88%`); `100k` telemetry **`$21.08 → <$4/mo`**; continuous sub-30 s billing drain at `1M` streams. |
| **P7** | **Path to `10,000,000` entities** | Blocked at `1M` by burst creation, cost, `MAX_LEAVES=64` (`topology_at_max` at `~26k` resident/shard), and `bench-s3` 64-caller lease cap. | Per-shard entity density is artificially capped by `8,192` full handles rather than CPU/throughput (`10M` hourly touches = `2,778/s`, needing only `~28–36` vCPUs). | Single cell holds **`10M` low-rate `one`-tenancy entities** in `32–64` shards; multi-cell routing scales `each` SaaS fleets horizontally. |

---

## 2. Detailed Proposals

---

### Proposal 1: Steady-State Unit Economics — Decoupling Handle Residency From Shard Splitting, Eliminating the `400 MB` RSS Scale-Out Trap, and Cutting Cold Read Amplification

#### 1.1 Symptom & Evidence

At `100,000` and `1,000,000` hourly-touched entities, steady-state monthly cost is dominated by **shard fan-out (`36–39` shards)** and, on `stream one 1M`, **instance count (`34.6` instances)**:

| Run & Step | Mean Inst / Shards | Total CPU (cores) | Compute $/mo | `shard` Tier A/s / B/s ($/mo) | `fleet` Tier $/mo | `registry` Tier $/mo | `telemetry` Tier $/mo | Total $/mo | Cost / Revenue |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `stream one 100k` (Nov 2 manual) | 1.00 / 1 | — | $30.00 | 10.8 / 32.6 ($91.11 total S3) | $0.00 | — | $0.00 | **$121.11** | 26.3× |
| `stream one 100k` (`6c747e67`) | 1.17 / 6 | 0.128 | $35.07 | 28.47 / 50.89 (**$217.43**) | $13.30 | $7.16 | $21.08 | **$294.17** | **63.8×** |
| `stream one 1M` (Nov 2 manual) | 1.00 / 1 | — | $30.00 | — ($270.74 total S3) | $0.00 | — | $0.00 | **$300.74** | 6.5× |
| `stream one 1M` (`6c747e67`) | 34.60 / 36 | 2.220 | **$1,038.12** | 240.90 / 1,280.84 (**$2,390.98**) | **$301.83** | **$97.62** | **$96.36** | **$3,927.21** | **85.2×** |
| `queue one 100k` (`6c747e67`) | 1.63 / 6 | 0.186 | $49.02 | 48.29 / 160.23 (**$416.73**) | $16.01 | $9.87 | $1.40 | **$493.29** | **7.61×** |
| `queue one 1M` (`6c747e67`) | 7.99 / 39 | 2.789 | $239.79 | 364.52 / 2,904.92 (**$4,244.45**) | $58.73 | $158.30 | $4.37 | **$4,706.22** | **7.26×** |

Three raw `steps.jsonl` / `probe-w1.json` facts stand out:
1. **CPU is almost idle at 1M entities:** Across the entire fleet, `stream one 1M` uses only **`2.22` CPU cores** (`~0.064` cores/instance across 35 instances!) and `queue one 1M` uses **`2.79` CPU cores** (`~0.35` cores/instance across 8 instances). Aggregate workload is `277.8` touches/s (`555.6` HTTP req/s for streams; `833.3` HTTP req/s for queues).
2. **`stream one 1M` did not merely "scale in slowly" — it was trapped in a `32 ↔ 36` instance limit-cycle oscillation:** In `r149-so-1797095267/changes.jsonl`, after reaching 30 instances and 36 shards at `+3,597 s`, the cell scaled in `30 → 29 → 28 → 27`, then **scaled right back out** `27 → 35` (`+4,527..4,737 s`), scaled in `35 → 32`, scaled out `32 → 34`, scaled in `34 → 32`, and scaled out **`32 → 36` at `+7,192..7,283 s`** — every single grow triggered by `rss_max=419..425MB (<live+1>)`! In `c1000000/probe-w1.json`, `streams-1` (`413.6 MB`), `streams-2` (`414.6 MB`), and `streams-3` (`418.2 MB`) each held **1 shard** (`~5,200` resident handles, `542–1,053` cached descriptors) at **2.6× the RSS** of `streams-31..34` (`156–169 MB`) holding the exact same 1-shard load.
3. **Cold storage ops dominate `shard` tier cost in two distinct ways:**
   - On **`stream one 1M`** (`shard` tier `$2,390.98/mo`), `cells_s` shows `shard/wal/put = 223.70/s` (`$1,450/mo` Class A), **`shard/meta/get = 1,143.90/s`** (`$741/mo` Class B — layout-6 sealed record segment objects read on `GET /v1/streams/{name}/records` from offset 0!), `shard/manifest/get = 99.26/s`, `shard/sst/get = 54.28/s`, and `shard/compactions/get = 52.81/s`.
   - On **`queue one 1M`** (`3,185.31` total cell Class B/s; `shard` tier `2,904.92` Class B/s + `364.52` Class A/s = `$4,244.45/mo`, `90.2%` of total cost, plus `241.00/s` `registry/meta/get` and `33.24/s` `fleet` Class B), `cells_s` shows **`shard/sst/get = 2,804.34/s`** (`$1,817/mo` Class B alone — **`10.1` SST GETs per cold hourly queue touch!**) and **`shard/wal/put = 345.17/s`** (`$2,237/mo` Class A — `1.24` WAL flushes per queue touch because `833` writes/s are diluted across `39` independent shard WALs!).

#### 1.2 Code-Level Root Cause

1. **`HANDLE_MAX_RESIDENT = 8,192` is miscalibrated by non-handle heap terms and wired directly to shard splitting:**
   - `deploy/profiles/dedicated-cell.env:209` and `shared-cell.env:372` pin `HANDLE_MAX_RESIDENT=8192` from `src/dst/tests/latch_calibration.rs:91-125` (`47 MB / 5,687 B = 8,192`).
   - Inspection of `latch_calibration.rs:41-58` shows that `touch()` issues `PUT /v1/stream/cal{i}` + `POST` and then `seal_all()`, measuring `heap_in_use()` **without evicting `Registry::DescriptorCache`, `TailRing` batches, or `Usage::Counters`**. It therefore charges ~`5.1 KiB` of registry, ring, and usage heap to `clean_slope` (`5,687 B`), even though a clean `StreamHandle` (`src/shard.rs:133-165`, `StreamState` at `src/shard.rs:104-131` with empty `ProducerRows`, `seqs`, `QueueState`, `HotRows`, `PendingPages`) occupies **`~500–650 B`**.
   - `src/topology/policy_loop.rs:531` feeds `(shard.resident_streams, shard.handle_max_resident)` directly into `Axis::Streams` (`src/topology/policy.rs:16`), and `ResidentPeak` (`src/shard/resident/peak.rs:39-44`) reports pre-eviction peak residency over `HANDLE_IDLE_EVICT_SECS = 600 s` (`src/config/cli.rs:582`). With 1M entities touched hourly, `1,000,000 × (600 / 3,600) = 166,667` handles are touched per 10-minute window (`166,900` measured on `stream one 1M`, `157,863` on `queue one 1M`). At the 70% split threshold (`5,734` handles/shard), **clean cache residency alone forces `⌈166,900 / 5,734⌉ = 30–39` shards** despite `< 6%` shard write-rate utilization (`278/s` vs `SHARD_APPENDS_CEILING = 5,000/s`).
   - Worse, `dedicated-cell.env:233-258` and `shared-cell.env:405-430` were sized for a **1-shard fleet-off cell** (`TAIL_RING_BYTES = 8 MiB` *per engine*, `L0_SST_SIZE_BYTES = 32 MiB` *per engine*, `MAX_UNFLUSHED_BYTES = 64 MiB` *per engine*, `SHARED_CACHE_BYTES = 32 MiB` *shared across all engines*). Fan-out to 36–39 shards dilutes WAL batching by 36–39×, adds `~1.7` billed `404` manifest/compaction polls/s per open shard DB (`store.json`), and leaves only `~5–6 MiB` of `SHARED_CACHE_BYTES` per shard on a 5–6 shard/instance node.

2. **Threshold inversion between `RSS_HOT_SHARE` (`80% = 400 MB`) and `at_pressure_release_line` (`95% = 475 MB`) creates the `stream one 1M` `32 ↔ 36` instance trap:**
   - During the initial 900k-stream burst on `streams-1..3` (each holding 2–6 busy shards, `204k` cached descriptors, active memtables, and full `foyer` caches), their Linux `/proc/self/statm` RSS rose to `414–468 MB`.
   - Under continuous steady traffic (`554` req/s), `IdlePolicy::release_due` (`src/bootstrap/idle.rs:601-619`) never fires because `QUIET = 120 s` requires zero arrivals (`arrived()` resets on every request). `IdlePolicy::pressure_release_due` (`src/bootstrap/idle.rs:308,561`) only releases `shared_cache` (`32 MiB` foyer, ~64 MiB RSS with page overhead) and `telemetry.cache` (`16 MiB` foyer) at **`95%` (`475 MB`)**, and `rss.rs:60` `purge_due` only runs strictly above **`100%` (`500 MB`)**. Below `475 MB`, `warm_trim` (`>= 375 MB`, `src/bootstrap/idle.rs:316,326`) sweeps expired descriptors and calls `mi_collect(true)` (which cannot free non-empty mimalloc pages fragmented by retained foyer blocks and `DescriptorCache::retained`), leaving `streams-1..3` permanently parked at **`413–425 MB`**.
   - Meanwhile, `Demand::hot_needs` (`src/fleet/planning.rs:190,247,345-358`, `#243` Amendment A2 `aa8b4fdf`) triggers `rss_hot` at **`80%` (`400 MB`)** across any member holding `>= 2` shards (`max_movable_rss_mb`). At `36` shards:
     - When `live == 36`, every instance owns `1` shard (`max_movable_rss_mb = 0` -> `need_hot = 0`), so `Gate::decide` (`src/fleet/hysteresis.rs:149-154`) shrinks `1` instance every `300 s` (`36 → 35 → 34 → 33 → 32`).
     - As soon as `count_balance` places a 2nd shard onto `streams-1`, `streams-2`, or `streams-3` (`rss = 414–425 MB >= 400 MB`), `max_movable_rss_mb` breaches `400 MB` for `cpu_sustain` (`30 s`) and grows the fleet `live + 1` every `30 s` right back to `36`!

3. **Cold Native Queue SST amplification (`2,804.34 shard/sst/get/s` at `1M`):**
   - After `HANDLE_IDLE_EVICT_SECS = 600 s`, a queue's `StreamHandle` and `NativeHot` (`src/shard/resident.rs:39-105`) are evicted. On the next hourly touch (`send`, `claim`, `ack` as 3 separate requests), `ShardEngine::load_tail` (`src/shard/handle_load.rs:27-63`) probes `tail_key` (miss across sorted runs) then `queue_tail_key`, and `CommitTransaction::warm_native` (`src/shard/transaction/native_queue/warm.rs:95-271`) loads `StateRow`, `QueueGauges`, scans `claim::FAMILIES` via `scan_with_options`, reads `RANGE` bitmap rows, and on `ack` reads `DELIVERY` + `RANGE` rows.
   - Because `deploy/profiles/dedicated-cell.env:223-233` leaves SlateDB's cache-on-write data-block insertion active inside a single `32 MiB` `SHARED_CACHE_BYTES` shared across 5–6 shard DBs (`~5.5 MiB/shard`), memtable flushes continuously evict SST **index and Bloom-filter blocks**, turning every cold point lookup / range-scan seek into multi-run S3 range GETs (`~10.1` SST GETs/touch).

4. **Cold Stream sealed-segment amplification (`1,143.90 shard/meta/get/s` at `1M`):**
   - `s3lite` (`src/bin/s3lite/emulator.rs:230-241`) classifies layout-6 sealed record segment objects under `shards/<prefix>/...` as `shard/meta/get`. Over a multi-hour run, each stream's 3–4 hourly 400 B records are sealed into 3–4 separate segment objects. Reading from start (`GET /v1/streams/{name}/records`) misses the 8 MiB `chunk_cache` (`src/spill/cache.rs`) and issues 1 GET to the run-index plus 1 range GET per historical segment object (`~4.1` GETs/touch).

#### 1.3 Proposed Changes

1. **Lever 1A — Two-tier handle residency (`ColdTailTable` vs active `StreamHandle`) and decoupling `Axis::Streams` from clean cache occupancy:**
   - Extract a compact, lock-free or sharded **`ColdTailEntry`** (`hash: [u8; 16]`, `next: u64`, `absorbed: u64`, `ts: i64`, `logical: u64`, `last_touch_s: u32`, `flags: u8` [closed, native_queue, has_usage] — **56 bytes/entry**, `~64–72 B` with SwissTable overhead) held in a per-shard `ColdTailTable` capped at **`262,144` entries (`~18 MiB`/shard)** or an instance-wide budget (`64 MiB` = **`~1,000,000` cold tails per instance**).
   - Allocate a full `Arc<StreamHandle>` (`Mutex<StreamState>`, `Notify`×2, `TailRing`, `HotRows`, `StreamPressureBinding`) **only while a stream/queue is dirty (`absorbed < next`), has active waiters/producers, or is in an active commit group**; demote clean idle handles into `ColdTailTable` after `60–120 s`.
   - **Decouple `Axis::Streams` (`src/topology/policy_loop.rs:531`) from clean handles:** feed **pinned/dirty handles** (or active write/CPU/committer load: `Axis::Appends`, `Axis::Committer`, `split_demand`) into `Axis::Streams` against `HANDLE_MAX_RESIDENT`, never clean idle tails. Then `1,000,000` 1-touch/hr entities stay on **1–4 shards** instead of splitting to **36–39 shards**, while a shard with `> 5,734` genuinely active/unsealed streams still splits as designed.
   - *Formal invariants:* `TLA-005` (`CommitGroups.tla`), `TLA-011` (`ServingOwnership.tla`), and `TLA-016`/`TLA-018` (`SealSpill.tla`, `SealRead.tla`) are unaffected because `ColdTailEntry` only caches committed `absorbed == next` tails for an open engine incarnation and is dropped atomically on engine retirement (`TLA-005-F5`).

2. **Lever 1B — Fix the `400 MB` vs `475 MB` RSS hysteresis inversion & add multi-step post-burst scale-in:**
   - **Eliminate the RSS dead-zone (`400–475 MB`):** In `src/bootstrap/idle.rs:316,326` (`warm_trim`, triggered at `75% = 375 MB`), also evict `DescriptorCache::retained` down to 25% of `REGISTRY_RETAIN_MB` and trim/rotate `shared_cache` generations when `rss_mb >= 380 MB` (strictly *below* `RSS_HOT_SHARE * ADMIT_RSS_SHED_MB = 400 MB`), followed by `collect_on_every_worker` on **both** the HTTP runtime and `slatedb_runtime` (note `warm_trim` at `src/bootstrap/idle.rs:331` currently skips `collect_on_every_worker(&tokio::runtime::Handle::current())` on parked HTTP workers!).
   - **Gate `rss_hot` on accounted movable shard memory:** In `src/fleet/planning.rs:247,346`, require *both* `beat.rss_mb >= 400 MB` *and* movable per-shard footprint (e.g., `owned_shards >= 2` with `resident_streams` + `unabsorbed_bytes` exceeding 1 shard's share), so a single-shard allocator high-water mark cannot cause `32 ↔ 36` ping-pong when a second tiny shard arrives.
   - **Proportional scale-in after large burst overshoots (`src/fleet/hysteresis.rs:149-154`):** Keep `cur.count - 1` when `cur.count - shrink <= 3`, custom-stepping only when `cur.count - shrink >= 4` and `cores_used <= 0.5 * shrink * scale_in_util` by `((cur.count - shrink) / 3).clamp(1, 4)` per `SCALE_IN_SECS` window (draining the top `k` ordinals concurrently; `RingMembership.tla` / `TLA-049` already models concurrent draining members above `count`). Post-burst settle from `36 → 4` instances drops from `9,600 s` (2.7 h) to `~2,400 s` (40 min).

3. **Lever 1C — Pin SlateDB SST Filter + Index blocks & fast-path depth-1 Native Queues:**
   - Configure SlateDB's block cache / `foyer` policy (`src/runtime/block_cache.rs`, mirroring `3c4516f6`'s `rollup_cache_policy()`) with a **reserved meta-cache partition (`24–32 MiB` dedicated to SST index & Bloom-filter blocks, exempt from cache-on-write data-block eviction)** and skip caching write-once data blocks on compaction/flush when `TAIL_RING_BYTES` / `NativeHot` already serves hot reads. For `1,000,000` queues (~3–4M live KV rows), 10-bit/key Bloom filters + index summaries take **`< 8 MiB` total**, eliminating negative-run SST probes across sorted runs.
   - **Inline single-message `NativeQueue` hot state (`TLA-046` / `KANI-109..111`):** In `StateRow` (`src/native_queue/rows.rs`), embed an optional inline slot for **1 active/available delivery summary** (offset, lease_gen, deadline, payload page pointer) when queue depth `<= 1`, and keep `ColdTailTable` seeded with `(queue_tail, StateRow)` (`+96 B` for queues). For the common depth-1 `send → claim → ack` pattern (and especially with `POST /v1/queues/{name}:ops` batching `ack + claim`), cold SST GETs drop from `~10.1/touch` to **`0–1/touch`**.

4. **Lever 1D — Multi-hour sealed-span coalescing & owner-local `DescriptorCache` TTL:**
   - Raise `DescriptorCache` TTL (`src/registry.rs:826`) from `30 s` to **`1,800 s` (30 min)** for streams/queues whose shard is **currently open locally** on this instance (every local lifecycle mutation, delete, recreate, or shard close/handoff already calls `registry.invalidate()`, preserving `TLA-001` exactness; non-owners keep `30 s`).
   - Add a low-priority **small-span segment merge** trigger in `src/spill/gc/merge.rs` (`TLA-019`) when multiple sealed segment objects hold `< 4 KiB` adjacent spans for the same active stream hashes, collapsing 3–4 historical range GETs on `GET .../records` (from start) into **1 GET**.

#### 1.4 Expected Quantified Impact

At `1,000,000` hourly-touched entities (`277.8` touches/s):
- **`stream one 1,000,000` (`2` instances, `2–4` shards vs `34.6` instances, `36` shards):**
  - Compute: `$1,038.12 → $60.00/mo` (`2` instances at `~1.1` vCPU/inst or `3` instances = `$90.00/mo`).
  - `shard` Class A (WAL + seal): `240.9/s → ~15–22/s` (`2–3` shards × `~7/s` WAL puts) = **`$97–$142/mo`** (down from `$1,561/mo`).
  - `shard` Class B (merged segments + manifest): `1,280.8/s → ~180–280/s` = **`$117–$181/mo`** (down from `$830/mo`).
  - `fleet` + `registry` + `telemetry` (with Proposal 6): `$495.81 → ~$25–$40/mo`.
  - **Total `stream one 1M`:** **`$3,927.21/mo → ~$300–$390/mo` (`>10×` reduction; `$0.00030–$0.00039 / stream-mo`)**.
- **`queue one 1,000,000` (`3–4` instances, `4` shards vs `7.99` instances, `39` shards):**
  - Compute: `$239.79 → $90.00–$120.00/mo`.
  - `shard` Class A (4 shards' WAL flushes vs 39): `364.5/s → ~32–40/s` = **`$207–$259/mo`** (down from `$2,362/mo`).
  - `shard` Class B (pinned Bloom/index cache + `ColdTailTable` + inline depth-1 `StateRow`): `2,904.9/s → ~150–280/s` = **`$97–$181/mo`** (down from `$1,882/mo`).
  - `registry` + `fleet` + `telemetry`: `$221.40 → ~$30–$50/mo`.
  - **Total `queue one 1M`:** **`$4,706.22/mo → ~$425–$610/mo` (`7.26×` revenue → `0.66×–0.94×` revenue — net profitable on `$648/mo` revenue!)**.

#### 1.5 Verification

- **Unit & Calibration Tests:** Fix `src/dst/tests/latch_calibration.rs` to isolate `StreamHandle` + `ColdTailEntry` memory from `DescriptorCache` and `TailRing`; add unit tests asserting `ColdTailTable` memory bounds (`<= 72 B/entry`) and `Axis::Streams` ignoring clean cold entries.
- **DSTs:** Extend `history_recovery` (`idle_stream_handles_evict_and_reload`), `queue_product`, and `fleet_desired` (`rss_hot` + multi-step scale-in hysteresis tests).
- **WAN Re-test Criteria (`r149`):** `stream one 1M` settles at `<= 4` instances / `<= 4` shards with `0` `32↔36` RSS oscillations and `< $400/mo`; `queue one 1M` settles at `<= 4` instances / `<= 4` shards with `shard/sst/get < 300/s` and `< $650/mo` (`<= 1.0×` cost/revenue).

---

### Proposal 2: Surviving Instantaneous 10× Creation Bursts — Parallel Disjoint-Leaf Doubling, HTTP/2 Peer Forwarding, and Idempotent Create Ride-Through

#### 2.1 Symptom & Evidence

Every 10× step that crossed `100,000` (queues) or `1,000,000` (streams & queues) under `one` tenancy failed creation during mid-burst reshaping while maintaining **zero sheds and zero OOMs**:

| Step | New Entities | Created / Uncreated | Burst Duration (Rate) | `503 forward_failed` | `503 shard_opening` | `503 queue_unavailable` | Transport Errors | Post-Create Steady Window |
|---|---:|---:|---|---:|---:|---:|---:|---|
| `queue one 100k` | 90,000 | `89,599` / **`401`** (`99.55%`) | `108.7 s` (`897/s`) | `5,352` | `7,264` | `214` | `0` | **0 touch errors** (`100.0%` held) |
| `stream one 1M` | 900,000 | `891,810` / **`8,190`** (`99.09%`) | `360.7 s` (`2,532/s`) | `119,667` | `0` | `0` | `338` | **0 window errors** (`99.97%` held) |
| `queue one 1M` | 900,000 | `884,856` / **`15,144`** (`98.32%`) | `700.2 s` (`1,286/s`) | `200,673` | `7,550` | `1,435` | `523` | `99.9%` of existing queues held |

#### 2.2 Code-Level Root Cause

1. **Serialized single-intent topology splits cannot track a 10× arrival shock:**
   - `Demand::plan` (`src/fleet/planning.rs:438`) clamps `need = wanted.min(shards).max(waiting)`. Entering `1M` on `6` shards caps the fleet at `6–7` instances until splits complete.
   - `Policy::gate` (`src/topology/policy.rs:610-626`) serializes all splits behind a **single cell-wide intent** (`view.intent_live`), `SHARD_EMERGENCY_SUSTAIN_SECS = 45` (`src/config/cli.rs:513`), and `SHARD_TOPOLOGY_COOLDOWN_SECS = 60` (`src/config/cli.rs:531`, bypassed only during `rise` when `split_demand > 0`, which itself requires **`600 s`** of `self.fleet` sustain in `src/topology/policy.rs:422`!).
   - Consequently, growing `6 → 36` leaves took **`3,597 s` (~60 minutes, ~72–110 s per split)** on `stream one 1M`, while all `900,000` creates arrived in the first **`361 s` (6 minutes)** on just `2 → 6` instances!

2. **`.http1_only()` peer forwarding + `unanswered(read = false)` turns transient peer/cutover stalls into non-retryable `503 forward_failed`:**
   - `PeerClient::forward_client()` (`src/peer.rs:124-137`) builds `reqwest::Client` with **`.http1_only()`**. Even though `streams-slate` already serves HTTP/2 prior-knowledge on its listener (`7e682dd7`), every concurrent forwarded request between instances requires its own TCP/HTTP1.1 connection. At `2,500–5,000` creates/s across `2–6` instances, `~65–85%` of creates are forwarded (`1,600–4,000` concurrent peer HTTP/1.1 requests), driving socket-pool churn, keep-alive close races (`IncompleteMessage`, which is `!error.is_connect()`), and `forward_place` / owner queueing.
   - In `src/http/forward.rs:498,524-561`, `read` is `matches!(held.method, Method::GET | Method::HEAD)`. For `PUT /v1/streams/{name}` and `PUT /v1/queues/{name}`, `read` is **`false`**. Any non-connect transport error or timeout past `answer_bound = open_wait (10 s) + 5 s = 15 s` calls `unanswered(false, refused)` → **`503 forward_failed` (`Retry-After: 1`, `"retryable"` omitted / non-retryable)**!
   - **Why `PUT` create is safe to retry unlike plain `POST` append:** `CreationService::create_of_kind` (`src/application/creation/product.rs:116`) and `PUT /v1/queues/{name}` (`src/application/queues.rs:379-395`) are **idempotent** (`200 OK` when the stream/queue already exists with matching config). Yet:
     - `@prisma/streams` (`sdk/scripts/refusal-schedule.json`) refuses to retry any `503` without `"retryable": true`; and
     - `bench.r149`'s `State::create` (`bench/ramp/population-mode.patch:117-161`) retries `503` at most **10 times with a fixed `500 ms` sleep (`5 s` total budget)** — shorter than a single shard split + move cutover or `Retry-After: 3` `shard_opening` window!

3. **Why queue creates hit `7,264–7,550` `503 shard_opening` (`Retry-After: 3`):**
   - Stream `PUT /v1/streams/{name}` only checks `foreign_create` and writes `registry/v5/...` to S3 without opening `ShardEngine`.
   - Queue `PUT /v1/queues/{name}` (`src/application/queues.rs:379-392`) writes the registry descriptor **and** immediately submits `NqOp::Create` to the `ShardEngine`. During a split's cutover (`'T'` written on parent → `topology.json` CAS → child open taking `0.8–3.5 s` under heavy S3 load) or a planned room move, `ShardDirectory` (`src/shard_directory/retired.rs:87-97`, `src/sharddir.rs:687`) returns `503 shard_opening` (`Retry-After: 3`). Note also that if `create_queue_stream` succeeded in S3 and `NqOp::Create` returned `503 shard_opening`, every retry re-reads `registry.get(&sref)` before re-attempting `NqOp::Create`.

#### 2.3 Proposed Changes

1. **Wave-parallel disjoint-leaf splits during `Doubling` (`src/topology/` & `TLA-045`):**
   - Note that with **Proposal 1A**, a 1M low-rate creation burst will only need `1–4` shards (not `36–39`), eliminating 90% of mid-burst splits immediately.
   - For high-throughput workloads that *do* need rapid fan-out (`1 → 32` shards), replace the single cell-wide intent file (`topology/intent.json`) with **prefix-scoped intents (`topology/intents/<prefix>.json`)** and an atomic multi-leaf `topology.json` CAS (or concurrent actors per disjoint prefix subtree, since `0*` and `1*` share zero SlateDB state, zero fences, and zero segment lineage!).
   - In `Policy::split_candidate` (`src/topology/policy.rs:422`), allow `self.fleet` (`split_demand > 0`) to fire on **`SHARD_EMERGENCY_SUSTAIN_SECS` (`15–30 s`, down from `45 s`)** instead of `split_sustain_ms` (`600 s`) whenever `split_demand >= view.leaves.len()`. Growing `1 → 32` shards becomes **5 parallel doubling waves (`~4–5 minutes` total)** instead of 31 serial splits (`~38 minutes`).
   - *Formal invariants:* `TLA-045` (`TopologyReconfiguration.tla`) proves split safety for one parent `P → {P0, P1}` via source fence, checkpoint, seeded clones, `'T'`, and publish. Because sibling subtrees `P_a` and `P_b` (`P_a` not a prefix of `P_b`) have disjoint key ranges and disjoint `ShardEngine`s, parallel execution commutes; extend `TopologyReconfiguration.tla` with a 2-disjoint-leaf configuration (`MC_TopologyReconfiguration_parallel_siblings.cfg`) verifying `topology.json` CAS serialization.

2. **Switch `PeerClient` to HTTP/2 prior knowledge & make idempotent `PUT` creates retry-safe in `http::forward`:**
   - In `src/peer.rs:126-135`, switch `forward_client()` (and `http::peer_client()`) from `.http1_only()` to **`.http2_prior_knowledge()`** with `.http2_adaptive_window(true)` (or a small pool of 2–4 H2 connections per peer). All peer forwards between `streams-1..N` then multiplex cleanly over persistent H2 connections with zero HTTP/1.1 keep-alive close races and minimal file-descriptor footprint. (Once the `svc-cell` image drops its `socat` wrapper per the agreed `PRIVATE_HTTP_PORT` binding contract, peers speak direct H2 end-to-end; `streams-slate`'s dual H1/H2 listener `7e682dd7` already accepts prior-knowledge H2 today.)
   - In `src/http/forward.rs:498,524-561`, classify **idempotent routes** (`Method::GET | Method::HEAD`, plus `Method::PUT` on `/v1/streams/{name}` and `/v1/queues/{name}`):
     - On a peer connection reset or pre-response failure, revalidate topology/overrides once and **return `503 forward_failed` with `"retryable": true`** (or return the refreshed `409 not_stream_owner` when nothing could have mutated conflicting state, since re-running an idempotent `PUT` create converges to `200/201`).

3. **Server-side cutover ride-through (`<= 2 s`) on retired-parent → child open + SDK create retry schedule:**
   - In `src/shard_directory/retired.rs` (`503 shard_opening`), when an owner sees a retired parent prefix (`'T'`), immediately trigger `topology::revalidate` and **await the child's `OpenGate` up to `min(open_wait, 2_000 ms)`** before returning `503 shard_opening`. Because local and WAN child opens complete in `0.76–1.8 s` (`docs/SCALE-VALIDATION-149.md` §6.2), waiting `<= 2 s` in-process absorbs >95% of split-cutover `shard_opening` responses invisibly.
   - In `@prisma/streams` (`sdk/src/index.ts`, `sdk/scripts/refusal-schedule.json`) and `bench/population_rules.rs`: define a first-class **`create` (`PUT`) retry kind** matching touch's **15–30 s deadline** (honoring `Retry-After` on retryable `503` including `shard_opening`, `queue_unavailable`, `forward_failed` on idempotent `PUT`, `409 not_stream_owner`, and transport resets, with jittered backoff `250 ms → 500 ms → 1 s → 2 s`).

#### 2.4 Expected Quantified Impact

- **`503 forward_failed` during 10× bursts:** drops by **`>99%`** (H2 peer multiplexing eliminates HTTP/1.1 connection churn; Proposal 1A + parallel doubling eliminates 30-minute under-provisioned forwarding storms).
- **`503 shard_opening` on queue create:** drops by **`>95%`** via 2 s child-open ride-through, with any residual tail cleanly absorbed by the SDK's 15–30 s idempotent `PUT` retry budget.
- **Burst creation completion at `100k` and `1M` (`stream one` & `queue one`):** **`100.0%` (`900,000 / 900,000`) created**.

#### 2.5 Verification

- **Unit & SDK Conformance Tests:** Add `"kind": "create"` rows to `sdk/scripts/refusal-schedule.json` pinned across `sdk` tests and `bench/ramp/test_ramp.py`; unit-test H2 prior-knowledge forwarding in `src/dst/tests/forward_to_owner.rs`.
- **DSTs:** Add a burst-create + concurrent-doubling DST (`queue_split` + `topology_colocation_load`) creating 10,000 streams and queues across 2 peers while `1 → 8` parallel wave splits execute, asserting `0` failed creates.
- **WAN Re-test Criteria:** `stream one 1M` and `queue one 100k / 1M` pass with `created == 100%` (`create_errors == 0`).

---

### Proposal 3: Multi-Tenant (`each`) Burst Onboarding — Debt-Aware Tiered LRU Eviction in `QuotaRegistry`

#### 3.1 Symptom & Evidence

In multi-tenant (`each`) mode at `100,000` entities (`90,000` new tenants arriving in `2.5–4.5` minutes on a cell starting from `10,000` tenants):
- **`stream each 100,000`** (entered on `1` instance, `1` shard): created **`32,063 / 90,000`** (`35.6%`), failing `57,937` creates with **`582,245` `503 container_tracker_capacity`** refusals (`+ 561` on append). After the burst ended, commit `2f4437ac`'s idle sweep reduced `tracked_projects` to `9,885`.
- **`queue each 100,000`** (entered on `1` instance, `2` shards; scaled transiently to `4` instances): created **`62,670 / 90,000`** (`69.6%`, ~`2×` `stream each` because creates split across 2–4 instances), failing `27,330` creates with **`284,795` `503 container_tracker_capacity`** refusals.

#### 3.2 Code-Level Root Cause

1. **Every single-request create pins a `ProjectAdmission` slot unconditionally for `5 minutes` (`IDLE_EVICT_MS = 300,000`):**
   - `QuotaRegistry::track()` (`src/quota/tracker.rs:30-45`) enforces `MAX_TRACKED_PROJECTS = 32,768` (`src/quota.rs:53`, `CONTAINER_TRACKER_MAX`). At capacity, it runs `tracked.retain(|_, a| a.in_use(now_ms))` and refuses new tenants with `QuotaRefusal::TrackerCapacity` (`503 container_tracker_capacity`).
   - `ProjectAdmission::in_use(now_ms)` (`src/quota.rs:190-194`) returns `true` if **any** of three conditions holds:
     ```rust
     Arc::strong_count(self) > 1
         || self.counters.active()
         || now_ms - self.last_seen_ms.load(Ordering::Relaxed) < IDLE_EVICT_MS // 300,000 ms!
     ```
   - During `stream each 100k`, each new tenant `proj_ramp_...` sends **one** `PUT /v1/streams/{name}` (`1` token from its `REQUEST_BURST_FLOOR = 50` bucket). Once `PUT` returns `201 Created` (recall stream creation does not even open a `StreamHandle` or bind `StreamPressureBinding`!), **`Arc::strong_count(self)` is `1`** and **`self.counters.active()` is `false`** (zero live subscriptions, zero feeds, zero buffered bodies, zero unabsorbed dirty stream bindings, zero read holds).
   - The **only** reason `track()` refuses tenant `32,769` is `now_ms - last_seen_ms < 300,000`: `IDLE_EVICT_MS` treats a tenant that sent 1 request out of a 50-request bucket identically to a hostile tenant saturating its RPS limit!

2. **Tracker occupancy (`need_occupancy`) cannot rescue a 1-shard cell within a burst because `split_demand` waits `600 s`:**
   - `fleet::planning::occupancy()` (`src/fleet/planning.rs:496-506`) computes `ceil(tracked_projects / (0.75 * 32,768))`, raising `split_demand > 0`.
   - However, `need` is clamped to `shards` (`1` on `stream each`), and `Policy::split_candidate` (`src/topology/policy.rs:422`) ignores `view.split_demand` until `self.fleet` has sustained for **`SHARD_SPLIT_SUSTAIN_SECS = 600 s` (10 minutes)**! The entire 275-second onboarding burst finishes failing long before the 10-minute fleet-axis split timer even fires.

#### 3.3 Proposed Changes

1. **Debt-aware two-tier eviction in `QuotaRegistry::track()` (`src/quota/tracker.rs`, `src/quota.rs`):**
   - **Keep the hard safety invariant untouched:** An entry with `Arc::strong_count(self) > 1 || self.counters.active() || self.memory_latch == 1` is **never** evicted. Every `StreamPressureBinding`, `FeedPressureGuard`, `BufferedBodyGuard`, parked wait, and in-flight request holds an `Arc<ProjectAdmission>`, so active memory/pressure accounting can never be orphaned (preserving Batteries 12 and 12b in `src/quota/pressure_tests.rs:191-235`).
   - **Why `IDLE_EVICT_MS` existed for unpinned entries:** To prevent a hostile tenant that *drained* its rate-limit token buckets (`requests_per_sec`, `append_bytes_per_sec`, `read_bytes_per_sec`) from getting evicted and immediately re-admitted with fresh full buckets ("debt laundering").
   - **Exact predicate (`has_rate_debt(now_ms)`):** A `Bucket` whose current refilled tokens at `now_ms` are **at or above `80%` of its burst capacity** (e.g., `>= 40` of `50` tokens after 1–2 requests, or fully refilled after `200 ms` at `176 req/s`) carries **no meaningful rate-limit debt**.
   - **Two-pass eviction on `tracked.len() >= tracker_cap`:**
     1. *Pass 1 (existing, `O(N)`):* Evict entries where `!a.in_use(now_ms)` (`strong_count == 1 && !counters.active() && age >= 300 s`).
     2. *Pass 2 (new pressure relief when Pass 1 leaves `tracked.len() >= 75% * tracker_cap`):* Collect unpinned, debt-free entries (`Arc::strong_count(a) == 1 && !a.counters.active() && !a.has_rate_debt(now_ms)`) and evict the oldest `25%` by `last_seen_ms` (via `select_nth_unstable_by_key` in **`O(N)` time**, amortized to `< 1 µs` per new admission!).
     3. Return `503 container_tracker_capacity` **only** when `>= tracker_cap` tenants are *simultaneously* pinned by active resources/streams (`strong_count > 1 || counters.active()`) or actively rate-throttled (`has_rate_debt(now_ms)`).

2. **Raise `MAX_TRACKED_PROJECTS` from `32,768` to `65,536` (matching `REGISTRY_CACHE_MAX = 65,536`) & fast-path tracker-pressure splits:**
   - At `~500 B/entry`, `65,536` entries bound worst-case pinned tracker memory to `~32 MiB` (and slimming `ProjectAdmission` atomics/padding brings it to `~20 MiB`), matching `REGISTRY_CACHE_MAX` (`src/registry/cache.rs:38`).
   - Note how **Proposal 1A** composes directly here too: when clean idle `StreamHandle`s demote to `ColdTailTable` after `60–120 s` (dropping their `StreamPressureBinding` once `unabsorbed_bytes == 0`, as `StreamHandle::drop` already does at `src/shard.rs:157-160`!), even tenants that appended records release `Arc::strong_count` to `1` within `60–120 s` instead of `665 s` (`src/quota.rs:44`), freeing `ProjectAdmission` slots 6× faster!
   - When `pinned_tracked_projects >= 0.80 * tracker_cap` (or any `container_tracker_capacity` refusal occurs), route that signal into **emergency split sustain (`15–30 s`)** rather than the `600 s` `split_sustain_ms` fleet timer.

#### 3.4 Expected Quantified Impact

- **`stream each 100,000` & `queue each 100,000` burst creation:** `503 container_tracker_capacity` refusals drop from **`582,245` / `284,795` to `0`**; single-instance burst onboarding capacity for compliant low-rate tenants becomes **unbounded** (limited only by RPS/S3 throughput, not `32,768` 5-minute sticky slots).
- **Hostile flooder isolation:** A hostile tenant driving its RPS/byte ceiling (`bucket < 80%`) remains pinned by `has_rate_debt(now_ms)` for the full `IDLE_EVICT_MS = 300 s`, so rate-limit enforcement cannot be bypassed under churn.

#### 3.5 Verification

- **Unit Tests (`src/quota/tracker.rs`, `src/quota/pressure_tests.rs`):**
  1. `100,000` sequential 1-request tenants admitted within `10 s` on a `32,768`-cap `QuotaRegistry` → **100,000 `Ok` (`0` `TrackerCapacity`)**.
  2. `100` throttled flooders (`bucket < 80%`) + `100` pressured tenants (`StreamPressureBinding` / `FeedPressureGuard`) mixed with `100,000` 1-request tenants → **zero flooders or pressured entries evicted**, flooders remain rate-limited.
- **DST & WAN Re-test:** `stream each 100k` and `queue each 100k` create `90,000 / 90,000` entities with `0` `503 container_tracker_capacity`.

---

### Proposal 4: Scaling Multi-Tenant (`each`) Auth Feeds to `1M–10M` Tenants Within `1 GiB` RAM

#### 4.1 Symptom & Evidence

- At `100,000` tenants (`r149-se-1797111617/tenants/`):
  - `feeds-bundle.json` in S3 is **`84 MiB` (`88 MB`)**.
  - Materialized `/tmp/feeds/policies.json` (`45 MiB`) + `/tmp/feeds/grants.json` (`43 MiB`) = **`91.5 MB` (`88 MiB`)** on `/tmp` (`tmpfs`), taking **`42–63 s`** to propagate and driving idle single-instance RSS to **`284–302 MB`** (`117.5 MB` at `10k` → `284.5 MB` at `100k`).
- At **`1,000,000` tenants**, linear scaling yields **`~915 MB`** of JSON files on `/tmp` alone — physically impossible inside a **`1 GiB` (`1,024 MiB`)** guest VM (`ADMIT_RSS_SHED_MB = 500`), before accounting for the Bun supervisor or `streams-slate`'s Rust heap.

#### 4.2 Code-Level Root Cause

1. **Three concurrent copies inside the `1 GiB` guest VM (tmpfs + Bun heap + Rust `HashMap`s):**
   - **Copy 1 (`deploy/app-server/feeds.ts:34,54-75`):** The Bun wrapper polls `FEEDS_S3_KEY` every `POLL_MS = 15,000 ms`, buffers the `84 MiB` JSON string, calls `JSON.parse(body)` (~300+ MiB transient JS object graph at 100k; multi-GiB OOM at 1M), and calls `JSON.stringify` into `${path}.tmp` before `renameSync`.
   - **Copy 2 (`/tmp/feeds/*.json` on Linux `tmpfs`):** Because `/tmp` in the guest VM is RAM-backed `tmpfs`, keeping `policies.json` + `grants.json` on `/tmp` permanently consumes **`88 MiB` of guest RAM at `100k`** (`~880 MiB` at `1M`) outside `streams-slate`'s own process RSS (invisible to `ADMIT_RSS_SHED_MB`, pushing the guest kernel straight to cgroup/VM OOM!).
   - **Copy 3 (`src/project_policy.rs:64-138` & `src/auth_feed/compact.rs`):** While `compact.rs` smartly streams `BufReader` into `PolicySnapshot` and `GrantSnapshot` sequentially, each `ProjectPolicy` embeds **`ProjectQuotas` inline (`11 × u64 = 88 bytes`)** (`sizeof(ProjectPolicy) ≈ 152 B` + `HashMap` key/bucket overhead ≈ `~260 B/tenant`, plus `~160 B/grant` = **`~420 B/tenant` in Rust heap**, or `~420 MiB` at `1M` — **doubled to `~840 MiB` during atomic `ArcSwap` replacement** while the old snapshot is still live!).

2. **Schema redundancy & `42–63 s` reload latency:**
   - Inspection of `r149-so.../tenants/feeds/policies.json` and `grants.json` shows every container repeats `"cell_id": "cell_..."` and all 11 verbose JSON quota keys (`~470 B/tenant`), while every credential repeats up to `312 B` of space-separated scope strings (`"streams.metadata.read streams.records.read ..."` — which `ScopeSet` represents internally as a **4-byte integer bitmask**!).
   - Reload latency (`42–63 s`) is the sum of `POLL_MS = 15 s` (`feeds.ts`) + `STREAMS_AUTH_REFRESH_SECS = 30 s` (`src/config/cli.rs:223`) + Bun `JSON.parse`/`stringify` + Rust SHA-256 pre-pass + serde JSON parse + `PolicySnapshot::content_digest()` (`src/auth/publication.rs:118-145`), which **allocates & sorts a `100,000`-element `Vec` and runs `write!("{value:?}")` `Debug` formatting into SHA-256 on 1 vCPU** on every changed snapshot!

#### 4.3 Proposed Changes: Two-Stage Auth Feed Architecture

##### Stage 1 (Immediate `1M`-Tenant Target in `< 95 MiB` RAM & `< 300 ms` Reload): Zero-Copy Binary Indexed Feed (`AFB1`) + Incremental Deltas Directly in Rust

Replace the Bun JSON materializer + `/tmp` JSON files + `HashMap` snapshots with a **flat, sorted, binary-searchable `Bytes` snapshot (`AFB1`)** fetched directly by `streams-slate` from S3 (`PolicySource` / `GrantSource` traits in `src/auth_feed.rs` already abstract the source!):

1. **Compact Binary Snapshot Layout (`AFB1`):**
   - **Header (`128 B`):** `magic = b"AFB1"`, `feed_version: u64`, `cell_id` (stored **once** per cell!), `policy_count: u32`, `grant_count: u32`, `canonical_content_sha256: [u8; 32]` (precomputed by `cell-admin` / control-plane publisher and verified over raw record bytes in one streaming SHA-256 pass at `~500 MB/s`, eliminating `sorted_entries_digest` `Debug` formatting!), and a **Quota Profile Table** (`u16` count + `N × 88 B` distinct `ProjectQuotas` rows — typically **1 row** for default cell quotas + rows only for custom overrides!).
   - **Policy Table (sorted by `(id_hash64, id_offset)`, fixed `32 bytes/record`):**
     `id_hash64: u64`, `id_str_off: u32`, `id_str_len: u16`, `quota_profile_idx: u16`, `policy_version: u32`, `ownership_version: u32`, `kind: u8`, `status: u8`, `pad: [u8; 6]`.
   - **Grant Table (sorted by `(cred_hash64, cred_offset)`, fixed `40 bytes/record`):**
     `cred_hash64: u64`, `cred_str_off: u32`, `cred_str_len: u16`, `prefix_idx: u16`, `container_idx: u32` (direct index into Policy Table!), `grant_version: u32`, `scopes_mask: u32`, `expires_at: i64`, `status: u8`, `pad: [u8; 3]`.
   - **65,536-entry 16-bit Prefix Fan-Out Directory (`256 KiB` per table):** maps top 16 bits of `id_hash64` → `[start_idx, end_idx)`, narrowing binary search from `20` probes to **`3–4` cache-local probes (`~15 ns` lookup, faster than `HashMap`!)** with **zero per-entry heap allocations** and **zero mimalloc fragmentation**.
   - **Packed String & Prefix Arena:** raw UTF-8 `container_id` (`~20 B`) + `credential_id` (`~40 B` — or raw 16-byte binary UUID/hex decode for `strcred_<32hex>` = **`16 B`!**).

2. **Exact `1,000,000`-Tenant Memory & Reload Budget (Stage 1):**
   - Policy table: `1,000,000 × 32 B = 32.0 MB`
   - Grant table: `1,000,000 × 40 B = 40.0 MB`
   - Fan-out directories + quota profile table: `0.6 MB`
   - Packed ID arena (`20 B` container ID + `16 B` binary `strcred_` / `24 B` custom ID): `~36.0 MB`
   - **Total resident RAM at `1,000,000` tenants:** **`~108 MB` (`~103 MiB`)** — vs **`>1,700 MB`** today (`880 MiB` `/tmp` + `420–840 MiB` Rust `HashMap` + Bun heap)!
   - **Over the wire (zstd-compressed S3 object):** **`~18–22 MiB`**, streamed and SHA-verified directly into a single contiguous `Vec<u8>` in **`< 250 ms`** on 1 vCPU, with **zero `/tmp` tmpfs files** and **zero Bun wrapper involvement**.
   - **Incremental Delta Objects (`feeds/deltas/<v_from>_<v_to>.afbd`):** Between periodic base compactions, `cell-admin` / Control Plane appends tiny delta frames (`upsert_policy`, `remove_policy`, `upsert_grant`, `revoke_grant`). Polling every `3–5 s` applies an overlay (`BTreeMap` of `< 1,000` delta entries merged into the base `AFB1` table once the overlay reaches `4,096` entries), avoiding temporary `2×` snapshot spikes on routine single-tenant admissions/revocations while preserving all monotonic `HighWater` checks (`SR-4`, `SR2`, `SR3-3` in `src/auth/publication.rs`).

##### Stage 2 (Scaling Beyond `1M` to `10M+` Tenants per Cell: `< 16 MiB` Auth RAM)

Because any instance in a fleet can receive an unrouted first-hop request before `http::forward`, an instance must be able to authenticate any tenant placed on the cell. To go from `1M` (`~103 MiB`) to **`10M+` tenants (`< 16 MiB`)**, two clean options exist (and compose with Stage 1):
- **Option 2A (Recommended — Self-Contained Cell-Pinned EdDSA Tokens + Compact Revocation/Override Feed):** Include `(cell_id, container_id, kind, ownership_version, quota_profile_id, grant_version, scopes)` in short-lived (`5–15 min`) EdDSA JWTs minted by `composer-issuer`. `AFB1` then shrinks to an **Exception & Revocation Feed** containing only: (i) signing keys (`keys`), (ii) revoked/suspended/deleted containers & credentials or version bumps newer than `now - MAX_TOKEN_LIFETIME_SECS`, and (iii) containers with custom non-default `ProjectQuotas`. Auth RAM drops to **`< 5 MiB` independent of total dormant tenant count (`1M` or `100M`)**, while preserving strict fail-closed staleness (`POLICY_STALENESS_MAX_SECS = 300 s`) and instant revocation via the delta feed.
- **Option 2B (256-Slice Prefix-Sharded `AFB1` in S3):** Split `AFB1` by `hash(container_id)[0]` into 256 S3 objects (`~400 KiB` each at `1M`, `~4 MiB` each at `10M`) referenced by a `12 KiB` root manifest of `(slice_version, sha256)` polled every `5 s`, with a bounded `64 MiB` in-process LRU of loaded slices / verified principals.

#### 4.4 Expected Quantified Impact

| Metric | `6c747e67` at `100k` Tenants | `6c747e67` at `1M` Tenants | Stage 1 (`AFB1` + Deltas) at `1M` | Stage 2 (Signed Claims + Revocation Feed) at `10M` |
|---|---:|---:|---:|---:|
| `/tmp` tmpfs RAM | `88 MiB` | `~880 MiB` (OOM) | **`0 MiB`** | **`0 MiB`** |
| Rust Auth Resident RAM | `~45 MiB` (`90 MiB` swap peak) | `~420 MiB` (`840 MiB` peak) | **`~103 MiB`** (`~105 MiB` delta peak) | **`< 16 MiB`** |
| Propagation / Reload Time | `42–63 s` | OOM | **`< 0.3 s` full / `< 5 s` delta** | **`< 5 s` delta** |

#### 4.5 Verification

- **Equivalence & Property Tests:** Differential fuzz / property tests running `src/auth/publication/tests.rs` and the full `§19` authorization matrix (`src/dst/tests/security_policy.rs`, `security_freshness.rs`) against `AFB1` + delta overlay vs `HashMap` `PolicySnapshot`/`GrantSnapshot`, asserting identical `RequestPrincipal` / `AuthError` outcomes and identical `HighWater` downgrade refusals.
- **1 GiB cgroup / VM Gate:** Load `1,000,000` policies + `1,000,000` grants inside a `MemoryMax=1G, MemorySwapMax=0` container alongside `stream each` traffic; assert peak RSS `< 320 MiB` and reload `< 500 ms`.

---

### Proposal 5: Eliminating the `1 ↔ 2` Instance Autoscaler Sawtooth at `100k` Entities

#### 5.1 Symptom & Evidence

Every `100,000` step (`stream one`, `queue one`, `stream each`, `queue each`) exhibited repeated **`1 → 2 → 1 → 2` instance sawtooth oscillations**:
- On **`stream one 100,000`** (`changes.jsonl`, `3,285 s` settle):
  - `+380.8 s`: `desired 1 → 2` (`live=1 shards_per_instance=1/7 (2)`) → split `1 → 2` shards at `+455.0 s`.
  - `+760.7 s` (`+305 s` later): **`desired 2 → 1`** (`streams-2` drained and stopped!).
  - `+1,033.0 s` (`+272 s` later): **`desired 1 → 2`** (`live=1 shards_per_instance=2/7 (2)`) → split `2 → 3` shards at `+1,107.0 s`.
  - `+1,412.8 s` (`+306 s` later): **`desired 2 → 1`** (`streams-2` drained and stopped again!).
  - `+2,006.5 s`: **`desired 1 → 2`** (`live=1 shards_per_instance=3/7 (2)`) → splits `3 → 4 → 5 → 6` shards by `+2,411.4 s`.
  - `+2,709.4 s` (`+298 s` later): **`desired 2 → 1`** (`streams-2` drained and stopped a third time!).
  - `+3,812.5 s` (inside the steady measurement window!): **`desired 1 → 2`** (`live=1 shards_per_instance=6/7 (2)`)!

#### 5.2 Code-Level Root Cause (Two Interacting Mechanisms)

1. **Reshaping sawtooth (`SCALE_IN_SECS = 300` < `SHARD_SPLIT_SUSTAIN_SECS = 600` + `reserve()` requiring `live >= 2`):**
   - In `src/topology/policy.rs:735-755`, `reserve()` requires `there == true` (*another* accepting instance with room) before starting **any** split whenever `at_fleet_max` is `false` (`FLEET_MAX = 64`), even when `streams-1` only holds `1` of `7` max shards! It therefore emits `Decision::AskInstance` (`instance_full shards_per_instance=1/7`), growing `desired` from `1 → 2`.
   - Once `streams-2` joins and shard `""` splits into `"0"` and `"1"`, the newborn children start their `sustain.over` clock at `0 s` toward **`SHARD_SPLIT_SUSTAIN_SECS = 600 s`** (`src/config/cli.rs:504`).
   - During that 600-second sustain, `Loads::topology_busy` (`src/fleet/planning.rs:252-258`) is **`false`** because `topology_busy` only checks `topology_intent.is_some()` and `split_refused == "fleet_settling"`. Since CPU (`0.05` cores) and RSS (`180–260 MB`) want `shrink = 1`, `Gate::decide` (`src/fleet/hysteresis.rs:149-154`) fires after **`SCALE_IN_SECS = 300 s`** (`src/config/cli.rs:476`), tearing down `streams-2` halfway through the children's 600-second split sustain — only to reboot `streams-2` 300 seconds later!
   - **Why local compressed ramps missed it:** `bench/ramp/ramp.py` (`docs/SCALE-VALIDATION-149.md` §6.1, line 366) compressed `SHARD_SPLIT_SUSTAIN_SECS` 60× (`600 → 10 s`) while passing `--scale-in-secs 0` or leaving `SCALE_IN_SECS=300` (`30×` *larger* than split sustain locally vs `2×` *smaller* in production!).

2. **Permanent steady-state limit cycle (`SOLO_SPLIT_LINE_PCT = 50%` at `live == 1` vs `split_line_pct = 70%` at `live == 2`):**
   - Look at `split_line(view, at)` in `src/topology/policy.rs:128,701-707`:
     ```rust
     pub(crate) const SOLO_SPLIT_LINE_PCT: u64 = 50;
     fn split_line(view: &View, at: &Limits) -> u64 {
         if view.live == 1 && at.fleet_max > 1 {
             at.solo_split_line_pct // 50% of 8,192 = 4,096 handles
         } else {
             at.split_line_pct      // 70% of 8,192 = 5,734 handles
         }
     }
     ```
   - At `stream one 100,000` with `6` leaves (`['000','001','010','011','10','11']`), the two depth-2 leaves `'10'` and `'11'` each own `25%` of the keyspace = `25,000` streams ≈ **`4,167` resident handles (`50.9%` of `8,192`)**:
     - At `live == 2`: `split_line` is **`70%` (`5,734`)**. `4,167 < 5,734`, so no leaf wants to split; after `300 s`, the fleet scales in `2 → 1` (`+2,709 s`).
     - At `live == 1`: `split_line` drops to **`50%` (`4,096`)**! Now `'10'` and `'11'` (`4,167 > 4,096`) exceed `split_line`, sustain for `600 s`, and emit `AskInstance` (`shards_per_instance=6/7 (2)` at `+3,812 s`).
     - Five seconds later (`+3,817 s`), `streams-2` boots (`live == 2`), **immediately raising `split_line` back to `70%` (`5,734`)**, which clears `sustain.over = None` (`src/topology/policy.rs:360-364`) during the 60 s `FleetSettling` cooldown! No split ever executes, `300 s` later `streams-2` scales back in to `live = 1`, and **`1 ↔ 2` oscillates infinitely**!

#### 5.3 Proposed Changes

1. **Enforce timer-ordering invariant & publish `split_sustaining` shrink veto:**
   - **Invariant:** `SCALE_IN_SECS >= SHARD_SPLIT_SUSTAIN_SECS + 2 * SHARD_TOPOLOGY_COOLDOWN_SECS` (when `SCALE_IN_SECS > 0`). Update defaults in `src/config/cli.rs:476,504` to either:
     - `SHARD_SPLIT_SUSTAIN_SECS = 300`, `SCALE_IN_SECS = 600` (faster convergence, 10-min scale-in), or
     - `SHARD_SPLIT_SUSTAIN_SECS = 600`, `SCALE_IN_SECS = 900` (15-min scale-in),
     and enforce or warn on inversion in `src/config/validation.rs`.
   - **Pending-split shrink hold:** Add `pub topology_sustaining: bool` (true whenever `Policy` holds `sustain.over.is_some()` on any owned leaf or `doubling.is_some()`) to `Heartbeat` (`src/fleet/heartbeat.rs`), and fold `self.topology_busy |= beat.topology_sustaining` in `Loads::fold` (`src/fleet/planning.rs:252`). The fleet will never scale in an instance while a leaf is actively counting up toward a split.

2. **Eliminate the `50% ↔ 70%` discontinuity & allow cold solo local splits:**
   - **Scope `SOLO_SPLIT_LINE_PCT = 50%` to `view.leaves.len() == 1` (`src/topology/policy.rs:702`):** `if view.leaves.len() == 1 && view.live == 1 && at.fleet_max > 1` (and latch the `50%` candidate once `AskInstance` is emitted until that root split completes). Once `leaves.len() >= 2`, the split line is uniformly `70%` regardless of whether `live` is `1` or `2` — completely eliminating the `4,096..5,733` limit cycle.
   - **Allow local splits on a cold solo instance (`src/topology/policy.rs:746-754`):** When `live == 1`, `here == true` (`resident + 2 <= max`), and `Loads` wants only `1` instance (`need_util <= 1 && !rss_hot && !load_hot`), allow `streams-1` to split locally without demanding a second VM via `AskInstance` purely as a split staging partner! `streams-2` is then booted only when CPU, RSS, slots, occupancy, or `resident + 2 > max` (`shards >= 6`) actually warrants a second instance.

3. **Update `bench/ramp/ramp.py` to preserve real-time timer ratios:**
   - Remove `--scale-in-secs 0` from `docs/SCALE-VALIDATION-149.md` §6.1 / `ramp.py` gate invocations; compress `SCALE_IN_SECS` (`600 → 10` or `900 → 15`) and `SHARD_EMERGENCY_SUSTAIN_SECS` (`30 → 1` or `45 → 1`) by the exact same `60×` factor as `SHARD_SPLIT_SUSTAIN_SECS` (`600 → 10`).

#### 5.4 Expected Quantified Impact

- **`1 ↔ 2` sawtooth cycles at `100k`:** **`4` cycles → `0` cycles**; `stream one 100k` settle time drops from **`3,285 s` (55 min) to `~600–900 s` (10–15 min)** and avoids unnecessary shard moves (`409 not_stream_owner` retries) and `$30/mo` transient second-instance billing.

#### 5.5 Verification

- **Unit Tests (`src/topology/policy/sawtooth_tests.rs`, `src/fleet/hysteresis.rs`):**
  1. Replay a 6-leaf cell with leaves `'10'` and `'11'` at `51%` capacity across `live = 2 → 1 → 2` transitions → assert **zero** `AskInstance` oscillation.
  2. Replay two sequential splits with `SHARD_SPLIT_SUSTAIN_SECS` and `SCALE_IN_SECS` at production defaults → assert `desired` stays at `2` without mid-sustain shrink.
- **Local & WAN Ramp:** Re-run `ramp.py` with `60×`-scaled `SCALE_IN_SECS` and confirm monotonic `desired` trajectory on WAN `stream one 100k`.

---

### Proposal 6: Trimming `N=1` Fleet-Mode Baseline (`$12.02/mo`) and Fixing Billing Drain / Rollup Scaling at `100k–1M`

#### 6.1 Symptom & Evidence

1. **`N=1` fleet coordination baseline (`~$12.02/mo` fixed floor):**
   - Across every `10`, `100`, `1,000`, and `10,000` step (`stream/queue`, `one/each`), `s3lite` `by_tier_s.fleet` recorded **`1.460 Class A/s` (`$9.46/mo`) + `3.953 Class B/s` (`$2.56/mo`) = `$12.02/mo`** (`fleet/meta/put = 0.50/s`, `fleet/meta/list = 0.96/s`, `fleet/meta/get = 4.88/s`), dwarfing standalone billing + telemetry (`$1.92–$5.65/mo`).
   - At `N = 35` (`stream one 1M`), `fleet` tier grew to **`19.23 Class A/s` + `273.51 Class B/s` = `$301.83/mo`**.
2. **`stream one 100k` telemetry Class B jump (`29.50/s` = `$21.08/mo`) & `stream one 1M` billing drain stall (`8,400 s`):**
   - At `stream one 100k`, `telemetry` Class B jumped `17×` from `1.71/s` (`$3.15/mo` at `10k`) to **`29.50/s` (`$21.08/mo`)**, driven by **`telemetry/sst/get = 27.83/s`** (`16,700` `2xx` GETs in `600 s` in `c100000/store.json`, where `telemetry/sst` reached **`77.8 MB` (`74.2 MiB`)**), alongside an open `usage_outbox_lag` alert (`>= 1,001` unacknowledged usage snapshots, `drain.lastOkAgeSecs = 146 s`, `spool.depth = 16`).
   - At `stream one 1M` (`c1000000/probe-w1.json`), **`drain.lastOkAgeSecs` froze at `8,400 s`** (`lastOkMs = 1797103146371`, the end of Step 6!) and **`rollup.lastApplyAgeSecs` froze at `8,333 s`** (`spool.depth = 675`, container usage counters frozen at Step 6's `103,469` appends), while `35` instances burned **`$96.36/mo`** in `telemetry/compactions/get` (`40.03/s`) and `telemetry/manifest/get` (`31.31/s`) billed `404` polls!

#### 6.2 Code-Level Root Cause

1. **Exact decomposition of the `$12.02/mo` `N=1` `fleet` tier cost:**
   - **`0.93 LIST/s` (`$6.03/mo`) + `1.86 GET/s` (`$1.21/mo`) = `$7.24/mo` (`60%` of `N=1` fleet cost!) comes directly from `GET /operator/data.json`!** In `src/operator.rs:256`, every 1 Hz external-scaler poll calls `state.fleet.operator_snapshot()` (`src/fleet/repository.rs:433-453`), which calls **`self.peek_heartbeat_set()`** (`store.list("fleet")` + unconditional `store.get` of every member heartbeat!) plus an unconditional `read_typed("fleet/desired.json")`, completely bypassing the in-memory `Standing` cache updated every `2 s` by the fleet tick! (At `N = 35`, that single 1 Hz poll alone issues `1 LIST/s` + **`36` unconditional `GET`s/s**!)
   - **The remaining `0.53 A/s` + `2.09 B/s` (`$4.78/mo`) comes from the `2 s` (`0.5 Hz`) solo fleet tick (`src/fleet.rs:577-630`, `src/fleet/repository/members.rs`):**
     - `publish_heartbeat`: `0.50 PUT/s` (`$3.24/mo`).
     - `read_heartbeat_set` (`members.rs`): `LIST_EVERY = 30` (`0.017 LIST/s` × 2 for `heartbeats` and `routers`), re-GETs its **own** heartbeat from S3 every `2 s` (`0.50 GET/s` billed `200`, because it just overwrote its own ETag!), and polls `fleet/drains.json` every `2 s` (`0.50 GET/s` **billed `404`** when no drain document exists — Tigris and `s3lite/emulator.rs:62` bill `404` GETs as Class B!).
     - `read_desired_state`, `read_overrides`, `read_urls` (`src/fleet/repository.rs:240-285`): 3 **unconditional** GETs every `2 s` (`1.50 GET/s`, no `If-None-Match` ETag caching; missing `overrides.json`/`urls.json` also bill as `404`!).

2. **Why `telemetry/sst/get` hit `27.83/s` at `100k` streams (`$21.08/mo`):**
   - `UsageRollup` (`src/rollup.rs:45-120`) stores 3 JSON-serialized rows per active stream (`segment/{c}/{id}/{seg}`, `month/{m}/{c}/{id}`, `name/{m}/{c}/{hash}`). At `100,000` streams (`300,000` verbose JSON rows), `telemetry/sst` reached **`74.2 MiB`**, exceeding `TELEMETRY_CACHE_BYTES = 16 MiB` (`deploy/profiles/compute-1g.env:16`) by **`4.6×`**. Even with `3c4516f6` (`rollup_cache_policy`), random hourly stream updates thrash the `16 MiB` block cache at `1.0` SST GET per stream touch (`27.8/s`).

3. **Why `drain_once` lagged at `100k`, doubled `registry/meta/get`, and stalled for `8,400 s` at `1M`:**
   - **Sequential `registry.get()` storm inside `drain_once()` (`src/billing.rs:760-856`):** For up to `DRAIN_MAX_ENVELOPES = 1,000` dirty stream rows per round, the terminal-closure reconciler awaits `state.registry.get(&row_ref)` **sequentially one by one**. Once dirty rows lag `> 30 s` (`DescriptorCache` TTL), every row requires a sequential S3 `GET` (`200` or `304`, `~25 ms` WAN RTT × `1,000` = **`25+ seconds` per drain round**!), adding `+33/s` `registry/meta/get` at `100k` (`60.95/s` total vs `27.8/s` touches) and `+160/s` across 35 instances at `1M`.
   - **Single-hop un-retried `system_append` relay (`src/billing/system_append.rs:124-164`):** After spending `25–35 s` assembling a multi-megabyte `_usage` batch (`READ_ROUND_BYTES = 4 MiB` + `1 MiB` segment rows), `system_append` tries `append_local` and at most **one** un-retried HTTP/1.1 relay hop (`/v1/internal/telemetry-append/_usage`) with no topology/override revalidation and no retry on `503 shard_opening` or 2nd-hop `409`. During `stream one 1M`'s continuous `6 → 36` split/move churn (starting `23 s` after `lastOkMs = 1797103146371`, when `streams-2` took `_usage`'s shard at `+3,817 s`!), failed relays aborted the entire round without advancing cursors or acking a single row.
   - **35 `ReadSpool` SlateDB pollers:** Every instance opens `telemetry/read-spool/<instance>` with SlateDB manifest/compactor polling enabled, emitting `~2` billed `404` Class B GETs/s per instance (`71.3/s` raw / `40.2/s` billed across 35 instances) even though each `ReadSpool` is strictly single-writer!

#### 6.3 Proposed Changes

1. **Serve `GET /operator/data.json` from in-memory `Standing` state (`src/fleet/repository.rs:433`):**
   - Have the `2 s` fleet tick store `(Arc<Vec<Heartbeat>>, Option<Desired>, Instant)` in `Standing` (`self.standing.cache_operator_view(...)`). `operator_snapshot()` returns the cached view immediately (`0` S3 `LIST`s, `0` S3 `GET`s!), falling back to S3 only if no tick has completed in the last `10 s`.
   - *Formal invariants:* Purely observational HTTP endpoint; `TLA-049` (`RingMembership.tla`) is untouched.

2. **ETag-cache coordination documents, eliminate `drains.json` `404`s, and use a `10 s` solo-quiescent tick (`src/fleet/`):**
   - Cache `(UpdateVersion / ETag, T)` for `desired.json`, `overrides.json`, and `urls.json` using `GetOptions { if_none_match }` (`304 Not Modified` is free on Tigris!), and seed `fleet/<self>.json` in `Members` from the bytes + ETag returned by `publish_heartbeat` so an instance never pays Class B to re-download its own heartbeat.
   - Fold active drain announcements into `overrides.json` (or create an empty `drains.json` sentinel once at cell init so polls return free `304` instead of billed `404`).
   - **Adaptive solo cadence:** When `live == 1 && desired.count == 1 && !draining && split_demand == 0`, step heartbeat publication and fleet tick sleep from `2 s` to **`10 s`** (`RING_LIVENESS_MS = 30,000 ms` still holds 3× margin), snapping immediately back to `2 s` whenever `desired.count > 1` or a scale-out demand appears.

3. **Decouple terminal-closure reconciliation from live usage drain, harden `system_append`, and compact `UsageRollup`:**
   - **Fast live drain (`src/billing.rs:760-975`):** Emit live dirty `SegmentSnapshot`s directly from `ShardEngine` (`SegmentBillingMeta` already carries `project_id`, `stream_id`, `stream_name`, and `owned_frame_bytes_current`) **without calling `state.registry.get(&row_ref)` on the hot drain path**! Normal deletes/expiries already submit billing closes on lifecycle transitions; move the fallback orphan-closure reconciler (`round-21 blocker 6`) to a separate low-rate background sweeper that only checks rows with `owned_frame_bytes_current > 0` whose segment has been idle for `> 15 minutes`, using `buffered(16)` concurrent registry reads.
   - **Resilient `system_append` (`src/billing/system_append.rs:124`):** Cap `_usage` drain batches to **`512 KiB`** (`250` envelopes, fast `< 2 s` rounds), use the shared HTTP/2 peer client, invalidate `_usage`'s `DescriptorCache` entry and revalidate topology/overrides on `409`, and retry up to `3` times across `503 shard_opening` / ownership moves.
   - **Compact binary `UsageRollup` rows + role-aware `TELEMETRY_CACHE_BYTES` (`src/rollup.rs`):** Encode `SegmentState` (`32 B` binary vs `~140 B` JSON) and `MonthRow` (`~64 B` binary vs `~320 B` JSON), shrinking `100k` streams' rollup dataset from `74.2 MiB` to **`~14 MiB`** (fitting inside `16 MiB`!), and allocate `64 MiB` `TELEMETRY_CACHE_BYTES` on `ROLLUP=1` (`streams-1`) vs `4 MiB` on `ROLLUP=0` ordinals. Disable external manifest/compactor polling on single-writer `ReadSpool` DBs (`manifest_poll_interval = None` / long interval).

#### 6.4 Expected Quantified Impact

- **`N=1` `fleet` tier cost:** drops from **`$12.02/mo` (`1.46 A/s, 3.95 B/s`) to `~$1.15–$1.55/mo` (`0.10 A/s, ~0.8 B/s`, `-88%`)**, restoring Nov 2 low-tier cell economics (`~$33–$35/mo` at `10–100` entities with fleet + billing ON).
- **`stream one 100k` `telemetry` cost:** drops from **`$21.08/mo` (`27.83/s` SST GETs) to `< $3.50/mo` (`< 1/s` SST GETs)**, and `registry/meta/get` drops by `>50%`.
- **`stream one 1M` billing pipeline:** `drain.lastOkAgeSecs` stays **`< 15 s`** continuously through `1 → 36` splits/moves (`0` `usage_outbox_lag` alerts), and per-instance `ReadSpool` 404 polling (`$60+/mo` across 35 instances) drops to `~$0`.

#### 6.5 Verification

- **Unit & DST Tests:** Assert `GET /operator/data.json` performs `0` object-store ops once the fleet tick is warm; add a `billing_walk_custody` + `topology` split DST verifying `_usage` drain continues with `lastOkAgeSecs < 30 s` across repeated splits and moves of `_usage`'s own shard while preserving orphan-closure accounting (`billing_closure_debts`).

---

### Proposal 7: Path to `10,000,000` Entities — Single-Cell Density Envelope vs Horizontal Multi-Cell Sharding

#### 7.1 Symptom & Evidence

`10,000,000` entities (`one` and `each`) could not be executed in the rerun because:
1. `1,000,000` already hit `36–39` shards, burst creation losses, and `>5,400–7,200 s` settle budgets.
2. `src/topology/policy.rs:139` sets `const MAX_LEAVES: usize = 64;`. Under `HANDLE_MAX_RESIDENT = 8,192` (`5,734` split threshold), `64` leaves saturate at `64 × 5,734 = 366,976` simultaneously resident handles (`~2.2M` hourly-touched entities), hitting `Hold::TopologyAtMax` with `~26,000` resident handles/leaf at `10M` (`docs/SCALE-VALIDATION-149.md` §5).
3. Scaling to 64 instances plus ordinal churn saturates `bench-s3`'s 64-caller lease limit in the test rig.

#### 7.2 First-Principles `10M` Resource Envelope (1 Touch / Hour)

Extrapolating directly from the measured `1,000,000` WAN numbers (`steps.jsonl` rows 7 and 18):
- **Throughput:** `10,000,000 / 3,600 s = 2,778 touches/s` (`5,556 HTTP req/s` for streams; `8,333 HTTP req/s` for 3-op queues, or `5,556 HTTP req/s` with `:ops`).
- **Compute CPU:** `1M` streams used `2.22` cores and `1M` queues used `2.79` cores. At `10M`, the workload itself requires **`~22–28` CPU cores** — i.e., **`30–40` instances** of the `1 vCPU / 1 GiB` class at `70–75%` target CPU utilization (`FLEET_MAX = 64` already has `1.6×–2.1×` compute headroom!).
- **Key Architectural Insight:** A single 64-instance / 64-leaf cell **already has enough CPU and write-bandwidth capacity** (`64 × 5,000 = 320,000 appends/s` ceiling vs `2,778/s` needed!) to serve `10,000,000` low-rate entities — **provided per-shard entity density is `160,000–320,000` total entities/shard (`27k–53k` 10-min cold-tail entries/shard)** rather than `25,000` entities/shard (`5,734` full `StreamHandle`s)!

#### 7.3 Two Complementary Paths to `10,000,000`

##### Path A: Single-Cell `10M` Certification (Required for `docs/SCALE-VALIDATION-149.md` `one` Tenancy & Large Dedicated Customers)

Proposals 1–6 unlock `10,000,000` entities inside **one cell** (`32–40` instances, `32–64` shards) with only three additional adjustments:
1. **Per-shard density via `ColdTailTable` (Proposal 1A):** At `64` shards, `10,000,000` entities are `156,250` entities/shard (`~26,040` touched per 10 min). In `ColdTailTable` (`64 B/entry`), holding **all `156,250` tails warm in RAM** costs only **`10.0 MiB` per shard** (`1` shard per `1 GiB` instance at `32–64` instances!). Decoupling `Axis::Streams` from clean cold tails means `10M` entities split on **CPU / `split_demand` (`~32–40` shards across `32–40` instances)** and **never hit `topology_at_max`**, even keeping `MAX_LEAVES = 64` (or raising `MAX_LEAVES` to `128` for `2×` headroom; `MAX_DEPTH = 24` already supports arbitrary prefix trees).
2. **Sharded or higher-throughput `_usage` rollup at `2,778` touches/s:** At `10M` hourly stream touches (`2,778` dirty snapshots/s), a single `_usage` stream and single `ROLLUP=1` instance (`streams-1`) would ingest `~1 MB/s` (`~2,800` records/s) into `UsageRollup`. Either aggregate stream usage deltas **in memory per container-minute** before emitting to `_usage` (collapsing `2,778` stream rows/s for 1 container into `1` container delta + batched segment gauges every `60–300 s`, `>50×` rollup reduction), or partition `_usage` across `4` rollup shards (`_usage_0..3`).
3. **Bench & Onboarding Pacing:**
   - Raise `bench-s3`'s caller lease cap from `64` to **`256`** in the Habanero bench image so a 64-instance fleet with ordinal replacements never trips harness lease limits.
   - Creating `+9,000,000` new descriptors in S3 (`9M` conditional S3 `PUT`s at `25 ms` RTT) is `~3,600 s` (`1 hour`) at `2,500 creates/s`. With Proposal 2 (parallel doubling + H2 peer forwarding), `2,500–5,000 creates/s` succeeds cleanly; if faster bulk provisioning is desired as a product feature, add batch create (`POST /v1/streams:batchCreate` writing a shard-local catalog row in SlateDB instead of 1 S3 object per stream in `registry/v5/`, which also eliminates `9,000,000` S3 Class A PUTs = `$22.50` onboarding cost!).

##### Path B: Horizontal Multi-Cell Placement (Recommended Production Posture for `10M+` Multi-Tenant `each` SaaS Fleets)

While Stage 2 of Proposal 4 + Proposal 3 enable `stream each` / `queue each` to pass `1M–10M` inside one cell for `#149` validation, **production multi-tenant SaaS (`each`) should shard horizontally across cells of `100k–250k` containers per cell**:
- **Zero new data-plane protocol required:** `streams-slate` and `@prisma/streams` *already* implement cell-pinned JWT verification (`cell_id`), `421 wrong_cell` (`AuthError::WrongCell`, `src/auth.rs:144`), and SDK `wrong_cell` error handling, while `composer-issuer` and `cell-admin` already assign each container to a `cell_id`.
- **Operational & Blast-Radius Advantages:**
  - Caps blast radius, noisy-neighbor contention, `UsageRollup` DB size (`< 25 MiB`/cell), and Stage 1 `AFB1` auth feeds (`< 25 MiB`/cell without even needing Stage 2 JWT claim changes!).
  - Keeps each shared cell in its sweet spot of `1–16` instances and `1–16` shards, where topology splits, drains, and rollups are fastest and cheapest.

---

## 3. Prioritized Engineering Roadmap

| Priority | Work Item | Primary Files / Components (`6c747e67`) | Owner | Effort | Expected Impact |
|---|---|---|---|---|---|
| **Quick Win (P0)** | **Serve `/operator/data.json` from cached `Standing` view + ETag-cache coordination docs & `10 s` solo tick** (P6.1–P6.2) | `src/operator.rs`, `src/fleet/repository.rs`, `src/fleet/repository/members.rs`, `src/fleet.rs` | Streams Server | **2–3 days** | Cuts `N=1` fleet S3 cost **`$12.02 → ~$1.50/mo` (`-88%`)** and eliminates `1 Hz × N` unconditional GETs on large fleets. |
| **Quick Win (P0)** | **Fix `1↔2` autoscaler sawtooth: timer invariant (`SCALE_IN_SECS > SPLIT_SUSTAIN`), `split_sustaining` shrink hold, scope `SOLO_SPLIT_LINE_PCT=50%` to `leaves==1`, and `60×`-scale `SCALE_IN_SECS` in `ramp.py`** (P5) | `src/topology/policy.rs`, `src/fleet/planning.rs`, `src/fleet/heartbeat.rs`, `src/config/cli.rs`, `bench/ramp/ramp.py` | Streams Server | **2–3 days** | **0 `1↔2` oscillations** at `100k`; cuts `100k` settle time from `3,285 s` to `~600–900 s`; closes local-vs-WAN test blind spot. |
| **Quick Win (P0)** | **Debt-aware two-pass LRU eviction in `QuotaRegistry::track()` + raise `MAX_TRACKED_PROJECTS` to `65,536`** (P3) | `src/quota/tracker.rs`, `src/quota.rs` | Streams Server | **2–3 days** | Unblocks **`each` `100k+` burst onboarding (`0` `503 container_tracker_capacity`)** while preserving flood rate-limiting and pressure pins. |
| **P0** | **HTTP/2 prior-knowledge peer forwarding + retryable idempotent `PUT` creates + `<= 2 s` child-open ride-through + SDK 15–30 s `create` retry schedule** (P2.2–P2.3) | `src/peer.rs`, `src/http/forward.rs`, `src/shard_directory/retired.rs`, `sdk/src/index.ts`, `sdk/scripts/refusal-schedule.json` | Streams Server + `@prisma/streams` SDK | **4–5 days** | Eliminates `119k–200k` `503 forward_failed` & `7.5k` `503 shard_opening` storms during 10× creation bursts. |
| **P0** | **Fix `400 MB` (`rss_hot`) vs `475 MB` (`pressure_release`) RSS trap + proportional multi-step scale-in** (P1.B) | `src/bootstrap/idle.rs`, `src/bootstrap/allocator.rs`, `src/fleet/planning.rs`, `src/fleet/hysteresis.rs` | Streams Server | **3–4 days** | Eliminates `stream one 1M` `32↔36` instance trap (**`-$950+/mo` compute** on `stream one 1M`) and cuts post-burst scale-in time by `4×`. |
| **P0** | **Decouple `drain_once` live emission from sequential `registry.get()` closure walk + retryable H2 `system_append` + binary `UsageRollup` rows** (P6.3) | `src/billing.rs`, `src/billing/system_append.rs`, `src/rollup.rs` | Streams Server | **4–5 days** | Fixes `8,400 s` `stream one 1M` billing stall, cuts `100k` telemetry `$21.08 → <$3.50/mo`, and halves background `registry/meta/get`. |
| **P1** | **`ColdTailTable` (`56 B` cold tails) + decouple `Axis::Streams` split trigger from clean handle residency** (P1.A) | `src/shard.rs`, `src/shard/handle_load.rs`, `src/shard/resident.rs`, `src/topology/policy_loop.rs` | Streams Server | **1–1.5 weeks** | Keeps `1M` low-rate entities on **`2–4` shards** instead of `36–39` (**cuts `stream one 1M` `$3,927 → ~$350/mo` and `queue one 1M` WAL cost by `10×`**) and unlocks single-cell `10M`. |
| **P1** | **Dedicated SST Filter/Index cache partition + inline depth-1 `NativeQueue` `StateRow` delivery slot** (P1.C) | `src/runtime/block_cache.rs`, `src/native_queue/rows.rs`, `src/shard/transaction/native_queue/warm.rs` | Streams Server | **1 week** | Cuts `queue one 1M` `2,804/s` `shard/sst/get` by **`>85–90%`**, bringing `queue one 1M` to **`~$450–$610/mo` (`<1.0×` revenue — profitable!)**. |
| **P1** | **Wave-parallel disjoint-leaf `Doubling` splits (`TLA-045` sibling concurrency) + faster fleet-axis emergency sustain** (P2.1) | `src/topology/policy.rs`, `src/topology/intent.rs`, `src/topology/split.rs`, `verification/tla/topology/` | Streams Server | **1–1.5 weeks** | Cuts `1 → 32` shard growth from **`~38 min` (31 serial splits) to `~4–5 min` (5 parallel waves)**. |
| **P1** | **Stage 1 Binary Indexed Auth Feed (`AFB1`) + S3 delta stream directly in Rust (retiring `/tmp` JSON materialization)** (P4 Stage 1) | `src/auth_feed.rs`, `src/auth/publication.rs`, `deploy/cell-admin/feeds.ts`, `deploy/app-server/` | Streams Server + Deploy / Control Plane | **1.5–2 weeks** | Fits **`1,000,000` tenants in `~103 MiB` RAM** (`0` `/tmp` tmpfs bytes) with **`< 300 ms` full load / `< 5 s` delta propagation**. |
| **P2** | **Small-span layout-6 sealed segment coalescing + `1,800 s` local-owner `DescriptorCache` TTL** (P1.D) | `src/spill/gc/merge.rs`, `src/registry.rs`, `src/registry/cache.rs` | Streams Server | **1 week** | Cuts cold start-of-stream `shard/meta/get` (`1,143/s` at `1M`) by `3×–4×` and eliminates steady-state owner `registry/meta/get` misses. |
| **P2** | **Single-cell `10M` gate (`bench-s3` 256 leases + container-minute rollup pre-aggregation) & Stage 2 signed-claim auth** (P4 Stage 2, P7) | `src/billing/`, `src/auth/`, `composer-issuer`, Habanero `bench-s3` rig | Streams + Control Plane + Compute | **2 weeks** | Certifies `10,000,000` entities on WAN bench and scales multi-tenant auth to `10M+` tenants in `< 16 MiB` RAM. |

---

## 4. Open Questions & Decisions for the Streams Team

1. **Target unit-economics bar for dormant / hourly-touched entities (unlimited free streams/queues vs cold-density target):**
   - Under the owner's pricing (`$0` per stream/queue entity, revenue strictly per byte/op), `1,000,000` streams touched once/hour generate only **`$46.10/mo` total revenue** (`1.5×` the `$30/mo` cost of a *single* `1 GiB` VM!), whereas `1,000,000` queues touched once/hour generate **`$648.00/mo`**.
   - With Proposals 1 + 6, **`queue one 1M` becomes net-profitable (`~$425–$610/mo` cost vs `$648/mo` revenue, `0.66×–0.94×` cost/rev)**, and `stream one 1M` drops `>10×` from `$3,927/mo` (`85.2×`) to **`~$300–$390/mo` (`6.5×–8.5×`)**. Pushing `stream one 1M` all the way below `$46.10/mo` (`1.0×` rev) on a `100 ms` WAL flush tier is bounded below by `1` VM (`$30/mo`) + `10` WAL PUTs/s (`$64.80/mo` = `$94.80/mo` theoretical floor for 1 busy 100 ms shard). Is `~$300–$350/mo` at `1M` tiny streams (`$0.0003/stream-mo`, where any tenant producing `>= 8 KB` per hourly touch instead of `400 B` already breaks even!) the right target, or should completely cold/low-rate shards adaptively widen `WAL_FLUSH_GAP_MS` (or pack multiple tenants onto shared cells) when RPS is low?

2. **Single-cell `10M` vs multi-cell horizontal sharding for `each` tenancy:**
   - Do we want `#149`'s `10,000,000` bar to hold inside **one single cell for both `one` and `each` tenancies** (requiring Stage 2 signed-claim auth or sharded `AFB1` feeds so 10M containers fit in `1 GiB`), or should **single-cell `10M` apply to `one` tenancy** (`ColdTailTable` + `64` leaves) while **`each` tenancy certifies to `250k–1M` containers/cell** and scales to `10M+` horizontally across cells via `composer-issuer` placement + `421 wrong_cell`?

3. **Burst creation contract and batch creation API:**
   - Today's `#149` WAN benchmark blasts `900,000` individual `PUT /v1/streams/{name}` / `PUT /v1/queues/{name}` requests at `1,300–2,500 creates/s` (`900k` individual S3 `registry/v5/...` objects). Proposals 2 and 3 make that exact unpaced burst succeed at `100%`. Separately, do customers onboarding hundreds of thousands of per-user/per-workflow streams or queues also benefit from a first-class **create-on-first-append / batch-create** mode backed by shard-local SlateDB catalog rows instead of 1 S3 object per entity?

4. **`SCALE_IN_SECS` vs `SHARD_SPLIT_SUSTAIN_SECS` production pair:**
   - For Proposal 5's timer invariant (`SCALE_IN_SECS >= SHARD_SPLIT_SUSTAIN_SECS + 2 * COOLDOWN`), do you prefer **faster split reaction** (`SHARD_SPLIT_SUSTAIN_SECS = 300 s`, `SCALE_IN_SECS = 600 s`) or **keeping the 10-minute split sustain** and raising `SCALE_IN_SECS` from `300 s` to **`900 s` (`15 min`)**?

5. **`svc-cell` `PRIVATE_HTTP_PORT` direct binding cutover:**
   - Per the 2026-11-11 instance-environment contract (`COMPUTE_INSTANCE`, `COMPUTE_PLACEMENT_REVISION`, `PRIVATE_HTTP_PORT`, self-derived `streams-<k+1>` and `ROLLUP` on ordinal 0), once Streams' self-naming + `PRIVATE_HTTP_PORT` listener build is ready to deploy on Compute, we will drop `svc-cell`'s `socat` relay and explicit `INSTANCE_NAME`/`SELF_URL`/`ROLLUP` env exports so Proposal 2's prior-knowledge HTTP/2 peer forwarding runs socket-to-socket with zero proxy hop.
