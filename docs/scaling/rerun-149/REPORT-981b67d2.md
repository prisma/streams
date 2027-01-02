# Entity-Count Autoscaling Rerun on `origin/slate` `981b67d2` (Round 3)

**Date:** 2026-12-16  
**Streams commit:** `981b67d2cd1eb952ca1b48b0b9755c4046dcaefb` (`origin/slate`, 16 commits after `f033658a` addressing all 6 actionable findings from Round 2: P0, P2.2/Edge #293, P1B, P5, P6.3, and P1A/Edge #294)  
**Comparison baselines:**
- `f033658a` (Round 2): [`REPORT-f033658a.md`](./REPORT-f033658a.md) (`svc-cell-23`, `bench-s3-13`, 2026-12-14 to 2026-12-15)
- `6c747e67` (Round 1): [`REPORT.md`](./REPORT.md) (`svc-cell-22`, `bench-s3-13`, 2026-12-12 to 2026-12-13)
- `2026-11-02` manual ramp (pre-#149, manually pinned instance/cell counts, fleet off, billing off)

**Follow-up rerun (`bf13dd61`, Targeted Round 4):** [`REPORT-bf13dd61.md`](./REPORT-bf13dd61.md)  
**Images:** `svc-cell-24` (built from `981b67d2`), `bench-s3-13` (unchanged)  
**Load driver:** Updated `bench.r149` on `edge-london` (51 ms RTT) and `edge-kansas` (141 ms RTT), implementing Edge Change #293 (`State::create` routed through `rules::again_after(rules::Kind::Create, ...)` for 15 s `409 not_stream_owner` + `503` ride-through with `Retry-After`, no 8-replay cap).  
**Raw data:** 25 consolidated runs (`steps.jsonl`) plus per-series traces (`fleet.jsonl`, `changes.jsonl`, `cpu.jsonl`, `store.json`, `probe-*.json`, client logs) archived from the Habanero WAN services bench.

---

## 1. Executive Scorecard — Round 3 Verification Checklist

Overall result: **24 / 25 steps PASSED** (`SERIES_HELD every step` on `stream one 10..1M`, `stream each 10..100k`, `queue each 10..100k`, and paired `N=1` billing-off; `queue one 10..100k` all PASS, and `queue one 1M` passed `held`, `p99`, `no_shed`, `no_oom`, and `settled` with only `created: False` at `99.18%` due to a narrow queue-side `Retry-After` omission).

| # | Round 3 Item | Target / Question | Verdict | `f033658a` → `981b67d2` Result |
|---|---|---|---|---|
| **1** | **P0** — `queue one 1M` livelock & queue scan speed | Split cleanly past `8` shards, cut `fleet_settling` (was `1,338`), `0` sheds (was `2,544`), `0` OOMs, `p99 < 1 s` (was `22.1 s`), cut `shard/sst/get` & Class B/touch | **PASS** | **Livelock completely eliminated:** split cleanly to **`16` shards**, **settled in `1,845 s`** (vs `>7,200 s`), `fleet_settling` dropped **`1,338 → 41` (`-97%`)**, **`0` admit sheds** (was `2,544`), **`0` OOMs**, **`p99 = 968.7 ms`** (vs `22,118 ms`, `23×` faster). `shard/sst/get` plunged **`4,813.6 → 864.3/s` (`-82%`)** (`16.72 → 3.03` Shard B/touch — beating even `6c747e67`'s `10.55 B/touch` by **`-71%`**!). Total cost dropped `$4,069 → $2,097/mo` (**`3.24×` Cost/Rev**, beating `2026-11-02` manual `$3,583/mo` by `-41%`). |
| **2** | **P2.2 / Edge #293** — 100% create reliability | `100.0%` creates (`0` uncreated) across all `100k` & `1M` bursts; `0` `409 not_ring_owner`, `0` `503 forward_failed`, `0` transport errors | **PASS on 5/6 bursts; PARTIAL on `queue one 1M`** | **`100.0%` created (`0` errors) on `stream one 1M` (`900k/900k`, was `11,545` uncreated!), `queue each 100k` (`90k/90k`, was `17`), `stream each 100k`, `stream one 100k`, and `queue one 100k`.** Across ALL 25 runs: **`0` `409 not_ring_owner`**, **`0` `503 forward_failed`**, **`0` `503 shard_opening`**, **`0` transport errors**. **Sole remaining gap (`queue one 1M`):** `892,649 / 900,000` created (`99.18%`, `7,351` uncreated) = `3,175` `503 queue_unavailable` (lacks `Retry-After: 1` in `src/application/queues.rs:155` & `src/product/answers.rs:44-47`, truncating ride-through to 3 s) + `4,176` `409 not_stream_owner` (`shard 00`/`10` exceeding 15 s under 1,536-creator contention; `49,244` replays succeeded). |
| **3** | **P1B** — Rollup RSS exclusion (`19↔23` oscillation) | `stream one 1M` settles cleanly (`<= 7,200 s`) with zero `19↔23` oscillation from `streams-1` (`ROLLUP=1`) RSS | **PASS** | **`stream one 1M` settled cleanly in `2,565 s`** (vs `>7,200 s` on `6c747e67` and `f033658a`!). **Zero `19↔23` oscillation:** peak instances halved **`23 → 11`** (window mean **`22.28 → 10.48`**, stepping down `11 → 10 → 9` even while `streams-1` held `430 MiB` with `rss_max=430MB (0)`!). Non-rollup `streams-2..11` window median RSS was `276.8 MiB` (`224.9–408.4 MiB`). |
| **4** | **P5** — Zero `1↔2` post-split sawtooth on `100k` | `0` `1↔2` cycles across all four `100k` runs | **PASS** | **`0` `1↔2` sawtooth cycles across ALL FOUR `100k` runs** (exact `desired` sequence `[2]` — a single `1→2` transition and zero shrink/grow bounces vs `2–3` cycles on `f033658a`!). Settle times dropped sharply: `stream one 100k` `2,070 → 1,350 s` (`-35%`), `stream each 100k` `2,070 → 1,335 s` (`-36%`), `queue one 100k` `1,035 → 780 s` (`-25%`), `queue each 100k` `3,585 → 765 s` (**`-79%`**). |
| **5** | **P6.3** — Continuous billing drain at `1M` | `drain.lastOkAgeSecs < 60 s`, `apply_age < 60 s`, `spool.depth ~ 0`, `openAlerts = []` on `1M` runs | **PASS** (1 transient alert on scale-in) | **`stream one 1M` stall completely fixed:** `drain_age = 0 s → 7 s`, `apply_age = 6 s → 5 s`, `spool.depth = 0 → 0`, `pendingArtifacts = 0` (vs stalled `6,226 → 6,826 s` and `spool 441 → 479` on `f033658a`!). A transient `usage_outbox_lag` alert opened briefly at `w0 + 362 s` right after `streams-11` scaled in (`11→10`) while drain & rollup remained live (`7 s` / `5 s`, `spool = 0`). `queue one 1M`: `drain_age = 2 s → 2 s`, `spool = 0 → 0`, `openAlerts = []`. |
| **6** | **P1A / Edge #294** — `HANDLE_MAX_RESIDENT = 16,384` & 3 Memory Disclosures | Target `~16` shards at `1M`, lower `$/mo` & `Cost/Rev`, live 1 GiB RSS & co-location audit, `0` OOMs, `0` sheds, `32 + 48 MiB` caches active | **PASS** | **Exact target hit:** steady **`16` shards** on both `stream one 1M` and `queue one 1M` (vs `32`/`36`/`39`), and **`2` shards** on all four `100k` runs (vs `4–6`). Total cost plunged **`-45%` on `stream one 1M`** (`$3,692 → $2,027/mo`, **`44.0×` vs `80.1×` Cost/Rev**), **`-48%` on `queue one 1M`** (`$4,069 → $2,097/mo`, **`3.24×` Cost/Rev**), **`-20%` on `stream one 100k`** (`$289 → $233/mo`), **`-43%` on `queue one 100k`** (`$465 → $264/mo`), and **`-56%` on `queue each 100k`** (`$622 → $272/mo`). **All 3 memory disclosures verified safe:** `0` OOM kills, `0` `admit_shed`s (`0` `admit_shed_rss`), max 1 GiB step RSS `495.5 MiB` (1 transient beat `>= 475 MiB` on `streams-1`, `0` beats `>= 500 MiB`), `each 100k` window RSS `325.8 MiB` (stream) / `217.5 MiB` (queue), `32 + 48 MiB` caches confirmed active. |

---

## 2. Setup, Pricing Basis, and Methodology

- **Profiles & runtime configuration verified on `svc-cell-24` (`981b67d2cd1eb952ca1b48b0b9755c4046dcaefb`):**
  - `compute-1g.env` + `dedicated-cell.env` (`one`) / `shared-cell.env` (`each`) loaded from `deploy/profiles/`.
  - Confirmed active in deployed environment (deployed scaler service manifest) and live runtime (`/operator/data.json`, `/v1/debug/load`): `HANDLE_MAX_RESIDENT=16384` (70% split threshold `11,468` resident handles/leaf), `SHARED_CACHE_BYTES=33554432` (`32 MiB`), `TELEMETRY_CACHE_BYTES=50331648` (`48 MiB`), `MAX_UNFLUSHED_BYTES=67108864` (`64 MiB`), `ADMIT_RSS_SHED_MB=500` (`rss_shed_mb=500`, `read_memory_capacity_bytes=131072000`), `FLEET_MIN=1`, `FLEET_MAX=64`, `INITIAL_SHARDS=1`, `BILLING_MODE=required`, `ROLLUP=1` on `COMPUTE_INSTANCE=0` (`streams-1`) / `ROLLUP=0` on `streams-2..N`, `SETTLE_SECS=600`, measurement window `300 s` at `<= 1,000` entities and `600 s` at `>= 10,000` entities (`store_mib=40960` for `1M` series, `16384` for `100k` series).
- **Workload:** Hourly touch per entity (`stream`: 400 B append + read from start; `queue`: send + claim + ack) split 50/50 across `edge-london` (51 ms RTT) and `edge-kansas` (141 ms RTT). Single-cell `each` stops at `100,000` tenants per architectural posture.
- **Owner's cost basis & target prices (2026-11-01):**
  - **Cost:** `$30.00 / instance-month` (1 vCPU, 1 GiB RAM, 1 GB NVMe); Tigris Class A `$2.50 / million` (`$0.0025 / 1k`); Tigris Class B `$0.25 / million` (`$0.00025 / 1k`); Tigris storage `$0.015 / GB-month` (`MONTH = 2,592,000 s`).
  - **Streams revenue:** `720 touches/mo × (1 KB min produced @ $0.04/GB + 400 B consumed @ $0.04/GB + 400 B retained @ $0.02/GB-mo)` = **`$0.0000461 / stream-month`**.
  - **Queues revenue:** `720 touches/mo × 3 ops @ $0.30 / million` = **`$0.000648 / queue-month`**.

---

## 3. Pre-Ramp Billing & Meter Check

Run directory: `r149-meter-1797421370` (`meter_check.json`, `meter-probe.json`), 2 instances (`streams-1` with `ROLLUP=1`, `streams-2` with `ROLLUP=0`):

| Check | Result |
|---|---|
| `git_commit` on `streams-1` & `streams-2` (`/v1/debug/load`) | **`981b67d2cd1eb952ca1b48b0b9755c4046dcaefb`** |
| Deployed profile settings | `HANDLE_MAX_RESIDENT=16384`, `SHARED_CACHE_BYTES=33554432` (`32 MiB`), `TELEMETRY_CACHE_BYTES=50331648` (`48 MiB`), `ADMIT_RSS_SHED_MB=500`, `BILLING_MODE=required`, `BENCH_ROLLUP=1` |
| `PUT /v1/streams/meter-check-1797421407` | `201 Created` |
| 20 × `POST .../records` (393 B JSON each) | `20/20` acked (`7,840 B` compact payload) |
| `GET .../records` | `200 OK`, `7,861 B` JSON array (`20` records) |
| `GET /v1/streams/{name}/usage?month=2026-12` on `streams-1` (`Compute-Instance: 0`) | **`200 OK`**: `appendRequests=20`, `ingestRecords=20`, `ingestPayloadBytes=7840`, `readOperations=1`, `readRecords=20`, `readPayloadBytes=7840`, `ownedStoredBytesNow=1700` |
| `GET /v1/containers/{id}/usage?month=2026-12` on `streams-1` | **`200 OK`**: exact match (`7840` ingest, `7840` read, `1700` stored) |
| `GET /v1/streams/{name}/usage?month=2026-12` on `streams-2` (`Compute-Instance: 1`) | **`503 usage_unavailable`** (`"the usage rollup is not running on this instance"`) |
| `GET /operator/billing.json` on `streams-1` | **`200 OK`**: `mode="required"`, `ready=true`, `rollup.running=true`, `spool.open=true`, `spool.depth=0`, `usageLedgerConfigured=true`, `openAlerts=[]`, `artifactContentMismatches=0`, `drain.lastOkAgeSecs=2` (`3` on probe) |
| Idle probe RSS (`streams-1` / `streams-2`) | `28.3 MiB` / `23.1 MiB` (`0` sheds) |
| Usage endpoints during ramp (`probe-w0` & `probe-w1`) | **`200 OK`** on `1/1` (`one`) and `20/20` sampled containers (`each`) at every `100k` and `1M` step |

---

## 4. Standalone `N=1` Fleet, Billing Rollup, and Telemetry Cost Isolation (P6.1–P6.2)

Matched billing-off baseline (`r149-so-nobill-1797421595`, `BILLING_MODE=off`, `ROLLUP=0`, `FLEET_MIN=1..64`) at `100`, `1,000`, and `10,000` streams vs `stream one` (`r149-so-1797423578`, `BILLING_MODE=required`, `ROLLUP=1` on `streams-1`), confirming **zero regression** vs `f033658a` and preserving the `-69%` `fleet` reduction vs `6c747e67`:

### 4.1 Paired `N=1` Comparison (`stream one`, 1 instance / 1 shard, fleet ON)

| Streams | Build | Config | CPU (cores) | RSS max (MiB, win) | Total A/s | Total B/s | `fleet` $/mo | `telem` $/mo | Total $/mo | Billing Delta | Delta vs `f033658a` |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | `6c747e67` | Billing OFF | 0.015 | 28.7 | 1.60 | 6.88 | $11.82 | $0.00 | $44.81* | — | — |
| 100 | `f033658a` | Billing OFF | 0.014 | 29.4 | 0.67 | 3.66 | $3.73 | $0.00 | $36.71 | — | — |
| 100 | **`981b67d2`** | **Billing OFF** | **0.014** | **29.0** | **0.67** | **3.65** | **$3.72** | **$0.00** | **$36.70** | — | **`-$0.01/mo`** |
| 100 | `f033658a` | Billing ON | 0.015 | 32.4 | 0.86 | 3.75 | $3.77 | $1.05 | $38.02 | +$1.31/mo | — |
| 100 | **`981b67d2`** | **Billing ON** | **0.015** | **32.1** | **0.86** | **3.78** | **$3.78** | **$1.05** | **$38.04** | **+$1.34/mo** | **`+$0.02/mo`** |
| 1,000 | `f033658a` | Billing OFF | 0.015 | 36.0 | 0.95 | 2.75 | $3.77 | $0.00 | $37.94 | — | — |
| 1,000 | **`981b67d2`** | **Billing OFF** | **0.015** | **36.7** | **0.95** | **2.73** | **$3.75** | **$0.00** | **$37.92** | — | **`-$0.02/mo`** |
| 1,000 | `f033658a` | Billing ON | 0.017 | 41.2 | 1.52 | 4.60 | $3.72 | $2.16 | $42.81 | +$4.87/mo | — |
| 1,000 | **`981b67d2`** | **Billing ON** | **0.017** | **41.6** | **1.53** | **4.61** | **$3.76** | **$2.24** | **$42.92** | **+$5.00/mo** | **`+$0.11/mo`** |
| 10,000 | `6c747e67` | Billing OFF | 0.022 | 64.7 | 4.59 | 6.31 | $11.85 | $0.00 | $63.83* | — | — |
| 10,000 | `f033658a` | Billing OFF | 0.021 | 65.0 | 3.65 | 3.17 | $3.77 | $0.00 | $55.70 | — | — |
| 10,000 | **`981b67d2`** | **Billing OFF** | **0.021** | **63.7** | **3.68** | **3.15** | **$3.76** | **$0.00** | **$55.87** | — | **`+$0.17/mo`** |
| 10,000 | `f033658a` | Billing ON | 0.023 | 87.9 | 4.26 | 5.10 | $3.76 | $2.50 | $60.89 | +$5.19/mo | — |
| 10,000 | **`981b67d2`** | **Billing ON** | **0.023** | **87.9** | **4.26** | **5.06** | **$3.76** | **$2.54** | **$60.91** | **+$5.04/mo** | **`+$0.02/mo`** |

\* Normalized to `1.00` instance (`$30.00/mo`) matching `[`REPORT.md`](./REPORT.md)` §3.1.

### 4.2 `fleet` and `telemetry` Tier Store Cost Across Scale (`6c747e67` → `f033658a` → `981b67d2`)

| Series & Step | `fleet` $/mo (`6c` → `f0` → `98`) | `telem` $/mo (`6c` → `f0` → `98`) | `981b67d2` `fleet` A/B (s) | `981b67d2` `telem` A/B (s) |
|---|---|---|---:|---:|
| `stream one` 10 | $12.03 → $3.77 → **$3.78** | $0.84 → $0.36 → **$0.36** | 0.53 / 0.50 | 0.01 / 0.46 |
| `stream one` 100 | $12.00 → $3.77 → **$3.78** | $1.52 → $1.05 → **$1.05** | 0.53 / 0.50 | 0.10 / 0.65 |
| `stream one` 1,000 | $11.98 → $3.72 → **$3.76** | $2.89 → $2.16 → **$2.24** | 0.53 / 0.48 | 0.26 / 0.83 |
| `stream one` 10,000 | $12.02 → $3.76 → **$3.76** | $3.15 → $2.50 → **$2.54** | 0.53 / 0.47 | 0.30 / 0.95 |
| `stream one` 100,000 | $13.30 → $7.05 → **$7.68** | $21.08 → $6.43 → **$6.13** | 1.06 / 1.26 | 0.69 / 2.59 |
| `stream one` 1,000,000 | $301.83 → $131.26 → **$52.92** (`-60%` vs `f0`, **`-82%`** vs `6c`) | $96.36 → $75.04 → **$47.73** (`-36%` vs `f0`, **`-50%`** vs `6c`) | 5.84 / 23.24 | 3.97 / 33.93 |
| `queue one` 10,000 | $12.46 → $3.76 → **$3.75** | $0.94 → $0.46 → **$0.46** | 0.53 / 0.48 | 0.02 / 0.50 |
| `queue one` 100,000 | $18.37 → $6.22 → **$7.69** | $1.40 → $0.75 → **$0.70** | 1.06 / 1.26 | 0.03 / 0.77 |
| `queue one` 1,000,000 | $81.86 → $36.31 → **$23.08** (`-36%` vs `f0`, **`-72%`** vs `6c`) | $4.37 → $2.15 → **$1.48** (`-31%` vs `f0`, **`-66%`** vs `6c`) | 2.90 / 6.60 | 0.07 / 1.60 |

With half as many instances and shards at `1M` (`10.5` vs `22.3` on streams; `5.3` vs `8.0` on queues), `fleet` tier cost at `1M` fell another **`60%`** on streams (`$131.26 → $52.92/mo`) and **`36%`** on queues (`$36.31 → $23.08/mo`), and `telemetry` cost at `stream one 1M` dropped **`36%`** (`$75.04 → $47.73/mo`) even while continuously draining every snapshot!

---

## 5. Full Ramp Results (`981b67d2`)

### 5.1 `stream one` (one tenant owns all streams; `r149-so-1797423578`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MiB, step / win) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.36 / 1.59* | 1–1 / 1.00 | 1 / 1 | 600 | 0.014 / 0.014 | 29.4 / 29.4 | 0 | 0.74 | 3.29 | 79 / 0.000 | 150 / 330 | **PASS**; 0 err | $36.94 | $3.69 | $0.0000461 | 80,200× |
| 100 | 90/90 | 0.958 / 1.031* | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 32.2 / 32.1 | 0 | 0.86 | 3.78 | 233 / 0.000 | 330 / 348 | **PASS**; 0 err | $38.04 | $0.380 | $0.0000461 | 8,260× |
| 1,000 | 900/900 | 1.000 / 1.003 | 1–1 / 1.00 | 1 / 1 | 600 | 0.017 / 0.017 | 62.1 / 41.6 | 0 | 1.53 | 4.61 | 1,378 / 0.001 | 324 / 375 | **PASS**; 0 err | $42.92 | $0.0429 | $0.0000461 | 931× |
| 10,000 | 9,000/9,000 | 1.000 / 1.001 | 1–1 / 1.00 | 1 / 1 | 600 | 0.023 / 0.023 | 90.2 / 87.9 | 0 | 4.26 | 5.06 | 10,771 / 0.009 | 325 / 359 | **PASS**; 0 err | $60.91 | $0.00609 | $0.0000461 | 132× |
| 100,000 | **90,000/90,000** | 0.9997 / 1.0002 | 1–2 / 2.00 | 1→2 / 2 | **1,350** | 0.065 / 0.120 | 292.1 / 261.7 | 0 | 23.66 | 29.86 | 104,308 / 0.120 | 323 / 449 | **PASS**; `0` create/touch err, `0` replays, **`0` `1↔2` cycles**; `2` shards steady | **$232.69** | $0.00233 | $0.0000461 | **50.5×** |
| 1,000,000 | **900,000/900,000** | 1.0000 / 1.0001 | 2–11 / **10.48** | 2→16 / 16 | **2,565** | 0.198 / 1.185 | 495.5 / 436.6 | 0 | 183.51 | 808.03 | 1,042,801 / 1.463 | 337 / **489** | **PASS (ALL 6 STEPS HELD!)**; **`0` create err** (`6,232` replays succeeded); `35` touch `append 503 forward_failed` (`2` in window during `11→10→9` scale-in); `0` sheds, `0` OOM; **settled cleanly**, `drain_age = 0→7 s`, `spool = 0` | **$2,027.06** | $0.00203 | $0.0000461 | **44.0×** |

\* At `10` and `100` entities, due touches in 300 s are `< 10` (`< 50` discrete-count threshold).

### 5.2 `stream each` (one tenant per stream; `r149-se-1797441663`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MiB, step / win) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.36 / 1.59 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 29.5 / 29.5 | 0 | 0.73 | 3.28 | 195 / 0.001 | 150 / 328 | **PASS**; 0 err | $36.88 | $3.69 | $0.0000461 | 80,000× |
| 100 | 90/90 | 0.964 / 1.034 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 33.5 / 32.2 | 0 | 0.85 | 3.77 | 333 / 0.001 | 327 / 354 | **PASS**; `0.1 MB` feeds in `22 s` | $37.95 | $0.379 | $0.0000461 | 8,240× |
| 1,000 | 900/900 | 1.007 / 1.006 | 1–1 / 1.00 | 1 / 1 | 600 | 0.017 / 0.017 | 61.9 / 43.4 | 0 | 1.53 | 4.59 | 1,520 / 0.003 | 324 / 394 | **PASS**; `0.9 MB` feeds in `22 s` | $42.89 | $0.0429 | $0.0000461 | 931× |
| 10,000 | 9,000/9,000 | 1.000 / 1.001 | 1–1 / 1.00 | 1 / 1 | 600 | 0.024 / 0.024 | 107.2 / 107.0 | 0 | 4.25 | 5.11 | 10,869 / 0.020 | 324 / 362 | **PASS**; `9.2 MB` feeds in `22 s` | $60.85 | $0.00609 | $0.0000461 | 132× |
| 100,000 | **90,000/90,000** | 0.9998 / 1.0001 | 1–2 / 2.00 | 1→2 / 2 | **1,335** | 0.073 / 0.134 | 346.3 / 325.8 | 0 | 23.42 | 29.34 | 104,146 / 0.217 | 323 / 453 | **PASS (ALL 5 STEPS HELD!)**; `91.5 MB` feeds in `84 s`; **`0` errors**, **`0` `container_tracker_capacity`** (`tracked_max=32,661`), **`0` `1↔2` cycles**, `0` sheds, `0` OOM | **$230.76** | $0.00231 | $0.0000461 | **50.1×** |

### 5.3 `queue one` (one tenant owns all queues; `r149-qo-1797433127`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MiB, step / win) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.15 / 1.59 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 29.4 / 29.4 | 0 | 0.74 | 3.30 | 451 / 0.001 | 254 / 519 | **PASS**; 0 err | $36.92 | $3.69 | $0.000648 | 5,700× |
| 100 | 90/90 | 0.965 / 1.034 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 33.4 / 32.2 | 0 | 0.85 | 3.71 | 588 / 0.001 | 519 / 548 | **PASS**; 0 err | $37.91 | $0.379 | $0.000648 | 585× |
| 1,000 | 900/900 | 0.999 / 1.003 | 1–1 / 1.00 | 1 / 1 | 600 | 0.017 / 0.017 | 46.4 / 44.8 | 0 | 1.89 | 4.71 | 1,577 / 0.001 | 519 / 581 | **PASS**; 0 err | $45.30 | $0.0453 | $0.000648 | 69.9× |
| 10,000 | 9,000/9,000 | 1.000 / 1.001 | 1–1 / 1.00 | 1 / 1 | **600** | 0.038 / 0.038 | 101.6 / 73.0 | 0 | 10.65 | 15.00 | 11,566 / 0.010 | 519 / 619 | **PASS**; 0 err; stayed at `1` shard (vs `2`) | $108.70 | $0.0109 | $0.000648 | 16.8× |
| 100,000 | **90,000/90,000** | 1.0001 / 0.9999 | 1–2 / 2.00 | 1→2 / 2 | **780** | 0.071 / 0.139 | 325.1 / 180.8 | 0 | 23.18 | **83.11** | 103,977 / 0.103 | 614 / 888 | **PASS**; `0` create/touch err (`7` replays, `57` retries), **`0` `1↔2` cycles**; Class B **`-60%`** vs `f033658a` | **$264.05** | $0.00264 | $0.000648 | **4.07×** |
| 1,000,000 | 892,649/900,000 | 0.9902 / 0.9933 | 2–6 / **5.28** | 2→16 / 15–16* | **1,845** | 0.270 / 1.128 | 451.6 / 364.7 | **0** | 179.19 | **1,200.26** | 1,028,744 / 1.457 | 657 / **969** | **FAIL create only (`7,351` uncreated, `0.82%`)**: **P0 livelock GONE**, settled `1,845 s` at `16` shards (`4–6` inst), `0` sheds, `0` OOM, `p99 = 969 ms`; uncreated = `3,175` `503 queue_unavailable` (no `Retry-After`) + `4,176` `409 not_stream_owner` (`49,244` replays succeeded); `0` `409 not_ring_owner`, `0` `503 forward_failed`, `0` transport err; `3,396` `404` on uncreated queues | **$2,097.22** | $0.00210 | $0.000648 | **3.24×** |

\* `shards` briefly showed `14–15` during `6→5→4` scale-in handoffs inside the measurement window before returning to `16`.

### 5.4 `queue each` (one tenant per queue; `r149-qe-1797447956`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MiB, step / win) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.13 / 1.59 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 29.6 / 29.6 | 0 | 0.74 | 3.39 | 101 / 0.000 | 253 / 522 | **PASS**; 0 err | $37.01 | $3.70 | $0.000648 | 5,710× |
| 100 | 90/90 | 0.954 / 1.030 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 33.4 / 32.8 | 0 | 0.84 | 3.66 | 218 / 0.000 | 520 / 522 | **PASS**; `0.1 MB` feeds in `22 s` | $37.80 | $0.378 | $0.000648 | 583× |
| 1,000 | 900/900 | 0.997 / 1.002 | 1–1 / 1.00 | 1 / 1 | 600 | 0.017 / 0.017 | 55.7 / 46.1 | 0 | 1.86 | 4.71 | 1,245 / 0.002 | 519 / 586 | **PASS**; `0.9 MB` feeds in `22 s` | $45.10 | $0.0451 | $0.000648 | 69.6× |
| 10,000 | 9,000/9,000 | 1.000 / 1.001 | 1–1 / 1.00 | 1 / 1 | **600** | 0.038 / 0.038 | 132.7 / 81.9 | 0 | 10.52 | 14.81 | 11,139 / 0.020 | 518 / 648 | **PASS**; `9.1 MB` feeds in `22 s`; stayed at `1` shard (vs `2`) | $107.75 | $0.0108 | $0.000648 | 16.6× |
| 100,000 | **90,000/90,000** | 0.9999 / 1.0000 | 1–2 / 2.00 | 1→2 / 2 | **765** | 0.078 / 0.154 | 407.0 / 217.5 | 0 | 22.93 | **97.42** | 103,474 / 0.217 | 618 / 911 | **PASS (ALL 5 STEPS HELD!)**; `91.4 MB` feeds in `84 s`; **`0` create/touch err** (fixed from `17` uncreated), **`0` `container_tracker_capacity`** (`tracked_max=32,615`), **`0` `1↔2` cycles**, Class B **`-66%`**, cost **`-56%`** vs `f033658a` | **$271.69** | $0.00272 | $0.000648 | **4.19×** |

---

## 6. Four-Way Comparison: `2026-11-02` Manual → `6c747e67` → `f033658a` → `981b67d2`

All prices use the identical owner cost basis (`$30/inst`, `$2.50/M` Class A, `$0.25/M` Class B, `$0.015/GB-mo`). Format: `mean_inst / shards, p99, $/mo, status`.

| Series | Entities | `2026-11-02` Manual | `6c747e67` (Round 1) | `f033658a` (Round 2) | `981b67d2` (Round 3) | Key Delta (`f033658a` → `981b67d2`) |
|---|---:|---|---|---|---|---|
| `stream one` | 10 | 1/1, —, $32.46, PASS | 1.0/1, 328 ms, $45.64, PASS | 1.0/1, 326 ms, $36.94, PASS | **1.0/1, 330 ms, $36.94, PASS** | Identical (zero regression) |
| `stream one` | 100 | 1/1, 329 ms, $32.46, PASS | 1.0/1, 329 ms, $46.73, PASS | 1.0/1, 344 ms, $38.02, PASS | **1.0/1, 348 ms, $38.04, PASS** | Identical |
| `stream one` | 1,000 | 1/1, 360 ms, $34.41, PASS | 1.0/1, 363 ms, $51.69, PASS | 1.0/1, 363 ms, $42.81, PASS | **1.0/1, 375 ms, $42.92, PASS** | Identical |
| `stream one` | 10,000 | 1/1, 375 ms, $52.10, PASS | 1.0/1, 399 ms, $69.48, PASS | 1.0/1, 362 ms, $60.89, PASS | **1.0/1, 359 ms, $60.91, PASS** | Identical |
| `stream one` | 100,000 | 1/1, 453 ms, $121.11, PASS | 1.17/6, 534 ms, $294.17, FAIL* | 1.68/6, 437 ms, $289.44, PASS | **2.0/2, 449 ms, $232.69, PASS** | **`2` vs `6` shards**, `0` `1↔2` cycles, settle `-35%`, **`-$56.75/mo` (`-20%`)**, `50.5×` vs `62.8×` |
| `stream one` | 1,000,000 | 1/1, 490 ms, $300.74, PASS | 34.6/36, 630 ms, $3,927.21, FAIL (8,190) | 22.3/32, 588 ms, $3,691.97, FAIL (11,545) | **10.5/16, 489 ms, $2,027.06, PASS (`900k/900k`)** | **FIRST 1M STREAM PASS!** `0` create err, **settled `2,565 s`**, **`-53%` inst**, `16` vs `32` shards, Class B **`-50%`**, p99 **`-99 ms`**, **`-$1,665/mo` (`-45%`)**, `44.0×` vs `80.1×` |
| `stream each` | 10–10k | 1/1, 327–362 ms, $32.46–$52.03, PASS | 1.0/1, 332–439 ms, $45.65–$69.58, PASS | 1.0/1, 321–383 ms, $36.93–$60.86, PASS | **1.0/1, 328–394 ms, $36.88–$60.85, PASS** | Identical |
| `stream each` | 100,000 | 8/8 (manual), 420 ms, $521.10, PASS | 1.0/3, 424 ms, FAIL (tracker cap) | 1.58/5, 427 ms, $276.89, PASS (`90k/90k`) | **2.0/2, 453 ms, $230.76, PASS (`90k/90k`)** | **`2` vs `5` shards**, `0` `1↔2` cycles, settle `-36%`, **`-$46.13/mo` (`-17%`; `-56%` vs manual!)** |
| `queue one` | 10–1k | 1/1, 558–615 ms, $32.46–$39.91, PASS | 1.0/1, 522–562 ms, $45.63–$53.86, PASS | 1.0/1, 528–566 ms, $36.94–$45.14, PASS | **1.0/1, 519–581 ms, $36.92–$45.30, PASS** | Identical |
| `queue one` | 10,000 | 1/1, 860 ms, $93.76, PASS | 1.0/2, 723 ms, $117.11, PASS | 1.0/2, 635 ms, $115.58, PASS | **1.0/1, 619 ms, $108.70, PASS** | Stayed at `1` shard (vs `2`), settle `600 s` (vs `1,050 s`), `-$6.88/mo` |
| `queue one` | 100,000 | 2/2, 1,158 ms, $236.19, PASS | 1.63/6, 895 ms, $493.29, FAIL (401) | 1.48/4, 858 ms, $464.63, PASS (`90k/90k`) | **2.0/2, 888 ms, $264.05, PASS (`90k/90k`)** | **`2` vs `4` shards**, Class B **`-60%`**, `0` `1↔2` cycles, settle `-25%`, **`-$200.58/mo` (`-43%`)**, `4.07×` vs `7.17×` |
| `queue one` | 1,000,000 | 32/32, 1,554 ms, $3,582.66, PASS | 7.99/39, 850 ms, $4,706.22, FAIL (15,144) | 8.0/4–8, 22,118 ms, $4,068.98, FAIL (livelock) | **5.28/16, 969 ms, $2,097.22, FAIL create (7,351)** | **Livelock GONE!** `16` shards, settled `1,845 s`, **`0` sheds** (vs `2,544`), p99 **`22.1 s → 969 ms`**, Class B **`-77%`**, **`-$1,972/mo` (`-48%`; `-41%` vs manual!)**, **`3.24×` Cost/Rev** |
| `queue each` | 10–10k | 1/1, 550–837 ms, $32.46–$93.63, PASS | 1.0/1→2, 530–713 ms, $45.70–$120.79, PASS | 1.0/1→2, 508–627 ms, $36.97–$115.83, PASS | **1.0/1, 522–648 ms, $37.01–$107.75, PASS** | Stayed at `1` shard at 10k (`-$8.08/mo`) |
| `queue each` | 100,000 | 4–16 cells, FAIL (S3 500) | 1.0/6, 799 ms, FAIL (tracker cap) | 1.07/6, 737 ms, $621.81, FAIL (17) | **2.0/2, 911 ms, $271.69, PASS (`90k/90k`)** | **FIXED!** `0` create err, `2` vs `6` shards, `0` `1↔2` cycles, settle **`-79%`**, Class B **`-66%`**, **`-$350.12/mo` (`-56%`)**, `4.19×` vs `9.60×` |

\* `6c747e67` `stream one 100k` failed `no_shed` or `p99` / settled slow in `steps.jsonl`; `f033658a` and `981b67d2` both passed all checks.

---

## 7. Detailed Verification of Every Round 3 Checklist Item

### 7.1 P0 — `queue one 1M` Livelock Elimination & Queue Scan Speed (`9b479275`, `7aa6da84`, `fea25829`, `202b1d34`)

| Metric (`queue one 1M`) | `6c747e67` | `f033658a` (Livelocked) | `981b67d2` (Fixed) | Delta (`f0` → `98`) |
|---|---:|---:|---:|---|
| Final shard count | 39 | 4–8 (trapped at 8) | **16** | Split cleanly `2→4→8→16` |
| `split_refused.fleet_settling` (step) | 245 | 1,338 | **41** (`29` `fleet_settling` + `12` `override_recent`) | **`-97%`** |
| Settle time | 5,400 s | >7,200 s (NOT settled) | **1,845 s (SETTLED)** | **`-74%+`** (`3×` faster than `6c747e67`) |
| Window mean / peak instances | 7.99 / 12 | 8.00 / 8 | **5.28 / 6** | **`-34%` instances** |
| Window `p50` / `p99` latency | — / 850.4 ms | 668 / 22,118.4 ms | **657.4 / 968.7 ms** | **`22.8×` faster p99** (`< 1 s` target met) |
| Admit sheds (`admit_shed` step + win) | 0 | **2,544** | **0** | **100% eliminated** |
| OOM / reboots | 0 | 0 | **0** | Clean |
| `shard/sst/get` rate (win) | — | 4,813.6/s | **864.3/s** | **`-82%`** |
| Total Class B/s (win) | 3,185.3/s | 5,133.2/s | **1,200.3/s** | **`-77%` vs `f0`, `-62%` vs `6c`** |
| Shard Class B/s & B/touch (win) | 2,904.9/s (`10.55 B/t`) | 4,832.7/s (`16.72 B/t`) | **909.6/s (`3.03 B/t`)** | **`-81%` vs `f0`, `-71%` vs `6c`!** |
| Total $/mo & Cost/Rev | $4,706.22 (`7.26×`) | $4,068.98 (`6.28×`) | **$2,097.22 (`3.24×`)** | **`-48%` vs `f0`, `-55%` vs `6c`, `-41%` vs manual!** |

**Queue & Stream Scan Efficiency across all `100k` and `1M` runs (`6c` → `f0` → `98`):**

| Run | Touches/s (`98`) | Total B/s (`6c` → `f0` → `98`) | Shard B/s (`6c` → `f0` → `98`) | Shard B/touch (`6c` → `f0` → `98`) | Dominant Class B Cell (`981b67d2`) |
|---|---:|---:|---:|---:|---|
| `stream one 100k` | 29.57 | 93.49 → 39.19 → **29.86** | 50.89 → 19.40 → **9.72** | 1.68 → 0.66 → **0.33** | `registry/meta/get` 75.3/s, `shard/manifest/get` 6.4/s, `shard/sst/get` 4.3/s |
| `stream each 100k` | 28.92 | 40.51 → 31.71 → **29.34** | 5.76* → 16.48 → **9.81** | — → 0.56 → **0.34** | `registry/meta/get` 75.0/s, `shard/manifest/get` 6.4/s, `shard/sst/get` 4.4/s |
| `stream one 1M` | 303.02 | 1,736.9 → 1,614.6 → **808.0** | 1,280.8 → 1,349.1 → **96.9** | 4.53 → 4.78 → **0.32** | `registry/meta/get` 1,025.6/s, `shard/sst/get` 52.4/s, `shard/manifest/get` 52.2/s (`shard/meta/get` **gone from top 10!**) |
| `queue one 100k` | 29.58 | 180.48 → 208.70 → **83.11** | 160.23 → 177.29 → **52.29** | 5.55 → 6.14 → **1.77** | `shard/sst/get` **46.8/s** (down from `165.8/s`, **`-72%`**!) |
| `queue each 100k` | 30.33 | 288.59 → 290.68 → **97.42** | 279.82 → 263.38 → **65.63** | 9.55 → 8.68 → **2.16** | `shard/sst/get` **60.1/s** (down from `247.0/s`, **`-76%`**!) |
| `queue one 1M` | 300.13 | 3,185.3 → 5,133.2 → **1,200.3** | 2,904.9 → 4,832.7 → **909.6** | 10.55 → 16.72 → **3.03** | `shard/sst/get` **864.3/s**, `registry/meta/get` 284.5/s |

The fast-path zero-delivery/scheduled queues + parallel prefix skip probes cut `shard/sst/get` by **`72–76%`** on `queue 100k` (`6.14 → 1.77` and `8.68 → 2.16` Shard B/touch) and **`82%`** on `queue one 1M` (`16.72 → 3.03` Shard B/touch). Simultaneously, halving `stream one 1M` to `16` shards collapsed `shard`-tier Class B by **`93%`** (`1,349 → 96.9/s`, `4.78 → 0.32` Shard B/touch!).

---

### 7.2 P2.2 / Edge #293 — 100% Create Reliability (`409 not_stream_owner` 15 s Ride-Through)

| Run | Build | Created / New | Uncreated | `create` `409 not_stream_owner` | `create` `409 not_ring_owner` | `create` `503 queue_unavailable` | `create` `503 forward_failed` / `shard_opening` | `create` Transport Errs | Replays Succeeded (`whole`) | Touch `503 forward_failed` / `queue_unavailable` | Touch `404` (uncreated) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `stream one 100k` | `f033658a` | 90,000/90k | 0 | 0 | 0 | 0 | 0 / 0 | 0 | 16 | 0 / 0 | 0 |
| `stream one 100k` | **`981b67d2`** | **90,000/90k** | **0** | **0** | **0** | **0** | **0 / 0** | **0** | **0** | **0 / 0** | **0** |
| `stream one 1M` | `f033658a` | 888,455/900k | 11,545 | 0 | 11,545 | 0 | 0 / 0 | 0 | 137,226 | 6 / 0 | 22,482 |
| `stream one 1M` | **`981b67d2`** | **900,000/900k** | **0** | **0** | **0** | **0** | **0 / 0** | **0** | **6,232** | **35** (`2` in win) / **0** | **0** |
| `queue one 100k` | `f033658a` | 90,000/90k | 0 | 0 | 0 | 0 | 0 / 0 | 0 | 3,773 | 0 / 0 | 0 |
| `queue one 100k` | **`981b67d2`** | **90,000/90k** | **0** | **0** | **0** | **0** | **0 / 0** | **0** | **7** | **0 / 0** | **0** |
| `queue one 1M` | `f033658a` | 894,846/900k | 5,154 | 0 | 5,154 | 0 | 0 / 0 | 0 | 61,192 | 14,913 / 0 | 9,650 |
| `queue one 1M` | **`981b67d2`** | **892,649/900k** | **7,351** | **4,176** | **0** | **3,175** | **0 / 0** | **0** | **49,244** | **0 / 1,154** (`0` in win) | **3,396** |
| `stream each 100k` | `f033658a` | 90,000/90k | 0 | 0 | 0 | 0 | 0 / 0 | 0 | 18 | 1 / 0 | 0 |
| `stream each 100k` | **`981b67d2`** | **90,000/90k** | **0** | **0** | **0** | **0** | **0 / 0** | **0** | **0** | **0 / 0** | **0** |
| `queue each 100k` | `f033658a` | 89,983/90k | 17 | 0 | 17 | 0 | 0 / 0 | 0 | 4,649 | 0 / 0 | 17 |
| `queue each 100k` | **`981b67d2`** | **90,000/90k** | **0** | **0** | **0** | **0** | **0 / 0** | **0** | **3** | **0 / 0** | **0** |

**Root-Cause Diagnosis of `queue one 1M`'s `7,351` uncreated queues (`0.82%`):**
- Edge #293 **100% eliminated `409 not_ring_owner` (`0` across all 25 runs)**, **`503 forward_failed` (`0`)**, **`503 shard_opening` (`0`)**, and **transport errors (`0`)**, pushing `stream one 1M` (`11,545 → 0`) and `queue each 100k` (`17 → 0`) to **100.0% create success**.
- During `queue one 1M`'s `484 s` create burst (`1,536` concurrent creators across London + Kansas driving `1,724–2,226` in-flight requests on `3–4` instances), the fleet split `2→4` and moved shards `00 → streams-4` (`t+214–219 s`) and `10 → streams-3` (`t+269–274 s`). Two exact causes produced the `7,351` failures (`49,244` replays succeeded):
  1. **`3,175` `503 queue_unavailable` (`"shard fenced/moved; retry"`, `retryable: true`) — missing `Retry-After` header:** `src/application/queues.rs:155` (`NqRefusal::Internal`) sets `retry_after: None`, and `src/product/answers.rs:44-47` (`retry_unavailable`) only adds `Retry-After: 1` for `"temporarily_unavailable"` and `"not_stream_owner"`, NOT `"queue_unavailable"`. Under `sdk/scripts/refusal-schedule.json` (`"503 retryable without Retry-After: the four attempts only"`), `rules::Kind::Create` gave up after **3 s** (`[1000, 1000, 1000]`) instead of riding through to `15 s`! The same missing `Retry-After: 1` also caused all `1,154` reshaping touch errors (`1,084` send + `38` claim + `32` settle; `0` occurred in the measurement window).
  2. **`4,176` `409 not_stream_owner` (`1,851` `shard 00 belongs to streams-4` + `2,325` `shard 10 belongs to streams-3`):** These carried `Retry-After: 1` and received the full 15 s ride-through, exhausting `15 s` during the `00`/`10` shard moves under heavy `1,536`-creator CPU saturation (`cores_used = 1.00–1.78`, `inflight = 1,724–2,226` across 4 vCPUs).

---

### 7.3 P1B — Rollup RSS Exclusion (`19e2299d`) & Elimination of `19↔23` Oscillation

| Run (`100k` / `1M`) | `f033658a` `streams-1` RSS (win max) | `f033658a` `streams-2..N` RSS (win min/med/max) | `981b67d2` `streams-1` RSS (win min/med/max) | `981b67d2` `streams-2..N` RSS (win inst min/med/max) | Peak / Mean Inst (`6c` → `f0` → `98`) | Settle (`f0` → `98`) |
|---|---:|---|---|---|---|---|
| `stream one 100k` | 337 MiB | 119 / 119 / 119 MiB (n=1) | **242.5 / 256.8 / 261.7 MiB** | **155.1 / 155.1 / 155.1 MiB** (n=1) | 2/1.17 → 2/1.68 → **2/2.00** | 2,070 → **1,350 s** |
| `stream one 1M` | 413 MiB | 108 / 302 / 383 MiB (n=22) | **339.3 / 365.7 / 436.6 MiB** | **224.9 / 276.8 / 408.4 MiB** (n=10) | 36/34.60 → 23/22.28 → **11/10.48** | >7,200 → **2,565 s (SETTLED!)** |
| `queue one 100k` | 200 MiB | 104 / 104 / 104 MiB (n=1) | **165.4 / 173.3 / 180.8 MiB** | **132.1 / 132.1 / 132.1 MiB** (n=1) | 2/1.63 → 2/1.48 → **2/2.00** | 1,035 → **780 s** |
| `queue one 1M` | 436 MiB* | 334 / 461 / 518 MiB* (n=7) | **279.0 / 288.2 / 307.2 MiB** | **240.3 / 285.0 / 364.7 MiB** (n=5) | 12/7.99 → 8/8.00* → **6/5.28** | >7,200 → **1,845 s (SETTLED!)** |
| `stream each 100k` | 404 MiB | 155 / 155 / 155 MiB (n=1) | **306.6 / 315.9 / 325.8 MiB** | **207.7 / 207.7 / 207.7 MiB** (n=1) | 2/1.00 → 2/1.58 → **2/2.00** | 2,070 → **1,335 s** |
| `queue each 100k` | 303 MiB | 133 / 133 / 133 MiB (n=1) | **195.0 / 204.2 / 217.5 MiB** | **177.3 / 177.3 / 177.3 MiB** (n=1) | 4/1.00 → 3/1.07 → **2/2.00** | 3,585 → **765 s** |

\* `f033658a` `queue one 1M` reflected the 8-shard livelock overload.

**Direct proof P1B (`19e2299d`) eliminated the `19↔23` trap on `stream one 1M`:**
- `stream one 1M` scaled monotonically `2 → 3 → 4 → 5 → 6 → 7 → 8 → 9 → 10 → 11` during the `2→16` shard split waves (peaking at `11` instances, down from `23` on `f033658a` and `36` on `6c747e67`) and **settled cleanly in `2,565 s`** (zero oscillation!).
- Inside the measurement window, once post-split warm-up subsided, the fleet stepped cleanly **down** `11 → 10` (`w0+289 s`, `rss_max=388MB (0)`) and **`10 → 9` (`w0+589 s`, `rss_max=430MB (0)`)** — explicitly confirming that `streams-1`'s `430 MiB` rollup RSS contributed `(0)` scale-out pressure instead of triggering `rss_hot`!

---

### 7.4 P5 — Zero `1↔2` Post-Split Sawtooth on `100k` (`2b5fb900`)

| `100k` Run | `6c747e67` Settle | `f033658a` Settle | `981b67d2` Settle | `f033658a` `desired` Sequence | `981b67d2` `desired` Sequence | `1↔2` Cycles (`f0` → `98`) |
|---|---:|---:|---:|---|---|---:|
| `stream one 100k` | 3,285 s | 2,070 s | **1,350 s (`-35%`)** | `2→1→2→1→2→1` | **`2` (1 change at `t+648 s`)** | 3 → **0** |
| `queue one 100k` | 1,455 s | 1,035 s | **780 s (`-25%`)** | `2→1→2→1` | **`2` (1 change at `t+72 s`)** | 2 → **0** |
| `stream each 100k` | 2,340 s* | 2,070 s | **1,335 s (`-36%`)** | `2→1→2→1→2→1` | **`2` (1 change at `t+650 s`)** | 3 → **0** |
| `queue each 100k` | >3,600 s | 3,585 s | **765 s (`-79%`)** | `2→3→2→1→2→1→2→1→2` | **`2` (1 change at `t+70 s`)** | 3 → **0** |

**100% VERIFIED PASS.** Every single one of the four `100k` runs made exactly one `1 → 2` transition, split `1 → 2` shards cleanly, held steady at `2` instances / `2` shards with **zero `desired` changes in the measurement window** and **`0` `1↔2` sawtooth cycles**.

---

### 7.5 P6.3 — Continuous Billing Drain at `1M` (`f42d3877`, `25f0fcce`)

| Run | `6c747e67` `w0 → w1` | `f033658a` `w0 → w1` | `981b67d2` `w0 → w1` (`drain_age`, `apply_age`, `spool`, `alerts`) | Status |
|---|---|---|---|---|
| `stream one 100k` | `29→146 s`, spool `4→16`, alert | `7→4 s`, apply `6→7 s`, spool `0→0` | **`2 s → 2 s`, apply `1 s → 0 s`, spool `0 → 0`, `alerts=[]`** | **PASS** |
| `stream each 100k` | `4→4 s`, spool `0→0`, `[]` (42k) | `2→2 s`, apply `0→1 s`, spool `0→0`, `[]` | **`2 s → 2 s`, apply `1 s → 2 s`, spool `0 → 0`, `alerts=[]`** | **PASS** |
| `stream one 1M` | `7,800→8,400 s`, spool `637→675`, alert | `6,226→6,826 s`, apply `6,061→6,661 s`, spool `441→479`, alert | **`0 s → 7 s`, apply `6 s → 5 s`, spool `0 → 0`, `pending=0`**, `w0: []` / `w1: [usage_outbox_lag]`* | **FIXED (`< 10 s` continuous drain, `spool = 0`)** |
| `queue one 100k` | `2 s`, spool `0`, `[]` | `5 s`, spool `0`, `[]` | **`3 s → 3 s`, spool `0 → 0`, `alerts=[]`** | **PASS** |
| `queue one 1M` | `0 s`, spool `0`, `[]` | `6 s`, spool `0`, `[]` | **`2 s → 2 s`, spool `0 → 0`, `alerts=[]`** | **PASS** |
| `queue each 100k` | `7→7 s`, spool `0→0`, `[]` | `3→3 s`, spool `0→0`, `[]` | **`0 s → 0 s`, spool `0 → 0`, `alerts=[]`** | **PASS** |

\* On `stream one 1M`, `probe-w0` had `openAlerts = []`, `drain_age = 0 s`, `apply_age = 6 s`, `spool.depth = 0`. A transient `usage_outbox_lag` alert (`"at least 1001 unacknowledged usage snapshots"`) opened at `w0 + 362 s` — right after `streams-11` scaled in (`11→10` at `w0 + 289 s`, shards handed off at `w0 + 302..357 s`) — while `probe-w1` confirmed drain and rollup never stalled (`drain_age = 7 s`, `apply_age = 5 s`, `spool.depth = 0`, `pendingArtifacts = 0`, `artifactContentMismatches = 0`).

---

### 7.6 P1A / Edge #294 (`HANDLE_MAX_RESIDENT = 16,384`) — Unit Economics & 3 Owner Memory-Acceptance Disclosures

#### Unit Economics Summary (`f033658a` (`8,192`) → `981b67d2` (`16,384`))

| Series & Count | Mean Inst (`f0` → `98`) | Steady Shards (`f0` → `98`) | `resident_streams_max` (win / step) | Max Resident / Single Shard (win / step) | Shard Class A/s (`f0` → `98`) | Shard Class B/s (`f0` → `98`) | Total $/mo (`f0` → `98`) | Cost/Rev (`f0` → `98`) |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| `stream one 100k` | 1.68 → **2.00** | 6 → **2** | 16,967 / 16,967 | 8,562 / 16,524 | 30.99 → **21.60** | 19.40 → **9.72** | $289.44 → **$232.69 (`-20%`)** | 62.8× → **50.5×** |
| `stream each 100k` | 1.58 → **2.00** | 5 → **2** | 16,972 / 16,972 | 8,625 / 16,500 | 30.62 → **21.62** | 16.48 → **9.81** | $276.89 → **$230.76 (`-17%`)** | 60.1× → **50.1×** |
| `stream one 1M` | 22.28 → **10.48** | 32 → **16** | 168,560 / 168,560 | 11,534 / 17,099 | 285.45 → **172.68** | 1,349.13 → **96.86** | $3,691.97 → **$2,027.06 (`-45%`)** | 80.1× → **44.0×** |
| `queue one 100k` | 1.48 → **2.00** | 4 → **2** | 22,892 / 22,892 | 8,866 / 22,892 | 42.72 → **21.77** | 177.29 → **52.29** | $464.63 → **$264.05 (`-43%`)** | 7.17× → **4.07×** |
| `queue each 100k` | 1.07 → **2.00** | 6 → **2** | 25,543 / 25,543 | 9,025 / 25,543 | 61.25 → **21.80** | 263.38 → **65.63** | $621.81 → **$271.69 (`-56%`)** | 9.60× → **4.19×** |
| `queue one 1M` | 8.00* → **5.28** | 4–8* → **16** | 176,228 / 176,228 | 11,276 / 25,445 | 72.47* → **175.37** | 4,832.72* → **909.61** | $4,068.98 → **$2,097.22 (`-48%`)** | 6.28× → **3.24×** |

#### Owner Memory-Acceptance Disclosure 1 — Live 1 GiB Firecracker RSS Audit (`streams-1` vs `streams-2..N`)

| Run | `streams-1` (`ROLLUP=1`) Step Peak (MiB) | `streams-1` Window Min / Med / Max (MiB) | `streams-2..N` Step Peak (MiB) | `streams-2..N` Window Inst Min / Med / Max (MiB) | `each` Auth Feeds Co-resident |
|---|---:|---|---:|---|---|
| `stream one 100k` | 292.1 | 242.5 / 256.8 / **261.7** | 155.1 (n=1) | 155.1 / 155.1 / **155.1** | No |
| `stream each 100k` | 346.3 | 306.6 / 315.9 / **325.8** | 207.7 (n=1) | 207.7 / 207.7 / **207.7** | **Yes (`91.5 MB` feeds)** |
| `queue one 100k` | 325.1 | 165.4 / 173.3 / **180.8** | 132.1 (n=1) | 132.1 / 132.1 / **132.1** | No |
| `queue each 100k` | 407.0 | 195.0 / 204.2 / **217.5** | 177.3 (n=1) | 177.3 / 177.3 / **177.3** | **Yes (`91.4 MB` feeds)** |
| `stream one 1M` | **495.5** | 339.3 / 365.7 / **436.6** | **441.2** (n=10) | 224.9 / 276.8 / **408.4** | No |
| `queue one 1M` | 444.5 | 279.0 / 288.2 / **307.2** | **451.6** (n=5) | 240.3 / 285.0 / **364.7** | No |

All `each 100k` runs (co-locating `91.5 MB` auth feeds with `HANDLE_MAX_RESIDENT = 16,384`) had substantial 1 GiB headroom: `stream each 100k` peaked at `346.3 MiB` (`325.8 MiB` steady) and `queue each 100k` peaked transiently at `407.0 MiB` (`217.5 MiB` steady) — **lower** than `f033658a`'s `404.4 MiB` / `302.7 MiB` steady RSS because each instance held `1` shard instead of `2–3`!

#### Owner Memory-Acceptance Disclosure 2 — Multi-Shard Co-location, `475 MiB` / `500 MiB` Lines, and OOM Safety

| Run | `shards_per_instance_max` (step / win) | RSS at Max Co-located Shards (step / win) | Co-located (`>=2` shards) near 70% (`>=10k`/shard): Max RSS & Profile | Beats `>= 475 MiB` / `>= 500 MiB` | Cumulative `admit_shed` / `admit_shed_rss` / `l0_write_sheds` | OOM Kills / Reboots |
|---|---:|---|---|---:|---:|---:|
| `stream one 100k` | 2 / 1 | 292.1 / 261.7 MiB | 0 beats (split to 1/inst) | **0 / 0** | **0 / 0 / 0** | **0** |
| `stream each 100k` | 2 / 1 | 344.3 / 325.8 MiB | 0 beats (split to 1/inst) | **0 / 0** | **0 / 0 / 0** | **0** |
| `queue one 100k` | 2 / 1 | 193.1 / 180.8 MiB | 0 beats (split to 1/inst) | **0 / 0** | **0 / 0 / 0** | **0** |
| `queue each 100k` | 2 / 1 | 304.0 / 217.5 MiB | 0 beats (split to 1/inst) | **0 / 0** | **0 / 0 / 0** | **0** |
| `stream one 1M` | **3 / 3** | 418.3 / 309.5 MiB | **Step:** `462.0 MiB` (`streams-1`, 2 sh, `14,108`/sh, `24,516` tot); non-rollup `441.2 MiB` (`streams-2`, 2 sh, `13,364`/sh). **Win:** `436.6 MiB` (`streams-1`, 2 sh, `11,182`/sh); non-rollup **`333.6 MiB`** (`streams-5`, 2 sh, `10,335`/sh). | **1 / 0** (`t+1,825 s`, `streams-1`, `495.5 MiB`, 1 sh) | **0 / 0 / 0** | **0** |
| `queue one 1M` | **5 / 5** | 278.6 / 278.6 MiB | **Step:** `451.6 MiB` (`streams-2`, 2 sh, **`19,907`/sh**, `39,769` tot — above `16,384` cap!). **Win:** **`364.7 MiB`** (`streams-2`, **4 co-located sh**, `11,112`/sh right at 70%, `39,135` tot). | **0 / 0** | **0 / 0 / 0** | **0** |

- **`475 MiB` pressure release & `500 MiB` RSS shed line:** Across all 25 runs, **only 1 heartbeat sample ever crossed `475 MiB`** (`stream one 1M`, `t+1,825.1 s`, `streams-1` at `495.5 MiB` right after the `8→16` split wave completed), after which RSS dropped back to `339–437 MiB` (median `365.7 MiB`). **Zero (`0`) samples reached `500 MiB`**, **zero (`0`) `admit_shed` / `admit_shed_rss` / `stream_shed` / `wedge_shed` / `l0_write_sheds` fired** (verified on cumulative counters in every `probe-w0.json` and `probe-w1.json`), and **zero (`0`) OOM kills or unexpected reboots** occurred across the entire campaign.

#### Owner Memory-Acceptance Disclosure 3 — Active `32 + 48 MiB` Caches Verification

Confirmed both in source profiles (`deploy/profiles/{dedicated-cell.env,shared-cell.env}`) and in the live deployed Habanero service environment (`/operator/data.json` and `/v1/debug/load` on `svc-cell-24`):
- `SHARED_CACHE_BYTES = 33554432` (`32 MiB`)
- `TELEMETRY_CACHE_BYTES = 50331648` (`48 MiB`) — total `80 MiB` shipped caches active
- `HANDLE_MAX_RESIDENT = 16384`
- `ADMIT_RSS_SHED_MB = 500` (live `local.rss_shed_mb = 500`, `local.read_memory_capacity_bytes = 131072000`)

---

### 7.7 P3 & P4 Regression Check (`each` Container Tracker & Auth Feeds)

- **P3 (`container_tracker_capacity`):** **`0` refusals** on creates and touches across both `stream each 100k` (`tracked_projects_max = 32,661 < 32,768`, `90,000/90,000` created) and `queue each 100k` (`tracked_projects_max = 32,615 < 32,768`, `90,000/90,000` created).
- **P4 (Auth snapshot feeds & RSS delta `each − one`):**
  - Feed load times: `100` (`0.1 MB`) `22 s`, `1,000` (`0.9 MB`) `22 s`, `10,000` (`9.2 MB`) `22 s`, `100,000` (`91.5 MB`) `84 s` (identical on both `stream each` and `queue each`, quantized to `r149.py`'s 20 s poll against `FEEDS_REFRESH_SECS=60`).
  - Steady window RSS delta (`each − one` at `100k`): `streams-1` `+64.1 MiB` (`325.8` vs `261.7 MiB`) / `streams-2` `+52.6 MiB` (`207.7` vs `155.1 MiB`) on streams; `streams-1` `+36.7 MiB` (`217.5` vs `180.8 MiB`) / `streams-2` `+45.2 MiB` (`177.3` vs `132.1 MiB`) on queues.

---

## 8. Single Remaining Action Item

All 6 Round 2 priorities are resolved except one narrow queue-create contract detail on `queue one 1M`:
1. **Emit `Retry-After: 1` on `503 queue_unavailable` (`src/application/queues.rs:155` / `src/product/answers.rs:44-47`):** Currently `NqRefusal::Internal("shard fenced/moved; retry")` omits `Retry-After`, causing SDK/bench clients to abort after 3 s (`4` attempts) instead of riding through to `15 s` — accounting for `3,175` of the `7,351` uncreated queues and `1,154` reshaping touch errors on `queue one 1M`. Together with smoothing `409 not_stream_owner` shard-move tail latency on `PUT /v1/queues/{name}` under 1,536-creator concurrency (`4,176` uncreated), this will bring `queue one 1M` to `100.0%` creates matching `stream one 1M` (`900,000/900,000`).
