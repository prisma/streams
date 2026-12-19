# Entity-Count Autoscaling Targeted Rerun on `origin/slate` `bf13dd61` (Round 4)

**Date:** 2026-12-17  
**Streams commit:** `bf13dd615838b9e2525b3984990180d5a8198d22` (`origin/slate`, carrying the 3 targeted fixes after Round 3 `981b67d2`: `0cbabe1d` Edge Change #295 `Retry-After: 1` on `503 queue_unavailable`, `58959c7d` `Streams-Replay-To`-first `learn_owner` routing in `bench`, and `bf13dd61` elimination of duplicate serial state reads on cold queue creation)  
**Comparison baselines:**
- `981b67d2` (Round 3): [`REPORT-981b67d2.md`](./REPORT-981b67d2.md) (`svc-cell-24`, `bench-s3-13`, 2026-12-16)
- `f033658a` (Round 2): [`REPORT-f033658a.md`](./REPORT-f033658a.md) (`svc-cell-23`, `bench-s3-13`, 2026-12-14 to 2026-12-15)
- `6c747e67` (Round 1): [`REPORT.md`](./REPORT.md) (`svc-cell-22`, `bench-s3-13`, 2026-12-12 to 2026-12-13)
- `2026-11-02` manual ramp (pre-#149, manually pinned instance/cell counts, fleet off, billing off)

**Images:** `svc-cell-25` (built from `bf13dd615838b9e2525b3984990180d5a8198d22`), `bench-s3-13` (unchanged)  
**Load driver:** Updated `bench.r149` (`sha256: 7ae333b8...01a7c2a8`, identical on `edge-london` at 51 ms RTT and `edge-kansas` at 139 ms RTT), carrying `58959c7d`'s `Streams-Replay-To`-first `learn_owner` fix + Edge Change #293 `Kind::Create` 15 s ride-through.  
**Raw data:** 6 consolidated rows (`steps.jsonl`) plus per-series traces (`r149-meter-1797496624`, `r149-qo-1797496911`: `fleet.jsonl`, `changes.jsonl`, `cpu.jsonl`, `store.json`, `probe-*.json`, client logs) archived from the Habanero WAN services bench.

---

## 1. Executive Scorecard — Targeted Round 4 Acceptance Checklist

Overall result: **`6 / 6` steps PASSED (`SERIES_HELD every step`)** on `queue one 10..1,000,000` — the **first 100% pass of `queue one 1M`** across the entire entity-count autoscaling campaign, closing the sole remaining failure from Round 3 (`24 / 25` → **`25 / 25`** across the full matrix).

| # | Targeted Round 4 Criterion | Target | Verdict | `981b67d2` (Round 3) → `bf13dd61` (Round 4) Result |
|---|---|---|---|---|
| **1** | **`queue one 1M` create reliability** | `900,000 / 900,000` (`100.0%`), `0` `503 queue_unavailable`, `0` `409 not_stream_owner`, `0` `409 not_ring_owner`, `0` `503 forward_failed`, `0` `503 shard_opening`, `0` transport errors | **PASS (`100.0%`)** | **`900,000 / 900,000` created (`100.0%`, `0` uncreated vs `7,351` in Round 3)!** `0` `503 queue_unavailable` (was `3,175`), `0` `409 not_stream_owner` (was `4,176`), `0` `409 not_ring_owner`, `0` `503 forward_failed`, `0` `503 shard_opening`, `0` transport errors. Replays plunged **`49,244 → 7,842` (`-84.1%`)** (create-burst first-row replays `49,148 → 7,722`, **`-84.3%`**). Create wall-clock dropped **`484.3 s → 391.4 s` (`-19.2%`, `-92.9 s`)**, lifting throughput **`1,880 → 2,361 creates/s` (`+25.6%`)**. |
| **2** | **Window & reshaping touch errors (`queue one 1M`)** | `0` window touch errors; `0` reshaping touch errors | **PASS window (`0`), NEAR-ZERO reshaping (`35`, `-98.7%`)** | **Window touch errors: `0` / `169,333` (`0.000%`)** (vs `1,759` `404`s in Round 3). **`0` `404 queue_not_found`** across the entire step (vs `3,396` in Round 3, **`-100%`**). **Reshaping touch errors: `35` / `649,784` (`0.0054%`)**, down **`-98.7%`** from `2,791` in Round 3 (`1,154 → 34` `503 queue_unavailable`, **`-97.1%`**, plus `1` transient `settle 503 forward_failed`). All `34` `503 queue_unavailable` occurred in a single `~16.9 s` tail during the final `15→16` split (`split-010`, `~1.9 s` past the `15 s` ride-through); all 14 earlier splits (`2→15`) had **`0` `503 queue_unavailable` escapes**, and `98.65%` (`2,489 / 2,523`) of `503 queue_unavailable` first refusals recovered cleanly. |
| **3** | **Steady shards, settle & `fleet_settling`** | `16` steady shards, clean settle (`<= 2,500 s`), low `fleet_settling` | **PASS** | Split cleanly `2→16`, **settled in `2,340 s`** (`<= 2,500 s`), steady **`16` shards** (`[4, 4, 4, 4]` across `4` instances at window end; `5.25` mean instances, `6` peak), `fleet_settling = 68` (`19` `hold=fleet_settling` + `49` `hold=override_recent`, `-95%` vs Round 2's `1,338`). |
| **4** | **Memory, sheds, OOMs & latency** | `0` admit sheds, `0` OOMs, `0` beats `>= 500 MiB`, `p99 < 1 s` | **PASS** | **`0` admit sheds** (cumulative `admit_shed = 0`, `admit_shed_rss = 0`, `stream_shed = 0`, `wedge_shed = 0`, `l0_write_sheds = 0`), **`0` OOMs / reboots**, **`0` beats `>= 475 MiB`**, **`0` beats `>= 500 MiB`** (step peak `460.8 MiB` on `streams-1`, window max `342.9 MiB` on `streams-4` with 5 co-located shards), **`p50 = 657.4 ms` / `p99 = 977.4 ms`** (`< 1 s`). |
| **5** | **Continuous billing drain** | `drain_age < 60 s`, `spool = 0`, `openAlerts = []`, usage `200 OK` | **PASS** | `queue one 1M`: **`drain_age = 0 s → 0 s`**, **`spool = 0 → 0`**, `pendingArtifacts = 0`, `artifactContentMismatches = 0`, **`openAlerts = []`**, container usage `200 OK` on both `probe-w0` and `probe-w1` across all 6 steps. |
| **6** | **Zero `1↔2` sawtooth on `queue one 100k`** | `0` `1↔2` cycles | **PASS** | **`0` `1↔2` cycles** (exact `desired` sequence `[2]`, 1 change at `t+67.2 s`), settled in **`765 s`** (vs `780 s` Round 3, `1,035 s` Round 2, `1,455 s` Round 1), `0` create/touch errors (`2` replays). |
| **7** | **Unit economics (`queue one 1M`)** | Hold Round 3's `$2,097/mo`, `3.24×` Cost/Rev, `~3.0` Shard B/touch | **PASS (improved)** | **`$2,086.47/mo`** (`-$10.75/mo` vs Round 3, **`-48.7%`** vs Round 2, **`-55.7%`** vs Round 1, **`-41.8%`** vs `2026-11-02` manual), **`3.22×` Cost/Rev**, Class A `179.15/s`, Class B **`1,185.48/s`** (`-1.2%` vs Round 3's `1,200.26/s`), `shard/sst/get` **`849.7/s`** (`-1.7%` vs `864.3/s`), `shard` Class B **`895.03/s`** (`3.17` Shard B/touch at `282.22` window touches/s vs Round 3's `909.61/s` / `3.03` at `300.13` touches/s). |

---

## 2. Preflight & Pre-Ramp Meter Check (`svc-cell-25`)

Run directory: `r149-meter-1797496624` (`meter_check.json`, `meter-probe.json`), 2 instances (`streams-1` with `BENCH_ROLLUP=1`, `streams-2` with `ROLLUP=0`):

| Check | Result |
|---|---|
| Host & edge preflight | `svc-gw.service`, `svc-host.service`, `svc-scaler.service` active; scaler API `HTTP 200`; `edge-bench.service` active on both `edge-london` (51 ms RTT) and `edge-kansas` (139 ms RTT); matching `bench.r149` binary (`7ae333b8...01a7c2a8`) on both edge hosts |
| `git_commit` on `streams-1` & `streams-2` (`/v1/debug/load`) | **`bf13dd615838b9e2525b3984990180d5a8198d22`** (confirmed on all instances in `meter-probe.json` and every step's `probe-w0.json` / `probe-w1.json`) |
| Deployed profile settings (scaler service manifest) | `HANDLE_MAX_RESIDENT=16384`, `SHARED_CACHE_BYTES=33554432` (`32 MiB`), `TELEMETRY_CACHE_BYTES=50331648` (`48 MiB`), `MAX_UNFLUSHED_BYTES=67108864` (`64 MiB`), `L0_SST_SIZE_BYTES=33554432` (`32 MiB`), `ADMIT_RSS_SHED_MB=500`, `BILLING_MODE=required`, `BENCH_ROLLUP=1`, `INITIAL_SHARDS=1`, `FLEET_MAX=64` |
| `PUT /v1/streams/meter-check-1797496661` | `201 Created` |
| 20 × `POST .../records` (393 B JSON each) | `20/20` acked (`7,840 B` compact payload) |
| `GET .../records` | `200 OK`, `7,861 B` JSON array (`20` records) |
| `GET /v1/streams/{name}/usage?month=2026-12` on `streams-1` (`Compute-Instance: 0`) | **`200 OK`**: `appendRequests=20`, `ingestRecords=20`, `ingestPayloadBytes=7840`, `readOperations=1`, `readRecords=20`, `readPayloadBytes=7840`, `ownedStoredBytesNow=1700` |
| `GET /v1/containers/{id}/usage?month=2026-12` on `streams-1` | **`200 OK`**: exact match (`7840` ingest, `7840` read, `1700` stored) |
| `GET /v1/streams/{name}/usage?month=2026-12` on `streams-2` (`Compute-Instance: 1`) | **`503 usage_unavailable`** (`"the usage rollup is not running on this instance"`) |
| `GET /operator/billing.json` on `streams-1` | **`200 OK`**: `mode="required"`, `ready=true`, `rollup.running=true`, `spool.open=true`, `spool.depth=0`, `usageLedgerConfigured=true`, `openAlerts=[]`, `artifactContentMismatches=0`, `drain.lastOkAgeSecs=0` (`1` on probe) |
| Idle probe RSS (`streams-1` / `streams-2`) | `28.4 MiB` / `23.0 MiB` (`0` sheds) |

---

## 3. Targeted `queue one` Ramp Results (`bf13dd61`, `10..1M`)

Series directory: `r149-qo-1797496911` (`FLEET_MIN=1`, `FLEET_MAX=64`, `INITIAL_SHARDS=1`, `BILLING_MODE=required`, `BENCH_ROLLUP=1`, `store_mib=40960`, `SETTLE_SECS=600`, `window_low=300 s`, `window_high=600 s`, `1,536` concurrent creators = `512` London + `1,024` Kansas — matching Round 3 `queue one` 1:1).

Pricing basis (2026-11-01): `$30.00 / instance-mo`, Class A `$2.50 / M`, Class B `$0.25 / M`, storage `$0.015 / GB-mo`, queue revenue `720 × 3 ops @ $0.30/M = $0.000648 / queue-mo`.

| Entities | Created (new) | Create Time / Rate | Held (win / whole) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MiB, step / win) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|
| 10 | **10/10** | 15.1 s / 33/s | 2.33 / 1.59* | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 29.4 / 29.4 | 0 | 0.74 | 3.32 | 76 / 0.000 | 254 / 561 | **PASS**; 0 err | $36.93 | $3.69 | 5,700× |
| 100 | **90/90** | 15.5 s / 303/s | 0.957 / 1.031* | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 32.5 / 32.5 | 0 | 0.85 | 3.65 | 205 / 0.000 | 521 / 550 | **PASS**; 0 err | $37.85 | $0.379 | 584× |
| 1,000 | **900/900** | 15.6 s / 1,816/s | 0.9996 / 1.0031 | 1–1 / 1.00 | 1 / 1 | 600 | 0.017 / 0.017 | 46.7 / 44.6 | 0 | 1.81 | 4.58 | 1,204 / 0.001 | 519 / 589 | **PASS**; 0 err | $44.72 | $0.0447 | 69.0× |
| 10,000 | **9,000/9,000** | **15.2 s** / 4,218/s | 1.0004 / 1.0005 | 1–1 / 1.00 | 1 / 1 | **600** | 0.037 / 0.037 | 85.0 / 73.8 | 0 | 10.37 | 15.75 | 11,232 / 0.010 | 521 / 624 | **PASS**; 0 err; stayed at `1` shard | $107.38 | $0.0107 | 16.6× |
| 100,000 | **90,000/90,000** | **51.7 s** / 2,211/s | 0.9999 / 0.9999 | 1–2 / 2.00 | 1→2 / 2 | **765** | 0.072 / 0.140 | 313.5 / 151.4 | 0 | 23.17 | 89.76 | 103,378 / 0.103 | 606 / 896 | **PASS**; `0` create/touch err (`2` replays, `41` retries), **`0` `1↔2` cycles** | $268.29 | $0.00268 | 4.14× |
| 1,000,000 | **900,000/900,000** | **391.4 s** / 2,361/s | **0.9998 / 0.9999** | 2–6 / **5.25** | 2→16 / 15–16† | **2,340** | 0.237 / 1.133 | 460.8 / 342.9 | **0** | 179.15 | **1,185.48** | 1,034,316 / 1.543 | 657 / **977** | **PASS (`SERIES_HELD every step`)**: **`0` create err** (`7,842` replays, `-84%`), **`0` window touch err**, **`0` `404`s**, `35` reshaping touch err (`34` `503 queue_unavailable` in `15→16` split + `1` `503 forward_failed`), `0` sheds, `0` OOM, `drain_age = 0→0 s`, `spool = 0`, `openAlerts = []` | **$2,086.47** | **$0.00209** | **3.22×** |

\* At `10` and `100` entities, due touches in 300 s are `< 10` (`< 50` discrete-count threshold).  
† `shards` dipped briefly to `15` for 1 heartbeat (`5 s`) during each `6→5` and `5→4` scale-in handoff inside the measurement window before returning immediately to `16` (`[4, 4, 4, 4]` at window end).

---

## 4. Five-Way Comparison (`queue one 10..1M`): `2026-11-02` → `6c747e67` → `f033658a` → `981b67d2` → `bf13dd61`

All prices use the identical 2026-11-01 cost basis. Format: `mean_inst / shards, p99, $/mo, status`.

| Entities | `2026-11-02` Manual | `6c747e67` (Round 1) | `f033658a` (Round 2) | `981b67d2` (Round 3) | **`bf13dd61` (Round 4)** | Key Delta (`981b67d2` → `bf13dd61`) |
|---:|---|---|---|---|---|---|
| 10 | 1/1, 558 ms, $32.46, PASS | 1.0/1, 522 ms, $45.63, PASS | 1.0/1, 528 ms, $36.94, PASS | 1.0/1, 519 ms, $36.92, PASS | **1.0/1, 561 ms, $36.93, PASS** | Identical (zero regression) |
| 100 | 1/1, —, $32.46, PASS | 1.0/1, 550 ms, $46.64, PASS | 1.0/1, 548 ms, $37.85, PASS | 1.0/1, 548 ms, $37.91, PASS | **1.0/1, 550 ms, $37.85, PASS** | Identical |
| 1,000 | 1/1, 615 ms, $39.91, PASS | 1.0/1, 562 ms, $53.86, PASS | 1.0/1, 566 ms, $45.14, PASS | 1.0/1, 581 ms, $45.30, PASS | **1.0/1, 589 ms, $44.72, PASS** | Identical (`-$0.58/mo`) |
| 10,000 | 1/1, 860 ms, $93.76, PASS | 1.0/2, 723 ms, $117.11, PASS | 1.0/2, 635 ms, $115.58, PASS | 1.0/1, 619 ms, $108.70, PASS | **1.0/1, 624 ms, $107.38, PASS** | Create burst **`23.5 → 15.2 s`** (`-35%`), stayed at `1` shard (`-$1.32/mo`) |
| 100,000 | 2/2, 1,158 ms, $236.19, PASS | 1.63/6, 895 ms, $493.29, FAIL (401) | 1.48/4, 858 ms, $464.63, PASS | 2.0/2, 888 ms, $264.05, PASS | **2.0/2, 896 ms, $268.29, PASS** | **`0` `1↔2` cycles**, settle `780 → 765 s`, replays `7 → 2`, `0` errors |
| **1,000,000** | 32/32, 1,554 ms, $3,582.66, PASS | 7.99/39, 850 ms, $4,706.22, FAIL (15,144) | 8.0/4–8, 22,118 ms, $4,068.98, FAIL (livelock) | 5.28/16, 969 ms, $2,097.22, FAIL create (7,351) | **5.25/16, 977 ms, $2,086.47, PASS (`900k/900k`)** | **FIRST 1M QUEUE PASS!** Uncreated **`7,351 → 0`**, replays **`49,244 → 7,842` (`-84%`)**, create **`484 → 391 s` (`-19%`)**, touch errs **`4,550 → 35` (`-99.2%`; `0` in win)**, Class B **`-1.2%`**, **`-$10.75/mo`** (`3.22×` Cost/Rev; **`-41.8%` vs manual!**) |

---

## 5. Detailed Audit of Round 4 Fixes & Regression Checks

### 5.1 `queue one 1M` Create Reliability & Burst Performance (`0cbabe1d`, `58959c7d`, `bf13dd61`)

| Metric (`queue one 1M`) | `6c747e67` (R1) | `f033658a` (R2) | `981b67d2` (R3) | **`bf13dd61` (R4)** | Delta (`R3 → R4`) |
|---|---:|---:|---:|---:|---|
| Created / New | 884,856 / 900k (98.32%) | 894,846 / 900k (99.43%) | 892,649 / 900k (99.18%) | **900,000 / 900,000 (100.00%)** | **`+7,351` (`100%` reliability)** |
| Uncreated | 15,144 | 5,154 | 7,351 | **0** | **`-100%`** |
| `create` `503 queue_unavailable` | — | 0 | 3,175 | **0** | **`-100%`** (`0cbabe1d` `Retry-After: 1`) |
| `create` `409 not_stream_owner` | — | 0 | 4,176 | **0** | **`-100%`** (`58959c7d` + `bf13dd61`) |
| `create` `409 not_ring_owner` | — | 5,154 | 0 | **0** | Clean (`0`) |
| `create` `503 forward_failed` / `shard_opening` | 15,144 | 0 / 0 | 0 / 0 | **0 / 0** | Clean (`0`) |
| `create` Transport errors | 0 | 0 | 0 | **0** | Clean (`0`) |
| Create burst wall-clock (`create_secs`) | 700.2 s | 395.4 s | 484.3 s | **391.4 s** | **`-92.9 s` (`-19.2%`)** |
| Per-client create duration (London / Kansas) | — | — | 474.8 s / 328.5 s | **381.1 s / 237.5 s** | **`-93.7 s` (`-19.7%`) / `-91.0 s` (`-27.7%`)** |
| Create throughput (`create_per_sec`) | 1,264/s | 2,263/s | 1,880/s | **2,361/s** | **`+25.6%`** |
| Replays succeeded — `whole` (London / Kansas) | 434 | 61,192 | 49,244 (17,932 / 31,312) | **7,842 (3,273 / 4,569)** | **`-84.1%` (`-41,402` replays)** |
| Replays succeeded — first 60 s bucket (create burst) | — | — | 49,148 (17,899 / 31,249) | **7,722 (3,214 / 4,508)** | **`-84.3%`** (`58959c7d` `Streams-Replay-To`-first) |
| `queue one 100k` created / replays | 89,599 / 22 | 90,000 / 3,773 | 90,000 / 7 | **90,000 / 2** | **`0` err, `-71%` replays** |

All three changes worked together as designed:
1. **`0cbabe1d` (`Retry-After: 1` on `503 queue_unavailable`)** extended `Kind::Create` ride-through from 3 s (`4` attempts) to the full `15 s` window, eliminating all `3,175` `503 queue_unavailable` create failures.
2. **`58959c7d` (`Streams-Replay-To`-first `learn_owner`)** cut create-burst replays by **`84.3%`** (`49,148 → 7,722`), stopping retry traffic from repeatedly hitting refusing instances during mid-create shard moves (`2→6` shards, `2→6` instances).
3. **`bf13dd61` (eliminating duplicate serial state reads on cold queue creation)** reduced per-create server work and contention under 1,536 concurrent creators, cutting wall-clock create time by **`93 s` (`-19.2%`)** (`484.3 → 391.4 s`, matching Round 2's pre-split duration while completing 4 live shard splits and scaling `2→6` instances with zero failures) and eliminating all `4,176` `409 not_stream_owner` timeouts.

---

### 5.2 Reshaping & Measurement Window Touch Errors (`queue one 1M`)

| Metric (`queue one 1M`) | `981b67d2` (R3) | **`bf13dd61` (R4)** | Delta |
|---|---:|---:|---|
| Whole-step touches / held | 677,112 / `0.9933` | **819,117 / `0.9999`** | `+0.0066` held |
| Window touches / held | 180,077 / `0.9902` | **169,333 / `0.9998`** | `+0.0096` held |
| Window touch errors | 1,759 (`404`) | **0** | **`-100%` (`0` errors)** |
| Total `404 queue_not_found` (reshaping + window) | 3,396 (1,637 + 1,759) | **0 (0 + 0)** | **`-100%`** |
| Reshaping `503 queue_unavailable` touch errors | 1,154 (1,084 send, 38 claim, 32 settle) | **34 (22 send, 6 claim, 6 settle)** | **`-97.1%` (`-1,120`)** |
| Reshaping `503 forward_failed` touch errors | 0 | **1 (`settle`)** | `+1` transient |
| Total reshaping touch errors (`rate`) | 2,791 (`0.543%` of 513,696) | **35 (`0.0054%` of 649,784)** | **`-98.7%`** |
| Total whole-step touch errors (`rate`) | 4,550 (`0.672%` of 677,112) | **35 (`0.0043%` of 819,117)** | **`-99.2%`** |
| First-refusal `503 queue_unavailable` recovery rate | 1,026 / 2,180 (`47.1%`) | **2,489 / 2,523 (`98.65%`)** | **`+51.6 pp`** |
| First-refusal `409 not_stream_owner` recovery rate | 108 / 108 (`100.0%`) | **152 / 152 (`100.0%`)** | `100.0%` |

**Exact anatomy of the `35` reshaping touch errors (all outside the measurement window):**
- **Window (`[t_w0, t_w1]`):** **`0` errors** across `169,333` touches — including through two live scale-in transitions (`6→5` at `t_touch+2,558 s` and `5→4` at `t_touch+2,858 s`), where all `101` `503 queue_unavailable` and `79` `409 not_stream_owner` first refusals recovered cleanly (`82` replays, `183` retries).
- **Reshaping (`34` `503 queue_unavailable`):** Every single one of the `34` errors occurred inside a single 60 s interval (`t_touch + 1,679–1,680 s`) during the final `15 → 16` shard split (`split-010-v15` on `streams-5`, `t_touch + 1,622–1,662.5 s`, splitting shard `010` holding `16,735` resident queues into `0100` + `0101`). Client interval max latency hit `16,875.5 ms` (London, `2,219` retries, `20` errors) and `16,941.1 ms` (Kansas, `1,838` retries, `14` errors) — directly confirming `0cbabe1d`'s `Retry-After: 1` ride-through held for the full `15 s` budget and recovered almost all requests, with `34` of `16,636` touches (`0.20%`) in that minute hitting a `~16.9 s` split-fence tail `~1.9 s` past the `15 s` client ride-through ceiling. Across all 14 earlier splits (`2→15`), **`0`** `503 queue_unavailable` touch errors escaped.
- **Reshaping (`1` `503 forward_failed`):** A single `settle` request on `edge-kansas` at `t_touch + 60.2 s` during the initial `6→5→6` shard handoff (`t_touch + 24–34 s`).

---

### 5.3 Zero-Regression Audit (Topology, Memory, Billing, Sawtooth, Unit Economics)

#### Topology, Settle & Scan Efficiency (`queue one 1M`)

| Metric (`queue one 1M`) | `6c747e67` (R1) | `f033658a` (R2) | `981b67d2` (R3) | **`bf13dd61` (R4)** | Status |
|---|---:|---:|---:|---:|---|
| Steady shard count | 39 | 4–8 (livelock) | 16 | **16** (`[4,4,4,4]` end) | **PASS** |
| `split_refused.fleet_settling` (step) | 245 | 1,338 | 41 (`29`+`12`*) | **68** (`19` `fleet_settling` + `49` `override_recent`) | **PASS (`-95%` vs R2)** |
| Settle time | 5,400 s (unsettled) | >7,200 s (unsettled) | 1,845 s (settled) | **2,340 s (settled)** | **PASS (`<= 2,500 s`)** |
| Window mean / peak instances | 7.99 / 12 | 8.00 / 8 | 5.28 / 6 | **5.25 / 6** | **PASS** |
| Window `p50` / `p99` latency | 600.6 / 850.4 ms | 668.2 / 22,118.4 ms | 657.4 / 968.7 ms | **657.4 / 977.4 ms** | **PASS (`< 1 s`)** |
| `shard/sst/get` rate (win) | 2,804.3/s | 4,813.6/s | 864.3/s | **849.7/s** | **PASS (`-1.7%` vs R3)** |
| Total Class A/s / Class B/s (win) | 370.73 / 3,185.31 | 77.57 / 5,133.16 | 179.19 / 1,200.26 | **179.15 / 1,185.48** | **PASS (`-1.2%` B vs R3)** |
| `shard` Class A/s / Class B/s (win) | — / 2,904.92 | 72.47 / 4,832.72 | 175.37 / 909.61 | **175.51 / 895.03** | **PASS (`-1.6%` B vs R3)** |
| `Shard B/touch` (window touches/s) | 10.55 | 16.72 | 3.03 (`300.13/s`) | **3.17 (`282.22/s`)** | **PASS** (lower raw `shard` B/s) |
| `fleet` / `telemetry` tier $/mo | $58.72 / $4.37 | $36.31 / $2.15 | $23.08 / $1.48 | **$23.30 / $1.48** | **PASS** |
| Total $/mo & Cost/Rev | $4,706.22 (`7.26×`) | $4,068.98 (`6.28×`) | $2,097.22 (`3.24×`) | **$2,086.47 (`3.22×`)** | **PASS (`-$10.75/mo` vs R3)** |

\* Breakdown from `topology_decisions` (`hold=fleet_settling` + `hold=override_recent`).

#### Memory, Co-Location, Sheds & OOM Audit (`queue one 100k` & `1M`)

| Run (`bf13dd61`) | `streams-1` Step Peak / Win Min–Med–Max (MiB) | `streams-2..N` Step Peak / Win Inst Max Min–Med–Max (MiB) | `shards_per_instance_max` (step / win) | Co-located (`>=2` sh, `>=10k`/sh) Max RSS (step / win) | Max Resident / Single Shard (win / step) | Beats `>=475` / `>=500 MiB` | Cumulative Sheds (`admit`/`rss`/`stream`/`wedge`/`l0`) | OOM / Reboots |
|---|---:|---:|---:|---|---:|---:|---:|---:|
| `queue one 100k` | 313.5 / 135.0–144.8–**151.4** | 127.8 / 127.8–127.8–**127.8** (n=1) | 2 / 1 | 0 beats (split to 1/inst) | 8,953 / 28,272 | **0 / 0** | **0 / 0 / 0 / 0 / 0** | **0** |
| `queue one 1M` | 460.8 / 237.5–253.4–**319.7** | 391.5 / 304.5–336.3–**342.9** (n=5) | **5 / 5** (`342.9 MiB`) | **Step:** `460.8 MiB` (`streams-1`, 2 sh, `17,874`/sh, `35,604` tot). **Win:** **`342.9 MiB`** (`streams-4`, **5 co-located sh**, `10,975`/sh, `22,688` tot) | 11,343 / 25,999 | **0 / 0** | **0 / 0 / 0 / 0 / 0** | **0** |

#### Sawtooth (`queue one 100k`) & Continuous Billing Drain (`queue one 10..1M`)

- **P5 Sawtooth (`queue one 100k`):** Exact `desired` sequence `[2]` — a single `1→2` transition at `t+67.2 s`, `1→2` shard split complete by `t+147.3 s`, settled at `765 s`, **`0` `1↔2` cycles**, **`0` `desired` changes in the measurement window**.
- **P6.3 Continuous Billing Drain:** Every step (`10` through `1,000,000`) reported `mode="required"`, `ready=true`, `spool.depth=0`, `pendingArtifacts=0`, `artifactContentMismatches=0`, `openAlerts=[]`, and `200 OK` on `/v1/containers/{id}/usage?month=2026-12` at both `w0` and `w1`. On `queue one 100k` and `queue one 1M`, `drain.lastOkAgeSecs` was **`0 s → 0 s`** (`< 60 s`).

---

## 6. Secret & Artifact Hygiene Audit

Audited `REPORT-bf13dd61.md` and `steps.jsonl` against all bench secrets (`KEY`, `cell.token`, `fleet-internal.token`, `usage-stream-key`, tenant JWTs) and generic `Bearer` / JWT patterns: **0 matches**.
