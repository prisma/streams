# `prisma/streams` Round 6 Scale-Test Report & Team Handover (`c6ed89c4e`, `LAYOUT_VERSION 12`, Queues 10x Waves Q0–Q3 + R5 Parts 1–2)

**Date:** 2026-12-28  
**Target Revision:** `prisma/streams` `origin/slate` at **`c6ed89c4e096fdb7dae6fef695420abbbad9bc17`** (`c6ed89c4e`, `LAYOUT_VERSION 12`)  
**Prior Baselines:** Round 5 (`65b2930f`, [`REPORT-65b2930f.md`](./REPORT-65b2930f.md)), Round 4 (`bf13dd61`, [`REPORT-bf13dd61.md`](./REPORT-bf13dd61.md)), Round 3 (`981b67d2`, [`REPORT-981b67d2.md`](./REPORT-981b67d2.md)), Round 2 (`f033658a`, [`REPORT-f033658a.md`](./REPORT-f033658a.md)), Round 1 (`6c747e67`, [`REPORT.md`](./REPORT.md)), and `2026-11-02` manual baseline.  
**Infrastructure & Policy:** Habanero Firecracker `1.16.2` 1 vCPU / 1 GiB RAM / **1 GB local ext4 scratch disk** microVMs (`svc-cell-27`, `TMPDIR=/var/tmp` on local ext4 for `DiskRetained` Tier 3; `compute-1g.env` + `dedicated-cell.env` / `shared-cell.env` from `c6ed89c4e`, `TELEMETRY_CACHE_BYTES=16 MiB`, `INDEX_CACHE_BYTES=8 MiB`, `CHUNK_CACHE_BYTES=32 MiB`, `SHARED_CACHE_BYTES=32 MiB`, `HANDLE_MAX_RESIDENT=16,384`, `ADMIT_RSS_SHED_MB=500`, `ROLLUP=1` on instance `0` / `0` on `1..N`, `BILLING_MODE=required`), fresh empty `s3lite` (`bench-s3-15`, including the 32-hex ETag fix, `25 ms` injected store latency) bucket per series, driven over real WAN from London (`~45 ms` RTT) and Kansas City (`~143 ms` RTT) edges via `bench.r149` (SDK-aligned refusal schedule).

---

## 1. Executive Summary

Round 6 validated **Queues 10x (Waves Q0–Q3)**, **R5 Real-Infra Scale Fixes (Parts 1–2)**, the **L8 livelock drain guard (`#246` Amendment A1)**, and **`Slot80` + `DiskRetained` Tier 3 (`256 MiB` unlinked local-disk file)** across the full **25-step WAN entity-count autoscaling ramp** (`24 / 25` PASS, `0` OOMs) plus **4 targeted live verification suites** (`run_meter_v12`, `historic_reads`, `single_stream_scale`, and `queues_10x_live`).

### Verification Verdict on Every Round 5 & Wave Q0–Q3 Deliverable

| Deliverable | Round 6 Live Result | Status |
| :--- | :--- | :---: |
| **R5-3 `PlanCache` (`#317` chunk cache bypasses)** | Warm keyed reads (`needle-1..3`) **`9 → 0`** GETs (was `9 → 9`); warm `12.4 MiB` `1 MiB` multi-anchor walk **`12 → 0`** GETs (was `14 → 13`, `1,130 → 748 ms`); `64 KiB` walks **`0`** GETs | **VERIFIED 100%** |
| **R5-4 `ShardFilterPolicy` on seed L0 SSTs** | **`0`** `unknown filter policy '_bf'` warnings across `single_stream_scale`, `queues_10x_live`, `stream one 1M`, and `queue one 1M` (down from `4` in R5) | **VERIFIED 100%** |
| **R5-1 + L8 (`#246` A1) `hold=intent_live` stall** | Root split `root → ["0", "1"]` on `queue one 1M` completed in **`20.5 s`** (`w+132.9s → w+153.4s`) and child split `"1" → ["10", "11"]` in **`~36 s`** (`0` livelock, `1–3` `intent_live` beats vs `94` beats / `> 471 s` infinite stall in R5) | **FIXED** *(exposed new P0 post-split cutover issue §4.1)* |
| **Wave Q1–Q3 Native Queues (idle, wakes, coexist, billing)** | `66` parked consumers = **`+0` WAL PUTs / `+0` SST GETs**; scheduled wake lag **`p50 = 64.3 ms`, `p99 = 90.2 ms`** over `43 ms` WAN RTT; 1-shard `list-failed` (`4,000/4,000`, `fc_*` cursors) & `:cancel 1,000×8` (`8,000/8,000`, `1,001` rejected `400`) = **`0` stream errors**; native queue state-row billing exact (`queueOperations = 60` on meter check; `+452,554` on `queue one 1M`) | **VERIFIED 100%** |
| **R5 Part 1 `Slot80` + `DiskRetained` Tier 3 (`256 MiB`)** | Opened cleanly on `/var/tmp` (`0` `no local disk` warnings, `86 B/slot` confirmed); cut `stream one 1M` **`$306.42 → $250.70/mo`** (`-18.2%`, `-$55.72/mo`, `C/R: 6.65× → 5.44×`) and peak RSS **`390.9 → 368.3 MiB`** (`28.6%` unbilled `304`s) — **but** `idle.rs` `release(why="memory pressure")` calls `trim_retained(0)`, silently dropping `~755k` RAM `Slot80` ETags with zero spill to `DiskRetained` (§4.2) | **PARTIAL** *(P1 fix unlocks another `~$129/mo`)* |
| **Queue `10k` / `100k` Efficiency** | `queue one 100k`: **`$132.74 → $129.20/mo`**, RSS **`238.7 → 216.2 MiB`**, `C/R: 2.05× → 1.99×`; `queue each 100k`: **`$133.37 → $126.92/mo`**, RSS **`272.1 → 249.1 MiB`**, `C/R: 2.06× → 1.96×` | **IMPROVED** |
| **`CHUNK_CACHE_BYTES` (`32 → 64 MiB`) Re-Evaluation** | All 24 passing steps have **`130–250 MiB`** headroom (`stream one 1M` peak `368.3 MiB`; `queue one 1M` steady-state on 3 shards `194–289 MiB`), **but** `queue one 1M` spiked to **`537.8 MiB`** during the 60 s `Birth::born` 2-shard pin (§4.1) | **HOLD AT 32 MiB** *(safe to bump once §4.1 lands)* |

---

## 2. Multi-Round Scorecard (`6c747e67` → `981b67d2` → `bf13dd61` → `65b2930f` → `c6ed89c4e`)

Cost basis: **Full Tigris** = `$30/mo` per instance, `$2.50/M` Class A, `$0.25/M` Class B, `$0.015/GB-mo` storage (`r149.py` standard). **Half-S3** = `$30/mo` per instance + half-price Tigris S3 (`$1.25/M` A, `$0.125/M` B, `$0.0075/GB-mo`).

| Workload | Round 1 (`6c747e67`) | Round 3 (`981b67d2`) | Round 5 (`65b2930f`, v10) | **Round 6 (`c6ed89c4e`, v12)** | R6 vs R5 Delta |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`stream one 100k`** | `1–2` inst, `6` sh, `$294.17` (`FAIL`) | `2` inst, `2` sh, `292M` RSS, `$232.69` | `1` inst, `1` sh, `214.2/236.7M` RSS, `436 ms`, `$112.28` (`$71.14` half) — PASS | **`1` inst, `1` sh, `216.4/231.5M` RSS, `434.9 ms`, `$111.85` (`$70.93` half) — PASS** | `-$0.43/mo`, `-5.2 MiB` step peak |
| **`stream one 1M`** | `34–36` inst, `36` sh, `$3,927.21` (`FAIL`) | `10–11` inst, `16` sh, `495.5M` RSS, `489 ms`, `$2,027.06` (`44.0×` C/R) | `1` inst (`0.334c`), `1` sh, `347.3/390.9M` RSS, `453.4 ms`, `$306.42` (`$168.22` half, `6.65×` C/R) — PASS | **`1` inst (`0.170c`), `1` sh, `342.2/368.3M` RSS, `446.5 ms`, `$250.70` (`$140.36` half, `5.44×` C/R) — PASS** | **`-$55.72/mo` (`-18.2%`)**, **`-49%` CPU**, `-22.6 MiB` step peak *(§4.2 unlocks `~$129/mo` more)* |
| **`stream each 100k`** | `1` inst, `3` sh, `$73.15` (`FAIL`) | `2` inst, `2` sh, `346.3M` RSS, `453 ms`, `$230.76` | `1` inst, `1` sh, `332.2/336.1M` RSS, `455.9 ms`, `$112.82` (`$71.41` half) — PASS | **`1` inst, `1` sh, `310.7/312.7M` RSS, `435.2 ms`, `$112.25` (`$71.13` half) — PASS** | `-$0.57/mo`, **`-23.4 MiB` peak RSS**, `-21 ms` p99 |
| **`queue one 100k`** | `1–2` inst, `6` sh, `$493.29` (`FAIL`) | `2` inst, `2` sh, `325.1M` RSS, `888 ms`, `$264.05` | `1` inst, `1` sh, `238.7/291.3M` RSS, `1,065 ms`, `$132.74` (`$81.37` half, `2.05×` C/R) — PASS | **`1` inst, `1` sh, `216.2/281.6M` RSS, `1,062 ms`, `$129.20` (`$79.60` half, `1.99×` C/R) — PASS** | **`-$3.54/mo`**, **`-22.5 MiB` win RSS**, `C/R < 2×` |
| **`queue one 1M`** | `7–9` inst, `39` sh, `$4,706.22` (`FAIL`) | `4–6` inst, `16` sh, `$2,097.22` (`FAIL`; R4 `bf13dd61` `$2,086.47` PASS) | `1→2` inst, `1` sh (stuck `hold=intent_live`), `471.5/490.1M` RSS, `1,345 ms`, `$522.69` (`$287.89` half, `0.807×` C/R) — FAIL (`held=0.797`) | **`1→3` inst, `1→3` sh (split completed in `20.5 s`!), `537.8M` spike (`194–289M` settled), `44.1 s` p99, `$638.32` (`$352.50` half, `0.985×` C/R) — FAIL (`held=0.911`, `7,273` sheds, `4,086` `forward_failed`)** | **Split stall FIXED** (`1→3` sh); exposed P0 `Birth::born` 60 s double-shard pin + cold sibling bounce (§4.1) |
| **`queue each 100k`** | `1` inst, `6` sh, `$560.24` (`FAIL`) | `2` inst, `2` sh, `407.0M` RSS, `911 ms`, `$271.69` | `1` inst, `1` sh, `272.1/328.4M` RSS, `1,055 ms`, `$133.37` (`$81.69` half, `2.06×` C/R) — PASS | **`1` inst, `1` sh, `249.1/333.3M` RSS, `1,032 ms`, `$126.92` (`$78.46` half, `1.96×` C/R) — PASS** | **`-$6.45/mo`**, **`-23.0 MiB` win RSS**, `C/R < 2×` |

---

## 3. Full 25-Step WAN Entity-Count Autoscaling Ramp Details

### 3.1 Paired `N=1` Billing-Off vs Billing-On (`#315` Overhead)

| Step (`stream one`) | `BILLING_MODE=off` (`$/mo`, A/B `/s`, Win RSS) | `BILLING_MODE=required` (`$/mo`, A/B `/s`, Win RSS) | Round 6 Billing Delta | Round 5 Delta |
| :--- | :--- | :--- | ---: | ---: |
| `100` | `$36.70` (`0.67 / 3.64`, `29.0M`) | `$37.96` (`0.85 / 3.75`, `32.4M`) | **`+$1.26/mo`** | `+$1.22/mo` |
| `1,000` | `$37.94` (`0.95 / 2.75`, `36.3M`) | `$42.08` (`1.41 / 4.54`, `41.0M`) | **`+$4.14/mo`** | `+$4.16/mo` |
| `10,000` | `$55.85` (`3.68 / 3.12`, `62.2M`) | `$60.02` (`4.13 / 5.01`, `76.4M`) | **`+$4.17/mo`** | `+$4.13/mo` |
| `1,000,000` | — | `$250.70` (`telemetry`: `0.285 A/s`, `0.932 B/s`) | **`$2.45/mo` (`1.0%` of bill)** | `$2.45/mo` |
| `queue one 1,000,000` | — | `$638.32` (`telemetry`: `0.475 A/s`, `2.120 B/s`) | **`$4.45/mo` (`0.7%` of bill)** | *(unbilled in R5)* |

### 3.2 Complete 22-Step Billing-On Matrix (`stream/queue` × `one/each`)

`qOpsΔ` is the metered `queueOperations` delta reported by `GET /v1/containers/{first_container}/usage` over the measurement window (Wave Q2 state-row project billing; for `queue each`, only container `0` is probed).

| Series | Count | Pass | Live / Shards | RSS Win / Step Max | `res_max` | CPU (`cores`) | `p50` / `p99` (`ms`) | Class A / B (`/s`) | Full `$/mo` | Half-S3 `$/mo` | `C/R` | Drain / Apply | `qOpsΔ` |
| :--- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: |
| `stream one` | `10` | PASS | `1 / 1` | `29.4 / 29.4M` | `5` | `0.010` | `183 / 326.1` | `0.74 / 3.29` | `$36.91` | `$33.45` | `80,100×` | `1s / 169s` | `0` |
| `stream one` | `100` | PASS | `1 / 1` | `32.4 / 32.9M` | `20` | `0.010` | `327 / 330.0` | `0.85 / 3.75` | `$37.96` | `$33.98` | `8,240×` | `3s / 25s` | `0` |
| `stream one` | `1,000` | PASS | `1 / 1` | `41.0 / 62.9M` | `183` | `0.011` | `328 / 372.7` | `1.41 / 4.54` | `$42.08` | `$36.04` | `913×` | `3s / 2s` | `0` |
| `stream one` | `10,000` | PASS | `1 / 1` | `76.4 / 76.4M` | `1,720` | `0.017` | `324 / 353.5` | `4.13 / 5.01` | `$60.02` | `$45.02` | `130×` | `6s / 6s` | `0` |
| `stream one` | `100,000` | PASS | `1 / 1` | `216.4 / 231.5M` | `16,386` | `0.041` | `330 / 434.9` | `11.98 / 6.53` | `$111.85` | `$70.93` | `24.30×` | `0s / 8s` | `0` |
| **`stream one`** | **`1,000,000`** | **PASS** | **`1 / 1`** | **`342.2 / 368.3M`** | **`16,385`** | **`0.170`** | **`326 / 446.5`** | **`12.71 / 213.49`** | **`$250.70`** | **`$140.36`** | **`5.44×`** | **`3s / 2s`** | **`0`** |
| `queue one` | `10` | PASS | `1 / 1` | `29.7 / 29.7M` | `5` | `0.010` | `317 / 522.2` | `0.74 / 3.29` | `$36.93` | `$33.47` | `5,700×` | `2s / 169s` | `6` |
| `queue one` | `100` | PASS | `1 / 1` | `32.8 / 32.9M` | `20` | `0.010` | `520 / 548.4` | `0.89 / 3.75` | `$38.18` | `$34.09` | `589×` | `1s / 24s` | `24` |
| `queue one` | `1,000` | PASS | `1 / 1` | `45.0 / 60.6M` | `182` | `0.012` | `518 / 599.0` | `1.93 / 4.82` | `$45.61` | `$37.80` | `70.40×` | `3s / 9s` | `252` |
| `queue one` | `10,000` | PASS | `1 / 1` | `94.8 / 94.8M` | `1,702` | `0.024` | `525 / 614.4` | `9.79 / 7.69` | `$98.44` | `$64.22` | `15.20×` | `6s / 5s` | `5,069` |
| `queue one` | `100,000` | PASS | `1 / 1` | `216.2 / 281.6M` | `16,384` | `0.052` | `754 / 1061.9` | `12.00 / 33.10` | `$129.20` | `$79.60` | `1.99×` | `6s / 5s` | `50,668` |
| **`queue one`** | **`1,000,000`** | **FAIL** | **`1→3 / 1→3`** | **`537.8 / 537.8M`** | **`72,628`** | **`0.321`** | **`1206 / 44138.5`** | **`17.43 / 707.89`** | **`$638.32`** | **`$352.50`** | **`0.985×`** | **`5s / 9s`** | **`452,554`** |
| `stream each` | `10` | PASS | `1 / 1` | `29.4 / 29.4M` | `5` | `0.010` | `152 / 327.2` | `0.73 / 3.29` | `$36.88` | `$33.44` | `80,000×` | `2s / 170s` | `0` |
| `stream each` | `100` | PASS | `1 / 1` | `33.2 / 34.6M` | `20` | `0.010` | `178 / 328.2` | `0.84 / 3.80` | `$37.89` | `$33.94` | `8,220×` | `3s / 26s` | `0` |
| `stream each` | `1,000` | PASS | `1 / 1` | `43.0 / 62.0M` | `182` | `0.011` | `326 / 361.7` | `1.40 / 4.60` | `$42.03` | `$36.02` | `912×` | `2s / 0s` | `0` |
| `stream each` | `10,000` | PASS | `1 / 1` | `98.1 / 111.0M` | `1,720` | `0.017` | `326 / 357.6` | `4.11 / 5.06` | `$59.89` | `$44.95` | `130×` | `7s / 6s` | `0` |
| `stream each` | `100,000` | PASS | `1 / 1` | `310.7 / 312.7M` | `16,386` | `0.041` | `328 / 435.2` | `11.97 / 7.26` | `$112.25` | `$71.13` | `24.40×` | `6s / 4s` | `0` |
| `queue each` | `10` | PASS | `1 / 1` | `29.6 / 29.6M` | `5` | `0.010` | `284 / 523.0` | `0.75 / 3.35` | `$37.01` | `$33.51` | `5,710×` | `7s / 167s` | `6` |
| `queue each` | `100` | PASS | `1 / 1` | `32.6 / 33.0M` | `20` | `0.010` | `518 / 545.8` | `0.88 / 3.77` | `$38.16` | `$34.08` | `589×` | `7s / 22s` | `6` |
| `queue each` | `1,000` | PASS | `1 / 1` | `45.8 / 64.8M` | `182` | `0.012` | `524 / 593.4` | `1.91 / 4.89` | `$45.55` | `$37.77` | `70.30×` | `5s / 4s` | `6` |
| `queue each` | `10,000` | PASS | `1 / 1` | `103.8 / 109.7M` | `1,700` | `0.023` | `522 / 636.9` | `9.85 / 7.36` | `$98.57` | `$64.29` | `15.20×` | `2s / 1s` | `12` |
| `queue each` | `100,000` | PASS | `1 / 1` | `249.1 / 333.3M` | `16,384` | `0.052` | `746 / 1031.7` | `11.84 / 31.18` | `$126.92` | `$78.46` | `1.96×` | `0s / 6s` | `12` |

---

## 4. Prioritized Findings & Concrete Recommendations

### 4.1 [P0] `queue one 1M` Post-Split `Birth::born` 60 s Double-Shard Pin + Cold-Ring Sibling Bounce (`537.8 MiB` RSS spike, `7,273` sheds, `4,086` `forward_failed`, `44.1 s` p99)

**What `c6ed89c4e` fixed:** R5-1 + L8 **completely resolved** Round 5's `hold=intent_live` infinite split stall (`> 471 s`). In Round 6, `streams-1` initiated `split prefix=root kind=normal` at `w+132.9 s` and completed `"" → ["0", "1"]` in **`20.5 s`** (`w+153.4 s`); later, `streams-2` completed `"1" → ["10", "11"]` in **`~36 s`** (`w+355 s → w+391 s`), with **`0` livelock**, **`0` OOMs**, and **`0` `unknown filter policy '_bf'` warnings**. Once the 3-shard rebalance settled (`w+511 s → w+600 s`), all 3 instances ran calmly at **`194–289 MiB` RSS** (`13.9–27.8%` CPU) with `1` shard each (`["0", "10", "11"]`).

**What broke during the split cutover (beat-by-beat forensic trace from `fleet.jsonl`):**

1. **`w+57.7 s → w+153.4 s` (Scale-out & fast split):** `streams-1` hit `instance_full` (`1/7`), scaled `desired: 1 → 2` (`streams-2` joined in `5 s`), waited `65 s` for `fleet_settling`, and split `root → ["0", "1"]` cleanly in `20.5 s`.
2. **`w+153.4 s → w+214.8 s` (`61 s` double-shard pin on actor):** `Birth::born` (`src/topology/split/birth.rs:47–64`, edge change `#265`) pinned **both** child shards `["0", "1"]` onto `streams-1` for `rebalance_move_cooldown_secs = 60 s`, leaving brand-new `streams-2` completely idle (`sh=[]`, `0.3%` CPU, `23 MiB` RSS). Holding **two open 500k-queue shards simultaneously on one 1 GiB VM** spiked `streams-1` from `361 MiB` → **`537.8 MiB` RSS** at `w+183.5 s` (`> 500 MiB` shed line), causing **`7,273` `admit_shed`** (`1,831` `send 429`), `2,322` `claim 503 queue_unavailable`, `2,014` `send 503 queue_unavailable`, `1,738` `settle 503 queue_unavailable`, and `1,626` `claim 503 queue_timeout`.
3. **`w+214.8 s → w+280.7 s` (Simultaneous cold-ring sibling bounce):** The exact second the 60 s `Birth::born` overrides for `"0"` and `"1"` expired, **both siblings hashed on the ring to `streams-2`** (`birth.rs:3` notes the ring keeps siblings together). `streams-1` dropped **both** shards (`sh=[]`), `streams-2` cold-opened **both** `["0", "1"]` simultaneously, and 60 s later (`w+280.7 s`) `"0"` had to be rebalanced back to `streams-1`. After the second split (`"1" → ["10", "11"]` at `w+391 s`), the exact same pattern repeated (`streams-1` dropped `"0"` to `streams-3` and sat at `sh=[]` for `60 s` while `streams-2` held `["10", "11"]`).
4. **Error signature:** During those uncoordinated double-shard drops & cold bounces, clients recorded **`4,086` `503 forward_failed`** (`3,841` `send`, `133` `claim`, `112` `settle` — **54% of all `7,581` touch errors**), `held = 0.9107`, and `p99 = 44,138.5 ms`.

**Recommendations:**
- **Birth one child on an idle/least-loaded peer instead of pinning both on the actor:** In `Birth::born`, pin child `"0"` to the actor (`self.me`) and place child `"1"` directly onto the least-loaded active peer (e.g., the newly-scaled `streams-2`), or assign sibling overrides to distinct members so a 1-shard → 2-shard split immediately halves per-instance shard memory (`~250 MiB` each instead of `538 MiB` + `23 MiB`) and never bounces both siblings cold onto the same peer when the override expires.
- **Make `forward_failed` on mid-handoff ownership moves return a clean retryable `409 not_stream_owner` (or locally refresh ownership & retry once)** instead of bubbling `503 forward_failed` (`3,841` on `send`) when the peer just closed the shard.
- **Keep `resident_streams` handle cap enforced on native queues during split/handoff:** `queue one 1M` reported `resident_streams_max = 72,628` across the 3 instances (`13,930` / `27,265` / `31,433` at end of window vs `HANDLE_MAX_RESIDENT = 16,384` on streams). Verify whether queue handles bypass or exceed `HANDLE_MAX_RESIDENT` during high-churn shard openings.

---

### 4.2 [P1] `idle.rs` `release(why="memory pressure")` Drops `~755k` `Slot80` ETags Without Spilling to `DiskRetained` (`$129/mo` Left on the Table at `stream one 1M`, `$149/mo` at `queue one 1M`)

**Live evidence:**
- `DiskRetained` Tier 3 opened cleanly on our 1 GB `/var/tmp` ext4 local disk (`0` `no local disk` warnings), and `Slot80` (`86 B/slot`) was confirmed live (`retained_freed=258` for `descriptor_slots=3`).
- On `stream one 1M`, **`79.5/s` (`28.6%`)** of the `278.3/s` `registry/meta/get` traffic converted into **unbilled `304 Not Modified`** hits (cutting the bill from `$306.42 → $250.70/mo`, `-$55.72/mo`).
- **Why `198.8/s` (`71.4%`, `$128.81/mo` full Tigris) remained billed `200 OK` misses:** During bulk creation (`900,000` streams) and post-create compaction, `cell-0`'s console log recorded:
  - `18:57:08Z`: `warm-trimmed expired descriptors ... retained_freed=20704500` (`~240k` entries freed, but `TRIM_SPILL_MAX = 16,384` in `src/registry/cache/retained.rs:58` silently dropped `~224k` entries without writing them to `DiskRetained`);
  - `19:02:52Z`: `released the block caches ... retained_freed=65011700 why="memory pressure"` (`~755k` entries — the entire `62 MiB` RAM arena!);
  - `19:09:04Z` (39 s before the measurement window!): `released the block caches ... retained_freed=8902634 why="memory pressure"` (`~103k` entries).
- `src/bootstrap/idle.rs:377` calls `registry.trim_retained(0)`, and `src/registry/cache/retained.rs:733–739` explicitly **writes nothing to disk** when `target_bytes == 0` (`self.arena = Arena::new(self.budget)`).
- The exact same wipe fired on `queue one 1M` (`21:09:45Z`: `retained_freed=32662800 why="memory pressure"`), leaving `230.0/s` (`86.3%`, `$149.04/mo`) of `queue one 1M`'s `266.5/s` `registry/meta/get` as billed `200 OK` misses.

**Recommendation:**
- When `DiskRetained` is open, **never discard `Slot80` entries on `warm_trim()` or `release(why="memory pressure")`**. Either:
  1. **Off-lock swap-and-spill on `trim_retained(0)` / `warm_trim()`:** Swap `self.arena` out into a fresh empty `Arena` under the mutex (freeing `62 MiB` of RAM immediately on pressure) and flush the swapped-out `Arena`'s slots into `DiskRetained` on a background `spawn_blocking` task (`62 MiB` of striped `pwrite`s takes `< 1 s` on local disk), or
  2. **Write-through / incremental background mirror** to `DiskRetained` as entries enter `Slot80` (zero RAM cost, zero loss on any memory-pressure drop).
- **Expected savings:** Collapses billed `registry/meta/get` from `198.8/s` (`$128.81/mo`) → `~0/s` on `stream one 1M` (**`$250.70 → ~$122/mo` full Tigris / `~$76/mo` half-S3, `C/R: 5.44× → ~2.6×` full / `~1.6×` half-S3**) and recovers **`~$149/mo`** on `queue one 1M`.

---

### 4.3 [P1] `queue one 1M` `shard/sst/get = 466.3/s` (`$302.15/mo` Full / `$151.08/mo` Half-S3 — `#1` Cost Driver)

- On `queue one 1M`, `shard/sst/get` was **`466.3/s`** (`1.68` SST GETs per touch at `277.8` touches/s = **`47.3%` of the entire `$638.32/mo` bill**), up from `376.2/s` in Round 5 (partly inflated by `release(why="memory pressure")` flushing the `32 MiB` `shared_cache` twice during the §4.1 spike, plus cold opens across 3 instances).
- Even at `queue one 100k` (steady 1 instance, `0` pressure releases), `shard/sst/get` is `27.6/s` (`~1.0` SST GET per touch at `27.8` touches/s), whereas `stream one 100k` is only `1.04/s` (`26×` lower!) and `stream one 1M` is only `9.96/s` (`47×` lower!).
- **Recommendation:** Once §4.1 + §4.2 land, re-measure `shard/sst/get` on steady-state 2–3 shard `queue one 1M` without memory-pressure cache flushes, and evaluate (a) raising `SHARED_CACHE_BYTES` (`32 → 64 MiB`) on 1 GiB cells once RSS peak stays `< 370 MiB`, and (b) reducing per-touch point-read / bloom-filter misses across L1+ SSTs for sparse 1M-queue state rows.

---

### 4.4 `CHUNK_CACHE_BYTES` (`32 → 64 MiB`) Re-Evaluation

- Every passing workload (`24/25` steps) showed `130–250 MiB` of RSS headroom below `ADMIT_RSS_SHED_MB = 500`:
  - `stream one 1M`: `342.2 MiB` window / `368.3 MiB` step peak (`-22.6 MiB` vs R5)
  - `stream each 100k`: `310.7 MiB` window / `312.7 MiB` step peak (`-23.4 MiB` vs R5)
  - `queue each 100k`: `249.1 MiB` window / `333.3 MiB` step peak (`-23.0 MiB` window vs R5)
  - `queue one 1M` settled on 3 shards: `194–289 MiB` per instance.
- **Verdict:** **Keep `CHUNK_CACHE_BYTES = 32 MiB` until §4.1 (`Birth::born` 2-shard spike to `537.8 MiB`) is fixed.** After §4.1 lands, `64 MiB` fits comfortably inside the 1 GiB budget (and if choosing where to spend `+32 MiB` of RAM on 1 GiB cells, note `SHARED_CACHE_BYTES` `32 → 64 MiB` directly attacks `queue one 1M`'s `$302/mo` `shard/sst/get` bill!).

---

## 5. Targeted Wave Q0–Q3 & R5 Live Test Results

### 5.1 Pre-Ramp `v12` Meter Check (`run_meter_v12.py`, 2-Instance Cell)

- **`git_commit`:** `c6ed89c4e096fdb7dae6fef695420abbbad9bc17`.
- **Streams container billing:** `20` appends (`392 B` each) + `1` full read → `GET /v1/containers/{id}/usage` on instance `0` returned **`200`** with exact `ingestPayloadBytes = 7,840`, `readPayloadBytes = 7,840`, `appendRequests = 20`, `readOperations = 1`; `GET /v1/streams/{name}/usage` returned **`404 unknown_route`** (`#315`); instance `1` returned **`503 usage_unavailable`**.
- **Wave Q2 native queue state-row project billing:** `20` send + `20` claim + `20` ack on the queues container → `GET /v1/containers/{queue_id}/usage` on instance `0` returned **`200`** with exact **`queueOperations = 60`**.
- **Quiet `60 s` zero-write-back check:** `telemetry` Class A = **`0.000/s`** (`0` ledger/rollup writes while idle); `registry` Class A/B = `0.000/s`.
- **`Slot80` + `DiskRetained` console check:** `descriptor_slots=3 retained_freed=258` (`86 B/slot`), **`0` `no local disk` warnings**.

### 5.2 Historic Reads & R5-3 `PlanCache` Verification (`historic_reads`)

Same `~25.6 MB` multi-key stream (`ppg-wal`) + `~12.4 MiB` incompressible unkeyed stream (`unkeyed-big`) + cold-boot restart on the same `s3lite` bucket:

| Read Pattern | Round 5 (`65b2930f`) `shard/meta/get` | **Round 6 (`c6ed89c4e`) `shard/meta/get`** | Round 6 Latency / Correctness |
| :--- | :---: | :---: | :--- |
| `absent` (`20` absent routing keys) | `0` | **`0`** | `20/20` empty, `p50 = 48.8 ms`, `p95 = 49.3 ms` |
| `needles_cold` (`3` routing keys × `3` chunks) | `9` | **`9`** | `3/3` exact `[1, 2, 3]` |
| **`needles_warm` (`SinglePage` `PlanCache`)** | `9` *(100% miss)* | **`0` *(100% HIT!)*** | `3/3` exact `[1, 2, 3]`, zero S3 GETs |
| `small_unkeyed` (`#316` inline folded, `10` reads) | `1` | **`1`** | `10/10` exact `[0, 1, 2, 3]`, `p50 = 48.8 ms` |
| `full_walk_cold` (`12.4 MiB`, `1 MiB` pages) | `14` | **`12`** | `8,320` records, `12` pages, `1,129.8 ms` |
| **`full_walk_warm` (`12.4 MiB`, `1 MiB` pages)** | `13` *(93% miss)* | **`0` *(100% HIT!)*** | `8,320` records, **`748.2 ms` (`-34%`)**, `rss: 27.8 → 50.9 MiB` |
| `full_walk_64k_1` & `full_walk_64k_2` (`213` pages) | `36 → 0` | **`0 → 0`** | `8,320` records, `0` S3 GETs on both passes (`rss = 45.1 MiB`) |

### 5.3 Single-Stream Horizontal Scaling & R5-4 Filter-Policy Audit (`single_stream_scale`)

- Drove **`2,270,900` records** across `32` routing keys into one stream (`hot-stream-0`) over `180 s` (`0` errors, `0` replays, `p50 = 116.5 ms`, `p99 = 214.8 ms`).
- Autonomously executed **`4` segment splits**, scaled **`1 → 2` shards** and **`1 → 2` instances** (`cell-0` peak `57.8 MiB` RSS, `cell-1` `23.1 MiB`), verified **`2,270,900 / 2,270,900` records in exact monotonic per-key order** (`order_ok = True`), passed cross-instance `#314` durable consumer cursor CRUD (`201 → 200 → 200 matched → 204 → 404`; retired `:pull`/`:settle` `405`, `live:wait` group `400`), and autonomously converged **`3` idle segment merges**.
- **R5-4 audit:** **`0` `unknown filter policy '_bf'` warnings** on both `cell-0` and `cell-1` (down from `4` in Round 5) and `0` `no local disk` warnings.

### 5.4 Wave Q1–Q3 Queues 10x Live Suite (`queues_10x_live`)

Run on a single 1-shard, 1 GiB RAM / 1 GB disk cell serving a streams container and a queues container side-by-side over real London WAN (`~43 ms` RTT):

| Check | Live Measurement | Verdict |
| :--- | :--- | :---: |
| **Idle parked consumers** (`66` consumers × `6` queues, `waitMs = 15 s`, `45 s`, `198` idle claim cycles) | Empty `45 s`: `shard/wal/put = 1`, `shard/sst/get = 0`, `A = 27`, `B = 228`<br>Parked `45 s`: `shard/wal/put = 1` (**`+0`**), `shard/sst/get = 0` (**`+0`**), `A = 29`, `B = 231` | **PASS** |
| **Scheduled wake lag** (`L1a` + exact `next_due_at`, `48` delayed msgs `1–4 s`) | **`p50 = 64.3 ms`, `p95 = 87.7 ms`, `p99 = 90.2 ms`, `max = 90.2 ms`** (`0` errors, `48/48` delivered; `~20 ms` server-side past `availableAt` after `43 ms` WAN RTT) | **PASS** |
| **Immediate wake lag** (`24` immediate msgs) | `p50 = 229.9 ms`, `p99 = 268.5 ms`, `24/24` delivered, `0` errors | **PASS** |
| **1-shard coexist: quiet streams baseline** (`25/s` appends, `20 s`) | `497` appends, `p50 = 124.2 ms`, `p99 = 185.1 ms`, **`0` errors** | **PASS** |
| **1-shard coexist: `list-failed`** (`4,000` failed msgs, `limit = 1000`, `QueueSnapshot` + `fc_` cursors) | `4,000 / 4,000` listed (`4` pages, `p50 = 94.5 ms`, `max = 98.1 ms`, all `fc_*` cursors); concurrent streams **`p50 = 127.6 ms`, `p99 = 168.2 ms`, `0` errors** | **PASS** |
| **`#319` `:cancel` `1,000`-ID cap** (`1,001` IDs) | Rejected in `50.2 ms` with **HTTP `400 invalid_request`** (`"at most 1000 message ids per request"`) | **PASS** |
| **1-shard coexist: `:cancel 1,000 × 8`** (`4` workers, `8,000` scheduled msgs cancelled) | `8,000 / 8,000` cancelled (`p50 = 252.1 ms`, `max = 276.3 ms`, `0` cancel errors); concurrent streams **`p50 = 186.0 ms`, `p99 = 266.1 ms`, `0` errors, `0` timeouts** | **PASS** |
| **Console audit** | `0` `unknown filter policy` warnings, `0` `no local disk` warnings | **PASS** |
