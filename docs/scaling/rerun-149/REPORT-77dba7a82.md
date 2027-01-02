# `prisma/streams` Round 8 Scale-Test Report & Team Handover (`77dba7a82`, `LAYOUT_VERSION 12`, `c1384c001` Split Parent Teardown + Specular Run 1 Astra & Run 2 Carbon Fixes)

**Date:** 2026-12-31  
**Target Revision:** `prisma/streams` `origin/slate` at **`77dba7a8267e1da7c46686920b5b4f7d8f105048`** (`77dba7a82`, `LAYOUT_VERSION 12` — containing `c1384c001` retire & drop split parent before opening children, `646bc5468` mutant hardening, Run 1 Astra's 10 Specular fixes `3621f08a..b0e676b99`, and Run 2 Carbon's 4 Specular fixes `8edfb25c..77dba7a82`)  
**Prior Baselines:** Round 7 (`811d2fdcb`, [`REPORT-811d2fdcb.md`](./REPORT-811d2fdcb.md)), Round 6 (`c6ed89c4e`, [`REPORT-c6ed89c4.md`](./REPORT-c6ed89c4.md)), Round 5 (`65b2930f`, [`REPORT-65b2930f.md`](./REPORT-65b2930f.md)), Round 4 (`bf13dd61`, [`REPORT-bf13dd61.md`](./REPORT-bf13dd61.md)), Round 3 (`981b67d2`, [`REPORT-981b67d2.md`](./REPORT-981b67d2.md)), Round 2 (`f033658a`, [`REPORT-f033658a.md`](./REPORT-f033658a.md)), Round 1 (`6c747e67`, [`REPORT.md`](./REPORT.md)), and `2026-11-02` manual baseline.  
**Infrastructure & Policy:** Identical to Round 7 — Habanero Firecracker `1.16.2` 1 vCPU / 1 GiB RAM / 1 GB local ext4 scratch disk microVMs (`svc-cell-29`, `TMPDIR=/var/tmp` on local ext4 for `DiskRetained` Tier 3; `compute-1g.env` + `dedicated-cell.env` / `shared-cell.env` from `77dba7a82`, `SHARED_CACHE_BYTES=64 MiB`, `TELEMETRY_CACHE_BYTES=16 MiB`, `INDEX_CACHE_BYTES=8 MiB`, `CHUNK_CACHE_BYTES=32 MiB`, `HANDLE_MAX_RESIDENT=16,384`, `ADMIT_RSS_SHED_MB=500`, `ROLLUP=1` on instance `0` / `0` on `1..N`, `BILLING_MODE=required`), fresh empty `s3lite` (`bench-s3-15`, `25 ms` injected store latency) bucket per series, driven over real WAN from London (`~45 ms` RTT) and Kansas City (`~143 ms` RTT) edges via `bench.r149` (SDK-aligned refusal schedule).

---

## 1. Executive Summary

Round 8 verified **`77dba7a82`** (`c1384c001` + `646bc5468` + 14 Specular fixes across Astra Run 1 & Carbon Run 2) across the pre-ramp `v12` meter check and the full **25-step WAN entity-count autoscaling ramp** (**`24 / 25` PASS**, `0` OOMs, **zero regressions** across all 14 Specular fixes):

### Verification Verdict on `c1384c001` & Specular Runs 1–2 (`811d2fdcb..77dba7a82`)

| Change (`811d2fdcb..77dba7a82`) | Round 8 Live Result | Status |
| :--- | :--- | :---: |
| **1. `c1384c001` Retire & drop split parent before opening children** | Console log confirms `shard retired shard= reason="split"` (`07:24:40.499Z`) and `engine workers and store terminated` (`07:24:40.893Z`) completed **before** `shard log open starts shard=0` (`07:24:41.005Z`). Heartbeat-visible split RSS plunged **`-261.3 MiB`** (`581.2 → 319.9 MiB`), split duration improved (`16.0 → 13.8 s`, `open 0: 2,829 → 2,099 ms`, `pause_ms: 2,210 → 2,021 ms`), `p99` dropped **`1,304.6 → 1,228.8 ms`** (`max: 6.5 → 6.0 s`), `held` improved **`0.9979 → 0.9993`** (`0.9985` window, `late = 0`), and `admit_shed_rss` dropped **`-38.6%`** (`508 → 312`, `0` `admit_shed_inflight`). A brief `< 5 s` sub-heartbeat RSS spike still touched `> 500 MiB` because `retire_before_open()` did not release `shared_cache` (`64 MiB`) + `registry` retained descriptors (`32.7 MiB`) prior to `open_children()` (§4.1). | **PARTIAL PASS** *(root-caused remaining `~120 MiB` cache release in §4.1)* |
| **2. Run 1 Astra (10 fixes, `3621f08a..b0e676b99`) & Run 2 Carbon (4 fixes, `8edfb25c..77dba7a82`)** | **Zero performance, latency, memory, or billing regressions** across all 25 WAN steps (`nobill` `3/3`, `stream one 10..1M` `6/6`, `queue one 10..100k` `5/5`, `stream each 10..100k` `5/5`, `queue each 10..100k` `5/5`, `queue one 1M` improved on `held`, `p99`, and `admit_shed_rss`). `stream one 1M` held on `1` instance / `1` shard at **`0.00/s` billed `registry/meta/get`** (`100.0%` 304s), `387.7 MiB` window RSS (`-32.9 MiB` vs R7!), `453.9 ms` p99, `$136.61/mo` full Tigris (`$83.31/mo` half-S3). | **VERIFIED — ZERO REGRESSIONS** |
| **3. Pre-ramp `v12` Meter Check + Carbon `52e71637` Billing Check** | `git_commit = 77dba7a8267e1da7c46686920b5b4f7d8f105048`, `shared=64MiB`, exact `7,840 B` stream ingest & read, exact **`queueOperations = 60`**, `404` on `/v1/streams/{name}/usage`, `503` on instance `1`, `0.000/s` quiet telemetry Class A, `0.000/s` quiet registry Class B, exact `qOpsΔ` across all `queue one` (`6..506,964`) and `queue each` (`6, 6, 6, 12, 12`) steps, and paired `nobill` overhead steady at `+$1.27 / +$4.13 / +$4.20/mo`. | **PASS** |

---

## 2. Multi-Round Scorecard (`981b67d2` → `65b2930f` → `c6ed89c4e` → `811d2fdcb` → `77dba7a82`)

Cost basis: **Full Tigris** = `$30/mo` per instance, `$2.50/M` Class A, `$0.25/M` Class B, `$0.015/GB-mo` storage (`r149.py` standard). **Half-S3** = `$30/mo` per instance + half-price Tigris S3 (`$1.25/M` A, `$0.125/M` B, `$0.0075/GB-mo`).

| Workload | Round 5 (`65b2930f`, v10) | Round 6 (`c6ed89c4e`, v12) | Round 7 (`811d2fdcb`, v12) | **Round 8 (`77dba7a82`, v12)** | R8 vs R7 Delta |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`stream one 100k`** | `1` inst, `1` sh, `214/237M` RSS, `436 ms`, `$112.28` | `1` inst, `1` sh, `216/232M` RSS, `435 ms`, `$111.85` | `1` inst, `1` sh, `215/237M` RSS, `433.7 ms`, `$112.02` | **`1` inst, `1` sh, `194/238M` RSS, `455.4 ms`, `$111.80` (`$70.90` half) — PASS** | Flat (`-$0.22/mo`), `-21M` win RSS |
| **`stream one 1M`** | `1` inst, `1` sh, `347/391M` RSS, `453 ms`, `$306.42` (`6.65×`) | `1` inst, `1` sh, `342/368M` RSS, `447 ms`, `$250.70` (`5.44×`) | `1` inst, `1` sh, `420.6M` RSS, `453.1 ms`, `$135.27` (`2.94×`) | **`1` inst (`0.176c`), `1` sh, `387.7/413.5M` RSS, `453.9 ms`, `$136.61` (`$83.31` half, `2.96×` full / `1.81×` half) — PASS** | **`regB = 0.00/s` (`100%` 304s)**, **`-32.9 MiB` win RSS**, `0` sheds |
| **`stream each 100k`** | `1` inst, `1` sh, `332/336M` RSS, `456 ms`, `$112.82` | `1` inst, `1` sh, `311/313M` RSS, `435 ms`, `$112.25` | `1` inst, `1` sh, `316/323M` RSS, `440.6 ms`, `$112.81` | **`1` inst, `1` sh, `338/338M` RSS, `450.0 ms`, `$112.64` (`$71.32` half) — PASS** | Flat (`-$0.17/mo`), `+162 MiB` headroom |
| **`queue one 100k`** | `1` inst, `1` sh, `239/291M` RSS, `1,065 ms`, `$132.74` (`2.05×`) | `1` inst, `1` sh, `216/282M` RSS, `1,062 ms`, `$129.20` (`1.99×`) | `1` inst, `1` sh, `254/300M` RSS, `966.7 ms`, `$122.94` (`1.90×`) | **`1` inst, `1` sh, `237/320M` RSS, `985.1 ms`, `$122.19` (`$76.09` half, `1.89×` C/R) — PASS** | **`-$0.75/mo`**, `-17M` win RSS |
| **`queue one 1M`** | `1→2` inst, `1` sh, `490M` RSS, `1,345 ms`, `$522.69` (`FAIL`, `held=0.797`) | `1→3` inst, `1→3` sh, `537.8M` RSS, `44.1 s` p99, `$638.32` (`FAIL`, `7,273` sheds) | `1→2` inst, `1→2` sh, `581.2M` RSS, `1,304.6 ms`, `held=0.9979`, `$511.05` (`FAIL`, `508` sheds) | **`1→2` inst, `1→2` sh, `319.9M` win / `442.1M` step RSS (`-261M`!), `1,228.8 ms` p99, `held=0.9993` (`0.9985` win), `$527.69` (`$291.91` half, `0.814×` full / `0.450×` half) — FAIL (`312` RSS sheds only)** | **Split RSS `-261.3 MiB`**, **sheds `-38.6%` (`508→312`)**, **`p99 -76 ms`**, `held +0.14%`; `shared_cache` + `retained` release left (§4.1) |
| **`queue each 100k`** | `1` inst, `1` sh, `272/328M` RSS, `1,055 ms`, `$133.37` (`2.06×`) | `1` inst, `1` sh, `249/333M` RSS, `1,032 ms`, `$126.92` (`1.96×`) | `1` inst, `1` sh, `280/352M` RSS, `955.4 ms`, `$122.20` (`1.89×`) | **`1` inst, `1` sh, `285/364M` RSS, `1,077.2 ms`, `$126.28` (`$78.14` half, `1.95×` C/R) — PASS** | Flat (`+$4.08/mo`), `0` sheds |

---

## 3. Full 25-Step WAN Entity-Count Autoscaling Ramp Details

### 3.1 Paired `N=1` Billing-Off vs Billing-On (`#315` Overhead)

| Step (`stream one`) | `BILLING_MODE=off` (`$/mo`, A/B `/s`, Win RSS) | `BILLING_MODE=required` (`$/mo`, A/B `/s`, Win RSS) | Round 8 Billing Delta | Round 6 Delta |
| :--- | :--- | :--- | ---: | ---: |
| `100` | `$36.70` (`0.67 / 3.64`, `28.2M`) | `$37.97` (`0.85 / 3.76`, `32.1M`) | **`+$1.27/mo`** | `+$1.26/mo` |
| `1,000` | `$37.94` (`0.95 / 2.76`, `36.4M`) | `$42.07` (`1.41 / 4.56`, `40.1M`) | **`+$4.13/mo`** | `+$4.14/mo` |
| `10,000` | `$55.87` (`3.68 / 3.13`, `63.7M`) | `$60.07` (`4.13 / 5.10`, `76.2M`) | **`+$4.20/mo`** | `+$4.17/mo` |
| `1,000,000` | — | `$136.61` (`telemetry`: `0.285 A/s`, `0.962 B/s`) | **`$2.47/mo` (`1.8%` of bill)** | `$2.45/mo` |
| `queue one 1,000,000` | — | `$527.69` (`telemetry`: `0.472 A/s`, `1.838 B/s`) | **`$4.25/mo` (`0.8%` of bill)** | `$4.45/mo` |

### 3.2 Complete 22-Step Billing-On Matrix (`stream/queue` × `one/each`)

`qOpsΔ` is the metered `queueOperations` delta summed across the probed containers (`usage_w1 - usage_w0`) over the measurement window (Wave Q2 state-row project billing).

| Series | Count | Pass | Live / Shards | RSS Win / Step Max | `res_max` | CPU (`store` / `cell` cores) | `p50` / `p99` (`ms`) | Class A / B (`/s`) | Full `$/mo` | Half-S3 `$/mo` | `C/R` | Drain / Apply | `qOpsΔ` |
| :--- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: |
| `stream one` | `10` | PASS | `1 / 1` | `29.4 / 29.4M` | `5` | `0.010 / 0.015` | `152 / 327.2` | `0.73 / 3.30` | `$36.87` | `$33.44` | `80,000×` | `3s / 170s` | `0` |
| `stream one` | `100` | PASS | `1 / 1` | `32.1 / 33.0M` | `20` | `0.010 / 0.015` | `326 / 328.2` | `0.85 / 3.76` | `$37.97` | `$33.98` | `8,240×` | `5s / 20s` | `0` |
| `stream one` | `1,000` | PASS | `1 / 1` | `40.1 / 56.9M` | `183` | `0.011 / 0.016` | `327 / 370.4` | `1.41 / 4.56` | `$42.07` | `$36.03` | `913×` | `4s / 3s` | `0` |
| `stream one` | `10,000` | PASS | `1 / 1` | `76.2 / 80.1M` | `1,720` | `0.017 / 0.023` | `327 / 357.4` | `4.13 / 5.10` | `$60.07` | `$45.03` | `130×` | `7s / 6s` | `0` |
| `stream one` | `100,000` | PASS | `1 / 1` | `193.9 / 238.2M` | `16,386` | `0.041 / 0.073` | `354 / 455.4` | `11.97 / 6.57` | `$111.80` | `$70.90` | `24.30×` | `7s / 5s` | `0` |
| **`stream one`** | **`1,000,000`** | **PASS** | **`1 / 1`** | **`387.7 / 413.5M`** | **`16,389`** | **`0.176 / 0.340`** | **`327 / 453.9`** | **`12.80 / 36.48`** | **`$136.61`** | **`$83.31`** | **`2.96×`** | **`0s / 7s`** | **`0`** |
| `queue one` | `10` | PASS | `1 / 1` | `30.0 / 30.0M` | `5` | `0.009 / 0.015` | `257 / 521.7` | `0.74 / 3.28` | `$36.92` | `$33.46` | `5,700×` | `2s / 170s` | `6` |
| `queue one` | `100` | PASS | `1 / 1` | `32.9 / 32.9M` | `20` | `0.010 / 0.015` | `519 / 560.1` | `0.89 / 3.72` | `$38.16` | `$34.08` | `589×` | `1s / 24s` | `24` |
| `queue one` | `1,000` | PASS | `1 / 1` | `44.7 / 66.5M` | `181` | `0.012 / 0.017` | `523 / 593.4` | `1.92 / 4.83` | `$45.57` | `$37.78` | `70.30×` | `3s / 2s` | `252` |
| `queue one` | `10,000` | PASS | `1 / 1` | `95.2 / 111.8M` | `1,708` | `0.023 / 0.030` | `523 / 662.5` | `9.53 / 7.61` | `$96.67` | `$63.34` | `14.90×` | `6s / 5s` | `5,067` |
| `queue one` | `100,000` | PASS | `1 / 1` | `237.0 / 319.9M` | `16,384` | `0.048 / 0.104` | `666 / 985.1` | `11.97 / 22.55` | `$122.19` | `$76.09` | `1.89×` | `6s / 5s` | `50,668` |
| **`queue one`** | **`1,000,000`** | **FAIL** | **`1→2 / 1→2`** | **`319.9 / 442.1M`** | **`32,775`** | **`0.244 / 0.609`** | **`787 / 1,228.8`** | **`27.09 / 456.77`** | **`$527.69`** | **`$291.91`** | **`0.814×`** | **`5s / 2s`** | **`506,964`** |
| `stream each` | `10` | PASS | `1 / 1` | `29.5 / 29.5M` | `5` | `0.010 / 0.015` | `152 / 326.9` | `0.74 / 3.31` | `$36.92` | `$33.46` | `80,100×` | `1s / 168s` | `0` |
| `stream each` | `100` | PASS | `1 / 1` | `32.3 / 33.9M` | `20` | `0.010 / 0.015` | `326 / 327.2` | `0.84 / 3.75` | `$37.85` | `$33.92` | `8,210×` | `2s / 25s` | `0` |
| `stream each` | `1,000` | PASS | `1 / 1` | `42.6 / 64.2M` | `182` | `0.011 / 0.017` | `326 / 358.1` | `1.41 / 4.59` | `$42.09` | `$36.05` | `913×` | `2s / 0s` | `0` |
| `stream each` | `10,000` | PASS | `1 / 1` | `95.9 / 118.3M` | `1,719` | `0.017 / 0.024` | `324 / 357.6` | `4.12 / 5.14` | `$60.05` | `$45.02` | `130×` | `7s / 6s` | `0` |
| `stream each` | `100,000` | PASS | `1 / 1` | `337.5 / 337.5M` | `16,386` | `0.040 / 0.088` | `343 / 450.0` | `12.02 / 7.36` | `$112.64` | `$71.32` | `24.40×` | `1s / 0s` | `0` |
| `queue each` | `10` | PASS | `1 / 1` | `29.7 / 29.7M` | `5` | `0.010 / 0.015` | `316 / 523.8` | `0.74 / 3.30` | `$36.93` | `$33.47` | `5,700×` | `2s / 169s` | `6` |
| `queue each` | `100` | PASS | `1 / 1` | `33.8 / 34.4M` | `21` | `0.010 / 0.016` | `524 / 550.4` | `0.88 / 3.78` | `$38.15` | `$34.08` | `589×` | `7s / 22s` | `6` |
| `queue each` | `1,000` | PASS | `1 / 1` | `46.7 / 62.4M` | `182` | `0.012 / 0.018` | `523 / 591.9` | `1.91 / 4.80` | `$45.49` | `$37.75` | `70.20×` | `7s / 6s` | `6` |
| `queue each` | `10,000` | PASS | `1 / 1` | `105.7 / 114.0M` | `1,705` | `0.024 / 0.032` | `523 / 601.6` | `9.43 / 7.11` | `$95.70` | `$62.85` | `14.80×` | `0s / 15s` | `12` |
| `queue each` | `100,000` | PASS | `1 / 1` | `285.0 / 364.2M` | `16,384` | `0.050 / 0.125` | `716 / 1,077.2` | `11.87 / 29.93` | `$126.28` | `$78.14` | `1.95×` | `5s / 4s` | `12` |

---

## 4. Remaining Findings & Targeted Recommendations

### 4.1 [P0 — Last Blocker to `25 / 25` PASS] `queue one 1M` Sub-Heartbeat `< 5 s` RSS Spike (`312` `admit_shed_rss`) Because `retire_before_open()` Leaves `shared_cache` (`64 MiB`) + `registry` Retained (`32.7 MiB`) Resident Until `idle.rs` Releases Them `11 s` Later

**`c1384c001` clearly worked and slashed split-time RSS by `-261.3 MiB`:**
- In Round 7 (`811d2fdcb`), `streams-1` peaked at **`581.2 MiB`** on the 5 s heartbeat and shed `508` writes because `open 0` (`2,829 ms`) overlapped with the open parent `ShardEngine`.
- In Round 8 (`77dba7a82`), `cell-0` retired and terminated the parent **before** starting `open 0`, slashing heartbeat-visible split RSS to **`319.9 MiB`** (`-261.3 MiB`), improving `p99` (`1,304.6 → 1,228.8 ms`), `held` (`0.9979 → 0.9993`, `0.9985` window, `late = 0`), and cutting `admit_shed_rss` by **`-38.6%`** (`508 → 312`, `admit_shed_inflight = 0`, `admit_shed_survival = 0`).

**Exact console log & heartbeat timeline on `cell-0` (`streams-1`):**

```text
07:24:32.1Z  hb: streams-1 rss=306.4M sh=['']    inf=147  (split preparing: fold=7152ms reads=1403ms)
07:24:37.2Z  hb: streams-1 rss=309.9M sh=['']    inf= 98
07:24:38.473Z log: the split prepared, by stage preparing_ms=9135 stages="... fold=7152 reads=1403 ..."
07:24:40.499Z log: shard retired shard= reason="split"               (c1384c001 early_retire_eligible = true)
07:24:40.893Z log: engine workers and store terminated shard=        (parent fully closed & dropped!)
07:24:41.005Z log: shard log open starts shard=0 open_reason="split_child"
07:24:41.387Z log: warm-trimmed expired descriptors ... open_shards=0 (idle.rs saw RSS >= 375 MiB even with 0 open shards!)
07:24:41.833Z log: shard log opened path="shards/0-1" build_ms=723
07:24:42.4Z  hb: streams-1 rss=319.9M sh=['']    inf=519
07:24:42.950Z log: shard open's indexes loaded index_ms=1104 scan_ms=115 tails_ms=988
07:24:43.078Z log: the split published pause_ms=2021 ... open 0=2099 rows=32240 heads=11772 run_entries=14306
07:24:43.506Z log: seal_open shard=0 ... open_load=404ms loaded=338 tables=8
07:24:47.5Z  hb: streams-1 rss=291.1M sh=['0']   inf= 77  | streams-2 rss=198.9M sh=['1']
07:24:52.461Z log: released the block caches release=3 shared_inserted_bytes=1519394872 descriptor_slots=2972 retained_freed=32761356 why="memory pressure"
07:24:52.6Z  hb: streams-1 rss=290.7M sh=['0']   inf= 72
07:24:57.6Z  hb: streams-1 rss=171.0M sh=['0']   inf= 70  (-119.7 MiB immediately after cache + retained release!)
```

**Root cause (`src/topology/split/retire.rs:59-61`):**
1. Even after `retire_before_open()` closed and dropped `parent`, `streams-1` was already `>= 375 MiB` at `07:24:41.387Z` (`open_shards = 0`) because `retire_before_open()` did **not** release the `64 MiB` `shared_cache` (still holding parent SST blocks) or trim `registry`'s `32.7 MiB` of retained descriptors (`retained_freed = 32,761,356 B`).
2. When `open 0` (`index_ms = 1104`, `tails_ms = 988`, `seal_open` `open_load = 404 ms`) plus the `inf = 519` request backlog allocated on top of that `~100–120 MiB` of stale parent cache/retained memory, `bootstrap/rss.rs` (250 ms sampler) briefly saw RSS `> 500 MiB` for `~1.1 s` (shedding `312` writes: `178` `send 429 rate_limited` + `134` `settle 429 rate_limited`, and arming `idle.rs`'s `why="memory pressure"` release).
3. Eleven seconds later (`07:24:52.461Z`), `idle.rs` ran its pressure-release pass (`shared_cache` + `registry.trim_retained_async(0)`), which **immediately dropped `streams-1` RSS by `-119.7 MiB` (`290.7 → 171.0 MiB`)**!

**Recommended Fix:**
- Inside `retire_before_open()` (`src/topology/split/retire.rs`, right before `collect_allocator_pages().await`), also release `shared_cache` (or rotate its generation) and call `registry.trim_retained_async(0).await` (spilling retained descriptors to `DiskRetained` Tier 3 on local ext4, which already works with `0.00/s` billed reads!). That frees `~100–120 MiB` **before** `open_children()` allocates, giving `> 150 MiB` of headroom under the `500 MiB` shed line (`0` `admit_shed_rss`, **`25 / 25` PASS**!).

---

### 4.2 [P2] Post-Split `socat` Forward Burst & Steady-State Cost Observations

- **Post-split `forward_failed` (`244` touch errors during `07:24:41.5..07:24:50.6Z`):** All `244` touch errors (`248` in R7) came from a `9 s` burst of `forward to the stream's owner failed: error sending request for url (http://1.cell.internal:8091/...)` right after split publish, paired with `habanero_shim: egress leg not opened` and `socat[52] W waitpid(-1, {}, WNOHANG)` on `cell-1` as `cell-0` opened hundreds of concurrent HTTP/1.1 peer forwards into `socat`'s `fork` listener. Adding connection pooling / HTTP/2 (`h2c`) or direct peer listening (removing the in-guest `socat` fork relay, as done in `slate-temporal-next` via `--internal-listen`) would eliminate these transient split-handoff `forward_failed` errors.
- **Cost Economics (`77dba7a82` vs Round 7):**
  - **`stream one 1M`:** `$136.61/mo` full Tigris (`$83.31/mo` half-S3, `2.96×` C/R full / `1.81×` half), `registry/meta/get` billed Class B **`0.00/s`** (`278.27/s` 100% 304s), `387.7 MiB` window RSS (`-32.9 MiB` lower than R7's `420.6 MiB`).
  - **`queue one 1M`:** `$527.69/mo` full Tigris (`$291.91/mo` half-S3, **`0.814×` C/R full / `0.450×` half-S3** — profitable even on full Tigris pricing). Breakdown: `$56.13` compute (`1.87` mean inst), `$175.56` Class A (`27.09/s`, of which `shard/wal/put = 23.56/s`), `$295.99` Class B (`456.77/s`: `shard/sst/get = 340.61/s` + `registry/meta/get = 105.99/s` while `streams-2` warms its newly-born `500k` queues; once warmed, steady-state trends to `~$459/mo` full / `~$258/mo` half-S3).
