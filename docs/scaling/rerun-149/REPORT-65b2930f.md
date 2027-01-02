# `prisma/streams` Round 5 Scale-Test Report & Team Handover (`65b2930f`, `LAYOUT_VERSION 10`, Waves 1–3)

**Date:** 2026-12-27  
**Target Revision:** `prisma/streams` `origin/slate` at **`65b2930fc9fe5ba2c94ef20d87b733472d125664`** (`65b2930f`, `LAYOUT_VERSION 10`)  
**Prior Baselines:** Round 4 (`bf13dd61`, [`REPORT-bf13dd61.md`](./REPORT-bf13dd61.md)), Round 3 (`981b67d2`, [`REPORT-981b67d2.md`](./REPORT-981b67d2.md)), Round 2 (`f033658a`, [`REPORT-f033658a.md`](./REPORT-f033658a.md)), Round 1 (`6c747e67`, [`REPORT.md`](./REPORT.md)), and `2026-11-02` manual baseline.  
**Infrastructure & Policy:** Habanero Firecracker `1.16.2` 1 vCPU / 1 GiB microVMs (`svc-cell-26`, `compute-1g.env` + `dedicated-cell.env` / `shared-cell.env` from `65b2930f`, `TELEMETRY_CACHE_BYTES=16 MiB`, `INDEX_CACHE_BYTES=8 MiB`, `CHUNK_CACHE_BYTES=32 MiB`, `SHARED_CACHE_BYTES=32 MiB`, `HANDLE_MAX_RESIDENT=16,384`, `ADMIT_RSS_SHED_MB=500`, `ROLLUP=1` on instance `0` / `0` on `1..N`, `BILLING_MODE=required`), fresh empty `s3lite` (`bench-s3-14`, `25 ms` injected store latency) bucket per series, driven over real WAN from London (`~45 ms` RTT) and Kansas City (`~143 ms` RTT) edges via `bench.r149` (SDK-aligned refusal schedule).

---

## 1. Executive Summary

Round 5 validated Waves 1–3 (`00597d21..65b2930f`, `LAYOUT_VERSION 10`) across **both** the full **25-step WAN entity-count autoscaling ramp** (`24 / 25` PASS) and **4 new targeted live tests** exercising the new Wave 1–3 capabilities directly on 1 GiB Firecracker microVMs.

### Direct Answers to the Handover's 3 Live-Validation Questions

1. **Cost at 1M low-activity streams — CONFIRMED (`6.6×` cheaper on 1 instance / 1 shard!):**
   - `stream one 1,000,000` dropped from **`10` instances / `16` shards / `$2,027.06/mo`** (Round 3) to **`1` instance (`0.334` cores) / `1` shard / `$306.42/mo` on the full Tigris basis** (**`$168.21/mo` on the repo half-price S3 basis** — dead center in the handover's `~$135–320/mo` projection!).
   - Class A PUTs fell **`-94.0%`** (`183.5 → 12.66/s`), window `p99` dropped **`489.0 → 453.4 ms`**, `0` sheds, `0` OOMs, and `#315` billing telemetry cost just **`$2.45/mo`** (`0.8%` of total bill, `drain_age = 0 s`, `openAlerts = []`).
   - All three `100k` runs (`stream one 100k`, `stream each 100k`, `queue one 100k`, `queue each 100k`) also collapsed from `2` instances / `2` shards down to **`1` instance / `1` shard**, cutting monthly cost **`2.0×–2.1×`** (`$232.69 → $112.28/mo` for streams; `$264.05 → $132.74/mo` for queues).
   - **Biggest remaining cost lever discovered:** **`58.7%` of the entire `stream one 1M` bill (`$180.0/mo` of `$306.42/mo`; `277.8/s` = `92.6%` of all Class B GETs)** is now **`registry/meta/get`** (`1.0` GET/touch because `1M` descriptors overflow `registry_retain_bytes = 62 MiB`, whereas `100k` had only `0.85/s`), while `shard/sst/get` is only `17.5/s`!
2. **Actual RSS steady-state & peak on 1 GiB — and `CHUNK_CACHE_BYTES 32 → 64 MiB` verdict:**
   - `stream one 1M`: **`347.3 MiB`** window max / **`390.9 MiB`** step peak (`+109 MiB` headroom below `500 MiB` shed line).
   - `stream each 100k` (with `91.4 MB` auth feeds + `33,212` billed projects + `TELEMETRY_CACHE_BYTES=16 MiB`): **`332.2 MiB`** window / **`336.1 MiB`** peak (`+164 MiB` headroom).
   - `queue each 100k` (with `91.4 MB` auth feeds): **`272.1 MiB`** window / **`328.4 MiB`** peak (`+172 MiB` headroom).
   - **`queue one 1M` (the constraint):** **`471.5 MiB`** window / **`490.1 MiB`** peak (only **`9.9 MiB`** below the `500 MiB` shed line!) during a stalled 1M-queue root split (`admit_shed_rss = 0`, `0` OOMs, but `9,491` `admit_shed_inflight`).
   - **Recommendation:** **Hold `CHUNK_CACHE_BYTES` at `32 MiB` for now.** Streams have plenty of headroom for `64 MiB`, but `queue one 1M`'s `490.1 MiB` peak leaves no budget until the 1M-queue root split stall (§4.1) is resolved — and fixing the two `#317` cache-bypass paths (§4.3) first will yield a far larger real-world GET reduction than doubling the byte cap.
3. **End-to-end historic single-key WAL reads, `#317` chunk cache, & cross-shard single-stream scaling:**
   - **Absent routing-key historic reads:** `20 / 20` returned `0` records in **`p50 = 48.6 ms`** (`p95 = 49.1 ms`, pure London WAN RTT) with **`0` `hseg/` data GETs**.
   - **Target routing-key historic reads:** `needle-1..3` (3 records each across 3 sealed chunks inside `~25.6 MB` mixed-key history) returned exact `[1, 2, 3]` in **`75.9–78.2 ms`** (`1` page, `3` exact chunk GETs each).
   - **`#317` `32 MiB` chunk cache:** Re-walking a `12.4 MiB` incompressible stream at `64 KiB` single-anchor pages dropped `shard/meta/get` from **`36 → 0`** (`+6.2 MiB` RSS) — **however**, re-walking the exact same stream at `maxBytes=1 MiB` (multi-anchor spans over `~2.4 MiB` sealed chunks) only dropped GETs **`14 → 13`** (`93%` miss), and repeated keyed reads missed **`9 → 9`** (`100%` miss, `keyed.rs:283` hardcodes `single_anchor: false`).
   - **Single-stream horizontal scaling & idle merge-back:** A single hot multi-key stream (`2,228,100` records across `32` keys, `0` write errors, `p50 = 116.7 ms`, `p99 = 214.1 ms`) autonomously executed **`4` segment splits**, cleared `Hold::HotEntity`, split shards **`1 → 2`**, scaled instances **`1 → 2`** (`rss_max = 69.0 MiB`), verified **`2,228,100 / 2,228,100` records in exact monotonic per-key order** (`order_ok = True`), passed cross-instance `#314` durable consumer cursor checks (`201 → 200 → 200 matched → 204 → 404`, retired `:pull`/`:settle` `405`, `live:wait` group `400`), and autonomously converged back on idle (**`3` segment merges** + `2 → 1` scale-in).

---

## 2. Multi-Round Scorecard (`2026-11-02` → `6c747e67` → `981b67d2` → `bf13dd61` → `65b2930f`)

Cost basis: **Full Tigris** = `$30/mo` per instance, `$2.50/M` Class A, `$0.25/M` Class B, `$0.015/GB-mo` storage (`r149.py` standard). **Half-S3** = `$30/mo` per instance + half-price Tigris S3 (`$1.25/M` A, `$0.125/M` B, `$0.0075/GB-mo`), matching the repo's half-price Tigris basis.

| Workload | Round 1 (`6c747e67`) | Round 3 (`981b67d2`) | Round 4 (`bf13dd61`) | **Round 5 (`65b2930f`, v10)** | R5 vs R3/R4 Delta |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`stream one 100k`** | `1–2` inst, `6` sh, `$294.17` (`FAIL`) | `2` inst, `2` sh, `292M` RSS, `$232.69` | — | **`1` inst, `1` sh, `236.7M` RSS, `436 ms`, `$112.28` (`$71.14` half-S3) — PASS** | **`2.07×` cheaper**, `2×` fewer inst/sh |
| **`stream one 1M`** | `34–36` inst, `36` sh, `$3,927.21` (`FAIL`) | `10–11` inst, `16` sh, `495.5M` RSS, `489 ms`, `$2,027.06` (`44.0×` C/R) | — | **`1` inst (`0.334c`), `1` sh, `390.9M` RSS, `453.4 ms`, `$306.42` (`$168.21` half-S3, `6.65×` C/R) — PASS** | **`6.6×` cheaper (`-84.9%`)**, `10×` fewer inst, `16×` fewer sh, **`-94%` Class A** |
| **`stream each 100k`** | `1` inst, `3` sh, `$73.15` (`FAIL`) | `2` inst, `2` sh, `346.3M` RSS, `453 ms`, `$230.76` | — | **`1` inst, `1` sh, `336.1M` RSS, `455.9 ms`, `$112.82` (`$71.41` half-S3) — PASS** | **`2.05×` cheaper**, `0` errs, `33,212` billed projects |
| **`queue one 100k`** | `1–2` inst, `6` sh, `$493.29` (`FAIL`) | `2` inst, `2` sh, `325.1M` RSS, `888 ms`, `$264.05` | `2` inst, `2` sh, `$268.29` | **`1` inst, `1` sh, `291.3M` RSS, `1,065 ms`, `$132.74` (`$81.37` half-S3, `2.05×` C/R) — PASS** | **`2.02×` cheaper** vs R4 |
| **`queue one 1M`** | `7–9` inst, `39` sh, `$4,706.22` (`FAIL`) | `4–6` inst, `16` sh, `$2,097.22` (`FAIL` creates) | `4–6` inst, `16` sh, `460.8M` RSS, `977 ms`, `$2,086.47` (`3.22×` C/R, **`PASS`**) | **`1→2` inst, `1` sh (stuck `hold=intent_live`), `490.1M` RSS, `1,345 ms`, `$522.69` (`$287.88` half-S3, `0.807×` C/R) — FAIL (`held=0.797`, `9,491` inflight sheds)** | **`4.0×` cheaper (`<1×` C/R!)**, `100%` creates (`900k/900k`), **blocked by P0 1M-queue root split stall (§4.1)** |
| **`queue each 100k`** | `1` inst, `6` sh, `$560.24` (`FAIL`) | `2` inst, `2` sh, `407.0M` RSS, `911 ms`, `$271.69` | — | **`1` inst, `1` sh, `328.4M` RSS, `1,055 ms`, `$133.37` (`$81.69` half-S3, `2.06×` C/R) — PASS** | **`2.04×` cheaper**, `-79 MiB` peak RSS |

---

## 3. Full 25-Step WAN Entity-Count Autoscaling Ramp Details

### 3.1 Paired `N=1` Billing-Off vs Billing-On (`#315` Single-Row `B` Overhead)

| Step (`stream one`) | `BILLING_MODE=off` (`$/mo`, A/B `/s`, RSS) | `BILLING_MODE=required` (`$/mo`, A/B `/s`, RSS) | `#315` Billing Delta (`$/mo`) | Round 3 Delta |
| :--- | :--- | :--- | ---: | ---: |
| `100` | `$36.69` (`0.67 / 3.63`, `28.5M`) | `$37.91` (`0.85 / 3.74`, `32.3M`) | **`+$1.22/mo`** | `+$1.34/mo` |
| `1,000` | `$37.89` (`0.94 / 2.74`, `50.0M`) | `$42.05` (`1.41 / 4.53`, `65.0M`) | **`+$4.16/mo`** | `+$5.00/mo` |
| `10,000` | `$55.90` (`3.68 / 3.17`, `92.9M`) | `$60.03` (`4.13 / 5.07`, `76.8M`) | **`+$4.13/mo`** | `+$4.98/mo` |
| `1,000,000` | — | `$306.42` (`telemetry`: `0.283 A/s`, `0.943 B/s`) | **`$2.45/mo` (`0.8%` of bill)** | `drain_age = 0 s`, `alerts = []` |

### 3.2 Complete 22-Step Billing-On Matrix (`stream/queue` × `one/each`)

| Series | Count | Pass | Live / Shards | RSS Win / Step Max | `res_max` | CPU (`cores`) | `p50` / `p99` (`ms`) | Class A / B (`/s`) | Full `$/mo` | Half-S3 `$/mo` | `C/R` | Drain / Apply |
| :--- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| `stream one` | `10` | PASS | `1 / 1` | `29.4 / 29.4M` | `5` | `0.015` | `206 / 329` | `0.74 / 3.32` | `$36.93` | `$33.47` | `80,100×` | `0s / 168s` |
| `stream one` | `100` | PASS | `1 / 1` | `32.1 / 32.3M` | `20` | `0.015` | `328 / 329` | `0.85 / 3.74` | `$37.91` | `$33.95` | `8,230×` | `0s / 23s` |
| `stream one` | `1,000` | PASS | `1 / 1` | `41.1 / 65.0M` | `183` | `0.016` | `325 / 385` | `1.41 / 4.53` | `$42.05` | `$36.03` | `913×` | `1s / 7s` |
| `stream one` | `10,000` | PASS | `1 / 1` | `74.1 / 76.8M` | `1,719` | `0.023` | `324 / 358` | `4.13 / 5.07` | `$60.03` | `$45.01` | `130×` | `3s / 3s` |
| `stream one` | `100,000` | PASS | `1 / 1` | `214.2 / 236.7M` | `16,386` | `0.067` | `330 / 436` | `11.99 / 7.04` | `$112.28` | `$71.14` | `24.4×` | `3s / 1s` |
| **`stream one`** | **`1,000,000`** | **PASS** | **`1 / 1`** | **`347.3 / 390.9M`** | **`16,386`** | **`0.334`** | **`328 / 453`** | **`12.66 / 300.0`** | **`$306.42`** | **`$168.21`** | **`6.65×`** | **`0s / 6s`** |
| `queue one` | `10` | PASS | `1 / 1` | `29.5 / 29.5M` | `12` | `0.014` | `284 / 520` | `0.74 / 3.38` | `$36.99` | `$33.49` | `5,710×` | `1s / -1s` |
| `queue one` | `100` | PASS | `1 / 1` | `31.7 / 32.1M` | `101` | `0.015` | `518 / 557` | `0.84 / 3.70` | `$37.86` | `$33.93` | `584×` | `0s / -1s` |
| `queue one` | `1,000` | PASS | `1 / 1` | `43.2 / 52.8M` | `1,001` | `0.017` | `517 / 583` | `1.85 / 4.56` | `$44.94` | `$37.47` | `69.4×` | `2s / -1s` |
| `queue one` | `10,000` | PASS | `1 / 1` | `94.2 / 110.4M` | `10,001` | `0.033` | `521 / 614` | `10.48 / 7.67` | `$102.89` | `$66.45` | `15.9×` | `6s / -1s` |
| `queue one` | `100,000` | PASS | `1 / 1` | `238.7 / 291.3M` | `17,046` | `0.094` | `755 / 1,065` | `12.67 / 31.85` | `$132.74` | `$81.37` | `2.05×` | `7s / -1s` |
| **`queue one`** | **`1,000,000`** | **FAIL** | **`1→2 / 1`** | **`471.5 / 490.1M`** | **`19,078`** | **`0.583`** | **`911 / 1,345`** | **`9.26 / 632.1`** | **`$522.69`** | **`$287.88`** | **`0.807×`** | **`3s / -1s`** |
| `stream each` | `10` | PASS | `1 / 1` | `29.6 / 29.6M` | `5` | `0.015` | `152 / 329` | `0.73 / 3.35` | `$36.90` | `$33.45` | `80,100×` | `3s / 170s` |
| `stream each` | `100` | PASS | `1 / 1` | `33.0 / 33.0M` | `20` | `0.015` | `331 / 332` | `0.84 / 3.73` | `$37.88` | `$33.94` | `8,220×` | `0s / 23s` |
| `stream each` | `1,000` | PASS | `1 / 1` | `43.0 / 56.8M` | `182` | `0.017` | `330 / 372` | `1.41 / 4.66` | `$42.14` | `$36.07` | `914×` | `2s / 0s` |
| `stream each` | `10,000` | PASS | `1 / 1` | `95.8 / 96.5M` | `1,734` | `0.023` | `324 / 369` | `4.09 / 5.09` | `$59.79` | `$44.90` | `130×` | `6s / 5s` |
| **`stream each`** | **`100,000`** | **PASS** | **`1 / 1`** | **`332.2 / 336.1M`** | **`16,385`** | **`0.082`** | **`353 / 456`** | **`12.00 / 7.78`** | **`$112.82`** | **`$71.41`** | **`24.5×`** | **`5s / 3s`** |
| `queue each` | `10` | PASS | `1 / 1` | `29.5 / 29.5M` | `12` | `0.015` | `257 / 569` | `0.75 / 3.37` | `$37.02` | `$33.51` | `5,710×` | `0s / -1s` |
| `queue each` | `100` | PASS | `1 / 1` | `32.4 / 33.0M` | `101` | `0.015` | `521 / 549` | `0.84 / 3.72` | `$37.83` | `$33.91` | `584×` | `7s / -1s` |
| `queue each` | `1,000` | PASS | `1 / 1` | `44.5 / 62.2M` | `1,001` | `0.017` | `522 / 584` | `1.85 / 4.53` | `$44.93` | `$37.47` | `69.3×` | `6s / -1s` |
| `queue each` | `10,000` | PASS | `1 / 1` | `99.8 / 104.1M` | `10,001` | `0.035` | `520 / 619` | `10.54 / 7.42` | `$103.07` | `$66.54` | `15.9×` | `6s / -1s` |
| **`queue each`** | **`100,000`** | **PASS** | **`1 / 1`** | **`272.1 / 328.4M`** | **`17,072`** | **`0.094`** | **`722 / 1,055`** | **`12.43 / 35.22`** | **`$133.37`** | **`$81.69`** | **`2.06×`** | **`4s / -1s`** |

- **Create Reliability (`100.0%`):** **`2,199,980 / 2,199,980`** entities created across all 25 steps with **`0` create errors** (including `900,000 / 900,000` on `stream one 1M` in `424.3 s` at `2,190/s` and `900,000 / 900,000` on `queue one 1M` in `437.5 s` at `2,099/s`).
- **Usage Rate-Limit Table (`> 65,536` tracked streams, `68124894`):** Zero refusals across `stream one 100k`, `stream one 1M`, `stream each 100k`, `queue one 100k`, and `queue each 100k` (`0` rate-limit errors, `0` `admit_shed` on all 24 passing steps).
- **High-Cardinality `#315` Billing (`stream each 100k`):** With `100,000` distinct containers (`33,212` active in the rollup by end of window) and `TELEMETRY_CACHE_BYTES` cut `48 → 16 MiB`, billing stayed healthy (`drain_age = 5 s`, `apply_age = 3 s`, `spool = 0`, `openAlerts = []`, `20/20` sampled `/v1/containers/{id}/usage` endpoints returned `200`, `telemetry` tier = `0.482 A/s`, `1.423 B/s` = `$4.03/mo` total!).

---

## 4. Wave 1–3 Targeted Live Validation Suite (4 New Live Tests)

### 4.1 Test 0 — `#315` Billing & Quiet Zero-Write-Back (`meter_check_v10`)
- Deployed `svc-cell-26` (`git_commit = 65b2930fc9fe5ba2c94ef20d87b733472d125664`, `2` instances, `ROLLUP=1` on `streams-1` / `0` on `streams-2`).
- `GET /v1/streams/{name}/usage?month=2026-12` → **`404 unknown_route`** (`"unknown product subresource 'usage'"`), confirming `#315` removal.
- `GET /v1/containers/{id}/usage?month=2026-12` on instance `0` → **`200`**, exact `appendRequests = 20`, `ingestRecords = 20`, `readOperations = 1`, `readRecords = 20`, `ingestPayloadBytes = readPayloadBytes = 7,840`, `ownedStoredBytesNow = 1,700`. Instance `1` → **`503 usage_unavailable`**.
- **60 s quiet post-drain store check:** `telemetry` Class A = **`0.0/s`**, `drain.lastOkAgeSecs = 2–7 s`, `spool.depth = 0`, `openAlerts = []`, `rss_mb = 28.1 / 23.0 MiB`.

### 4.2 Test 1 — Historic Keyed Reads, Inline Runs (`#316`), & `32 MiB` Chunk Cache (`#317`)
Populated a fresh 1-instance cell with: (a) `ppg-wal` (`25.6 MB` JSON across `200` noise routing keys + `3` needle keys with 3 records each at early/mid/late history), (b) `unkeyed-big` (`12.46 MiB` incompressible random-base64 records across `260` batches → `9.46 MiB` compressed across `5` `shard/meta` `hseg/` objects), and (c) `small-folded` (`4` small records). Rolled the instance onto a fresh cold-cache boot on the same bucket, then drove all reads from London WAN (`~45 ms` RTT):

| Probe (Cold-Booted `svc-cell-26`, London WAN) | Result | Latency (`ms`) | S3 `shard/meta/get` | Notes |
| :--- | :--- | :--- | ---: | :--- |
| **Absent routing-key historic read (`20` keys)** | `20/20` empty (`0` recs) | `p50 = 48.6`, `p95 = 49.1` | **`0`** *(cold boot pass 1)* | Pure WAN RTT; **zero data GETs** for absent keys |
| **Needle routing-key historic read (`needle-1..3`, cold)** | Exact `[1, 2, 3]` × 3 (`1` page) | `75.9 – 78.2` | **`9`** (`3` chunks × `3` keys) | Exact matching chunks only |
| **Needle routing-key historic read (`needle-1..3`, warm)** | Exact `[1, 2, 3]` × 3 (`1` page) | `76.0 – 77.5` | **`9`** (**`100%` cache miss**) | **Finding §5.3:** `keyed.rs:283` sets `single_anchor: false` |
| **Small unkeyed stream (`#316`, `10` reps)** | Exact `[0, 1, 2, 3]` | `p50 = 48.9`, `p95 = 102.6` | **`1`** (cold once, then `0`) | Zero run-index footer GETs |
| **Unkeyed `12.4 MiB` walk (`maxBytes=1 MiB`, cold)** | `12` pages, `8,320` recs | `1,115.1` total | **`14`** | `rss = 35.9 MiB` |
| **Unkeyed `12.4 MiB` re-walk (`maxBytes=1 MiB`, warm)** | `12` pages, `8,320` recs | `1,091.5` total | **`13`** (**`93%` cache miss**) | **Finding §5.3:** `~2.4 MiB` chunks `> 1 MiB` max-item + multi-anchor spans |
| **Unkeyed `12.4 MiB` walk (`maxBytes=64 KiB`, cold)** | `211` pages, `8,320` recs | `11,454.9` total | **`36`** | Populates single-anchor slices in `32 MiB` cache |
| **Unkeyed `12.4 MiB` re-walk (`maxBytes=64 KiB`, warm)** | `211` pages, `8,320` recs | `10,433.7` total | **`0`** (**`100%` cache hit!**) | Proves `#317` works on single-anchor spans; RSS `37.2 → 43.4 MiB` (`+6.2 MiB`) |

### 4.3 Test 2 — Single-Stream Horizontal Scaling, Per-Key Ordering, `#314` Cursors, & Idle Merge-Back
Deployed `FLEET_MIN=1`, `FLEET_MAX=8`, `INITIAL_SHARDS=1` with **100% default `LIMIT_*` and `SCALE_HOT_PCT=75`** (accelerating only clock intervals: `SCALE_RATE_WINDOW_SECS=30`, `SCALE_EVAL_SECS=5`, `SCALE_HOT_EVALS=2`, `SCALE_COOLDOWN_SECS=45`, `SHARD_SPLIT_SUSTAIN_SECS=45`). Drove a single hot stream (`hot-stream-0`, `32` routing keys, `100` recs/batch, producer-id/seq) from London WAN for `180 s`:
- **Ingest:** **`2,228,100` records (`22,281` batches)** appended with **`0` write errors**, `0` replays, `p50 = 116.7 ms`, `p95 = 190.9 ms`, `p99 = 214.1 ms`.
- **Autonomous Horizontal Scaling:**
  - `t+54 s`: `scaler3` executed **`segment_splits = 1`** (`sketches: 4 → 5`).
  - `t+87 s`: Fleet scaled out **`1 → 2` instances** (`streams-2` booted cleanly at `22.4 MiB` RSS).
  - `t+98 s` & `t+144 s`: `segment_splits` climbed to `2 → 3` (and `4` by verification end).
  - `t+155 s`: `Hold::HotEntity` cleared and S4 executed **`split prefix=root kind=emergency doubling=true fleet_axis=0`** → **`shards: 1 → 2`** across `2` instances (`rss_mb_max = 69.0 MiB` on `streams-1`, `47 MiB` on `streams-2`, `0` reboots).
- **Exact Per-Key Ordering Verification:** Read back all **`32 / 32` routing keys** from `beginning` → **`2,228,100 / 2,228,100` records verified in exact monotonic `0..N_k-1` order** (`order_ok = True`, `1` retryable `503` retry during the final split).
- **`#314` Durable Consumer Cursor Cross-Instance & Retirement Verification:**
  - `PUT` create (`201`) + `PUT` checkpoint (`200`) on instance `0` → `GET` on instance `1` returned **`200` with `cursor_matched = True`** → `DELETE` on instance `1` (`204`) → `GET` on instance `0` (`404`).
  - Retired endpoints: `POST .../consumers/c:pull` → **`405`**, `POST .../consumers/c:settle` → **`405`**, `POST /v1/containers/{id}/live:wait` with `kind: "group"` → **`400`**.
- **Autonomous Idle Convergence:** After traffic stopped, **`segment_merges` climbed `0 → 3`** (`4` splits → `3` merges = converged back to `1` live segment) and instances scaled back **`2 → 1`** at `t+506 s`.

### 4.4 Test 3 — Parked `live:wait` Zero-Handle Eviction (`20,000` Streams > `16,384` Cap)
- Created `20,000` streams in `6.1 s` (`0` errors) on a `1`-instance / `1`-shard cell (`HANDLE_MAX_RESIDENT=16,384`).
- Parked **`500` concurrent `live:wait` tail subscriptions** (`waitMs = 25,000`), then read **`17,500`–`19,500` other streams** (`0` errors) while the `500` subscriptions stayed parked.
- **Verified:** `cached_streams = 20,003`, **`resident_streams = 16,384` exact** (proving handle eviction on every load and `0` handles pinned by parked waits), **`split_demand = 0`**, `topology_decision = "hold=steady"`, `shards = 1`, `live = 1`, `rss_mb_max = 78.6–80.6 MiB`.
- Appending to parked streams whose handles had been evicted woke their `live:wait` readers cleanly in **`p50 = 125.8 ms` (`max = 126.2 ms`, `0` errors)**.

---

## 5. Actionable Findings & Recommendations for the Team

### 5.1 P0 — `queue one 1M` Root Split Stalls in `hold=intent_live` (`> 471 s`) After Accumulating 1M Queues on 1 Shard
- **Evidence:** In `r149-qo-1798367896` `c1000000`, all `1,000,000` queues were created cleanly on `1` shard (`900k/900k` creates in `437.5 s`, `0` errors) and ran calmly during the 600 s settle window (`rss = 265–337 MiB`, `cpu = 25–42%`, `0` errors, `0` sheds). At `t+1165 s` (125 s into the measurement window), `inflight = 198 > 140` (`SCALE_EDGE_SLOTS`) triggered `desired = 2` (`streams-2` booted cleanly in `5 s`) and `split prefix=root kind=normal doubling=true fleet_axis=1` at `t+1235 s` (`src/topology/split.rs:331`).
- **Failure mechanism:** Splitting a **single shard holding `1,000,000` queues** (which never happened in R1–R4 because R1–R4 had already split out to 16 shards by handle count) remained in **`hold=intent_live` for `94` consecutive heartbeats (`471+ s`, never finishing before step end)** while serving `278` queue touches/s (`833` RPC/s) and `376.2/s` `shard/sst/get`. During the stalled split, `streams-1` RSS rose `335 → 490.1 MiB` (`admit_shed_rss = 0`, `0` OOMs), in-flight requests backed up and triggered **`9,491` `admit_shed_inflight`** + **`8,794` `queue_timeout` 503s** (`window held = 0.7967`), while `streams-2` sat completely idle (`0` shards, `24 MiB` RSS, `0.4%` CPU).
- **Economic upside:** Even while stalled, `queue one 1M` cost **`$522.69/mo` (`0.807×` Cost/Rev — profitable!)** vs `$2,086.47/mo` (`3.22×` C/R) in Round 4 (`4.0×` cheaper!).
- **Recommended fix:**
  1. Investigate why `topology::split::Started::finish` (`src/topology/split.rs:331`) stalled `> 471 s` on a 1M-queue shard (likely serial/unthrottled scan + copy of 1M queue state rows competing with live `376/s` `shard/sst/get` over 25 ms store RTT, plus live traffic keeping the split copy or pause phase from converging).
  2. Add a **stored-bytes / SST-read-rate split trigger** (or speed up / bound the split copy pass) so a 1M-queue shard either splits cleanly well before 1M queues saturate `SHARED_CACHE_BYTES` (`376/s` SST GETs at 1M vs `26.6/s` at 100k!) or completes a 1M-entity split without shedding in-flight queue operations.

### 5.2 P1 — `registry/meta/get` Is Now `58.7%` of the Entire `stream one 1M` Bill (`$180/mo` of `$306/mo`)
- **Evidence:**
  - At `stream one 100k` (`< 62 MiB` `registry_retain_bytes`): `registry` Class B = **`0.853/s`** (99.9% cache hit), total bill = **`$112.28/mo`**.
  - At `stream one 1M` (`1,000,000` descriptors exceed `registry_retain_bytes = 62 MiB`): `registry` Class B jumps **`325×` to `277.778/s`** (`1.000` GET per touch = **`$180.0/mo`** on full Tigris basis — `92.6%` of all `300.0/s` Class B GETs!), while `shard/sst/get` is only **`17.49/s`** (`$11.3/mo`), `shard/wal/put` is **`10.36/s`**, and `telemetry` is **`$2.45/mo`**!
  - Same cliff on `queue one 1M`: `registry` Class B jumped `0.855/s → 249.512/s` (`$161.7/mo`).
- **Recommended fix:** Every other cost component at `1M` streams now sums to just **`$126/mo` full (`$78/mo` half-S3)**. Packing/compacting retained registry metadata (or resolving immutable descriptor metadata from the shard's own SlateDB SSTs / a compact binary index rather than 1 S3 GET per cold entity) can cut `stream one 1M` another **`~2.4×`** down to **`~$126/mo` full (`~$78/mo` half-S3, `~2.7×` C/R)**!

### 5.3 P1 — `#317` `32 MiB` Sealed Chunk Cache Misses Real `1 MiB` Multi-Anchor Walks (`93%` Miss) & Repeated Keyed Reads (`100%` Miss)
- **Evidence (§4.2):** On `unkeyed-big` (`12.46 MiB`, `9.46 MiB` across 5 `hseg/` chunks ≈ `~1.9–2.4 MiB` each), `64 KiB` single-anchor re-walks achieved **`36 → 0` `shard/meta/get`** (`+6.2 MiB` RSS), confirming `#317` works on single-anchor spans. However:
  1. Walking the exact same stream at `maxBytes = 1 MiB` dropped GETs only **`14 → 13`** (`93%` miss) because `CHUNK_CACHE_MAX_ITEM = 1 << 20` (`src/spill/cache.rs:51`) rejects `~2.4 MiB` whole chunks AND `fetch_chunk` (`src/shard/seal/read.rs:455`) only caches when `(plan.whole || plan.single_anchor)`.
  2. Repeated keyed historic reads (`needle-1..3`, 3 records across 3 chunks) missed **`9 → 9`** (`100%` miss, `76–78 ms` every time) because `Plans::mixed` (`src/shard/seal/read/keyed.rs:283`) hardcodes `whole: false, single_anchor: false` — even though each fetched slice is only a few KiB!
- **Recommended fix:**
  1. Set `single_anchor: true` (or a dedicated `cacheable_slice` flag) for individual `Page` fetches in `Plans::mixed` (`src/shard/seal/read/keyed.rs:283`) so repeated Studio/WAL keyed reads hit the `32 MiB` chunk cache with **`0` S3 GETs**.
  2. Raise `CHUNK_CACHE_MAX_ITEM` (e.g., `4 MiB` out of `32 MiB`) and/or cache per-anchor slices inside multi-anchor reads so `maxBytes=1 MiB` walks over real `L0=32 MiB` sealed chunks also get **`0` GETs** on re-walk.

### 5.4 P2 — Recommendation on Bumping `CHUNK_CACHE_BYTES` (`32 MiB → 64 MiB`)
- **Verdict:** **Hold at `32 MiB` for now; revisit after fixing §5.1 (`queue one 1M` split) and §5.3 (`chunk_cache` hit rate).**
- **Data:**
  - Streams have comfortable RSS margin on 1 GiB boxes: `stream one 1M` peaked at **`390.9 MiB`** (`347.3 MiB` window, `+109 MiB` under `500 MiB`), and `stream each 100k` (with `91.4 MB` auth feeds) peaked at **`336.1 MiB`** (`+164 MiB` margin).
  - However, `queue one 1M` peaked at **`490.1 MiB`** (`471.5 MiB` window — only `9.9 MiB` below the `500 MiB` shed line) while holding 1M queues on 1 shard during the stalled split. Adding `+32 MiB` of `CHUNK_CACHE_BYTES` (`× ~1.5–2×` mimalloc overhead = `+48–64 MiB` RSS) before fixing `queue one 1M`'s split would push `queue one 1M` over the `500 MiB` RSS shed line. Once `queue one 1M` splits cleanly (keeping peak RSS `< 380 MiB`) and §5.3 makes `chunk_cache` actually serve multi-anchor and keyed reads, bumping `CHUNK_CACHE_BYTES` to `64 MiB` will be both safe and high-value.

### 5.5 P2 — Minor Operational & Hygiene Notes
- **Workload JWT Lifetime (`MAX_TOKEN_LIFETIME_SECS = 24 h`):** `verify_internal` (`src/auth.rs:543`) strictly rejects workload JWTs with `exp - iat > 24 h` (`401 Unauthorized`). During initial testing our legacy `48 h` harness token was rejected on cross-instance relays until shortened to `23 h`. Good security posture — worth flagging in operator deployment docs so platform token rotators always mint `<= 24 h`.
- **Native Queue Billing Rollup:** Across all queue runs (`queue one/each`), `rollup.lastApplyAgeSecs` stayed `-1` and `queueOperations` stayed `0` (unchanged from Round 3 `981b67d2` — not a Wave 3 regression, noted for tracking).
- **SlateDB Filter Policy Warning on Split:** During `single_stream_scale`'s S4 shard split, `cell-0` logged `4` `WARN slatedb::format::sst: unknown filter policy '_bf' in SST, skipping` lines — benign during our test, worth verifying custom filter policy registration on split-shard SST opens.
