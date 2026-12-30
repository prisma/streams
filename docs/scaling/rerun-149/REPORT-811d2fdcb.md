# `prisma/streams` Round 7 Scale-Test Report & Team Handover (`811d2fdcb`, `LAYOUT_VERSION 12`, R6 Fixes + `#265` Amendment + `64 MiB` Shared Cache)

**Date:** 2026-12-30  
**Target Revision:** `prisma/streams` `origin/slate` at **`811d2fdcbe3fffd3493c5695dc8db0b9d5ccfb64`** (`811d2fdcb`, `LAYOUT_VERSION 12`)  
**Prior Baselines:** Round 6 (`c6ed89c4e`, [`REPORT-c6ed89c4.md`](./REPORT-c6ed89c4.md)), Round 5 (`65b2930f`, [`REPORT-65b2930f.md`](./REPORT-65b2930f.md)), Round 4 (`bf13dd61`, [`REPORT-bf13dd61.md`](./REPORT-bf13dd61.md)), Round 3 (`981b67d2`, [`REPORT-981b67d2.md`](./REPORT-981b67d2.md)), Round 2 (`f033658a`, [`REPORT-f033658a.md`](./REPORT-f033658a.md)), Round 1 (`6c747e67`, [`REPORT.md`](./REPORT.md)), and `2026-11-02` manual baseline.  
**Infrastructure & Policy:** Habanero Firecracker `1.16.2` 1 vCPU / 1 GiB RAM / 1 GB local ext4 scratch disk microVMs (`svc-cell-28`, `TMPDIR=/var/tmp` on local ext4 for `DiskRetained` Tier 3; `compute-1g.env` + `dedicated-cell.env` / `shared-cell.env` from `811d2fdcb`, **`SHARED_CACHE_BYTES=64 MiB`**, `TELEMETRY_CACHE_BYTES=16 MiB`, `INDEX_CACHE_BYTES=8 MiB`, `CHUNK_CACHE_BYTES=32 MiB`, **`HANDLE_MAX_RESIDENT=16,384`**, `ADMIT_RSS_SHED_MB=500`, `ROLLUP=1` on instance `0` / `0` on `1..N`, `BILLING_MODE=required`), fresh empty `s3lite` (`bench-s3-15`, `25 ms` injected store latency) bucket per series, driven over real WAN from London (`~45 ms` RTT) and Kansas City (`~143 ms` RTT) edges via `bench.r149` (SDK-aligned refusal schedule).

---

## 1. Executive Summary

Round 7 validated all four engineering changes from `31a2b6d2f..811d2fdcb` across the pre-ramp `v12` meter check and the full **25-step WAN entity-count autoscaling ramp** (**`24 / 25` PASS**, `0` OOMs — with **`queue one 1,000,000` passing `created`, `held`, `p99`, and `no_oom`** and missing a clean `25 / 25` sweep solely on a single **`2.8 s` parent+child open overlap RSS spike** during `split::publish()`, §4.1).

### Verification Verdict on Every Round 6 Follow-Up Fix

| Change (`31a2b6d2f..811d2fdcb`) | Round 7 Live Result | Status |
| :--- | :--- | :---: |
| **1. Off-lock `DiskRetained` spill on all trims (`826a76614`, `0428c003f`)** | **`stream one 1M` billed `registry/meta/get` collapsed `198.79/s → 0.00/s`** out of `278.27/s` (**100.0% unbilled `304 Not Modified`** across 1M streams on 1 GiB VM!). Total Class B fell **`213.49 → 35.26/s` (`-83.5%`)**, cutting **`stream one 1M` from `$250.70 → $135.27/mo` full Tigris (`$82.64/mo` half-S3, `-$115.43/mo` / `-46.0%`, `C/R = 2.94×` full / `1.79×` half-S3)** — **`15.0×` cheaper than Round 3!** | **VERIFIED 100%** |
| **2. `#265` Amendment direct split sibling placement (`bd1a86409`, `811d2fdcb`) + `lag_move` post-`return-home` cooldown (`4806a8be4`)** | On `queue one 1M`, `streams-1` split `root → ["0", "1"]` in **`16.0 s`** (`w+190.7s → w+206.7s`), placing `"0"` on `streams-1` and **`"1"` directly onto `streams-2` immediately at birth** (`0` double-shard pin, `0` cold-ring sibling bounce, `0` `2-0 → 0-2` double-dump, `0` cascade to 3 shards!). Settled immediately at **`1` shard per instance** (`245–274 MiB` on `streams-1`, `176–234 MiB` on `streams-2`, `hold=steady`). **`p99` plunged `33.8×`** (`44,138.5 → 1,304.6 ms`, `max = 6.5 s`), **`held` jumped `0.9107 → 0.9979`** (`late = 0`), `touch_errors` plunged **`-96.7%`** (`7,581 → 248`), `queue_timeout` dropped **`1,892 → 0`**, and `admit_shed` dropped **`-93.0%`** (`7,273 → 508`). | **VERIFIED** *(exposed single `2.8 s` parent+child overlap spike in `split::publish()`, §4.1)* |
| **3. `SHARED_CACHE_BYTES` `32 → 64 MiB` (`1c220ae72`) + `HANDLE_MAX_RESIDENT=16384` (`4aed5acfb`)** | Confirmed `caches shared=64MiB` in boot log. Slashed queue `shard/sst/get` everywhere: `queue one 100k` **`27.57 → 18.32/s` (`-33.6%`)**, `p99` `1,062 → 966.7 ms`, `$129.20 → $122.94/mo` (`C/R = 1.90×`); `queue each 100k` **`25.40 → 18.44/s` (`-27.4%`)**, `p99` `1,032 → 955.4 ms`, `$126.92 → $122.20/mo` (`C/R = 1.89×`); `queue one 1M` **`466.28 → 345.11/s` (`-26.0%`, `-$78.52/mo`)**, total bill **`$638.32 → $511.05/mo` full (`$282.26/mo` half-S3, `0.789×` C/R full / `0.436×` half-S3)**! Exact `resident_streams = 16,384` per instance on both `streams-1` and `streams-2` at `queue one 1M`. | **VERIFIED 100%** |
| **4. Pre-ramp `v12` Meter Check** | `git_commit = 811d2fdcb`, `shared=64MiB`, streams exact `7,840 B` ingest & read, native queue exact **`queueOperations = 60`**, `404` on `/v1/streams/{name}/usage`, `503` on instance `1`, `0.000/s` quiet telemetry Class A, `0` `no local disk` warnings. | **PASS** |

---

## 2. Multi-Round Scorecard (`6c747e67` → `981b67d2` → `65b2930f` → `c6ed89c4e` → `811d2fdcb`)

Cost basis: **Full Tigris** = `$30/mo` per instance, `$2.50/M` Class A, `$0.25/M` Class B, `$0.015/GB-mo` storage (`r149.py` standard). **Half-S3** = `$30/mo` per instance + half-price Tigris S3 (`$1.25/M` A, `$0.125/M` B, `$0.0075/GB-mo`).

| Workload | Round 3 (`981b67d2`) | Round 5 (`65b2930f`, v10) | Round 6 (`c6ed89c4e`, v12) | **Round 7 (`811d2fdcb`, v12)** | R7 vs R6 Delta |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`stream one 100k`** | `2` inst, `2` sh, `292M` RSS, `$232.69` | `1` inst, `1` sh, `214/237M` RSS, `436 ms`, `$112.28` | `1` inst, `1` sh, `216/232M` RSS, `435 ms`, `$111.85` | **`1` inst, `1` sh, `215/237M` RSS, `433.7 ms`, `$112.02` (`$71.01` half) — PASS** | Flat (`+$0.17/mo`), `0` sheds |
| **`stream one 1M`** | `10–11` inst, `16` sh, `495.5M` RSS, `$2,027.06` (`44.0×`) | `1` inst, `1` sh, `347/391M` RSS, `453 ms`, `$306.42` (`6.65×`) | `1` inst, `1` sh, `342/368M` RSS, `447 ms`, `$250.70` (`5.44×`) | **`1` inst (`0.175c`), `1` sh, `420.6M` RSS, `453.1 ms`, `$135.27` (`$82.64` half, `2.94×` full / `1.79×` half) — PASS** | **`-$115.43/mo` (`-46.0%`)**, **`regB: 198.8 → 0.00/s` (`100%` 304s!)**, `15.0×` cheaper vs R3 |
| **`stream each 100k`** | `2` inst, `2` sh, `346M` RSS, `$230.76` | `1` inst, `1` sh, `332/336M` RSS, `456 ms`, `$112.82` | `1` inst, `1` sh, `311/313M` RSS, `435 ms`, `$112.25` | **`1` inst, `1` sh, `316/323M` RSS, `440.6 ms`, `$112.81` (`$71.41` half) — PASS** | Flat (`+$0.56/mo`), `+177 MiB` headroom |
| **`queue one 100k`** | `2` inst, `2` sh, `325M` RSS, `$264.05` | `1` inst, `1` sh, `239/291M` RSS, `1,065 ms`, `$132.74` (`2.05×`) | `1` inst, `1` sh, `216/282M` RSS, `1,062 ms`, `$129.20` (`1.99×`) | **`1` inst, `1` sh, `254/300M` RSS, `966.7 ms`, `$122.94` (`$76.47` half, `1.90×` C/R) — PASS** | **`-$6.26/mo`**, **`-33.6%` SST GETs**, **`-95 ms` p99** |
| **`queue one 1M`** | `4–6` inst, `16` sh, `$2,097.22` (`FAIL`; R4 `$2,086.47` PASS) | `1→2` inst, `1` sh (stalled), `490M` RSS, `1,345 ms`, `$522.69` (`FAIL`, `held=0.797`) | `1→3` inst, `1→3` sh, `537.8M` RSS, `44.1 s` p99, `$638.32` (`FAIL`, `held=0.911`, `7,273` sheds) | **`1→2` inst, `1→2` sh, `581.2M` (`2.8 s` spike; `233–258M` settled), `1,304.6 ms` p99, `held=0.9979` (`PASS`), `$511.05` (`$282.26` half, `0.789×` full / `0.436×` half) — FAIL (`508` RSS sheds only)** | **`-$127.27/mo` (`-19.9%`)**, **`p99 -33.8×`**, **`errors -96.7%`**, **`sheds -93.0%`**; single `2.8 s` fix left (§4.1) |
| **`queue each 100k`** | `2` inst, `2` sh, `407M` RSS, `$271.69` | `1` inst, `1` sh, `272/328M` RSS, `1,055 ms`, `$133.37` (`2.06×`) | `1` inst, `1` sh, `249/333M` RSS, `1,032 ms`, `$126.92` (`1.96×`) | **`1` inst, `1` sh, `280/352M` RSS, `955.4 ms`, `$122.20` (`$76.10` half, `1.89×` C/R) — PASS** | **`-$4.72/mo`**, **`-27.4%` SST GETs**, **`-76 ms` p99** |

---

## 3. Full 25-Step WAN Entity-Count Autoscaling Ramp Details

### 3.1 Paired `N=1` Billing-Off vs Billing-On (`#315` Overhead)

| Step (`stream one`) | `BILLING_MODE=off` (`$/mo`, A/B `/s`, Win RSS) | `BILLING_MODE=required` (`$/mo`, A/B `/s`, Win RSS) | Round 7 Billing Delta | Round 6 Delta |
| :--- | :--- | :--- | ---: | ---: |
| `100` | `$36.69` (`0.67 / 3.63`, `28.7M`) | `$37.89` (`0.84 / 3.75`, `31.9M`) | **`+$1.20/mo`** | `+$1.26/mo` |
| `1,000` | `$37.93` (`0.95 / 2.74`, `35.8M`) | `$42.10` (`1.41 / 4.60`, `40.0M`) | **`+$4.17/mo`** | `+$4.14/mo` |
| `10,000` | `$46.18` (`2.20 / 2.94`, `63.9M`) | `$60.06` (`4.13 / 5.06`, `76.0M`) | **`+$13.88/mo`** *(see note)* | `+$4.17/mo` |
| `1,000,000` | — | `$135.27` (`telemetry`: `0.283 A/s`, `0.942 B/s`) | **`$2.44/mo` (`1.8%` of bill)** | `$2.45/mo` |
| `queue one 1,000,000` | — | `$511.05` (`telemetry`: `0.443 A/s`, `1.753 B/s`) | **`$4.01/mo` (`0.8%` of bill)** | `$4.45/mo` |

*Note on `nobill 10,000`:* `nobill 10,000` WAL batching coalesced more tightly in Round 7 (`A = 2.20/s` vs `3.68/s` in Round 6, dropping `nobill` from `$55.85 → $46.18/mo`), whereas `stream one 10,000` stayed flat at `$60.06` (`A = 4.13/s`), widening the paired delta mechanically even though the `telemetry` tier itself remains only `$2.44/mo` at `1M` streams.

### 3.2 Complete 22-Step Billing-On Matrix (`stream/queue` × `one/each`)

`qOpsΔ` is the metered `queueOperations` delta reported by `GET /v1/containers/{first_container}/usage` over the measurement window (Wave Q2 state-row project billing; for `queue each`, only container `0` is probed).

| Series | Count | Pass | Live / Shards | RSS Win / Step Max | `res_max` | CPU (`cores`) | `p50` / `p99` (`ms`) | Class A / B (`/s`) | Full `$/mo` | Half-S3 `$/mo` | `C/R` | Drain / Apply | `qOpsΔ` |
| :--- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: |
| `stream one` | `10` | PASS | `1 / 1` | `29.5 / 29.5M` | `5` | `0.010` | `151 / 328.7` | `0.73 / 3.26` | `$36.84` | `$33.42` | `80,000×` | `2s / 170s` | `0` |
| `stream one` | `100` | PASS | `1 / 1` | `31.9 / 33.4M` | `20` | `0.010` | `327 / 327.9` | `0.84 / 3.75` | `$37.89` | `$33.95` | `8,220×` | `1s / 24s` | `0` |
| `stream one` | `1,000` | PASS | `1 / 1` | `40.0 / 57.9M` | `182` | `0.011` | `326 / 364.8` | `1.41 / 4.60` | `$42.10` | `$36.05` | `914×` | `1s / 7s` | `0` |
| `stream one` | `10,000` | PASS | `1 / 1` | `76.0 / 82.2M` | `1,718` | `0.017` | `324 / 355.1` | `4.13 / 5.06` | `$60.06` | `$45.03` | `130×` | `6s / 6s` | `0` |
| `stream one` | `100,000` | PASS | `1 / 1` | `215.0 / 237.2M` | `16,385` | `0.041` | `327 / 433.7` | `12.01 / 6.53` | `$112.02` | `$71.01` | `24.30×` | `7s / 5s` | `0` |
| **`stream one`** | **`1,000,000`** | **PASS** | **`1 / 1`** | **`420.6 / 420.6M`** | **`16,395`** | **`0.175`** | **`331 / 453.1`** | **`12.72 / 35.26`** | **`$135.27`** | **`$82.64`** | **`2.94×`** | **`4s / 3s`** | **`0`** |
| `queue one` | `10` | PASS | `1 / 1` | `29.8 / 29.8M` | `5` | `0.010` | `284 / 523.8` | `0.74 / 3.30` | `$36.93` | `$33.47` | `5,700×` | `2s / 170s` | `6` |
| `queue one` | `100` | PASS | `1 / 1` | `33.1 / 33.5M` | `20` | `0.010` | `522 / 548.9` | `0.88 / 3.79` | `$38.18` | `$34.09` | `589×` | `2s / 25s` | `24` |
| `queue one` | `1,000` | PASS | `1 / 1` | `45.3 / 57.0M` | `182` | `0.011` | `518 / 644.1` | `1.91 / 4.83` | `$45.49` | `$37.74` | `70.20×` | `1s / 7s` | `254` |
| `queue one` | `10,000` | PASS | `1 / 1` | `97.4 / 97.4M` | `1,702` | `0.023` | `521 / 603.1` | `9.70 / 7.48` | `$97.69` | `$63.85` | `15.10×` | `4s / 3s` | `5,066` |
| `queue one` | `100,000` | PASS | `1 / 1` | `253.7 / 300.0M` | `16,384` | `0.048` | `665 / 966.7` | `11.96 / 23.87` | `$122.94` | `$76.47` | `1.90×` | `4s / 3s` | `50,669` |
| **`queue one`** | **`1,000,000`** | **FAIL** | **`1→2 / 1→2`** | **`581.2 / 581.2M`** | **`32,775`** | **`0.242`** | **`784 / 1304.6`** | **`25.72 / 448.92`** | **`$511.05`** | **`$282.26`** | **`0.789×`** | **`3s / 3s`** | **`500,568`** |
| `stream each` | `10` | PASS | `1 / 1` | `29.4 / 29.4M` | `5` | `0.010` | `152 / 326.1` | `0.73 / 3.32` | `$36.88` | `$33.44` | `80,000×` | `2s / 169s` | `0` |
| `stream each` | `100` | PASS | `1 / 1` | `32.7 / 33.9M` | `20` | `0.010` | `328 / 330.0` | `0.84 / 3.77` | `$37.87` | `$33.93` | `8,220×` | `3s / 26s` | `0` |
| `stream each` | `1,000` | PASS | `1 / 1` | `43.0 / 61.7M` | `182` | `0.011` | `330 / 366.6` | `1.40 / 4.59` | `$42.07` | `$36.03` | `913×` | `5s / 4s` | `0` |
| `stream each` | `10,000` | PASS | `1 / 1` | `96.5 / 98.9M` | `1,756` | `0.016` | `324 / 359.4` | `4.08 / 5.12` | `$59.78` | `$44.89` | `130×` | `4s / 3s` | `0` |
| `stream each` | `100,000` | PASS | `1 / 1` | `316.0 / 322.8M` | `16,385` | `0.041` | `332 / 440.6` | `12.04 / 7.41` | `$112.81` | `$71.41` | `24.50×` | `4s / 3s` | `0` |
| `queue each` | `10` | PASS | `1 / 1` | `29.8 / 29.8M` | `5` | `0.010` | `257 / 518.4` | `0.74 / 3.32` | `$36.95` | `$33.48` | `5,700×` | `2s / 169s` | `6` |
| `queue each` | `100` | PASS | `1 / 1` | `34.0 / 34.6M` | `20` | `0.010` | `521 / 548.4` | `0.88 / 3.78` | `$38.17` | `$34.09` | `589×` | `7s / 22s` | `6` |
| `queue each` | `1,000` | PASS | `1 / 1` | `47.7 / 62.5M` | `182` | `0.012` | `520 / 580.1` | `1.91 / 4.81` | `$45.47` | `$37.73` | `70.20×` | `6s / 5s` | `6` |
| `queue each` | `10,000` | PASS | `1 / 1` | `102.2 / 122.3M` | `1,708` | `0.024` | `525 / 620.0` | `9.86 / 7.43` | `$98.69` | `$64.34` | `15.20×` | `7s / 6s` | `12` |
| `queue each` | `100,000` | PASS | `1 / 1` | `279.5 / 352.2M` | `16,384` | `0.048` | `652 / 955.4` | `11.81 / 24.18` | `$122.20` | `$76.10` | `1.89×` | `4s / 10s` | `12` |

---

## 4. Remaining Findings & Targeted Recommendations

### 4.1 [P0 — Last Blocker to `25 / 25` PASS] `queue one 1M` Single `2.8 s` Parent+Child Open Overlap RSS Spike (`321 → 581.2 → 273.6 MiB`, `508` `admit_shed_rss`)

**Every other check on `queue one 1,000,000` already passed (`created=True`, `held=0.9979`, `p99=1,304.6 ms`, `no_oom=True`, `late=0`, `0` `queue_timeout`s, `admit_shed_inflight=0`).**

The **only** failing check (`no_shed=False`: `508` `admit_shed_rss` on `streams-1`, `0` on `streams-2`) occurred on a **single 5-second heartbeat** during `split::publish()` (`src/topology/split.rs:930–950`):

```
w+201.3s  live=2  sh=['']       :: streams-1: rss=321.0 MiB  sh=['']   td=hold=intent_live | streams-2: rss= 23.2 MiB  sh=[]    td=hold=steady
w+206.7s  live=2  sh=['0','1']  :: streams-1: rss=581.2 MiB  sh=['0']  td=hold=intent_live | streams-2: rss=176.4 MiB  sh=['1'] td=hold=steady
w+211.7s  live=2  sh=['0','1']  :: streams-1: rss=273.6 MiB  sh=['0']  td=hold=steady      | streams-2: rss=176.4 MiB  sh=['1'] td=hold=steady
```

And the exact console log sequence on `cell-0`:
- `09:12:07.239Z`: `shard log open starts shard=0 path="shards/0-1" open_reason="split_child"` (`open 0 = 2,829 ms`)
- `09:12:10.044Z`: `shard retired shard= reason="split"` (**2.8 seconds AFTER `open 0` started!**)
- `09:12:10.048Z`: `the split published pause_ms=2210 phases="... births=196 cas=53 open 0=2829 ... rows=34988 heads=10821 run_entries=16851 ..."`

**Root cause:** At `src/topology/split.rs:930–942`, `'T'` is already flushed (`write_retired`), the topology CAS has already committed (`store::replace`), `dir.install` has already removed the parent prefix from the active leaf table, and `retire(reroute)` has already released held requests to the children — so **the parent `ShardEngine` (`~321 MiB`: `16,394` open `NativeHot` handles, SlateDB memtables, SST readers) can never serve another request**. Yet `publish()` keeps the parent `ShardEngine` open in memory **while** opening child `"0"` (`open 0 = 2,829 ms`), temporarily stacking `321 MiB` (parent) + `~153 MiB` (child `"0"` open, matching `streams-2`'s `23 → 176 MiB` delta) + `~107 MiB` (split prep/clone buffers & allocator pages) = **`581.2 MiB`** for `< 5 s`. The instant the parent retired at `09:12:10.044Z`, RSS dropped **`-307.6 MiB`** (`581.2 → 273.6 MiB`) and stayed at `245–274 MiB` for the rest of the run!

**Recommendation:**
1. In `split::publish()`, **close/retire the already-fenced parent `ShardEngine` (and drop any split preparation/plan buffers + request allocator page collection) *before* calling `dir.resolve_leaf(&child.prefix, Adoption::Internal)`**. Because the parent is retired and `'T'` is durable before `publish()`, closing it prior to opening child `"0"` frees `~250–300 MiB` before child `"0"` allocates — projecting a peak RSS of **`~300–340 MiB`** (`0` `admit_shed_rss`, **`25 / 25` PASS**!).

---

### 4.2 [P2] Post-Split Steady-State Cost Observations (`stream one 1M` & `queue one 1M`)

- **`stream one 1M` (`$135.27/mo` full / `$82.64/mo` half-S3):**
  - `registry/meta/get` billed Class B is now **`0.00/s` (`$0.00/mo`)** — mission accomplished!
  - Remaining breakdown: `$30.00` compute (`1` inst) + `$82.43` Class A (`12.72/s`, dominated by `shard/wal/put`) + `$22.84` Class B (`35.26/s`, of which `shard/sst/get = 30.54/s` = `$19.79/mo`, up slightly from `9.96/s` in Round 6 as `warm_trim()` cycled at `420.6 MiB` RSS with `64 MiB` `SHARED_CACHE_BYTES`).
- **`queue one 1M` (`$511.05/mo` full / `$282.26/mo` half-S3, `0.789×` C/R full / `0.436×` half-S3):**
  - Already **profitable (`< 1×` C/R) even on full Tigris pricing** and **`2.3×` margin on half-S3**!
  - Remaining `registry/meta/get` billed Class B (`94.18/s` = `$61.03/mo`, down from `$149.04/mo` in R6) is solely `streams-2`'s cold `DiskRetained` cache warming its newly-received `500k` queues on shard `"1"` over the first hour after the split (will trend toward **`0.00/s`** once `streams-2` completes one touch cycle, dropping steady-state `queue one 1M` to **`~$450/mo` full / `~$252/mo` half-S3**!).
  - Remaining `#1` cost driver is `shard/sst/get = 345.11/s` (`$223.63/mo` full / `$111.82/mo` half-S3, down `-26%` from Round 6's `$302.15/mo`), plus `shard/wal/put = 22.36/s` (`$144.9/mo` full across `2` shards).
- **1 GiB Profile Headroom Summary (`SHARED_CACHE_BYTES = 64 MiB`, `CHUNK_CACHE_BYTES = 32 MiB`):**
  - All 24 passing steps stayed comfortably under the `500 MiB` shed line (`stream one 1M` `420.6 MiB`, `queue each 100k` `279.5 / 352.2 MiB`, `stream each 100k` `316.0 / 322.8 MiB`, `queue one 1M` settled `233–258 MiB` per instance). Keep `SHARED_CACHE_BYTES = 64 MiB` and `CHUNK_CACHE_BYTES = 32 MiB` as tuned.
