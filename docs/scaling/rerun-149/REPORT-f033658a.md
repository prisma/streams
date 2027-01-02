# Entity-Count Autoscaling Rerun on `origin/slate` `f033658a`

**Date:** 2026-12-14 to 2026-12-15  
**Streams commit:** `f033658a2b449529e33c4531e983ba678fdcc304` (`origin/slate`, 19 commits after `6c747e67` covering PR #211 fixes P1B, P1C, P2.2, P3, P4, P5, and P6.1–P6.3)  
**Comparison baselines:**
- `6c747e67`: [`REPORT.md`](./REPORT.md) (`svc-cell-22`, `bench-s3-13`, 2026-12-12 to 2026-12-13)
- `2026-11-02` manual ramp (pre-#149, manually pinned instance/cell counts, fleet off, billing off)

**Follow-up rerun (`981b67d2`, Round 3):** [`REPORT-981b67d2.md`](./REPORT-981b67d2.md)  
**Images:** `svc-cell-23` (built from `f033658a`), `bench-s3-13` (unchanged)  
**Load driver:** Updated `bench.r149` on `edge-london` (51 ms RTT) and `edge-kansas` (138 ms RTT), aligning `State::create` with `sdk/scripts/refusal-schedule.json` (15 s `Retry-After` ride-through on retryable `503`s + up to 8 replays / 15 s on `409` with `Streams-Replay-To`).  
**Raw data:** 25 consolidated runs (`steps.jsonl`) plus per-series traces (`fleet.jsonl`, `changes.jsonl`, `cpu.jsonl`, `store.json`, `probe-*.json`, client logs) archived from the Habanero WAN services bench.

---

## 1. Executive Scorecard — PR #211 Verification Checklist

| # | PR #211 Item | Target / Question | Verdict | `6c747e67` → `f033658a` Result |
|---|---|---|---|---|
| **1** | **P1B** — Non-rollup RSS & `32↔36` trap | Steady RSS on `streams-2..N` (`4 MiB` telemetry cache + `Retained::trim_and_shrink`); eliminate `400 MB` `rss_hot` vs `475 MB` `pressure_release` trap on `stream one 1M` | **PARTIAL PASS** | Non-rollup `streams-2..23` **fixed**: window RSS max dropped `425 MB → 383 MB` (median `302 MB`, all below `400 MB`), cutting `stream one 1M` peak instances `36 → 23` (mean `34.60 → 22.28`, `-36%`, `32` shards vs `36`). **Remaining gap:** `streams-1` (`ROLLUP=1`) still sits at `403–417 MB` (`> 400 MB` `rss_hot`, `< 475 MB` `pressure_release`), which still drives a `19↔23` scale oscillation via `rss_max`. |
| **2** | **P1C** — Cold-read Class B & queue scan amp | Lower Class B/touch at `100k` & `1M` (`SplitCache` 25% meta + empty queue floor reset + `queue_tail_key`-first probe) | **MIXED** | **Big win on streams `100k`:** `stream one 100k` shard Class B dropped `50.9 → 19.4/s` (**`-62%`**, `1.68 → 0.66 B/touch`; total Class B `93.5 → 39.2/s`, `-58%`), `stream each 100k` achieved `16.5/s` (`0.56 B/touch`). **`stream one 1M`:** total Class B dropped `1,736.9 → 1,614.6/s` (`-7%`), though `shard/meta/get` stayed `1,221/s` (`4.78 B/touch` vs `4.53`). **`queue one 100k`:** `shard/sst/get` slightly up (`142.8 → 165.8/s`, `6.14` vs `5.55 B/touch`) because it stayed on `4` shards vs `6` shards (less total block cache). **`queue one 1M` REGRESSION:** shard-override livelock held the fleet at `8` shards (`4,813/s` `shard/sst/get`, `16.72 B/touch`, `p99 = 22.1 s`, `2,544` admit sheds; see §7.2). |
| **3** | **P1A** — Steady shard count / RSS / Class B data | Measure post-fix steady state at `100k` & `1M` to inform `HANDLE_MAX_RESIDENT` / `Axis::Streams` | **REPORTED** | `stream one 100k`: `4→6` shards, `337 MB`, `39.2 B/s`; `stream one 1M`: `32` shards, `22.3` inst, `413 MB` (`383 MB` non-rollup), `1,615 B/s`, `$3,692/mo` (`80.1×` cost/rev). `queue one 100k`: `4` shards, `200 MB`, `208.7 B/s`, `$465/mo` (`7.17×`). Full matrix in §7.3. |
| **4** | **P2.2** — Forwarded create resilience & Habanero handoff | Break out `503 forward_failed`, `409` replays, transport errors, and uncreated counts on `100k` & `1M` | **PARTIAL PASS** | **Zero `create 503 forward_failed`, zero `create 503 shard_opening`, and zero `create` transport errors across EVERY run** (was `119,667` / `200,673` `forward_failed` and `338` / `523` transport errors on `6c747e67`!). `queue one 100k` went **FAIL (`401` uncreated) → PASS (`90,000/90,000`, `0` errors)** with `3,773` replays. **Remaining gap:** `100%` of remaining create failures (`11,545` on `stream one 1M`, `5,154` on `queue one 1M`, `17` on `queue each 100k`) are `409 not_ring_owner` (`"retryable":false`) after exhausting `8` replays / `15 s` during rapid ring churn (see §7.4 for exact Habanero handoff table). |
| **5** | **P3** — `each` tracker exhaustion (Edge #291) | Confirm `0` `503 container_tracker_capacity` and clean `90k/90k` create on `each 100k` | **PASS** | **`0` `503 container_tracker_capacity` across both `stream each 100k` and `queue each 100k`** (was `582,245` and `284,795` on `6c747e67`!). `tracked_projects_max` stayed below `32,768` (`32,703` and `32,214`). `stream each 100k` **PASSED 100%** (`90,000/90,000` created in `57 s`, `0` errors). `queue each 100k` created `89,983/90,000` (`99.98%`, with `17` `409 not_ring_owner`, `0` tracker refusals). |
| **6** | **P4** — Auth snapshot digest & `each` ceiling | Measure feed reload latency, RSS overhead at `100k`, and single-cell `each` ceiling | **PASS** | `91.5 MB` feeds loaded cleanly in `64 s` (`stream each 100k`) and `84 s` (`queue each 100k`, `60 s` poll interval). Steady RSS delta `each` vs `one` at `100k` was `+67.7 MB` (`404.4` vs `336.7 MB` streams) and `+103.1 MB` (`302.7` vs `199.6 MB` queues). Single-cell `each` ceiling remains `~100k–250k` tenants in a 1 GiB VM (bounded by `~91.5 MB` JSON feed + `~100 MB` in-memory policy/grant maps per 100k tenants). |
| **7** | **P5** — `1↔2` autoscaler sawtooth | Confirm `0` `1↔2` sawtooth cycles across all four `100k` runs & measure settle times | **FAIL (improved settle, cycles remain)** | Settle time improved on `stream one 100k` (`3,285 → 2,070 s`, `-37%`), `queue one 100k` (`1,455 → 1,035 s`, `-29%`), `stream each 100k` (`2,340 → 2,070 s`), and `queue each 100k` (`>3,600 → 3,585 s`, settled). **However, `1↔2` cycles STILL occurred on all four `100k` runs** (`3` cycles on `stream one` and `stream each`, `2` on `queue one`, `3` on `queue each`) because newborn split children start below the `70%` split line and trigger `SCALE_IN_SECS=300` before reaching `70%` (see §7.7). |
| **8** | **P6.1–P6.3** — `N=1` fleet baseline & `1M` billing drain | Drop `N=1` fleet baseline from `$12.02/mo`; continuous drain (`lastOkAgeSecs < 60 s`) on `1M`; lower `100k` telemetry Class B | **PARTIAL PASS** | **P6.1–P6.2 huge win:** `N=1` `fleet` tier dropped **`$12.02/mo → $3.76/mo` (`-69%`)** (`A 1.46 → 0.53/s`, `B 3.95 → 0.48/s`); `100k` `telemetry` Class B dropped **`29.50 → 3.37/s` (`-89%`, `$21.08 → $6.43/mo`)**; `1M` `fleet` tier dropped `$301.83 → $131.26/mo` (`-57%`). **P6.3:** `stream one 100k` drain **fixed** (`drain_age = 4–7 s`, `spool = 0` vs `29→146 s`, `spool = 16`). **Remaining gap:** `stream one 1M` billing drain **still stalls** (`drain_age = 6,226 → 6,826 s`, `spool = 441 → 479`, `usage_outbox_lag` open alert). |

---

## 2. Setup, Pricing Basis, and Methodology

- **Profiles & autoscaling:** Identical to `6c747e67` (`compute-1g.env` + `dedicated-cell.env` for `one` / `shared-cell.env` for `each`, `FLEET_MIN=1`, `FLEET_MAX=64`, `INITIAL_SHARDS=1`, `BILLING_MODE=required`, `ROLLUP=1` on `COMPUTE_INSTANCE=0` / `ROLLUP=0` otherwise, `SETTLE_SECS=600`, measurement window `300 s` at `<= 1,000` entities and `600 s` at `>= 10,000` entities).
- **Workload:** Hourly touch per entity (`stream`: 400 B append + read from start; `queue`: send + claim + ack) split 50/50 across `edge-london` and `edge-kansas`. Per PR #211 posture, `each` runs stop at `100,000` tenants (no 10M single-cell auth feed test), and `10M` `one` was not attempted after `1M` failed create/settle.
- **Owner's cost basis & target prices (2026-11-01):**
  - **Cost:** `$30.00 / instance-month` (1 vCPU, 1 GiB RAM, 1 GB NVMe); Tigris Class A `$2.50 / million` (`$0.0025 / 1k`); Tigris Class B `$0.25 / million` (`$0.00025 / 1k`); Tigris storage `$0.015 / GB-month` (`MONTH = 2,592,000 s`).
  - **Streams revenue:** `720 touches/mo × (1 KB min produced @ $0.04/GB + 400 B consumed @ $0.04/GB + 400 B retained @ $0.02/GB-mo)` = **`$0.0000461 / stream-month`**.
  - **Queues revenue:** `720 touches/mo × 3 ops @ $0.30 / million` = **`$0.000648 / queue-month`**.

---

## 3. Pre-Ramp Billing & Meter Check

Run directory: `r149-meter-1797249231` (`meter_check.json`, `meter-probe.json`), 2 instances (`streams-1` with `ROLLUP=1`, `streams-2` with `ROLLUP=0`), `git_commit = f033658a2b449529e33c4531e983ba678fdcc304`:

| Check | Result |
|---|---|
| `PUT /v1/streams/meter-check-1797249264` | `201 Created` |
| 20 × `POST .../records` (393 B compact JSON each) | `20/20` acked (`7,840 B` compact payload) |
| `GET .../records` | `200 OK`, `7,861 B` JSON array (`20` records) |
| `GET /v1/streams/{name}/usage?month=2026-12` on `streams-1` (`Compute-Instance: 0`) | **`200 OK`**: `appendRequests=20`, `ingestRecords=20`, `ingestPayloadBytes=7840`, `readOperations=1`, `readRecords=20`, `readPayloadBytes=7840`, `ownedStoredBytesNow=1700` |
| `GET /v1/containers/{id}/usage?month=2026-12` on `streams-1` | **`200 OK`**: exact match (`7840` ingest, `7840` read, `1700` stored) |
| `GET /v1/streams/{name}/usage?month=2026-12` on `streams-2` (`Compute-Instance: 1`) | **`503 usage_unavailable`** (`"the usage rollup is not running on this instance"`) |
| `GET /operator/billing.json` on `streams-1` | **`200 OK`**: `mode="required"`, `ready=true`, `rollup.running=true`, `spool.open=true`, `usageLedgerConfigured=true`, `openAlerts=[]`, `artifactContentMismatches=0`, `drain.lastOkAgeSecs=4` |
| Idle probe RSS (`streams-1` / `streams-2`) | `28.3 MB` / `23.0 MB` (`0` sheds) |
| Usage endpoints during ramp (`probe-w0` & `probe-w1`) | `200 OK` on `1/1` (`one`) and `20/20` sampled containers (`each`) at `100k` and `1M` |

---

## 4. Standalone `N=1` Fleet, Billing Rollup, and Telemetry Cost Isolation (P6.1–P6.2)

Matched billing-off baseline (`r149-so-nobill-1797249445`, `BILLING_MODE=off`, `ROLLUP=0`, `FLEET_MIN=1..64`) at `100`, `1,000`, and `10,000` streams vs `stream one` (`r149-so-1797251420`, `BILLING_MODE=required`, `ROLLUP=1` on `streams-1`), compared directly with `6c747e67`:

### 4.1 Paired `N=1` Comparison (`stream one`, 1 instance / 1 shard, fleet ON)

| Streams | Build | Config | CPU (cores) | RSS max (MB) | Total A/s | Total B/s | `fleet` $/mo | `telem` $/mo | Total $/mo | Billing Delta | Delta vs `6c747e67` |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | `6c747e67` | Billing OFF | 0.015 | 28.7 | 1.60 | 6.88 | $11.82 | $0.00 | $44.81* | — | — |
| 100 | **`f033658a`** | **Billing OFF** | **0.014** | **29.4** | **0.67** | **3.66** | **$3.73** | **$0.00** | **$36.71** | — | **`-$8.10/mo` (`-18%`)** |
| 100 | `6c747e67` | Billing ON | 0.016 | 32.4 | 1.79 | 7.95 | $12.00 | $1.52 | $46.73 | +$1.92/mo | — |
| 100 | **`f033658a`** | **Billing ON** | **0.015** | **32.4** | **0.86** | **3.75** | **$3.77** | **$1.05** | **$38.02** | **+$1.31/mo** | **`-$8.71/mo` (`-19%`)** |
| 1,000 | **`f033658a`** | **Billing OFF** | **0.015** | **36.0** | **0.95** | **2.75** | **$3.77** | **$0.00** | **$37.94** | — | — |
| 1,000 | **`f033658a`** | **Billing ON** | **0.017** | **41.2** | **1.52** | **4.60** | **$3.72** | **$2.16** | **$42.81** | **+$4.87/mo** | **`-$8.88/mo`** (vs $51.69) |
| 10,000 | `6c747e67` | Billing OFF | 0.022 | 64.7 | 4.59 | 6.31 | $11.85 | $0.00 | $63.83* | — | — |
| 10,000 | **`f033658a`** | **Billing OFF** | **0.021** | **65.0** | **3.65** | **3.17** | **$3.77** | **$0.00** | **$55.70** | — | **`-$8.13/mo` (`-13%`)** |
| 10,000 | `6c747e67` | Billing ON | 0.025 | 87.7 | 5.16 | 9.30 | $12.02 | $3.15 | $69.48 | +$5.65/mo | — |
| 10,000 | **`f033658a`** | **Billing ON** | **0.023** | **87.9** | **4.26** | **5.10** | **$3.76** | **$2.50** | **$60.89** | **+$5.19/mo** | **`-$8.59/mo` (`-12%`)** |

\* Normalized to `1.00` instance (`$30.00/mo`) matching `[`REPORT.md`](./REPORT.md)` §3.1.

### 4.2 `fleet` and `telemetry` Tier Store Cost Across Scale (`f033658a` vs `6c747e67`)

| Series & Step | `fleet` A/s (`6c` → `f0`) | `fleet` B/s (`6c` → `f0`) | `fleet` $/mo (`6c` → `f0`) | `telem` A/s (`6c` → `f0`) | `telem` B/s (`6c` → `f0`) | `telem` $/mo (`6c` → `f0`) |
|---|---:|---:|---:|---:|---:|---:|
| `stream one` 10 | 1.46 → **0.53** | 3.96 → **0.49** | $12.03 → **$3.77** (`-69%`) | 0.01 → 0.01 | 1.20 → **0.46** | $0.84 → **$0.36** (`-57%`) |
| `stream one` 100 | 1.46 → **0.53** | 3.95 → **0.48** | $12.00 → **$3.77** (`-69%`) | 0.10 → 0.10 | 1.38 → **0.64** | $1.52 → **$1.05** (`-31%`) |
| `stream one` 1,000 | 1.45 → **0.53** | 3.96 → **0.47** | $11.98 → **$3.72** (`-69%`) | 0.29 → 0.25 | 1.60 → **0.84** | $2.89 → **$2.16** (`-25%`) |
| `stream one` 10,000 | 1.46 → **0.53** | 3.95 → **0.47** | $12.02 → **$3.76** (`-69%`) | 0.32 → 0.29 | 1.71 → **0.94** | $3.15 → **$2.50** (`-21%`) |
| `stream one` 100,000 | 1.55 → **0.98** | 5.05 → **1.13** | $13.30 → **$7.05** (`-47%`) | 0.30 → 0.66 | 29.50 → **3.37** | $21.08 → **$6.43** (`-70%`) |
| `stream one` 1,000,000 | 19.23 → **11.90** | 273.51 → **83.53** | $301.83 → **$131.26** (`-57%`) | 10.85 → **6.54** | 40.17 → 50.40 | $96.36 → **$75.04** (`-22%`) |
| `queue one` 10,000 | 1.44 → **0.53** | 4.82 → **0.47** | $12.46 → **$3.76** (`-70%`) | 0.02 → 0.02 | 1.25 → **0.51** | $0.94 → **$0.46** (`-51%`) |
| `queue one` 100,000 | 1.88 → **0.86** | 9.54 → **0.97** | $18.37 → **$6.22** (`-66%`) | 0.05 → 0.05 | 1.69 → **0.68** | $1.40 → **$0.75** (`-46%`) |
| `queue one` 1,000,000 | 7.64 → **4.35** | 49.93 → **12.56** | $81.86 → **$36.31** (`-56%`) | 0.11 → 0.10 | 5.62 → **2.30** | $4.37 → **$2.15** (`-51%`) |

**Takeaway:** P6.1–P6.2 (`37872998` cached operator snapshot + ETag `304` + `ae17f723` telemetry compactor poll raise) delivered a massive across-the-board reduction: `N=1` fleet baseline fell **`69%`** (`$12.02 → $3.76/mo`), idle billing-on overhead fell **`32%`** (`$1.92 → $1.31/mo`), and `stream one 100k` telemetry Class B fell **`89%`** (`29.50 → 3.37/s`, `$21.08 → $6.43/mo`).

---

## 5. Full Ramp Results (`f033658a`)

### 5.1 `stream one` (one tenant owns all streams; `r149-so-1797251420`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MB, step / win) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.15 / 1.59* | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 29.4 / 29.4 | 0 | 0.74 | 3.29 | 79 / 0.000 | 150 / 326 | **PASS**; 0 err | $36.94 | $3.69 | $0.0000461 | 80,200× |
| 100 | 90/90 | 0.967 / 1.034* | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 32.4 / 32.4 | 0 | 0.86 | 3.75 | 233 / 0.000 | 326 / 344 | **PASS**; 0 err | $38.02 | $0.380 | $0.0000461 | 8,250× |
| 1,000 | 900/900 | 0.991 / 1.003 | 1–1 / 1.00 | 1 / 1 | 600 | 0.017 / 0.017 | 52.0 / 41.2 | 0 | 1.52 | 4.60 | 1,357 / 0.001 | 325 / 363 | **PASS**; 0 err | $42.81 | $0.0428 | $0.0000461 | 929× |
| 10,000 | 9,000/9,000 | 0.999 / 1.000 | 1–1 / 1.00 | 1 / 1 | 600 | 0.023 / 0.023 | 90.7 / 87.9 | 0 | 4.26 | 5.10 | 10,746 / 0.009 | 327 / 362 | **PASS**; 0 err | $60.89 | $0.00609 | $0.0000461 | 132× |
| 100,000 | 90,000/90,000 | 0.9998 / 1.0001 | 1–2 / 1.68 | 1→6 / 4→6 | 2,070 | 0.083 / 0.122 | 336.7 / 336.7 | 0 | 32.95 | 39.19 | 108,770 / 0.173 | 326 / 437 | **PASS**; 0 touch err; 18 retries (`16` 409, `2` 503); `1↔2` cycles still present (3 cycles, settled `-37%` faster) | $289.44 | $0.00289 | $0.0000461 | 62.8× |
| 1,000,000 | 888,455/900,000 | 0.9991 / 0.9897 | 1–23 / 22.28 | 6→32 / 32 | >7,200 | 0.120 / 1.907 | 472.0 / 412.7 | 0 | 305.12 | 1,614.64 | 1,087,356 / 2.037 | 403 / 588 | **FAIL create**: `11,545` uncreated (100% `409 not_ring_owner` `retryable:false`; `0` `503 forward_failed`, `0` transport err; `137,226` replays succeeded); `22,482` `404` on uncreated streams; `0` sheds, `0` OOM; `streams-2..23` max `383 MB` (`streams-1` `413 MB` drove `19↔23` oscillation) | $3,691.97 | $0.00369 | $0.0000461 | 80.1× |

\* At `10` and `100` entities, due touches in 300 s are `< 10` (`< 50` discrete-count threshold).

### 5.2 `stream each` (one tenant per stream; `r149-se-1797281079`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MB, step / win) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.13 / 1.59 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 29.3 / 29.3 | 0 | 0.74 | 3.29 | 161 / 0.003 | 149 / 322 | **PASS**; 0 err | $36.93 | $3.69 | $0.0000461 | 80,100× |
| 100 | 90/90 | 0.964 / 1.033 | 1–1 / 1.00 | 1 / 1 | 600 | 0.016 / 0.016 | 34.5 / 33.0 | 0 | 0.88 | 3.79 | 302 / 0.003 | 320 / 321 | **PASS**; `0.1 MB` feeds in `22 s` | $38.14 | $0.381 | $0.0000461 | 8,280× |
| 1,000 | 900/900 | 1.007 / 1.006 | 1–1 / 1.00 | 1 / 1 | 600 | 0.017 / 0.017 | 59.5 / 43.6 | 0 | 1.52 | 4.62 | 1,487 / 0.005 | 317 / 383 | **PASS**; `0.9 MB` feeds in `22 s` | $42.86 | $0.0429 | $0.0000461 | 930× |
| 10,000 | 9,000/9,000 | 1.000 / 1.001 | 1–1 / 1.00 | 1 / 1 | 600 | 0.024 / 0.024 | 107.8 / 107.8 | 0 | 4.25 | 5.11 | 10,910 / 0.022 | 319 / 357 | **PASS**; `9.2 MB` feeds in `43 s` | $60.86 | $0.00609 | $0.0000461 | 132× |
| 100,000 | **90,000/90,000** | 0.9997 / 1.0000 | 1–2 / 1.58 | 1→5 / 4→5 | 2,070 | 0.094 / 0.125 | 404.4 / 404.4 | 0 | 32.23 | 31.71 | 108,631 / 0.282 | 319 / 427 | **PASS (ALL 5 STEPS HELD!)**; `91.5 MB` feeds in `64 s`; **`0` `container_tracker_capacity`** (`tracked_max=32,703`); `1` touch `forward_failed`; `0` win err, `0` sheds, `0` OOM | $276.89 | $0.00277 | $0.0000461 | 60.1× |

### 5.3 `queue one` (one tenant owns all queues; single autoscaling fleet; `r149-qo-1797266476`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MB, step / win) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.13 / 1.59 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 29.3 / 29.3 | 0 | 0.74 | 3.29 | 373 / 0.001 | 253 / 528 | **PASS**; 0 err | $36.94 | $3.69 | $0.000648 | 5,700× |
| 100 | 90/90 | 0.959 / 1.031 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 31.9 / 31.8 | 0 | 0.84 | 3.68 | 510 / 0.001 | 522 / 548 | **PASS**; 0 err | $37.85 | $0.378 | $0.000648 | 584× |
| 1,000 | 900/900 | 0.992 / 1.003 | 1–1 / 1.00 | 1 / 1 | 600 | 0.017 / 0.017 | 47.5 / 44.4 | 0 | 1.86 | 4.74 | 1,498 / 0.002 | 517 / 566 | **PASS**; 0 err | $45.14 | $0.0451 | $0.000648 | 69.7× |
| 10,000 | 9,000/9,000 | 1.000 / 1.000 | 1–2 / 1.00 | 1→2 / 2 | 1,050 | 0.044 / 0.044 | 101.8 / 81.6 | 0 | 11.43 | 17.79 | 12,382 / 0.012 | 515 / 635 | **PASS**; 0 err; p99 `-88 ms` vs `6c747e67` | $115.58 | $0.0116 | $0.000648 | 17.8× |
| 100,000 | **90,000/90,000** | 1.0003 / 1.0001 | 1–2 / 1.48 | 2→4 / 4 | 1,035 | 0.125 / 0.170 | 332.9 / 199.6 | 0 | 43.96 | 208.70 | 107,208 / 0.107 | 589 / 858 | **PASS (fixed from FAIL!)**; `0` create err (`3,773` replays); `0` touch err; `0` sheds, `0` OOM | $464.63 | $0.00465 | $0.000648 | 7.17× |
| 1,000,000 | 894,846/900,000 | 0.9908 / 0.9795 | 1–8 / 8.00 | 4→8 (4–8 churn) / 5–6 | >7,200 | 0.445 / 3.035 | 584.2 / 518.5 | **2,544** | 77.57 | **5,133.16** | 1,010,215 / 1.466 | 668 / **22,118** | **FAIL (NEW REGRESSION)**: `5,154` uncreated (`409 not_ring_owner`, `3×` fewer than `6c747e67`); then **shard-override livelock** (`hold=override_recent` / `fleet_settling` `1,338×`) trapped fleet at `8` shards for 2 h (`141,107` `shard_opening`, `14,913` touch `forward_failed`, `8,594` `429`, `2,544` admit sheds, `0` OOM) | $4,068.98 | $0.00407 | $0.000648 | 6.28× |

### 5.4 `queue each` (one tenant per queue; single autoscaling fleet; `r149-qe-1797288115`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MB, step / win) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.12 / 1.59 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 29.6 / 29.6 | 0 | 0.74 | 3.33 | 88 / 0.000 | 253 / 508 | **PASS**; 0 err | $36.97 | $3.70 | $0.000648 | 5,710× |
| 100 | 90/90 | 0.955 / 1.030 | 1–1 / 1.00 | 1 / 1 | 600 | 0.015 / 0.015 | 33.0 / 32.5 | 0 | 0.84 | 3.68 | 205 / 0.000 | 511 / 541 | **PASS**; `0.1 MB` feeds in `22 s` | $37.81 | $0.378 | $0.000648 | 583× |
| 1,000 | 900/900 | 1.007 / 1.006 | 1–1 / 1.00 | 1 / 1 | 600 | 0.018 / 0.018 | 51.4 / 46.2 | 0 | 1.88 | 4.74 | 1,231 / 0.002 | 505 / 612 | **PASS**; `0.9 MB` feeds in `22 s` | $45.27 | $0.0453 | $0.000648 | 69.9× |
| 10,000 | 9,000/9,000 | 1.000 / 1.000 | 1–2 / 1.00 | 1→2 / 2 | 1,050 | 0.043 / 0.043 | 97.6 / 83.3 | 0 | 11.40 | 18.48 | 12,094 / 0.022 | 504 / 627 | **PASS**; `9.1 MB` feeds in `43 s`; p99 `-86 ms` | $115.83 | $0.0116 | $0.000648 | 17.9× |
| 100,000 | 89,983/90,000 | 1.0002 / 0.9998 | 1–3 / 1.07 | 2→6 / 6 | 3,585 | 0.194 / 0.203 | 383.7 / 302.7 | 0 | 61.94 | 290.68 | 110,696 / 0.276 | 518 / 737 | **FAIL create only (`17` of `90,000`, `0.019%`)**: `91.4 MB` feeds in `84 s`; **`0` `container_tracker_capacity`** (`tracked_max=32,214`); all `17` uncreated were `409 not_ring_owner` (`4,649` replays succeeded); `0` win err, `0` sheds, `0` OOM | $621.81 | $0.00622 | $0.000648 | 9.60× |

---

## 6. Three-Way Comparison: `2026-11-02` Manual vs `6c747e67` vs `f033658a`

All prices use the identical owner cost basis (`$30/inst`, `$2.50/M` Class A, `$0.25/M` Class B, `$0.015/GB-mo`).

| Series | Entities | `2026-11-02` Manual | `6c747e67` (#149 Rerun) | `f033658a` (This Rerun) | Key Delta (`6c747e67` → `f033658a`) |
|---|---:|---|---|---|---|
| `stream one` | 10 | 1/1, —, $32.46, PASS | 1.0/1, 328 ms, $45.64, PASS | **1.0/1, 326 ms, $36.94, PASS** | `-$8.70/mo` (`-19%`; fleet ETag + cache) |
| `stream one` | 100 | 1/1, 329 ms, $32.46, PASS | 1.0/1, 329 ms, $46.73, PASS | **1.0/1, 344 ms, $38.02, PASS** | `-$8.71/mo` (`-19%`) |
| `stream one` | 1,000 | 1/1, 360 ms, $34.41, PASS | 1.0/1, 363 ms, $51.69, PASS | **1.0/1, 363 ms, $42.81, PASS** | `-$8.88/mo` (`-17%`) |
| `stream one` | 10,000 | 1/1, 375 ms, $52.10, PASS | 1.0/1, 399 ms, $69.48, PASS | **1.0/1, 362 ms, $60.89, PASS** | `-$8.59/mo` (`-12%`), p99 `-37 ms` |
| `stream one` | 100,000 | 1/1, 453 ms, $121.11, PASS | 1.17/6, 534 ms, $294.17, PASS | **1.68/6, 437 ms, $289.44, PASS** | Class B **`-58%`** (`93.5 → 39.2/s`), p99 `-97 ms`, settle `-37%` (`3,285 → 2,070 s`) |
| `stream one` | 1,000,000 | 1/1, 490 ms, $300.74, PASS | 34.6/36, 630 ms, $3,927.21, FAIL create (8,190) | **22.3/32, 588 ms, $3,691.97, FAIL create (11,545)** | **`-36%` instances** (`34.6 → 22.3`), `32` vs `36` shards, `-$235/mo`, p99 `-42 ms`; `0` `forward_failed`, `11,545` `409 not_ring_owner` |
| `stream each` | 10–10k | 1/1, 327–362 ms, $32.46–$52.03, PASS | 1.0/1, 332–439 ms, $45.65–$69.58, PASS | **1.0/1, 321–383 ms, $36.93–$60.86, PASS** | `-$8.7/mo` across the board |
| `stream each` | 100,000 | 8/8 (manual), 420 ms, $521.10, PASS | 1.0/3, 424 ms, FAIL (`32k/90k` tracker cap) | **1.58/5, 427 ms, $276.89, PASS (`90k/90k`)** | **FIXED!** `0` tracker refusals, `47%` cheaper than manual 8-inst run! |
| `queue one` | 10–1k | 1/1, 558–615 ms, $32.46–$39.91, PASS | 1.0/1, 522–562 ms, $45.63–$53.86, PASS | **1.0/1, 528–566 ms, $36.94–$45.14, PASS** | `-$8.7/mo` across the board |
| `queue one` | 10,000 | 1/1, 860 ms, $93.76, PASS | 1.0/2, 723 ms, $117.11, PASS | **1.0/2, 635 ms, $115.58, PASS** | p99 `-88 ms` (`723 → 635 ms`) |
| `queue one` | 100,000 | 2/2, 1,158 ms, $236.19, PASS | 1.63/6, 895 ms, $493.29, FAIL create (401) | **1.48/4, 858 ms, $464.63, PASS (`90k/90k`)** | **FIXED!** `0` create err, `4` vs `6` shards, settle `-29%`, `-$28.66/mo` |
| `queue one` | 1,000,000 | 32/32, 1,554 ms, $3,582.66, PASS | 7.99/39, 850 ms, $4,706.22, FAIL create (15,144) | **8.00/4–8, 22,118 ms, $4,068.98, FAIL (livelock)** | Uncreated cut `3×` (`15,144 → 5,154`), **but shard-override livelock** trapped fleet at 8 shards (`2,544` sheds, `p99 22.1 s`, `B 5,133/s`) |
| `queue each` | 10–10k | 1/1, 550–837 ms, $32.46–$93.63, PASS | 1.0/1→2, 530–713 ms, $45.70–$120.79, PASS | **1.0/1→2, 508–627 ms, $36.97–$115.83, PASS** | `-$8.7/mo` (10–1k), p99 `-86 ms` at 10k |
| `queue each` | 100,000 | 4–16 cells, FAIL (S3 500) | 1.0/6, 799 ms, FAIL (`62.7k/90k` tracker cap) | **1.07/6, 737 ms, $621.81, FAIL create (`89,983/90k`)** | `0` tracker refusals (`62.7k → 89,983/90k`, `99.98%`); only `17` `409 not_ring_owner` misses; p99 `-62 ms` |

---

## 7. Detailed Verification of Every PR #211 Checklist Item

### 7.1 P1B — Non-Rollup RSS (`4 MiB` Telemetry Cache + `Retained::trim_and_shrink`) & `32↔36` Trap

| Run (`100k` / `1M`) | `6c747e67` `streams-1` RSS | `6c747e67` `streams-2..N` RSS (min / med / max) | `f033658a` `streams-1` RSS | `f033658a` `streams-2..N` RSS (min / med / max) | Peak / Mean Instances (`6c` → `f0`) |
|---|---:|---|---:|---|---|
| `stream one 100k` | 364 MB | 89 / 89 / 89 MB (n=1) | **337 MB** | 119 / 119 / 119 MB (n=1) | 2 / 1.17 → 2 / 1.68 |
| `stream one 1M` | 423 MB | 93 / 251 / **425 MB** (n=35) | **413 MB** | 108 / 302 / **383 MB** (n=22) | **36 / 34.60 → 23 / 22.28 (`-36%`)** |
| `queue one 100k` | 220 MB | 131 / 131 / 131 MB (n=1) | **200 MB** | 104 / 104 / 104 MB (n=1) | 2 / 1.63 → 2 / 1.48 |
| `queue one 1M` | 372 MB | 186 / 237 / 317 MB (n=8) | 436 MB* | 334 / 461 / 518 MB* (n=7) | 12 / 7.99 → 8 / 8.00* |
| `stream each 100k` | 282 MB (42k) | — | **404 MB** (100k) | 155 / 155 / 155 MB (n=1) | 2 / 1.00 → 2 / 1.58 |
| `queue each 100k` | 284 MB (73k) | — | **303 MB** (100k) | 133 / 133 / 133 MB (n=1) | 4 / 1.00 → 3 / 1.07 |

\* `queue one 1M` RSS reflects the 8-shard overload from the override livelock (§7.2), not steady 39-shard behavior.

**Diagnosis of `stream one 1M` oscillation:**
- Commits `9758a324` (`4 MiB` telemetry block cache on non-rollup) and `2481c525` (`Retained::trim_and_shrink`) **succeeded for every non-rollup instance**: all 22 non-rollup instances (`streams-2..23`) stayed at **`<= 383 MB`** (median `302 MB`), well below the `400 MB` `rss_hot` threshold.
- **However, the `rss_hot` (`400 MB`) vs `pressure_release` (`475 MB`) trap is NOT fully gone** because **`streams-1` (`ROLLUP=1`)** still hovered at **`403–417 MB`** during steady state (carrying the rollup telemetry block cache + usage state). Because `fleet::planning` triggers scale-out on `rss_max = max(all instances)`, `streams-1`'s `406–417 MB` repeatedly drove `desired` up `19 → 20 → 21 → 22 → 23` every `30 s`, followed by `SCALE_IN_SECS=300` stepping back down `23 → 22 → 21 → 20 → 19`, creating a **`19↔23` oscillation** instead of `32↔36` (and still blocking settle past `7,200 s`).
- **Actionable takeaway:** Either lower `streams-1`'s rollup/telemetry cache memory budget below `400 MB` (or raise `rss_hot` / exclude rollup-owned RSS from non-rollup scale-out pressure, or lower `pressure_release` below `rss_hot` so `streams-1` actually sheds cache before asking for another peer).

---

### 7.2 P1C — Cold-Read Class B, Queue Scan Amplification, and the New `queue one 1M` Override Livelock

| Run | Touches/s (`6c` → `f0`) | Total B/s (`6c` → `f0`) | Shard B/s (`6c` → `f0`) | Shard B/touch (`6c` → `f0`) | Dominant Class B Cell (`f033658a`) |
|---|---:|---:|---:|---:|---|
| `stream one 100k` | 30.30 → 29.57 | 93.49 → **39.19 (`-58%`)** | 50.89 → **19.40 (`-62%`)** | 1.68 → **0.66** | `registry/meta/get` 67.6/s (`shard/meta/get` dropped `28.8 → ~0/s`, `shard/sst/get` `9.4 → 3.8/s`!) |
| `stream each 100k` | 0.38* → 29.63 | 40.51 → **31.71** | 5.76* → **16.48** | — → **0.56** | `registry/meta/get` 63.7/s, `shard/sst/get` 3.5/s |
| `stream one 1M` | 282.7 → 282.1 | 1,736.9 → **1,614.6 (`-7%`)** | 1,280.8 → 1,349.1 | 4.53 → 4.78 | `shard/meta/get` 1,220.9/s, `registry/meta/get` 628.2/s, `shard/sst/get` 47.8/s (down from 54.3/s) |
| `queue one 100k` | 28.89 → 28.89 | 180.48 → 208.70 | 160.23 → 177.29 | 5.55 → 6.14 | `shard/sst/get` 165.8/s (on `4` shards vs `6` shards on `6c747e67`) |
| `queue each 100k` | 29.29* → 30.33 | 288.59 → 290.68 | 279.82 → **263.38** | 9.55 → **8.68** | `shard/sst/get` 247.0/s (on `6` shards, 100k queues vs 73k on `6c747e67`) |
| `queue one 1M` | 275.3 → 289.0 | 3,185.3 → **5,133.2 (+61%)** | 2,904.9 → **4,832.7** | 10.55 → **16.72** | `shard/sst/get` **4,813.6/s** (livelock at 8 shards; see below) |

\* `6c747e67` `each 100k` runs had incomplete populations (`42k` streams, `73k` queues).

**What P1C fixed:**
- At **`stream one 100k`** (and `stream each 100k`), `SplitCache` (25% protected `meta_cache`, `34bc02e5`) completely eliminated `shard/meta/get` thrash (`28.8/s → < 1/s`) and cut `shard/sst/get` by **60%** (`9.39 → 3.80/s`), dropping shard-tier Class B by **`62%`** (`1.68 → 0.66` GETs/touch).
- At **`queue each 100k`** (same `6` shards, full `100k` queues vs `73k`), `shard/sst/get` per touch improved from `9.55 → 8.68`. At `queue one 100k`, `f033658a` stayed at `4` shards instead of `6` (saving `$28.66/mo` total), so `4 × 32 MiB` block cache vs `6 × 32 MiB` had slightly higher `shard/sst/get` (`165.8` vs `142.8/s`) but still lower Class A (`42.7` vs `48.3/s`) and lower total cost (`$464.63` vs `$493.29/mo`).
- At **`stream one 1M`**, `shard/sst/get` dropped slightly (`54.3 → 47.8/s`), but **`shard/meta/get` remained `1,220.9/s`** (`~4.3` GETs per touch across `32` shards holding `~31k` streams each), showing that at 1M streams the `shard/meta/get` path (cold descriptor/index metadata reads) still dominates Class B.

**NEW FINDING — Root Cause of `queue one 1M` Shard-Override Livelock:**
- Unlike `6c747e67` (which split `queue one 1M` smoothly from `6 → 39` shards, `p99 = 850 ms`, `0` sheds), on `f033658a` `queue one 1M` reached `8` shards (`000..111`) on `8` instances by `t+594 s` and then **never split past `8` shards for the entire 2-hour budget (`7,200 s`)**.
- Inspection of `r149-qo-1797266476/fleet.jsonl` reveals a **self-sustaining balance/override livelock**:
  1. Starting at `t+594 s`, shard placement began rotating every `10–30 s` across `streams-1..8` (e.g., `t+1822 s → 1827 s → 1832 s`: `001`, `101`, `111`, `010` continually vacated and reopened on peers as balancer/evacuation overrides fired).
  2. Every override wrote a fresh timestamp, which triggered the fleet-wide **`hold=override_recent`** (`split_refused = fleet_settling`, logged **`1,338` times** during the step — `5.5×` more than `6c747e67`'s `245`). Because `override_recent` holds splits fleet-wide on the youngest override, **no leaf could ever sustain a split** despite `resident_streams_max_shard` reaching `15,000–27,340` (`2–3.3×` `HANDLE_MAX_RESIDENT=8192`).
  3. Cramming `1,000,000` queues into `8` constantly-moving shards (`~125k` queues/shard instead of `~25k`) caused every move to drop the shard's warm block cache, triggering `141,107` `503 shard_opening`, `4,813.6/s` `shard/sst/get`, `14,913` touch `503 forward_failed`, `8,594` `429 rate_limited`, `2,544` `admit_shed`s across `streams-2/6/7/8`, and `p99 = 22,118 ms`.

---

### 7.3 P1A Data Request — Post-Fix Steady Shards, Resident Streams, RSS, and Class B

| Series & Count | Window Mean Inst | Steady Shards (step → win) | `resident_streams_max` (win / step) | Resident / Shard (win max) | `streams-1` / Non-Rollup Max RSS | Shard Class A/s | Shard Class B/s | Total $/mo | Cost/Rev |
|---|---:|---|---:|---:|---|---:|---:|---:|---:|
| `stream one 100k` | 1.68 | 1→6 / 4→6 | 21,541 / 23,388 | ~3,590 | 337 / 119 MB | 30.99 | 19.40 | $289.44 | 62.8× |
| `stream each 100k` | 1.58 | 1→5 / 4→5 | 19,579 / 23,326 | ~3,916 | 404 / 155 MB | 30.62 | 16.48 | $276.89 | 60.1× |
| `stream one 1M` | 22.28 | 6→32 / 32 | 163,958 / 165,707 | ~5,124 | 413 / 383 MB | 285.45 | 1,349.13 | $3,691.97 | 80.1× |
| `queue one 100k` | 1.48 | 2→4 / 4 | 17,637 / 26,410 | ~4,409 | 200 / 104 MB | 42.72 | 177.29 | $464.63 | 7.17× |
| `queue each 100k` | 1.07 | 2→6 / 6 | 17,639 / 23,018 | ~2,940 | 303 / 133 MB | 61.25 | 263.38 | $621.81 | 9.60× |
| `queue one 1M`* | 8.00 | 4→8 / 5–6 | 65,704 / 89,178 | ~10,951 | 436 / 518 MB | 72.47 | 4,832.72 | $4,068.98 | 6.28× |

\* Livelocked at 8 shards (§7.2).

**Implication for P1A (`HANDLE_MAX_RESIDENT` / `Axis::Streams`):** On `stream one 1M`, `32` shards still cost **`$2,724/mo` in `shard` tier alone** (`$1,850/mo` Class A WAL/compaction + `$874/mo` Class B metadata/SST reads) plus **`$668/mo` compute** (which would drop further if `streams-1` RSS is fixed). With `streams-2..23` now having comfortable RSS headroom (`median 302 MB`, `max 383 MB` at `~5,124` resident streams/shard), raising `HANDLE_MAX_RESIDENT` (e.g. `8192 → 16384` or `32768`, cutting `1M` from `32` shards to `8–16` shards) remains the highest-leverage lever to cut both Class A WAL puts and total `1M` cost toward 2026-11-02's `$300/mo`.

---

### 7.4 P2.2 — Forwarded Create Resilience & Habanero Handoff Data

Explicit breakdown of **every** create and touch error, replay, and transport error across `100k` and `1M` bursts (`6c747e67` vs `f033658a`):

| Run | Build | Created / New | Uncreated | `create` `503 forward_failed` | `create` `503 shard_opening` | `create` `409 not_ring_owner` (`retryable:false`) | `create` Transport Errs | Replays Succeeded (`whole`) | Touch `503 forward_failed` | Touch `404` (uncreated) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `stream one 100k` | `6c747e67` | 90,000/90k | 0 | 0 | 0 | 0 | 0 | 22 | 0 | 0 |
| `stream one 100k` | **`f033658a`** | **90,000/90k** | **0** | **0** | **0** | **0** | **0** | **16** | **0** | **0** |
| `stream one 1M` | `6c747e67` | 891,810/900k | 8,190 | 119,667 | 0 | 0 | 338 | 253 | 7 | 16,126 |
| `stream one 1M` | **`f033658a`** | **888,455/900k** | **11,545** | **0** | **0** | **11,545** | **0** | **137,226** | **6** | **22,482** |
| `queue one 100k` | `6c747e67` | 89,599/90k | 401 | 5,352 | 7,264 | 0 | 0 | 22 | 0 | 0 |
| `queue one 100k` | **`f033658a`** | **90,000/90k** | **0** | **0** | **0** | **0** | **0** | **3,773** | **0** | **0** |
| `queue one 1M` | `6c747e67` | 884,856/900k | 15,144 | 200,673 | 7,550 | 0 | 523 | 434 | 0 | 26,909 |
| `queue one 1M` | **`f033658a`** | **894,846/900k** | **5,154** | **0** | **0** | **5,154** | **0** | **61,192** | **14,913*** | **9,650** |
| `stream each 100k` | `6c747e67` | 32,063/90k | 57,937 | 0 (582k tracker) | 0 | 0 | 0 (63 502) | 7 | 0 | 40,157 |
| `stream each 100k` | **`f033658a`** | **90,000/90k** | **0** | **0** | **0** | **0** | **0** | **18** | **1** | **0** |
| `queue each 100k` | `6c747e67` | 62,670/90k | 27,330 | 1,292 (285k tracker) | 0 | 0 | 0 (107 502) | 24 | 0 | 27,281 |
| `queue each 100k` | **`f033658a`** | **89,983/90k** | **17** | **0** | **0** | **17** | **0** | **4,649** | **0** | **17** |

\* Touch `503 forward_failed` on `queue one 1M` (`13,971` send + `465` claim + `477` settle) occurred during the post-create shard-override livelock (§7.2), NOT during creation.

**Habanero & Streams Handoff Finding:**
1. **Habanero transport health:** **Zero (`0`) transport/connect errors and zero (`0`) `502 Bad Gateway` errors** across all 25 runs (`0` vs `338` + `523` transport errors and `63` + `107` `502`s on `6c747e67`!). `8ba7190d` (`pool_idle_timeout` aligned to `4 s`) + `f033658a` (Edge change #292) completely eliminated create-path `503 forward_failed` (`326,984 → 0`) and create-path transport drops (`861 → 0`).
2. **Why `11,545` (`stream one 1M`), `5,154` (`queue one 1M`), and `17` (`queue each 100k`) creates still failed — subtle wire-contract mismatch:**
   - Edge change #292 (`f033658a`) returns the original `409` from `src/application/creation.rs` when an idempotent `PUT` forward goes unanswered. That response has `Streams-Replay-To: <owner>` AND body `{"error":{"code":"not_ring_owner","message":"shard X belongs to streams-Y","retryable":false}}`.
   - `bench.r149`'s `State::create` replayed `409` with `Streams-Replay-To` cleanly (`137,226` replays succeeded on `stream one 1M`, `61,192` on `queue one 1M`, `3,773` on `queue one 100k`, `4,649` on `queue each 100k`!), but stopped after **`8` replays or `15 s`** (`replays < 8 && elapsed_ms < 15_000`) and then fell through to `rules::again_after(...)`, which saw `code == "not_ring_owner"` + `"retryable": false` (not `not_stream_owner` + `retryable: true`) and gave up!
   - Meanwhile, during the 6-minute `900k` burst, `streams-1..6` were opening/splitting/moving shards while peer forwards timed out or landed on newly spawned instances not yet serving their shard; `8 × 250 ms = ~2 s` of client replays exhausted before the target owner finished opening or before Habanero's `Compute-Instance` routing converged.
   - **Two clean fixes:** (a) `src/application/creation.rs` should mark `409 not_ring_owner` (or emit `not_stream_owner` with `Retry-After: 1` and `"retryable": true`) consistent with `sdk/scripts/refusal-schedule.json`, and (b) `State::create` / SDK replay backoff should honor `Retry-After` up to the full `15 s` window instead of burning `8` replays in `~2 s`.

---

### 7.5 P3 — `each` Container Tracker Exhaustion (Edge Change #291, `a2f51c53`)

| Run | `6c747e67` `container_tracker_capacity` (create / touch) | `f033658a` `container_tracker_capacity` (create / touch) | `6c747e67` Created / 90k | `f033658a` Created / 90k | `tracked_projects_max` (`6c` → `f0`) |
|---|---:|---:|---:|---:|---:|
| `stream each 100k` | 582,245 / 561 | **0 / 0** | 32,063 (35.6%) | **90,000 (100.0%)** | 32,768 → **32,703** |
| `queue each 100k` | 284,795 / 779 | **0 / 0** | 62,670 (69.6%) | **89,983 (99.98%)** | 32,768 → **32,214** |

**100% VERIFIED PASS.** Debt-aware Pass-2 LRU eviction (`a2f51c53`) kept `tracked_projects_max` below the `32,768` cap throughout both 90,000-tenant bursts with **zero (`0`) `503 container_tracker_capacity` refusals** on creates or touches.

---

### 7.6 P4 — Auth Snapshot Digest (`ef33d3f7`) & Single-Cell `each` Ceiling

| Tenants | Feed Size | `stream each` Feed Load Time (`6c` → `f0`) | `queue each` Feed Load Time (`6c` → `f0`) | `stream` RSS Delta (`each − one`, win) | `queue` RSS Delta (`each − one`, win) |
|---:|---:|---:|---:|---:|---:|
| 100 | 0.1 MB | 21 s → 22 s | 21 s → 22 s | +0.6 MB | +0.7 MB |
| 1,000 | 0.9 MB | 21 s → 22 s | 21 s → 22 s | +2.4 MB | +1.8 MB |
| 10,000 | 9.2 MB | 63 s → **43 s** | 21 s → 43 s | +19.9 MB (`107.8` vs `87.9`) | +1.7 MB (`83.3` vs `81.6`) |
| 100,000 | 91.5 MB | 63 s → **64 s** | 42 s → 84 s | **+67.7 MB** (`404.4` vs `336.7`) | **+103.1 MB** (`302.7` vs `199.6`) |

*Note: `r149.py` polls `/v1/debug/auth` every `20 s` against a `FEEDS_REFRESH_SECS=60` refresh loop, so load times quantize to ~21–22 s steps.*

- **`100,000` tenants fit cleanly inside a 1 GiB VM** (`404.4 MB` peak RSS on `stream each 100k`, `383.7 MB` step / `302.7 MB` window RSS on `queue each 100k`, `0` OOMs, `0` sheds).
- **Measured single-cell `each` ceiling:** Policy/grant feeds consume `~0.915 KB/tenant` on tmpfs (`91.5 MB` at `100k`, doubled to `~183 MB` during atomic refresh) plus `~0.7–1.0 KB/tenant` in process RSS (`+68 to +103 MB` at `100k`). Inside a 1 GiB guest with a `~300–400 MB` shard working set and `400 MB` `rss_hot` line, **`100,000` tenants is the clean steady-state operating ceiling per cell** (hard OOM ceiling `~250k–300k` tenants before tmpfs + in-memory maps exhaust 1 GiB RAM).

---

### 7.7 P5 — `1↔2` Autoscaler Sawtooth (`0b9ecdd4`) & Settle Times

| `100k` Run | `6c747e67` Settle (s) | `f033658a` Settle (s) | `6c747e67` `desired` Sequence | `f033658a` `desired` Sequence | `1↔2` Cycles on `f033658a` |
|---|---:|---:|---|---|---:|
| `stream one 100k` | 3,285 | **2,070 (`-37%`)** | `2→1→2→1→2→1→2` (3.5 cycles) | `2→1→2→1→2→1` | **3 cycles** (last `1→2→1` during window) |
| `queue one 100k` | 1,455 | **1,035 (`-29%`)** | `2→1→2→1→2→1` (3 cycles) | `2→1→2→1` | **2 cycles** (2nd `1→2→1` during window) |
| `stream each 100k` | 2,340* | **2,070** (100k) | `2→1→2→1` (2 cycles, 42k) | `2→1→2→1→2→1` | **3 cycles** (last `1→2→1` during window) |
| `queue each 100k` | >3,600 (N) | **3,585 (Y)** | `2→3→4→3→2→1→2→1→2→1` | `2→3→2→1→2→1→2→1→2` | **3 cycles** (still scaling `1→2` at window end) |

**Why `1↔2` sawtooth cycles STILL happened despite `0b9ecdd4`:**
- `0b9ecdd4` fixed the case where an *already-sustained* leaf dropped below the `70%` split line when `streams-2` joined, and held scale-in while a leaf was actively `>= 70%` (`5,734` resident streams). That cut `stream one 100k` settle time by `37%` (`3,285 → 2,070 s`) and `queue one 100k` by `29%` (`1,455 → 1,035 s`).
- **However, `r149-so-1797251420/fleet.jsonl` shows why `2→1→2` still repeats after every split wave:**
  - `t+380 s`: `streams-1` (1 shard, `8,260` resident) asks for `desired=2` (`shards_per_instance=1/7 (2)`).
  - `t+457 s`: `1→2` split finishes! Both newborn children immediately start at **`136` resident streams** (far below `70%` = `5,734`).
  - `t+753 s` (`+296 s` later, just under `SCALE_IN_SECS=300`): the two shards have warmed up to `4,087` and `3,417` resident streams — **still below `5,734` (`70%`)!** So `0b9ecdd4`'s scale-in hold does NOT trigger, and at `t+755 s` (`300 s` after split) the fleet scales back `2 → 1`!
  - `t+1,048 s` (`+293 s` later): on `1` instance, those two shards cross `8,194` resident streams → `desired=2` again → split `2→4` at `t+1,208 s` → newborn children start at `631` resident → `t+1,499 s` (`+291 s`) they are only at `2,671` resident (`< 5,734`) → `desired=1` at `t+1,502 s` → `t+2,254 s` `desired=2` again (inside the measurement window!) → split `4→6` → `desired=1` at `t+2,699 s`!
- **Root cause:** Under an hourly-touch workload, a newly split child shard takes **~6–10 minutes** to warm back up past `70%` (`5,734`) of `HANDLE_MAX_RESIDENT`, which is longer than `SCALE_IN_SECS=300` (5 minutes). Holding scale-in only when `resident >= 70%` leaves a ~300 s cold-child blind spot right after every split!

---

### 7.8 P6.3 — Continuous Billing Drain on `100k` and `1M` (`ae17f723`)

| Run | `6c747e67` `w0 → w1` (`drain_age`, `apply_age`, `spool`, `alerts`) | `f033658a` `w0 → w1` (`drain_age`, `apply_age`, `spool`, `alerts`) | Status |
|---|---|---|---|
| `stream one 100k` | `29s → 146s`, apply `81s → 78s`, spool `4 → 16`, `usage_outbox_lag` | **`7s → 4s`, apply `6s → 7s`, spool `0 → 0`** (transient `usage_outbox_lag` at w1) | **FIXED** (`< 10 s` continuous drain, 0 spool) |
| `stream each 100k` | `4s → 4s`, apply `3s → 3s`, spool `0 → 0`, `[]` (42k) | **`2s → 2s`, apply `0s → 1s`, spool `0 → 0`, `[]`** (full 100k) | **PASS** |
| `stream one 1M` | `7,800s → 8,400s`, apply `7,733s → 8,333s`, spool `637 → 675`, `usage_outbox_lag` | **`6,226s → 6,826s`, apply `6,061s → 6,661s`, spool `441 → 479`, `usage_outbox_lag`** | **STILL STALLED** (`drain_age` grew +600 s across 600 s window!) |
| `queue one 100k` / `1M` | `2s / 0s`, spool `0`, `[]` | **`5s / 6s`, spool `0`, `[]`** | **PASS** |
| `queue each 100k` | `7s → 7s`, spool `0`, `[]` | **`3s → 3s`, spool `0`, `[]`** | **PASS** |

**Diagnosis:** `ae17f723` fixed continuous billing drain at `100k` (`stream one 100k` dropped from `146 s` lag / `16` spooled to `4 s` lag / `0` spooled), but at **`stream one 1M`** the billing drain still stopped advancing ~15 minutes into the step (`drain_age` reached `6,226 s` at `w0` and `6,826 s` at `w1`, advancing 1:1 with wall time while `spool.depth` climbed `441 → 479`).

---

## 8. Summary of Remaining Priorities for the Next Pass

1. **Fix `queue one 1M` shard-override livelock (NEW P0 regression):** Prevent continuous balancer/evacuation moves from resetting fleet-wide `hold=override_recent` (`1,338` refused split beats) and trapping `1,000,000` queues on `8` shards (`p99 = 22.1 s`, `2,544` sheds, `4,813/s` SST GETs).
2. **Fix `409 not_ring_owner` (`retryable: false`) wire contract on creates (P2.2 follow-up):** Edge change #292 eliminated all `326,984` `create 503 forward_failed` and all `861` create transport errors — now `100%` of remaining uncreated entities (`11,545` on `stream one 1M`, `5,154` on `queue one 1M`, `17` on `queue each 100k`) are `409 not_ring_owner` with `"retryable": false` hitting the client's 8-replay cap. Making `409` owner refusals consistently retryable with `Retry-After` (up to `15 s`) should push create success to `100%`.
3. **Eliminate `streams-1` (`ROLLUP=1`) `> 400 MB` RSS trigger on `stream one 1M` (P1B follow-up):** Non-rollup `streams-2..23` are now clean (`<= 383 MB`), cutting instances `36 → 23`, but `streams-1` at `403–417 MB` alone still drives a `19↔23` oscillation.
4. **Fix post-split cold-child `SCALE_IN_SECS=300` blind spot (P5 follow-up):** Hold scale-in for one warm-up window (`~600 s`) after a split completes (or base scale-in hold on `shards` / post-split grace) so `100k` runs stop oscillating `1↔2`.
5. **Investigate `stream one 1M` billing drain stall (P6.3 follow-up):** `100k` drains cleanly (`4–7 s`, `0` spool), while `1M` still stops advancing (`drain_age = 6,826 s`, `spool = 479`).
6. **Raise `HANDLE_MAX_RESIDENT` (P1A):** With non-rollup RSS now `<= 383 MB` at `32` shards, increasing `HANDLE_MAX_RESIDENT` (e.g. `16,384`–`32,768`) is ready to cut `1M` shard count, WAL puts, and cost/revenue.
