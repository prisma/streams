# Entity-Count Ramp Rerun After `prisma/streams#149`

**Date:** 2026-12-12 to 2026-12-13  
**Streams commit:** `6c747e67371fbf8f9c2ed943df2789b0c27b0a02` (`origin/slate` tip as of 2026-12-12)  
**Commit ancestry:** `2e5d411c` (#149 local 100k closure matrix) → +29 commits → `03981df0` (#149 close-time HEAD on 2026-12-11) → +7 commits → `6c747e67` (Dec 10–12 billing-rollup and queue cost optimizations: `d3bb0d03`, `3c4516f6`, `bcfa5aee`, `2de7e4c9`, `5c5602ac`, `7e7ba451`, `6c747e67`)  
**Images:** `svc-cell-22`, `bench-s3-13` (built on the existing Habanero HTTP/2 services bench build; host, gateway, scaler, and edges unchanged)  
**Companion proposal:** [`PROPOSAL.md`](./PROPOSAL.md)  
**Follow-up reruns:** [`REPORT-f033658a.md`](./REPORT-f033658a.md) (Round 2) | [`REPORT-981b67d2.md`](./REPORT-981b67d2.md) (Round 3) | [`REPORT-bf13dd61.md`](./REPORT-bf13dd61.md) (Targeted Round 4)  
**Raw data:** 24 consolidated runs (`steps.jsonl`) plus per-series traces (`fleet.jsonl`, `changes.jsonl`, `cpu.jsonl`, `store.json`, `probe-*.json`, client logs) archived from the Habanero WAN services bench.

---

## 1. Setup, Build, and Methodology

### 1.1 Build and Patches

`origin/slate` at `6c747e67` already includes every transport and admission fix that previously required local `bench-h2-slate` patches:
- `STORE_HTTP2=1` (HTTP/2 with prior knowledge to the object store),
- HTTP/2 with prior knowledge served beside HTTP/1.1 (`src/http/serve.rs`),
- `s3lite` HTTP/2 with a 64 MiB connection window (rebuilt as `bench-s3-13` to match `6c747e67`'s `s3lite` changes),
- `ADMIT_MAX_INFLIGHT=4096`.

No patches were applied to `streams-slate` or `s3lite`. Only the client load driver (`src/bin/bench.rs`, `bench/population_mode.rs`, `bench/population_rules.rs`, `bench/queue_mode.rs`) was patched on the build clone so `bench.r149` trusts the bench CA, handles Habanero's `Compute-Instance` routing hints, and implements the official `@prisma/streams` SDK refusal retry rules (`population_rules.rs`, copied from `6c747e67:bench/ramp/population-mode.patch`) for both streams and queues while reporting first-attempt share and retries.

### 1.2 Environment, Profiles, and Queues on One Fleet

- **Profiles:** Each cell layered `deploy/profiles/compute-1g.env` with `deploy/profiles/dedicated-cell.env` (`one` tenancy, `CONTAINER_SHARE_K=1`) or `deploy/profiles/shared-cell.env` (`each` tenancy, `CONTAINER_SHARE_K=8`), matching Streams' own local ramp (`bench/ramp/rig.py`). Key settings active on every instance: `HANDLE_MAX_RESIDENT=8192`, `SHARDS_PER_INSTANCE_MAX=7`, `SHARED_CACHE_BYTES=33554432`, `TAIL_RING_BYTES=8388608`, `L0_SST_SIZE_BYTES=33554432`, `MAX_UNFLUSHED_BYTES=67108864`, `STREAMS_RELEASE_POSTURE=1`, `STREAMS_AUTH_MODE=enforce`, `FLEET_AUTH_MODE=workload` (`WORKLOAD_TOKEN_FILE=/tmp/feeds/workload.jwt`), and binary defaults for all `SCALE_*`, `SHARD_SPLIT_*`, `SHARD_MERGE_*`, `SHARD_EMERGENCY_*`, `WAL_FLUSH_GAP_MS` (100 ms), and `HANDLE_IDLE_EVICT_SECS` (600 s).
- **Instance identity & billing:** `svc-cell-22`'s init exports `INSTANCE_NAME="streams-$((COMPUTE_INSTANCE + 1))"`, `SELF_URL="http://${COMPUTE_INSTANCE}.${COMPUTE_SERVICE}.internal:${PRIVATE_PORT}"`, `FLEET_ALLOW_HTTP_PEERS=1`, `ROLLUP=1` only when `COMPUTE_INSTANCE=0` (`streams-1`) and `ROLLUP=0` otherwise, `BILLING_MODE=required`, and a dedicated mode-0600 `USAGE_STREAM_KEY`.
- **Autoscaling:** `FLEET_MIN=1`, `FLEET_MAX=64`, `INITIAL_SHARDS=1`, Habanero scaler in `external` mode (`max_scale=64`). `r149.py`'s `Fleet` thread polled `/operator/data.json` every second and PUT changed `fleet.desired.count` to the scaler's API, recording every desired/live/shard/placement change every 5 s. No instance count was pinned.
- **Queues under one fleet:** Between 2026-11-02 and `6c747e67`, `#284` (`36976024`, peer forwarding for `/v1/queues/{name}...`), `#285` (`8073d898`, deferred quota admission on forwarding peers), and Native Queues S3b put queues onto the same shards with split/merge and fleet autoscaling (validated in `docs/SCALE-VALIDATION-149.md` §6.3). Accordingly, **queues ran under one autoscaling fleet** (`FLEET_MIN=1`, `FLEET_MAX=64`, `INITIAL_SHARDS=1`), not as separate per-instance cells.

### 1.3 Workload, Settle Criterion, and Pricing Basis

- **Workload:** Identical per-entity load to 2026-11-02 and `docs/SCALE-VALIDATION-149.md` §5: each entity touched once per hour (streams: one 400 B JSON append + one read from start on `/v1/streams/{name}/records`; queues: one send + one claim of 1 + one ack on `/v1/queues/{name}/...`) from both `edge-london` (43 ms RTT) and `edge-kansas` (143 ms RTT), each owning half the population. Steps were continuous on one cell per series (`10 → 100 → 1,000 → 10,000 → …`), each step adding its new entities to the previous step's.
- **Settle & window:** At each step, the harness waited for **600 s (10 minutes)** with no change in live count, desired count, shard set, or shard-to-instance placement (matching `SHARD_SPLIT_SUSTAIN_SECS=600` and `HANDLE_IDLE_EVICT_SECS=600`, capped at `3,600 s` below 1M and `5,400–7,200 s` at 1M), then measured a steady window of **300 s** for `<= 1,000` entities and **600 s** for `>= 10,000` entities.
- **Owner's cost basis and prices (2026-11-01):**
  - **Cost:** `$30.00 / instance-month` (1 vCPU, 1 GiB RAM, 1 GB NVMe); Tigris Class A `$2.50 / million` (`$0.0025 / 1k`); Tigris Class B `$0.25 / million` (`$0.00025 / 1k`); Tigris storage `$0.015 / GB-month`. Monthly totals scale window op/s by `30 × 86,400 = 2,592,000 s` and multiply mean live instances during the window by `$30`.
  - **Streams revenue:** 720 touches/month × (`1 KB` min produced @ `$0.04/GB` + `400 B` consumed @ `$0.04/GB` + `400 B` retained @ `$0.02/GB-mo`) = **`$0.0000461 / stream-month`**.
  - **Queues revenue:** 720 touches/month × 3 ops (send, claim, ack) @ `$0.30 / million` = **`$0.000648 / queue-month`** (retained transient storage negligible).

---

## 2. Pre-Ramp Billing & Meter Check

Run directory: `r149-meter-1797093495` (`meter_check.json`), 2 instances (`streams-1` with `ROLLUP=1`, `streams-2` with `ROLLUP=0`), `git_commit = 6c747e67371fbf8f9c2ed943df2789b0c27b0a02`:

| Check | Result |
|---|---|
| `PUT /v1/streams/meter-check-...` | `201 Created` |
| 20 × `POST .../records` (`{"v":"x"*384}`, 392 B compact JSON each) | `20/20` acked (`7,840 B` compact payload) |
| `GET .../records` | `200 OK`, `7,861 B` JSON array (`20` records) |
| `GET /v1/streams/{name}/usage?month=2026-12` on `streams-1` (`Compute-Instance: 0`) | **`200 OK`**: `appendRequests=20`, `ingestRecords=20`, `ingestPayloadBytes=7840`, `readOperations=1`, `readRecords=20`, `readPayloadBytes=7840`, `ownedStoredBytesNow=1700` |
| `GET /v1/containers/{id}/usage?month=2026-12` on `streams-1` | **`200 OK`**: exact match (`7840` ingest, `7840` read, `1700` stored) |
| `GET /v1/streams/{name}/usage?month=2026-12` on `streams-2` (`Compute-Instance: 1`) | **`503 usage_unavailable`** (`"the usage rollup is not running on this instance"`) |
| `GET /operator/billing.json` on `streams-1` | **`200 OK`**: `mode="required"`, `ready=true`, `rollup.running=true`, `spool.open=true`, `usageLedgerConfigured=true`, `openAlerts=[]`, `artifactContentMismatches=0` |

The billing rollup and telemetry pipeline were active and accurate before the ramp began.

---

## 3. Standalone Cost of Billing Rollup and Telemetry

To isolate the cost of the billing rollup and telemetry pipeline on their own, we ran a matched billing-off baseline (`BILLING_MODE=off`, `ROLLUP=0`, no `USAGE_STREAM_KEY`, `r149-so-nobill-1797093911`) on the exact same `svc-cell-22` image with fleet ON (`FLEET_MIN=1`, `FLEET_MAX=64`) at `100` and `10,000` streams, and also recorded `s3lite`'s `/_s3lite/stats2` `telemetry` tier across every ramp step.

### 3.1 Direct Paired Comparison (`stream one`, 1 instance / 1 shard, fleet ON)

| Streams | Config | CPU (cores) | RSS max (MB) | Total Class A/s | Total Class B/s | `telemetry` A/s | `telemetry` B/s | Total $/mo | Delta vs billing-off |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | Billing OFF | 0.015 | 28.7 | 1.597 | 6.883 | 0.000 | 0.000 | $44.81 | — |
| 100 | Billing ON | 0.016 | 32.4 | 1.787 | 7.947 | 0.097 | 1.380 | $46.73 | **+$1.92/mo** (+0.001 cores, +3.7 MB) |
| 10,000 | Billing OFF | 0.022 | 64.7 | 4.590 | 6.310 | 0.000 | 0.000 | $63.83 | — |
| 10,000 | Billing ON | 0.025 | 87.7 | 5.163 | 9.295 | 0.315 | 1.712 | $69.48 | **+$5.65/mo** (+0.003 cores, +23.0 MB) |

### 3.2 `telemetry` Tier Store Cost Across Scale (`s3lite /_s3lite/stats2`)

| Series & Step | Mean inst / shards | `telemetry` Class A/s | `telemetry` Class B/s | `telemetry` $/mo | Share of cell $/mo |
|---|---:|---:|---:|---:|---:|
| `stream one` 10 | 1.0 / 1 | 0.010 | 1.203 | $0.84 | 1.8% |
| `stream one` 100 | 1.0 / 1 | 0.097 | 1.380 | $1.52 | 3.3% |
| `stream one` 1,000 | 1.0 / 1 | 0.287 | 1.597 | $2.89 | 5.6% |
| `stream one` 10,000 | 1.0 / 1 | 0.315 | 1.712 | $3.15 | 4.5% |
| `stream one` 100,000 | 1.17 / 6 | 0.303 | 29.502 | $21.08 | 7.2% |
| `stream one` 1,000,000 | 34.6 / 36 | 10.853 | 40.172 | $96.36 | 2.5% |
| `queue one` 10,000 | 1.0 / 2 | 0.020 | 1.252 | $0.94 | 0.8% |
| `queue one` 100,000 | 1.63 / 6 | 0.047 | 1.685 | $1.40 | 0.3% |
| `queue one` 1,000,000 | 7.99 / 39 | 0.112 | 5.620 | $4.37 | 0.1% |

**Takeaway:** Thanks to the Dec 10–12 rollup optimizations (`d3bb0d03`, `3c4516f6`, `bcfa5aee`, `6c747e67`), billing rollup and telemetry are very cheap: **`$1.92/mo` fixed idle overhead** (+0.001 CPU cores, +3.7 MB RSS), **`$5.65/mo` at 10k streams** (+0.003 cores, +23 MB RSS), **`$21/mo` at 100k streams**, **`$96/mo` across 35 instances at 1M streams** (2.5% of total), and **under `$5/mo` (0.1%–0.3%) for queues even at 1M**. By contrast, keeping fleet mode ON at 1 instance (`FLEET_MIN=1`, `FLEET_MAX=64`) adds a larger fixed baseline of `~1.46 Class A/s` + `~3.95 Class B/s` = **`~$12.02/mo`** (`fleet` tier heartbeats and list polls) compared to 2026-11-02's `N=1` fleet-off runs.

---

## 4. Ramp Results

### 4.1 `stream one` (one tenant owns all streams; `r149-so-1797095267`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MB) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.15 / 1.59* | 1–1 / 1.00 | 1 / 1 | 600 | 0.016 / 0.016 | 29.5 | 0 | 1.67 | 7.47 | 77 / 0.000 | 144 / 328 | 0 | $45.64 | $4.56 | $0.0000461 | 99,047× |
| 100 | 90/90 | 0.967 / 1.035* | 1–1 / 1.00 | 1 / 1 | 600 | 0.016 / 0.016 | 32.6 | 0 | 1.79 | 7.95 | 231 / 0.000 | 327 / 329 | 0 | $46.73 | $0.467 | $0.0000461 | 10,141× |
| 1,000 | 900/900 | 0.991 / 1.003 | 1–1 / 1.00 | 1 / 1 | 600 | 0.018 / 0.018 | 44.8 | 0 | 2.46 | 8.84 | 1,402 / 0.001 | 325 / 363 | 0 | $51.69 | $0.0517 | $0.0000461 | 1,122× |
| 10,000 | 9,000/9,000 | 1.000 / 1.001 | 1–1 / 1.00 | 1 / 1 | 600 | 0.025 / 0.025 | 98.3 | 0 | 5.16 | 9.30 | 10,763 / 0.009 | 326 / 399 | 0 | $69.48 | $0.00695 | $0.0000461 | 151× |
| 100,000 | 90,000/90,000 | 0.9999 / 1.0001 | 1–2 / 1.17 | 1→6 / 6 | 3,285 | 0.117 / 0.128 | 364.2 | 0 | 30.64 | 93.49 | 108,908 / 0.239 | 325 / 534 | 0 touch err; 26 reshape retries (`22` 409, `4` 503); `1→2→1→2` sawtooth† | $294.17 | $0.00294 | $0.0000461 | 63.8× |
| 1,000,000 | 891,810/900,000 | 0.9997 / 0.9925 | 2–36 / 34.60 | 6→36 / 36 | >7,200‡ | 0.110 / 2.220 | 473.0 | 0 | 272.15 | 1,736.94 | 1,089,644 / 2.202 | 415 / 630 | **FAIL create**: `8,190` uncreated (`119,667` `503 forward_failed` during initial burst on 2 inst); `16,126` `404` on uncreated streams during reshaping; 0 win err, 0 sheds, 0 OOM | $3,927.21 | $0.00393 | $0.0000461 | 85.2× |

\* At 10 and 100 entities, due touches in 300 s are `< 10` (`< 50` discrete-count threshold).  
† At `100,000`, all workload bars passed (`created`, `held`, `p99`, `0` sheds, `0` OOMs). `r149.py` initially flagged `streams-2` as `rebooted` because the scaler intentionally stopped `streams-2` on `desired 2→1` and later started a fresh `streams-2` on `desired 1→2`; guest console logs confirmed zero OOMs, `r149.py` was fixed, and the live cell was resumed cleanly onto `1,000,000`.  
‡ All 30 splits (`6→36` shards) completed and `topology_decisions` was `hold=steady` (`3,015/3,015`) during the window, with `resident_streams_max = 166,900` (~4,636/shard < 5,734). The fleet was still scaling back in (`36 → 35 → 34`) one instance every `SCALE_IN_SECS=300` s at the 7,200 s settle cap.

**Why `stream one 10,000,000` was not run:** `1,000,000` already failed creation (`8,190` `forward_failed` during the 10× burst) and exhausted the 7,200 s settle budget while still scaling in from 36 instances. At `10,000,000`, `docs/SCALE-VALIDATION-149.md` §5 already expects `topology_at_max` at 64 leaves (~26,000 resident streams/shard > 3× `HANDLE_MAX_RESIDENT`), and a 9M-stream burst plus 64-instance scale-out would also saturate `bench-s3`'s 64-caller lease limit.

### 4.2 `stream each` (one tenant per stream; `r149-se-1797111617`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MB) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.15 / 1.59 | 1–1 / 1.00 | 1 / 1 | 600 | 0.016 / 0.016 | 29.5 | 0 | 1.66 | 7.52 | 550 / 0.001 | 143 / 332 | 0 | $45.65 | $4.57 | $0.0000461 | 99,069× |
| 100 | 90/90 | 0.964 / 1.034 | 1–1 / 1.00 | 1 / 1 | 600 | 0.017 / 0.017 | 33.4 | 0 | 1.78 | 7.97 | 688 / 0.001 | 326 / 333 | 0 (`0.1 MB` feeds in 21 s) | $46.68 | $0.467 | $0.0000461 | 10,130× |
| 1,000 | 900/900 | 1.005 / 1.005 | 1–1 / 1.00 | 1 / 1 | 600 | 0.018 / 0.018 | 61.2 | 0 | 2.46 | 8.87 | 1,895 / 0.003 | 326 / 439 | 0 (`0.9 MB` feeds in 21 s) | $51.69 | $0.0517 | $0.0000461 | 1,122× |
| 10,000 | 9,000/9,000 | 1.000 / 1.001 | 1–1 / 1.00 | 1 / 1 | 600 | 0.026 / 0.026 | 117.5 | 0 | 5.17 | 9.40 | 11,281 / 0.020 | 326 / 393 | 0 (`9.2 MB` feeds in 63 s) | $69.58 | $0.00696 | $0.0000461 | 151× |
| 100,000 | 32,063/90,000 | 0.013 / 0.503 | 1–2 / 1.00 | 1→3 / 3 | 2,340 | 0.045 / 0.045 | 284.5 | 0 | 2.61 | 40.51 | 45,689 / 0.167 | 179 / 424 | **FAIL**: `91.5 MB` feeds loaded in 63 s, then hit `tracked_projects_max=32,768` (`582,245` `503 container_tracker_capacity` on create; `40,157` `404 not_found` on touches) | $73.15* | $0.000732* | $0.0000461 | 15.9×* |

\* Incomplete population (42,063 of 100,000 streams existed; window only touched uncreated range -> 1.27% held).

**Why `stream each 1,000,000` was not run:** `100,000` already failed creation at the single-instance `32,768` container quota tracker cap, and `100,000` tenants already required `91.5 MB` of JSON feeds (`~915 MB` at `1,000,000` tenants, which cannot fit inside a 1 GiB guest VM, reproducing the 2026-11-02 OOM ceiling).

### 4.3 `queue one` (one tenant owns all queues; single autoscaling fleet; `r149-qo-1797119174`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MB) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.36 / 1.59 | 1–1 / 1.00 | 1 / 1 | 600 | 0.016 / 0.016 | 29.4 | 0 | 1.66 | 7.49 | 82 / 0.000 | 309 / 522 | 0 | $45.63 | $4.56 | $0.000648 | 7,042× |
| 100 | 90/90 | 0.958 / 1.031 | 1–1 / 1.00 | 1 / 1 | 600 | 0.016 / 0.016 | 32.5 | 0 | 1.78 | 7.91 | 219 / 0.000 | 523 / 550 | 0 | $46.64 | $0.466 | $0.000648 | 720× |
| 1,000 | 900/900 | 0.999 / 1.003 | 1–1 / 1.00 | 1 / 1 | 600 | 0.019 / 0.019 | 47.7 | 0 | 2.79 | 8.92 | 1,196 / 0.001 | 519 / 562 | 0 | $53.86 | $0.0539 | $0.000648 | 83.1× |
| 10,000 | 9,000/9,000 | 1.000 / 1.000 | 1–2 / 1.00 | 1→2 / 2 | 1,050 | 0.042 / 0.042 | 100.7 | 0 | 11.52 | 19.29 | 11,958 / 0.011 | 523 / 723 | 0 err; 6 reshape retries (`4` 503, `2` 409) | $117.11 | $0.0117 | $0.000648 | 18.1× |
| 100,000 | 89,599/90,000 | 1.0001 / 1.0000 | 1–2 / 1.63 | 2→6 / 4→6 | 1,455 | 0.123 / 0.186 | 332.7 | 0 | 50.51 | 180.48 | 109,400 / 0.123 | 589 / 895 | **FAIL create only**: `401` uncreated (`7,264` `503 shard_opening`, `5,352` `503 forward_failed` during mid-create split); **0 touch errors** across 57,321 touches (`first_held` 99.71% win, 99.82% step) | $493.29 | $0.00493 | $0.000648 | 7.61× |
| 1,000,000 | 884,856/900,000 | 0.9748 / 0.9839 | 1–12 / 7.99 | 6→39 / 39 | >5,400‡ | 0.395 / 2.789 | 511.1 (win 372.3) | 0 | 370.73 | 3,185.31 | 1,058,499 / 1.819 | 601 / 850 | **FAIL create**: `15,144` uncreated (`200,673` `503 forward_failed`, `7,550` `503 shard_opening`); `26,909` `404 queue_not_found` on uncreated queues; `104` win retries, **0 sheds, 0 OOM** | $4,706.22 | $0.00471 | $0.000648 | 7.26× |

‡ `queue one 1,000,000` finished all 33 splits (`6→39` shards) and peaked at 12 instances during reshaping, scaling back in to `9→7` instances during the window (`7.99` mean instances). Because `1,000,000` already failed creation (`15,144` uncreated) and `10,000,000` exceeds the 64-leaf ceiling (`topology_at_max`), `10,000,000` was not run.

### 4.4 `queue each` (one tenant per queue; single autoscaling fleet; `r149-qe-1797132667`)

| Entities | Created (new) | Held (win / step) | Inst (step min–max / win mean) | Shards (step / win) | Settle (s) | CPU max / sum | RSS max (MB) | Sheds | Class A/s | Class B/s | Objects / Stored GB | p50 / p99 (ms) | Errors / Notes | Cost $/mo | $/entity-mo | Rev $/entity-mo | Cost/Rev |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 10 | 10/10 | 2.13 / 1.59 | 1–1 / 1.00 | 1 / 1 | 600 | 0.016 / 0.016 | 29.5 | 0 | 1.67 | 7.52 | 364 / 0.001 | 308 / 530 | 0 | $45.70 | $4.57 | $0.000648 | 7,052× |
| 100 | 90/90 | 0.963 / 1.033 | 1–1 / 1.00 | 1 / 1 | 600 | 0.017 / 0.017 | 33.3 | 0 | 1.76 | 7.92 | 481 / 0.001 | 521 / 549 | 0 (`0.1 MB` feeds in 21 s) | $46.54 | $0.465 | $0.000648 | 718× |
| 1,000 | 900/900 | 1.006 / 1.006 | 1–1 / 1.00 | 1 / 1 | 600 | 0.019 / 0.019 | 52.9 | 0 | 2.73 | 8.80 | 1,513 / 0.003 | 525 / 619 | 0 (`0.9 MB` feeds in 21 s) | $53.39 | $0.0534 | $0.000648 | 82.4× |
| 10,000 | 9,000/9,000 | 1.000 / 1.001 | 1–2 / 1.00 | 1→2 / 2 | 1,050 | 0.043 / 0.043 | 115.6 | 0 | 11.83 | 21.83 | 12,042 / 0.022 | 518 / 713 | 0 err (`9.1 MB` feeds in 21 s); 4 reshape retries | $120.79 | $0.0121 | $0.000648 | 18.6× |
| 100,000 | 62,670/90,000 | 0.9887 / 0.760 | 1–4 / 1.00 | 2→6 / 6 | >3,600 | 0.246 / 0.246 | 301.8 | 0 | 52.97 | 288.59 | 82,376 / 0.241 | 591 / 799 | **FAIL**: `91.4 MB` feeds loaded in 42 s; hit `tracked_projects_max=32,768` (`284,795` `503 container_tracker_capacity` on create, `27,281` `404 queue_not_found` on touches); entered on 2 shards so created ~2× as many as `stream each` | $560.24* | $0.00560* | $0.000648 | 8.65×* |

\* Incomplete population (72,670 of 100,000 queues existed). `1,000,000` was not run for the same reasons as `stream each` (`container_tracker_capacity` + `~915 MB` feeds in 1 GiB RAM).

---

## 5. Step-by-Step Comparison With the 2026-11-02 Manual Ramp

Prices below use the identical owner cost basis for both runs (`$30/inst`, `$2.50/M` Class A, `$0.25/M` Class B, `$0.015/GB-mo`).

| Series | Entities | 2026-11-02 Manual (inst / shards, p99, $/mo, $/ent, pass) | 2026-12-12 #149 Autoscale (win inst / shards, p99, $/mo, $/ent, verdict) | Change |
|---|---:|---|---|---|
| `stream one` | 10 | 1 / 1, —, $32.46, $3.25, PASS | 1.0 / 1, 328 ms, $45.64, $4.56, PASS | +$13.18/mo (+$12 fleet + $0.84 telemetry) |
| `stream one` | 100 | 1 / 1, 329 ms, $32.46, $0.325, PASS | 1.0 / 1, 329 ms, $46.73, $0.467, PASS | +$14.27/mo (fleet + telemetry) |
| `stream one` | 1,000 | 1 / 1, 360 ms, $34.41, $0.0344, PASS | 1.0 / 1, 363 ms, $51.69, $0.0517, PASS | +$17.28/mo (fleet + telemetry) |
| `stream one` | 10,000 | 1 / 1, 375 ms, $52.10, $0.00521, PASS | 1.0 / 1, 399 ms, $69.48, $0.00695, PASS | +$17.38/mo (fleet + telemetry) |
| `stream one` | 100,000 | 1 / 1, 453 ms, $121.11, $0.00121, PASS | 1.17 / 6, 534 ms, $294.17, $0.00294, PASS (all workload bars) | **2.4× cost** (6 shards vs 1: A 30.6 vs 10.8/s, B 93.5 vs 32.6/s) |
| `stream one` | 1,000,000 | 1 / 1, 490 ms, $300.74, $0.000301, PASS | 34.6 / 36, 630 ms, $3,927.21, $0.00393, FAIL create (99.1% created, 99.97% win held) | **13.1× cost** (`HANDLE_MAX_RESIDENT=8192` split to 36 shards & RSS scaled to 36 inst vs 1/1) |
| `stream each` | 10–10,000 | 1 / 1, 327–362 ms, $32.46–$52.03, PASS | 1.0 / 1, 332–439 ms, $45.65–$69.58, PASS | Same +$13–$18/mo fleet + telemetry overhead |
| `stream each` | 100,000 | 8 / 8 (manual), 420 ms, $521.10, $0.00521, PASS | 1.0 (peak 2) / 3, 424 ms, FAIL create (`32,063/90k`, `container_tracker_capacity`) | Manual pre-provisioned 8 inst passed; autoscale started on 1 inst and hit 32,768 tracker cap during burst |
| `queue one` | 10–1,000 | 1 cell / 1, 558–615 ms, $32.46–$39.91, PASS | 1.0 / 1, 522–562 ms, $45.63–$53.86, PASS | Slightly lower p99; +$13–$14/mo fleet + telemetry |
| `queue one` | 10,000 | 1 cell / 1, 860 ms, $93.76, $0.00938, PASS | 1.0 / 2, 723 ms, $117.11, $0.0117, PASS | Split to 2 shards cut p99 by 16%, +25% cost |
| `queue one` | 100,000 | 2 cells / 2, 1,158 ms, $236.19, $0.00236, PASS (1 cell failed) | 1.63 / 6, 895 ms, $493.29, $0.00493, FAIL create (99.6% created, 100.0% held, 0 touch err) | **23% lower p99** on 1–2 autoscaled inst; **2.1× cost** from 6 shards' WAL/SST ops |
| `queue one` | 1,000,000 | 32 cells / 32, 1,554 ms, $3,582.66, $0.00358, PASS (16 cells failed) | 7.99 / 39, 850 ms, $4,706.22, $0.00471, FAIL create (98.3% created, 98.4% step held, 0 sheds) | **4× fewer instances** (7–9 vs 32) & **45% lower p99** (850 vs 1,554 ms); +31% cost from 39 shards' Class B SST reads (`3,185/s` vs `767/s`) |
| `queue each` | 10–10,000 | 1 cell / 1, 550–837 ms, $32.46–$93.63, PASS | 1.0 / 1→2, 530–713 ms, $45.70–$120.79, PASS | Lower p99 at 10k (713 vs 837 ms); +$13–$27/mo |
| `queue each` | 100,000 | 4–16 cells, FAIL (create 500s on S3 GET) | 1.0 (peak 4) / 6, 799 ms, FAIL create (`62,670/90k`, `container_tracker_capacity`) | S3 GET 500 bug gone; instead hit 32,768 per-instance tracker cap during burst |

---

## 6. Key Findings

1. **Shard splitting, fleet autoscaling, and Native Queues on one fleet all work end-to-end under real WAN load with zero sheds and zero OOMs.** Across all 24 runs — including growing `stream one` from `1→36` shards / `1→36` instances and `queue one` from `1→39` shards / `1→12→7` instances under live traffic — there were **zero admission sheds and zero OOM kills**. For `queue one 1,000,000`, Native Queues + `#149` cut instance count by **4×** (`7–9` instances vs `32` separate cells on 2026-11-02) and nearly halved p99 latency (`850 ms` vs `1,554 ms`).
2. **Instantaneous 10× creation bursts outrun one-at-a-time shard splitting.** Because `#149` clamps `desired.count <= shards` and splits one leaf at a time with `SHARD_EMERGENCY_SUSTAIN_SECS=45` + `SHARD_TOPOLOGY_COOLDOWN_SECS=60`:
   - In **`each` tenancy at `100,000`**, creating 90,000 new tenants in 2–4 minutes on 1–2 instances immediately saturates the `32,768` per-instance container quota tracker (`503 container_tracker_capacity`), rejecting 57,937 creates (`stream each`, started on 1 shard) and 27,330 creates (`queue each`, started on 2 shards). Notably, commit `2f4437ac` *does* now sweep idle trackers (dropping `tracked_projects` from `32,768` back to `9,885` after the burst), so gradual onboarding — like the local ramp's stepped `10k→20k→40k→70k→100k` — would hold, whereas an unpaced 90k-tenant burst fails.
   - In **`one` tenancy at `100,000` (queues) and `1,000,000` (streams & queues)**, mid-create shard splits caused `503 forward_failed` and `503 shard_opening` storms that exhausted the driver's 10 create retries on `0.4%`–`1.7%` of new entities (`401` at `queue one 100k`, `8,190` at `stream one 1M`, `15,144` at `queue one 1M`).
3. **`SCALE_IN_SECS=300` vs `SHARD_SPLIT_SUSTAIN_SECS=600` causes a `1↔2` instance sawtooth.** At `stream one 100,000`, `streams-2` repeatedly scaled in after 5 quiet minutes (`SCALE_IN_SECS=300`) while another shard was halfway through its 10-minute `SHARD_SPLIT_SUSTAIN_SECS=600` timer, only to scale right back out on `instance_full` 5 minutes later (`1→2→1→2`). The local compressed ramp never saw this because it set `--scale-in-secs 0` and compressed split sustain to 10 s.
4. **Small `HANDLE_MAX_RESIDENT=8192` dominates steady-state cost at 100k–1M entities.** Splitting `1,000,000` tiny streams into **36 shards** (and `1,000,000` queues into **39 shards**) multiplies per-shard WAL puts, compaction, and cold SST reads (`shard` tier alone is `$2,391/mo` for `stream one 1M` and `$4,244/mo` for `queue one 1M`), plus RSS-triggered scale-out pushed `stream one 1M` to 36 instances (`$1,038/mo` compute, still slowly scaling in at 7,200 s). As a result, cost/revenue remains far above 1× for hourly-touched tiny entities (`63.8×`–`85.2×` for streams at 100k–1M; `7.3×`–`7.6×` for queues at 100k–1M).
5. **Billing rollup and telemetry overhead is modest (`$1.92–$5.65/mo` at 100–10k, `$21–$96/mo` at 100k–1M streams, `<$5/mo` for queues)** — only `0.1%`–`7.2%` of total cell cost. The fixed fleet heartbeat/listing baseline (`~$12.02/mo` at 1 instance) is larger than telemetry at low counts.
