# queues-cost: the native-queue cost benchmark rig

This rig runs the benchmark defined in
[docs/QUEUES-PRICING-BENCHMARK.md](../../docs/QUEUES-PRICING-BENCHMARK.md).
It replays Prisma's control-plane queue traffic against a server's
`/v1/queues` routes on the local costab rig. It measures what the server
spends at the object store and in CPU and memory, prices those costs for a
30-day month, and prints the verdict against the Cloudflare Queues ceiling.
The rig follows [docs/COST-METHODOLOGY.md](../../docs/COST-METHODOLOGY.md):
s3lite at 25 ms per operation, whose `/_s3lite/stats2` ledger is ground
truth, and the soak7 server environment of `bench/costab/run-soak.sh`. The
default ports are 9500 and 8090.

| File | Role |
|---|---|
| `scenario.json`, `cf_bill.py` | the scenario and the Cloudflare bill and ceiling; `--measured costs.json` prints the verdict |
| `schedule.mjs` | the replay's schedule, rate and fate math (pure functions) |
| `replay.mjs` | the generator: creates the queues, produces, consumes, verifies, writes the summary |
| `prices.mjs` | the pricing math (pure functions): windows, months, terms, the floor share, `costs.json` |
| `collect.mjs` | the instruments (`mark`, `sample`; a local process, or a Compute instance in field mode) and the pricing (`price`, `idle`) |
| `fixtures/cpu-log.txt` | a Compute wrapper CPU log for the field-mode tests |
| `coexist.mjs` | streams and queues on one shard: the stream load, the four coexistence arms and their report |
| `run-ab.sh` | the orchestration: `ab`, `idle`, `standalone` and `coexist` modes |
| `fake-server.mjs` | an in-memory `/v1/queues` (and the few `/v1/streams` routes `coexist.mjs` uses) for the tests and the rig self-test; never measured |
| `*.test.mjs`, `tests.mjs`, `package.json` | `node --test bench/queues-cost/` (the package's `main` runs every test) |

All of it is Node 20+ ESM with no dependencies, plus bash 3.2 and Python 3
for `cf_bill.py`.

## Prerequisites

- A server binary that serves `/v1/queues` (the API contract of 2026-10-23).
- The census-capable `s3lite` binary (`target/release/s3lite`, overridable
  via `S3LITE_BIN`).
- The stream key file outside the tree: `~/.streams-soak/costab-streamkey.txt`,
  as costab uses it, or `COSTAB_KEY_FILE`. The bearer token is generated per
  run into a private temporary directory, which is removed when the run
  exits. No secret is ever written to a command line or to the results.
- `bench/awsbench/target/release/awsbench` (overridable via `AWSBENCH_BIN`)
  for the baseline co-tenant (`BENCH_SHAPE=wide` with as many active streams
  as streams and no scanner).
- An idle machine. Run one run at a time and no builds during a run
  (methodology invariant 4; AGENTS.md: one heavy leg per machine). Start a
  multi-hour run in the background.

## The runs

Each mode runs two arms, one after the other. Each arm gets a fresh s3lite
and a fresh `PATH_PREFIX`. An arm goes through these steps: boot, mark `t0`,
set up the baseline, `WARMUP_S`, mark `start`, the measured `DURATION_S`
(split at `burst_end` when `BURST_WINDOW_S` is set), mark `end`, the
replay's drain, mark `final`, teardown. Only `start`..`end` is priced.

| Run (benchmark §6) | Command |
|---|---|
| **1x A/B (gated)**: 48 h each arm; the first 24 h holds the month-start invoice burst and is counted once | `DURATION_S=172800 BURST_WINDOW_S=86400 bench/queues-cost/run-ab.sh ab q1x <server> <out>` |
| **10x A/B**: 2 h each arm at the busiest-hour shape | `SCALE=10 PROFILE=peak DURATION_S=7200 WARMUP_S=4800 bench/queues-cost/run-ab.sh ab q10x <server> <out>` |
| **100x A/B** | the same with `SCALE=100` |
| **Idle**: 6 h, consumers connected, no messages | `DURATION_S=21600 bench/queues-cost/run-ab.sh idle qidle <server> <out>` |
| **Standalone 1x**: 24 h, a dedicated cell (reported) | `DURATION_S=86400 bench/queues-cost/run-ab.sh standalone qsa <server> <out-sa>` |
| **Coexistence**: streams and queues on one shard, about 14 min | `bench/queues-cost/run-ab.sh coexist qco <server> <out>` |

- **Warm-up at peak.** The peak runs use `WARMUP_S=4800` because the Stripe
  queue spreads `deliverAt` over 80 minutes. Until that spread has filled,
  the scheduled backlog, and with it the stored bytes, is still growing.
  Each arm then lasts about 3 h 20 min plus the drain.
- **Standalone in the verdict.** To fold a standalone run into an A/B
  `costs.json`, set `STANDALONE_DIR=<out-sa>` on the `ab` run. You can also
  re-price afterwards:
  `node bench/queues-cost/collect.mjs price --a <out>/A --b <out>/B --sa <out-sa>/A --sb <out-sa>/B --scale 1 --out <out>/costs.json`.
- **Idle baseline.** The idle run keeps the baseline (`BASELINE=1`), as §6
  says ("no object requests beyond the baseline"). `BASELINE=0` gives the
  exact signal of an otherwise idle cell. `IDLE_TOLERANCE` (default 0) is
  the allowed excess over arm A, as a fraction of arm A's rate.
- **Compression.** `COMPRESS=K` runs the day shape K times faster at the
  same rates per second. Cron firings come K times as often with 1/K of the
  messages each, and the deliverAt spread of a pass shrinks by K. Fixed
  per-message delays and retry delays do not change. The month figure is
  still the measured rate times 30 days, so compression changes cron
  spacing, not rates. Use it to explore; the gated 1x run is uncompressed.
  `run-ab.sh` refuses a burst window with `COMPRESS` other than 1.
- **The invoice burst.** The month-start burst is replayed only when
  `BURST_WINDOW_S` is set. Without a burst window, a rate-scaled window would
  count the burst in every hour of the month.
- **Shard count.** `QUEUE_SHARDS` (default 2) is the server's
  `INITIAL_SHARDS`. The queue product is priced on 2 shards per instance,
  so the gated runs use the default. `QUEUE_SHARDS=1` is the ceiling probe
  (what one shard holds). `QUEUE_SHARDS=4` reproduces the shape of every
  figure in `docs/QUEUES-PRICING-BENCHMARK.md` up to §11; report it apart,
  as a cross-check only. `run-ab.sh` records the count in each arm's
  `arm.json`, and `collect.mjs price` copies it into `costs.json`. It
  refuses `INITIAL_SHARDS` in `SERVER_ENV_EXTRA`, so the record is what
  ran.
- **Server posture.** `TOKIO_WORKERS` (default 2) and `ADMIT_RSS_SHED_MB`
  (default 500) are the 1 GiB shared cell's: the workers a 1-vCPU instance
  runs, and the shed line of `deploy/profiles/shared-cell.env`. Runs before
  2026-12-27 defaulted to one worker per host core and a 600 MB line. Both are
  recorded in `arm.json` and `costs.json` (`server`), a pair of arms that
  differ in either is void, and `SERVER_ENV_EXTRA` may not set them.
- **One arm A for several scales.** `ARMS=A` runs arm A and prices nothing;
  `ARMS=B ARM_A_DIR=<out>/A` prices an arm B against it. Both need the same
  windows, baseline settings, shards and posture.
- **Short windows.** `PROFILE=peak COMPRESS=160 REPLAY_ARGS="--delay-scale
  0.25"` shrinks the 80-minute `deliverAt` spread, the fixed delays and the
  retry delays to about 30 s, so a 45 s warm-up reaches a steady state at the
  scenario's rates. What a short window does not reach is the scenario's large
  scheduled backlog (cold pages, Class B) and long compactions (transfer in).
  Compare such runs with each other, never with the ceilings of §5.
- **Other settings.** `ARMS="B"` reruns one arm. `REPLAY_ARGS` passes extra
  flags to `replay.mjs`. `SERVER_ENV_EXTRA="K=V ..."` adds server
  environment, for example a queue feature flag or a commit window.
  `CELL_VCPUS`, `CELL_MEM_GIB` and `UTILIZATION` set the reference cell for
  the floor share.

**Coexistence** (`coexist`, benchmark §13). One shard by default. Each arm has
its own server and s3lite, and `coexist.mjs` drives and marks it:

| Arm | Load | Reports |
|---|---|---|
| `S` | the streams alone | append, tail-read and scan latency; the commit pump's flush rate |
| `C` | the same streams beside the replay (`SCALE`, 10) | the same, against S; queue latencies; the queue's Class A, Class B and bytes in per message over S; peak RSS |
| `I` | empty queues unwatched, then 66 parked consumers on them, then one message at a time a queue, immediate and scheduled | requests a minute over the unwatched queues; how long after `availableAt` a parked consumer gets the message |
| `D` | the streams while an operator lists 12,000 failed messages and cancels 18,000 of 100,000 scheduled ones | append latency and failures in each window, against a quiet one; how many failed messages one pass of the view reaches |

- The stream load is open loop: latency counts from the instant a request was
  planned for, so a stall is charged to every request it delays. Appends
  arrive at random at a rate that keeps the shard's commit pump at 50-60% of
  the flush rate its gap allows (`--append-rate`).
- A window of arm D ends when an append commits after the operator's last
  answer: a request that timed out still runs in the committer.
- `COEXIST_ARGS` passes flags to `coexist.mjs arm` (`ARM_DEFAULTS` there lists
  them), and `ARMS="S C"` runs some of the arms.

**Rig self-test.** This needs no real server. It checks the plumbing, marks,
sampler, pricing and verdict end to end in about a minute. The object-store
terms are zero because the fake keeps queues in memory. The verdict is
meaningless: the fake's own Node CPU is billed, so it usually prints
`NOT MET` and exits 1. Check that `replay.log` ends `VALID` and that
`costs.json` is written.

```bash
printf '#!/bin/sh\nexec node %s/bench/queues-cost/fake-server.mjs "$@"\n' "$PWD" > /tmp/fake-slate
chmod +x /tmp/fake-slate
S3_PORT=9591 SRV_PORT=9592 BASELINE=0 WARMUP_S=5 DURATION_S=20 DRAIN_S=30 \
  COMPRESS=1440 START_HOUR=9.9 \
  REPLAY_ARGS="--delay-scale 0.001 --handler-ms 1,5 --wait-ms 500" \
  bench/queues-cost/run-ab.sh ab selftest /tmp/fake-slate /tmp/qcost-selftest
S3_PORT=9591 SRV_PORT=9592 WARMUP_S=3 DURATION_S=8 SCALE=1 \
  REPLAY_ARGS="--delay-scale 0.001 --wait-ms 500" \
  COEXIST_ARGS="--failed 1500 --scheduled 3000 --cancels 1000x2 --probes 1 --immediate 1 --wait-ms 400" \
  bench/queues-cost/run-ab.sh coexist selftest /tmp/fake-slate /tmp/qcost-coexist
```

## Field mode

On a Compute instance there is no local server process to read and no
s3lite. Field mode lets `collect.mjs mark` and `sample` read the instance
instead. Pass `--cpu-log FILE --server URL --auth-file PATH` in place of
`--pid`. `price` and `idle` are unchanged. Run one queue instance per arm
(`docs/SCALE-VALIDATION.md` §3.2).

- **CPU** comes from the Compute wrapper's `cpu sample:` lines
  (`deploy/app-server/index.ts`; set `CPU_LOG_SECS=15` on the instance).
  Each line carries `boot_ms`, `t_ms` and `proc_cpu_s`, the cumulative
  CPU-seconds of the instance's processes since that boot. A reboot starts
  a new `boot_ms` from zero. The collector sums each boot's latest line, so
  a reboot inside a window adds the new boot's CPU instead of going
  negative. The dead boot loses only its CPU after its last line, at most
  `CPU_LOG_SECS` of it. Repeated lines from overlapping tails, cut-off
  lines and other log lines are skipped. One file holds one instance.
- **RSS** comes from `GET /v1/debug/load`, field `local.rss_mb`, with the
  bearer token read from `--auth-file`. The token never goes on a command
  line. The same token reads `/v1/debug/store` into `snaps/<tag>-store.json`
  at each mark, as before.
- **The tail.** `compute logs` streams until it is killed (the CLI that
  `bench/k2cost/field` pins). Keep only the CPU lines; the raw platform log
  is never stored. Run the tail for the whole arm, and always append (`>>`),
  never truncate:

```bash
compute logs "$VERSION" --tail 300 | grep --line-buffered 'cpu sample:' >> "$ARM/cpu.log" &
F=(--cpu-log "$ARM/cpu.log" --server "$U" --auth-file "$SECRETS/auth")
node bench/queues-cost/collect.mjs sample --dir "$ARM" "${F[@]}" &
node bench/queues-cost/collect.mjs mark --dir "$ARM" --tag start "${F[@]}"
# ... the replay (docs/SCALE-VALIDATION.md §3.2) ...
node bench/queues-cost/collect.mjs mark --dir "$ARM" --tag end "${F[@]}"
```

- **A mark** adds `cpu_source: "log"`, `cpu_t` (the newest line's
  `t_ms`), `cpu_boots` (`{boot_ms: proc_cpu_s}`) and `boot_id` (the
  server's, from `/v1/debug/load`). In two cases a mark refuses its CPU:
  `cpu_s` is null and `cpu_error` says why, and `price` then refuses the
  window ("no CPU sample"):
  - the newest line is older than `--cpu-max-age-s` (default 60, four
    15-second lines): the tail died, the instance slept, or the platform's
    log delay is longer (raise the flag);
  - the log lost a boot that the last mark with boots saw, or a boot's CPU
    went back: the file was cut or replaced. The window would read short or
    negative.
- **A sample** writes `cpu_s` and `rss_kb` when they could be read, and
  leaves out a field that could not. It never stops on a failed read; stop
  it with SIGTERM. It reads live bytes only with `--s3`.
- **Object-store terms.** Without `--s3`, a field mark records
  `ledger: false` and writes no s3lite snapshot. `price` needs the s3lite
  ledger at every mark, so it prices local arms only. In the field, Class A
  and Class B come from the `/v1/debug/store` snapshots
  (`docs/SCALE-VALIDATION.md` §4.2).

The unit tests (`collect.test.mjs`) use `fixtures/cpu-log.txt`, a log with
a reboot, a repeated line and a cut-off line.

## Outputs

`<out>/A/` and `<out>/B/` each hold:

| File | Content |
|---|---|
| `arm.json` | the arm, mode, label, `shards` (`QUEUE_SHARDS`), `tokio_workers`, `admit_rss_shed_mb`, the windows, scale and compression, and the binaries |
| `marks.jsonl`, `snaps/<tag>-{stats2,stats,store}.json` | at each mark: the s3lite ledger (Class A/B per tier and kind, `put_bytes`, `live_bytes`), the server's `/v1/debug/store`, its git commit, each shard's commit-pump counters, and the server process's CPU-seconds and RSS |
| `samples.jsonl` | every 10 s: CPU-seconds and RSS; every 60 s: the bucket's live bytes |
| `replay-summary.json` | arm B: the replay's counts, latencies, per-queue server stats and its validity |
| `replay-timeline.jsonl` | arm B: cumulative counters every 10 s (sent, delivered, delivered bytes, ...) |
| `server.log`, `s3lite.log`, `baseline.log`, `replay.log` | the processes' output |
| `stream-ops.jsonl`, `idle.json`, `admin.json` | coexistence arms: every stream request; arm I's probes; arm D's windows |

At the top of `<out>/`:

- **`costs.json`** (`ab` mode) has these fields:
  - `month_usd {fully_loaded, marginal, standalone}` at the owner's prices.
    This is what `cf_bill.py --measured` reads. `standalone` is null unless
    `STANDALONE_DIR` was given.
  - `month_usd_list`: the same three costs at Tigris list prices (the
    sensitivity).
  - `per_million_messages_usd`, over the scenario's messages a month at this
    scale (`messages_month`, the same count `cf_bill.py` bills).
  - `terms.marginal`: each term's monthly quantity and price. The terms are
    `class_a`, `class_b`, `transfer_in` (bytes PUT), `storage` (average
    bytes held), `cpu` (vCPU-seconds), `memory` (average RSS) and `egress`
    (bytes delivered to consumers).
  - `terms.floor_share`: the CPU share, the memory share, the larger of the
    two, and its dollars.
  - `months` and `windows`: the raw quantities per arm.
  - `shards`: the shard count both arms ran on, from their `arm.json`
    (null when unknown), and `shards_by_arm {a, b, sa, sb}`. Arms on
    different counts void the figure. A standalone pair on another count
    than the A/B pair gets a warning. An arm without the record (a run
    before `QUEUE_SHARDS`; those ran 4 shards) gets a warning.
  - `server`: the posture both arms ran.
  - `per_message`: Class A, WAL PUTs, Class B, SST GETs and CPU per 1,000
    messages sent and bytes in per message, as `marginal` (B − A) and for
    `arm_b` alone, with the send and completion rates. `rss_peak_bytes` is
    each arm's highest sample in the window.
  - `pump`: each shard's WAL flushes a second, their share of the rate the
    100 ms gap allows, and the requests and bytes a flush carries. A share
    over 100% means flushes that paid for themselves (32 requests or 128 KiB
    pending) and skipped the gap (`src/shard/pump.rs`).
  - `void` and `void_reasons`, and `warnings`.
- **`costs.txt`**: the same costs as a table.
- **`verdict.txt`**: `cf_bill.py`'s bill, its ceiling and `goal MET`,
  `NOT MET` or `VOID (...)`. The script exits 0 only on MET.
- **`standalone.json`** (`standalone` mode): read `month_usd.standalone`.
  It is the scenario's measured cost on an otherwise empty cell plus the
  whole cell floor. The `marginal` and `fully_loaded` values in this file
  belong to that dedicated cell, not to the gated figure.
- **`idle.json`** (`idle` mode): object requests and bytes per hour, arm B
  minus arm A, per tier, and the empty-claim rate. The verdict is
  `IDLE_CLEAN` or `IDLE_NOT_CLEAN`.
- **`coexist.json`**, **`coexist.txt`** (`coexist` mode): the four arms' report,
  with `void` and `void_reasons`.

**How costs are computed** (`prices.mjs`):

- **A month from the windows.** With one window, additive quantities are
  scaled to 30 days by rate, and averages (RSS, live bytes) are
  time-weighted. With a burst window, the burst window counts once and the
  steady window's rate fills the rest of the month.
- **CPU** is capped at `CELL_VCPUS` times the window, as Compute bills.
- **Marginal cost** is arm B minus arm A, term by term. Noise can make a
  term negative; it is reported as measured.
- **Floor share** is the floor ($95.3 a month) times the larger of two
  shares, each taken at the cell's planned utilization: the CPU share is
  marginal CPU-seconds over the cell's vCPU-seconds, and the memory share is
  marginal average RSS over the cell's memory. Fully loaded cost is the
  marginal cost plus the floor share.
- **Standalone cost** is the standalone pair's marginal cost plus the whole
  floor.

**Prices** (benchmark §6):

| Item | Owner's price | List price (sensitivity) |
|---|---|---|
| Class A requests | $3.75 per million | $5 per million |
| Class B requests | $0.375 per million | $0.50 per million |
| Storage | $0.015 per GiB-month | $0.02 per GiB-month |
| Transfer into Tigris | $0.01 per GB | |
| Memory | $0.006 per GB-hour (720 h) | |
| CPU | $0.064 per vCPU-hour | |
| Egress | $0.005 per GB | |

## What the replay does

- **Queues.** It creates one queue per scenario queue, named `qb-<name>`.
  - `maxAttempts` comes from the scenario.
  - The backoff is a constant retry delay: `initialMs = maxMs = retry_delay_s`,
    at least 1 s, with `multiplier 1`. Every retry op also carries the delay
    explicitly.
  - `leaseMs` is 30000.
  - The budgets are twice the backlog the shape can hold, and never below
    the defaults. At 100x the Stripe queue's 80-minute spread holds about
    4.5 M scheduled messages.
- **Producers.** They follow `schedule.mjs`:
  - **Stripe**: 14 sweeps a day in batches of 100, with `deliverAt` spread
    uniformly over 80 minutes.
  - **Spend-limit usage and enforce**: hourly sweeps.
  - **Offer limits**: hourly sweeps plus domain events, with a 10 s delay.
  - **Vercel usage**: 12 runs a day with a 2-minute delay.
  - **Notifications**: bursts at 10:00, 10:30 and 12:00.
  - **Invoices**: the month-start burst at the peak-hour rate, with 5 s and
    60 s continuations.
  - **Other queues**: single sends spread evenly.

  Bodies are JSON of the queue's average size and carry `{i, s, f}`: the
  queue index, the sequence number and the fate.
- **Consumers.** Per queue, the number of loops is at least the scenario's
  concurrency (or 2), enough for twice the peak rate, and at most 64. Each
  loop claims up to 10 messages (`leaseMs` 30000, `waitMs` 20000), sleeps a
  handler latency drawn uniformly from 50-500 ms per batch, and settles the
  batch with its next claim (`settle` on `:claim`, as the SDK's `QueueRunner`
  sends it). `--settles alone` settles each batch in a request of its own
  instead, for a server without edge #321 or to price the difference. Each
  message is settled by its fate:
  - **ack**;
  - **retry once, then ack**: at the rate that reproduces 1.0032 deliveries
    per message;
  - **retry to exhaustion**: at the dead-letter rate. The invoice queue
    fails 36.5% of its messages after all 6 attempts. With its 2.826
    deliveries per message, the scenario implies that every other invoice
    succeeds at once. The last attempt is a `retry` (the server exhausts it
    into failed), or an explicit `fail` with `--final-op fail`.

  Fates are a low-discrepancy sequence per queue, so the rates are exact
  rather than sampled.
- **Validity.** `ok: true` requires all of the following. Anything else
  voids the run, and `cf_bill.py` then prints `VOID`.
  - Zero unexpected errors. These include network errors, non-2xx answers
    other than retryable 429/503, stale or expired settles, deliveries after
    a terminal settle, and foreign or unknown bodies.
  - For every queue, the server's `due + scheduled + leased + retrying`
    equals the replay's sent messages minus those acked and failed (none
    lost).
  - The server's `failed` and `counters.{sent, acked}` equal the replay's
    counts.
  - The drain ends quiet: nothing due, leased or retrying, within
    `--drain-s`. Messages still scheduled are legitimately pending.
  - Once a queue has 1,000 terminal messages, its dead-letter rate is within
    0.02 of the scenario's.
- **Summary** (`replay-summary.json`) holds:
  - totals (`sent`, `delivered`, `acked`, `retried`, `failed`, `claims`,
    `empty_claims`, `settling_claims`, `throttled`, `pending`, `lost`, ...);
  - latency p50/p99 for `send`, `settle` (requests that settled and did not
    wait for work: a settle alone, or a claim of work already due that carried
    settles), `claim` (which includes the long poll's wait), `claim_ready` (claims issued when one of their messages was
    already due), `lag` (a first delivery's claim time minus `availableAt`),
    `lag_scheduled` (the same, for messages sent with a delay) and `send_lag`
    (schedule to send), over the whole run, warm-up and drain included;
  - per queue: its counts, the server's stats, the checks, and observed
    against expected rates.

## Assumptions to confirm (marked ASSUMPTION in `schedule.mjs`)

- The offer-limit queue is half hourly sweep and half domain events, and the
  10 s delay applies to both.
- Hourly sweeps are staggered: spend usage at :05, offer at :10, spend
  enforce at :15 and Vercel usage at :20.
- Notification bursts are weighted 0.45 at 10:00, 0.45 at 10:30, 0.05 at
  12:00, with 0.05 steady. This puts 90% of the day in the 10:00 hour,
  against the measured 89.6%.
- Invoice continuations alternate between 5 s and 60 s delays. The burst
  day is 82% of the week's writes and the other six days share 18%.
- The peak profile runs every queue at its own peak hour, scaled so the
  peaks add up to the measured busiest hour (62,904). It is flat within the
  hour.
- The reference cell for the floor share is one 1 vCPU / 1 GiB instance at
  60% planned utilization (the local rig is one server instance).
- The server posture is costab's soak7 environment, except for the shard
  count (`QUEUE_SHARDS`, 2, where soak7 has 4), `TOKIO_WORKERS` (2) and
  `ADMIT_RSS_SHED_MB` (500). It is not the `shared-cell`
  profile on `compute-1g`. The shared-cell profile needs the platform
  emulator's authentication, as `bench/k2cost` does.
