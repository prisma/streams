# Scale validation for #149: a cell that grows and shrinks itself

Status: guide, 2026-11-09 (scaling package S7), a companion to
`docs/SCALE-VALIDATION.md`, whose rules hold here except its fixed
topology (§1.3) and the two topology rows of §1.5.


prisma/streams#149's "done when": a cell starts with `FLEET_MIN=1`,
`FLEET_MAX=64` and one shard. The same ramp, from 10 to 10,000,000 tiny
streams with one tenant and with a tenant each, holds at least 98% of
touches with a p99 of at most 2 s at every step, while the cell grows its
shards and its instances by itself. At the low steps it runs on one
instance with few shards. When the load goes, it merges shards and scales
back in. This section is how to run that on Compute. It replaces nothing
above: §1.2's binary rules, §1.4's environment (except the topology rows)
and §1.6's forwarding rules all apply.

## 1. Before the run

- **The commit.** Splits (S4), triggers (S5) and merges (S6) must be on the
  slate commit you build. Each lands with its own DSTs, and CI's `topology`
  job runs them (S7). Check that the job is green for the commit
  (`scripts/dev/ci-status.sh <sha>` prints `CI_GREEN`). A commit without
  split and merge cannot pass this run: an instance beyond the shard count
  owns nothing (#149 §2).
- **The local gate.** This Compute run, Habanero's, starts only once #149
  is closed, after the local runs of §6 have held, the confirmation run
  last. It does not start early, and nothing is posted on #149 before then
  (owner, 2026-11-10).
- **Names.** Once edge change #253's API part is on the commit, a stored
  tenant is a **container**: the usage route is
  `/v1/containers/{container}/usage`, the wait route
  `/v1/containers/{container}/live:wait`, the internal header
  `streams-internal-container`, error codes `container_*` instead of
  `project_*`, and environment names `CONTAINER_*`, with `ACCOUNT_ID`
  removed. The old routes answer 404. Until #253 lands, everything above
  keeps its project names. Check which one you have before writing any
  client or env file:

```bash
git grep -q '/v1/containers/' <commit> -- src && echo containers || echo projects
```

## 2. Topology and size

| Setting | Value | Why |
|---|---|---|
| Instance size | 1 vCPU, 1 GiB (`deploy/profiles/compute-1g.env`) | the size the profiles certify. The size comparison (P5.0, 2026-11-08, program notes) found no larger size cheaper per unit of work for tiny tenants. For small ones, 2 vCPU, 4 GiB was 15% cheaper. Medium tenants were measurable only on 1 GiB. The owner decides any change. `PROJECT_SHARE_K` (8) and the wait pool stay at today's fixed values for #149, whatever the size (owner, 2026-11-10, RULES.md: "Let's keep todays fixed values for now") |
| `INITIAL_SHARDS` | 1 | the cell starts on one shard; splits make the rest |
| `FLEET_MIN`, `FLEET_MAX` | 1, 64 | the cell grows from one instance, up to #149's 64 |
| `PATH_PREFIX`, `FLEET_PREFIX` | fresh for every run, on a fresh bucket | as §1.3: a reused prefix keeps the old topology |
| Split and merge triggers | the binary defaults: set none | SCALING-DESIGN rev 4 §4.3. Any `SHARD_SPLIT_*`, `SHARD_MERGE_*`, `SHARD_EMERGENCY_*` or `SHARD_TOPOLOGY_*` value other than the default voids the run |
| `SCALE_*` | the binary defaults: set none | the fleet's own hysteresis (scale out on load that lasts, scale in only after a window, one instance at a time) is what the run measures |

The shards an instance may hold are capped by the profile's ceiling
(SCALING-DECISIONS Q4). An instance at the ceiling refuses a split with
`split_refused: "instance_full"` in its heartbeat, and the fleet adds an
instance instead. More than 64 leaves, or more than `FLEET_MAX` instances,
is refused with `topology_at_max`. Either one before the last step is a
finding to report, not a reason to stop.

## 3. Compute's scaling mode

Run the service in Compute's **external** scaling mode. In that mode Streams
sets its own instance count, the fleet's desired count
(`fleet.desired.count` on `/operator/data.json`), and Compute applies it
within a second, with no delay of its own (Compute, 2026-11-09). All the
hysteresis is therefore Streams', and the run measures exactly that. Do not
run it in Habanero's `auto` mode: auto applies its own scale-out and
scale-in windows on top of Streams', and the result is no longer the
cell's.

Record every change of the desired count with its published `reason`, and
every change of the live count, with timestamps (§7).

### 3.1 One service per ordinal, each with its own environment

The fleet names its members by ordinal. For a published count N, the ring's
active set is exactly the instances named `streams-1` to `streams-N`, less
any dark, stalled or draining one (`planning::active_members`,
`src/fleet/planning.rs`). An instance named anything else never joins the
ring. The desired set is therefore always the first N ordinals, and
`streams-1` is always in it, since the count is floored at 1 and at
`FLEET_MIN`. Deploy the cell as up to `FLEET_MAX` services, one per ordinal
(as `bench/k2cost/field/deploy.py` and `bench/fleet/deploy-fleet.sh` do).
Give each its own environment, on top of SCALE-VALIDATION.md §1.4:

| Variable | `streams-1` | `streams-i`, i ≥ 2 |
|---|---|---|
| `INSTANCE_NAME` | `streams-1` | `streams-i` |
| `SELF_URL`, or the resolved `fleet/urls.json` | its own address | its own address |
| `ROLLUP` | `1` | `0` |

Under external mode, Compute must start and stop **ordinals**: on a count of
N it runs `streams-1` to `streams-N`, and on a scale-in it stops the highest
ordinal first. It must never stop `streams-1` while the cell runs. The
ring drops an instance above N on its own, but `streams-1` alone runs the
usage rollup (RUNBOOK, "ROLLUP=0 on ingestion instances"). If Compute
cannot start ordinals but only identical replicas of one service, this
guide cannot be run: stop and report it. The fleet then has neither names
nor a rollup owner.

**Do not paste `deploy/profiles/shared-cell.env`'s `ROLLUP=1` onto every
ordinal.** The rollup's database is one path per cell (`<PATH_PREFIX>/rollup`).
Each instance that opens it fences the one that opened it before, and
nothing reopens a fenced rollup. What follows:

- The instance that booted last owns the rollup. Every other one logs
  `rollup step: Closed error: detected newer DB client` every 2 s for the
  rest of its life (P5.0's fleet ramp, 2026-11-08: seven of eight).
- Instances that boot together can fence each other while they open. Under
  `BILLING_MODE=required` the fenced one exits before serving, with
  `Error: BILLING_MODE=required: rollup DB must open before serving: Closed
  error: detected newer DB client`. Six of eight did so on the local rig on
  2026-11-10, booting within 0.53 s. Each restart fences the owner again.
- Once the owner is scaled in, no instance runs the rollup. Usage stops
  being applied, the stored cap stops moving, months stop closing, and
  `rollup.lastApplyAgeSecs` grows until the alert at 600 s (RUNBOOK, "What
  to alert on"). Meters read in that window are not the cell's.

Before the first step, check the env of every ordinal: `ROLLUP=1` on exactly
one, `streams-1`.

## 4. Held waits: what binds first

A held wait's memory, measured idle over HTTP/2 at 16,000 waits
(2026-11-08, program notes, the held-waits leg): 20.9 KB an SSE wait,
44.7 KB a long-poll and 54 KB a `live:wait` on a 1 vCPU, 1 GiB instance;
22.6, 49.0 and 47.3 KB on 2 vCPU, 4 GiB. Memory is therefore not the bound
at these densities: under the 500 MB shed line a 1 GiB instance holds about
8,700 long-polls or 17,000 SSE waits. The bound is the pool,
`SSE_MAX_CONNECTIONS` = 1,200 on the 1 GiB profile. The packing legs hit it
exactly: PACK-T at 3,000 tenants on 1 vCPU, 1 GiB parked 1,200 of 1,200 and
refused the rest (2026-11-08, program notes).

A forwarded wait is held on two instances (`docs/SCALE-VALIDATION.md` §1.6), so plan for twice the waits.

## 5. The workload and the bars

- **Ramp.** #149's: 10, 100, 1,000, 10,000, 100,000, 1,000,000 and
  10,000,000 tiny streams, each touched once an hour by one 400-byte append
  and one read of it from its start, with auth enforced. Run it twice: once
  with one tenant owning every stream, once with a tenant each. Each step
  adds its streams to the last step's. Hold each step for the hour a touch
  takes, after the cell has stopped resizing for 10 minutes. Resizing
  includes ownership moves: a shard moving between instances restarts the
  10 minutes, as a split, a merge or a change in the instance count does
  (gate decision meas149-rerun-10000, 2026-11-17, "The bar" 3).
- **A step holds** when every stream was created, at least 98% of the
  touches due were served at a p99 of at most 2 s, and no instance shed or
  was OOM-killed (#149's bars). The bar holds over the whole step, the time
  the cell spends reshaping for it included, not only once it has settled
  (owner, 2026-11-10, RULES.md). The settled and the reshaping figures are
  still reported apart, so a failure shows where it happened.
- **The client the bar measures** is the official one (gate decision
  meas149-reshaping, 2026-11-16, "The bar"). The driver sends a refusal
  again exactly as `@prisma/streams` does (`sdk/src/index.ts` `req`,
  `refusalWait`, `plainAppendReplays`):
  - again: an append's `503` whose body says `"retryable": true` and whose
    code is not `outcome_unknown` (a `503 shard_splitting`, an append held
    past a split's pause, known unwritten: `AppendErr::Splitting`); a
    read's retryable `503`; a retryable `429`; a `409 not_stream_owner`
    (decided before any write, edge change #264); a read's transport
    failure.
    The wait is `Retry-After` clamped to [0, 5] s (1 s without one), within
    four attempts; after them only a `503` that carries `Retry-After`,
    until 15 s after the first attempt (a `409` surfaces after the four);
  - not again, a failed touch: `outcome_unknown`, an append's transport
    failure (a plain append is never replayed), a read's `409
    not_ring_owner`, anything else. A failed touch
    counts against the 98% and is reported; the bar does not also ask for
    zero.
  - A touch's latency runs from its first attempt to its last answer,
    waits included, for every served touch, and the p99 bar (2 s) applies
    to the worst window. So a touch that waited out one `Retry-After: 1`
    lands near 1.2 s and holds; a touch held 5 s breaks the p99 once more
    than 1% of a window shares it.
  - Unchanged: no shed (a retried `429` is still admission's shed and
    fails the step), no OOM, every stream created, the low steps, the
    drain and its read-back.
  - Reported beside the verdict, per window and for the step, never
    gating (`first_attempt`): the share of the touches due served with no
    request sent again, the first-attempt refusals by request, status and
    code, and the requests sent again. Every refusal class in a passing
    run is named in the #149 record with its designed cause; a class
    without one is a finding. Where the first-attempt share of a step is
    under 0.98, that is reported as a finding even when the step holds.
  - The driver's copy of the rules is pinned by the SDK's own table
    (`sdk/scripts/refusal-schedule.json`): the SDK's test and
    `bench/ramp/test_ramp.py` both check it. The Compute run (Habanero's
    bench) uses the same rule, or reports first-attempt figures only and
    says so.
- **Low steps.** At 10, 100 and 1,000 streams the cell must run on one
  instance with at most 2 shards.
- **Drain.** After the last step, stop the load and keep the service up.
  The run holds when the cell is back on one instance with at most 2
  shards. Record when each merge and each scale-in happened. Size the wait
  from the binary defaults:
  - The first merge waits for the longer of `SHARD_SPLIT_REVERSAL_MIN_SECS`
    (43,200 s since the last split) and `HANDLE_IDLE_EVICT_SECS` plus
    `SHARD_MERGE_SUSTAIN_SECS` (600 + 21,600 s). A leaf goes quiet only once
    its handles idle out. The two clocks run at once.
  - Each further merge waits one `SHARD_TOPOLOGY_COOLDOWN_SECS` (60 s) plus
    the merge itself (about 30 s).
  - A merge whose halves sit on two instances first co-locates them: one
    `REBALANCE_MOVE_COOLDOWN_SECS` (60 s) plus one policy pass (10 s,
    `policy_loop::PERIOD`). On a count-balanced fleet that is most merges,
    so charge it to every one.
  - Each scale-in waits one `SCALE_IN_SECS` window (300 s) plus a cooldown,
    one instance at a time. There is no scale-in while a merge's intent is
    live.
  - At the top of the ramp the cell holds 64 leaves (below), so from 64
    leaves and N instances that is 43,200 + 62 × (90 + 70) + (N − 1) × 360 s:
    about 15.9 h at 12 instances and 21.1 h at 64. The co-locations are
    4,340 s of that, about 8%. Allow a quarter over that before calling the
    drain failed.
- **What drives the splits.** A leaf splits at 70% of `HANDLE_MAX_RESIDENT`,
  16,384 handles on the 1 GiB profile (edge change #294, raised from 8,192),
  so 11,468 streams. Since edge change #312 a leaf counts only the handles
  nothing can evict: streams appended to since the last seal, which comes at
  most 45 s after a record, and streams a request holds. Before it, a leaf
  counted every resident handle, and a handle stays resident
  `HANDLE_IDLE_EVICT_SECS` (600 s) after its touch. The table below is that
  older count, which the new one never exceeds, so its leaves are now upper
  bounds. `SHARD_APPENDS_CEILING`, 5,000 a second, never binds
  here: 10,000,000 hourly touches are 2,778 a second. With an hourly touch,
  about one stream in six is resident at a time:

  | Streams | Leaves on Compute | Leaves locally (60 s touch, 10 s idle-out) |
  |---:|---|---|
  | 10,000 | 1 | 1 |
  | 100,000 | 2 | 2 |
  | 1,000,000 | 16 | not run (§6.1) |
  | 10,000,000 | 64, every leaf full: expect `topology_at_max` | not run |

  The table is the steady state. Creating a step's streams touches every
  stream within a minute, and that burst can leave them all resident: under the
  prior 8,192 cap (5,734 split line), 10,000 streams locally left 10,003
  resident and forced a split (gate decision meas149-rerun-10000, 2026-11-17,
  (g)); at 16,384 (11,468 split line, edge change #294) 10,000 fits on 1 leaf.

  At 10,000,000 streams `topology_at_max` is the expected outcome, not a
  finding. Whether the step still holds is what it shows. On Compute
  every touch reloads its handle, so the p99 is the cold path's.
- **Waits.** A tiny tenant parks one wait. Plan the pool from §4's
  figures: the 1 GiB profile parks 1,200 waits an instance, so the tenant
  each arm needs more instances for its waits alone (about 1 per 1,200
  tenants, twice that for forwarded waits) before anything else binds.

## 6. The local compressed ramp (the gate)

`bench/ramp/ramp.py` runs the same ramp on the Mac, in Linux containers with
Compute's 1 GiB class limits, compressed 60x: a touch every 60 s instead of
an hour, so a step carries 60 times the cloud's touch rate at the same
stream count. A Scaler stands in for Compute's external mode: it starts and
stops servers as `fleet.desired.count` says, with no delay of its own.

Scaled with `--set`, by 60x where the constant is a time window:
- `SHARD_SPLIT_SUSTAIN_SECS` 600 → 10;
- `SHARD_MERGE_SUSTAIN_SECS` 21,600 → 360;
- `SHARD_SPLIT_REVERSAL_MIN_SECS` 43,200 → 720;
- `HANDLE_IDLE_EVICT_SECS` 600 → 10, so a 60 s touch period leaves the same
  share of streams resident as an hourly touch on Compute. No lower bound
  but 0, which `STREAMS_AUTH_MODE=enforce` refuses; idle handles are
  evicted every 5 s.
- `REBALANCE_RETURN_SECS` 300 → 5, the window after which a split's
  children may leave the split's actor (return-home or count balance). The
  first ruling (meas149-reshaping, 2026-11-16) required it and the F2 ruling
  assumed it. The rerun at 94e07955c ran it at 300, and its return came 299 s
  after the split (meas149-rerun-10000, (g)).
- `SHARD_TOPOLOGY_COOLDOWN_SECS` 60 → 10, and `REBALANCE_MOVE_COOLDOWN_SECS`
  60 → 10, the override cooldown that also gates an operation. Neither has
  a lower bound in the code (0 is accepted). The policy's 10 s tick and the
  fleet's 2 s tick are their floors.

The three values above (idle-out 10 s, both cooldowns 10 s) are the
owner's for the official local run (2026-11-10, RULES.md), on top of the
three sustain and reversal compressions.

These stay at the binary defaults:
- `SHARD_EMERGENCY_SUSTAIN_SECS` (45 s, now slower than the normal line,
  so the emergency path is not shown locally);
- `SCALE_IN_SECS` (300 s);
- the fleet's 30 s scale-out sustain;
- the policy's 10 s tick.

Each step first settles. Its streams are touched in 60 s chunks until the
shards, which instance owns each, the topology version and the live count
have held still for `--settle-secs`, then the step is measured. The bound,
`--settle-max-secs auto`, is 300 s plus one cooldown and 30 s per leaf the
step adds, counting three streams in four, the most a 60 s chunk leaves
unsealed under a 45 s seal (§5, edge change #312): 300 s at 12,000 streams
(9,000, on 1 leaf at 16,384 handles; 340 s at 16,000 with a 10 s cooldown),
and 580 s at 100,000 (8 leaves). It is not a check, the bar is. Every
chunk's served share, p99, errors by code and sheds are kept beside the
settled figures. The bar applies to the chunks too: the step's served share
counts every chunk's touches and the measured window's, against the touches
due over both. Its p99 is the worst window's, and its sheds are both
windows'. The step reports `settled_window` and `reshaping` apart.

Two rig limits matter at the top step:
- **The driver.** It paces touches over workers sized from the rate,
  32 s per worker, so a touch whose append and read each wait out the
  client's 15 s ride-through does not cost its worker the next tick (an
  earlier 2,000-worker cap left each worker 120 ms at 1,000,000 streams,
  below the append p99, and skipped healthy touches). A tick a worker
  still drops is counted (`skipped`). Compressed 60x, a step's touch rate
  is its count over 60 s: 1,667 a second at 100,000 streams (53,337
  workers, async tasks), 16,667 at 1,000,000.
- **What a failed step leaves.** The servers log `streams_slate::topology`
  and `streams_slate::fleet` at INFO (a split's `pause_ms`, every move).
  A window that fails keeps the bench's per-second counts, served and
  every refusal and failure by code, in `seconds-<count>-<window>.json`.
  Every sample records admission's sheds by kind (`shed_by`: in-flight,
  RSS, survival), and each window sums them (`sheds_by`). A failed step
  keeps the host store running for its analysis (`host-store.pid`); the
  next run refuses to start beside it.
- **The store.** s3lite runs on the host, so a top step's GBs stay out of
  the container VM. Its live size is recorded per step.

The local ramp's top step is **100,000 streams** (owner's proviso,
2026-11-10: 1,000,000 only if `meas-149-rig` held it, and it did not).
`meas-149-rig` (a fixed 8 instances, 8 shards, one tenant, slate dbfed12ca,
2026-11-10) gave:
- **100,000: held.** 1.000 served, p99 273 ms, 0 sheds. The driver used 29%
  CPU, 100 MB and 559 descriptors, with no late ticks.
- **1,000,000: failed on the driver and the cell's envelope.**
  - Every stream was created (5,228 a second, 0 errors). Then 3 of 151,431
    touches reached the cell, and the rest were `error sending request`
    to the router.
  - The driver was at 599% CPU, 2.7 GB and 29,784 descriptors, the
    container's ephemeral port range, with every tick late.
  - 16,667 touches a second is also past the fixed cell's envelope (8 ×
    `CELL_ENVELOPE_REQUESTS_PER_SEC` 1,411 = 11,288). It is past the Mac's
    cores too: about 32 one-vCPU servers at that step, beside the driver.

1,000,000 and 10,000,000 streams, and 16 to 64 instances, are Compute's,
through Habanero (§1 to §5).

### 6.1 What the local run cannot show

At 100,000 streams with a 10 s idle-out about 16,700 streams are resident,
so the cell reaches at most about **2 leaves** (§5's table, an upper bound
since edge change #312). The local run shows the
whole loop at that depth: one shard and one instance at the low steps,
splits and scale-outs by the cell's own triggers, the merge back and the
scale-in after the load. It cannot show:
- depth: 16 to 64 leaves, `topology_at_max` and 16 to 64 instances;
- the 1,000,000 and 10,000,000 steps.

Those come from Habanero's Compute run. Multi-split growth in a local run
comes from the topology DSTs in CI's `topology` job (the split, merge and
convergence legs), not from this ramp.

**Order** (owner, 2026-11-10):
1. `meas-149-rig` on slate: done 2026-11-10 (above), so the top local step
   is 100,000.
2. The official streams ramp, `meas-149`: both tenancies, on push 4's
   pushed sha once it is `CI_GREEN`, before queue parts 1 and 2.
3. After S3b lands, a short confirmation run closes #149: one tenancy to
   100,000 streams, with the drain and the queue arm gating.
4. Only then, Habanero's Compute run (§1 to §5). Nothing is posted on #149
   before the close.

```bash
bench/ramp/build.sh
# meas-149: --tenancy one, then --tenancy each, both to 100,000 (the top local step, §6.1), each in its own lock leg
bench/ramp/ramp.py --shards 1 --fleet-min 1 --fleet-max 12 --tenancy one \
  --counts 10 100 1000 10000 20000 40000 70000 100000 --scale-in-secs 0 \
  --low-until 1000 --low-max-shards 2 --settle-secs 120 --drain-secs auto \
  --set SHARD_SPLIT_SUSTAIN_SECS=10 SHARD_MERGE_SUSTAIN_SECS=360 SHARD_SPLIT_REVERSAL_MIN_SECS=720 \
        HANDLE_IDLE_EVICT_SECS=10 SHARD_TOPOLOGY_COOLDOWN_SECS=10 REBALANCE_MOVE_COOLDOWN_SECS=10 \
        REBALANCE_RETURN_SECS=5
# The confirmation after S3b: one tenancy to 100,000, the drain, and 1,000 queues gating each step
bench/ramp/ramp.py --shards 1 --fleet-min 1 --fleet-max 12 --tenancy one \
  --counts 10 100 1000 10000 20000 40000 70000 100000 --scale-in-secs 0 \
  --low-until 1000 --low-max-shards 2 --settle-secs 120 --drain-secs auto --queues 1000 --queue-gate \
  --set SHARD_SPLIT_SUSTAIN_SECS=10 SHARD_MERGE_SUSTAIN_SECS=360 SHARD_SPLIT_REVERSAL_MIN_SECS=720 \
        HANDLE_IDLE_EVICT_SECS=10 SHARD_TOPOLOGY_COOLDOWN_SECS=10 REBALANCE_MOVE_COOLDOWN_SECS=10 \
        REBALANCE_RETURN_SECS=5
```

> **Note on stepped local counts above 10,000 (2026-12-08, Carbon Item 3 ruling):** Under the local ramp's 60× time compression (`period = 60 s` vs Compute's `3600 s`), 100,000 streams generate `1,666.7 touches/s` (`3,333.3 req/s`), 2.36× a single 1-vCPU instance's envelope; jumping instantaneously `10k -> 100k` throws that entire compressed shock onto one shard while S4-DESIGN §10.1 serializes binary splits one leaf at a time. Stepping `10k -> 20k -> 40k -> 70k -> 100k` matches binary split doublings while proving the exact same 100k steady state, fleet scale-out, and `N -> 1` drain/merge invariants; instantaneous 10× compressed shocks remain tracked separately under `#236` / `#279` (`docs/reviews/2026-09-hardening/NEXT-WORK.md` §36), and real-time Compute validation (§1–§5) keeps the 10× steps `10 .. 10,000,000`.

It records, per step, the shards the live instances own (from their
heartbeats) and the instances live, and fails a low step that ran on more
than one instance or more than 2 shards. `--drain-secs auto` sizes the
drain by §5's arithmetic from the constants the servers run and prints it.
At the compressed constants with 10 s cooldowns, from 2 leaves (0 merges
down to `--low-max-shards 2`) and at most 12 instances, that is
720 + 0 × (40 + 20) + 11 × 310 = 4,130 s, so 5,162 s with the margin. Fewer
instances shorten it by 310 s each.

The drain runs after a failed step too. Before it and after it, the ramp
reads back `--readback` streams (200), spread over all it created. With no
load during the drain the record counts must be equal, which shows the
merged shards still serve the data. A difference fails the drain. Every
server's log is kept in the results directory. `--queues N` adds a small
queue arm per step: N queues, each touched by one send, one claim and its
ack. It is reported in the step (`queue`), and with `--queue-gate` its
verdict is the step's too, as in the confirmation run after S3b part 2. Run both tenancies under the machine lock, one at a
time.

### 6.2 The 10,000 leg (2026-11-19)

The leg of GATE-DECISION-shapec-sequencing-2026-11-18 §2: `--counts 10000`
with the flags above (`--tenancy one`, the drain), on slate b2e549910
(F5, fix 2, F6, F7) built in release, under the machine lock on an idle
host. `bench/ramp/split_report.py` reads its results with the three
conditions of GATE-DECISION-meas10k-rig-limits-2026-11-19. Rule row 1:
the step passes, every split's pause is under 1,000 ms and every child
serves within 2,000 ms of the park, so shape C stays in `NEXT-WORK.md`
and the full ramp proceeds.

**The split** (one published; five earlier attempts refused
`fleet_settling`, 10 s apart, while the second instance joined):

| phase | ms |
|---|---:|
| flush | 22 |
| checkpoint | 64 |
| sentinel | 32 |
| plan | 7 |
| clones | 370 |
| `'T'` | 22 |
| births | 43 |
| CAS | 42 |
| **pause** | **605** |
| open, child 0 / child 1 | 761 / 761 |
| drain / settle | 0 / 72 |

Rows 9,400; L0 3 (max 4). The children's open lines: `index_ms` 73 / 95,
`scan_ms` 0 / 22, `tails_ms` 73 / 72, `unsealed_members` 95 / 88.

| condition (split's park to) | measured | bound | |
|---|---:|---:|---|
| (1) the later child's open end, server log | 1,366 ms | 2,000 ms | met |
| (2) the first served second's start, bench, 1 s grain | 1,239 ms | 2,000 ms | met |
| (3) touches served in the 3 whole seconds after the later open's second | 486 | 423 (90% of 3 × 156.6/s) | met |

The births and CAS are 85 ms, the third reading owed by §2 (earlier
legs: 326 and 86). Park to both children open is 1,366 ms against the
ruling's fleet estimate of about 1,620 ms without shape C. In the split's
window the bench saw 13 `409 not_stream_owner`, each retried, no
`503 shard_splitting`, no `429` and no shed on either instance.

**The planned move** (F6; one, a split child returned to its rendezvous
owner): not fenced, ended `Moved`; the giver's park to release 290 ms
(flush 111, close 93). The bench's first served second after it starts
247 ms after the release (1 s grain). The target's open: `index_ms` 116,
`scan_ms` 43, `tails_ms` 72, `unsealed_members` 355. No shed. The drain's
planned handoff fenced its writers with none late and none ahead.

**The step:** every check passed (created, touched, p99, no shed, no OOM).
Served 1.000, first attempt 0.9999, settled p99 215 ms. Reshaping took
5 chunks over 305 s (bound 340 s): p99 164, 196, 1,176, 210 and 194 ms,
the third holding the split. First-attempt refusals: 13
`409 not_stream_owner` and one append transport error at the scale-out
before the split. RSS peak 254 MB and 170 MB. The largest
`unsealed_members` on any open line is 355. The drain merged back in 300 s,
and the readback of 200 streams matched (1,703 records before and after).

**Come-backs checked, none met:** pause at or over 1,000 ms; any
`503 shard_splitting`; a child first served over 2,000 ms after the park;
condition 3 failing while 1 and 2 hold; a pre-park rate under 20 a
second; children other than two; any open over 1,000 `unsealed_members`.

**Noted, not judged:**
- 1,522 `duplicate metric registration` warnings across the servers.
- The move's target logged no `moved-in shard opened` line; its plain
  open line is read instead.
- Around the split and the move, one `no_ring_view` or `503` each on the
  ops streams: an `_ops_metrics` create and append, an `_ops_metrics`
  rollup read, and an `_ops_events` append.
- Four WAL and memtable backpressure warnings, and two
  `in-memory cache capacity(0) < shards(20)`.

### 6.3 The 100,000 local closure matrix (2026-12-08 to 2026-12-09)

All three local `#149` arms ran sequentially on an idle Linux host (32-core, 124 GiB RAM) using `ramp_native.py` with per-instance cgroup v2 1 GiB / 1 vCPU caps (`MemoryMax=1G`, `MemorySwapMax=0`, `CPUQuota=100%`), stepped counts `10 100 1000 10000 20000 40000 70000 100000`, `--scale-in-secs 0`, `--low-until 1000 --low-max-shards 2`, `--settle-secs 120`, `--drain-secs auto`, and the compressed constants of §6.1. Result directories are retained under `~/.streams-k2/ramp-native/results/`. Nothing has been posted to GitHub `#149` (awaiting owner sign-off per §1).

| Arm | Run ID | Commit | Steps | Total sheds (settle + window) | 100k held / first-attempt held | 100k window p99 / settle max p99 | Peak instances / shards | Peak RSS (MiB) | Drain (`N → 1`, budget) | Readback (200 streams) | Verdict |
|---|---|---|---:|---:|---|---:|---:|---:|---|---|---|
| `--tenancy one` | `final-one-7514f840` | `7514f840` | 8/8 | 0 (0/0/0) | `1.0002` / `0.9996` | `329.5 ms` / `999.4 ms` | `8` / `8` | `399.5` | `2,370 s` / `4,062 s` (`8 → 1` shards) | `3,126 == 3,126` (`differ: 0`) | `RAMP_HELD` + `DRAIN_HELD` |
| `--tenancy each` | `final-each-64fe2d91` | `64fe2d91` | 8/8 | 0 (0/0/0) | `1.0001` / `0.9995` | `351.7 ms` / `1,289.2 ms` | `9` / `10` | `450.9` | `2,640 s` / `4,600 s` (`10 → 2` shards) | `3,603 == 3,603` (`differ: 0`) | `RAMP_HELD` + `DRAIN_HELD` |
| `--tenancy one --queues 1000 --queue-gate` | `final-queues-64fe2d91` | `64fe2d91` | 8/8 (+ 8/8 queue gate) | 0 (0/0/0) | `1.0002` / `0.9999` (queue `1.0003`, `450.6 ms`, `errors: {}`) | `343.6 ms` / `625.2 ms` | `8` / `8` | `385.8` | `2,445 s` / `4,062 s` (`8 → 1` shards) | `3,598 == 3,598` (`differ: 0`) | `RAMP_HELD` + `DRAIN_HELD` |

Key notes across all three arms:

- **Low steps (`10`, `100`, `1,000`):** every arm stayed on `1` instance and `1` shard (`few: true`), `0` sheds.
- **First-attempt refusals at `100k`:** solely designed retryable `409 not_stream_owner` routing transitions during splits/moves (`368` in `final-one`, `497` in `final-each`, `219` in `final-queues`); `0` `503 shard_splitting`, `0` `429`, `0` `500`, `0` OOMs.
- **Root fixes enabling 3-for-3 `0`-shed closure:** `#284` queue peer forwarding (`36976024`), `#285` deferred quota admission on forwarding peers (`8073d898`), `#243 A2` multi-shard `rss_hot` gate (`aa8b4fdf`), `#261 B4-a` parked direct writes (`06ef358d`), `prisma/slatedb` patch 15 seeded-clone clock/ULID fix (`d080e9b0`), 95% shed-line block cache release (`a835060a`), omission-only `HighWater` tombstones + `ProjectId` interning (`1db7b206`), piled direct-write release pacing (`a32291c7`), and wave-budgeted post-ack permit holding + `OpenGate` auto-started `Pacer` (`0c105971`).

## 7. What to report

Add to `docs/SCALE-VALIDATION.md` §7's report:

```markdown
### #149 run (SCALE-VALIDATION-149)
Commit: <sha>   Compute scaling mode: external   container names (#253): yes|no
| Tenancy | Streams | held % | p99 ms | first-attempt held % | first-attempt refusals by code | retries | instances at start/end/max | shards at start/end/max | splits | merges | sheds (in-flight/RSS/survival) | OOM | VALID / VOID |
| Drain | tenancy | time to 1 instance | time to <= 2 shards | merges | scale-ins |
Desired-count timeline: <t, desired, reason, live> for every change
```
