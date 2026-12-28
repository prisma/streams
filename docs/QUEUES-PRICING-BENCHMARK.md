# Native queues — pricing goal and cost benchmark

Status: **benchmark definition, 2026-10-23; first results 2026-10-24 (§9): goal not met yet;
Wave Q0 baseline §13 (2026-12-27); post-Wave Q3 validation §14 (2026-12-28).** It sets the price goal for
native queues ([QUEUES-DESIGN.md](QUEUES-DESIGN.md)), builds a scenario from
Prisma's own queue traffic, prices that scenario on Cloudflare Queues, and
defines how we measure our cost of running the same scenario. Q0 runs a
storage-only preliminary; the full benchmark runs once Q1-Q5 are built, and
its verdict decides whether the goal is met. The calculator is
`bench/queues-cost/cf_bill.py` over `bench/queues-cost/scenario.json`.

## 1. The goal

- **Price: match Cloudflare Queues.** $0.40 per million logical operations;
  an operation per 64 KB written, read or deleted; one million operations a
  month included. An ordinary message costs three operations (write, read,
  delete), so about $1.20 per million messages processed once.
- **Margin: at least 80% on infrastructure.** Our cost of operating a
  workload must be at most 20% of what Cloudflare charges for it. Engineering
  and support are outside this margin.
- **Where it must hold:** on a shared cell at the reference utilization
  (§5). A dedicated cell is reported, never gated: no small workload pays for
  a cell on its own at this price (§7).

Cloudflare's terms, from its pricing page (updated 2026-04-21): each retry is
a read; a message moved to a dead-letter queue is a write there; a message
that expires unread costs a write and a delete; messages carry about 100 B of
internal metadata toward the 64 KB unit; there is no egress charge. Consumer
Worker invocations and CPU are billed separately on both sides and are
compared separately, not here.

## 2. How we bill, so the comparison is like for like

Recommended for the design's billing decision (D14):

- **The unit is a logical operation on a message, per 64 KB**, never an HTTP
  request: a send is one write per message, each delivery attempt one read,
  an ack or discard one delete, a move to failed nothing extra, an expiry a
  delete. A batch of 1,000 messages is 1,000 operations; batching lowers our
  cost, not the price.
- **Empty claims are free and cause no durable write** (an empty long poll
  every 25 s is about 104,000 calls a month per idle consumer).
- **Delivery bandwidth is included**, as Cloudflare includes it.
- **Storage within retention and the standard failure retention is
  included**; longer failure retention, if offered, is priced separately.
- **The included allowance matches Cloudflare's**: one million operations a
  month.

## 3. The scenario: the control plane's queues for one month

Source: the queue usage review of 2026-10-07, Cloudflare's
`queueMessageOperationsAdaptiveGroups` for the seven UTC days 2026-09-30 to
2026-10-06, 18 production primary queues: 5,307,783 writes and 5,388,062
reads, about 8.8 messages a second on average, 62,904 in the busiest hour.
Scaled to a 30-day month:

| Queue | Messages a month | Average bytes | Shape |
|---|---:|---:|---|
| cp-stripe-usage-records-sync | 12,622,929 | 161 | 14 sweeps a day, 80-minute `deliverAt` spread, producer batches of 100 |
| cp-vercel-usage-sync | 2,657,691 | 154 | 12 runs a day, 2-minute delay |
| mkp-vercel-send-billing-data | 2,655,557 | 423 | one per upstream measurement, single sends |
| cp-offer-limit-enforce | 1,897,461 | 115 | hourly sweeps plus domain events, 10 s delay |
| cp-spend-limit-usage-records-sync | 1,761,664 | 161 | hourly sweep |
| cp-notification-controller | 589,826 | 68 | campaign bursts at 10:00, 10:30, 12:00 (17,618 in the peak hour) |
| cp-spend-limit-enforce | 290,743 | 43 | hourly sweep |
| mkp-vercel-submit-invoice | 149,143 | 181 | month-start burst (82% of a week's writes on one day), 2.83 deliveries per message, 37% dead-lettered |
| ten smaller queues | 122,627 | 43-231 | domain events, single sends |
| **Total** | **22,747,641** | 183 (weighted) | 3.018 operations per message |

Replay parameters (in `scenario.json`): per-queue rates, peak hours, payload
sizes, attempts, retry delays, consumer concurrency, dead-letter rates and
delays as measured or configured; consumers claim and settle in batches of 10
as today. Two values are assumptions, labelled in the file: producer batch
sizes (100 for the sweep producers, which chunk at 100 today; single sends for
domain events) and the split of reads among queues other than invoices (in
proportion to writes, 1.0032 deliveries per message, from the week's totals).
The replay generates the daily cron shapes, one month-start invoice burst,
handler latencies of 50-500 ms, and the measured retry and dead-letter rates.

## 4. The Cloudflare bill

`python3 bench/queues-cost/cf_bill.py`:

| Volume | Messages a month | Operations | Bill | Per million messages |
|---|---:|---:|---:|---:|
| 1× (today) | 22.7 M | 68.6 M | **$27.06** | $1.19 |
| 10× | 227 M | 686 M | $274.17 | $1.21 |
| 100× | 2,275 M | 6,864 M | $2,745.26 | $1.21 |

The Stripe usage queue alone is $15.16 of the $27.06.

## 5. What our cost must be

At an 80% margin our cost may be at most **20% of the bill**:

| Volume | Cost ceiling a month | Per million messages |
|---:|---:|---:|
| 1× | **$5.41** | **$0.238** |
| 10× | $54.83 | $0.241 |
| 100× | $549.05 | $0.241 |

For reference, the colleague's pricing note proposes aiming lower later: at
$0.30 per million operations the 1× ceiling is $4.06, at $0.20 it is $2.71.
The goal here is parity.

## 6. How we measure our cost

**Prices.** The owner's prices of 2026-10-07: Tigris Class A $3.75 per
million, Class B $0.375 per million, storage $0.015 per GiB-month, transfer
into Tigris $0.01 per GB; Compute memory $0.006 per GB-hour, CPU $0.064 per
active vCPU-hour, 1 GiB instances; delivery egress $0.005 per GB. Every result
is also priced at Tigris list prices (Class A $5, Class B $0.50 per million,
storage $0.02 per GiB-month) as a sensitivity.

**Three costs, one gated.**

1. **Marginal cost**: the reference shared cell runs its baseline tenant mix
   with and without the queue scenario; the difference in Class A and B
   requests, bytes into Tigris, stored GiB-months, CPU-seconds, memory and
   delivery egress, priced. This includes everything the queue causes in
   others' work: compaction that rewrites unrelated data is the queue's cost.
2. **Fully loaded cost (gated)**: the marginal cost plus the queue's share of
   the cell's fixed floor ($95.3 a month for the shared cell at the owner's
   prices, F1), the share being the larger of the queue's CPU share and
   memory share of the cell at its planned utilization.
3. **Standalone cost (reported)**: a dedicated cell running only the scenario.

**Reference cell.** The `shared-cell` profile on `compute-1g` instances, with
the baseline tenant mix of the shared-cell certification (Layer B's compliant
tenants) driving the shard's commit pump at 60% of its flush capacity. The
baseline is fixed before the run and identical across arms, down to its
streams' names (`run-ab.sh` `BASELINE_PREFIX`, the same in every arm and
run): a stream's name decides its shard, and a shard's WAL flushes depend
on which appenders it holds, so differently named baselines priced Class A
at the luck of their placement (four arm A runs of one configuration:
94.5k-117.6k WAL PUTs an hour).

**Runs.**

| Run | Length | Purpose |
|---|---|---|
| A/B at 1× | 48 h each arm; the second 24 h measured, the first includes the month-start invoice burst | the gated number, scaled to 30 days with the burst counted once |
| A/B at 10× and 100× | 2 h each arm at the busiest-hour shape | the cost curve; per-million cost must not rise with volume |
| Idle | 6 h with consumers connected and no messages | fixed idle cost: empty claims, sweeps, roster; must be zero durable writes and no object requests beyond the baseline |
| Standalone at 1× | 24 h | reported |

**Instruments.** Requests and bytes come from the object-store ledger
(locally s3lite's `/_s3lite/stats2`, the method of
[COST-METHODOLOGY.md](COST-METHODOLOGY.md); in the field the operator's
store-request counters). CPU and memory come from the Compute wrapper's
samples. Physical storage is sampled hourly from the bucket. Every run also
checks correctness: every message processed, none lost, retries and
dead-letter counts matching the scenario, and physical collection meeting the
design's deadline; a run that fails a check is void.

**Output.** `costs.json` with the three monthly costs and every term behind
them; `python3 bench/queues-cost/cf_bill.py --measured costs.json` prints the
margin and **goal MET or NOT MET** (fully loaded at 1× ≤ $5.41, and per-million
cost at 10× and 100× ≤ the ceiling), or VOID for a run that failed a check.
The local rig that produces it (replay, instruments, pricing, A/B
orchestration) is `bench/queues-cost/run-ab.sh`; its README says how to run
each row of the table above.

## 7. Estimate before building

Not a measurement: it tells us what the benchmark is likely to say and which
term decides it. Prices as in §6, 30-day month, 1×.

| Term | Basis | Shared cell (marginal) | Standalone |
|---|---|---:|---:|
| Requests | sends 3.1 M (sweeps batched by 100), claims 2.3 M and settles 2.3 M (batches of 10): 7.7 M a month, 3 a second | — | — |
| WAL uploads (Class A) | at most one per commit; on a busy shard queue commits ride uploads that happen anyway | $0-2.90 (0-10% of commits add an upload) | $28.90 (every commit an upload) |
| Bytes into Tigris | about 1.4 KB of WAL per message (page, metadata, index, delivery and clock rows, tombstones), written again at L0 flush and compaction: about 100 GB | $1.00 | $1.00 |
| Compaction of unrelated data | forced collection passes rewrite stable shard data; bounded by the amount trigger | **unknown: Q0 measures** | small |
| Object reads (Class B) | claims read cached blocks; cold reads only for scheduled backlog | ≤ $0.40 | ≤ $0.40 |
| CPU | 268.6 µs per request and 0.073 vCPU-s per payload MB (the fitted server model of the throughput analysis), plus maintenance | $0.10-0.50 | $0.10-0.50 |
| Storage | live backlog under 0.2 GiB (Stripe's 80-minute spread, failed invoices, garbage within the 60-minute deadline) | < $0.01 | < $0.01 |
| Delivery egress | 23 M deliveries × 0.5 KB | $0.06 | $0.06 |
| Share of the cell floor | CPU and memory share at planned utilization (well under 1%) | $0.10-0.50 | $95.30 |
| **Total** | | **$1.3-5.4 + compaction** | **about $126** |

**Reading.** Against the $5.41 ceiling:

- **On a busy shared cell the goal is reachable but not comfortable.** The
  known terms come to $1.3-5.4, and the unknown is the compaction that queue
  collection forces on unrelated data in the same shard. Q0 measures exactly
  that, and it can by itself decide the verdict.
- **Low utilization breaks it.** If queue commits are not coalesced with
  other traffic, write-ahead-log uploads alone cost $28.90, five times the
  ceiling. The levers are placement (put queues on busy shards) and a queue
  commit window (hold queue writes up to a few hundred milliseconds so more of
  them share an upload, at a latency cost).
- **A dedicated cell cannot meet the goal at this volume**: about $126 a month
  against $27 of revenue. Queues are a shared-cell product at Cloudflare
  prices.
- **Volume helps.** The upload and floor terms are fixed per shard, so the
  per-million cost falls as traffic grows; the 10× and 100× runs must confirm
  it.

## 8. When it runs, and who decides

- **Q0 (preliminary).** The storage prototype replays the scenario's send →
  claim → ack → reclaim stream through the shard database beside stable data,
  at 1× and 10×, and reports Class A and B, bytes, compaction rewrite and
  CPU per million messages. If its marginal cost already exceeds $0.238 per
  million at 10×, Q1 does not start and the storage design is revisited.
- **After Q5 (decisive).** The full benchmark above, on the real queue
  service, before any pricing decision or production migration.
- Performance and cost acceptance stays with the owner (AGENTS.md, standing
  holds): the benchmark reports MET or NOT MET; the owner accepts it.

## 9. Results of the first build (2026-10-23/24)

Local costab rig (s3lite at 25 ms per operation, the soak7 server posture,
an awsbench baseline co-tenant), owner prices, 30-day month. Arm A is the
baseline alone; arm B adds the queue replay. Runs were shortened from §6's
plan to fit the day the owner gave the build: no 48-hour 1x run, no
month-start invoice burst, no idle or standalone run.

| Run | Server | Shape | Fully loaded | Marginal | Ceiling | Verdict |
|---|---|---|---:|---:|---:|---|
| q1x | 393f72f9 | 1x day profile, 60 min warm-up, 90 min measured | $72.34 | $59.43 | $5.41 | not met (void by the rig's drain rule; nothing lost) |
| q1x-b | 3b3eb559 | 1x, 30 + 60 min | **$36.54** | **$16.91** | $5.41 | **not met** (valid; 53,656 sent, 0 lost) |
| q10x | 3b3eb559 | 10x busiest-hour profile, 30 + 60 min | **$185.75** | **$119.93** | $54.83 | **not met** (void by in-flight leases at the drain deadline; 0 lost) |

Per million messages: Cloudflare $1.19-1.21; the ceiling $0.24; ours
$1.61 fully loaded and $0.74 marginal at 1x, $0.82 fully loaded and $0.53
marginal at 10x. At 10x we already undercut Cloudflare (a 32% margin) but
miss the 80% goal by about 2.2x on marginal cost.

What the runs showed:

- **Reads dominated the first run.** Queue scans used SlateDB's default
  `cache_blocks: false`, so every claim and sweep fetched every sorted
  run's block from the bucket: 1M extra SST GETs in 90 minutes, $180 a
  month. Caching scan blocks (3b3eb559) cut Class B from $179.89 to $1.72
  at 1x.
- **At 10x the reads are message pages.** Scheduled messages (the Stripe
  queue's 80-minute spread) age out of the memtable and L0 into sorted
  runs, whose data blocks the 64 MiB shared cache does not keep under load:
  about 0.5 SST GET per message, $0.20 per million.
- **Writes are WAL uploads.** Queue commits that the baseline's uploads do
  not cover add about 1.1 PUT/s at 1x and 3.9 PUT/s at 10x: $0.165 per
  million at 10x.
- **Bytes into Tigris** (WAL, L0 flushes, compaction rewrite) are about
  6.4 KB per message at 10x, $0.064 per million; **CPU** $0.084 per
  million.
- **CPU and memory are noisy between arms** (at 1x the baseline-only arm
  used more CPU than the queue arm), so the floor share, which follows them,
  is the least certain term.

Levers, in expected order of effect: keep queue pages hot (a queue-page
cache or a claim that reads a run of adjacent pages in one range read); a
queue commit window so queue writes share WAL uploads; fewer and smaller
rows per message (the state row is JSON rewritten per operation); and
fewer compaction rewrites. The next measurement should repeat q10x with
each lever, and run the full 48-hour 1x pair before any pricing decision.

## 10. Results after the first cost levers (2026-10-24)

Same rig, owner prices and 30 + 60 min protocol, with arm A rerun at the
same baseline placement as its arm B (`BASELINE_PREFIX`, section 6; the
earlier runs' arm A were placed differently, so their Class A carried
+-$25-30 a month of placement noise at 10x).

| Run | Server | Fully loaded | Marginal | Ceiling | Class A | Class B | Transfer | CPU | Floor share |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| q10x (before) | 3b3eb559 | $185.75 | $119.93 | $54.83 | $37.52 | $46.47 | $14.62 | $19.10 | $65.82 (cpu 69%) |
| r1 10x | 2ea30631 | $128.79 | $101.29 | $54.83 | $58.52 | $11.67 | $21.17 | $7.98 | $27.50 (cpu 29%, mem 25%) |
| q1x-b (before) | 3b3eb559 | $36.54 | $16.91 | $5.41 | $10.67 | $1.72 | $0.70 | $3.19 | $19.63 (mem 21%) |
| r2 1x | 2ea30631 | $33.80 | $25.01 | $5.41 | $21.73 | $1.22 | $0.87 | $0.87 | $8.79 (mem 9%) |

2ea30631 carries two levers: index floors with a roster deadline computed
from them (a queue is swept when something can be due; scans skip
tombstones), and the availability entry carrying the metadata and a sealed
page up to 2 KiB (a claim of a new message reads neither). Every term but
Class A fell: at 10x the marginal without Class A went from $82.41 to
$42.77; queue CPU is flat over the run instead of rising. Both 10x arms are
VOID only by the drain rule (in-flight leases at the deadline); none lost a
message.

Screening of the next levers (10x, 10 + 20 min, one shared arm A, all arms
at once on separate ports; read the deltas, not the absolutes):

| Binary | Marginal | Moved |
|---|---:|---|
| reference 2ea30631 | $115.69 | |
| block cache clamps its entries | $116.04 | memory 181 -> 141 MB (share 28.1% -> 21.9%) |
| binary state row | $111.86 | transfer $18.86 -> $15.36 |
| claims skip indexes whose floor is in the future | $112.50 | CPU $7.54 -> $4.06 (share 27.3% -> 14.7%) |

All three landed. Applied to r1, the 10x marginal is about $85 (floor share
~$19 = memory ~20%; CPU ~$4.3; transfer ~$17.7) and the 1x about $23.

**Class A is now the term between us and the goal.** A shard's WAL is
uploaded once per ~101 ms pump window that holds any written group; at 10x
queue groups fill every window of all four shards (~137k PUTs an hour), so
the queue's Class A marginal is the cap minus the baseline's own windows,
not a function of how much the queue writes. Without Class A the 10x
marginal is ~$27 against a $54.83 ceiling and the 1x ~$1.3 against $5.41.
The one lever on it is a queue commit window: a group holding only queue
writes waits up to a few hundred ms for the next baseline flush instead of
opening its own window. It is client-visible (queue send and settle
latency rises by up to the window) and runs against the 2026-10-07
write-tier ruling, so it is the owner's decision. In a busy shared cell,
where the baseline already fills most windows, the queue's Class A falls
toward zero without it.

Host capacity (queue load only, peak profile, one server on the M1 Ultra,
2ea30631): 20x 0.20 cores / 210 MB, 40x 0.26 / 273 MB, 80x 0.34 / 301 MB
(5-minute steps); with 256 sends in flight, 160x kept up (2,794 messages/s
sent, 0.43 cores, send p99 1.6 s) but reached 519 MB RSS in 8 minutes;
320x and 640x did not keep up (sends plateau at ~2,700/s, p99 3-6 s) with
CPU still at 0.46-0.58 cores. The ceiling is memory and the commit path,
not CPU: by extrapolation about 100x sustained under the 500 MB shed line
(not yet measured: the 25-minute 100x run was lost to a full disk), 160x
for minutes.

## 11. 100x on one instance, and the per-message basis (2026-10-25)

**The per-message basis.** The 10x and 100x runs replay the busiest hour,
1.99x the scenario's average rate (10x: 175 messages/s against 88/s). Their
rate-scaled month is a peak month, so dividing it by the scenario's month
(as `collect.mjs` did, and as section 10 compared with the monthly ceiling)
charges every message about twice for the volume-driven terms. The WAL term
is not volume-driven: a shard uploads its WAL once per ~101 ms pump window
that holds any write (about 9.3-9.5 PUTs a second per shard whenever it is
written, 7.5 when saturated), so it costs the same per hour at the average
rate as at the peak. Both bases are therefore reported: per million messages
the run sent (the cost curve), and the month at the scenario's average volume
bounded between "WAL at the measured rate" and "WAL at the unsaturated cap"
(the ceiling's basis). `collect.mjs` now prints per million on both the
scenario's month and the messages the run sent, and flags a run whose rate is
outside 0.9-1.1x the scenario's average. Two independent recomputations from
the raw ledgers matched every term to 4 decimals.

**100x, one 4-shard instance, the queue replay alone** (binary 825f327e = slate
00134047 in code; 30 + 60 min; arm A an empty cell; Mac rig, s3lite at 25 ms).
Run 1 (20 Tokio workers) and run 2 (`TOKIO_WORKERS=2`, `ADMIT_RSS_SHED_MB=500`,
the production posture) agree to 1%. Run 2, dedicated instance (arm B's whole
bill plus a provisioned 1 GiB, $4.64; no floor share, which would charge the
instance's own WAL writers twice), owner prices:

| Term (a month at the measured 1,747 messages/s) | $ |
|---|---:|
| Class A (WAL $291.6, compaction and manifest housekeeping $48.4) | 339.98 |
| Transfer in | 154.35 |
| Class B | 101.08 |
| CPU (0.32 cores) | 14.75 |
| Egress | 8.75 |
| 1 GiB instance | 4.64 |
| Storage | 0.09 |
| **Total** | **623.63** |

| 100x basis | Owner prices | Class A/B at -50% |
|---|---:|---:|
| Per million messages sent, busiest hour | $0.138 | $0.089 |
| Month at the scenario's average 100x volume (2,275 M messages) | $483-553 | $289-324 |
| Cloudflare bill for that month | $2,745.26 | $2,745.26 |
| Ceiling (80% margin) | $549.05 ($0.241/M) | $549.05 |
| Margin against Cloudflare | 80-82% (at the line) | 88-89% (met) |

With the benchmark's floor-share convention instead: $672 at the peak rate
($0.148/M), $524-595 at the average volume, $330 at -50%.

WAL batching does improve with load: the queue's WAL PUTs per 1,000 messages
are 33.8 at 10x (marginal over the baseline) and 17.2 at 100x (queue alone),
Class A $0.129 and $0.075 per million messages sent.

On the same corrected basis 10x misses at every price: $0.284 per million at
the busiest hour ($0.207 at -50%) against $0.241, and $97-102 for the average
month ($70 at -50%) against $54.83. The 1x run's window covered a quiet hour
(2.6 messages/s against 8.8 on average), so only its fixed WAL term is usable:
at least $21.7 a month ($10.9 at -50%) against $5.41; 1x needs the 48 h run,
and the queue commit window is the decision that governs it.

**Does one instance sustain 100x?** Sends, yes: 1,747 messages/s for the
hour, no errors, no client backlog, 0.32 cores, RSS 325 MB average and 382 MB
peak with the production worker count (535 MB with 20 workers). Consumption,
not for this queue mix: the hottest queue (the Stripe sync, 38% of the sends)
drains at a flat 204-215 messages/s in all three runs, whatever the server's
workers (20 or 2), the consumer loops (66 or 132) or the client's handler
time, against its ~630/s send rate, so ~2.4 M messages were due and unclaimed
at the end; queues below that rate drained. This is a single-queue consume
ceiling on the server (not CPU: 0.33 cores), to be profiled and fixed before
100x is claimed for a workload that concentrates in one queue. The consume
side's terms (claims, settles, page reads) therefore cover ~75% of the sent
messages; scaled to all of them, the per-million figure is ~$0.16-0.17.
A single shard (INITIAL_SHARDS=1) saturated at 589 messages/s with 1.8 s
sends, so its lower Class A is not a like-for-like comparison.

**The single-queue consume ceiling, found and lifted (2026-10-25).** The
ceiling was the shard committer waiting for the availability index one block
at a time. The committer runs a shard's queue operations one after another
and awaits their reads inside the commit group; a claim walks the index from
the group cursor (2 x max + 16 stored rows), and once the due backlog has
left the memtable (compacted runs, or L0 blocks evicted) that walk fetched
each 4 KiB block in its own GET (`scan_options()` used SlateDB's default of
one fetch at a time). A 10-message claim advances the cursor about two blocks
(entries of ~700 B carry the inline page), so each claim cost one or two
object-store round trips of the whole shard: about 40 blocks a second at
25 ms, ~210 messages a second, whatever the workers, consumer loops or
handler time, at ~0.1-0.3 cores.

Evidence, one queue (the Stripe sync) at 100x on one 4-shard instance with
its deliverAt spread compressed so a deep due backlog forms in minutes
(`~/.streams-k2/queues-bench/hotq.sh`, runs under `hotq/`): the hot shard's
committer was 92-105% busy (`/v1/debug/timings`: ~8 groups a second, ~8 ms
of committer time per operation) while the process used ~10% of a core and
`sample` found every thread parked; per-operation instrumentation (a local,
uncommitted build) put ~90% of the hot committer in claims and ~93% of claim
time in the availability walk, 16-17 ms a scan (~0.5 ms per row walked) in
the deep-backlog phase, against ~0.3 ms for a settle and ~0.05 ms for a point
get. The same walk made a sweep over settled-lease tombstones hold the
committer for 0.4-3 s.

The fix keeps 16 one-block fetches in flight ahead of every queue scan
(`SCAN_FETCHES`). The block cache joins concurrent loads of a block, so the
claims that follow find the blocks their predecessors' walks started, read or
in flight; the committer waits for a round trip only where the walk outpaces
16 blocks (~3,500 entries a second at 25 ms). Same scenario, 600 s, before and
after: at 363 s the hot committer was 76% and 8% busy, an availability scan
took 16.5 and 0.5 ms, a sweep 2.3 s and 38 ms, and the drain fell behind the
due rate (340/s against 377/s) and kept up with it (374/s), at 12.0% and
13.1% of a core.

**100x again with the fix (2026-10-25).** Run 2's posture (`TOKIO_WORKERS=2`,
`ADMIT_RSS_SHED_MB=500`, handler 25-250 ms, 256 sends in flight, 30 + 60 min,
4 shards, arm A an empty cell; `~/.streams-k2/queues-bench/q100f.sh`).

The first run, on 409acbc8 alone, is void: 16 minutes in, shard 10 (the
Stripe queue's) panicked in SlateDB's compaction worker (`assertion failed:
!tasks.values().any(|task| task.destination == dst)`) and closed again on
every reopen. This is the collector's residual race (its comment in
`src/shard/queue_maintenance.rs`): a collection pass submitted beside the
embedded scheduler's own compaction into the last run. None of the three
825f runs met it. With the drain no longer capped, deletion debt reaches the
256 MiB force trigger every few minutes, so passes are frequent. The fixes
are the shard-log compaction guard (prepared, not landed: wiring it grows the
frozen `bootstrap::run` exception rows, an owner decision) or SlateDB
slatedb/slatedb#2191 (open). The measured run used an experiment binary,
409acbc8 plus that guard. The guard refused nothing in it (no pass was
deferred), so the run measures the fix, not the guard.

The hot queue now keeps up. It delivered 2,184,911 messages, up from
1,158,197. It ended with 1,393,279 pending, about the ~1.42 M its 80-minute
deliverAt spread still holds back at the end, so everything due was
delivered. Over all queues the consumers finished 1,552 messages a second
(1,732 deliveries) against 1,747 sent; the gap is messages scheduled past the
window. No errors and nothing lost; the run is void only by the rig's drain
rule, like every 100x run (leases still out when the drain deadline came). Send p99 324 ms (1,791 before), settle p99
299 ms (2,186), 0.40 cores (0.32), RSS 312 MB average and 353 MB peak.

| Term (a month at the measured 1,747 messages/s) | Before ($) | After ($) |
|---|---:|---:|
| Class A (WAL 107,839 / 139,857 PUTs an hour) | 339.98 | 426.16 |
| Transfer in | 154.35 | 150.88 |
| Class B (SST GETs 309k / 463k an hour) | 101.08 | 142.74 |
| CPU | 14.75 | 18.43 |
| Egress | 8.75 | 11.83 |
| 1 GiB instance | 4.64 | 4.64 |
| Storage | 0.09 | 0.08 |
| **Total** | **623.63** | **754.76** |

| 100x basis, after the fix | Owner prices | Class A/B at -50% |
|---|---:|---:|
| Per million messages sent, busiest hour | $0.167 | $0.104 |
| Per million deliveries | $0.168 | $0.105 |
| Per million messages consumed (acked or failed) in the window | $0.188 | $0.117 |
| Month at the scenario's average 100x volume, WAL as measured | $593 | $345 |
| Ceiling (80% margin) | $549.05 ($0.241/M) | $549.05 |

The per-million figure lands on the earlier estimate for a full consume
side ($0.16-0.17). Consumption costs more WAL than the capped run showed: the hot
shard's committer, no longer stalled, writes every ~101 ms pump window, so
the four shards upload 139,857 WAL objects an hour, above the 134,000 used
as the unsaturated cap. At the average volume, every window is still
written, so the WAL term does not halve with the messages. The average 100x
month is therefore about $593 against the $549 ceiling: 8% over at owner
prices, and met with an 87% margin at Class A/B -50%. On the floor-share
convention: $814 at the peak rate ($0.180/M), $625 at the average volume.
Per message, the busiest hour stays under the ceiling ($0.167 against
$0.241). The remaining lever is the one section 10 named: the queue commit
window, so queue writes share WAL uploads.

## 12. Priced on 2 shards (decided 2026-11-03)

Fable 5.1 decided it on 2026-11-03 under the owner's delegation of that
day ("Please have Fable 5.1 make decisions on those"; decision record
`~/.streams-k2/analysis/decisions-fable-2026-11-03.md`, item B5; the
hardening README's "Owner decisions" table).

**The queue product is priced on 2 shards per instance**, the owner's
posture of 1-2 shards per instance (`docs/SCALE-VALIDATION.md` §1.1). Every
figure above ran 4 shards on one instance. The WAL term is per busy shard:
4 shards wrote 139,857 WAL PUTs an hour (section 11), 2 shards cap at
71,280, so the 100x Class A roughly halves if throughput holds. The 4-shard
figures are therefore conservative on cost and optimistic on capacity, and
a price must rest on the deployed shape.

- The scale validation's gated arm is 100x at 2 shards. A 1-shard arm is a
  ceiling probe (what one shard holds after the scan-fetch fix); the
  4-shard arm is the Mac cross-check only, reported apart
  (`docs/SCALE-VALIDATION.md` §3.2).
- If 2 shards do not hold 100x (the hot drain under 95% of the due rate for
  5 minutes, or send p99 over 1 s), the rate they hold is the product's
  per-tenant ceiling and the price rests on it.
- The cost bars of section 11 and `docs/SCALE-VALIDATION.md` §6 stay as
  ceilings; the 2-shard result becomes the reference.
- The decision asks for 100x at 2 shards on the Mac rig before the field
  run (fail early: the cheapest check first), so the field has an expected
  figure. It has not run: a 24-hour load-sensitive soak holds the Mac. The
  field run's 2-shard arm provides the figure instead, and this section
  records it when it lands.
- `bench/queues-cost/run-ab.sh` runs `INITIAL_SHARDS=${QUEUE_SHARDS:-2}` and
  records the count in each arm's `arm.json` and in `costs.json`.
- **Superseded by §13:** the 71,280 PUTs an hour above assumed at most one WAL
  upload per shard and ~101 ms. The commit pump no longer has that cap.

## 13. Baseline before the Queues 10x waves (Wave Q0, 2026-12-27)

What `65b2930fc` does today, so each wave has a before-number. These are short
Mac windows: compare them with each other and with the same command on a later
commit, not with the ceilings of §5. Acceptance stays with the owner.

**What ran.** Server and s3lite built at `65b2930fc` (each mark records the
commit the server reports). s3lite at 25 ms; `TOKIO_WORKERS=2`,
`ADMIT_RSS_SHED_MB=500`, now the rig's defaults, the rest the soak7 posture.
Busiest-hour rates, `COMPRESS=160` and `--delay-scale 0.25`, so the 80-minute
`deliverAt` spread, the 2-minute delay and the retry delays are each 30 s or
less. 45 s of warm-up and 90 s measured (120 s in the coexistence arms), one
run at a time. The 2-shard runs share one arm A: 20 streams, 12.5 appends a
second of 10 KiB, which keeps the two shards' pumps at 71% and 58%.

A short window has almost no scheduled backlog (108 MiB live at 100x) and no
long compactions, so Class B and transfer in are lower bounds. Class A is
hardly affected: about 94% of it is WAL uploads, which a window of 90 s counts
well (the 1x arm ran twice: 581 and 582 WAL PUTs per 1,000 messages).

### 13.1 Cost and latency by scale

Class A and B, bytes and CPU are arm B minus arm A, per message sent; the
1-shard rows are the queue alone against an empty cell. Latencies are p50 / p99
in ms over the whole run. "Lag" is a first delivery's claim less its
`availableAt`.

| | 1x, 2 shards | 10x, 2 shards | 100x, 2 shards | 100x, 1 shard | 200x, 1 shard |
|---|---:|---:|---:|---:|---:|
| Messages sent a second | 17.2 | 171.5 | 1,715 | 1,720 | 3,392 |
| Messages completed a second | 17.3 | 173.2 | 1,733 | 1,736 | 3,447 |
| Send | 75 / 138 | 72 / 143 | 51 / 85 | 64 / 147 | 65 / 213 |
| Claim of work already due | 100 / 135 | 99 / 107 | 68 / 109 | 61 / 97 | 61 / 94 |
| Settle | 73 / 135 | 61 / 131 | 55 / 106 | 56 / 134 | 58 / 197 |
| Lag | 161 / 3,741 | 94 / 532 | 66 / 182 | 64 / 171 | 63 / 184 |
| Class A per 1,000 messages | 616 | 131 | 24.7 | 19.7 | 10.0 |
| of which WAL PUTs | 582 | 124 | 23.3 | 18.7 | 9.4 |
| Class B per 1,000 messages | 115 | 49.6 | 36.5 | 37.2 | 33.9 |
| of which SST GETs | 74.3 | 39.6 | 34.6 | 34.0 | 32.2 |
| Bytes into the store per message | 1,653 | 1,047 | 883 | 920 | 922 |
| CPU, ms per 1,000 messages | 3,618 | 1,119 | 201 | 196 | 128 |
| Peak RSS in the window, MiB | 56 | 95 | 270 | 278 | 321 |
| Marginal, $ per million sent | 2.44 | 0.543 | 0.122 | 0.104 | 0.065 |
| Fully loaded, $ per million sent | 2.66 | 0.612 | 0.134 | 0.116 | 0.073 |
| Valid | yes | yes | yes | yes | no |

- **Two shards hold 100x**, and so does one: no refusals, nothing lost. §11
  had one shard saturating at 589 messages a second.
- **The 1-shard ceiling lies between 200x and 400x.** At 200x the rates held
  and nothing was lost, but admission refused 571 sends and 144 settles (429,
  all retried), which voids the run by the rig's rule, and RSS was still
  rising. At 400x it collapsed: 1,342 sent and 974 completed a second in the
  window, thousands of errors, and RSS reached 923 MiB while the generator
  pushed on, past the 500 MB shed line. That run was stopped by hand. The rig
  caps requests in flight at 512, against 4,096 on the shared cell, so 400x
  says where this posture breaks, not where a shared cell does.

### 13.2 A busy queue shard uploads its WAL up to 3.2 times as often as the gap allows

Sections 10 to 12 rest on one WAL upload per shard and ~101 ms, 9.9 a second.
Since `ca1ab5d59` (2026-12-13) a flush with 32 requests or 128 KiB pending
skips the gap, on the ground that it has paid for its own PUT
(`src/shard/pump.rs`). Under queue load the busy shards pass the gap's rate:

| | WAL flushes a second, busiest shard | Requests a flush | WAL PUTs per 1,000 messages | At most, had the gap held |
|---|---:|---:|---:|---:|
| 1x, 2 shards | 12.4 | 18 | 582 | 412 |
| 10x, 2 shards | 23.3 | 35 | 124 | 41 |
| 100x, 2 shards | 31.7 | 78 | 23.3 | 4.1 |
| 100x, 1 shard | 31.8 | 100 | 18.7 | 5.8 |
| 10x beside streams, 1 shard | 24.6 | 36 | 107 | 20 |

- **Requests trip it, not bytes.** The pump's byte count holds stream appends
  only: a queue alone shows 0 bytes a flush.
- **Most of those requests are not the clients'.** The pump counted 3.5 to 4.5
  requests for each send, claim and settle the replay made. A send or settle
  wakes every claim parked on its queue (`native_queue::wake` is
  `notify_waiters`), each goes through the committer again, and an empty one
  counts like any other. A flush can so be "self-funded" by claims that wrote
  nothing.
- **It also buys latency**: a send no longer waits out the gap at 100x (p50 51
  ms). Any change here trades that against Class A.

### 13.3 Streams and queues on one shard

`run-ab.sh coexist`, 1 shard. The streams are 6 appends a second of 10 KiB at
random instants (a 64% busy pump) and 8 reads a second, timed from the instant
each was due. The queue is 10x: 173 messages a second sent, 174 completed.
p50 / p99 / max in ms:

| | Streams alone | Beside the queue | Change at p50 / p99 |
|---|---:|---:|---:|
| Append | 37.8 / 72.2 / 78.7 | 59.5 / 134 / 307 | +57% / +86% |
| Tail read | 4.8 / 32.4 / 36.8 | 4.1 / 30.1 / 32.7 | none measurable |
| Scan from the start | 5.9 / 35.1 / 39.0 | 5.0 / 10.0 / 35.0 | none measurable |
| Peak RSS, MiB | 54 | 117 | +63 |
| WAL PUTs a minute | 381 | 1,494 | +1,113 |

The queue beside them: send 64 / 134, claim of due work 69 / 109, settle 59 /
126, lag 88 / 440. Over the streams alone it cost 114 Class A (107 WAL PUTs) and
57.8 Class B (50.0 SST GETs) per 1,000 messages, and 1,067 bytes in per message.

### 13.4 Idle queues, and messages that fall due

66 long-poll consumers on 6 empty queues of one shard, 120 s, against the same
queues with no consumer:

- **Parked consumers cost no store requests.** 0 WAL PUTs and 0 SST GETs a
  minute. The open shard itself makes 155-195 Class B a minute (SlateDB
  polling for the next manifest and compactions object), with or without them.
- **A scheduled message waits up to 5 s for a parked consumer.** Nothing wakes
  a claim when a message falls due: it looks again after a nap of at most 5 s
  (`src/application/queues/delivery.rs`). Measured from `availableAt`:

| | Probes | p50 | p99 | Max |
|---|---:|---:|---:|---:|
| Sent for now, idle queue | 24 | 117 | 181 | 181 |
| Scheduled, idle queue | 48 | 1,646 | 4,647 | 4,647 |
| Scheduled, 1x replay | 1,414 | 182 | 4,343 | 4,993 |
| Scheduled, 10x replay | 14,155 | 85 | 554 | 5,009 |
| Scheduled, 100x replay, 2 shards | 141,528 | 63 | 173 | 284 |

Traffic hides it: another send or settle on the queue wakes the claims.

### 13.5 An operator's request stops the shard

One shard, streams at 40 single-record appends a second, a queue with 12,000
failed and 100,000 scheduled messages. Each window lasts until an append
commits again. Append latency as p50 / p99 / max in ms:

| Window | Lasted | Stream appends | Failed appends | The operator's request, p50 |
|---|---:|---:|---:|---:|
| Quiet | 30 s | 85 / 133 / 143 | 0 | |
| List failed, one pass, 1,000 a page | 7.4 s | 417 / 1,583 / 1,661 | 0 | 584 |
| List failed, 4 at once, rows now cached | 15.3 s | 122 / 205 / 235 | 0 | 118 |
| Cancel 8 x 1,000 ids, 4 at once | 13.6 s | 3,292 / 7,069 / 7,143 | 0 | 6,340 |
| Cancel 1 x 10,000 ids | 17.6 s | 5,099 / 9,958 / 10,004 | 308 of 708, 408 | 10,007, 503 `queue_timeout` |

- **Cause.** The committer runs a shard's operations one at a time and awaits
  each cold row it reads inside the group: about 34 SST GETs a second during
  the cancels, one round trip at a time, at a tenth of a core. A cancel holds
  the shard about 1.7 s per 1,000 ids. Stream reads do not pass through it and
  were not affected.
- **The timeout does not end it.** The operator got 503 after 10 s; the shard
  took no append for another 7.6 s.
- **The failed view ends early without saying so.** One pass over 12,000 failed
  messages listed 11,000 and then answered `next: null`. A page after a cursor
  reads the index from its start, 10,000 rows and the page
  (`nq_failed_offsets`), so nothing past row 11,000 is reachable at a limit of
  1,000, and every page after the first reads up to 11,000 rows in the
  committer.
- The seeded rows had left memory for the store. Rows still in memory
  cancel in a fraction of a second (a smoke run cancelled 4,000 in 0.1 s), so a
  small or fresh queue does not show this.

### 13.6 Commands

```bash
cargo build --locked --release --bin streams-slate --bin s3lite
(cd bench/awsbench && cargo build --locked --release)
B=$PWD/target/release/streams-slate R=$PWD/target/q0/campaign
export WARMUP_S=45 DURATION_S=90 DRAIN_S=90 PROFILE=peak COMPRESS=160 BASELINE_INTERVAL_MS=1600
D="--delay-scale 0.25"
H="$D --send-concurrency 256 --max-consumers 256 --handler-ms 25,250"
run=bench/queues-cost/run-ab.sh
ARMS=A $run ab q0-s2 $B $R/s2                                                    # the shared arm A
ARMS=B ARM_A_DIR=$R/s2/A SCALE=1   REPLAY_ARGS="$D" $run ab q0-s2-1x   $B $R/s2-1x
ARMS=B ARM_A_DIR=$R/s2/A SCALE=10  REPLAY_ARGS="$D" $run ab q0-s2-10x  $B $R/s2-10x
ARMS=B ARM_A_DIR=$R/s2/A SCALE=100 REPLAY_ARGS="$H" $run ab q0-s2-100x $B $R/s2-100x
ARMS=A QUEUE_SHARDS=1 WARMUP_S=10 DURATION_S=60 $run standalone q0-s1 $B $R/s1   # an empty cell
ARMS=B QUEUE_SHARDS=1 ARM_A_DIR=$R/s1/A SCALE=100 REPLAY_ARGS="$H" $run standalone q0-s1-100x $B $R/s1-100x
DURATION_S=120 REPLAY_ARGS="$D" $run coexist q0-coexist $B $R/coexist            # arms S C I D, 14 min
# the ceiling steps, SCALE=200 and 400
ARMS=B QUEUE_SHARDS=1 ARM_A_DIR=$R/s1/A WARMUP_S=40 DURATION_S=45 DRAIN_S=60 SCALE=200 \
  REPLAY_ARGS="$H" $run standalone q0-s1-200x $B $R/s1-200x
```

About 30 minutes for the baseline, plus the ceiling steps. An `ab` run exits 1
when `cf_bill.py` prints `NOT MET`, as all three did; its verdict sets a
busiest-hour month against the average month's ceiling, so read the
per-million figures instead. The raw files stay under `target/`.

## 14. After the Queues 10x waves (Wave Q3, 2026-12-28)

Exact apples-to-apples rerun of §13.6 at `d8a7d6d5f` (`LAYOUT_VERSION` 12:
Waves Q1–Q3 plus Round 5 Parts 1–2) on the same Mac rig, same posture
(`TOKIO_WORKERS=2`, `ADMIT_RSS_SHED_MB=500`, s3lite 25 ms, `COMPRESS=160`,
`--delay-scale 0.25`, 45 s warm-up, 90 s measured, 120 s in coexistence),
run one arm at a time into `target/q3-val/campaign`. Every arm's mark records
`d8a7d6d5fbebfc0407fecf5614d1d395db1e7dd9`. As in §13, these are short Mac
windows; cost and deployment acceptance stay with the owner.

### 14.1 Cost and latency by scale (`65b2930fc` → `d8a7d6d5f`)

Same definitions as §13.1. Parentheses show the Wave Q0 (`65b2930fc`) baseline
where changed.

| | 1x, 2 shards | 10x, 2 shards | 100x, 2 shards | 100x, 1 shard | 200x, 1 shard |
|---|---:|---:|---:|---:|---:|
| Messages sent a second | 17.2 | 171.6 | 1,715 | 1,721 | 3,392 |
| Messages completed a second | 17.3 | 173.4 | 1,733 | 1,736 | 3,444 |
| Send, ms (p50 / p99) | 85 / 142 *(75 / 138)* | 93 / 146 *(72 / 143)* | 54 / 125 *(51 / 85)* | 58 / 117 *(64 / 147)* | 61 / 132 *(65 / 213)* |
| Claim of work already due | 89 / 135 *(100 / 135)* | 88 / 138 *(99 / 107)* | 60 / 132 *(68 / 109)* | 63 / 131 *(61 / 97)* | 60 / 128 *(61 / 94)* |
| Settle | 89 / 135 *(73 / 135)* | 88 / 138 *(61 / 131)* | 60 / 132 *(55 / 106)* | 63 / 131 *(56 / 134)* | 60 / 128 *(58 / 197)* |
| Lag | 115 / 231 *(161 / 3,741)* | 118 / 387 *(94 / 532)* | 75 / 169 *(66 / 182)* | 72 / 150 *(64 / 171)* | 65 / 142 *(63 / 184)* |
| Class A per 1,000 messages | 466 *(616, -24%)* | 48.1 *(131, -63%)* | 16.0 *(24.7, -35%)* | 14.1 *(19.7, -28%)* | 9.07 *(10.0, -9%)* |
| of which WAL PUTs | 443 *(582, -24%)* | 45.4 *(124, -63%)* | 15.1 *(23.3, -35%)* | 13.3 *(18.7, -29%)* | 8.53 *(9.4, -9%)* |
| Class B per 1,000 messages | 98.3 *(115, -15%)* | 20.9 *(49.6, -58%)* | 21.3 *(36.5, -42%)* | 27.5 *(37.2, -26%)* | 29.2 *(33.9, -14%)* |
| of which SST GETs | 50.5 *(74.3, -32%)* | 17.5 *(39.6, -56%)* | 20.2 *(34.6, -42%)* | 24.7 *(34.0, -27%)* | 27.7 *(32.2, -14%)* |
| Bytes into the store per message | 1,372 *(1,653, -17%)* | 799 *(1,047, -24%)* | 779 *(883, -12%)* | 786 *(920, -15%)* | 799 *(922, -13%)* |
| CPU, ms per 1,000 messages | 2,419 *(3,618, -33%)* | 790 *(1,119, -29%)* | 240 *(201, +19%)* | 229 *(196, +17%)* | 126 *(128, -2%)* |
| Peak RSS in the window, MiB | 55 *(56)* | 85 *(95, -11%)* | 255 *(270, -6%)* | 234 *(278, -16%)* | 279 *(321, -13%)* |
| Marginal, $ per million sent | 1.85 *(2.44, -24%)* | 0.215 *(0.543, -60%)* | 0.084 *(0.122, -31%)* | 0.079 *(0.104, -24%)* | 0.059 *(0.065, -9%)* |
| Fully loaded, $ per million sent | 2.00 *(2.66, -25%)* | 0.263 *(0.612, -57%)* | 0.099 *(0.134, -26%)* | 0.093 *(0.116, -20%)* | 0.067 *(0.073, -9%)* |
| Valid | yes | yes | yes | yes | no |

- **100x at 2 shards now meets `cf_bill.py`'s stricter busiest-hour month check
  (`goal MET`, 84.0% margin: $438.00 fully loaded against the $549.05 ceiling).**
  On actual messages sent, 100x at 2 shards is **$0.099/M fully loaded**
  ($0.084/M marginal; 91.8% margin against Cloudflare's $1.207/M), and 10x at
  2 shards dropped **2.3x** ($0.612 → $0.263/M fully loaded; $0.215/M marginal,
  below Cloudflare's $0.241/M 80%-margin bar).
- **1x hits the 100 ms WAL floor.** Arm A's baseline streams keep the two
  shards at 71% and 58% of the 10/s gap; filling the remaining 7.1 WAL slots/s
  at 17.2 messages/s sets the floor at ~412 WAL PUTs per 1,000 messages (§13.2).
  Wave Q3 measures 443 (down from 582), and 1x delivery lag p99 dropped **16.2x**
  (3,741 → 231 ms).
- **Peak RSS dropped across every high-rate arm** (-11% at 10x, -16% at 100x
  1-shard, -13% at 200x) after dropping in-RAM shadow row copies (Wave Q2 `L11`).
  CPU dropped 29–33% at 1x–10x and ticked up +33–39 ms/1k (~0.03 ms/msg) at 100x.
- **200x on 1 shard is still just past the admission line**, though far cleaner:
  18 `claim_429_rate_limited` errors in a 2.2 s burst 23 s into the window
  (0 send 429s, 0 settle 429s, 0 lost, peak RSS 279 MiB), down from 571 send
  and 144 settle 429s (321 MiB RSS) at `65b2930fc`.

### 14.2 Empty-wake WAL amplification is gone

Count-targeted wakes (Wave Q1 `L1a`) eliminated self-funded flushes from empty
claims. At 1x, 10x, and 10x-beside-streams the pump now sits right on the
100 ms gap (10.0 flushes/s) and hits §13.2's theoretical WAL floor:

| | WAL flushes/s, busiest shard | Requests a flush | WAL PUTs per 1,000 messages | §13.2 gap floor |
|---|---:|---:|---:|---:|
| 1x, 2 shards | 10.0 *(12.4)* | 4.6 *(18)* | 443 *(582)* | 412 |
| 10x, 2 shards | 10.0 *(23.3)* | 16.5 *(35)* | 45.4 *(124)* | 41 |
| 100x, 2 shards | 19.6 *(31.7)* | 23.8 *(78)* | 15.1 *(23.3)* | 4.1 |
| 100x, 1 shard | 22.6 *(31.8)* | 39.3 *(100)* | 13.3 *(18.7)* | 5.8 |
| 10x beside streams, 1 shard | 10.0 *(24.6)* | 21.6 *(36)* | 24.4 *(107)* | 20 |

At 100x (1,715/s) real client requests still cross the pump's 32-request bypass,
trading extra WAL PUTs for ~54–60 ms send/claim/settle p50. At 1x and 10x,
honoring the 100 ms gap trades ~10–21 ms of p50 send/settle latency for the
24–63% Class A reduction above.

### 14.3 Streams and queues on one shard

`run-ab.sh coexist` (1 shard, same 6 appends/s + 8 reads/s stream load beside
10x queue at 172.8 sent/s, 173.9 completed/s). p50 / p99 / max in ms:

| | Streams alone | Beside the queue | Change at p50 / p99 | §13.3 before |
|---|---:|---:|---:|---:|
| Append | 35.5 / 69.5 / 71.9 | 85.6 / 139.3 / 155.2 | +50.1 ms / +69.8 ms | 59.5 / 134 / 307 |
| Tail read | 3.8 / 8.5 / 34.9 | 3.8 / 6.2 / 6.4 | none measurable | 4.1 / 30.1 / 32.7 |
| Scan from the start | 4.6 / 32.7 / 35.0 | 4.6 / 31.3 / 33.7 | none measurable | 5.0 / 10.0 / 35.0 |
| Peak RSS, MiB | 48 | 103 | +55 | 54 → 117 (+63) |
| WAL PUTs a minute | 367 | 620 | **+253** | 381 → 1,494 (+1,113) |

- **Marginal WAL PUTs dropped 4.4x** (+1,113 → +253/min), **Class A per 1,000
  messages dropped 4.4x** (114 → **26.2**, of which WAL PUTs 107 → **24.4**),
  **Class B dropped 3.2x** (57.8 → **18.1**, of which SST GETs 50.0 → **16.0**),
  and bytes into the store dropped **21%** (1,067 → **839 B/msg**).
- **Stream append max halved** (307 → 155.2 ms). Stream append p50 rose from
  59.5 to 85.6 ms solely because the shard now flushes at the configured 10.0/s
  gap instead of 24.6/s driven by empty claim wakes (average half-gap wait ~50 ms
  plus ~35 ms S3 PUT). The queue beside them: send 97 / 147, claim of due work
  93 / 140, settle 93 / 140, lag 118 / 387 (scheduled lag 110 / 383).

### 14.4 Idle queues and scheduled wake lag

66 parked long-poll consumers on 6 empty queues of one shard, 120 s:

- **Zero store cost while parked:** 0 WAL PUTs/min and 0 SST GETs/min over the
  same queues unwatched; 198 empty claims/min (the 20 s long-poll timeout),
  peak RSS 36 MiB.
- **Exact `next_due_at` naps eliminated the 5 s scheduled wake stall** (measured
  from `availableAt`, p50 / p99 / max in ms):

| | Probes | After (`d8a7d6d5f`) | Before (`65b2930fc`) | Improvement (p50 / p99) |
|---|---:|---:|---:|---:|
| Sent for now, idle queue | 24 | 126 / 225 / 225 | 117 / 181 / 181 | — |
| Scheduled, idle queue | 48 | **35 / 51 / 51** | 1,646 / 4,647 / 4,647 | **47x / 91x** |
| Scheduled, 1x replay | 1,414 | **90 / 195 / 450** | 182 / 4,343 / 4,993 | **2.0x / 22x** |
| Scheduled, 10x replay | 14,154 | **110 / 383 / 729** | 85 / 554 / 5,009 | max **6.9x** |
| Scheduled, 100x replay, 2 shards | 141,527 | **73 / 147 / 213** | 63 / 173 / 284 | — |

### 14.5 Operator requests no longer stall reads or fail appends

Same arm D setup (1 shard, 40 stream appends/s, 12,000 failed + 100,000
scheduled). Edge change `#319` caps `:cancel` at 1,000 ids per request (a
10,000-id request now fails immediately with `400 invalid_request`), so the
10,000-id cancel step runs as `10 × 1,000` at concurrency 4:

| Window | Lasted | Stream appends (p50 / p99 / max) | Failed appends | Operator request, p50 | §13.5 before (appends / failed) |
|---|---:|---:|---:|---:|---:|
| Quiet | 30.1 s | 81.0 / 132.7 / 137.6 | 0 | | 85 / 133 / 143 (0) |
| List failed, one pass, 1,000 a page | 9.3 s | **82.2 / 133.7 / 136.1** | 0 | 794 ms | 417 / 1,583 / 1,661 (0) |
| List failed, 4 at once, rows cached | 15.2 s | **80.9 / 131.0 / 132.8** | 0 | 98 ms | 122 / 205 / 235 (0) |
| Cancel 8 × 1,000 ids, 4 at once | 12.7 s | 3,895 / 6,532 / 6,585 | 0 | 6,150 ms | 3,292 / 7,069 / 7,143 (0) |
| Cancel 10 × 1,000 ids, 4 at once | 16.5 s | 4,213 / 6,548 / 6,609 | **0** | 6,425 ms | 5,099 / 9,958 / 10,004 (**308/708**, 503) |

- **Operator reads cause zero stream stall:** `list_pass` and `list_burst` read
  through `QueueSnapshot` outside the committer, keeping stream appends
  indistinguishable from the quiet window (82.2 / 133.7 vs 81.0 / 132.7 ms).
- **All 12,000 failed messages are now reachable** (`listed_in_one_pass: 12,000`
  in 12 pages via the `fc_` cursor, fixing §13.5's silent truncation at 11,000).
- **Zero append failures and zero admin timeouts** across all 18,000 cancelled
  messages. Cold-row cancel mutations still read uncached rows inside the
  committer, so 4 concurrent 1,000-id cold cancels still serialize behind each
  other (~4.2 s p50 / 6.6 s max stream append delay) without dropping requests;
  eliminating that residual delay would require prefetching cold rows on a
  durable snapshot before entering the committer.

### 14.6 Operational notes and follow-ups

- **Failed-message trim pinning (`L7`, `LAYOUT_VERSION` 12):** prefix-only trim
  stops at the first chunk still referenced by any open or failed message. A
  queue holding failed messages (14-day default retention) keeps later sealed
  chunks retained until the oldest failed message expires or is discarded.
- **Next:** real-infrastructure validation on Habanero (streams + queues
  coexisting on a 1 GiB / 1 GB disk cell) once `d8a7d6d5f` clears CI. Raw
  campaign files stay under `target/q3-val/campaign` (uncommitted).
