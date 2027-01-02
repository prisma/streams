# Readiness matrix (authoritative)

Updated 2026-08-14 (R30); the tenancy verdict 2026-10-08; the public-beta
row and the security review's amendment 2026-10-11; engine, tenancy tooling,
and verification snapshot refreshed 2027-01-02 (`slate` `576501409`,
`LAYOUT_VERSION = 12`; launch verdicts unchanged). Older campaign
documents are historical evidence; where a status here disagrees with an
older doc, THIS table wins.

## Launch-scope verdicts (R30 review)

| Scope | Verdict |
|---|---|
| Internal development | Go |
| Existing private preview | Go |
| Larger unbilled private preview, dedicated cells | Go after rc.1 exact-binary certification |
| Public preview, dedicated tenancy | Conditional: platform availability + external security review |
| Paid dedicated-tenant GA | No-go until invoice/reconciliation closes |
| Public beta: single-server shared cells, kept awake, self-serve for the accounts a Prisma Console feature flag whitelists, metered and not charged (owner decisions of 2026-10-11) | Conditional: the public-beta work list (`docs/reviews/2026-09-hardening/NEXT-WORK.md`, "Public beta (decided 2026-10-11)"). The external security review is not required for the public beta: asked whether it is required or waived, the owner answered "not required" (`docs/reviews/2026-09-hardening/README.md`, "Owner decisions", row "Public beta (decided 2026-10-11)"). The other rows, the GA rows included, are unchanged |
| Shared multitenant GA | No-go until Stage 8 (`docs/MULTITENANCY.md` §18): the shared-cell battery and the external security review. Per-request principals and project quotas are in; one single-server shared cell for hand-admitted design partners opens after its own certification (owner decisions of 2026-10-07 and 2026-10-08) |

## Engine (application) — DONE
- Durable maintenance backpressure, exact frame-byte ledger, typed shed:
  PASSED at 100.6% of cap (historical `CAPACITY-R27.md`, available in Git
  prior to `149ca1edc`).
- Fleet handoff at peak backlog with exact gauge restoration + exactly-
  once reconcile: PASSED (handoff-fh185257).
- Cold-shard scheduler: custody model, budget before opening, walk
  continuation cursor (R30), single-guard close (R30). DST gates cover
  peak, fairness, races, rotation.
- Compactor memory profile on EVERY DB family, boot-certified
  (MEMPROFILE_CERT) + structural test.
- Build identity end to end: git commit + build time + binary sha +
  boot id on /readyz and /v1/debug/load; campaign verifier compares all.
- Cost of the survival profile: +4.7% cost units (accepted).
- Storage layout **`LAYOUT_VERSION = 12`** (`src/registry.rs`,
  `src/shard/open_index.rs`, `src/keyspace.rs`): sealer, segment objects,
  fold (`src/spill/`), physical reclamation & expiry purge (`#230`, `#231`,
  `#315`), durable consumer cursor separation (`#314`, layout 10), native
  Queues 10x Wave Q1 (`#318`–`#325`), Wave Q2 dedup-ring accounting and
  lease-token / inline small scheduled queue messages (`#326`–`#327`,
  layout 11), and Wave Q3 prefix-only queue trim (`642266bb6`, layout 12,
  no wire edge change).
- Scale & memory hardening (Rounds 5–8): `Slot80` registry arena + unlinked
  disk Tier 3 (`src/registry/cache/retained/`), 32 MiB process-wide
  sealed-chunk cache (`spill::cache::chunk_cache`, `CHUNK_CACHE_BYTES`,
  `#317`), autonomous fleet stream splitting (`#308`), cross-server
  stream-merge heat decisions (`#307`), autonomous shard topology policy
  (`#261`), `retire_before_open` cache release (`2a0274d8c`), and local
  100k stepped ramp 8/8 PASS (`NEXT-WORK.md` §36).
- Formal & chaos verification (as of `576501409`): 37 / 37 implemented formal
  obligations fresh (`23` Kani, `14` TLA+; `FORMAL_CHECK_OK`), Specular
  16-finding protocol audit closed (`b0e676b99`, `77dba7a82`, `61d1a500d`),
  and live 2-node Jepsen chaos campaign closing 4 multi-node bugs
  (`#328` `64478b4b3`, `#329` `8c09b8718`, `#330` `56182263e`, `#331`
  `aa2149888` + mutant killers `576501409`).

## Tenancy — CORE IMPLEMENTED; STAGE 8 CERTIFICATION & EXTERNAL REVIEW OPEN
**Many projects per cell is the chosen architecture** (decided
2026-08-14; implementation plan delivered and frozen 2026-08-15 as
`docs/MULTITENANCY.md` — that document is the contract; the historical
stage-by-stage conversion inventory `MULTITENANCY-MAP.md` was retired in
`149ca1edc` and remains in Git history).
Core multitenancy engineering tracked there (§20) is implemented:
container-qualified identity everywhere (`LAYOUT_VERSION = 12`,
succeeding layout 11; edge change #253), per-request verified principals
with exact ownership/grant version checks (`src/auth/`),
container quotas (`src/quota/`; workspace container caps live in
`deploy/issuer` and `deploy/cell-admin` after edge change #253 removed
workspace identity from the server), and separate
customer/fleet/operator/watch trust boundaries. Shared-cell operator and
public-beta tooling is implemented in the tree (`deploy/cell-admin` including
`keys add`/`keys retire`, `deploy/issuer` + `deploy/composer-issuer`,
`deploy/composer/deploy-release.ts`, `deploy/cell-watch`, `bench/k2cost`
Layer B harness, `deploy/issuer/e2e.test.ts` on the release binaries in CI,
and `scripts/rc-certify.sh --shape single-cell`); open
public-beta items (13-month audit
retention via bucket lifecycle rule or fallback sweep before 2027-11, real
OAuth client C1, edge client-IP header K4, and live Q0/Q5 field
certification) are tracked in
`docs/reviews/2026-09-hardening/NEXT-WORK.md`. Shared-cell GA blockers
that remain open before Stage 8 exits: transfer without data rewrite
(historical hold retained here pending owner reconciliation with the
2026-11-08 decision in `docs/MULTITENANCY.md` that containers do not move
between workspaces),
the shared-cell field battery, and the external security review. Until
Stage 8 exits, deployments remain one-project-per-cell dedicated, except
the one single-server shared cell for design partners the owner chose on
2026-10-07, which opens after its certification
(`docs/reviews/2026-09-hardening/README.md`, rows "Launch shape and
routing" and "Shared cells Q5"). Amended 2026-10-11: the public beta
also runs on single-server shared cells, kept awake and self-serve for
Console-whitelisted accounts, and opens without the external security
review, which the owner waived for the beta ("not required"; the same
README, row "Public beta (decided 2026-10-11)"); the GA blockers listed
here are unchanged.

## Platform (Prisma Compute) — BLOCKING GA
1. Stale-build serving: deploys must carry an expected digest, VMs must
   report the running digest, readiness must fail on mismatch, and the
   edge must route only digest-matching-ready instances. Application
   detection exists; prevention must be platform-owned, with platform
   acceptance tests.
2. Silent zombie / crash-loop: a dead process must be removed and
   replaced; today the version stays "running" and the edge keeps
   routing infrastructure failures.
3. cgroup memory.peak not exposed to the sandbox (kernel-peak capture
   blocked).

## Billing — usage dashboards provisional; invoicing DISABLED
Remaining before paid GA (live spec `docs/OBSERVABILITY-BILLING.md`;
historical `OBSERVABILITY-BILLING-STATUS.md` available in Git prior to
`149ca1edc`): ledger <->
rollup <-> artifact reconciliation + drift alerts, invoice export with
acknowledged delivery, retention jobs, three-node fleet billing
acceptance, ops-history/SLO work, documented terminal-closure residual.

## Ops & security before GA
- Two+ ready instances per active cell; stable service/LB endpoint
  (never version-scoped preview URLs); documented SLO regions only.
- External security review (not required for the public beta: the
  owner's "not required" of 2026-10-11, an amendment for the beta only);
  token rotation/revocation; dependency scanning;
  restore/corruption/region-loss drills on record.
- Alerts: maintenance backlog, bulk-gate waits, compaction working set,
  scheduler deferrals (walk_deferred_total), terminal billing debt,
  fork cleanup debt (fork_debt_stale: a pending marker or a stalled
  reconciler circle older than 3 × FORK_DEBT_SWEEP_SECS),
  digest mismatch, platform-origin 5xx/404, billing readiness.

## Service obligations from formal verification (open)
Recorded by the first formal-verification spike
(docs/PRISMA-STREAMS-FORMAL-VERIFICATION-ROADMAP.md §0). Each stays open
until its acceptance criteria are met. None of them is a model result.
- **Physical reclamation of hard-deleted incarnations (TLA-019-F3).**
  Built by layout 6A package 6 (edge change #230; acceptance met except
  where noted). (1) The policy is SPEC C6: a hard-deleted or replaced
  incarnation is purged once its end is 10 minutes old (edge #315: no
  usage is awaited); fork references block it (a soft-deleted or
  fork-retained source is never purged), and an expired one becomes a
  tombstone 10 minutes after its expiry and is purged then (edge #231). (2) Every row keyed by the incarnation's hash is
  deleted (tail, pending, producers, seq lanes, seal
  fence), its sealed chunks are decremented, and each segment object with
  no live chunk is deleted after a 10 minute grace; SlateDB GC then
  reclaims the SSTs. (3) DSTs: a same-name recreate
  (`purge_lifecycle::an_expired_stream_is_not_purged_within_its_tombstone_delay_and_a_recreation_purges_it`),
  a live fork child
  (`purge_lifecycle::a_source_its_fork_reads_is_never_purged_until_the_fork_is_deleted`),
  and waiting for its own commit group
  (`shard::seal::gc_tests::a_purge_waits_for_its_own_group`; edge #315
  removed the usage-ledger dependency).
  (4) Reclaims and deletes run in batches of at most 2,048
  (`a_reclaim_runs_in_bounded_batches_and_resumes_after_a_failed_one`).
  (5) `/operator/data.json` `local.gc_unreclaimed_incarnations` and
  `local.gc_oldest_unreclaimed_late_secs` with cell-watch row 32 (NOTIFY
  over an hour late), and row 31 (PAGE on any inexact decrement). TLA-019
  checks the refcount GC (`RefGC`). #230 and #231 ratified by the lead
  under the owner's delegation (R1, R2).
- **GC convergence without further writes (H14, TLA-019-F2).** An
  unreferenced SST newer than a quiet partition's last compaction or newest
  L0 is never collected. Acceptance is in
  docs/dst/DST-EXPANSION-SPEC.md §9.12.3: the SST is deleted within a
  stated bound on a partition with no writes, with no new periodic LIST.
- **H11 completeness against lost durable postings or rows (TLA-018-F2).**
  This is an owner decision between a coverage mechanism and a revised
  contract (docs/dst/DST-EXPANSION-SPEC.md §9.12.2). Until it is made,
  H11 is not met.

## Deliberately NOT on the GA path
Generic Compute autoscaling, the full deterministic simulator (#108),
SlateDB ReadIoMetrics (#197), warm-scan optimization.
