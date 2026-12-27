# Documentation map

Use this page to find the right document quickly. The repository tracks about
250 Markdown files, and most of `docs/` is dated campaign or review evidence.
This page sorts them into live references, gate inputs and historical records.
When sources disagree, trust them in this order: the code, then
[AGENTS.md](../AGENTS.md), then the live references below, then history. A
historical document records what was true on its date. Do not build or
operate from it.

Entries marked *(hidden)* are left out of default `rg` searches by the root
[`.ignore`](../.ignore). Read them by path, or search them with
`rg --no-ignore-dot`. The filter is reliable only when you search the root or
a single directory: with several path arguments, ripgrep applies it
intermittently.

## Start here

| Document | What it is |
|---|---|
| [AGENTS.md](../AGENTS.md) | The agents' operating manual: working agreement, environment, verification ladder, ratchets, formal and mutation recipes, commit records, known traps. It is loaded automatically. |
| [README.md](../README.md) | Product overview, the three HTTP surfaces (`/v1/streams` product streams, `/v1/queues` native queues, `/v1/stream` raw Durable Streams), quick start. |
| [SPEC.md](../SPEC.md) | Live architecture: decision log (§2), guarantees G1-G10 (§4), limitations. Where the API differs, the product-surface spec below wins (see its header). |
| [NEXT-WORK.md](reviews/2026-09-hardening/NEXT-WORK.md) | The queue of open work, in the owner's priority order. |

## Very large documents: read by anchor

Do not read these whole. Find the heading first, then read only that range
(`sed -n '<from>,<to>p' <file>`, or Read with an offset).

| Document | Size | Find a section with |
|---|---|---|
| [Formal-verification roadmap](PRISMA-STREAMS-FORMAL-VERIFICATION-ROADMAP.md) | ~316 KB, 3,283 lines | `rg -n '^### KANI-047' docs/PRISMA-STREAMS-FORMAL-VERIFICATION-ROADMAP.md`. §0 is the implementation record and §2 the mandatory agent behaviour. Its paths are relative to the repository root. |
| [edge-changes.md](reviews/2026-09-hardening/edge-changes.md) | ~1.8 MB, 6,313 lines | `rg -n '^### #57 ' docs/reviews/2026-09-hardening/edge-changes.md`. The index table comes first; newer records (`#61`–`#279`) are prepended chronologically above the older risk-grouped `#1`–`#60` section. |
| [verification/manifest.json](../verification/manifest.json) | ~291 KB | `rg -n '"id": "KANI-047"' verification/manifest.json` |
| [TLA+ group READMEs](../verification/tla/history/README.md) | 150 / 81 / 69 KB (history / durability / seal) | `rg -n '^### TLA-016' verification/tla/history/README.md` |
| [exception-audit-2026-09.md](quality/exception-audit-2026-09.md) | 95 KB | `rg -n '^## ' docs/quality/exception-audit-2026-09.md` (the owner decisions D1-D9 are under "Decisions for the owner") |
| [WIRE-MATRIX.md](refactor/WIRE-MATRIX.md) | ~198 KB in 373 lines | `rg -n '^### 2\.7 ' docs/refactor/WIRE-MATRIX.md`, or search for the route |
| [RUNBOOK.md](../RUNBOOK.md) | ~138 KB | `rg -n '^## ' RUNBOOK.md` |
| [verification/assumptions.md](../verification/assumptions.md) | ~60 KB, 51 entries | `rg -n '^### ASM-' verification/assumptions.md` |

## Live references by topic

**Architecture and contracts**
- [SPEC.md](../SPEC.md): engine, storage, guarantees. [COMPUTE-SPEC.md](../COMPUTE-SPEC.md): the fleet, routing and storage tiers on Prisma Compute (cited by `src/fleet.rs`).
- [ROUTING-V3.md](ROUTING-V3.md) (routing keys, segments, keyed reads), [SCALING.md](SCALING.md) (segment split/merge, host rebalancing), [LIVE-FEED.md](LIVE-FEED.md) (SSE subscription contract), [MAINTENANCE-BACKPRESSURE.md](MAINTENANCE-BACKPRESSURE.md) (the unsealed-backlog latch). Current storage is **`LAYOUT_VERSION = 8`**: layout 6's sealer, segment objects, seal directory and physical GC (`SPEC.md` §3.3-§3.6, `src/shard/seal.rs`, `src/shard/seal/gc.rs`, `src/spill/`), the container rename (edge #253), and layout 8's entity-tagged keyspaces (`src/keyspace.rs`) and shard identity row (`src/shard/open_index.rs`).
- Application-owner contracts, cited from `src/` and the formal models: [append-transitions.md](append-transitions.md), [creation-transitions.md](creation-transitions.md), [seal-transitions.md](seal-transitions.md), [runtime-resources.md](runtime-resources.md), [crypto-frame-v4.md](crypto-frame-v4.md) (frame v4/v5 encryption, the wire format since layout 5), [crypto-page-v6.md](crypto-page-v6.md) (stored pages since layout 5, retained in layout 8: format, keys, checks and cryptographic acceptance).
- [PROVIDER-CONTRACT.md](PROVIDER-CONTRACT.md): the object-store provider suite behind ASM-OBJSTORE-CAS.
- [OBSERVABILITY-BILLING.md](OBSERVABILITY-BILLING.md): the normative billing, usage and telemetry design.
- [read-experiments/final-disposition.md](read-experiments/final-disposition.md): reads have one permanent production path, with no runtime switches.
- [CONFORMANCE.md](../CONFORMANCE.md): the pinned Durable Streams suite. [sdk/README.md](../sdk/README.md): the TypeScript SDK; [sdk/CHANGELOG.md](../sdk/CHANGELOG.md): its release notes, packed with it.
- [AUTHENTICATING.md](AUTHENTICATING.md): the public beta's customer reference for authentication: the credential, its exchange at the interim issuer (`POST /v1/token/streams`), token lifetime and refresh, the `Streams-Encryption-Key` header, the exchange's and the server's auth refusals with their retry rule, revocation and rotation. BETA-REFERENCE links it.
- [QUEUES-DESIGN.md](QUEUES-DESIGN.md): **revision 8 (2026-10-23); architecture and Q0-first sequence approved**: native queues over streams of kind `queue` (queue storage mode in the shard database with guarded absorption consumers, a four-stage reclamation lifecycle with deletion debt, a coverage rule over named SlateDB primitives, a trigger floor and a quiet-shard GC completion rule, accounting by state lifetime, capacity reservations, a queue-wide availability index under a durable queue clock, the `default` group with fenced leases and per-cycle deadlines, durable failed deliveries with budgeted redrive and republish, a keyless maintenance sweep with timers served through the billing sweep's rotation, a `deleting` fence, `/v1/queues` routes, the SDK runner and wake-up notifications; named and ordered groups later) and owner decisions D1-D22. Revision 9 (proposed) is QUEUES-IDLE below.
- [QUEUES-IDLE.md](QUEUES-IDLE.md): **revision 9 of the queues design, proposed 2026-11-03, not implemented**: what a forgotten queue costs today (an hourly sweep while anything is pending, a wake-up a minute while a backlog goes unclaimed), three findings in the sweeper and collector (a roster page that starves queues past 4,096, a collector that re-reads every roster state row, serial notifications), and the rules: sweeps only at real deadlines with a debt index, a roster ordered by deadline, catch-up on access, parking after 24 h, dormant wake-ups and billed wake-up attempts (D23-D28).
- [QUEUES-PLAN.md](QUEUES-PLAN.md): the queues build and verification plan: packages Q0-Q6 (85-118 days for the first release), Q0's storage-feasibility experiment with its build order, cases and go/no-go gates, and the Q5 verification.
- [QUEUES-DESIGN-REVIEWS.md](QUEUES-DESIGN-REVIEWS.md): the review record for the queues design: each review's points of revisions 1-6 and where the design answers or declines them.
- [STREAMS-COST-LEVERS-2026-10.md](STREAMS-COST-LEVERS-2026-10.md): Streams at Cloudflare K2's price: the four-profile benchmark and modelled cost (Fable 5.1's report, kept outside the tree), the screening of the first cost levers on the launch posture (live-window scan cache, tail ring, `_ops_metrics` at 60 s landed; history fan-in deferred) and the levers that decide the goal next.
- [QUEUES-PRICING-BENCHMARK.md](QUEUES-PRICING-BENCHMARK.md): the queues price goal (Cloudflare parity at an 80% infrastructure margin), the control-plane scenario and its Cloudflare bill ($27.06 a month, a $5.41 cost ceiling), the cost benchmark that decides the goal after Q5 (Q0 runs a preliminary), and the pre-build estimate; calculator and measurement rig in [bench/queues-cost](../bench/queues-cost/README.md).
- [SCALE-VALIDATION.md](SCALE-VALIDATION.md): the guide for validating streams and queues at scale on a Prisma Compute fleet: the deployment posture (1-2 shards per instance, the 100 ms WAL gap) and how to verify it, the streams and queue tests with their void and stop rules, the cost model (WAL PUTs per busy shard), measured cost against Cloudflare's prices, acceptance bars and the report template.
- [SCALE-VALIDATION-149.md](SCALE-VALIDATION-149.md): the companion guide for prisma/streams#149's run on Compute: a cell that starts on one instance and one shard (`FLEET_MIN=1`, `FLEET_MAX=64`) and must split, scale out, merge and scale back in by itself; the commit and naming checks, topology and size, Compute's external scaling mode, the held-waits bound, the ramp's bars, the local compressed ramp that gates the Compute run with the 10,000 leg's results (§6.2), and the report.
- [scaling/](scaling/): the scaling program's design documents as they stood when the code landed (push 4); the code is the authority where they differ. [S4-DESIGN.md](scaling/S4-DESIGN.md) (rev 2.1: the topology, its intent and lease, the open-path fence and claim, the manual split and its pause), [S5-PLAN.md](scaling/S5-PLAN.md) (the topology policy's split and merge triggers and their coupling to the fleet's count), [S6-DESIGN.md](scaling/S6-DESIGN.md) (rev 6: the merge, its claimant, and lineage GC), [FLEET-HYSTERESIS.md](scaling/FLEET-HYSTERESIS.md) (rev 1: the fleet count's grow-at-once, shrink-after-`SCALE_IN_SECS` hysteresis).
- [LIMITS.md](LIMITS.md): the product's limits, sourced from the shipped profiles and the code: storage is unlimited (edge change #244), throughput is capped per project on a shared cell (at unit and at the largest weight), per stream and per queue (measured figures labelled), the 429 answers at each cap, and the dedicated cell as the way past a shared cell's share, with what a dedicated 1 GiB cell does not give. SPEC §6 (C9) links it.
- [BETA-REFERENCE.md](BETA-REFERENCE.md): the public beta's customer reference: per-project limits on a shared cell (provisional until the envelope arm), the 413, 429 and 503 answers with `Retry-After` and `retryable`, the append retry rule, and what the beta does not promise. SPEC §6 links it. [BETA-DATA-POSTURE.md](BETA-DATA-POSTURE.md): the beta's data posture as built (where data lives, what is encrypted under which keys, retention, erasure, one instance, no SLA, no backups), the engineering half of its terms; the legal parts await Prisma legal.

**Wire contract, edge changes and decisions**
- [refactor/WIRE-MATRIX.md](refactor/WIRE-MATRIX.md): the per-route wire contract, first characterized at 685ea035. Update it with every client-visible change. Its `file:line` references are from 685ea035 and have drifted, so find code by symbol.
- [edge-changes.md](reviews/2026-09-hardening/edge-changes.md): before/after records #1-#279. Each new edge change adds a record in the same format.
- [reviews/2026-09-hardening/README.md](reviews/2026-09-hardening/README.md): the hardening acceptance record, the owner's decisions from the second external review (2026-09-25), the split-500 release hold and the deployment gates.
- [LEAD-DECISIONS-2026-10.md](reviews/2026-09-hardening/LEAD-DECISIONS-2026-10.md): the lead's decisions under the owner's delegation of 2026-10-17 (the week to 2026-10-24), each with its reason and open to the owner's reversal; the hardening README's "Owner decisions" table names it.
- [effective-config-diff.md](reviews/2026-09-hardening/effective-config-diff.md): rc.4 vs HEAD effective configuration for each deployment family. This is a deploy prerequisite.
- [config-simplification.md](reviews/2026-09-hardening/config-simplification.md): the audit of every setting the binary reads (2026-09-29) and the five packages of simplifications proposed to the owner. Its per-setting detail is `reviews/2026-09-hardening/evidence/config-audit-2026-09-29/detail.md` (170 KB, hidden from `rg`; read one item by its `#### ` heading).

**Operations and release**
- [RUNBOOK.md](../RUNBOOK.md): build, configure, deploy, monitor, debug. It is compiled into the binary (`include_str!` in `src/operator.rs`), so an edit changes the build.
- [SECRETS-CUSTODY.md](SECRETS-CUSTODY.md): every secret of a shared cell, its issuer and its watch: who holds it, where it is stored, how it rotates, what a leak or a loss means. RUNBOOK's "Shared cells" links it.
- [OPERATIONS.md](../OPERATIONS.md) (durability dependencies, backup, identity, SLOs), [SECURITY.md](../SECURITY.md), [OPS-RELEASE.md](OPS-RELEASE.md) (standing release policies and the fork ledger).
- [STAGING.md](STAGING.md) (staging plan, not yet executed), [GUIDE-COMPOSER.md](GUIDE-COMPOSER.md) (standalone deploy with Prisma Composer; older than the release tools), [BETA-SCRATCH-DEPLOY.md](BETA-SCRATCH-DEPLOY.md) (the public-beta scratch deployment of the cell, issuer, watch and paging stand-in, command by command), [deploy/README.md](../deploy/README.md) (Compute wrapper apps), [deploy/cell-admin/README.md](../deploy/cell-admin/README.md) (the operator guide of a single-server shared cell: profile, admission, tokens, offboarding).

**Multitenancy**
- [MULTITENANCY.md](MULTITENANCY.md): the frozen shared-cell contract (revision 5). [CONTROL-PLANE-INTEGRATION.md](CONTROL-PLANE-INTEGRATION.md) is the proposed platform contract, and [platform-demo/README.md](../platform-demo/README.md) is its executable emulator (used by `scripts/platform-e2e.mjs`).
- The conversion is enforced by `scripts/multitenancy-audit.sh` against `scripts/mt-audit-baseline.txt`. The old map is historical (below).

**Formal verification (Kani and TLA+)**
- [verification/README.md](../verification/README.md): toolchain setup, commands, receipts, what stales what.
- [manifest.json](../verification/manifest.json) (the implemented obligations) and [assumptions.md](../verification/assumptions.md) (the assumption ledger).
- Group mappings: [seal](../verification/tla/seal/README.md), [durability](../verification/tla/durability/README.md), [history](../verification/tla/history/README.md), [topology](../verification/tla/topology/README.md), [queue](../verification/tla/queue/README.md), [spill](../verification/tla/spill/README.md). Kani harnesses live next to their owners as `src/**/proofs.rs`. Regression seeds are in `verification/regressions/<ID>/`.
- [The roadmap](PRISMA-STREAMS-FORMAL-VERIFICATION-ROADMAP.md) is the full planned catalog, not a set of results. Read it by anchor.

**Quality policy**
- [RUST-QUALITY.md](RUST-QUALITY.md): the normative policy, including exceptions and exception growth. The pinned review skill is [SKILL.md](../.agents/skills/thermo-nuclear-code-quality-review/SKILL.md) (hash-pinned in `quality/review-skill-pin.json`; never edit it).
- [quality/exception-audit-2026-09.md](quality/exception-audit-2026-09.md): the exception-reason audit and owner decisions D1-D9.

**Testing**
- [DST.md](DST.md): the simulation model, invariants and fault model, and how to run it. [src/dst/tests/README.md](../src/dst/tests/README.md) maps each contract to its DST module.
- [dst/DST-EXPANSION-SPEC.md](dst/DST-EXPANSION-SPEC.md) is the normative DST spec. [dst/SCENARIO-CATALOG.md](dst/SCENARIO-CATALOG.md) is a gate input (see below).
- Harness READMEs: [bench/soak](../bench/soak/README.md), [bench/docker/harness](../bench/docker/harness/README.md), [bench/lifecycle](../bench/lifecycle/README.md) (the Compute lifecycle checklist and its SIGTERM probe).

## Gate inputs: edit only through their tools

The gates read these files. A hand edit either fails a gate or weakens it.

| Path | Read by | How it changes |
|---|---|---|
| `docs/quality/legacy-diagnostics{,-linux}.json` *(hidden)*, `legacy-source.json`, `syntax-fragments.json` | `scripts/quality/gate.py`, `source_gate.py` | Never. Each is sha256-pinned in `docs/quality/policy.json`. |
| `docs/quality/policy.json` | `gate.py`, `source_gate.py` | Owner decision only. |
| `docs/quality/owners.json` | `source_gate.py` | Hand-add a reasoned row in place (the file is not sorted). |
| `docs/quality/source-allowances.json`, `diagnostic-allowances{,-linux}.json` | `source_gate.py`, `common.py` | Shrink only: `. scripts/dev/env.sh && python3 scripts/quality/gate.py --clippy target/quality/clippy.jsonl --prune`, after a successful `scripts/quality.sh` clippy step on the current tree. |
| `docs/quality/exception-growth.json` | `source_gate.py`, `source_rules.py` | Owner-approved rows only. An agent proposes a row and never adds one. |
| `docs/quality/review-skill-pin.json` | `scripts/quality/config.py` | Never. It pins the review skill. |
| `docs/refactor/architecture-policy.json` | `scripts/architecture-gate.py`, `source_gate.py` | Budget exceptions and SSE core files are owner decisions. |
| `docs/refactor/architecture-review-baseline.json` | `architecture-gate.py` | Never. Hash-pinned; `--capture-review-baseline` refuses to overwrite it. |
| `docs/refactor/architecture-baseline.json` | `scripts/architecture-report.py` | Never. The WP-00 baseline. |
| `docs/refactor/test-inventory.json` | `scripts/test-inventory.py`, `gate.sh`, CI | `python3 scripts/test-inventory.py --write` in the reviewed commit that changes a test. |
| `docs/refactor/test-scenario-map.json`, `docs/dst/SCENARIO-CATALOG.md` | `scripts/scenario-map-report.py --check`; the map also by `test-inventory.py` and `review-evidence.py` | By hand. IDs and status labels must match between the two files. |
| `docs/refactor/SCENARIO-MAP.md` | generated | `python3 scripts/scenario-map-report.py` without `--check` rewrites it. |
| `docs/refactor/review-mechanisms.json`, `scenario-dispositions.json`, `clippy-review-dispositions.json`, `review-unit-relocations.json` | `scripts/review-evidence.py --check` | Re-pin by hand after editing a pinned test. |
| `scripts/mt-audit-baseline.txt` | `scripts/multitenancy-audit.sh` | `bash scripts/multitenancy-audit.sh --regen`, in the commit that moves pinned lines. |
| `verification/manifest.json` | `scripts/quality/formal.py` | By hand. Any edit makes CI run every obligation. |
| `verification/receipts/*.json` | `formal.py check` | Only `formal.py run ... --record` writes them ([commands](../verification/README.md#commands)). |
| `RUNBOOK.md` | `include_str!` in `src/operator.rs`; `scripts/quality/compiler_fixtures.py` | Normal edits, but each one changes the server binary. |
| `conformance/{package,expected}.json` | the `src/protocol_pin.rs` test (`include_str!`) | Change them only together with the protocol pin. |

## Historical record

These documents are retained because live code or gates cite them; older campaign reports, review bulk and platform repros live in git history.

- [DESIGN.md](../DESIGN.md): the July rewrite design (superseded by SPEC.md).
- [EXPERIMENT-PILOT.md](../EXPERIMENT-PILOT.md): the July pilot record, cited from `src/bootstrap.rs`.
- [PER-KEY-ORDERING.md](../PER-KEY-ORDERING.md): the static per-key segment design (replaced by ROUTING-V3), cited from `src/offsets.rs`.
- [COST-WIDE1.md](COST-WIDE1.md), [COST-WIDE2.md](COST-WIDE2.md), [PERF-LIVEFEED.md](PERF-LIVEFEED.md), [SOAK-REGIONS.md](SOAK-REGIONS.md), [SOAK5-REPORT.md](SOAK5-REPORT.md), [TIGRIS-404-COST.md](TIGRIS-404-COST.md): cited from live code/profiles.
- [refactor/BASELINE.md](refactor/BASELINE.md): WP-00 baseline reference (cited by `scripts/architecture-report.py`).
- [quality/adoption.md](quality/adoption.md), [dependencies.md](quality/dependencies.md) and [pr19-merge-review.md](quality/pr19-merge-review.md): the quality adoption and PR #19 standing holds.
- [history/](history/README.md): removed designs such as the queue and state profiles.
- `bench/WORKLOAD-CERT-PLAN.md`: workload certification plan.
