# Next work after the second external review (handoff)

State: living handoff started at `slate` `a079315c` (2026-09-25), updated
through §36 (2026-12-09), and refreshed 2027-01-02 (`576501409`,
`LAYOUT_VERSION = 12`). Read `README.md` in this directory first: its
decisions table is the owner's record of the second external review of
`9813d1cb` and subsequent decisions, and `edge-changes.md` holds client-visible
edge-change records through #331. This file lists what is **not done** (and
records landed milestones where noted), in the owner's priority order, with
enough context to start without the previous session.

Contents:

- [Current status snapshot (2027-01-02, 576501409)](#current-status-snapshot-2027-01-02-576501409)
- [Fixed defect (2026-12-07): the seal directory row decodes a max_ts no chunk can carry](#fixed-defect-2026-12-07-the-seal-directory-row-decodes-a-max_ts-no-chunk-can-carry)
- [Implemented (2026-12-07): a deep read charges its request state](#implemented-2026-12-07-a-deep-read-charges-its-request-state)
- [Public beta (decided 2026-10-11)](#public-beta-decided-2026-10-11)
- [0. How work is done in this repository](#0-how-work-is-done-in-this-repository)
- [1. Composed test: a refused chain's overlapping pages read exactly](#1-composed-test-a-refused-chains-overlapping-pages-read-exactly)
- [2. Closure debts: a paging bug and missing tests](#2-closure-debts-a-paging-bug-and-missing-tests)
- [3. Typed registry read error for an append's first read](#3-typed-registry-read-error-for-an-appends-first-read)
- [4. Item 40: heartbeat, controller progress, serving eligibility, drain](#4-item-40-heartbeat-controller-progress-serving-eligibility-drain)
- [5. F1: two different things carry this name](#5-f1-two-different-things-carry-this-name)
- [6. F2: composition test for a retiring engine's written group](#6-f2-composition-test-for-a-retiring-engines-written-group)
- [7. Bug #7: rollup re-keying by physical segment, as an explicit migration](#7-bug-7-rollup-re-keying-by-physical-segment-as-an-explicit-migration)
- [8. Stale-page repair after a refused chain](#8-stale-page-repair-after-a-refused-chain)
- [9. Release-wide mutation campaign (work package 4)](#9-release-wide-mutation-campaign-work-package-4)
- [10. Smaller items](#10-smaller-items)
- [11. Deployment gates (need the owner or the Compute owner)](#11-deployment-gates-need-the-owner-or-the-compute-owner)
- [12. Formal verification: new obligations and what blocks them](#12-formal-verification-new-obligations-and-what-blocks-them)
- [13. Configuration: fewer settings, and defaults that are what production runs](#13-configuration-fewer-settings-and-defaults-that-are-what-production-runs)
- [14. K2 parity: storage layout 5, fewer uploads, shared cells](#14-k2-parity-storage-layout-5-fewer-uploads-shared-cells)
- [15. Follow-ups from edge change #248's 2d (2026-11-05)](#15-follow-ups-from-edge-change-248s-2d-2026-11-05)
- [16–36. Scaling, topology, and L5–L14 follow-ups (2026-11-09 through 2026-12-09)](#16-follow-ups-from-edge-change-259-2026-11-09)

---

## Current status snapshot (2027-01-02, `576501409`)

This snapshot reflects the live `slate` tree at `576501409` (`LAYOUT_VERSION = 12`, `Cargo.toml` / `sdk/package.json` `0.3.0-beta.1`, `FORMAL_CHECK_OK` on 37/37 obligations: 23 Kani + 14 TLA+, `CI_GREEN`). Historical decisions are retained. Dated status updates supersede earlier implementation status only. Owner decisions and release holds remain authoritative.

### Implemented at this snapshot
- **Storage & Queues 10x (`LAYOUT_VERSION = 12`):** durable consumer cursor separation (`#314`, layout 10), container-level shard usage accounting (`#315`), stream-owned small folded run locators (`#316`), 32 MiB process-wide sealed-chunk cache (`spill::cache::chunk_cache`, `CHUNK_CACHE_BYTES`, `#317`), native Queues 10x Wave Q1 (`#318`–`#325`: next-due stats, bounded operator verbs, failed-view cursoring, settle-on-claim, committer-bypass operator reads, due-time parked-claim wakes, zero-write WAL exemption, queue-ops billing), Wave Q2 (`#326` dedup-ring accounting, `#327` lease-token location and inline small scheduled queue messages, layout 11), and Wave Q3 prefix-only queue trim (`642266bb6`, layout 12, no wire edge change).
- **Scale & memory fixes (Rounds 5–8):** `Slot80` registry arena + unlinked disk Tier 3 (`src/registry/cache/retained/`), autonomous fleet stream splitting (`#308`), cross-server stream-merge heat decisions (`#307`), autonomous shard topology policy (`#261`, landed 2026-11-10), and `retire_before_open` block-cache & retained-descriptor release (`2a0274d8c`).
- **Specular protocol audit:** 16 verified protocol mismatches fixed across Astra Run 1 (`b0e676b99`), Carbon Run 2 (`77dba7a82`), and Fable Run 3 (`61d1a500d`), with all affected TLA+ receipts re-recorded.
- **Live 2-node Jepsen chaos campaign:** found and fixed 4 real multi-node/chaos server bugs (`#328` `64478b4b3`, `#329` `8c09b8718`, `#330` `56182263e`, `#331` `aa2149888` + mutant killers `576501409`).
- **Public-beta operator tooling already in the tree & CI:** `deploy/composer-issuer` (B6; CI checks bindings and boots bundled `issuer/entry.ts` against fake S3), `deploy/issuer/e2e.test.ts` (B7 / X1(a); CI boots release `streams-slate` + `s3lite` with direct `FEEDS_S3_KEY` polling), `deploy/cell-watch` (`ci.yml`), `bench/k2cost` Layer B harness + `tenants.e2e.test.ts` (`ci.yml`), `deploy/cell-admin` (`keys add`/`keys retire`, `offboard`, `revoke`, `reprofile`, `check-sizing`), `deploy/composer/deploy-release.ts` (single-server release + rollback), `scripts/rc-certify.sh --shape single-cell`, and `jsonwebtoken 11.1.0` (`SECURITY.md`).

### Still open (prioritized)
1. **Concrete engineering items (owner decisions noted where required):**
   - **Layer B `H11t` certification probe (`bench/k2cost/hostile.ts:521`):** still calls the retired anonymous watch route (`#303`), requiring owner disposition for `rc-certify.sh`.
   - **Rust hardening & formal backlog:** `KANI-041` (checked `seal_gen_counter`), `KANI-029` (`SegmentMap::split`), item 40 step 3 (scoped withdrawal on repeated shard open failure — changes `/readyz` semantics, requires owner edge decision), item 50 pin retirement (optional), and per-stream max-age retention (client-visible edge change).
2. **Field certification, external integrations & deployment gates (owner-gated):**
   - External WAN scale validation on `576501409` (run externally by the owner).
   - Production provisioning: MVP region/platform was decided on 2026-12-07 (`eu-central-1` / `fra`, Composer, normal Prisma Bucket; `README.md:298`); production workspace, actual buckets (including an optional 13-month `audit/` lifecycle rule beside the built issuer retention fallback sweep), credentials, real Prisma Auth OAuth client (C1), and edge trusted client-IP header (K4) remain open.
   - Q0/Q5 field certification runs on the exact x86_64-musl layout-12 RC binary (Layer B, 1-shard envelope arm, `SC0-1s` 72 h, `SC1` ~30 h, stream-count arm, single-server shared-cell battery), Tigris provider-contract run, Compute lifecycle validation, redacted Compute project env export (with a current comparison method; `scripts/effective-config/` was removed in `132eda5dd`), live scratch-cell key-rotation drill (historical rollback rehearsal completed 2026-10-18/19; any repeat on the exact RC is separate), scoped RC mutation campaign, RC tag (`v0.3.0-beta.1-rc.<n>`), and npm publish of `@prisma/streams` (requires consolidating `## Unreleased` in `sdk/CHANGELOG.md` and replacing the four `sdk/README.md` placeholders).
   - Open owner decisions: cryptographic acceptance on `LAYOUT_VERSION = 12`, "also seed" (`429`→`503` on closed-engine create in `ShardEngine::initial_ack`, §14.7), `USAGE_STREAM_KEY` rotation path (`docs/SECRETS-CUSTODY.md`), whether per-stream max-age retention gates beta, `H11` completeness contract (`TLA-018-F2`), `H14` quiet-partition GC (`TLA-019-F2`), and legal/terms/support channel.

## Fixed defect (2026-12-07): the seal directory row decodes a max_ts no chunk can carry

**Fixed 2026-12-07** (owner approved both `crate::row` exception-growth rows in `docs/quality/exception-growth.json`, `syntax_facts` 519 → 526): `decode_row` (`src/spill/directory/row.rs`) now rejects any `max_ts_ms` past `i64::MAX`, pinned by `spill::directory_tests::a_row_whose_max_ts_no_chunk_can_carry_is_refused`.

## Implemented (2026-12-07): a deep read charges its request state

**Implemented 2026-12-07 (edge change #280, owner-approved):** `ReadHold::claim_until` (`src/admission/read_memory.rs`) now charges `READ_REQUEST_STATE_BYTES` (512 KiB) into the project's read ledger beside the page on the first sealed-chunk claim of a page read (`budget <= READ_INITIAL_RESERVE`) and releases it (waking waiting reads) on `settle`, `unreserve`, or `drop`. Pinned by `admission::read_memory::tests::a_deep_read_charges_request_state_beside_its_page`, `deep_read_state_skips_pre_budgeted_holds_and_wakes_waiters_on_release`, and `dst::dst_tests::read_reserve::a_deep_read_charges_request_state_so_a_projects_line_bounds_its_replays`.

**Remaining scale-bench verification (`P2C_SHAPE=B` + ninth tenant):** confirm admission ≤ 400 MiB and RSS-minus-live ≤ 64 MiB on the Linux release bench; only if RSS-minus-live stays over 64 MiB, add the 400 MiB trigger to the purge-on-pressure sampler.

## Public beta (decided 2026-10-11)

The owner answered the public-beta decision list on 2026-10-11 (README,
"Owner decisions", row "Public beta (decided 2026-10-11)", which quotes his
eleven answers and states in full the two calls he left to the lead); his
answers to the 45 calls of 2026-10-12, to the sixteen of 2026-10-13 and to
the two of 2026-10-14 are the rows "Public-beta calls (decided
2026-10-12)", "Public-beta calls, round 3 (decided 2026-10-13)" and
"Public-beta calls, round 4 (decided 2026-10-14)". The work list below is
drawn from the read-only gap analysis of 50fab9d9 made
the same day (`~/.streams-k2/analysis/public-beta-gap.json` on the owner's
machine): its blockers that remain under these answers, in the order to
start them. Sizes are the sources' where the analysis cites one; no
calendar sum is given. PLAN and DECISIONS are the shared-cells notes under
`~/.streams-k2/analysis/shared-cells/` (14's working notes).

### What the public beta is

- **Admission:** self-serve behind a Prisma Console feature flag: the
  accounts the flag whitelists sign up and serve themselves. The owner:
  "Self serve behind a feature flag - so we whitelist a number of accounts
  on Prisma Console who can then self serve".
- **Billing:** metered, not charged ("metered but not charged"): usage is
  metered and exported as today, and nothing is invoiced.
- **Storage:** layout 6 first ("layout 6 first"): the beta opens on design
  B, "WAL plus one copy" (14.2, item 3); layout 5 data is not carried
  over, since no user stores any.
- **Cells:** one server per cell, kept awake, on the current Compute
  generation ("Keep awake"; "single server on the existing generation").
- **Credentials:** an interim token issuer that Streams builds, deployable
  with Prisma Composer together with Streams ("Build interim one - make it
  something I can deploy with Prisma Composer together with streams.").
- **No external security review before the beta** ("not required").
  READINESS.md and MULTITENANCY.md §20 are amended (r8), not deleted; the
  GA criterion's text is unchanged.
- **Production target:** the owner provides the workspace, region and
  buckets later ("I will provide this later.").
- **Decided by the lead under the owner's "you decide" of 2026-10-11, not
  by the owner:** which legs certify a single-server, fleet-off release
  candidate (question 7), and the mutation-campaign hold for the beta and
  N6 (question 10). The README row states both in full; items 10-12 below
  carry them out.

### What these answers retire

Each is retired for the public beta; where it returns is noted.

- **The wake 404 and W1's wake window.** A kept-awake cell does not wake,
  so the edge's 404 while an instance wakes (RUNBOOK) needs neither the
  new Compute generation nor an SDK or raw-client 404-retry rule, and W1
  is settled with no code change (the lead's reading, README row "W1"):
  its `503` window remains only after a deploy or a restart. A cell that
  sleeps meets both again.
- **The external security review** (READINESS's public-preview condition,
  MULTITENANCY Stage 8 and §20), waived for the beta by the owner.
- **The layout-5 data-reset notice** (README "Shared cells Q6" (c) waived
  it for the first cell, "settled by no users"): with layout 6 first no
  beta user stores layout-5 data, and no 5-to-6 migration path is needed.
- **Invoicing, for now:** the produce meter (stored bytes written), the
  1 KiB minimum per append (14.1, "Needs code"), invoice export and
  live-month reconciliation (READINESS, "Billing") are not beta gates.
  They come before the first month anyone intends to invoice and cannot be
  back-filled: no monotonic stored-bytes-written record exists, and a
  per-request minimum cannot be derived from monthly totals.
- **The new Compute generation for one server.** It stays the
  precondition of multi-server cells (14.5); the asks that bind one server
  (the connection cap, long-lived unbuffered responses) are measured in
  the Q5 run instead (item 9).
- **The split and core packages** (14.5, 14.6): before the first
  multi-server cell, not before the beta.
- **The fleet-only certification legs** for a single-server release
  candidate (handoff, the LiveFeed fleet certification, the canary's fleet
  arm, post-split capacity scaling as product evidence), by the lead's
  call on question 7.
- **The whole-range mutation campaign as the beta's hold:** a scoped
  campaign holds the beta (item 12); the whole range stays the hold for
  the multi-server public launch (the lead's call on question 10).

### Work list, in order

Items 1-7 can start now and run in parallel; item 8 is the owner's and
gates the field runs; items 9-12 certify the release candidate, and since
the lead's call on question 7 runs every certifying leg on the exact
x86_64-musl RC binary, they follow layout 6 (item 2); items 13-18 run
alongside and finish before admission opens.

1. **Q0, RSS after a load** (README "Shared cells Q0"; 14.7). After a load
   RSS stays at 499-562 MB, above the 500 MB shed line, so an idle server
   sheds every tenant's writes. Re-measure on the current binary (the
   figure predates layout 5), take the heap profile, fix the retention;
   layout 5's heap profiles and single-record rerun fold in (14.8). Size:
   unestimated until the profile exists. Who: engineering; memory
   acceptance is the owner's. Keeping the cell awake also makes F1's climb
   bind (+4.07 MB/h on the rollup owner in the F1 field run, unmeasured on
   the launch shape; at that rate an awake cell crosses the shed line in
   about 4-5 days): SC0-1s (item 9) gains an RSS-slope bar over its whole
   72 h with the cell awake (the lead's reading); if the climb reproduces,
   it is fixed before the beta or the owner accepts a scheduled restart,
   itself an outage of the whole cell.
2. **Layout 6, design B — Built (now at `LAYOUT_VERSION = 12`)** (14.2,
   item 3; README "Storage plan"). *Historical estimate at 2026-10-11:* the
   seal spike first (6-9 days), then the build (70-105 engineer-days;
   `~/.streams-k2/analysis/upload-once/DESIGN.md`): 76-114 engineer-days in
   all, the beta's critical path. *Current status (2027-01-02):* built and
   evolved to `LAYOUT_VERSION = 12` (`src/registry.rs`,
   `src/shard/open_index.rs`, `src/keyspace.rs`) — the sealer, segment
   objects, package 5's fold (meeting S13: each shard's in-memory directory
   holds at most one fold period's chunks, HIS-027,
   `shard::seal::memory_tests`, bounded under the shed line by
   `src/spill/budget.rs`), package 6's physical reclamation and expiry purge
   (edge changes #230/#231/#315, `src/shard/seal/gc.rs`), the container
   rename (#253), layout 8's entity-tagged keyspaces, layout 10's
   durable consumer cursor separation (#314), layout 11's Wave Q2 dedup-ring
   accounting (#326), lease-token location and inline small scheduled queue
   messages (#327), and layout 12's Wave Q3 prefix-only queue trim
   (`642266bb6`, no wire edge change) are all in the tree. One `LAYOUT_VERSION`
   and no legacy decoders: a layout-12 binary reads no earlier namespace
   (#126). **Still open:** the owner's cryptographic acceptance on the
   current layout (`LAYOUT_VERSION = 12`) and per-stream max-age retention
   (not yet built; the `seal_directory` `max_ts` defect was fixed
   2026-12-07).
3. **The interim token issuer and an unattended admit-to-bundle path**
   (README "Shared cells Q9" left self-serve to the platform's Stage 1
   issuer; the owner chose an interim one). Built in the landing stack,
   the issuer triage's B1-B5 (edge records #149-#152, ratified at landing
   under X2): `deploy/issuer`, a Bun service sharing `cell-admin`'s state
   in the control bucket, with the credential exchange, its health and
   metrics, the management API, "Sign in with Prisma" against a mock
   identity provider, the page, the audit, the pepper re-hash and the
   unattended offboarding job, and the signing key's rotation and
   compromise drills; its key reaches the cell through the keys feed
   under contract r7 (I2 of 2026-10-12 moved it into an encrypted project
   env var). `cell-admin` gained suspend and resume (e6a7f408) and
   per-project quota (1a1ea18a), so an abusive tenant can be suspended,
   not only offboarded. Still to do before the allow-list opens (refreshed 2027-01-02):
   - B6, **Done**: `deploy/composer-issuer` (`app.ts`, `issuer/service.ts`,
     `issuer/entry.ts`) and `deploy/issuer/composer.test.ts` are built;
     `.github/workflows/ci.yml`'s `sdk-package` job (`ISSUER_COMPOSER_E2E=1`)
     checks the Composer app/service bindings and bundles and boots
     `issuer/entry.ts` against fake S3 (not a live Composer deployment);
   - B7 / X1 (a), **Done**: `deploy/issuer/e2e.test.ts` (opt-in via
     `ISSUER_E2E_BIN_DIR`) boots the real `streams-slate` + `s3lite`
     binaries on the shared-cell profile (`FEEDS_S3_KEY` direct poll),
     exercises self-serve project creation, credential exchange, cross-project
     isolation, live signing-key rotation, revocation, and unattended
     offboarding, and runs in `.github/workflows/ci.yml`'s `sdk-package`
     job (held by `scripts/quality/test_issuer_e2e_ci.py`);
   - B8, done 2026-10-18 (the lane's report:
     `~/.streams-k2/analysis/public-beta/week-2026-10-17/issuer-b8-report.md`):
     the internal adversarial pass over the issuer, cell-admin and the
     cell's acceptance of issuer tokens (no credential, another project's
     credential, a revoked or suspended one, a network position before
     the edge) found no high-severity cross-project or token-validation
     defect: the cell re-checks `iss`, `aud`, the kid's pinned alg and
     audience, the lifetime, the cell, ownership, project status,
     workspace, credential status, expiry and exact `grant_version` on
     every request. It found and fixed one high and two mediums: H1, a
     spray of unknown credential ids grew the issuer's failure table
     without bound and scanned it per request (quadratic CPU, an
     unauthenticated outage of the authorization root; f1fc044c); M2,
     the K4 per-address limits, once wired, would have let one tenant's
     failures behind a shared egress address lock other tenants' valid
     credentials out (9c943271, before K4 made it reachable); M3, the
     SDK sent the credential to an `http:` `issuerUrl` (7a59d754, edge
     change #174). The RUNBOOK's "The interim token issuer (public
     beta)" section and `docs/AUTHENTICATING.md` (linked from
     BETA-REFERENCE and the docs map) are written. Lows listed, not
     fixed: no sign-out and no server-side session revocation short of
     rotating the session key (a member removed from the workspace keeps
     management for up to 8 h); no HSTS from the issuer (the edge's
     unknown); the allow-list read has no single flight while the bucket
     fails; the audit is a record, not tamper evidence; per-instance
     limits reset at a redeploy; the `workspace:admin` consent scope (C2)
     hands the issuer an admin token of every signing-in workspace;
   - C1, Prisma Auth registering the real OAuth client (until then the
     mock identity provider; with the real client a member removed from
     the workspace keeps an issued session for up to 8 h, C3);
   - K4: the per-address limits (`deploy/issuer/limits.ts`, failures
     only since B8's M2) wait on the edge's trusted client-IP header;
     until then one anonymous client can spend the instance's 30 sign-in
     starts a minute, and the exchange's unauthenticated work is bounded
     only by the platform's request rate;
   - the audit's 13-month retention: a lifecycle rule on `audit/` if
     Prisma Buckets offers one, with the bounded periodic fallback sweep
     **Done** (`Audit.pruneExpired` / `Audit.startPrune` in
     `deploy/issuer/audit.ts`, wired in `deploy/issuer/run.ts` every 6 h,
     backed by `StateStore.listAudit` / `deleteAudit` in
     `deploy/cell-admin/{store,s3store}.ts` and verified against `s3lite`
     in `deploy/issuer/e2e.test.ts`);
   - owner calls issuer #1 (offboarding a suspended project) and issuer
     #2 (a workspace taken off the allow-list), decided on 2026-10-13 as
     calls 15 ((iv), a canary witness) and 16 ((b), a reduced mode); both
     built in round 4 ("Decided 2026-10-13, built in round 4", below);
   - found by the stack review of 2026-10-13, closed in round 4: a
     drain's one operator token (about 1,770 s usable) expired on a
     free-tier project of more than about 1,400 streams (4d5cae9c, "Not
     covered"), and a walk now mints a fresh one for each request;
     `cell-admin credential` dropped its staged secret when a state
     save's outcome was unknown (eea3f381, "Not covered"), and now keeps
     it and names it; `ready` and `served` could stay false for good
     while the page polled every 5 s or stopped without a word (3632c9e9,
     cb64345c, f75db7f1), and now a project is proven through any live
     credential, both say why they cannot turn true, and the page backs
     off and stops with a Retry (#171, ratified by the
     owner on 2026-10-15, round-6 call 7).
   Who: engineering; key custody stays the owner's cryptographic
   acceptance (I2 of 2026-10-12).
4. **The Q5 harness and a shared-cell deploy path** (README "Shared cells
   Q5"). *Status 2027-01-02 — Built in the tree:* `bench/k2cost/` holds the
   Layer B harness (`tenants.ts`, `hostile.ts`, `shared_verdict.py`,
   `run-shared.sh`, `tenants.e2e.test.ts` running in `.github/workflows/ci.yml`),
   and `deploy/composer/deploy-release.ts` + `deploy/composer/release.ts`
   implement the shared-cell Composer release/rollback path; live field
   execution in the production region remains under item 9. **Open
   certification issue:** `bench/k2cost/hostile.ts:521`'s `H11t` probe
   still calls the retired anonymous watch route (edge `#303`), requiring
   owner disposition for `scripts/rc-certify.sh`. Layer A
   (isolation at 1,000 projects) already runs in CI on every push
   (`mt-cert-1000`).
5. **Keep the cell awake.** Done in bdf93160: `KEEP_AWAKE=1` in
   `deploy/profiles/shared-cell.env` (unset until then, so the cell slept
   about 3 s after its last request), and `cell-admin`
   (`deploy/cell-admin/profile.ts`) requires it where it refused it, and
   refuses `KEEP_AWAKE_UNTIL_MS`, which would end the guard. The cell
   bills every hour it is up: F1 measured $0.0795 an hour, about $58 a
   month, for one kept-awake 1 GiB server owning one shard (streams-1, the
   rollup owner, scraped every 20 s and running the fleet tick, which a
   fleet-off cell does not run); the shared cell's own floor is SC0-1s's
   to measure (item 9). F1's two-server launch cell is another shape (its
   requests alone $0.151 an hour measured with the routers modelled,
   $0.134 in the composition model). A client observes the kept-awake
   cell (no wake 404, no wake latency after an idle spell): edge record
   #140 states "decided by the owner on 2026-10-11 (public-beta
   decisions)" and is ratified by answer (4), which covers that change
   exactly. `cell-admin`'s requirement and its refusal of
   `KEEP_AWAKE_UNTIL_MS` are operator-side, no client observes them, and
   they are put to the owner to confirm or drop. The awake cell's RSS
   climb is item 1's.
6. **Phase B, narrowed to one shard** (14.4, "Before self-serve"; PLAN;
   design `phase-b.md`, triage `phase-b.TRIAGE.md`). Built for the beta:
   step 14 (counted denials, 38887253; weighted request tokens, the store
   budget Q1 (b′), d25cbb4b and 4e04b354), step 15 (anonymous capability
   lookups, c0d8cbf1), C4 (a creation document over 64 KiB refused,
   0dd6a770; the descriptor cache held to 64 MiB, 9f1bea67), C8 (a catalog
   page reads at most 4 MiB of descriptors, 22cdf30f, and reserves what it
   may hold as a read does, 95329167), the settle handoff (its 4 MiB read
   only under a reservation taken without waiting, a4492753), D′ (a woken
   long-poll takes again only what was appended while it waited,
   e68be656), the four mutation owners Q3(d) deferred (f328edb0; their
   filters gained the C7 legs with C7), and C7 (a) (owner decision P3 of
   2026-10-12: an empty pull pays its coverage read from its project's
   read quota, and a parked pull of a project in read debt does not walk
   again, edge change #175; the phaseb2 lane). Step 13 is covered by the
   issuer's per-workspace cap, step 12 is moot on one shard, and Q1(D) was
   dropped as a self-serve blocker on 2026-10-13 (call 4: D′ instead).
   After the beta: steps 16-18 and 14(d) (per-project shares of the denial
   queue). *Retired as of 2027-01-02:* C7(b) (`src/queue.rs` leased-prefix
   skip, retired with `#314`), `src/application/watch.rs` (retired with
   `#303`), and the proposed `src/audit.rs` mutation owner (already
   registered at `scripts/quality/mutation_owners.py:712`).
7. **A per-project stored-bytes cap.** Done (mechanism built; default changed
   under `#244`). The policy feed carries `max_stored_bytes`; the shipped
   profile default is `CONTAINER_STORED_BYTES_DEFAULT=0` (unlimited unless
   explicitly capped, `deploy/profiles/shared-cell.env:76-81`, superseding
   the earlier 10 GiB default from `#156`); the rollup keeps each project's
   stored bytes and publishes them into admission (b454d923, #157); an append
   of a project at its quota is refused `429 stored_bytes_limit`, not
   retryable (49e3a78d, #158); RUNBOOK documents it and the watch alerts
   on stored growth, daily spend and a stale figure (157cc30e). All
   three records were ratified at landing under X2 (owner answers S1-S3
   of 2026-10-12). The drain-round blind spot is handled by the recorded
   residual (`#158` / `RUNBOOK` row 23) and the implemented cell-watch row
   29 (`r29_bytes_put_growth`) mitigation ("Decided 2026-10-14, built",
   stored-cap #1 below).
8. **The production target** (*Status 2027-01-02:* MVP region/platform
   decided 2026-12-07 as Frankfurt `eu-central-1` / `fra`, Composer, and
   normal Prisma Bucket, `README.md:298`; actual provisioning remains
   open): the Compute workspace on a paid plan, the data bucket, the
   `FEEDS_S3_KEY` bundle bucket, the artifact bucket and the operator
   machine that holds the cell's signing key. A bucket takes its
   project's region when it is created and a project cannot be re-homed,
   so provisioning precedes the envelope arm and the first deploy. Who:
   the owner, with the Compute workspace admin; then a few lines in
   RUNBOOK's shared-cells section.
9. **The Q5 certification runs and the deployment gates they carry**, on
   the exact layout-12 RC binary in the production region: Layer B locally
   (about 4 h a run: 0 leaks over at least 2,000 probe pairs, usage equal to the
   ledger for 1,000 projects, Q0's bar); a stream-count arm at the claimed
   scale (the largest measured shape is Layer A's 1,000 projects x 3
   streams; for example 1,000 x 30 with churn past the ~665 s residence
   horizon; a cell tracks at most 65,536 streams); the one-shard envelope
   arm that sets `CELL_ENVELOPE_*` (Q2(a)'s rows and an edge record);
   SC0-1s (72 h, with item 1's slope bar) and SC1 (about 30 h). About
   6 days of wall time and $40-60. `bench/k2cost/run-shared.sh` runs a
   release cut by `scripts/cut-release.sh` in triage B2's layout
   (`deploy/release.json` and `deploy/cells/`, the bundled `entry.js`,
   `COMPOSER_INPUT` carrying `cellStage` and `deployNonce`; the lead's
   decision deploy-q5 #6 (3) of 2026-10-13), so OPS-RELEASE §7's rule
   (Layer B first, from the RC commit, rehearsed before the cut) can be
   followed; the 2026-10-19 rehearsal ran and failed
   (`LEAD-DECISIONS-2026-10.md:218`), and exact-RC certification remains
   open. The runs carry the deployment gates on the
   existing Compute generation (section 11; README "Deployment gates"):
   Compute lifecycle validation (startup, readiness, restart, the stop
   signal and its kill wait, OOM under 1 GiB, rollback, the wrapper's feed
   poll of #131), the platform export with a shared-cell configuration
   family (about an hour), the edge's idle keep-alive against the 120 s
   header timeout, the release-posture deploy, and, for answer (5), the
   ~1,500-connection edge cap (about 1,200 live subscribers per cell, 150
   per project at k = 8) and long-lived unbuffered responses through the
   edge. Who: the owner approves and accepts (field runs and memory,
   performance and deployment acceptance are his holds); engineering runs
   them.
10. **The release candidate** (the lead's call on question 7). The flaky
    `billing_read_tests` is fixed: it read the process-global
    `BILLING_OPS_REFUSED` counter, which the walk's and the debt pass's
    refusal DSTs also bump (4 of 70 parallel runs failed), and now reads
    the refusals on its own segment (0 of 100).
    *Status 2027-01-02 (on `slate` at `576501409`):* `Cargo.toml` and
    `sdk/package.json` are bumped to `0.3.0-beta.1` (the v0.1.0..v0.15.0
    tags are SlateDB's upstream releases; this product's line is
    v0.2.0-preview/rc, so its RC tag is `v0.3.0-beta.1-rc.<n>`, and a
    plain v0.3.0 GA tag would collide with SlateDB's); `jsonwebtoken` is
    `11.1.0` (`SECURITY.md`'s GHSA row fixed); `scripts/rc-certify.sh
    --shape single-cell` carries the single-cell manifest set and profile
    fence (the fleet LiveFeed canary is explicitly waived for the
    single-cell shape per `OPS-RELEASE.md:290-295, 354-361`; the remaining
    missing pieces are the field-arm manifest adapters and the reshaped
    shared-cell battery, so only Layer B currently writes its manifest);
    all 37 formal receipts (23 Kani, 14 TLA+) are fresh at `576501409`.
    Left: the tag, the x86_64-musl build, `scripts/release-gate.sh` on an
    idle host, the Tigris provider-contract run (the keyed `DELETE` of #96
    has had no real-provider run), and the field arms. Who: engineering;
    the owner supplies the Tigris credentials and starts the field legs.
11. **The shared-cell battery, reshaped for one server**, on the exact RC
    binary (the lead's call on question 7; MULTITENANCY Stage 8): hostile
    and cost-hostile tenants, 1,000 parked consumers (SC0b), the CH probe,
    suspension and revocation under load (item 3's suspension), and
    billing reconciled against the ledger at 1,000 projects. PLAN §4.2
    estimated about $150 and 7 days at the 1 s tier, not re-estimated for
    100 ms, with harness work beyond Q5's. Who: the owner approves the
    budget and accepts; engineering builds and runs it.
12. **The scoped mutation campaign** (the lead's call on question 10), on
    the RC artifact over `billing*`, `rollup*`, `product*`, `usage*`,
    `auth*`, `quota*`, `project_policy*`, `shard*`, `sharddir*`,
    `queue*`, the critical read owners `read_*` and `history_*`, and
    `crypto_page*`, with zero MISSED, TIMEOUT and incomplete: days
    locally, at about a minute a mutant. Before it: N6 as the lead decided
    it (the rotation's cost model becomes the measured 7.5 min baseline
    and 5.0 min per mutant on 8 runners, done on 2026-10-11 with a
    22-night cycle; the `shard` owner's survivors are killed with
    shard-local unit tests, with no filter widening; the pump's pacing,
    herd-settle and durable-wait mutants are documented as performance
    posture until a counter-based oracle exists, recorded on 2026-10-11 in
    "Nightly mutation rotation"; the three log-only guards are removed and
    the real-time boundaries extracted into pure `fn(now)` helpers in one
    receipt-staling `src/shard.rs` commit); the filter-gap census of
    section 10 (N4); and the named survivors on authorization and
    isolation guards (the seal-claim conjunction in
    `src/application/append/close.rs`, the shed guards in
    `src/application/append/submit.rs`, and the per-project reservation arm
    in `src/sse/feed.rs`; the older `src/shard/transaction/queue/{load,mod}.rs`
    files were removed with the consumer redesign in `c8938fb7c`).
    Per-mutant `outcomes.json` stays local: raw-evidence upload stays the
    owner's hold. How the pump's accepted mutants count here, the lead's
    reading, recorded for the owner to correct: their acceptance is a
    disposition, not an exclusion, so they count as MISSED and the
    counter-based oracle that kills them is written before this campaign;
    leaving them out of the count instead would change what a gate counts
    (AGENTS.md section 1, (3)) and be the allowlist section 5 rules out,
    so only the owner could choose it. Who: engineering.
13. **Publish the SDK** (`@prisma/streams` is not yet published to npm).
    *Status 2027-01-02 (on `slate`):* `sdk/package.json` is bumped to
    `0.3.0-beta.1`, the plain-append duplicate-on-retry fix is landed
    (edges #147, #153-#155: a plain append's unknown outcome is
    `AppendOutcomeUnknownError`, never replayed), and W1 / wake-404 retry
    semantics are settled. Still required before `scripts/publish-sdk.sh`:
    consolidating `## Unreleased` entries at the top of `sdk/CHANGELOG.md`
    under the release heading (`publish-sdk.sh:92-98` rejects an
    `Unreleased` leading heading) and replacing the four `sdk/README.md`
    production placeholders (issuer URL, limits page, terms/support
    channel, and storage layout reference) once the production target is
    set. Who: the owner (npm organisation access, the channel) and
    engineering.
14. **A customer reference page and SPEC §6** (about half a day): the
    per-project ceilings a shared-cell tenant meets at k = 8 (today's
    profile values, pending item 9's envelope arm: 176 requests/s,
    257,500 B/s appended, 3,750,000 B/s read, 64 in flight, 150
    subscriptions, 8,192 streams; 8 MiB bodies; 131,072-byte records), the
    `413`, `429` and `503` answers with `Retry-After` and `retryable`, the
    G7 retry rule, and SPEC §6's five stale claims. Who: engineering; the
    owner adopts the wording, and H11's contract is his choice.
    Engineering part done (2026-10-17): `docs/BETA-REFERENCE.md` states
    the ceilings from the profile and the code, marked provisional until
    item 9's envelope arm, with the stored-bytes cap, the free tier's
    rate and store budget, the size limits, every 413, 429 and 503 code
    with `retryable` and `Retry-After`, the retry rule and what the beta
    does not give; SPEC §6 corrects C1, C6, C9 (body, streams, a sixth
    row for connections, retention, a stored-bytes row) and the names
    sentence, and links the page. Still the owner's: adopting the
    wording, H11, and restating the ceilings after the envelope arm.
15. **Terms and a written data posture:** the backup posture item 18
    picks, retention and erasure as built (a deleted stream is
    crypto-erased at once and its objects reclaimed later), content
    unreadable to the operator, one instance, no SLA, and where data lives;
    with layout 6 first, no layout-reset clause. Who: Prisma legal (the
    owner records whether Compute's platform terms cover Streams) and
    engineering (a page and the OPERATIONS.md §2.4 correction; hours).
    Engineering part done (2026-10-17): `docs/BETA-DATA-POSTURE.md`
    states the posture as built, with the legal parts marked for Prisma
    legal. It found that content is unreadable to the operator at rest,
    not end to end: the server holds a stream's key in memory while it
    serves (at most 15 min after the last request, `src/history.rs`) and
    JSON reads return plaintext. OPERATIONS.md §2 says its backup design
    is not built, and §2.4 states deletion as built above the design
    target. Still open: production provisioning in the decided Frankfurt
    region (item 8), the backup posture (item 18) and the legal review.
16. **Support, notices and escalation:** a support route, an outage and
    maintenance notice channel, and a named Compute escalation contact.
    Who: the owner and Prisma; a line in RUNBOOK §7.5.
17. **Minimum alerting:** one poller outside the cell that pages a named
    human on the signals RUNBOOK lists; days. A kept-awake cell removes
    the objection to scraping (a scrape no longer wakes a sleeping cell or
    defeats its idle floor; the lead's reading). *Status 2027-01-02:*
    `deploy/cell-watch` (poller, rules, sinks, paging stand-in, and CI
    tests) is built in the tree; configuring the production sink URL and
    on-call target awaits the owner.
18. **Durability posture:** decide it, enable the cheap protection (bucket
    versioning or soft-delete, if the production buckets offer it) and
    record it; hours if versioning exists, more if a nightly prefix copy
    must be wired (STAGING B6). Who: the owner and the Compute or Tigris
    bucket admin.

### Should-haves before admission opens (same analysis)

- Done 2026-10-11: every job of the three workflows runs on
  `ubuntu-24.04` (the image `ubuntu-latest` resolved to, 20261004.327.1),
  held by `scripts/quality/test_workflow_runners.py`. Moving to Ubuntu 26
  is a later deliberate commit: validate one full nightly there first, and
  bump actionlint with it (1.7.12 does not know `ubuntu-26.04`).
- Signing-key rotation tooling (`deploy/cell-admin/keys.ts`: `keys add
  [--retire-others]` and `keys retire`, tested by
  `deploy/issuer/drills.test.ts` and documented in
  `deploy/cell-admin/README.md` / `docs/SECRETS-CUSTODY.md`) is built;
  rehearsing the rotation drill on a live scratch cell remains open.
- Single-server live release and rollback tooling
  (`deploy/composer/deploy-release.sh` / `deploy-release.ts`, with
  rollback by redeploying the previous release directory, documented in
  `docs/BETA-SCRATCH-DEPLOY.md`) is built and was historically rehearsed
  on a live scratch cell (2026-10-18 rollback/forward deploy and
  2026-10-19 zero-failure field run; `BETA-SCRATCH-DEPLOY.md:352-364`,
  `LEAD-DECISIONS-2026-10.md:211-214`). Any repeat rehearsal on the exact
  layout-12 RC is separate (`RUNBOOK §7.4` stays fleet-shaped).
- A written availability and latency expectation for one kept-awake
  server, published only after the envelope arm and the owner's
  acceptance.
- A stable endpoint: ask whether a Prisma-owned hostname can front the
  Compute service, and have `cell-admin admit` record the endpoint it
  hands out.
- Done 2026-10-17: a custody table for the cell's other secrets, in
  `docs/SECRETS-CUSTODY.md`, linked from RUNBOOK's shared-cell section,
  with the issuer's and the watch's secrets too. It found two gaps:
  `USAGE_STREAM_KEY` has no rotation path (its ledgers pin the key's
  fingerprint), still open; and a hidden canary credential had no revoke,
  closed by landing-4's `cell-admin revoke` (1fa43eec), which takes the
  watch's hidden credentials, with RUNBOOK's canary rotation (f46a2ed9).
- Operator hygiene. Done: RUNBOOK no longer calls `/operator` unsecured
  (cb5e79fa, pinned by `deploy/cell-watch/runbook.test.ts`), and its §5
  table no longer lists `/v1/debug/load` and `/v1/debug/sleep` as open
  (2026-10-17); the wrappers' download failure
  (`serveDownloadFailure` in `deploy/app-server/index.ts` and
  `deploy/app-gen/index.ts`) serves the generic 500 `binary_exited`, as
  the Composer entry and the supervisor do, and keeps the stage, key and
  error in the platform log (627ae830, #172).
- Security-scanning hygiene. Done: every workflow grants its
  GITHUB_TOKEN `contents: read` only, held by
  `scripts/quality/test_workflow_permissions.py`, and the `jsonwebtoken`
  advisory (GHSA-h395-gr6q-cpjc / Dependabot alert 1) is fixed by the
  upgrade to `jsonwebtoken 11.1.0` (`SECURITY.md:64`). Open: dismissing
  any remaining CodeQL false positives on GitHub, an owner action.
- A spend alert in the Tigris and Compute consoles, and a daily human
  check for the first two weeks.
- Pricing validation (the 2 h local 100 ms point, the K2 cost re-run in
  the Q5 arms); beta prices are labelled anticipated until measured.
- The F2 fenced-write `500` (`src/shard/transaction/finalize.rs`), before
  the beta if the lifecycle validation shows Compute overlapping an old
  and a new process.

### Decided 2026-10-13, built in round 4 (landed 2026-10-17)

The owner's round-3 answers that need code (README, row "Public-beta
calls, round 3 (decided 2026-10-13)": "accept all recommended."); each
lands red first with its record, and the records it amends (#151,
#152) keep their status until then; #148's refused-replay rule is
ratified as built (call 7), and its record says so. Call 5 is built: the
denial journal's 64-event allowance is deleted, each aggregate per (code,
status) and drain carries its first denial's route and method as a
sample, R10 is not re-pinned, and #142 is amended and ratified. Call 2
is built: a split is declined in its phase A once the map's segments
plus its live ones plus two pass 192 (`SEGMENT_BUDGET`,
`src/application/topology.rs`; at most 63 splits an incarnation, merges
never declined), pinned by two fleet-off legs in `scaler_split_gate` and
a byte proof in `shared_cell_capacity` (125,820 of 131,072 bytes);
`src/application/topology.rs` is the `topology` mutation owner; #144 is
amended (d) and ratified; sealed-segment pruning is recorded before
cross-server splits (14.6). Call 3 is built: a woken fork long-poll
waits through `wait_fork_tail` (`src/application/read_request.rs`) and
takes its whole `min(maxBytes, 8 MiB)` again, `execute_fork_read`'s
exception row restated with the gate's values; pinned by a red fork leg
and its companion in `read_memory_wakes`; #113 is amended; TLA-018 is
re-recorded at landing. Call 11 is built: `wait_tail` leaves in the
read's mode what its deadline had left, so a long-poll its split wakes
and refreshes onto the published child waits there only that, 25 s at
most in all, on the raw and product surfaces; pinned by a red leg per
surface in `read_application`; #161 records it; the TLA-018
re-record at landing covers it too.

- Call 7, #148: the SDK text-and-test commit for the three-branch
  recovery (fence, seal, anything else; a `421` through the new
  endpoint's client), before `publish-sdk`. Built: c1a500e0.
- Call 8: one shared required-checks script for `promote-rc` and
  `publish-sdk` over the push-event runs at the RC commit, every attempt
  of every required job, and `ci-status.sh` the same selection. Built:
  `scripts/required-checks.sh` (acc1bce4) and `ci-status.sh`'s push runs
  (d7b81d6f).
- Call 9, H11t: quiet versus never (KS p > 0.01 and identical answers,
  8 pairs a second, its own window of at least 360 s, a vacuity guard),
  the fresh gap a FACT. Built: 47be52ae, 49b8c154, f7305784.
- Call 10, the restart window: an SDK probe (a read, a plain append, a
  producer append; any SDK error fails) beside the 10 s bar. Built:
  de5456bd, 76789d58, d7c25a78, 07cd083d.
- Call 13: the OPS-RELEASE section 7 rule (Layer B first from a clean RC
  checkout) and CI running bench/k2cost's unit and Bun tests. Built:
  the rule (d6997ea9), CI's k2cost tests (f501e4f5), and at landing-4
  the tiny manifest's end to end in CI (995f7978).
- Call 14: CI's Composer good boot in the sdk-package job, the issuer's
  four opt-in Composer tests in that step, Bun pinned at 1.4.3. Built:
  33786b3f, eb1a2a94, c69e146c.
- Call 15: offboarding a suspended project through a canary witness,
  with the skeptic's five amendments (item 3). Built in round 4:
  `cell-admin offboard` takes a suspended project (the first run moves
  the canary's catalog-read credential and records the witness version;
  the second sets it active only once the canary answers 200 there or at
  a later version, each probe minted at the version the state holds
  then), the issuer's offboarding job does the same in one attempt,
  `cell-admin canary` mints each probe at the current version, and
  #151 and WIRE-MATRIX restate the delete's reason (f2db04c6, 2340c911,
  0a1d4c1c). The alerting watch, landed since, probes only with its own
  canary credential (append and read), which an offboarding never moves,
  and mints no catalog-read token, so the per-probe rule
  (`deploy/cell-admin/README.md`, "Offboarding a suspended project") asks
  nothing of it.
- Call 16: an off-list workspace's reduced mode, with #151, #152,
  WIRE-MATRIX and the page amended (item 3). Built in round 4
  (#169): only a project create, a credential create and a
  rotation read the allow-list (403 `workspace_not_allowed` off it);
  sign-in admits a workspace off the list while the issuer's state copy
  shows it holding a project (`unavailable` while that copy is stale);
  `GET /auth/session` says `allowListed`, the page shows the reduced
  mode, and `cell-admin disallow` names the levers against a hostile
  session (suspend for a delete, the session key, a replacement
  credential).

### Decided 2026-10-14, built (landed 2026-10-17)

The owner's round-4 answers (README, row "Public-beta calls, round 4
(decided 2026-10-14)": "Agreed on the two questions. Thanks."); both as
recommended.

- Stored-cap #1, the stored-growth alarm's drain-round blind spot (bytes
  stored and deleted between two drain rounds of a shard never reach
  #157's `writtenBytes`): (a) the recorded residual, as built (#158 and
  RUNBOOK's row 23, which names `local.store.totals.bytes_put` as the
  bound from above); (c), built at landing-4: the cell watch's row 29
  (`r29_bytes_put_growth`), a cell-wide NOTIFY when `bytes_put` grows by
  more than 8 × G in 24 h (unattributed; compaction raises it too; the
  factor is the lead's, uncalibrated);
  (b), exact per-project written bytes through a lifetime written-bytes
  counter in the segment snapshot, folded into layout 6's billing-row
  work (L4, slim rows, the same snapshot format change) before L6-G opens
  physical reclamation.
- Alerting #1, the server meters its own billing reads (14.7; RUNBOOK's
  row 17 opened on every enforce cell): (a), built in round 4 (edge
  #160): a red DST (idle rollup steps on an enforce rig leave
  `UNOWNED_METER_EVENTS` and the deployment account's read rows
  unchanged), then `billing::system_read` reads with `internal: true`
  (line-neutral in `src/billing.rs`). RUNBOOK's row 17 text and the
  watch's two opt-in e2e tests changed with it at landing-4.

### Open for the owner

- The production target (item 8).
- C4 and C7, the capacity decisions phase B needs (item 6).
- The stream-count claim: certify tens of thousands of streams in a Q5
  arm, or declare a beta stream ceiling at what Layer B measures (item 9).
- The alerting choice and the durability posture (items 17 and 18), and
  whether Compute's terms cover Streams (item 15).
- Whether E11's physical reclamation and per-stream retention policies
  (8-9 edge records with design B's stage 3b) gate the beta.
- Whether fresh cells start on physical rollup keying (Bug #7 C2 and its
  knob, so no migration is ever needed), before the first invoiced month.
- "Also seed": the create-with-initial-body `429` (14.7).
- Whether `cell-admin` keeps requiring `KEEP_AWAKE=1` and refusing
  `KEEP_AWAKE_UNTIL_MS` (item 5, #140): the implementer's operator-side
  additions to "Keep awake", which no client observes; confirm or drop.

---

## 0. How work is done in this repository

The working agreement, environment, verification ladder, ratchet rules,
formal and mutation recipes, records and known traps that used to live here
are in the repository's operating manual, [`AGENTS.md`](../../../AGENTS.md),
which every agent loads. This file is only the queue of open work.

---

## 1. Composed test: a refused chain's overlapping pages read exactly

**Done: b059e4a2** (`history::bounded_discovery_tests::a_refused_chains_overlapping_pages_still_read_exactly`).
The merge of `slate-kani-and-tla` changed the premise below: readers now admit
an overlapping page whose offsets agree with those already admitted (d16559b3),
so the refused-chain state no longer falls back to the envelope scan. The test
pins exact reads through `read_history2` and `read_history2_keyed_cached` and
honest paging under a small budget. The text below is kept as the original
handoff.

**Owner decision.** Part of closing HOLD-SPLIT-500: "Add the composed test that
creates the specific refused/chained-advance state and reads it through the
public path. Preserve exact filtering, honest continuation cursors, and
resource bounds."

**Background.** The absorber fix (5a6f9f56..b2a8001f) leaves a known residual:
when a refused commit group carried a stream's advance and a later advance of
the same stream was chained behind it, the heal regathers from the durable
boundary while the chained advance's postings pages (flushed before submit)
stay. The pages overlap, so a keyed read counts `POSTINGS_CORRUPT` and serves
the bounded canonical envelope scan (`read_history2_keyed_envelope`,
`src/history.rs`). Records and ledger stay exact. No test composes this state
with a read.

**The state.** The review's probe builds it; it is in
`evidence/refused-chain-probe.patch` (test
`probe_a_refused_chain_heals_with_overlapping_pages`, written against
`src/history/bounded_discovery_tests.rs`, whose helpers it uses: `rig`,
`append_stored`, `enqueue_record`, `wait_until`, `stored_len`,
`applied_tail`, `pages_tile`, `engine.test_hold_commit()`,
`engine.fail_next_absorbed_group()`, `engine.group_failures_tripped()`).
Steps: 4 durable records; hold the WAL put and apply 4 more; hold the commit
gate; G1 gathers [0,4) and parks; release the WAL; G2 gathers [4,8) (chained
from the mark); arm the group failure and drop the gate so G1+G2 are refused;
append offset 8; G3 heals [0,9) from the durable boundary; append offset 9.
Result: pages 0:[0,9) and 4:[4,8) overlap, ledger exact, one
`POSTINGS_CORRUPT` per keyed read.

**What to write.** A real test (not a probe) that:
1. Builds that state and asserts it as a precondition: `!pages_tile(..)`
   (comment that the precondition flips when item 8, stale-page repair,
   lands).
2. Reads key `""` over [0,10) through `read_history2` and through
   `read_history2_keyed_cached`, which the public keyed read calls
   (`src/application/read.rs`), with a large budget: exactly offsets 0..9, each once, in order;
   `POSTINGS_CORRUPT` advanced.
3. Pages the same range with a small `max_bytes` (a few frames per call),
   continuing from the returned cursor: the envelope fallback returns
   `(frames, last, completed)`, where `last` is the last offset scanned and
   `completed` is false when the budget stopped it. The union must be exactly
   0..9, with no duplicate and no skip, and every call must stay within its
   budget.
4. A second key with records interleaved, to prove exact filtering (the
   fallback compares routing-key bytes).
5. Ideally the same through the HTTP product read with a key filter
   (`GET /v1/streams/{name}/records?...`), if the rig can produce the refused
   state behind an HTTP rig; otherwise state that the test drives the read
   functions the route calls.

`bounded_discovery_tests.rs` is 483 lines, so there is room. Its owner for
mutations is the history module; check `scripts/quality/mutation_owners.py`.

---

## 2. Closure debts: a paging bug and missing tests

**Owner decisions (2026-10-01).** "I approve all of these": edge record #87 (the lost close's
walk-side fix, 9f25cf96) is ratified, and its exact fix is approved: a reply
channel on `CommitOp::BillingClose` and `CommitOp::BillingRetained`, answered
with a retryable refusal at the three sites that dropped the operation, with
a warning and a counter, and the walk and the debt pass stopping their page
on a refusal; approved with it are the growth of `CommitOp`'s exception
contract, the module extraction from `src/shard.rs` and the six receipts.

**Owner decision.** Idle-expiry recreation billing is a release blocker:
"a durable, generation-fenced handoff or cleanup obligation with resumable
processing ... Test idle expiry, raw and product recreation, month crossing,
CAS losers, owner movement, and crashes at each handoff boundary."

**What landed (2ba4bc47).** `Registry::recreate` writes a closure debt for the
incarnation it is about to replace (`src/registry/replaced.rs`, objects under
`registry/v4/replaced/<hex project>/<hex name>/<hex epoch>.json`) before its
conditional write. `src/billing/replaced.rs::settle_replaced` runs after
`tombstone_walk` in `sweep_owned_outboxes` (`src/billing.rs`). Rules: if the
debt's incarnation is still stored and live or fork-retained, drop the debt
(the recreation lost to a renewal); if stored and dead, wait (the walk's
terminal path closes it); otherwise close each owned segment at the debt's
`close_ms` while its gauge is open, and mark a segment settled when its owner
finds nothing open; the last settlement deletes the debt. Test:
`dst::dst_tests::billing_controller::a_recreation_over_an_idle_expired_incarnation_still_closes_its_storage`.

**Bug fixed: 40dbf0d3** (the pass now resumes from a cursor on
`BillingService`; test `the_closure_debt_pass_reaches_a_debt_behind_waiting_ones`).
Original note: **Bug to fix first (medium).** `Registry::replaced_page` lists the whole
prefix, sorts, and keeps the first 64 debts. `settle_replaced` therefore
always examines the same first 64. Debts that stay waiting (their
incarnation is still stored and dead, or their segments belong to other
instances) can starve every later debt on this instance forever. Give the
pass a cursor that survives between sweeps (mirror
`state.billing.sweep_walk_cursor()`: `list_with_offset` from the last key,
wrap when exhausted, advance only past completed entries), and bound the
listing itself rather than listing everything each sweep. Red: 65 waiting
debts sort ahead of one actionable debt; the actionable debt must still
settle.

**Tests landed (60d80607, 2026-09-29), and the bugs they found.** The seven
tests below are in `src/dst/tests/billing_closure_debts.rs` and
`billing_closure_owners.rs` (a two-instance rig). They found five settlement
bugs. Three are fixed, each red first:

- B1 (1b65e15d): debts owned by different instances deadlocked.
- B2 (61068487): the tombstone walk stopped at a foreign route, an R29
  regression.
- B4 (8182730e): the drain closed a replaced dirty row at its own clock.

A fourth fix (db126ccd) makes the walk hand back every shard it opened.
Edge change #65 records all four.

The owner decided both policy questions on 2026-09-29. B5: an expired
source its forks still read stops billing at its expiry, which is today's
behaviour, now pinned by
`an_expired_source_its_fork_reads_is_never_replaced_and_stops_billing_at_expiry`.
B3: a correction against a frozen (finalized) month is allowed, so a close
that arrives late must correct its month and stop the carry. **B3 is fixed**
(edge change #66, ratified by the owner on 2026-09-29): a settled late figure
(a month-final, or gauge 0) sets the month's floor exactly and records the
signed difference as a correction; a gauge-0 late snapshot advances the
segment state, so no month not yet closed bills the segment; each later
month already carried from the stale gauge is reversed in the same page
(a correction when finalized, in place between its carry and its freeze).
Pinned by `billing_closure_debts::a_month_closed_before_settlement_still_bills_only_up_to_the_expiry_instant`,
`billing_late_close.rs` and `src/rollup/page/late_close_tests.rs`. Left for
the owner: a late snapshot that still owns bytes does not advance the
segment state, a late non-settled snapshot still drops its same-version
month-final, and a gauge-0 month-final inside its own month's
carry-to-freeze window is still dropped. As originally written:

- **B3.** A close snapshot that arrives after its month was finalized never
  corrects the rollup (`src/rollup/page.rs` `apply_snapshot`'s finalized
  branch returns before the `SegmentState` update, and `apply_late_snapshot`
  saturates). The month stays billed to its boundary and every later month
  carries the stale gauge. Decide whether a negative correction against a
  frozen invoice is allowed.
- **B5.** An expired source with live forks counts as retained for
  recreation (`creation::retained_for_forks`, FRK-019 "behaves as
  soft-deleted"), but not for billing: the walk, the drain and
  `judge_unreplaced` use `soft_deleted && !deleted`, so the storage its
  forks still read stops billing at the source's expiry.

The raw and product PUTs share `Registry::recreate`, not `claim::resolve`,
as the text below says. The original list:

**Missing tests** (in a new DST file: `src/dst/tests/billing_controller.rs` is
already 834 lines of its 1,000):
- **Raw path:** recreate through `PUT /v1/stream/{name}` (raw). Both surfaces
  share `application::creation::claim::resolve`, but it is untested.
- **Month crossing:** expiry in month M, recreation and settlement in M+1
  (`BILLING_CLOCK_OVERRIDE` under `billing_clock_lock().write()`): M's row
  and the M+1 carry must bill storage exactly up to the expiry instant.
- **Owner movement:** a segment of the replaced incarnation opened by another
  instance between debt write and settlement (a two-instance rig, as in the
  fleet DST tests): each instance closes only what it owns, and the debt is
  deleted only after every segment is settled.
- **Crash between the debt write and the replacing write:** write the debt
  (call `registry.record_replaced`) and do not replace. The debt must wait
  while the incarnation is stored and dead; the walk closes that incarnation;
  after a later real recreation the debt settles and is deleted.
- **CAS loser with renewal:** the incarnation is renewed (alive) after the
  debt was written: the debt is dropped and the live gauge untouched. A
  version of this is in the landed test (the "renewed" stream); add one where
  the renewal happens through a real append rather than a direct
  `record_replaced` call.
- **Multi-segment incarnation:** a split stream (several segments) replaced:
  every segment is closed, `settled` grows segment by segment, and the debt
  is deleted only after the last one.
- **Fork retention:** a fork-retained incarnation is never replaced
  (`recreatable` excludes it), so no debt; pin that the retained storage
  keeps billing.

**Decided and done (edge change #72): a billing close applied to a row
that is already closed (found 2026-09-29; the owner approved option (b) the
same day).** The committer applies every `BillingClose`:
clock to the instant, gauge 0, `usage_version + 1`, row dirty
(`src/shard/transaction/maintenance.rs` `billing_close`); `billing_retained`
beside it changes nothing when the flag already matches.
`submit_billing_close` only enqueues, four of the five submitters (walk,
debt pass, the drain twice) decide on a plain read of gauge > 0, and hard
delete reads nothing, so a second submitter that reads the row before the
first close applied closes it again. Reachable on one instance: delete with
the drain or the walk at normal latency, drain with drain when the committer
lags past the 2 s drain period, walk with walk only if a close stays
unapplied for a sweep period. Not reachable across instances (ring gate and
writer fencing), after a failed submit, or by replay. Every submitter uses
the persisted instant, so a repeated close changes no billed figure. It
costs a row and a dirty-marker write, re-dirties a clean row (which can keep
a sweep-opened engine resident), adds at most one `_usage` record and one
ack, and makes the rollup rewrite the month row with zero delta, which moves
`updatedAt` on the usage answer. Production reads the version only as an
ordering and dedupe fence; tests read it as a close count, which is why
`an_expired_source_its_fork_reads_is_never_replaced_and_stops_billing_at_expiry`
failed 2 runs in 40 until it waited for the close to land (7cef509c).

- **(a) Leave the committer; say that a version is not a close count.**
  Reword the field's description and the two comments that call the walk
  idempotent (`src/billing.rs`, line-neutral: the file has no headroom) and
  add a sentence to `docs/OBSERVABILITY-BILLING.md`. No stale receipt, no
  mutants, no edge change. The costs above stay, and a test that asserts
  one more version must wait for the close before it sweeps again.
- **(b) A close that would change nothing is a no-op:** skip when the gauge
  is 0 and the instant is not after `storage_accounted_through_ms`;
  otherwise exactly today's behaviour (a later instant on a closed row
  still moves the clock). A skip never touches the overlay's `dirty` (an
  append earlier in the same group may have set it). Shape: a method on
  `BillingOverlay` (`src/shard/transaction/overlay.rs`) that
  `billing_close` calls, so its exception scope shrinks. Cost: five
  receipts stale by digest (KANI-046, TLA-005, TLA-016, TLA-002, TLA-003;
  no model mentions the close), and new shard-level tests, because no
  `shard::` test applies a close today (two closes in one group and in two,
  a later instant, an open gauge, a skip after an append). A client can
  observe it only indirectly: `updatedAt` moves less often, and the version
  digits inside later correction ids may be lower; whether that needs an
  edge record is the owner's ruling.

Recommendation: (b), batched with the next change under `src/shard`. The
committer is the only place that sees both closes in order, so it is the
only place where the guard is exact; it makes the walk's documented
idempotence true and removes every cost above, and the bill cannot change
because the skip applies only where today's close changes nothing but the
version.

**Confirmed and fixed (edge change #87, the commit that records it): a close
the walk or the debt pass enqueued on a shard it cold-opened was lost when
the pass handed the shard back.** An independent investigation (three
analysts, three skeptics, one judge) confirmed it at 88015cc5.
`submit_billing_close` and `submit_billing_retained` only enqueue; the walk
(`src/billing/walk.rs` `walk_segment`) and the debt pass
(`src/billing/replaced.rs` `settle_segment`) then called `walk_settle`, whose
debt probe reads only the durable dirty index, so it retired an engine whose
committer still held the op, and a retiring committer drops a queued
`BillingClose` or `BillingRetained` without a reply (the drain arm of
`committer_loop`, `reject_op`, and `CommitTransaction::run` on a closed
engine). The row stayed open and every month the rollup closed carried the
dead incarnation's gauge, until a later visit landed the close: the debt
pass when its cursor came back, the walk only after a whole catalog pass,
and never while the shard's SST layout let the probe finish without
yielding. Not a double: every retry carries the persisted instant. It is
the CI flake of
`billing_walk_custody::a_shard_the_walk_opened_for_nothing_to_close_is_handed_back_before_the_next_segment`
(gauge 81 still open, accounted-through 55 ms before the expiry). A step that
enqueued an op now keeps the shard scheduler-held, and the next sweep's
phase 1 rotates it as an indebted resident once the op has applied. Three
DSTs in `billing_walk_custody.rs` (the walk's close, the debt pass's close,
the walk's retention flag) make the losing order certain with a committer
that gathers for 2 s (`pace_min_reqs: 1`) and were red 5 of 5 runs each.

**The lost close's exact fix landed (owner decision of 2026-10-01; edge
change #91, the commit that records it, ratified 2026-10-02).** #87 left a
window: phase 1 decides from the durable index, so an op still unapplied a
sweep interval later met the same drop, as did the drain's closes and
retention flags on a resident phase 1 retired. Now each
`CommitOp::BillingClose` and `CommitOp::BillingRetained` carries a reply
(`BillingReply`, `src/shard/billing_ops.rs`). Staged, it joins its group's
replies (`src/shard/transaction/billing.rs`): `Ok` once the group is
durable, the group's refusal otherwise. Dropped before it was staged (the
drain arm of `committer_loop`, `reject_op`, `CommitTransaction::run` on a
closed engine, a failed accounting read or stream load, a closed queue), it
answers a retryable refusal (`Moved`) as it drops, with a warning and one
count of `BILLING_OPS_REFUSED`. `submit_billing_close` and
`submit_billing_retained` await the answer: the walk and the debt pass stop
their page on a refusal and replay it next sweep, the drain leaves the row
dirty, and the hard delete logs and leaves it to the tombstone's debt (and
answers once its closes are durable). Pinned by
`shard::billing_read_tests::a_billing_op_is_refused_once_when_a_retiring_committer_drops_it_and_answered_once_applied`
and two `billing_walk_custody` DSTs (the walk's and the debt pass's
refusal), each red 5 of 5 on the unfixed tree. `CommitOp`'s exception
contract grew under its approved row; `src/shard.rs` gave the room by
extracting `src/shard/billing_ops.rs` first. What remains: the six receipts
the `src/shard.rs` and `src/shard/transaction/mod.rs` edits stale
(KANI-047, TLA-002, TLA-005, TLA-006, TLA-011, TLA-016) are to be
re-recorded; the counter has no debug surface, because `src/http.rs` is at
its line ceiling and `ops::collect_snapshot` is a frozen exception scope
(tests read it); and #91 was ratified on 2026-10-02.

Rollback note for the record: an older binary ignores the debt objects (they
live outside the descriptor), so a rollback leaves debts unsettled until
roll-forward.

---

## 3. Typed registry read error for an append's first read

**Done: 7499ec19** (edge change #58): a store failure on an append's first
registry read answers a retryable 503 (raw `internal`, product
`temporarily_unavailable`), and a corrupt descriptor stays 500. The product
handlers' own descriptor reads for metadata, scan, append and usage
followed in edge change #64 (`product::DescriptorReadAnswer`), `product_seal`
and `product_read` included after the owner approved the change to their
exception scopes (2026-09-29; their growth rows went away, the scopes now
below them). The collection listing and the fleet-internal receivers are
unchanged. The
original handoff follows.

**Owner decision.** Ratifying #54: "The first registry read still returning
500 for transient storage failure is a separate inconsistency. Fix it next
with typed error classification and its own regression rather than
broadening every internal error into a retryable response."

**Current behaviour.** `AppendService::prepare` (`src/application/append.rs`)
maps any `registry.get` error to `FailureClass::Internal`/`AppendCode::Internal`:
raw 500 `internal`, product core 500 `append_failed` `retryable:false`, and
the product handler's own descriptor read 500 `retryable:true` (which the
SDK does not retry: `sdk/src/index.ts` retries only 429 and 503).

**Why it is not a one-liner.** The registry cannot yet tell a transient store
failure from descriptor corruption: `invalid_descriptor` (corruption) and the
test failpoint (`src/registry/cache.rs`, "injected registry get failure") both
produce `object_store::Error::Generic { store: "registry", .. }`. Corruption
must stay a fail-closed 500.

**Design.** Give registry reads a typed error, for example
`enum RegistryReadError { Unavailable(object_store::Error), Corrupt(String) }`,
produced where the registry decodes (`decode_desc`, `validate_descriptor`,
`invalid_descriptor`) versus where the store errors. Migrate `get`'s callers
in the append path first (other callers can map it back to today's
behaviour). Then map `Unavailable` to class `Unavailable` (raw 503; product
503 `temporarily_unavailable` `retryable:true`); keep `Corrupt` as 500.
Decide the raw code with the owner: 503 `internal` (no new wire code) or a
new code (the F3 plan, `plans/plans19/registry-read-retry.md` §9 D2, lists
both). Also cover the product handler's own reads (for example
`product_seal`'s descriptor read answers 500 `retryable:true`).

**Tests.** `src/dst/tests/append_application.rs` already has the F3 pattern
(`r02_a_reprepare_the_registry_cannot_read_is_retryable_not_internal`, plan
control (d): the fault armed before the first `prepare`). Red: the first
read under `fail_next_get` answers `(Internal, Internal, None)`. Green:
`(Unavailable, <code>, Some(1))` or as decided. Control: a planted corrupt
descriptor still answers 500. This is an edge change: add a record (#58)
and update WIRE-MATRIX §1.2 and the product sections.

---

## 4. Item 40: heartbeat, controller progress, serving eligibility, drain

**Owner decision (second review), which overrides the plan's D4:**
"Approve a separately supervised Critical heartbeat on the proposed two-second
cadence. Introduce controller-progress and serving-eligibility information
alongside it. A fresh independent heartbeat means the process can still send
heartbeats. It does not mean the fleet tick is progressing or that the
instance should receive new ownership. The acceptance contract should
distinguish process liveness, controller progress, serving eligibility, and
draining state. During planned drain, stop new assignments while retaining
the liveness and fencing needed to finish or hand off existing ownership. Do
not drop the heartbeat first and rely on peers treating the instance as
dead. A drain timeout must not be reported as successful handoff. Use scoped
withdrawal for isolated shard failures when safe; use instance-wide
withdrawal for process-critical or global-authority failure. Ownership
fencing, not heartbeat freshness, must remain what prevents concurrent
writers. Require brownout, stuck-tick-with-live-heartbeat, critical-loop
failure, and multi-instance drain tests. Derive progress deadlines from
bounded store-operation and retry budgets rather than choosing an arbitrary
aggressive timeout."

**Plans.**
- `plans/plans15/heartbeat-cadence.md`: the separate heartbeat publisher on its
  own 2 s cadence (the owner approved this shape).
- `plans/plans18/heartbeat-draining.md`: `draining` = the runtime's readiness
  verdict (task supervisor plus shard directory, §2a); ring eligibility
  honours a peer's published drain and heartbeat age for every candidate,
  this instance included (§2b); live set and load (§2c); return-home judges
  a home only by its published heartbeat (§2d, D1). Its D4 withdrew plans15;
  the owner has since chosen the opposite, so reconcile: keep plans18's
  eligibility and draining rules, run the heartbeat as its own Critical
  supervised task (plans15), and add an explicit controller-progress field
  (the fleet tick's last completed pass) that eligibility also checks, so a
  live heartbeat with a stuck tick is not eligible.
- Its D5 (no graceful-shutdown drain) is superseded by the owner's drain
  contract above: planned drain needs an ordered phase before cancellation
  that publishes "draining" while keeping the heartbeat and fencing alive.
  Mind the Compute detail in D5: a replacement process reuses the ordinal
  name, so readers must be boot-id aware.

**Constraints.** `src/fleet.rs` is 999 lines (it was 1,142 at the review; c5791119 and its predecessors shrank it below the 1,000-line rule, so it may grow to 1,000 again)
and `start` carries six fingerprinted contracts; plans18 §4 lays out a
non-growing edit order. Items 38/39 landed (bounded process exit and the
wrapper), which D3 relied on.

**Tests the owner requires:** brownout (slow store), stuck tick with a live
heartbeat (must lose eligibility), critical-loop failure (instance-wide
withdrawal via item 38), multi-instance drain (no concurrent writers; the
drain timeout is reported as a timeout).

**Progress (2026-09-28).** Step 1 landed: liveness and controller progress.
- The heartbeat is its own Critical task, `fleet-heartbeat`
  (`src/fleet/heartbeat.rs`), on a 2 s interval; the tick no longer
  publishes. Each beat carries `boot_id` and `progress_age_ms`: how long
  ago the tick last published its ownership view, measured on the
  publisher's monotonic clock (a restore or a time step cannot move it).
- The ring (`fleet::planning::active_members`) keeps a candidate only while
  its heartbeat is < 30 s old (this instance is exempt: it is running) and
  its progress age is below `PROGRESS_DEADLINE_MS` = 3 x 45 s pass deadline
  + 2 x 2 s period = 139 s. A pass publishes after its reads and may spend
  the rest of its deadline on moves, so two healthy publications can lie
  two deadlines and a period apart (92 s); one pass abandoned at its
  deadline adds a period and a deadline. The pilot's ring mirror applies
  the same rule.
- Tests: `a_stuck_tick_keeps_its_heartbeat_but_not_its_progress`,
  `a_held_heartbeat_does_not_stop_the_tick`,
  `a_store_brownout_slows_the_tick_without_churning_the_ring` (two
  instances, 600 ms per store operation), planner boundary tests. r09's
  heartbeat case now proves the heartbeat task cancels cooperatively
  (re-pinned).

Step 2 landed: serving eligibility and instance-wide withdrawal.
- Each beat carries `withdrawn`: the runtime's readiness verdict (a task
  supervisor that is stopping or lost a Critical loop, or a shard directory
  that reports a cell failure, never opened a shard, or could not close
  one). Every ring, the instance's own included, drops a withdrawn
  instance; the pilot mirror too.
- A Critical exit under the process root cancels every task at once (the
  review's H1), so the heartbeat's last beat, bounded by 3 s inside the
  ordered stop's 10 s join grace, always withdraws the stopping runtime.
  r09's shutdown budget is 4 s, not 300 ms, to cover that bound (re-pinned).
- Tests: `a_critical_loop_failure_withdraws_the_instance_from_every_ring`
  (two instances; both rings drop it within a pass),
  `a_stopping_runtime_publishes_its_withdrawal`, planner and mirror tests.

**Remaining steps, with the Fable design review's findings (2026-09-28).**
- A failed close still withdraws the whole instance, as readiness does
  today; step 3 narrows it to the prefix (`ShardDirectory::unready_reason`
  must be split into the instance-wide verdict and a withdrawn-prefix
  list, M1). A stuck tick also leaves this instance serving from a stale
  view; an expired view should withdraw it (a request-time change, so an
  edge decision).
- Step 3, scoped withdrawal. Determination (owner-delegated): a failed
  close stays instance-wide. Its prefix can never reopen in this process
  and only a restart heals it; step 2 already takes the instance out of
  every ring within a pass, and the watchdog restarts it. Scoped withdrawal
  fits a prefix that repeatedly fails to OPEN on one instance (the open
  gate's strikes); that is a separate change, and it would move `/readyz`
  semantics, an edge decision. Placement when it comes: not inside
  `OwnershipService::effective_owner` (its own fingerprinted contract) but
  as an `OwnershipView` method or an override; return-home must not hand
  the prefix back; if every member withdraws a prefix, ignore withdrawals
  for it (M1).
- Edge record #63 (the drain's process-surface change) was RATIFIED by the
  owner on 2026-09-28, with the clearer readiness text: `/health` answers
  503 `runtime draining` during a drain (M8), through a new
  `TaskMonitor::readiness_reason` rather than a grown `unready_reason`, so
  no exception row was needed.
- Step 4 landed: planned drain. A requested stop runs the drain the fleet
  registered (`TaskSupervisor::set_stop_preface`, `tasks::drain`) before
  any loop is cancelled. `bootstrap::run` is untouched: its approved growth
  rows record exact values, so extracting the signal task (M5) would have
  made them stale; `ShutdownRequest::request` begins the drain instead, and
  the signal loop's own `Done` during a drain is its consequence while a
  failing Critical exit still stops at once. The process root's bound is
  armed at drain start with the drain's bound added (H3). The drain's
  budget is derived from what it waits for, each at its own bound: its
  draining beat (a PUT in flight, then its own: 2 x 10 s), a peer's view
  that read it (a pass in flight, a period, the next pass: 45 + 2 + 45 s),
  that view's echo (a beat in flight, a period, its own PUT: 10 + 2 + 10 s)
  and shard closes (10 s): 144 s; 1 s to record the outcome; 30 s stop:
  175 s in all; the wrapper's forward grace is 180 s. Completion: this
  runtime holds nothing (no shard, no open still running, reaping ones
  included, no unsettled close, all from the open gate's own observation,
  M3) and every peer whose views keep being published (live and
  progressing, whatever its own standing) has published one that read one
  of its draining beats and left it out (`viewed`: recorded by the tick's
  own heartbeat-set read, promoted when it publishes the view, and
  filtered at each beat by the view's ring, so the ordinal fallback cannot
  count; boot id and beat sequence, no clocks, H4; it holds live draining
  peers only, so it stays small). The drain begins only when the ring would
  keep another member within the desired count and no waited peer is of
  an earlier version (no `seq`); otherwise `NoPeer` at once, never
  announced. Outcomes: `HandedOff`, `NoPeer` (also when every peer went
  away during the drain), `Failed` (a failed close, final), `TimedOut {
  pending }` (also when the fleet cannot be read within a document deadline
  before anything is announced). The outcome is logged from a pure,
  tested report and recorded in the runtime's standing. While a drain runs,
  readiness answers `runtime draining` unless another critical loop failed
  (then that failure) or the stop has begun. A first design that trusted
  each peer's echoed ring alone reported `HandedOff` from a ring a peer
  published before it had seen the drainer; two Fable reviews (2026-09-28)
  found the remaining gaps, all fixed or documented. Tests:
  `dst_tests::fleet_drain` (two instances sharing data and fleet stores:
  the peer serves the acknowledged record while the drain runs and a write
  through the drained instance is refused; a live peer whose tick is parked
  keeps the drain from completing and is named; a synthetic peer that
  never reads; an earlier-version peer; a fleet of one; a sole member
  within the count; the wiring through a signal-shaped stop, which records
  `HandedOff`) and `tasks::drain`.
- Still open, for the owner: name arbitration when a replacement process
  reuses an ordinal name (H2: CAS on the heartbeat PUT, a draining process
  yields as `Superseded`); whether Compute's own stop grace allows
  the 175 s bound (D10); a second termination signal during a drain is not
  observed (the signal loop in `bootstrap::run` ends after the first);
  COMPUTE-SPEC §5.2's one-shard-at-a-time handoff
  (the drain yields every shard at its first excluded pass).

---

## 5. F1: two different things carry this name

**Owner decisions (2026-10-01).** "I approve all of these": edge records #88 and #89 are
ratified; the negative model control for a relayed fence whose loss answers
false (the F1-a plan's commit 4) is required; the platform contract names
`seal-fence` and the `segment-close` it omitted (the plan's commit 5).

The reviewer had not seen the F1 plan, and the owner's decision describes a
different defect from the plan. Treat them as two items and confirm with the
owner.

**F1-a, the owner-approved contract: route the seal fence to its owner.**
`application::lifecycle::fence_segment_for_key` (`src/application/lifecycle.rs`)
resolves the segment's engine locally
(`shards.resolve(&route, Adoption::Internal)`) and maps any failure to
`SealError::Resumable("segment engine unavailable")`. When another instance
owns the segment, the fence can never be placed there. The owner's decision:
"Implement a typed, authenticated fleet-internal seal-fence operation. Carry
and verify the project, stream incarnation, segment identity/route, and seal
generation. The receiving instance must validate current ownership;
redirects/retries must be bounded. Do not open another local writer or
weaken identity checks. The reply is an ordering and durability barrier: a
false result must establish that older fenced final operations cannot
subsequently close the segment. A true result means the earlier close
committed. Test wrong ingress, owner movement, competing old-final/takeover
operations, and crashes around fence durability." Model the route on the
existing fleet-internal segment-close relay (`POST
/v1/internal/segment-close/{*name}`, WIRE-MATRIX §3) and its workload-claim
checks; `src/http.rs` is at its ceiling (plans19 split-producer-lineage §9 D3
suggests extracting the internal route table into
`src/http/internal_routes.rs`).

Status (2026-09-30, on the owner's instruction "Do them all in that order!
use your own judgement", which took the plan's defaults): three commits.
(1) The operation vocabulary, the raw method-to-operation map and the
`/v1/internal` table moved to `src/http/internal_routes.rs` (no wire change;
`src/http.rs` 3,097 -> 3,031 lines). (2) The receiver, `POST
/v1/internal/seal-fence/{*name}?fence_to=` under the new operation
`seal-fence` (edge #88; `dst_tests::seal_fence_receiver`). (3) The sender:
`fence_segment_for_key` relays to the owner when another instance owns the
segment (`src/application/lifecycle/fence_relay.rs`), and every answer but
the owner's parsed closed-report is Resumable (edge #89;
`dst_tests::seal_fence_relay`, the owner's four classes). The seal model
gained the relay arm and a relayed timeout, so TLA-002 and TLA-003 must be
re-recorded. Left for the owner: ratifying #88 and #89; the plan's commit 4
(a negative control for the relay arm, TLA-002) and commit 5 (the platform
contract must name `seal-fence`, and the `segment-close` it already omits,
before a JWT-only fleet can relay); a mutation owner for `fence_relay.rs`
(`src/application/lifecycle` is no critical prefix, so adding one changes
what the gate selects).

Follow-ups (2026-10-01, on the owner's decision above): (4) the negative
control `TLA-002/nc-relay-loss-answers-false`
(`MC_SealTakeover_NcRelayLossAnswersFalse.tla`, the two-process layout)
answers a relay lost before it lands "not closed" with nothing queued at
the owner, and violates `ClosureAuthorized`. (5) The platform contract
(`contracts/streams-platform/v1/workload-token-claims.schema.json`,
CONTROL-PLANE-INTEGRATION §8.1) names `segment-close` and `seal-fence`,
the emulator's default workload token carries both, and the platform e2e
checks each on its route (edge #90, ratified 2026-10-02). Still the
owner's: a mutation owner for `fence_relay.rs`. Not changed:
MULTITENANCY.md §14.1's r4 status block lists the eight operations of
r4; that document is a frozen contract, changed only by a
contract-revision commit.

**F1-b, the plan: producer and Stream-Seq lanes across a split.**
`plans/plans19/split-producer-lineage.md`. After a split, a key's producer
lane and Stream-Seq lane are read only from the serving engine's DB, so a
child on another engine accepts a producer retry the parent already
committed as new (a duplicate) and answers `producer_seq_gap` to the next
sequence. The plan restores ROUTING-V3 §7 with a lazy carry at submission
(commits 1-2, same instance) and a fleet-internal lane read (commit 3, `GET
/v1/internal/segment-lanes/{*name}`). It is an edge change (the plan's D1;
medium) and needs the owner's approval of D1, D2 (transport), D3 (http.rs
ceiling), D5 and D8. The split-boundary harness it builds on is not on
slate: it is on branch `worktree-wf_e38ad9fe-ae6-3` (commits 8a2791b0,
ca80f9d4; 706430f7 as amended); the F1 reds are ignored tests in its
`src/dst/tests/split_boundary_outcomes.rs`. The investigation record is
`evidence/split-investigation.json`.

---

## 6. F2: composition test for a retiring engine's written group

**Owner decisions (2026-10-01).** "I approve all of these": of the four observations the
composition test recorded, three are the contract (the product `:seal`'s
retryable `temporarily_unavailable` for the unknown outcome; reads reporting
the stream sealed once the durable final closed it; a retry without producer
headers storing a second copy, since the producer headers are the
idempotency contract), and the seal-with-final 200 gains the
`Cache-Control: no-store` WIRE-MATRIX §2.5 lists.

**Owner decision.** "A retiring engine must stop publishing live state, but
retirement does not prove its accepted storage write disappeared ... Ratify
that model. Settle callers within a bounded period. When durable success
cannot be established, return the retryable shard-moving/unknown outcome,
retain owed-final obligations, and let the successor recover canonical state.
Do not publish success without the normal durability barrier, and do not
describe an ambiguous write as definitively rejected. Retries must preserve
producer/idempotency identity. The next useful test is the public append/seal
plus successor-ownership composition."

**Done: 445955e9** (`dst::dst_tests::retiring_written_group`, three DSTs over
the raw append, the raw close and the product `:seal`): the client gets the
retryable unknown answer, the successor runtime holds the record exactly
once, a producer-keyed retry is a duplicate, and an owed final stays owed
until its exact retry completes it. Observations left for the owner: the
product `:seal` renders the unknown outcome as `temporarily_unavailable`
(the same answer as "never written"); the successor's reads report the
stream closed before the retry marks the seal; the seal-with-final 200
lacks the `Cache-Control: no-store` WIRE-MATRIX §2.5 lists; a retry without
producer headers stores a second copy (plan D2/D7). The original task:

**What to do.** Write that composition test: over HTTP (or the application
layer), an append and a `:seal` with a final record whose group the old
engine wrote but had not made durable when it retired; the successor engine
opens the same segment; assert the client saw the retryable
`shard_moving`/unknown answer, the successor's canonical state holds the
record exactly once, a producer-keyed retry is answered as a duplicate (not
a second copy), and an owed final is still owed and completes. The existing
R17-B tests stay (they reopen storage and check the tail, queue
configuration, closed state, billing counters and dirty marker).

**Plan for reference, not approved.** `plans/plans19/retiring-engine-written-group.md`
proposes Option A (answer stranded written groups from the retiring close's
final `durable_seq`: success where the close made them durable, else the
same 503). That changes answers and refines R17-B, so it needs an explicit
owner decision; the owner's text above ratifies the unknown-outcome model
and asks for the test first. Also listed there (§9 D6): a fenced write
(`Closed(Fenced)` from `db.write`) currently surfaces as 500; the plan
proposes its own item with a typed mapping to `Moved`.

---

## 7. Bug #7: rollup re-keying by physical segment, as an explicit migration

**Owner decision.** "Approve keying rollup state by physical segment, with
payer as an attribute. Approve developing the tooling now. Gate activation on
rehearsal against a consistent copy of a real rollup database. Do not make
ordinary startup silently rewrite the database format. The migration needs a
format/version fence, a dry-run inventory, a verified backup, resumable
execution, and a second run that is a no-op. Conflicting identities or
inconsistent latest rows must fail clearly rather than being resolved by
arbitrary ordering. Correct already-finalized phantom usage through explicit,
idempotent UsageCorrection records. Preserve legitimate historical payer
attribution; do not silently rewrite finalized artifacts or move historical
charges to the new payer. This is a roll-forward migration; restoration of a
consistent pre-migration state is a separate recovery procedure. This
rekeying does not fix idle-expiry recreation; keep the two issues separate."

**Plan.** `plans/plans20/rollup-rekey-migration.md`: a v3 namespace
(`telemetry/usage-rollup/v3/p0`) beside the untouched v2, a marker-fenced
resumable copy, and `pendingArtifacts` split into publishable,
blocked-corrupt and total counts (commit C1, which the owner already asked
for in the first review and can land first). Reconcile it with the decision:
the plan's C3 runs the copy inside `open_with_cache` when
`ROLLUP_SEGMENT_LAYOUT=physical`, which is a copy at startup; the owner wants
an explicit operation. Prefer an explicit migration command (an operator
subcommand or route) with `--dry-run` (inventory: rows per class, conflicts,
latest-row inconsistencies), a verified backup step, resumable phases, and a
proven no-op second run; activation of the physical layout stays a separate
explicit switch after the rehearsal. Its D5 is now decided: issue
`UsageCorrection` records for finalized phantom rows.

**Acceptance gate (the owner's).** A rehearsal on a consistent copy of a real
rollup database: accounting conservation, replay conservation, interruption
safety, invoice and recovery preservation. That needs the owner (which cell,
which bucket, who runs it; plan D8).

---

## 8. Stale-page repair after a refused chain

**Superseded by the merge (d16559b3):** a reader admits an overlapping page
whose offsets agree with those already admitted and keeps the part past them;
only a disagreeing overlap is still corruption (envelope fallback). Repair is
needed only if a schedule can produce a disagreeing overlap; that is the
question left. The text below is kept as the original handoff.

**Owner decision.** "Schedule stale-page repair, but do not keep the original
hold open indefinitely."

**Design (from the review of the absorber fix).** Settlement proves that every
chunk at or above the durable boundary D is dead. So when `plan_reads`
(`src/history/gather.rs`) rolls a settled stream's mark back from M to D,
carry `[D, M)` on that stream's `ReadPlan`; the heal gather's history
`WriteBatch` then deletes that stream's postings pages whose `page_first` lies
in `[D, M)` (scan `postings_range` over the buckets `[D, M)` touches, across
the stream's routing-key hashes) before writing its own pages, and drops the
postings-cache runs above D for that incarnation. Two variants the rollback
path does not cover:
- a bucket-sharing stream's dropped (Detached) gather;
- an engine retirement that drops two chained advances: the new owner has no
  lane marks, so it cannot know `[D, M)`. Either delete, for each key the
  first gather after open writes, the pages in `postings_range(from, from +
  chunk)` it does not rewrite, or persist chunk boundaries.

**Tests.** Item 1's composed test flips: after the heal, `pages_tile` holds
and `POSTINGS_CORRUPT` does not advance, with the ledger still exact.
**Constraints:** `src/shard.rs` 3,139 and `src/history.rs` 1,655 at their
ceilings; `gather.rs` 718. Mutation owners: `shard`, `commit_plan`,
`transaction_maintenance`, and whichever owns `gather.rs`.

---

## 9. Release-wide mutation campaign (work package 4)

**Owner decision.** "The reported 81-mutant run over the latest pushed range is
not automatically the whole-hardening-range campaign. That work package
explicitly includes billing, rollup, product, and usage owners that the
per-push plan may not select. Verify the base/head range and selected owners
before marking it complete."

**What to do.**
1. Fix the range: from the program's start (the commit before the first
   hardening item on 2026-09-21; the README and `report/ledger.json` name it)
   to the release candidate.
2. **Done: 88015cc5** (31 owners, each filter proven to select 11-111 tests;
   coverage gaps listed in its message). The original step: register mutation owners for the changed but unregistered sources in
   `scripts/quality/mutation_owners.py`: at least `src/product.rs` and its
   modules (`usage.rs`, `seal_request.rs`, `operation.rs`, `append_body.rs`),
   `src/billing.rs` and `src/billing/replaced.rs`, `src/rollup*`,
   `src/registry/replaced.rs`, `src/application/append*` (the F3 plan's D5
   declined this for one commit; the campaign should include it). Each owner
   needs a test filter that actually runs the tests pinning it (the `http`
   owner missed a mutant until `security_usage::` was added to its filter,
   b13452dd).
3. Run with `QUALITY_EVENT_NAME`/`QUALITY_BEFORE_SHA` set to that range on one
   pinned artifact, and preserve the selected source paths, test identities,
   mutation outcomes, configuration and artifact identity in `evidence/`.
   Every MISSED mutant gets a test or a written disposition.

---

## 10. Smaller items

- **chrono and humantime leave the graph only with `object_store` (low priority; GATE-DECISION-deny-chrono-humantime-2026-11-17).** `deny.toml` ignores RUSTSEC-2026-0543 (chrono 0.4.45) and RUSTSEC-2026-0542 (humantime 2.4.0), both `unmaintained` with no vulnerability, until 2027-02-28. Watch `object_store` (apache/arrow-rs-object-store) for a release that drops both: that release is what makes the rows removable. Then migrate Streams' own chrono uses (RFC 3339 parsing in `src/http.rs` and `src/product.rs`; `src/billing.rs` already does its own civil-date arithmetic) and ask SlateDB upstream to follow; no fork issue before then, since a fork patch cannot remove the crate while `object_store` requires it. Add no new chrono call sites meanwhile. On 2027-02-28 either remove the rows or bring a fresh decision.
- **A fleet instance may be configured with an empty name (found 2026-11-16 with F3, edge change #263).** Config validation does not refuse an empty instance name when a fleet is configured; once its first view arrives such an instance treats every shard as its own. It predates F3. Fix: refuse an empty instance name in fleet mode at startup, red first.
- **`src/auth/freshness.rs` has no mutation owner (found 2026-11-17 with F3's readiness fixup).** `AuthService::unpublished_feeds()` (its `fetched_at_unix == 0` check) is covered only through `http_readiness`'s route tests. Register an owner for the file with its size measured, so CI mutates it directly.
- **The DSTs that assert a product duration through a flush move to the production profile (built for the first; GATE-DECISION-s22-3b-step4-2026-11-21 Addendum 8).** `rig_log` is the fast profile and stays as it is; `RigShard::production()` (`src/dst/tests/fixture_http.rs`) opens a rig engine's log as production opens it, with production's engine configuration and sealer. `fleet_handoff::a_returned_child_moves_without_fencing_its_writer` runs on it. Next, each its own commit, its control still red by its text, 20 runs under `locked.sh` with the `NotStarted` count or the line's distribution in the message: the handoff's 0.6 s, 0.9 s and 1.5 s lines, the count-balance handoff bound (`fleet_handoff::a_count_balance_move_does_not_fence_its_writer`), and `merge_pause`. A line sized to the rig is re-stated from the measured figure; a #266 line that moves comes back for ratification. The four DSTs written to the default L0 cap of 8 stay on the fast profile.
- **A split's re-settle DST can meet its line before Preparing reads the log (PR #189's first run, 2026-11-25; cause named and fixed 2026-11-28, GATE-DECISION-s22-join-2026-11-20 Addendum 75).** `dst_tests::split_compacting::a_flush_that_brings_the_parent_to_its_line_after_preparings_read_is_settled_again_before_the_park` panicked `the split ended while the test still waited: Err("rolled back: the log did not settle within 12s: 6 L0 tables, its line 6")`, with no `RESETTLE_AT` step printed (setup: l0 5, line 12, low 6, high 9; a compaction held). Read: the settle flushes the memtable first, and settled means strictly below the watermark's low mark (6, which the message prints as its line), so one more table (5 to 6) is at the line with the compaction held, and Preparing refuses at 12 s; the comparison is the documented one. The one more table was the parent's own background seal (its UNSEALED row gone, a DIRECTORY entry and a REFCOUNT row added, measured in 11 of 40 rounds of `topology_split_warm`'s baseline under opt level 0), landing while the test held the compaction that would clear it. `compacting()` now turns the parent's auto seal off, as it did GC, and the module seals only by explicit calls.
- **The DST rig's shard logs run SlateDB's line 8 under a watermark line of 32 (recorded, not fixed; GATE-DECISION-f5-checkpoint-compaction-2026-11-17, addendum "harness line").** `rig_log` (`src/dst/tests/fixture_http.rs`) builds every rig log with SlateDB's default `l0_max_ssts` 8, while an engine's L0 watermark reads the process line `backpressure::L0_LINE` (32) unless a test sets its own: in the harness the watermark's `low` (16), which is also a split's settle line since F5 part 1b, sits above the 8 at which the log stalls. So a harness split can still park at L0 8, and part 1b's settle does not protect the other split DSTs, as before it. If any of them shows a checkpoint stall on Linux, the fix is the harness, not the line: `rig_log` reads `backpressure::l0_line()` (no frozen scope; `rig_opener` stays as it is), as production's logs run the process line. That moves every DST's log from 8 to 32 and breaks the tests that count on 8 (`dst/tests/l0_watermark.rs`, `runtime_retirement.rs:453`, part 1b's fills in `split_pause`). Its own item, with its own count of what breaks; never `backpressure::set_l0_line` in a test (one process runs the suite). Known open case of the mismatch (not traced, not product: production hands one value to SlateDB and the watermark): a log filled to its stall line 8 with its compactor held, under the watermark's 32, once never published on Linux (the settle refused) and once parked; which call waited is not known.
- **A split's interval reads cost a round trip per queue on cold tables (closed by layout 12, Wave Q3, 2026-12-28: a queue's trim releases a prefix, held in its `'H'` row, so there are no `'k'` rows to read and the pause's one sentinel scan holds it all; was: own item, after #149; recorded, not ruled; GATE-DECISION-f5-checkpoint-compaction-2026-11-17, addendum "1b green and the cold-table counts", question 2).** A split's pause reads each queue's trimmed intervals with a short scan (`gc::trim::intervals_at`, `'k'` rows at `hash ‖ 'k'`), sixteen at once, with the sentinel's scan options. On a table no read has warmed, each scan fetches only its own blocks: one GET per block of the compactor's output, about 5.3 KB each, and read-ahead does not reach across scans. Measured in `split_compacting` (400 queues): 115 table GETs over one ~600 KB sorted-run table with the scans sixteen at once (Linux and macOS), 115 with them one at a time (Linux, a separate run), and 115/116 over a submitted ~490 KB merge with Preparing's warm check stubbed. Inferred: about 25 waves of 20 ms, ~500 ms, on a 20 ms store at 400 queues, growing with the queues (no run varied the count). F5 part 1b pays it in Preparing, unpaused (the warm check reads the log again when a compaction landed since its read), so the pause reads warm (0 table GETs in every green window); the pause is cold again only if a compaction lands between the warm check and the park, or the block cache evicts the blocks, and Preparing itself grows by that read for a queue-heavy parent. Candidates, none ruled: one prefetch of a table's block range before the short scans (Streams, if the Db exposes it; else a fork item with an upstream issue per `FORK.md`), or interval rows kept adjacent (a layout change, the owner's). Measure in Streams before any pin move. A 10,000 leg with `--queues` would meet it.
- **Fix 2's tail scans reach about 4 MiB of member rows per open (recorded, not built; GATE-DECISION-fix2-budget-seal-ready-2026-11-18 §2).** Above 64 members the open scans the members' tails in four runs (`open_index::member_tails`), each stopping after 1 MiB of keys and values (`RUN_BYTES`); a stream's pending row sorts just before its tail, so the runs cover members holding about 4 MiB of rows in all and the members beyond are read by point gets, as before fix 2. By design (a sparse membership in a large log must not turn the open into a full read), but the open line cannot show it happened: the 10,000-stream test holds 65 unsealed bytes per stream (0.65 MiB). Candidate: one more open-line field, `tail_gets` (members read by gets after a scan stopped), logs only, added by the next commit that edits `open_index.rs` for another reason. Unverified: the unsealed bytes a production shard holds when it splits.
- **A child's sealer is ready within 71 ms of the publish at 10,000 members (closed; GATE-DECISION-fix2-budget-seal-ready-2026-11-18 §3, GATE-DECISION-shapec-sequencing-2026-11-18 §3).** Release, each child on its own clock from the publish: +0.0004 ms and +71 ms (+0.02 / +68 in a second run), under 1,000 ms and 71 ms apart, so the two sealers do not serialise; the dev-profile 915 / 1,812 ms were the measurement. The sealer's fixed reads are 35 ms, so its four default-option scans are not a term at this shape. `seal_ready` gates sealed reads the ring does not hold, the usage drain, the billing-debt probe, a requested seal, the fold and the collector, never an append.
- **The sealer's member loads cost a round trip per block when the blocks fix 2 cached are gone (recorded, not built; GATE-DECISION-shapec-sequencing-2026-11-18 §3).** `seal_open` loads each `'W'` member one after another (`seal/open.rs`), up to three point reads each from one snapshot (`handle_load::open_load`). After fix 2 warmed the blocks a child's 5,000 loads cost 263 / 358 ms; in the 10,000-stream test's parent, whose cache `reopened_cold` empties while a compaction rewrites the tables, 10,000 loads cost 19,123 ms (about 950 serial block fetches, inferred). The exposure is narrower than a cold reopen: a compaction between the index load and the member loads, members beyond the scans' reach (about 4 MiB of unsealed rows), or a block cache too small or under pressure. Sealed reads that miss the ring, seals, the fold, gc and the usage drain wait for the loads; appends and unsealed reads do not. Candidate 1 (small): the member loads 64 at once (`buffered`, the `TAIL_GETS` pattern), each handle held as it arrives; about 19 s to under 1 s on the emptied cache if the waves overlap as the tail gets did, not flat. Candidate 2 (flat): the sealer's open reads its members by fix 2's ranged read, or is handed the tails the index load already read. Either carries a permanent phase line for the sealer's open (`fixed_ms`, `members`, `loads_ms`); `seal/open.rs` stales TLA-016 and runs the `shard_seal_open` mutants, a red test with a request bound is owed first, and whether `hold_unsealed` may run out of member order is not read. One measurement decides between them first: the eviction kept, no compaction wait, members' unsealed bytes above 4 MiB. Come back if any open in the 10,000 leg or the ramp shows more than 1,000 members.
- **Shape C, a split's children opened ahead of its publish (parked; GATE-DECISION-shapec-sequencing-2026-11-18 §§1-2, §4; design: GATE-DECISION-f5-pause-log-reads-2026-11-17, addendum "part 2 shape").** Once `'T'` is durable each child's open starts through the gate's door and is held until the install names it a leaf, so the build and the index load overlap the births and the CAS; it shortens only the time after the release. Rig, release, without it: park to first re-routed ack 1,335 ms, longest ack gap per child 1.33 to 1.38 s. Fleet estimate: about 1,620 ms without, about 1,340 ms with (inferred). The 10,000 leg measured, without it, park to both children open 1,366 ms (pause 605, births and CAS 85, opens 761) and the first served second 1,239 ms after the park at the 1 s grain: rule row 1 (`docs/SCALE-VALIDATION-149.md` §6.2). Not required for the leg or #149 (the bar is `HOLD`, 2 s, and #149's bars). Work in progress on `wip/149/shapec` (54a29f494: registry, fence wait, directory door, split registration; not compiled, no red tests), not rebased while parked; the TLA-045 abstraction line, receipts and owner rows come only when it lands. Resumes at once, without a new ruling, if the leg fails on a split whose `pause_ms` is under 1,000 and whose lost time lies between the release and a child's open end; a child serving later than 2,000 ms after the park while the leg passes, or a failure elsewhere, goes back to Fable.
- **#149 follow-up: the log's open and the merge's pause (GATE-DECISION-s22-join-2026-11-20 Addenda 108, 114, 115, 118, 119, 121, 122; the owner, 2026-11-30: "patch 13 is enough", then, after diag-a114 measured the root merge's hold at 3.4 s, "No, revisit" and the target "Under 2 s": no request held by a merge for more than 2 s on the record legs, the root at 100k included, so cutting the hold is on #149's close path).** Measured on the A99 merge rig (production profile, 20 ms store, patch 13): a merge's hold is its pause plus `M`'s open; the open is about 545 ms of SlateDB's `Db::build`, flat in externals and tables, then the index load (about 10 ms a table). The build is 18 sequential rounds of its own requests (392 ms: the writer's manifest load, epoch fence, WAL fence, then the embedded compactor's manifest reload, epoch claim and three `compactions` writes), each manifest or compactions read and write followed by its `gc/*.boundary` check (12 of 26 rounds), then about 159 ms in which only spawned tasks issue requests (WAL replay fetches and the compactor's first pass interleave; not yet assigned: a scratch mark run on a fork worktree, `a108d`, prepared, assigns it). On diag-a114 the clone's residual with patch 13 was about 66 ms per external database (r2, unpatched: 195), against about 10 on the constant-latency rig. Inference, not measured: the rig delays every request exactly 20 ms, so the concurrent external loads finish together; on Tigris each request's latency varies, the clone waits for the slowest of N concurrent chains of about five sequential requests, whose expected maximum grows with N, and the clone's requests share the store client's general permits with live traffic. A rig with a latency range would measure it, if the hold question is reopened. Prepared, unbuilt, each with its tests, to be built and measured on its own: **C1**, the compactor's start skips its reset write when it changes nothing (`compactor_state_protocols.rs`, exact `PartialEq` over every field; its deferred fencing catch tested; A119); **C2**, a missing compactions file created at the compactor's own epoch, a create whose answer was lost adopted at the latest stored version, only for an epoch the call claimed itself (A121; not to ride with a record: it adds an adoption path to the fencing object); **C3**, the compactor starts from the writer's just-fenced manifest instead of reloading it (its epoch claim conditional on that version; a fence landing in between ends as after a reload, tested; A118); **the merge pause's per-source steps joined** (both sources' flush and checkpoint at once, driven to completion before the step looks at either result, the barriers and sentinel scans joined, 'T' kept ordered; refines TLA-048's single `Park` and `Checkpoint` actions; its two red tests written; A115). Not proposed: batching boundary checks (a change to `slatedb-txn-obj`'s protocol). Patches and tests: `~/.streams-k2/analysis/a114/p14-c1.patch`, `p14-c2.patch` (and `p14-c2-red-control.rs`), `p14-c3.patch`; the pause join `~/.streams-k2/analysis/a115/pause-join.patch` with `merge_join.rs`. **C2's finding in today's code:** a compactor's start on a fresh clone fails when the store loses a create's or an epoch write's answer: `StoredCompactions::create(…, 0)` propagates the retry's AlreadyExists, and `init_with_epoch`, refreshing after it, finds its own epoch stored and returns `Fenced` (`slatedb-txn-obj` `object_store.rs:379-392`, `lib.rs:407-411`); C2 is its fix if it earns its place, else this is fixed on its own. The next term after these is not named.
- **#149 follow-up: a split's pause recounts only the streams written since Preparing (P2; GATE-DECISION-s22-join-2026-11-20 Addenda 132-136).** The split's plan streams the parent's run index by stream hash and holds one stream's entries at a time (`topology::split::stream`). Preparing keeps only each run-index object's run boundaries, and the pause streams the whole run index again from them: one ranged read per segment per object, a new object whole (P1, edge #261 amendment B3, to be ratified). Measured on the split rig: +19 ms of pause at forty run-index objects on a 25 ms store, +46 ms on a 10 ms store (mostly the plan's walk of the runs, CPU, which grows on a slower processor; production members run on 1 vCPU), +22 ms at 300k sealed records on a 20 ms store; the re-read itself about 5.8 ms of pause per 100k sealed records (Addendum 133). It is an age cost of the pause: it grows with a leaf's run-index objects and their bytes. P2 removes it: Preparing keeps each child's counts beside the boundaries; the pause re-derives only the delta streams (entries in `'K'` rows or `'I'` objects new since Preparing's snapshot, or with changed `'H'`/`'k'`), subtracting each one's Preparing contribution (its runs read again by ranged GETs the kept boundaries locate) and adding its new one, so the pause's reads and walk follow the writes during Preparing, not history, and F1c's zero run-index reads in the pause return. Its argument goes to Fable before code; its equality case (a delta between two snapshots) joins the streamed plan's oracle test.
- **#149 follow-up: a merge's abort deletes its attempt's checkpoints, best effort (GATE-DECISION-s22-join-2026-11-20 Addenda 115, 116).** A merge that rolls back deletes its lists (`merge::undo`) and leaves its `topo-<op_id>` checkpoints to their one-hour lifetime or a claimant's `drop_checkpoints`. A checkpoint whose write answer was lost or timed out can land after the abort resumed the barriers. No path adopts a checkpoint as an attempt's own by finding it under its name (clones use the result their attempt made; the name lookups delete, count as evidence for a rollback, or show the operator view), so it is an orphan that pins tables, not a correctness item. The abort should delete its attempt's checkpoints, best effort.
- **#149 follow-up: count balance and return-home agree on a member's share (GATE-DECISION-s22-join-2026-11-20 Addenda 123, 124).** On diag-a114 the 70k step failed on a move-policy ping-pong: count balance moved `01` out and return-home brought it back 15 s later (streams-1 shed 16,811 requests). The property: over every small cell (2-5 members, 1-6 leaves, every placement, count ±1, a reserve), a count move is never returned and a return never moved straight back. Patch: `~/.streams-k2/analysis/s22/a94/a123-property.patch` (needs `ReturnRead::verdict` extracted from `Tick::returns`).
- **#149 follow-up: a return judged on the pre-rise ring (GATE-DECISION-s22-join-2026-11-20 Addendum 127).** A return falling due in the same ~2 s as a fleet rise can be judged on the pre-rise ring. It costs one extra giver-first planned move per rise per holder, with no fence. It is closed only by carrying the desired count's version into the overrides write, which is a document change not worth it at this cost. Seen on diag-a114 (`1010`, 10:36:59) at the 5 s posture.
- **#149 follow-up: boot refuses a return window shorter than the move cooldown (GATE-DECISION-s22-join-2026-11-20 Addendum 124).** As #275 refuses a lag line at or under the receive line: a configuration whose return window would let a shard come back before its move's cooldown ends is refused at boot. A low edge change when built.
- **#149 follow-up: fairness by leaf count (GATE-DECISION-s22-join-2026-11-20 Addendum 124; the owner decides it when it is opened).** The count-based share flips on a single leaf: on diag-a114 it left 37.5% of the keyspace on one of eight servers. A policy question for the 1M and 10M steps.
- **#149 follow-up: bound a leaf's external databases (designed after #149 closes; GATE-DECISION-s22-join-2026-11-20 Addenda 98, 99, 104).** A merge's clone copies no table. SlateDB's union clone names each source owning tables and each of their still-referenced ancestors as an external database, and loads and checkpoints every one in turn (e14e58d `clone.rs:345-383`). The count grows by one per source owning tables at every split and merge of written leaves. It falls only when compaction has rewritten every table a leaf inherited from an ancestor: the compactor empties that entry's `sst_ids` (`prune_external_sst_ids`), and the next clone drops it. Streams sets no `detach_options`, so the empty entry stays in the manifest until then. An ancestor projected differently into two halves is named twice. Measured on the a99 rig (2,500 streams, 20 ms store, appenders on each merge): the cycles named 2, 4, 6 and 8 externals, with clones of 404, 614, 832 and 1,067 ms (about 183 ms plus 110 ms per external), pauses of 639 to 1,371 ms, and held requests' median of 1.36 to 2.10 s. After 20 rounds of 4 KiB to every stream and compaction, the next merge named 4. A quiet leaf (no appends between generations) stayed at 2 over six generations. A plain reopen stays flat at 0.84 to 0.90 s from 2 to 8 externals: open resolves table paths and visits no external, so only merges pay. scout-036c124's root merge clone of 1,609 ms reads as about 20 externals (inferred; `clone_externals` on the merge's phase line checks it on the chain's first leg). The fix: a leaf past a stated number of externals rewrites what it inherited (a compaction of the inherited tables), so the count is bounded whatever the cell's age. It costs store writes per rewrite and is designed after #149 closes. The clone now visits its externals concurrently: fork patch 13 (upstream issue slatedb/slatedb#2304), in the pin `streams-20261130-*`, so a clone costs about the slowest external, not their sum.
- **#149 follow-up: the open-time lineage check grows with a leaf's ancestry and history (GATE-DECISION-s22-join-2026-11-20 Addenda 134, 137, 138).** Every open waits for `lineage_refusal` before it serves (`topology::fence::hold_until_served`): one snapshot, every `'R'`, `'I'` and `'E'` row read, then one HEAD per ancestor home, sixteen at once. Its cost has two terms: about one 20 ms round per sixteen ancestor homes, and the rows' read at about 1.4 ms per thousand `'R'` rows (one row per live segment object: 80,000 rows read in 7 rounds and about 161 ms on a 20 ms store, 8,000 in 2 rounds and 59 ms; diag-a114's root held about 74,000). Before Addendum 137 it was one seek and one HEAD per home in sequence: 2.9 s at 82 homes in the a129c rig. After it, the a129c rig's rerun (a129c2, a 20 ms store) checks the root in about 157 ms and 7 rounds, and the root's hold from engine placed to served is about 180 ms (2,942 ms before). The root's ancestor homes rose about 20 a generation, 21, 41, 62 and 82 over four cycles of splits and merges, each named by an `'R'` row; on the rig no `'R'` home ever left. That a release through the collector bounds them is the code's reading, not seen on the rig, where nothing was collected. A home named only by run-index pointers (`'I'`) can leave when a consolidation replaces them (inferred: a level-2 product's fell from 28 to 25 at cycle 4, the 11 that left all `'I'`-only). Split children pay the check too, in the split's hold: up to about 90 ms at this depth (mean 24 ms at cycle 1, 54-62 ms at cycle 4). A split's and a merge's lineage lists pay the per-generation term too (Addenda 141 and 143): Preparing PUTs one reference list per ancestor home a child holds, sixteen at once (`topology::lists`), about one 20 ms round per sixteen homes, and the pause PUTs only the lists its delta since Preparing adds, none when quiet. Before, diag-a114's root merge PUT its 21 lists one at a time twice, in Preparing and again in the pause, 703 ms of its 1,437 ms pause. Both terms are bounded only by the collector's and the cleaner's pace: a home leaves a leaf's rows only when its last object is released and the release logged (`gc::release`), and rows leave only when their objects are reclaimed. If the root needs margin, the first lever is a wider read-ahead for this scan alone, with its own options function and its own pin (never a change to the shared sentinel scan options).
- **Home allocation saturates instead of refusing (Done 2027-01-02; GATE-DECISION-s22-join-2026-11-20 Addendum 138).** `Topology::reserve_homes` (`src/topology/model.rs`) and `Topology::reserve_home` (`src/topology/recover/merge.rs`) now use checked `u32` addition and return `Err("shard home space exhausted")` when `next_home` would overflow (`>= u32::MAX - 1` for split, `== u32::MAX` for merge), and `topology::split::begin` / `topology::merge::begin` map that refusal to `Refused::RolledBack` before modifying `topology.json` or writing an intent. Found while the open-time detector's range was checked (Addendum 137): its seek-per-home form bounded each tag at its prefix ‖ `0xFF` and never saw a home at or above `0xFF00_0000`. A grep at db9315cca for other ranges built as `tag ‖ 0xFF` found none in production code once the detector reads each tag by `scan_prefix`: the collector, release logging, the fold and the sentinel reads use `scan_prefix`; the trim hints end at `TAG + 1`, the queue gauges at `CONTAINER_END`, a split's entity range at `SENTINEL`; trim's `from..to` scans are per-stream ranges; the never-leaf sweep lists objects.
- **SlateDB patch 14 C3 is ready and waits on its upstream issue, then a pin move after #149 (GATE-DECISION-s22-join-2026-11-20 Addenda 118, 121, 144, 145).** C3: inside a writer's `Db::build`, the embedded compactor starts from the manifest the build's writer fence has just written instead of reloading it; the compactor's epoch claim is conditional on that version, so a fence landing in between sends it to today's reload. Fork commit e397feb6c on the pin 0c76379 (A120), and 9594607df on the fork's `streams` branch (pushed); slatedb lib 2,429 / 2,440, txn-obj 39 and clippy green on each, in their own target dirs. In Streams' rig it takes the compactor's start inside the build from 11 sequential requests to 9 (about 245 to 200 ms at 20 ms a request) on every open: a merge product's, a cold reopen, a split child's. The pin carries a fork commit only with an upstream issue named in FORK.md (`scripts/quality/config.py`), and posting it is the owner's: the draft is `~/.streams-k2/analysis/a140/c3-issue-body.md`. With the issue number: the fork's FORK.md commits on the pin and on `main`, a `streams-YYYYMMDD-<sha>` tag, and a pin commit like 281d77f3d (Cargo.toml, Cargo.lock, quality-tools.toml `carries`), measured once against 281d77f3d before it lands.
- **SlateDB patch 14 C1 and C2 are one change, to be designed together (Addenda 118, 119, 121, 145).** C1 skips the compactor's reset write of the compactions file when it would change nothing; C2 creates a missing compactions file at the compactor's epoch and adopts it on "already exists" when the stored epoch is its own. Each took the product's first open from 11 to 9 requests in the compactor's start, and neither moved a cold reopen. On the A120 pin they do not stand apart: C2's own test is red without C1 (`test_missing_compactions_are_created_at_the_compactors_epoch`: one version expected, two written, the reset loop writing a second after the adopt), and with C2 C1's test sees one version where it asserts two. Built together, they need one test stating what is true of the pair, and C2's conditions (adopt only where this call claimed its epoch; adopt the latest stored version) kept. **C2's finding stands on its own:** on the pinned fork a create of the compactions file whose answer is lost fails the open of a fresh log (the retry is told the version exists and reads its own epoch as a newer one): in Streams, a merge product's or a split child's first open fails once and is retried, nothing lost. If the pair is not built, that fix is wanted alone.
- **The open-time lineage check under load (Addendum 146).** At the root's 80,000 `'R'` rows its tag reads take 2 to 7 rounds alone and 26 at the quality profile beside three mutation baselines, from the same 85 to 108 GETs: the read-ahead's windows chain when the reader falls behind, so on a loaded single-CPU member the check could cost about three times the rig's 161 ms at that size. Not chased now: the confirming leg reports the check's time and rounds on its deepest opens under load, from the fence's timed line (`the open's lineage check`).
- **A DST that pins the two store GCs in a takeover's overlap (GATE-DECISION-s22-join-2026-11-20 Addendum 155). Until it exists, the property is argued, not tested.** The reading (package 4, on the pin 0c76379): a superseded owner's GC pass cannot delete a WAL table any later owner writes or replays, because it keeps `[replay_after_wal_id, ∞)` of the latest manifest it read and that id only moves forward (`memtable_flusher/manifest_writer.rs`), with no time term; and it cannot delete a compacted or L0 table the new owner wrote, by three guards: the table's ULID time against the pass's own start, the newest-L0 and compaction low-watermark bounds, and `COMPACTED_GC_MIN_AGE` (300 s), so it holds while clock skew σ plus one pass's staleness W stays under 300 s (W about 1.4 s observed; the largest overlap measured, a planned move's late close against its receiver's open, is 483 ms). A pass checks no fence inside itself: once started it runs to its last delete (the dispatcher checks cancellation between tasks only). `config::gc_ages_tests` pins the ages and boundary files the argument assumes. Nothing tests the property: no Streams DST configures the store's GC, so none runs a deleting pass inside a takeover; the fork's bank DST (`slatedb-dst/tests/bank.rs`) fences every 120 s beside WAL, manifest and compactions GC but runs with compacted GC disabled (upstream #319), and our CI does not run that crate. The DST: shard log A with the store's WAL and compacted `min_age` at 0 (so only the structural guards stand), its WAL and compacted passes parked by a store gate between their LIST and their DELETEs; writer B opens with a fence, writes, flushes an L0 and runs a compaction; the gate is released. Assert that every WAL id above B's opening `replay_after_wal_id` and every table B's manifest names still exist, and that B reopens and reads back every acked record. A clock-skew arm runs B's clock behind A's by the skew the argument allows (just under the compacted floor, with `min_age` set back to 300 s) and passes; a second run past the floor records which guard then still holds (the newest-L0 bound compares B's tables with B's own) rather than assuming one fails. Two controls, each failing by its own assertion: a pass given a stale `replay_after`, and a pass that skips the newest-L0 bound.
- **The scaler and admission count the chunk cache's evictable bytes as committed memory (GATE-DECISION-s22-join-2026-11-20 Addendum 156, decision 1; a design, the owner's when opened).** The fleet planner wants one more instance while any server's RSS sustains 0.8 of the shed line (`RSS_HOT_SHARE`, `src/fleet/planning.rs`), and admission sheds at the line itself (`ADMIT_RSS_SHED_MB` = 500); both read RSS, which includes the sealed-read caches (`spill::cache`), whose budget is a constant and which give up memory only by LRU on insert or by an object's deletion: nothing shrinks them under pressure, and a server keeps its full cache after its leaves move away. Package 4's A148 arms (the #149 ramp at 40,000 streams on s3lite): at a 64 MiB chunk cache, 9 of the 11 scale-outs were set by RSS alone (CPU 21-54 %), and every one of them reads 260-349 MB, under the 400 MB hot line, once its server's cache resident bytes are taken away (measured 2.33 MB of RSS per MiB of charge); the fleet went to its maximum of 12 servers on cache memory, not load; at 32 MiB 2 of 4 were RSS-only, at 8 MiB none. The margin is thin before any cache: streams-1, which takes the root's opens, sits at 371-410 MB at 8 MiB. The design that covers both readers: the caches' budget becomes a share of the headroom under the hot line instead of a constant; the scaler reads RSS less the caches' charge times the resident factor; admission sheds only once the caches are down to their floor. Subtracting in the scaler alone would leave admission shedding on memory the scaler no longer sees. First step: measure whether memory the cache frees comes off RSS under the allocator (mimalloc, `src/main.rs`), on this workload, before any of it is built.
- **#149: a split's children read warm in the sealed-read caches (2026-11-29; GATE-DECISION-s22-join-2026-11-20 Addenda 77 §2, 79, 80).** The scout on b45406d16 shed 74 requests at 40k in the two seconds after split 0's publish: every child request was its stream's first touch, and its reads of the sealed `hseg/` objects (4,909 and 5,822 `get:other` a second against 0 and 3 `get:sst`) missed the spill caches, whose scope was minted per engine, so a child never met the entries its parent held for the same immutable objects. The scope is now the process's data store: each shard directory's opener mints one and every engine it opens adopts it before it is published (`sharddir::LogOpener`); a delete of a sealed object evicts its keys from both caches; a fill that meets different bytes under a held key is logged at ERROR and counted (`conflicts`, `/v1/debug/timings`). No answer or bound changes (no edge). A cost and latency change: measure cache occupancy, hit rate and the leg's memory on the rig before and after; the next scouting leg (40k, then 70k, with `/v1/debug/timings` scraped each second around every split and open) judges whether the backlog's share still sheds, and if it does the lever is a paced release of the split barrier's held requests (Addendum 79 §3), not admission and not the pool.
- **#149: a return's home is healthy by the placement line (2026-11-29; GATE-DECISION-s22-join-2026-11-20 Addendum 88).** Return-home gave a shard back only to a home whose beat reported a lag of exactly 0, which a home sealing under traffic reports only on the beat after a seal, so a return to a busy home waited on luck (the likeliest reading of the last ~40 s of Addendum 77 §1's 73.5 s hold, inferred). The home is now healthy when its lag is well under the threshold (`lag < REBALANCE_LAG_SECS / 2`, 30 s of 60), the one rule (`fleet::well_under`) the lag move's target and count balance already used; this instance as home, by its worst shard stall on the same line; a member without a fresh beat never. No edge. The next scouting leg says whether it rode on it.
- **#149: a page published across a seal's release stays held (2026-11-29; GATE-DECISION-s22-join-2026-11-20 Addenda 87, 89, 90, 92).** Since 4a3fc836c (2026-10-29, layout 6), a group held its stream for the sealer while staging, before its write, and a seal released a stream whose handle had no page: one append racing a seal's release left a page no seal looked at, with no age trigger, until the stream's next append or a reopen. The page was always readable and survived a restart; but a quiet engine carrying it reported a stall that grew without end, so the lag move evacuated it past 60 s, and with no healthy peer the instance latch refused every append it owned past `absorb_lag_secs` (900 s). Every cost leg and #149 leg from 2026-10-29 ran with this: their lag moves and `home_lag` holds are not attributed to load until package 6's read of them. Now the handle's pending pages count each group in flight with a page from its hold to its transaction's end, and a release keeps a stream holding a page or such a group; a test-build assertion checks at every seal commit that the ledger equals the resident handles' bytes and every handle with a page is held. The 480-round memory run on the fixed SHA comes before the record legs.
- **A known red in the fleet owner's baseline: `fleet_record::a_listed_member_stale_on_one_reader_leaves_that_readers_ring_alone` (found 2026-11-29; GATE-DECISION-s22-join-2026-11-20 Addendum 93).** Alone, on e2a730213's fleet and test files (before Addendum 88), it passed once (32.15 s) and failed once (47.07 s) at `fleet_record.rs:327`, "streams-2's beat goes stale on streams-1"; on 0857646b2 (with 88) it failed once in a wide run and passed twice alone. The product's own path drops a silent member about 34 s after its last beat (`RING_LIVENESS_MS` 30 s, one 2 s beat, one 2 s pass); the test waits 45 s. Which of three it is is not shown (no tracing): a pass over ~4 s on an idle cell (a product finding, its site named; `PASS_DEADLINE` excuses nothing), short passes judging late (a writer not yet stopped, a held read, a cached beat, an age on another clock), or the product on time and the wait missing it (a test fix). Next: six traced runs alone under the lock, stopping at the first red, recording on the reader each pass's start, end and longest await, each read of the other's beat with the age judged, when the writer's beats stopped, and when the ring dropped it. Until then the bound and the product stay, no retry is added, and every deal baseline reports it as known.
- **Should one quiet shard's lag refuse another shard's writes? (recorded, not built; Addendum 90 §5).** The maintenance latch is instance-wide: one engine's `no_progress_secs` over `absorb_lag_secs` refuses every append the instance owns, for tenants that never touched that shard.
- **Report a shard's lag as time overdue, not time since its last seal (recorded, not ruled; Addendum 94 §3).** The lag every placement reads climbs to the seal's own 45 s period on every healthy engine, so a line on it judges the clock: the receive line (49 s, edge #275) is the seal's period plus a tick and a beat for that reason. Time past the seal's due time would be 0 on a healthy engine, the cleaner figure for the receive line and the lag move, and an honest input for the 900 s latch above.
- **A room move may fall into a pending join slower than S4's cooldown (recorded; Addendum 95 Q2).** While a join is pending (Addenda 94 §2, 95) return-home holds a leaf the join moves and count balance makes no move. The room move takes no such test: the topology gate holds every split, so every room move, `fleet_settling` for S4's 60 s cooldown from desired.json's rise (`topology::policy::tests::an_operation_waits_for_the_fleets_desired_state_to_settle`), which covers every join seen on the legs (9 s on scout-036c124). A join slower than 60 s that lands before `JOIN_PHASE` (139 s) leaves 60-139 s in which a room move can send a leaf the join then moves again. If a leg shows one, it takes the same test.
- **Fork candidate D: a scan's source initialisation is 4 wide and a sorted run's tables open one by one (recorded, not on #149's path).** Read from the fork at e14e58d: `reader.rs:191` builds a scan's L0 iterators `total_ssts.clamp(1, 4)` at a time, then the sorted runs the same way, each awaiting its first block; a sorted run's later tables open as the scan reaches them. So a short scan's wall time is its initialisation depth, not its rows: fix 2's four tail runs each pay the same waves over the same tables (`tails_ms` 171 at 5,000 members, about eight 20 ms round trips, inferred). Measure with per-kind request counts in Streams before any pin move; an upstream issue per `FORK.md` if it goes ahead.

- **A merge's child is born on the ring, not on the merge's actor (built: §22 step 2, C19, edge #265 amendment C19; GATE-DECISION-f2-children-on-actor-2026-11-16 §6).** The merge opens its child `M` on its actor at publish (`merge.rs`'s publish), but `M`'s owner is the ring's pick for `M`, as a split's children were before F2 (edge change #265): when the ring gives `M` to another member, the actor's open is refused `NotOwner` and its held operations are refused or forwarded while that member opens `M` cold. The fix is F2's mechanism for one child: the actor writes `M`'s override entry between `'T'` and the topology CAS under the directory's revalidation lock (A1's rule already refreshes every install), and `intent::Live::keeps` keeps a live merge's `M`. Red: `a_merges_child_is_served_by_the_actor_at_publish` (members `streams-1` and `streams-2`, `M` ringed to `streams-2`, an append held at the merge's park, acked by the actor at its offset, `streams-2`'s `open_count() == 0`).
- **A join's pin may stand (recorded; §22 step 5, GATE-DECISION-s22-join-2026-11-20 Addendum 25).** Operators: an entry stamped 0 is a join's pin; it may stand as long as the fair share keeps its leaf on its holder; it is a placement, not a pending move; an operator should not wait for it to clear. The load-aware return (`fleet::return_home_allowed`) gives a home back no more than its fair share, so where a joiner wins more leaves than that, the rest stay pinned on their giver: a settled state with no bound. It is judged again every pass and lifted when shares change, the next ring change treats it as C7 does, and C6(b) drops it once its holder is the ring's home (`dst::dst_tests::fleet_record::a_join_pin_at_the_fair_share_stands_until_the_next_ring_change_lifts_it`, `a_join_pin_is_dropped_when_its_holder_becomes_the_rings_home`; settled as `fixture_members::settled` states it). Come back to the join ruling if a leg shows a standing pin that `return_home_allowed` would release and nothing releases it, or a split or merge held on a pin as a young override.
- **A joiner waits out `JOIN_PHASE` when every listed peer is dead: built (GATE-DECISION-s22-join-2026-11-20 Addenda 45, 46 and 58; #266 E5's amendment, to be ratified).** A joiner's coverage is over `Candidates::evidence_ring`, never C3's fallback; `Standing::settled` counts a stale-only beat gone after it stood still two beat periods on this boot's monotonic clock, a stated end at once. Left for the leave's amendment: the model's `Uncovered` with a liveness run (both crash, one restarts, the other stays down). The guard does not protect against skew (Addendum 58): see the next entry.
- **TLA-049's foreign write (recorded; GATE-DECISION-s22-join-2026-11-20 Addenda 33 and 35).** C18 (`fleet::join::plan`: a member found unstamped stamps its own boot id back in place) and C18b (`fleet::record::Candidates::in_ring`: until then, a boot that has read itself a member keeps its own unstamped listing within the count in its own ring) answer an environment action TLA-049 has no step for: a write of the overrides document that drops `members`, or a running member's boot id. Safety carries because C18 writes back exactly the listing the document held before the foreign write (the same name, the same boot id), and C18b's ring for itself is the ring every other reader already gives it (an unstamped listing with a held qualifying beat is in their rings). One double fault is accepted (Addendum 36): a foreign write plus a peer's unreadable beat of the member that lost the relisting race, in the same pass; that peer's ring leaves the unstamped listing out (record.rs `(None, beat) => beat.is_some_and(..)`, kept: a listed name that is not running stays out), so it may open a leaf the member holds, a fence one pass wide. Add the foreign write to the model as an environment step, with C18's restamp and C18b's own-ring rule, and a peer's unreadable beat in the same pass, and check the invariants against it.
- **A fresh cell's start pays C17's upgrade path (recorded, not ruled; §22 step 5, GATE-DECISION-s22-join-2026-11-20 Addendum 23 §2).** On a cell with no overrides document the first boot lists every counted ordinal unstamped (C17, ruled for an older cell's members), so every later boot unlists itself before it joins. Measured by `dst::dst_tests::fleet_join_boot::a_cold_join_over_a_20_ms_store_converges` (a fresh cell of count 2, every store operation 20 ms late, on the join commit): `JOIN_COLD passes=3 boot_to_join_ms=6522 boot_to_first_leaf_ms=11537 boot_to_all_leaves_ms=11537 leaves=2 writes=6`; the six writes, asserted exactly, are the first boot's listing, the second's unlisting, the pin, the join and one return per won leaf. Listing only itself on a cell with no document would be cheaper, and is safe only if no cell can reach the join's code without a document: a claim about deploys, for the join ruling to take up with the deploy path, not built here.
- **A write that drops `members` during a leave unlists the leaver (recorded, not repaired; §22 step 6, GATE-DECISION-s22-join-2026-11-20 Addendum 63 (2); found by TLA-049's amended model, depth 5).** A foreign write of `fleet/overrides.json` that drops `members` while a member beyond the count is leaving (or across a count change) is relisted by one member with today's ordinals only (C17), so the leaver is unlisted rather than repaired: its shards answer as at a crash takeover, it counts `removed_while_listed`, and it rejoins only if the count takes it; the worst case is a cell whose only serving instance is that leaver, dark until a member within the count beats. Refused as a code fix (option (b), C17's relister also listing every instance whose beat it holds live): it would put a liveness judgement inside a repair, on a path that exists only when a writer breaks the contract (RUNBOOK's overrides paragraphs: every writer keeps `members`). Revisit if a field writer is found that drops `members`, or if the owner wants the dark-cell case repaired.
- **Beat ages are judged across hosts' clocks (recorded; §22 step 5, GATE-DECISION-s22-join-2026-11-20 §4).** A reader judges a peer's beat age as its own clock less the beat's `ts_ms`. The tree bounds no clock skew between members' hosts for this (the watch caps' 30 s is another clock's), so C13's young bound (12 s) carries a named 2 s allowance (`fleet::join::SKEW_ALLOWANCE`). A host whose clock is off by more misjudges liveness locally, as today, and the dead-name removal (C14, with the leave) can then remove a live member after 169 s. Measure skew on the rig and in the field before the bound is relied on beyond the allowance. Demonstrated (Addendum 58): in `dst::dst_tests::fleet_join_boot::a_joiners_step_does_not_rest_on_one_clock_comparison`'s cell, a member whose beats are stamped 40 s behind is judged stale by a peer's R1 once that peer is a member, both members ring themselves alone and a writer is fenced (4 of 5 runs with the joiner's guard, 3 of 5 without, 1 to 4 writers): any reader whose clock runs about 26 s ahead of a peer's fences that live peer. The mechanism a fix would extend is in `Standing::settled` (a beat counted stale only after it stood still two periods on the reader's monotonic clock); applying it where R1 qualifies a beat is a product decision with its own ruling, model line and DSTs. (The join reads the count from the pass's candidates, so step 4's note on `AppState::moves`' unread `_candidates` is closed.)
  Witness (GATE-DECISION-colocation-prune-race-2026-11-17 §3): in `dst::dst_tests::topology_colocation::a_split_pair_with_no_room_on_either_side_asks_for_an_instance_and_is_merged_there` the pair is merged on `streams-3`, but `00` ring-picks `streams-1`, so the merged leaf moves there at the next tick and `streams-3`, which the fleet grew for the merge, ends empty: the fleet's one-shard growth buys an instance the merged leaf then leaves (in the partner test `0` likewise rings to `streams-1` after merging on `streams-2`). The ring home's room is not checked either, while the co-location reserved room for the merged leaf on the target (+2, +3): the reservation is spent on the wrong member. When this is built, those two DSTs gain the assertion that the merged leaf's effective owner is the co-location's target.
- **The docker ladder seeds a desired document without an epoch (recorded; GATE-DECISION-s22-join-2026-11-20 Addendum 34).** `bench/docker/harness/setup.sh` PUTs `{"count":3}` to `ladder/ladder-fleet/fleet/desired.json`, but `fleet::Desired` has no serde default for `reason`, `epoch` or `computed_at_ms`. So the tick refuses the document as invalid (`FleetRepository::read_desired_state`, "invalid fleet document") on every pass until something rewrites it, and the join counts one ordinal meanwhile (`repository::members::counted`). `bench/docker/harness/ladder.sh` seeds the full shape (`"epoch":1`). Seed the same shape in `setup.sh`.
- **A billing sweep's close arms a 503 on a healthy cold shard (defect, found 2026-11-15; GATE-DECISION-mutation-timeout-2026-11-14 §7, question 3).** `sweep_owned_outboxes` opens a cold, debt-free leaf to look at its outbox. `close_scheduler_engine` then closes it with `SweepEviction`, and `ledger_after` arms `HOLDOFF_BASE` (3 s, `src/sharddir.rs:49`) for it even though `is_evidence` says a sweep's close is no evidence. A customer's first request in that window gets 503 `shard_moving` with Retry-After (`src/sharddir.rs:544`): about 3 s in every 300 s per cold shard. It predates push 4 and does not gate #149. Rank 12 / PR 6.1.1-B already removed the strike drift, so this is the remaining part.
  - **Red first:** a DST in which a customer's first request lands within 3 s of a sweep's close of a debt-free cold leaf, and today reads 503. Then check what the `closing` branch answers while the old engine terminates (`closing_outcome`). If that is also a 503, the fix is the wait, not only the ledger line.
  - **Direction:** a `SweepEviction` of a prefix with zero strikes arms no holdoff. The first request after it waits for the closing engine to terminate, then opens within the open deadline, instead of answering 503. A prefix that carries strikes keeps the holdoff they earned. Shutdown, IndexRepair and Split are not touched.
  - **Refused directions:**
    - the sweep leaving open a leaf it opened only to look, which is OOM review item 6 reversed (16 engines resident on an idle instance);
    - an adoption stamp on the system ledgers' shard in product code (the shape of 53a110ecd's test helper), which would pin one leaf resident for good.
  - **Ledgers:** it is an edge change (a 503 that stops being sent), so it needs a record, a WIRE-MATRIX row and ratification.
  - **Tests that stay:** `billing_ledger_shard::an_adopted_ledger_shard_stays_resident_across_the_sweep` pins the sweep's close and the helper, not the 3 s, so it survives the fix unchanged. `graceful_stop_seals_and_drains_the_active_read_window` keeps its helper.
- **Item 50 cleanup.** 45f8711c added the holder rule (`Arc::strong_count > 1`)
  beside the counted admission pin. `has_pressure` and the `live_subs` term
  are deleted (2026-10-08: CI's mutation leg found their equivalent
  mutants). `plans/plans18/tracker-live-eviction.md` §2.1 also retires the
  pin (`admitting`, `pin`/`unpin`/`active`, `AdmissionPin::drop`),
  re-pointing the Loom model. Optional. The owner also asked
  to validate sustained churn beyond the ~905 s residence horizon and actual
  memory use in the Compute profile (≈36 first-seen projects/s at 32,768 is
  an estimate). Both figures are those of `ABSORB_AGE_SECS=300`; at 60, the
  binary's default since 2026-09-29 and what the deployments set, the
  horizon is ~665 s and the estimate ≈49 (edge record #78).
- **Absorber receipt ordering (test done; explicit drop not possible).**
  `a_receipted_advance_settles_only_after_its_group_is_durable` now asserts
  the durable boundary is published at the first observation of `settled`.
  That assertion is timing-bound: with the receipts dropped at the top of
  the dispatch iteration instead it passed 60 of 60 runs. The explicit
  `drop(group.effects.receipts)` after the tails loop grows
  `ShardEngine::dispatch_durable`'s excepted scope (`unwrap_used`,
  `let_underscore_must_use`, `cast_possible_truncation`,
  `excessive_nesting`: one line, three syntax facts, an ordinary call), so
  it needs an owner-approved growth row or a restructuring of that function
  (for example moving the tail publication into a method that owns the
  drop, which then needs its own lock-poisoning decision). The receipts
  still drop at the end of the iteration, after the tails, as
  `DurableEffects::receipts` documents.
- **`parse_month` (done, edge change #59):** a signed month ("2026-+9")
  answered a zero row; it now requires ASCII digits and answers 400
  `invalid_month`.
- **Flaky test (done).**
  `dst::dst_tests::admission_maintenance::first_request_waits_for_restoration_then_sees_the_restored_ledger`
  failed 1 in 64 under load (a restored 204): the absorber's settlement of
  the first append rewrote the maintenance row after the test's fat row. It
  now waits on observable events (the settlement, engine 1 closed, the
  request's shard open in flight) instead of fixed sleeps.
- **Flaky test (done), and the engine question (decided 2026-09-29, done).**
  `shard::retirement_tests::tla005_f5_a_failed_write_answers_nothing_from_its_batch`
  failed about 1 run in 10 at its teardown with
  `storage-close: Failed(... Unavailable error: io error (oops))`. Cause:
  since f574d733 the engine begins its close in `write_failed`, before
  SlateDB has recorded the writer's failure, so `Db::close` races the
  writer's exit. SlateDB's close reads the status and then records its own
  result without checking whether it won; the writer records its result and
  then publishes the status (slatedb 0717cc1 `db.rs` 693-707,
  `db_status.rs` 255-262). Close first, or writer first: the close answers
  Ok. Close between the writer's two steps: its final flush is refused with
  the writer's error and the storage close reports Failed. The test now
  keeps the writer parked until the close has recorded Clean, which is the
  ordering f574d733 already names as its cost. **Decided (the owner left the
  call to the implementer, 2026-09-29; edge change #73):** `close_db` settles
  a close error as closed when, after `Db::close` returned, the Db's own
  status carries a close reason other than Clean (`close_verdict`,
  `src/shard/history_partition.rs`): the Db had failed on its own, the close
  never won the result, and every Db task was joined either way. The shard
  then reopens as it does in the other two orderings. A healthy Db whose
  final flush fails keeps the reason Clean and stays Failed, final until
  restart. The race is wider than the writer's two steps: the close's read
  and write are not atomic either. Not done: the fix of the read and the
  write in SlateDB's close upstream, which a later pin may bring; reporting
  it upstream is the owner's to do or to ask for.
- **SIGTERM on a fully wedged executor** is never observed (the signal task
  runs on that executor), so it arms no stop bound; documented in WIRE-MATRIX
  §3 and RUNBOOK. An OS-thread signal path (sigwait or signal-hook) would
  close it; optional.
- **Closure debts across a rollback:** see item 2's rollback note.
- **Scaler loop survivors (owner decision, 2026-10-01).** "I approve all of these": a DST that
  runs the scaler loop may be selected by the `scaler` owner's filter.
- **Nightly rotation, first finding (2026-09-30).** Slot 6 (`scaler`) found 44
  survivors across its four shards; 970c9fd8 and d2fb3558 kill 42. The two
  left are inside `Scaler::start` (542:5 `start -> ()`, 575:53 the pass
  deadline) and need a DST that runs the scaler loop against an app state;
  placing one under the `scaler` owner's filter changes what the gate
  selects, so it is the owner's call.
- **Nightly mutation rotation (found 2026-09-28, when `slate` became the
  default branch; reshaped 2026-10-02 by the owner's decision).** The
  seven-night hash rotation ran buckets of 154-1,152 mutants and stopped at
  the first owner with a survivor, so every night failed early (2026-09-30 at
  `scaler`, its first owner; 2026-10-01 at `bootstrap_rss`, 5th of 24;
  2026-10-02 at `touch`, 3rd of 22) and most owners were never tested as
  whole files. **Done:** 15151a35 runs every owner of the night's group and
  fails once at the end with each owner's missed and timed-out mutants (an
  answer that measured nothing, such as a failing baseline, still stops the
  night); the commit that adds `scripts/quality/mutation-owner-sizes.json`
  packs the owners into groups sized to the job (RUST-QUALITY.md, "A
  scheduled group"). Measured with `cargo mutants --list` at 4472ee95: 6,945
  mutants over 164 owners (25 list none); the largest are `billing` 375,
  `shard` 352, `sse_feed` 346, `product` 340, `rollup` 336 and `http` 266.
  Cost from the four scheduled runs of 2026-09-29 to 10-02: every runner
  pays the owner's unmutated baseline (293-348 s on the service crate,
  430-543 s for the night's first) and then 1.4-3.4 min per mutant (2.3 on
  average; the rebuild is about 200 s), so the slowest runner of an owner
  with n mutants is modeled at 6 + 2.5 x ceil(n/4) minutes (harness owners
  1 + 0.25 x ceil(n/4)). The model matches or overstates the runs (09-29
  runner 0: 68 modeled, 63 ran; 09-30: 81-83.5 modeled, 47-80 ran; 10-02: 46
  modeled, 47 ran). The baseline term is 819 of the ~5,076 modeled minutes,
  so a budget in mutants alone would overrun a group of many small owners.
  A group holds at most 180 modeled minutes, three quarters of the job's 240.
  Result: 29 groups of 171.5-180 modeled minutes (209-386 mutants each);
  `billing`, `shard`, `sse_feed`, `product` and `rollup` exceed one night
  and are dealt over two nights each (111-123.5 minutes per part). A full
  cycle is therefore 29 days. Levers that would shorten it, each the
  owner's call: a wider `mutants` matrix (the baseline term does not shrink:
  8 runners model 17 nights, 16 runners 11), building an owner's baseline
  incrementally instead of in a fresh copy of the tree, or a cheaper
  per-mutant rebuild. **Taken on 2026-10-08** (owner decision, phase A Q3a):
  the `mutants` job is eight runners of 360 min, the cap 270 modeled minutes
  (three quarters of 360), and the owners deal into 12 nights; a push now
  fits about 900 selected mutants. Still open: a MISSED backlog with dispositions as the
  groups report, and re-measuring the sizes as owners grow
  (`python3 scripts/quality/mutation_driver.py --measure-sizes`; a new owner
  row needs its count before the unit tests pass). **Done (2026-10-11,
  decided under the owner's delegation of 2026-10-11 to Fable 5.1, question
  G1):** the per-push leg does the same: it runs every selected owner and
  fails once at the end with every owner's missed and timed-out mutants,
  and an answer that measured nothing still stops it at once. A push is
  compared only with the revision before it, so the owners after a stop were
  never tested in CI: 443843ec's push stopped five of eight runners at their
  first owner (`history_page_read`, 7-8 mutants each, 44-52 min), one at its
  third (`shard`, 11 mutants) and two at their fifth (`record`, 15 each),
  testing 79 of the 398 mutants it selected (11 MISSED); the fix push
  selected only its own diff, so the leg was run locally instead (377
  mutants on the fixed tree: 350 caught, 27 unviable). **Done (2026-10-11,
  decided under the owner's delegation of 2026-10-11 to Fable 5.1, question
  N3):** a memory cap per test process, and incomplete catches. Five
  runners of the rotation of 2026-10-09 (run 37881618221) died in owner
  `billing` (46-47 mutants each): after the billing baseline each
  printed at most one mutant (a TIMEOUT at 90 s), then
  "ERROR interrupted" and "The runner has received a shutdown signal" at
  05:21, 05:42, 06:17, 05:38 and 06:05 UTC, and the owners after `billing`
  never ran. The diagnosis attributes it to month-math mutants under which
  `rollup::month_spans` or the storage clock allocate without end, filling
  the 16 GiB runner before the 90 s timeout acts (cargo-mutants sends one
  SIGTERM and then waits). Now the `mutants` step runs each test binary
  under `prlimit --data=10737418240:10737418240` through cargo's target
  runner (rustc, cargo and cargo-mutants uncapped), so such a mutant aborts
  in seconds, and the driver lists in `incomplete.txt`, as a survivor, a
  caught mutant whose test phase shows "(signal: " or "memory allocation
  of" and every mutant cargo-mutants could not classify (it would count the
  abort as a catch and answer 0). Stack overflows and crashes under a mutant
  count as incomplete too. The first CI mutation run after the push shows
  the cap in every mutant log's test phase (cargo's `Running` line names
  `prlimit`); an owner whose unmutated baseline fails under it (exit 4)
  needs the cap raised to 12 GiB (12884901888). The production guards
  against those runaways are question N2's, not N3's. **Resolved
  (2026-10-11) by test-only changes; the rule stays as decided:** a
  Loom model that failed panicked again while unwinding and aborted the
  test binary, so a mutant a Loom model's assertion caught was listed
  incomplete (reproduced with `stop_on_exit -> bool with true`,
  src/tasks/exits.rs, under `cargo test --lib -- tasks::`:
  loom_tests.rs:94 fails, then "thread caused non-unwinding panic.
  aborting.", SIGABRT; the filters of 43 owners select a Loom model).
  881e1654 runs every Loom model through `loom_check::check`
  (src/loom_check.rs), which catches a failing execution inside it, ends
  the exploration at the next one and fails the test with the first
  failure; the same mutant now fails 7 tests with no signal. The F-G rig's
  late guard, parked by `take_set_aside -> vec![]` (`tasks_refusal`) until
  its thread's teardown, panicked in that thread-local destructor and
  aborted the same way; 7269ff5a makes the guard keep the panic for the
  rig's assertion, and that mutant now fails 5 tests with no signal.
  These fixes are not part of N3's decision, which has no Loom item. The
  Fable reviewer raised the abort as an open item in its 2026-10-11 review
  of N3's implementation (a review made under the owner's delegation of
  2026-10-11 to Fable 5.1), listed four options for the owner and
  recommended option (2), changing the Loom tests so a failing model does
  not abort, which it called a test-only change under the ordinary rules.
  881e1654 carries out that option, and 7269ff5a does the same for the
  F-G rig's thread-local abort, which the item also named. Neither
  changes a rule or anything a gate counts, selects or excludes (AGENTS.md
  section 1); the options that would, narrowing the rule or taking Loom
  models out of the mutation filters, were not taken.
  The rotation of 2026-10-10 failed differently: four of its eight runners
  were cancelled at the 360-minute limit (03:54 to 09:54 UTC), the `shard`
  owner's 44-45 mutants taking 3-4 h of each; the cost model is question
  N6, put back to the owner and decided by the lead under his "You decide"
  of 2026-10-11 (README row "Public beta", (10); section "Public beta",
  item 12). **Done (2026-10-11, N6, decided by the lead under the owner's
  "you decide" of 2026-10-11):** `mutation_owners.py` charges a
  service-crate share 7.5 min of baseline and 5.0 min a mutant on the
  slowest runner (it charged 6.0 and 2.5, the runs of 2026-09-29 to 10-02),
  the costs that night measured (run 38022201458: the `shard` owner's 44-45
  mutants took 144-213 min a runner, 3.1-4.7 min a mutant, 3.9 on average;
  baselines 293-734 s; four runners finished at 276-349 min and four were
  cancelled at 360). A unit test charges every group that night's slowest
  costs (a 734 s first baseline, 495 s for each later one, 4.7 min a
  mutant) and requires it to fit the 270-minute cap; under the old model one
  group came to 437 min. The sizes of 2026-10-11 now deal the owners into 22
  nights on 8 runners (13 under the old model); the runner count, the cap
  and every filter are unchanged. The rest of call 10, recorded here: the
  pump's pacing, herd-settle and durable-wait mutants in
  `ShardEngine::start` are accepted as documented performance posture until
  a counter-based oracle (`pump_gathers`, `pump_gathers_skipped_busy`,
  `pump_flushes`) is written; acceptance is their disposition, not an
  exclusion, so a night that runs them still lists them MISSED and fails,
  and item 12's zero-MISSED campaign over `shard*` meets them again. The
  per-mutant `mutants.out/outcomes.json` stays local and is never uploaded
  as a CI artifact (raw-evidence upload stays the owner's hold). Still open
  under the same call: the `shard` owner's survivors killed with
  shard-local unit tests, with no filter widening; and the three log-only
  guards removed and the real-time boundaries extracted into pure
  `fn(now)` helpers, in one `src/shard.rs` commit that stales six formal
  receipts (a later shard round).
  Re-measured on 2026-10-11
  when the storage clock left `src/billing.rs` (N2): 7,301 mutants over 181
  owners; `billing` 375 -> 361 and the new `billing_storage_clock` 14, the
  code that moved; the other fourteen changed counts are drift since 10-08.
  **Done (2026-10-11, decided under the owner's delegation of 2026-10-11
  to Fable 5.1, question N2b):** two storage-clock mutants ran away,
  `src/billing/storage_clock.rs` 55:21 `<` -> `==` and `<` -> `>` in
  `advance_storage_clock`'s loop exit, closing one month a turn without end
  (`src/billing.rs` 276:21 held the same two before the move). A
  `debug_assert_eq!(upto, boundary, ..)` before the month close now panics
  them in debug builds (each applied by hand, the `billing` filter at 4
  threads: before, killed at 6.3-6.9 GiB after 15 s; after, 37 and 38
  failed in 21.4 s); release is unchanged. The assertion is implied by the
  two lines before it, so it detects nothing on unmutated code: it guards
  that loop exit's comparison.
  **Open, the filter-gap audit (decided under the owner's delegation of
  2026-10-11 to Fable 5.1, question N4):** an owner whose filter selects no
  test that reaches its source reports every mutant MISSED, as `read_scan`
  did on 2026-10-09; the decision's own two commits fix it (the row widened
  to the DSTs that reach `execute_scan`, two dead branches removed, one
  exact-fit scan DST). A static pre-screen (service-lib owners whose filters
  are module prefixes only and whose source has no test module of its own)
  names 19 candidates, not an exact list: `tasks_refusal`,
  `bootstrap_s3_store`, `record_pages`, `lane_rows`, `transaction_billing`,
  `transaction_prepare` (MISSED on 2026-10-09 at 61:40), `transaction_publish`,
  `queue_config`, `queue_load`, `queue_settle`, `read_scan` (fixed),
  `crypto_page_body`, `crypto_page_header`, `crypto_page_seal`,
  `sharddir_health`, `sse_source_spans`, `sse_feed_retention`,
  `sse_feed_test_support` and `sse_budget`. Still to do: (1) a read-only
  coverage census, `scripts/dev/owner_reach.py`, never a gate input:
  cargo-llvm-cov pinned in the script's header (not `quality-tools.toml`),
  installed `--version <x> --locked` and checked at startup, in its own
  worktree and `CARGO_TARGET_DIR` (instrument-coverage RUSTFLAGS, which
  `quality.sh` refuses), with `--ignore-run-fail`, run as a heavy leg; per
  distinct filter set it prints each owner's covered lines and the functions
  no selected test executes, and its table lands here. (2) A reporting
  label in `mutation_driver.report_survivors`, "filter gap: no selected
  test reaches <sources>" when an owner's caught.txt is empty and
  missed.txt is not (it prints and selects nothing), with a unit test.
  (3) Each gap fixed as `read_scan` was: widening (adds tests, excludes
  nothing) and new tests proceed under the decision, with that owner's
  whole-owner leg run locally; the owner decides, costed, any fix that
  edits a formal-receipt input (six candidates are: `transaction_prepare`
  TLA-016, `transaction_publish` two receipts, `bootstrap_s3_store`
  TLA-001, `sse_source_spans` KANI-005, `crypto_page_body` two,
  `crypto_page_header` KANI-017), a by-path harness include or an
  `#[expect]` scope, whose only reaching tests are heavy legs, that pushes a
  rotation group past the 270-minute cap, or that a client can see. The
  census table and the fixes taken are reported before any fix beyond pure
  widening lands.
- **Deferred with reasons (2026-09-28):** the 83 `gap_lock` holders that
  serialize about 126 s of CI's 154 s suite (drop the lock test by test,
  loop each in the parallel suite); Kani recompiling the crate for every
  check (compile once per obligation at the next deliberate `formal.py`
  change, which stales every receipt anyway); `build.rs` embedding the git
  HEAD, which rebuilds the crate after every commit (release provenance
  depends on it); and (registered by 88015cc5 on 2026-09-30) the seven production files under critical prefixes
  without a mutation owner (`src/application/read_range.rs`,
  `read_retention_probe.rs`, `src/fleet/planning.rs`,
  `src/shard/record/checked.rs`, `src/sse/budget.rs`, `src/sse/mod.rs`,
  `src/tasks/signal.rs`): register each when it next changes;
  `scripts/dev/impact.py` prints REGISTER FIRST. Two more are test code the
  planner cannot see as such: `src/ops/batch_tests.rs` and
  `src/shard/commit_handoff/loom_tests.rs` are declared `#[cfg(test)] mod`
  by their parents but carry no inner `#![cfg(test)]`, and adding one reads
  as a production change of an unregistered file (the planner strips test
  code from base and head and compares), so CI refuses that commit. The
  clean fix is a planner rule that honours the parent's `#[cfg(test)]`
  declaration; it changes what the gate selects, so it is the owner's.
- **Tail-ring positional search (deferred 2026-10-11, layout 5 survivor
  review; decided under the owner's delegation of 2026-10-11 to Fable 5.1,
  question N1).** `TailRing::serve` (`src/shard/tail_ring.rs`) passes the
  batches before its window with a linear `.filter(|b| b.next > from)`, one
  48-byte `RingBatch` header comparison per batch, under the stream's ring
  lock, which `dispatch_durable`'s `ring_pub` loop
  (`self.ring_publish(handle, recs)`, inside the `dispatch_gate`, before
  tails and acks) also takes. The review of fab525ce (a branch commit that
  dropped the filter; slate kept it, and 4a92e8a3 kills its mutant with a
  malformed batch) proposed a positional search instead:
  `self.batches.partition_point(|b| b.next <= from)`, then
  `range(start..)`. It is sound on the ring's contiguity invariant (the
  `TailRing` doc in `src/shard.rs`: `ring_publish` clears the ring on a gap,
  eviction pops the front) and changes no result (the density check decides
  every one). Not done now: the ring is off by default
  (`TAIL_RING_BYTES=0`) and in every deploy profile, family and field
  deploy, so nothing deployed can observe it, and the ring's own
  disposition is open (section 13). Do it, measured first (performance
  acceptance stays with the owner), in the work that makes the ring the
  permanent path; drop it if that decision removes the ring. Sizing: soak7
  (2026-07-28) ran one stream per region, the campaign shape before R26-9
  (f9e05f05, 2026-08-12, introduced `SOAK_STREAMS_N=32`); resident batches
  171,176 - 147,751 = 23,425 (nrt, SOAK7-REPORT §2), so about 23k 48-byte
  headers (about 1.1 MB) per woken read, inside the 2.2-2.8 ms woken-read
  stage. The worst shape is about 218k batches (154-byte pages, one stream
  owning 32 MiB, one page per group), which no deploy, family or bench
  runs. The measurement: a scratch bench outside the checkout, a `TailRing`
  of 32 MiB of 154-byte sealed pages in batches of 1, 32 and 256 pages,
  timing `serve(ceil - 1, ceil, 1 MiB, None)` old against new, in ns per
  read and lock hold time. Pins already in place:
  `shard::tail_ring_tests::a_ring_read_inspects_no_batch_that_ends_at_its_window_start`
  (kills the `<` boundary mutant of a `partition_point` predicate as it
  kills today's 171:32) and
  `::a_ring_read_inspects_no_batch_from_its_window_end`, and
  `dst_tests::reads_ring` (6 tests). Ledgers when done: the `tail_ring`
  mutation owner exists (`shard:: dst_tests::reads_ring::`); no formal
  receipt is staled; `serve` is outside both `#[expect]` scopes of the
  file; no edge record, since no result changes.
- **What one admission costs, and the decision before `max_projects` nears
  10,000 (measured 2026-11-06, M1 Ultra, one bun process).** The state and the
  bundle are whole documents, and `mutate` and `BundlePublisher` read,
  re-validate and rewrite them on every change, so one `cell-admin admit` or
  issuer create costs about 42 us per project the cell holds (375 ms at 10,001,
  4.2 s at 100,001). At 100,001 held, 64% is `guard` run twice (about 39%
  `unversionedChanges`/`canonical`, about 25% `bundleOf`'s sort and schema
  validation), the rest the document reads and writes. On S3 (the rig's in-process
  fake: requests and bytes exact, its CPU inside the wall time) an issuer create
  makes 9 requests:

  | Held | CPU | Moved |
  |---|---|---|
  | 1,001 | 35 ms | 4.2 MB |
  | 10,001 | 352 ms | 41 MB |
  | 100,001 | 3.8 s | 414 MB |

  At today's caps (gate `n_max` 50, default `max_projects` 1,000) this does not
  matter. It starts to at about 10,000 projects on one cell: each create takes
  about 0.35 s of the issuer's one event loop, in blocks between its store
  requests (the longest a `guard`, about 125 ms), and moves about 41 MB, and each
  new generation has every wrapper fetch 9.2 MB again. At 100,000 one object is
  128 MB against the store's 10 s per request (`REQUEST_TIMEOUT_MS`; not measured
  on a real bucket). **Owner decision, before raising `max_projects` anywhere near
  10,000:** near-constant cost needs the state and bundle to stop being whole
  documents, a stored-format change and a change to the feed contract's snapshots.
  Recommendation: decide nothing until a cell is planned past about 10,000; until
  then the whole-document format stays, because it is what the version rules and
  stale-restore refusal are written against. Cutting `guard` alone saves at most
  about half, with the same slope, so it does not move the decision.
  Filling a cell in bulk is solved apart from this: `admitMany`
  (`deploy/cell-admin/commands.ts`, used by `bench/k2cost/tenants-admit.ts`) is one
  change, one state write, one generation. Fill times, old against new: 1,000
  projects 22.7 s -> 0.06 s, 10,000 33.2 min -> 0.27 s, 100,000 61.7 h (the earlier
  niced run) -> 2.48 s, peak RSS 1.4 GB.

---
- **The formal job's tool install is not cached.** `rust-quality.yml`'s
  `formal` shards run `scripts/install-formal-tools.py` on every run. It
  downloads the pinned TLC jar
  (`github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar`)
  and the Kani bundle (`github.com/model-checking/kani/releases/...`).
  The job's only cache, `Swatinem/rust-cache@v2`, keeps cargo's registry
  and target dir, not `target/quality-tools`. A GitHub release outage
  therefore reds every push:
  - 6f85dffbe (2026-11-09) needed two reruns for HTTP 504s on that step;
  - 48597a882 (2026-11-08) needed two as well.
  Fix, cache-first: an `actions/cache` step keyed by
  `quality-tools.toml`'s pins (the sha256s are already there) restores
  `target/quality-tools` before the install. The install already skips a
  tool whose pinned build is present ("Kani … bundle already set up"). A
  workflow change, so the lead or the owner decides when.
- **`fresh_desc` at five parameters (candidate, S3A-ROWS-DECISION-2026-11-08 §1).** Its `content_type`, `ttl_secs` and `expires_at_ms` are the immutable configuration `validate_live` already compares as one unit; one typed value for them brings `fresh_desc` to the `clippy.toml` threshold and removes its `too_many_arguments` exception (and its growth row), which also shrinks `creation::claim::resolve`. Touches CreatePlan, ProductCreateConfig and four DST call sites; one behaviour per commit.
- src/operator.rs has no mutation owner; the row proposal is in EDGE-245-RATIFICATION.md F2; owner deferred it on 2026-11-09 until after #149.
- **The repair route's 202 could say whether it retired anything (optional, EDGE-245-RATIFICATION.md F1).** Since the F1 fence, a replacement incarnation installed between the marker write and the retire is left serving and the 202 is unchanged. A `retired: bool` in the body would tell the operator which case happened; it is client-visible, so it is an edge change for the lead to take to Fable. The lead judged it not worth one on 2026-11-11.
- **`seal_directory` fuzz target: draw each chunk's `max_ts` from input (optional, S3A-ROWS-DECISION-2026-11-08 "Commit 6", condition 5).** Its chunks carry `max_ts` 0 today, so the `'K'` codec's `max_ts_ms` varint is fuzzed at its position only; drawing it (and mapping an entry's back) covers non-trivial values. The target's own code, outside every contract; the `crate::row` row's rationale then needs Fable's rewording.
- **A shared `Db` has one closer (GATE-DECISION-s22-join-2026-11-20 Addenda 73, 74).** A second `close` of a SlateDB `Db` answers `Closed(Clean)` at once, before the first close's final flush has finished, and `storage_close::close_verdict` reads that answer as closed. Only the single-closer rule keeps "closed clean" true: today the engine's storage close is the only closer of an engine's `Db` (the 2026-11-28 reading lists every product caller). A new caller of `close` on a shared `Db` would break it silently. Two seal test helpers raced that way until 2026-11-28 and lost a reopened writer's flush.

- **How often `_usage` holds a duplicate is unmeasured (GATE-DECISION-s22-join-2026-11-20 Addendum 76).** A drain round queues its rows' acknowledgements on each engine's committer and never waits for them, so under load the next round emits the same snapshot or final again, a byte-identical copy under its deterministic event id (Note H6 on edge change #266). The rollup bills each once (pinned by `billing_final_dedupe`), so no bill is affected; the ledger's size and the rollup's work are. Nobody has measured the copy rate in the field or on a loaded runner. That figure, not the bill, is what would justify a billing-path change (a round that skips a row whose acknowledgement is still queued, or that waits for its acknowledgements), which is the owner's to ask for.
- **Two place mechanisms, one count: unify them when either is next changed for its own reason (Fable, after GATE-DECISION-s22-join-2026-11-20 Addendum 150).** A planned move's forwards wait on `admission::forwards::Places`; a split's and a merge's paced release (#261 amendment B4, ratified low by the lead 2026-12-01) waits on a fair semaphore in `admission::release`. Both take `release::release_places(cap)` (a quarter of the cap, 128 uncapped) and serve in order; they are not one type because under the release's headroom rule its places are a secondary limit. The next commit that changes either for its own reason makes them one type, with both sets of pins kept.
- **Pin 1's load arms report INCONCLUSIVE unless the gate's judged count was under the cap before the park (the lead, 2026-12-01, after GATE-DECISION-s22-join-2026-11-20 Addendum 151).** `dst::dst_tests::split_release`'s four ignored arms run alone as evidence; the doubled and fitted arms on accd28c9f's tree were at the cap before the park (pre-park judged 529 and 509 of 512), so their refusals are the store's steady overload at that latency, not the release, and read as failures. Each arm gains a precondition: pre-park judged under the cap, else the arm prints INCONCLUSIVE with its pre-park figure instead of a pass or a fail.
- **`shard::native_queue_tests::sealed::a_sweep_step_counts_its_prepared_pages_toward_the_step` (src/shard/native_queue_tests/sealed.rs:342) failed once under the parallel suite (accd28c9f's gate, 2026-12-01: prepared offsets [0..101], not [0, 1]); it passes alone.** Likely a background seal mid-test (unconfirmed: `clocked` starts the engine with the default seal loop, whose `wal_objects_seal` is 42, against about 100 sends). Fix, test-only and red first: a hook forcing a seal-loop measure between the sends and `prepared` reproduces [0..101]; then the test starts its engine with a sealer config that cannot fire during the test (or pins the seal loop's measure), so only `Trigger::Requested` seals.
- **Mutation builds hit the driver's 900 s cap (2026-12-01).** `mutation_driver.py --build-timeout 900` against baseline builds of 830-875 s: on slate 29ddbc606 CI's mutants(4) listed topology_fence's three `lineage_checked` mutants as `TIMEOUT in 900s build`, which is the build cap, not a survivor (rerun 1 caught all three; prisma/streams#204 caught them too). Raise the cap or cut the build before it turns a green push red again.
- **The close's latency (GATE-DECISION-s22-join-2026-11-20 Addendum 155, after Addendum 78).** About one planned move in forty ends by fence (4 of 148 over five legs) because the old owner's close waits behind a SlateDB GC pass or compaction end already in flight (package 4, pkg4-a148-drain-fenced-move-2026-12-01.md); nothing was refused or lost. Open: Addendum 155's (a) and (b), with C1 and C2, and the boundary reads that double the close's chain; the fix is in the fork's close or in scheduling around a pass. The late close's INFO line (`a late close landed`) says `waited_on=unknown`: to name the cause, either (b) TimingStore counts the closing shard's own store requests while its close runs (WAL DELETEs a GC pass, compacted and manifest PUTs a compaction) and the line names the larger, or (c) a fork patch exposes SlateDB's GC and compactor busy state (upstream-shaped).

## 11. Deployment gates (need the owner or the Compute owner)

These block deployment sign-off, not merging (README, "Deployment gates"):
- Compute validation of the wrapper -> binary -> platform lifecycle: startup,
  readiness, restart, signal delivery (does Compute signal PID 1, the process
  group, or tear the VM down?), memory pressure, rollback. The wrapper's feed
  polling (#131: presigned URLs with `If-None-Match` every 15 s), tested only
  against a local fake store, is validated in the Q5 certification run in
  fra (landing call C9, 2026-10-08), with no extra deployment.
- The Compute deployment owner enumerates every target project and exports
  its redacted configuration; a current comparison and boot-validation
  method then verifies the final candidate with the actual persisted
  namespace constraints (the archived September 2026 comparison's "HEAD"
  is an earlier revision, and `scripts/effective-config/` was removed in
  `132eda5dd`). The binary no longer reads `ABSORB_PASS_BYTES`,
  `ABSORB_CONCURRENCY` or `ABSORB_SMALL_BYTES` (edge record #74): unset
  them in the projects the export shows still hold them. The export must
  also show no project that passes `--absorb-pass-bytes`,
  `--absorb-concurrency`, `--absorb-small-bytes` or `--gc-max-interval-secs`
  (such a process no longer starts), and no project that holds
  `HISTORY_GC_MAX_INTERVAL_SECS` with a value other than 600 (the sweep is
  600 s, fixed, since edge record #80: `HISTORY_GC_INTERVAL_SECS` is not
  read either). Since edge record #80 the export must also show no project
  that passes one of the eleven arguments that record lists (such a process
  no longer starts) and no project that holds one of its eleven environment
  names at a value other than the constant, because a retired name is
  ignored without a message: `WAL_GC_INTERVAL_SECS` (30),
  `WAL_GC_MIN_AGE_SECS` (60), `COMPACTIONS_GC_INTERVAL_SECS` (30),
  `COMPACTIONS_GC_MIN_AGE_SECS` (120), `GC_QUIET_INTERVAL_SECS` (600),
  `HISTORY_GC_INTERVAL_SECS` (600), `L0_MAX_SSTS_PER_KEY` (0, or the
  project's `L0_MAX_SSTS`), `WAL_GATHER_SKIP_REQS` (32),
  `WAL_GATHER_SKIP_BYTES` (1048576), `TAIL_MAX_BYTES` (1048576),
  `SSE_H1_MAX_BUF` (65536). A project that holds another value is the
  owner's to decide before the binary is deployed. Since edge record #81
  the same holds for `--absorb-pace-ms` and `--absorb-pace-window-ms`
  (refused) and for `ABSORB_PACE_MS` above 0 (ignored: the project stops
  pacing its gathers). Since edge record #82 it holds for
  `STORE_MAX_CONCURRENT` above 0 as well (ignored: the project's store
  calls are no longer capped by count; the v18 experiment of July set 48).
  Since edge record #84 it holds for `HISTORY_COMPACTOR=off` (ignored: the
  project's history databases compact again). Since edge record #85 it
  holds for `BILLING_METER=off` (ignored: the project is billed for the
  ingest and the storage of what it appends from the deploy onward; this is
  the one retired name that can change a bill).
- A release-posture Compute family (production fleet authentication, usage
  and audit configuration); the static fleet-auth bridge stays a benchmark
  exception.
- Upstream idle compatibility with the 120 s header timeout, with margin, or
  an explicit validated timeout.
- Bug #7 rehearsal on a consistent copy of a real rollup database.
- The 14 staged wrapper copies under `~/.streams-soak` hold the pre-39
  wrapper until each campaign script next runs `bench/stage-app.sh`.

---

## 12. Formal verification: new obligations and what blocks them

Owner direction (2026-09-25): when the work allows, implement obligations from
the roadmap's unimplemented list
(`docs/PRISMA-STREAMS-FORMAL-VERIFICATION-ROADMAP.md`); toolchain setup is in
`verification/README.md`.

- **KANI-005 (done):** `locate_in_spans` positioning, `src/sse/source/proofs.rs`,
  assumption ASM-LINEAGE-CONTRACT (the lineage constructor's unchecked
  `logical += c` is assumed not to overflow).
- **KANI-028 (done):** the coverage rule (`tiles_keyspace`, used by
  `SegmentMap::validate` and `check_partition`), `contains` and `route`,
  `src/segmap/proofs.rs`, one harness per count of one to four segments.
  Whole-map `validate` is out of Kani's reach (over two symbolic segments it
  did not finish in 45 minutes: vectors inside the map's vector lose their
  constant lengths), so the harnesses check the rule it applies. `validate`
  now scans for duplicates instead of hashing (Kani cannot model the random
  seed) and reports a typed `TopologyError` (same messages);
  `Registry::resolve_segment`'s choice moved into `SegmentMap::route`. Its
  open question (sealed covers ordered by `created_ms`) turned out to be a
  production bug at four sites, fixed as edge change #60
  (`SegmentMap::lineage`, allocation order). Harness lesson for KANI-029 to
  KANI-031: keep the number of segments concrete per harness and call pure
  helpers, not `validate`.
- **KANI-017 (done):** stored-record admission (`decode_row`),
  `src/shard/record/proofs.rs`, with the routing-key length fixed per
  harness (0 and 4 bytes); a symbolic length makes the checker validate
  UTF-8 of every length (it did not finish in 40 minutes).
- **KANI-029 (tried, not landed):** a harness calling `SegmentMap::split`
  on two live segments over symbolic tiled ranges did not finish in 12
  minutes. Two costs, both from vectors held inside the map's vector whose
  lengths the checker loses: `split`'s own `debug_assert!(check_partition())`
  (Kani builds with debug assertions) sorts a live-range vector of symbolic
  length, and so does any harness that filters leaves by `successors`. A
  workable harness needs the leaf set computed from known indices and a
  cheaper form of that debug check (for example `tiles_keyspace` over a
  fixed-size array), which is a production change to decide deliberately.
- **KANI-046 (done):** the absorbed boundary and trim frontier
  (`retire_absorbed`, `trim_target` in `src/shard/commit_plan.rs`, which the
  committer's absorb and trim steps now share), `src/shard/commit_plan/proofs.rs`.
- **KANI-047 (done 2026-09-27):** the maintenance summaries,
  `src/shard/maintenance_row/proofs.rs`: the shard row and dirty rows decode
  exactly or are refused, a delta cannot clear live debt, and the stall
  signal survives clock extremes (the overflow found on 2026-09-26 is fixed:
  `no_progress_secs` saturates). The row's impl and codec moved to
  `src/shard/maintenance_row.rs` with a typed `MaintenanceError`, a registered
  mutation owner (`maintenance_row`) whose first run missed four mutants, now
  all caught (the refusal words, an append not moving the progress clock, the
  stall signal's two guards; one equivalent condition removed).
- **KANI-040 (done 2026-09-27):** the seal-claim decision matrix,
  `claim_step` in `src/application/lifecycle/claims.rs`, which
  `decide_claim` applies. One hardening: the plain seal's empty id no longer
  counts as an empty-id claim's own operation (unreachable, pinned by a unit
  test). Still open, KANI-041: every seal-generation allocation
  (`claims.rs` twice, `lifecycle.rs` twice, `topology.rs` twice) is an
  unchecked `seal_gen_counter + 1`, which would wrap after 2^64 claims; a
  checked allocator needs a decline path at each site, inside excepted
  scopes.
- **KANI-006 (done 2026-09-27):** the postings varint codec,
  `src/postings/proofs.rs`. The owner chose option (b): the six
  `crate::postings` rows in `docs/quality/exception-growth.json` (both by-path
  includes, `dead_code`, `unreachable_pub`, `unused_imports`) now pin
  nested_items 131, scope_lines 1466, syntax_facts 2716. Any further harness
  over a module the invariants or fuzz crates include by path (`postings.rs`
  for KANI-007 to KANI-015, `crypto.rs`, `tenant.rs`, `product_cursor.rs`,
  `queue.rs`, `quota/bucket.rs`, `retained_bytes.rs`, `rollup/allocation.rs`,
  `rollup/storage.rs`, `application/read_{batch,budget,retention_probe}.rs`)
  moves such rows again and needs the same owner decision, unless the gate
  stops counting `#[cfg(kani)] mod proofs;` (the rejected option (a)).
- **CI: formal shard 0 died whenever `verification/manifest.json` changed
  (resolved 2026-09-26 by the owner's choice, a smaller KANI-001: its two
  properties are separate harnesses and alphabet membership no longer goes
  through `memchr`; the re-recorded checks peaked at 4.9 GB).** A manifest change selects every obligation
  (`SELECTION_INPUTS` in `scripts/quality/formal.py`), so shard 0 runs
  KANI-001's round trip, whose CBMC process peaks near 15 GB resident
  (measured locally 2026-09-26: 7.8 GB after 6 minutes, 14.95 GB at 8
  minutes, 780 s to verify). GitHub's `ubuntu-latest` runner has 16 GB: the
  formal (0) jobs of 9b7a3874, 4a0a9e52 (twice) and 87de5284 ended with "the
  runner has received a shutdown signal", "the hosted runner lost
  communication" or "the operation was canceled", with no check reported.
  Every other job of those runs passed. Options: a larger runner for the
  formal job (or for KANI-001 alone); selecting only the obligations whose
  manifest entry changed (a driver change, which makes every receipt stale);
  or a KANI-001 harness split that bounds its memory.
- **KANI-004 (not started):** the offset parser's alphabet and aliases depends
  on the pending wire decision on lax token reading (review item 88 step 2,
  pinned by `offsets::tests::non_canonical_tokens_keep_their_lax_reading`).
- **Driver flake on macOS (fixed 2026-09-27):** `stop_group` in
  `scripts/quality/formal.py` now waits while macOS answers EPERM for a
  killed group whose members are not yet reaped (it raised `PermissionError`
  and failed `test_formal.TlcIsolation.test_6_a_*` in about a quarter of
  local `scripts/quality.sh` runs under load). Pinned by
  `test_6_a_group_that_answers_eperm_while_it_drains_is_awaited`. The driver
  is an input of every receipt, so all 24 were re-recorded in the same
  commit, in parallel with `scripts/dev/formal_batch.py`.
- **Stale receipts:** none at 245c6ca8 (2026-09-30); receipts are re-recorded whenever their inputs change (last: TLA-011, TLA-016, TLA-018 and TLA-019 after the residue cleanup, five more after the configuration series and eight after the billing closes). Before that, all 24 were re-recorded on 2026-09-27 with the
  driver fix above. `python3 scripts/dev/formal_batch.py status` lists them.

---

**Owner decisions (2026-10-02).** "So I am accepting/ratifying all of these. Please implement it": edge records #90-#93 are ratified;
with #91 the owner accepted the hard `DELETE`'s added latency, the re-pinned
R13 test and the counter's new meaning; the scaler loop test's 10 s per
mutant is accepted; the nightly rotation runs every owner of its group and
fails once at the end, over enough groups that each night fits its 240
minutes; the settle and watch answers gain the `no-store` WIRE-MATRIX lists;
MULTITENANCY.md gets a revision naming the ten workload operations; the fence
relay gets a mutation owner. Still open, because they need the owner's
content and not a yes: the platform export (section 11), B3's four residues
(section 2), bug #7's migration command and rehearsal (section 7), item 40's
leftovers (section 4) and the release candidate of the mutation campaign
(section 9).

## 13. Configuration: fewer settings, and defaults that are what production runs

**Owner decision (2026-09-29).** The binary's default L0 cap is 32, the
value the production profile sets (823b3269). The owner asked what else
could be simpler.

**The audit.** `config-simplification.md` in this directory: the binary
reads 152 settings, the production profile sets 24 of them, 47 are set by
nothing and 7 do nothing. Five packages, each for the owner to decide:
settings that do nothing; the binary's defaults as the certified 1 GiB
posture (the compaction and store lines first, because the new L0 default
depends on them); the commit pipeline as one decision; settings nothing sets
as constants; switches with one live path. The verified detail of every
item is in `evidence/config-audit-2026-09-29/detail.md`.

**Owner decisions (2026-09-29, second answer).** "I want the 1gig profile to
be the default"; every other question of the page is left to the
implementer's judgement.

**Owner ratification (2026-09-30).** "I accept them all": edge records #67 to
#85 are ratified as written, at the grades and surfaces they carry. The
questions this section attaches to a ratification stay listed as open
items for the owner; the ratification answers none of them by itself.

**Owner ratification of #86 (2026-09-30).** "Ratifying 86": the pace-gauge removal of the residue cleanup (eb39fab6) is ratified as written.

**Field evidence for the pump default (2026-09-30).** The owner asked for
the pump default of #77 to be measured on production hardware and Tigris;
`docs/PUMP-AB-REPORT.md` is the A/B (two cells of eu-central-1, tick
against the default, the same binary): lower acknowledgement latency at
every tier up to 48 producers, 4% more throughput, 6% fewer WAL objects,
garbage collection keeping pace, every acknowledged record durable. The
performance question that #77 left open is answered for that region; a SIN
or NRT run of the same harness (`SOAK_REGIONS` with two cells of one
region) would bound the WAL count where Tigris writes in about 20 ms.

Changed so far (package 2, then package 1, then package 3, then package 4,
then the five rows of package 5):
- The compaction worker and the bulk gate (648d7df4), the absorber's slot,
  packing limit and budget, the SlateDB runtime's threads and the shared
  cache (0b34b86f): edge record #67. The profile keeps its lines: its
  sha256 is pinned by release evidence and `bench/soak/oom-acceptance.sh`
  requires them.
- The shed line, 500 (6fb8d8f0): edge record #68.
- Feed retention, 64 MiB for the cell and half of it for one project
  (18a6eaf6): edge record #69.
- The cap on live subscriptions, 1,200 (f85990ab): edge record #70.
- The record ceiling, 131,072 bytes (fd093a39): edge record #71. With it every line of
  the profile is the binary's default, and `MEMPROFILE_CERT=compute-1g` is
  the only setting the profile adds.
- Package 1, preparation (no setting changes, no edge record): the
  effective-configuration tool's pin of HEAD's leaves was 155 and HEAD
  prints 156 since 0d40dc2a added `FORK_DEBT_SWEEP_SECS`. The pin is 156,
  `rename-map.json` declares `cli.fork_debt_sweep_secs`, and a unit test
  (`PinTest`, run by `scripts/quality.sh`) counts the fields of
  `src/config/cli.rs` and `src/config/model.rs` against the pin, so every
  removal that follows changes the pin with a failing test first. The
  tool's own K9 verdict needs a run of the tool (it builds rc.4 and HEAD):
  once, after the package.
- Package 1, settings that did nothing (edge record #74, one commit): the
  binary no longer declares the three v1 absorber options
  (`--absorb-pass-bytes`, `--absorb-concurrency`, `--absorb-small-bytes`
  and their environment names; the startup warning went with them), the
  three scaler names nothing read (`SCALE_COLD_PCT`, `SCALE_COLD_EVALS`,
  `MAX_SEGMENTS_PER_STREAM`), or the legacy aliases
  `--gc-max-interval-secs` and `HISTORY_GC_MAX_INTERVAL_SECS`. RUNBOOK
  §3.5b and docs/SCALING.md now state the merge rule the scaler runs (cold
  below 5% of the hot threshold, merge after four times `SCALE_HOT_EVALS`
  cold evaluations, no cap on segments); the documented 15% / 180 / 64
  policy was never implemented, and implementing it would be a scaler
  change for the owner to ask for. The tool's pin of HEAD's leaves is 150.
  Left for the next edit of each file, because a comment there is not
  worth its receipts: the doc comment of `absorber_config` in
  `src/bootstrap.rs` still speaks of legacy compatibility options
  (TLA-011), and the comment above `gc_interval` in `src/history.rs` still
  names the alias (TLA-016, TLA-018, TLA-019; the file has no line
  headroom). Not done in that commit: `--compactor-max-concurrent` and the
  second reader of `PATH_PREFIX`.
- Package 1, `PATH_PREFIX` has one reader (edge record #75): the read
  spool opens under the prefix clap resolved, as the stores and the rollup
  do, so `--path-prefix` on argv moves the spool with them. The copy
  `BillingConfig::path_prefix_env` and its key in the startup summary are
  gone; the tool's pin of HEAD's leaves is 149 and `rename-map.json` pairs
  the old leaf with `cli.path_prefix`. A deployment that gives the prefix
  through the environment only (every family in the repository) keeps its
  spool's location. For one that gave it on argv only and meters usage,
  the spool moves from `P/telemetry/read-spool/<instance>` to
  `P/P/telemetry/read-spool/<instance>`; nothing is migrated, rows left in
  the old spool are not billed, and RUNBOOK §11 says how to upgrade
  (`spool.depth` 0, then a graceful stop). No such deployment is known.
  For the owner with the ratification: whether not migrating is right.
  Still not done in package 1: `--compactor-max-concurrent`.
- Package 1, `--compactor-max-concurrent` reaches the compactor (edge
  record #76): the argument was parsed and never read, and only the
  environment overlay set the concurrency. Now `with_knob_defaults` copies
  the value clap resolved (argv, then `COMPACTOR_MAX_CONCURRENT`, then 1)
  and the overlay does not read the name, the rule edge record #48 gave
  the poll interval. An environment-only deployment, which is every script
  and family in the repository, runs as before. With both given, argv now
  wins where the environment did. A process certified with
  `MEMPROFILE_CERT=compute-1g` that passes a value other than 1 on argv
  does not start (two lines name the value); before, the argument was
  ignored and the process started. The literal 1 is written twice, in the
  clap attribute and in `impl Default for EngineConfig`, which every rig
  inherits through `ShardConfig::default()`; a test holds the two equal.
  With this, package 1 is complete. Not changed, and stale since the
  defaults moved: the `COMPACTOR_POLL_MS` row of RUNBOOK §3.2 and the
  `--compactor-poll-ms` help text still say `L0_MAX_SSTS` 64 and that drain
  continuity comes from concurrent compactions; the defaults are 32 and
  one compaction.
- Package 3, the commit pipeline (edge record #77): the binary's defaults
  are `WAL_GROUP_COMMIT=1`, `WAL_FLUSH_GAP_MS=10` and
  `WAL_POST_ACK_GATHER_MS=6`, what eight of the nine server families set.
  A server that sets none of them runs the group-commit pump, and SlateDB's
  own timer is its 1 s failsafe. Timing and the object-store request count
  only: on the local rig the pump gave P1 +31% requests per second at p50
  28.4 -> 15.7 ms for 2.2 times the WAL writes (`config-simplification.md`,
  "Measured"); the field measurement on Tigris, where a WAL write costs
  about 40 ms and a request, has not been made, and performance acceptance
  is the owner's. First the provider contract's SlateDB writer was made to
  flush as the configured pipeline does (under the pump nothing else
  flushes before the failsafe), with two runners that hold the SlateDB and
  HTTP cases under both pipelines. `scripts/bench-fra-ab.sh` sets
  `WAL_GROUP_COMMIT=0` to stay comparable with its baseline. Changed
  without an edit, for the owner to accept or pin: `bench/docker/compose.yml`
  (gap 25 -> 10 ms, gather 0 -> 6 ms),
  `bench/docker/harness/cluster-deploy.sh` (gather 0 -> 6 ms) and the six
  `bench/sse-probes` scripts, which set none of the three names (25 ms tick
  -> pump, gap 10 ms, gather 6 ms; only `sse-matched-loaded.sh` reports
  append and delivery-lag timing). `bench/livefeed-perf/run-one.sh` is not
  changed: it runs the pinned arm binaries of 1834b726 and 3a8016e6, whose
  defaults are the tick. Not done:
  deleting the switch, and `ShardConfig::default` (tests only; it stays
  tick mode until the switch goes). To run before the push, one at a time:
  conformance, the field gate, the platform e2e and its negative twin, the
  LiveFeed certification and the SDK smoke; they start the binary with
  `--flush-interval-ms 1 --wal-flush-gap-ms 2` or with nothing, so they move
  from a tick to the pump. CONFORMANCE.md says that the ~8.6 ms per append
  it records was a 1 ms tick and that the figure under the pump is not
  recorded yet. Green rigs will show that a pump runs (without one every
  append waits for the 1 s failsafe), not that the gap is 10 ms and the
  gather 6 ms: no rig reads the `pump` block of `/v1/debug/timings` or the
  start line `WAL group-commit pump on`, and the rigs that pass
  `--wal-flush-gap-ms 2` never run the default gap. For the owner: an
  assertion on either in CI's SDK smoke step, which starts the binary
  without the three names, would pin the default; it changes what a CI job
  checks, so it was not added.
- Package 3, the absorber's age threshold (edge record #78): the binary's
  default `ABSORB_AGE_SECS` is 60 (300 before), what eight of the nine
  families that set the name run. A server that does not set it absorbs a
  stream's tail once it is 60 s old or holds 4 MiB. It is the value the
  deployments run, not a measured improvement: the ladder's 5.18% against
  1.56% shed is one run that changed two variables, and the cost of up to
  five times as many age-triggered absorptions on sparse streams is not
  measured. Performance acceptance is the owner's. `scripts/bench-fra-ab.sh`
  sets 300 itself and keeps it. Not changed: `AbsorberConfig::default` in
  `src/history.rs` (tests only; it still says 300, the file has no line
  headroom and an edit stales TLA-016, TLA-018 and TLA-019). For the owner
  with the ratification: in a fleet the rebalancer's threshold
  `REBALANCE_LAG_SECS` is also 60 by default and reads the age of the
  oldest unabsorbed bytes, so the two defaults now meet; the fleet
  deployments set both to 60, and no run was made for this change. To run
  before the push, with the rigs listed above: they start the binary
  without the name. With them `scripts/mt-noisy-campaign.mjs` at its
  default `WINDOW_SECS=30`, as `scripts/promote-rc.sh` runs it: the
  victim's tail turns 60 s old near the end of the loaded window, so an
  age-triggered absorption can fall in the loaded window and not in the
  solo window, against locked thresholds. Changed without an edit:
  `bench/docker/compose.yml`, a three-instance fleet that sets neither
  `ABSORB_AGE_SECS` nor `REBALANCE_LAG_SECS` (300/60 -> 60/60), and the
  `bench/sse-probes` scripts. Two effects the record gained after the
  review of 2026-09-29: a stream seeded from the dirty index is published
  at the threshold itself (60 s where it was 300 s), and a stream's handle
  and its project's tracker entry are held about 665 s after a small last
  append where they were held about 905 s.
- Package 3, the two admission caps (edge record #79, medium): the
  binary's defaults are `ADMIT_MAX_INFLIGHT=512` (0, off, before) and
  `ADMIT_MAX_INFLIGHT_PER_STREAM=256` (64 before), what eight of the nine
  server families that set the instance cap set. A server that sets neither
  refuses an authenticated append with 429 `overloaded` and
  `Retry-After: 1` while more than 512 requests are in flight, refuses
  every request to a stream path with a pre-authentication 503 above 2,048,
  and admits 256 concurrent appends to one stream segment. The count covers
  every request on every route, parked long-polls included. They are the
  values the deployments run, not measured optima: no document derives
  either, and performance acceptance is the owner's.
  `scripts/bench-fra-ab.sh` and its family, which set the instance cap to
  256, now set `ADMIT_MAX_INFLIGHT_PER_STREAM=64`, the value they ran, and
  RUNBOOK's Docker example does the same: under an instance cap of 256 the
  new default would let one stream take every slot. RUNBOOK §3.6 gains the
  row of the per-stream cap, which it lacked, and WIRE-MATRIX the code
  `stream_overloaded`. Not pinned by a test: that the values reach the
  controller of a running server (`bootstrap::run` cannot be called by a
  test; the new tests restate its two field copies), and the wire answer of
  `stream_overloaded`. For the owner with the ratification: the A/B rig
  outside the repository (`~/.streams-ab`) runs P1 with 1,024 clients and
  must set `ADMIT_MAX_INFLIGHT=0`, or its figures change;
  `AWS-readyness.md` §3.2 item 7 still states the shed line's default as
  600 (it is 500 since edge record #68) and was not corrected here. To run
  before the push, with the rigs listed above and
  `scripts/mt-noisy-campaign.mjs`: they start the binary without the names,
  and whether one of them holds more than 512 requests in flight is not
  determined (the noisy-neighbour campaign holds at most 1 + `NOISY`, 49 by
  default). Changed without an edit: `bench/docker/compose.yml` with its
  overlays, and the six `bench/sse-probes` scripts.
  `bench/livefeed-perf/run-one.sh` is not changed (pinned arm binaries).
  Pinned after the review of 2026-09-29: the survival refusal of a read, a
  long-poll and the product surface at the default caps
  (`the_survival_refusal_covers_reads_and_the_product_surface_at_the_default_caps`).
  For the owner, from that review: a product seal whose final record the
  cap refuses keeps its Sealing claim, so ordinary appends answer 409
  `sealed` until the seal is retried or taken over after 15 s; whether the
  seal should check the cap before it claims, or release the claim on a
  capacity refusal, is a client-visible change that was not made. A refused
  `_ops_metrics` snapshot is dropped, not retried. Record #68 states the
  same two things too strongly for the memory shed line.
- Package 4, fourteen settings that nothing sets are constants (edge
  record #80, one commit): the five GC cadences and age floors of the shard
  databases (30/60 s, 30/120 s, 600 s; constants of `EngineConfig`) and the
  history sweep (600 s), the per-key L0 cap (always `L0_MAX_SSTS`), the two
  gather skips (32 requests, 1 MiB), the three per-role bucket arguments
  (every role uses `SLATE_S3_BUCKET`), the page of a read woken by a wait
  (1 MiB) and the h1 read buffer (64 KiB). Eleven arguments are refused by
  clap and eleven environment names are ignored without a message; every
  value is the former default. `ABSORB_READ_PAR` stays a setting on
  purpose; the other nine names of the package were not attempted. The
  plan recommended constants for twelve names (the GC intervals, the gather
  skips, the per-key cap and the buckets) and called the others the owner's
  taste: `TAIL_MAX_BYTES` and `SSE_H1_MAX_BUF` are among those others and
  were retired on the delegation, and they are the two a client could
  observe on a deployment that set them, so the record's surface is both
  (corrected after the review of 2026-09-29). Two
  techniques: where `shard_settings` or the overlay was the reader, the
  field or the overlay line is gone; where `bootstrap::run` reads the field
  (the gather skips and the buckets), the field stays in `CliArgs` with
  `#[arg(skip)]`, because `run` is frozen by its exception rows. The tests
  are in a file of their own, `src/config/retired_tests.rs`, which names
  every retired name. The tool's pin of HEAD's leaves is 143, and its
  control K6 now reproduces the refusal of `INITIAL_SHARDS=3`
  (`SSE_H1_MAX_BUF`, which it used, is not read); the tool was not run.
  `scripts/bench-fra-ab.sh` and its family no longer set
  `L0_MAX_SSTS_PER_KEY=0`, and `bench/sse-probes/sse-1per.sh` lost its
  `H1BUF` lever. `docs/STAGING.md` planned three buckets and now plans one:
  a Prisma bucket key is valid for one bucket and the server holds one
  credential pair. Residue, for the change in which the owner next updates
  the rows of `bootstrap::run`, so that TLA-011 and the bootstrap mutation
  owner are paid once: the five skipped fields, the `0 = never skip`
  conversion inside `run`, and the bucket parameter of `raw_store` and
  `store_for`. Removed on 2026-09-30 on the owner's instruction ("Please
  do the cleanup"), with the residue of package 5's third row: the fields,
  the conversion and the bucket parameter are gone, the gather skips are
  the constants `EngineConfig::WAL_GATHER_SKIP_REQS` and
  `WAL_GATHER_SKIP_BYTES`, the six rows of `bootstrap::run` were updated to
  the values the gate measures (`scope_lines` 583 -> 573, `syntax_facts`
  977 -> 968), and the tool's pin of HEAD's leaves is 132. Residue for the
  next edit of each file: the comment above
  `gc_interval` in `src/history.rs` names `HISTORY_GC_INTERVAL_SECS` and
  its alias (TLA-016, TLA-018, TLA-019), and the comment above
  `tail_max_bytes` in `src/http.rs` says "Env TAIL_MAX_BYTES" (a critical
  mutation prefix). Residue in the startup summary: the keys
  `history.gc_interval_ms`, `http.tail_max_bytes` and `http.h1_max_buf`
  still print, for values nothing outside the code can set, until the
  fields leave the model (the summary never held the eleven clap settings,
  so no summary line changed with this package). For the owner with the
  ratification: SPEC.md D6 decided three shared buckets, one per role; no
  configuration reaches that layout now, and SPEC.md (D6, §3.1, §8) says
  one bucket since the correction, to confirm or to revise. The levers given
  up (stopping the quiet or history sweeps, a longer WAL retention, a
  larger h1 buffer) now need a rebuild; OPERATIONS.md specifies a 24 h WAL
  floor for a backup feature that is not built, and when it is, the floor
  is a code change. The platform export (§11) must show no project that
  holds one of the names at another value.
- Package 5, first row: a gather never parks between read waves, and
  `ABSORB_PACE_MS` and `ABSORB_PACE_WINDOW_MS` are gone with the pacing
  code (edge record #81, one commit). The two arguments are refused by
  clap and the two environment names are ignored without a message. The
  park was off by default and in every deployment of the repository, so a
  gather runs as it did; the source had recorded the pacing as measured
  harmful (L1d8) and kept for experiments. Removed: the two `CliArgs`
  fields, the two fields of `AbsorberConfig`, `Pacing` and
  `pace_between_waves` in `src/history/gather.rs`, the DST
  `gather_pacing_preserves_outcomes_and_opens_windows` with its helper
  (the inventory holds 616 tests), the line of `bench/soak/wc-ladder.sh`
  with its levers `WC_PACE_MS` and `WC_PACE_WINDOW`, and the lines of the
  two `wc-ladder` families. The tool's pin of HEAD's leaves is 141; the
  tool was not run. The comment above `gc_interval` in `src/history.rs`,
  a residue of package 4, is corrected in the same commit, because the
  file's three receipts are staled by it anyway. Receipts staled: TLA-011
  (`src/bootstrap.rs`), TLA-016, TLA-018, TLA-019 (`src/history.rs`,
  `src/history/gather.rs`), 115.9 min serial; CI also selects the
  mutation leg of the owner `bootstrap` and Miri. The two environment
  names had no test of their own; since the review of 2026-09-29 the child
  process of `a_retired_name_in_the_environment_changes_nothing` holds
  them, each with a value clap refused while it parsed them. **Not done, for the
  owner:** the counter `GATHER_LAST_PACE_MS` and its three reporters
  (`gather_last_pace_ms` on /v1/debug/load and in the ops gauges,
  `absorber.lastPaceMs` on /v1/debug/absorb) stay and report 0, because
  `collect_snapshot` in `src/ops.rs` has an exact exception row
  (`syntax_facts: 466`) that fails on any change, a deletion included.
  Removing them is commit 2 of the package's plan: the owner rewrites the
  row to the value the gate prints after the four lines of the gauge are
  deleted (the function then has 202 lines, so its architecture budget
  exception of 206 stays needed), and the removal gets an edge record of
  its own (operator-debug) and a WIRE-MATRIX edit. Done on 2026-09-30 on
  the owner's instruction ("Please do the cleanup"): the counter, the
  gauge and the two fields are gone, the row of `collect_snapshot` reads
  `syntax_facts` 457 (was 466), and the removal is edge record #86
  (operator-debug, low; ratified 2026-09-30) with the WIRE-MATRIX lines
  of both routes. The platform export
  (§11) must show no project that passes one of the two arguments or holds
  `ABSORB_PACE_MS` above 0.
- Package 5, second row: store operations are not capped by count, and
  `STORE_MAX_CONCURRENT` is not read (edge record #82, one commit). The
  name had no argument; the environment name is ignored without a message,
  and the startup summary loses the key `storage.store_max_concurrent`.
  The cap was off by default and in every deployment of the repository,
  so store calls run as they did; its only measurement (EXPERIMENT-PILOT
  run 12b, `STORE_MAX_CONCURRENT=48`) was a negative result. Removed: the
  field of `StorageConfig` and its overlay line, the semaphore of
  `StoreResources` with `permit` and its `#[expect]`, and the six call
  sites in `src/store_timing.rs`. The byte gate is not changed.
  `docs/runtime-resources.md` still listed a store-I/O concurrency gate as
  owned by the runtime and was corrected after the review of 2026-09-29.
  The tool's pin of HEAD's leaves is 140; the tool was not run. No receipt is staled,
  and the files select no mutation leg and no Miri leg. **For the owner:**
  the R10 mechanism test
  `runtime_store_concurrency_is_shared_locally_and_independent_of_first_access`
  exercised the semaphore. It is rewritten on the byte gate under the same
  name (two runtimes with byte caps of 1 and 2, two stores of one runtime
  sharing one gate, a held byte of one runtime not delaying the other,
  exact capacity afterwards, teardown) and its sha256 is re-pinned in
  `docs/refactor/review-mechanisms.json`; the sibling pinned test is
  untouched. The audit had listed the rewrite as a question for the owner.
  The platform export (§11) must show no project that holds
  `STORE_MAX_CONCURRENT` above 0.
- Package 5, third row: the fleet's desired count has no assumed-capacity
  dimension, and `SCALE_RPS_CAPACITY` is not an option (edge record #83,
  one commit). `--scale-rps-capacity` is refused by clap and the
  environment name is ignored without a message. The dimension was off by
  default and in every deployment of the repository, so the fleet scales
  as it did, on utilisation, edge slots, the hot instance, ack latency and
  edge latency. Removed from `src/fleet.rs` (999 lines, 1,011 before): the
  field `capacity_rps` of `FleetCfg`, `need_rps`, its place in the desired
  count and in the shrink target, and the token `(need_rps)` of the reason
  string in `fleet/desired.json`, in the log line "fleet desired" and in
  `GET /operator/data.json`, which relays the document as `fleet.desired`;
  the string now ends `rps=R live=L`. The measured rate stays: it gates the
  edge-latency dimension. The RUNBOOK §3.5 row and the name in
  COMPUTE-SPEC §4 are gone; the `SCALE_LATENCY_MS` row of the same table
  still explained the ack-latency dimension by an rps signal that scales
  out and was corrected after the review of 2026-09-29. The tool's pin of HEAD's leaves stays 140,
  because the field stays; the tool was not run. Receipt staled: TLA-011
  (`src/fleet.rs`), 12.1 min; CI also selects the mutation leg of the
  owner `fleet` and Miri, and neither was run. **Residue, for the owner's
  next update of the rows of `bootstrap::run`** (with the residue of
  package 4): the field `CliArgs::scale_rps_capacity`, which stays with
  `#[arg(skip)]` and is always 0, and the boot line "fleet coordination on
  (prefix=P, cap=0 rps)", which still prints it. Removed on 2026-09-30 on
  the owner's instruction ("Please do the cleanup"), with the residue of
  package 4: the field is gone, the boot line reads "fleet coordination on
  (prefix=P)", and the rows were updated. The platform export (§11)
  must show no project that passes the argument or holds
  `SCALE_RPS_CAPACITY` above 0.
- Package 5, fourth row: the history compactor is always on, and
  `HISTORY_COMPACTOR` is not read (edge record #84, one commit). The name
  had no argument; the environment name is ignored without a message, and
  the startup summary loses the key `history.compactor_off`. The compactor
  was on by default and in every deployment of the repository, and the
  1 GiB certificate refused a process that turned it off, so the history
  databases open as they did: the embedded compactor on the resolved
  worker options, L0 caps of 64. Removed: the field of `HistoryConfig` and
  its overlay lines, and the branch of `history_settings` that opened
  without a compactor and with L0 caps of 1,000,000 (`src/history.rs`,
  1,621 lines, 1,630 before). The certificate's guard against a disabled
  compactor stays. Given up: the bench hook for discard-mode runs
  (`s3lite --discard-substr`), which no script used; the help of that
  argument still offered the mode for the history tier and was corrected
  after the review of 2026-09-29. The tool's pin of
  HEAD's leaves is 139; the tool was not run. Receipts: TLA-016, TLA-018
  and TLA-019 list `src/history.rs` and were stale before this change, so
  the re-record that is already due does not grow; the files select no
  mutation leg and no Miri leg. The platform export (§11) must show no
  project that holds `HISTORY_COMPACTOR=off`.
- Package 5, fifth and last row: ingest is metered for every customer
  stream, and `BILLING_METER` is not read (edge record #85, one commit;
  medium). The name had no argument; the environment name is ignored
  without a message, and the startup summary loses the key
  `billing.meter_enabled`. Metering was on by default and in every
  deployment of the repository, so appends are counted as they were: every
  append to a stream that is not `_`-reserved carries its billing reference
  and is counted in the write of its records. With the switch off the
  committer skipped the billing row, so neither the ingest nor the storage
  of those appends was billed, and `BILLING_MODE=required` did not refuse
  it. Removed: the field of `BillingConfig` and its overlay line, the
  field `meter_enabled` of `AppendService` and the conjunct of
  `execute_once` that read it (`src/application/append.rs`), and its line
  in `AppState::append_service` (`src/http.rs`, 3,101 lines, 3,102
  before). The unmetered branch stays, for the `_`-reserved streams.
  WIRE-MATRIX's metering line no longer names the switch. The tool's pin
  of HEAD's leaves is 138; the tool was not run. Receipt: TLA-003 lists
  `src/application/append.rs` and was stale before this change, so the
  re-record that is already due does not grow. CI selects the mutation leg
  of the owner `http` and Miri; neither was run. **For the owner:** this
  is the one change of package 5 that can alter a bill. A Compute project
  that still holds `BILLING_METER=off` from the OOM review's experiments
  is billed for what it appends from the deploy onward; the platform
  export (§11) must be searched for the name before the binary is
  deployed. Such a project's appends also gain the committer's read and
  write of the billing row, and answer 500 `internal` where that row
  cannot be read or is invalid; the record said without a condition that
  no answer of an append changes and was corrected after the review of
  2026-09-29.

Still open from the audit: the `TAIL_RING_BYTES` one-path decision
(`config-simplification.md`, "Kept, with the reason";
`evidence/config-audit-2026-09-29/detail.md`, "#### TAIL_RING_BYTES"):
either the ring always on under a process-wide budget (16 shards x 32 MiB
= 512 MiB exceeds the 500 MB shed line, so a per-engine budget cannot be
the one) or the ring removed. The owner's decision, not yet taken. The
tail-ring positional search (section 10) rides with it: done, measured
first, if the ring becomes the permanent path; dropped if the ring is
removed.

---

## 14. K2 parity: storage layout 5, fewer uploads, shared cells

The owner's goal (2026-10-02, revised 2026-10-07): launch at prices as close
to Cloudflare K2's as the costs allow, with small tenants, no minimum fee and a
small accepted subsidy of small tenants. The decisions behind this section are
the README rows dated 2026-10-07. Working notes with the arithmetic live
outside the repository, under `~/.streams-k2/analysis/` on the owner's machine
(`compression/`, `upload-once/`, `reprice-100ms/`, `wal-low-throughput/`,
`shared-cells/`, `routing/`, `throughput-history/`).

### 14.1 Prices and billing

- Retention: $0.05 per stored GB-month. Stored means the page bytes we write
  after our own compression.
- Produce: $0.16 per stored GB written (K2 parity for data that compresses 4x),
  with a 1 KiB minimum billable size per append request.
- Consume: $0.04 per GB of the customer's bytes delivered.
- Needs code: a monthly stored-bytes-written meter (none exists;
  `owned_frame_bytes_current` is a gauge) outside `bill_append`'s `#[expect]`
  scope, and the 1 KiB minimum. Both are edge changes.
- Router-leg egress is priced at $0.01/GB until the platform lowers it.

### 14.2 Order of work

1. **Storage layout 5, compressed pages** (README, "Storage layout 5 page
   format"; cryptography accepted). Comes with run leases for consumer groups.
   Three small additions before it lands: a golden vector with non-zero
   timestamp deltas, the delta base fixed, and a page builder that takes a
   timestamp per record (they keep cross-request pages possible without a new
   layout). History pages use the row tag `'g'`, because the history keyspace
   already uses `'p'` for postings (`src/postings.rs:65`).
   The owner's landing calls of 2026-10-08 (README rows L1-L6 and T10): its
   five edge records (#125-#129) are ratified as drafted; `CheckedPage`
   replaces `CheckedFrame` in the compiler fixtures and the source gate (L2);
   `decode_frame` keeps one reasoned `dead_code` allow (L3); and
   `CryptoConfig::frame_compress` is removed in one commit before it lands
   (L4). **Implemented:** pages in the shard log and in history, reads of
   layout 5 only, the three additions, the fixes of the crypto and G3
   reviews, KANI-017 on pages, the new KANI-097, the TLA-016 and TLA-018
   page models, the five records (#125-#129, ratified) and L2-L4; TLA-016's
   and TLA-018's receipts are re-recorded before the model commit lands, and
   L5's measurements are part of Q0 (14.8). **Landed (C10 (c), 065f6140):**
   `read_payload`'s dead `compress` parameter is removed, which makes #128
   structural (#128's amendment). It took two exception-growth rows, not the
   one C10 approved: `render_raw_read`'s row takes the new call's
   fingerprint, and `render_product_read`'s row gains one, decided under the
   owner's delegation of 2026-10-11 to Fable 5.1 (question G2). After landing, the keys CLI decrypts a page on the library crate
   (crypto review F9) and `frame_bytes` keeps its name until the billing
   meter renames it (L6). Run leases' option 3 and the SDK iterator that
   retries a key's later messages after `msg.retry()` come later, together
   (T10).
2. **The 100 ms write tier**, the single tier for everyone, with the WAL
   failsafe at 60 s and the usage drain at 8 s (each an edge record).
   **Implemented:** `WAL_FLUSH_GAP_MS` defaults to 100 (edge record #97),
   SlateDB's own flush timer on a shard log under the pump runs every 60 s
   plus the per-shard offset (#98), `TELEMETRY_DRAIN_SECS` defaults to 8
   (#117; its R09 mechanism test re-pinned on the owner's approval of
   2026-10-08), and the per-stream usage answer states the read-loss window
   of that cadence (#118); #97 and #98 were ratified on 2026-10-11 under the
   owner's delegation (S2), #117 and #118 by the owner on 2026-10-08
   (landing call C3). The cross-server split gate in fleet mode (#119, 14.6; CI's `livefeed-fleet-cert` and the
   other split rigs take their split outside fleet mode first) and the
   fleet shard default (#120, 14.4; the fleet rigs pin their shard counts
   until `home-v1`) land with it. The 100 ms point of 14.8 is not yet
   measured.
   Two drain bounds follow (T9, 2026-10-08): a round takes up to 256 dirty
   rows per shard, not 64 (implemented, edge record #121, ratified on
   2026-10-08, landing call C3), and a graceful stop's terminal round is bounded by
   min(cadence, 5 s), not one cadence (implemented, edge record #122,
   ratified 2026-10-11 under the owner's delegation, S2; its R09 mechanism
   test re-pinned, which the owner approved on 2026-10-08, landing call
   C6).
3. **"WAL plus one copy" (design B) as layout 6, before launch,** and so
   before the public beta (the owner's "layout 6 first" of 2026-10-11;
   section "Public beta", item 2), after a throwaway seal spike proves at
   most 2.2 uploads per stored byte and bounded memory. Each stored byte
   is uploaded about 8 times today: WAL 1.16, shard L0 1.05, shard
   compaction 1.56, history L0 1.02, history compaction 2.9 and
   growing. Only the WAL and one final copy are required by a guarantee. Design
   B seals each shard's unabsorbed pages from the ring into one immutable
   object per retention class before each memtable flush, writes index rows
   and exact zero-lag trims, and removes history2, the absorber and history
   compaction.
4. **Shared cells, phase A**, in parallel with 1-3 (14.4).
5. **Cross-request pages**, after layout 5 lands: consecutive appends of one
   lane within one flush window share a page, cut whenever the authenticated
   credential changes (one principal per page).

### 14.3 Retention

- Unlimited by default; any stream may set a policy: a maximum age of at least
  1 h, or an explicit trim. A size cap comes later.
- Expiry runs on server commit time, never on the client's timestamp.
- Billing is exact to the page. Forks inherit their source's policy.
- No archive tier: Prisma Buckets expose Tigris Standard only, and retention
  keeps about 70% margin there at $0.05.
- Client-visible: retention on create and update, 410 for reads below the
  retained start, consumer groups skipping expired records (8-9 edge records,
  with design B's stage 3b).

### 14.4 Shared cells and shards

- **Launch shape: one single-server shared cell** (one 1 GiB single-core
  server, one shard, no routers, fleet off; for the public beta kept awake,
  on the current Compute generation, the owner's answers of 2026-10-11).
  Phase A of the shared-cells plan applies to it, without router
  hardening.
- **As few shards as possible.** Every shard is its own SlateDB with its own
  WAL writer, and at the 100 ms tier each busy writer costs up to about $97 a
  month whatever it carries. The WAL bill follows the number of writers, not
  tenants or commits. **Decided (2026-10-07), implemented:** the fleet-mode
  default `INITIAL_SHARDS` is the largest power of two at most `FLEET_MAX`
  (`fleet_shard_default`, `src/config/validation.rs`; it was
  `next_pow2(4 x FLEET_MAX)`, 16 shards for a 4-server cell), and the notice
  inverts: `ShardsExceedFleetMax` warns when a fleet sets `INITIAL_SHARDS`
  above `FLEET_MAX` (more WAL writers than servers), where `CoarseInitialShards`
  warned below `4 x FLEET_MAX`. Edge record #120, ratified on 2026-10-08
  (landing call C3). Until
  `home-v1` (14.5) replaces the rendezvous draw (`ring_pick`,
  `src/ownership.rs`), `S = n` leaves servers without a shard: over
  `streams-1..n` the draw is `[0, 2]` for 2 over 2, `[0, 1, 1]` for 2 over 3,
  `[1, 1, 0, 2]` for 4 over 4 and `[1, 1, 0, 1, 1]` for 4 over 5 (the old 16
  over 4 drew `[4, 3, 1, 8]`). While an autoscaled fleet grows from one
  server (`FLEET_MIN` 1), the step to two servers moves both shards of a
  `FLEET_MAX` 2 or 3 fleet to `streams-2` at once, and with 4 shards the
  step from three servers to four leaves `streams-3` without a shard (edge
  record #120). Until `home-v1` the fleet rigs pin their own shard counts
  (16 over four servers, 8 over two or three; the owner's decisions of
  2026-10-08, T3 and T8). Only the rebalancer evens it out, and only
  once the loaded server's absorber lags more than `REBALANCE_LAG_SECS` (60 s)
  for two ticks; the load-aware return-home then keeps the move.
- **Rejected:** a WAL journal shared by a cell's servers (servers must stay
  uncoupled, so more servers do more work); durability classes, lazy leases
  and a pump linger (they save nothing once every writer is saturated).
- **Phase A after it lands** (README rows "Shared cells Q0" to "Q10",
  2026-10-08), in order: the `bootstrap::run` wiring of the cell ceiling
  (Q2(a): the owner updates its six rows; TLA-011; Q10(b)'s queued-bytes
  axis; an edge record); the heap profile and fix of 14.7's RSS retention
  (Q0); the profile's Q1(A) values (`PROJECT_MEMORY_PRESSURE_BYTES=33554432`,
  `MAX_REQUEST_BODY_BYTES=8388608`; edge #110 amended; the C5 and C6 legs);
  the wrapper's feed polling (Q6(a), #131; it re-opened the Compute
  lifecycle gate, and is validated in the Q5 certification run in fra with no
  extra deployment, landing call C9 of 2026-10-08: if presigned conditional
  GETs misbehave there, the fallback is a stat then a GET) and the release
  posture on a fleet-off cell (Q6(b)), each with an edge record; idle journal retirement (Q10(a))
  and the lifecycle walk's close retiring an expired stream's journal; the
  runbook (key custody, the keys-feed cutover, u = 0.5 packing by hand, what
  to alert on); `cell-admin rotate`; then the harness and the certification
  (Q5). Before self-serve: C4 (watch definition bytes), C7 (empty pulls
  charged to the read quota), C8 with Q2(b)'s row, Q1(D) (dropped as a
  blocker on 2026-10-13: D′ in its place, below), the four mutation owners
  Q3(d) defers, and phase B. The public beta is self-serve (the
  owner's answers of 2026-10-11), so these come before it, phase B narrowed
  to one shard (section "Public beta", item 6).
- **Phase B lane, owner questions its review of 2026-10-12 opened**, none
  covered by the decisions of 2026-10-12, each answered by the owner on
  2026-10-13 (README, row "Public-beta calls, round 3 (decided
  2026-10-13)"): (1) closed (call 4): D′ is ratified for woken tail
  long-polls on plain streams, with its residual (a commit landing between
  the take and the page's tail snapshot adds up to `TAIL_MAX_BYTES`, 1 MiB,
  a waiter past the line), and Q1(D) is dropped as a self-serve blocker;
  fresh reads keep Q1(A)'s whole budget, and Q1(B), or (D) re-costed on
  layout 6, is the fallback if Layer B shows `read_memory_busy`, a
  `429 project_memory_pressure` for a compliant tail follower or its
  appends after a fan-out wake, or a `204` with records waiting (#113
  amended); (2) closed (call 3, (a), built): a fork's woken long-poll
  could render a page larger than it took (the fork read measures its
  end after awaits on the ancestors' descriptors), so it takes the whole
  `min(maxBytes, 8 MiB)` again (`wait_fork_tail`) under a restated
  `execute_fork_read` row, with a red leg in `read_memory_wakes`; (3) closed (call 2, (a′),
  built): the scaler's segment map could take a customer's descriptor
  past the catalog's 128 KiB guard and fail the cell-wide reconciliation
  page (#144), so a split is declined once segments + live + 2 > 192 (at
  most 63 splits an incarnation; merges never declined), and #144 is
  amended and ratified; the budget's later cost is 14.6's; (4) closed (call 5,
  (b′), built): the denial journal's allowance of 64 single events (#142)
  is deleted, each aggregate carries its first denial's route and method
  as a sample, R10 is not re-pinned, and #142 is ratified; (5) closed
  (call 6): #141 is ratified as built, the off-and-shadow refusal of a
  key beside a capability that does not verify kept and the
  served-project signal accepted like P4, its record corrected.

### 14.5 Multi-server cells and routing (later, on the new Compute generation)

Placement (which server runs each shard, and so each WAL writer) and
partitioning (splitting one stream into key-range segments, each key in one
segment) are separate layers, as Pravega's containers and segments are.

- **Platform:** the new Prisma Compute generation provides one hostname per
  cell spreading requests over its servers, `/i/<server>/` routed to a named
  server on that hostname, no 404 while a server wakes, and long-lived
  unbuffered responses. It also removes today's ~1,500-connection edge cap.
- **Placement `home-v1`:** shard *i* lives on server *i*;
  `INITIAL_SHARDS` equals the number of servers. No spare server: Compute
  starts a replacement in under a second. This replaces the rendezvous draw,
  which puts 4 shards on 4 servers as [1, 1, 0, 2] (FNV-1a over `streams-N`
  names, `src/ownership.rs:12-88`).
- **Misroute contract, no router we run:** a server that does not own a stream
  forwards non-waiting requests (appends up to 1 MiB, settles, creates, pulls
  without wait) one hop to the owner, answers a same-origin `307` to
  `/i/<server>/...` for waiting ones (long-poll, SSE, pull with wait), never a
  3xx on a write, and `503` + `Retry-After` on an exhausted hop. The owner is
  named in `Streams-Owner`; the SDK pins it per stream. No cookie stickiness:
  ownership is per stream, a cookie per client.
- **Core package** (placement, the misroute contract, forwarding, SDK pinning):
  about 14-19 days, before the first multi-server shared cell. It retires the
  pilot router from the production path.

### 14.6 One stream across servers

- Segment splits are built (ROUTING-V3) but not correct across servers:
  consumer groups never receive the high child (B1), an ambiguous append
  retry across a split can commit twice (B2, open item F1-b), and watches miss
  the child (B3).
- **Decided (2026-10-07), implemented: cross-server splits are off.** The
  controller declines a split while the server runs in a fleet, that is
  once its fleet loop has published a ring of any size
  (`Controller::declines`, `src/scaler3/controller.rs`, through
  `ShardDirectory::ring_published`), pinned by
  `dst_tests::scaler_split_gate`; a hot stream then gets `429` at its
  per-stream limit instead. A ring of one is gated too: a split there
  became cross-server once the ring grew (review finding F1, option B).
  Fleet off still splits. Edge record #119, ratified on 2026-10-08 (landing
  call C3). The
  split package's last commit removes the gate and inverts those DSTs.
- The Compute cluster rung C1 (`bench/docker/harness/cluster-run.sh`) split
  inside a four-server fleet, which the gate refuses. Implemented (T7,
  2026-10-08): it takes its split on streams-1 outside fleet mode
  (`cluster-deploy.sh solo`, `cluster-run.sh solo`), then redeploys all four
  in fleet mode over the same `PATH_PREFIX` (`cluster-deploy.sh up`,
  `cluster-run.sh`), as T2's rigs do; a script change, not run (the field
  run stays the owner's).
- **Before the first multi-server cell** (reworded on 2026-10-11 from
  "before public launch", written for the superseded four-server launch
  cell: the public beta runs one server per cell, section "Public beta";
  the rewording is the lead's reading, for the owner to correct): the
  split package (consumer record relay and an
  ancestry-based stop rule, F1-b with its fleet-internal lane read, a touch
  relay for watches, DLQ through forwarding, per-segment rate buckets, a
  cross-server merge probe, and a two-server DST written red first), about
  17-28 days. Shard splits (SPEC D3) come after launch.
- **Sealed-segment pruning must land with or before cross-server splits**
  (the owner's round-3 call 2 of 2026-10-13, the skeptic's amendment 1).
  The segment budget (#144 (d), `SEGMENT_BUDGET` in
  `src/application/topology.rs`) declines a split once a map's segments
  plus its live ones plus two pass 192, so an incarnation splits at most
  63 times in its life: merges never give the budget back. On one shard a
  split adds no capacity, so that costs nothing today, but once the split
  package lets splits add capacity across servers a diurnal stream (splits
  by day, merges by night) spends the budget in about two months and can
  never split again. Pruning sealed segments once their data is absorbed
  (option (d) of the call; `src/segmap.rs`, KANI-028, and the read path)
  gives the room back, since the budget counts the segments a map holds,
  not the ids it allocated (pinned by
  `scaler_split_gate::a_map_whose_root_was_pruned_has_room_for_one_more_split`).

### 14.7 Defects found on the way, not yet fixed

- A resident tiny native queue costs a cell about 3 KB of RSS (P3's
  rung-4 A/B, 2026-11-04, M1 rig, `compute-1g` profile, 100k queues on
  one shard: RSS rose by 154 MB over 48.8k distinct queues touched on
  slate and by 231 MB over 77.6k with P3, both about 3 KB each). So the
  500 MB shed line caps a 1 GiB cell at about 150k resident tiny queues:
  past it every send is refused `429 rate_limited` (379 of 60k touches in
  P3's 100/s phase, 50 on slate, which touched fewer queues). An input to
  the Compute-defaults proposal and to the 500k-queue step on Compute
  (tuning plan P3, rung 4), which needs either less resident state per
  queue (eviction of idle queues' handles) or a larger cell. The shed is
  unchanged.
- Open check: P3's three CI-only mutant timeouts. rust-quality on
  9e4021d5e (run 41801189686, shards 0, 3, 5) timed out three mutants of
  owner transaction_prepare (filter `shard::`): prepare.rs:64 `needs` -> (),
  and prepare.rs:101 `warm` -> Some(([0; 16], Ok(Some(..)))) and
  -> Some(([1; 16], Ok(Some(..)))). The unmutated `shard::` baseline was
  81-82 s of the driver's fixed 90 s, because P3's cold warm-up tests set up
  80 queues one durable commit at a time. b197292e8 (test-only) runs each
  setup round at once. Measured under the lock on the M1, release: the
  `shard::` filter takes 12.4 s fixed against 35.8 s unfixed, so CI (2.3x
  slower on the unfixed run) should take about 28 s, about 60 s under the
  timeout. Locally each of the three is caught by assertion in 17.2 s
  (baseline 12.5 s), about 40 s scaled. CI has not re-run them: b197292e8
  selected no mutants. The nightly rotation holds transaction_prepare in
  group 6 of 35 (with shard, transaction_append, transaction_overlay,
  transaction_publish and nq_deliveries), next on 2026-12-09 at 03:43Z
  (slot 20796). It was group 30 of 34, next 2026-11-13, until the fleet
  hysteresis push re-measured the size ledger and added the owner
  fleet_hysteresis (2026-11-09). The date holds only while the owner
  table and the size ledger keep this packing; a re-measure or a new
  owner can move it (`mutation_owners.scheduled_group`). Read that night's
  transaction_prepare result; until then, nothing new lands on the owner
  without a local leg.
- After a load, RSS stays at 499-562 MB and never returns below the 500 MB
  shed line: the idle server refuses its own telemetry appends and a second
  load is shed from its first request. Needs a heap profile.
  On the single-server shared cell (14.4) that is an instance-wide write shed
  no tenant caused and nothing attributes; it is fixed before the first cell
  (README, "Shared cells Q0"). Layout 5's heap profiles and its
  single-record rerun (L5, 14.8) are part of that work.
- Fixed (2026-10-11, S1, decided under the owner's delegation of 2026-10-11
  to Fable 5.1): the absorber's stall at the history L0 cap. A history
  partition's Db learns that compaction freed an L0 slot only when it writes
  its own manifest, which no flush can do at the cap, or at its manifest poll
  (300 s, `src/history.rs`), so a gather whose flush met a full L0 (64 as the
  Db last saw it) waited until the next poll after compaction freed a slot:
  up to 300 s with no absorption on the instance, since on the 1 GiB posture
  (`ABSORB_GLOBAL_GATHERS=1`) the waiting gather holds the only gather
  permit. Option (a), as a loop, landed in 050ed33e (edge record #138,
  ratified by the owner on 2026-10-11): every 5 s while the flush has not returned, the
  gather raises `history_flush_wait_ms_max` to its wait and calls
  `Db::refresh_manifest()` (`src/history/gather/flush_wait.rs`), so it resumes
  within 5 s of a slot freeing. (b) a shorter history manifest poll and (c)
  an alarm alone were dropped. The same wait held a shard's close; #134 fixed
  that. Residual: the compaction's own duration (one sorted-run merge holding
  the only compaction slot frees no slot); RUNBOOK's shared-cell "What to
  alert on" table alerts on `history_flush_wait_ms_max` above 30,000, and the
  shared-cell certification watches for it. TLA-016 digests the gather and
  awaits its re-record. The shard log's close keeps its final flush: its poll
  is 2 s, so it ends unless shard compaction stops for good, and item 38's
  verdict and the formal models pin it. Analysis:
  `~/.streams-k2/analysis/shard-close-hang.md`; the decision:
  `~/.streams-k2/analysis/round3-impl/S1.json`.
- **Needs the owner: a create with an initial body whose shard engine closes
  under it answers `429 overloaded` "queue full".** Edge record #136 (W3,
  decided under the owner's delegation of 2026-10-11 to Fable 5.1) answers
  an append whose engine closed between its resolve and its enqueue as the
  moved shard it met (raw `503 shard_moving`, product `503
  temporarily_unavailable`, `Retry-After: 1`). Its sibling in creation,
  `ShardEngine::initial_ack` (`src/application/creation/initialization.rs:147-164`),
  still maps every enqueue refusal to `CreationFailure::Overloaded` (raw
  and product `429 overloaded`, no `Retry-After`), a closed engine
  included. *Status 2027-01-02:* enqueue failure handling moved out of
  `seed` into the unexcepted `ShardEngine::initial_ack`, so no
  exception-growth row is needed, while changing the `429`→`503` wire
  behavior remains an owner edge decision ("also seed"). A full queue
  keeps its `429` either way (SPEC §3.4).
- The pilot router hashes the bare stream name, which no longer matches the
  layout-4 route hash: about 63-65% of first hops in a 4-server cell get `409`
  and are replayed. The SDK never follows `Streams-Replay-To`.
- Fixed (2026-10-14, round 4): the cell counted its own metering as
  unowned usage, so RUNBOOK row 17 (`r17_unowned_usage`) opened on every
  enforce cell. On an idle local shared cell with only the canary in the
  feed, `ops.counters.unowned_meter_events_total` grew 0, 8, 17, 26 ...
  107 over 195 s (target/debug, the alerting lane's B4), so the watch's
  row 17 NOTIFY opened within a minute and never resolved. The cause: the
  rollup's own reads of `_usage` and `_ops_metrics` (`billing::rollup_step`
  and `ops_rollup_step`, about every 2 s when idle) went through
  `billing::system_read` with `ReadParams::internal` false, so each page
  was metered under the system project, which no policy feed names, and
  counted as unowned under enforce. The owner decided it on 2026-10-14
  (alerting #1, option (a); README, row "Public-beta calls, round 4
  (decided 2026-10-14)"), and round 4 built it (edge #160):
  `system_read` reads with `internal: true`, pinned by the DST
  `billing_operation_counts::idle_rollup_steps_count_no_unowned_meter_event`.
  The question's other half did not hold: no read row ever counted those
  reads (`ReadUsageAccumulator::meter` drops every `_`-reserved stream's
  row), so only the counter changed. RUNBOOK row 17 now says an idle cell
  does not grow it, and the watch's two opt-in e2e tests
  (`dev.e2e.test.ts`, `drills.e2e.test.ts`) hold row 17 to never opening.
- Fixed (2026-10-08, T6): the two `sharddir` mutants (`492:28`, `653:26`)
  that differed only when the clock read exactly the holdoff deadline are
  gone: `OpenGate`'s two holdoff checks ask one
  `PrefixGate::holdoff_verdict(now)`, pinned at the deadline by
  `sharddir::open_gate_tests`.

### 14.8 Measurements to run when the machine is idle

- The 100 ms model check: one local point (`bench/k2cost/run-local.sh` with
  `WAL_GAP=100`), about 2 h.
- Throughput history: today's binary against July's and August's on the same
  shapes in a 1-CPU, 1 GB container against a local store with 40 ms latency
  (runs R1-R4), about 12 h plus 1 h of builds. The 27 MB/s of July was
  x-padded data compressed 17-30x with absorption deferred; nothing shows a
  regression for the same job.
- Layout 5, after it lands (L5, 2026-10-08), part of Q0 (README "Shared
  cells Q0"; 14.7's RSS retention), so before the first cell: one heap
  profile per arm (incompressible data reaches the RSS shed line sooner;
  the cause is not found), and a controlled single-record rerun on an idle
  host (1.25x layout 4's CPU; the codec explains 0.02-0.05 ms of the
  0.16 ms gap). No rule that skips zstd for small bodies: stored bytes are billed,
  so it would be an edge change.

### 14.9 Held cost levers

E2 (a live-read block cache for the shard log, `keep/e2-live-read-cache`) is
held because layout 5 rewrites the shard-log scan it changes. E7 (fleet reads
without LIST) is implemented: the fleet tick reads its members by name with
conditional GETs and lists only to discover (edge record #124, ratified on
2026-10-08, landing call C3; the owner accepted its edit of the R09
mechanism test on 2026-10-08, T6).

## 15. Follow-ups from edge change #248's 2d (2026-11-05)

Fable 5.1's decisions of 2026-11-05 and 2026-11-06 (`P2C-2D-DECISION-2.md`, sections 5, 6, 9 and 10). None
blocks that stack.

- **A paged run-index footer (a `LAYOUT_VERSION` bump), before any cell is sized for more than 100k
  streams per shard.** `runs_of` reads every live object's footer whole: 53 B a stream on the wire, 82 B
  decoded. The index cache keeps one up to 16 MiB decoded (about 200k streams), and two fit beside the runs to
  about 100k streams per shard (the merge window). Above that, every sealed read GETs the footer behind
  `spill::budget::footer_permit`, one at a time: slow, not OOM. A paged footer reads only the page holding the
  stream. `spill::cache_tests::a_footer_of_the_documented_stream_bound_fits_the_index_cache` pins the
  documented bound against the cache.
- **`/v1/debug/usage` renders its rows streaming or paged.** At 65,536 tracked streams one call is about 1.2M
  allocations (2.7M in the settle poll's tick) and about +129 MiB of RSS in one 2 s tick. On a loaded 1 GiB cell
  near its 400 MiB bar that crosses the 500 MiB shed line, and every project's writes are refused for the tick:
  an operator's call can shed a cell. Operator surface, not an edge change. Consumers to keep working:
  `bench/k2cost/{k2store,k2valid,scrape}.py`, which read `frame_bytes` and `absorb_backlog`. The rig leaves it
  out of its loop on large populations (`SCRAPE_USAGE_SECS=0`).
- **The usage tracker and the key cache become byte lines.** Both are count caps (65,536 rows; 13,238,344 B and
  14,873,400 B full), the same rule the seal directory now follows: a per-stream structure charges what it
  allocates. The tracker's overflow admits writes untracked, so its cap is an owner-class decision.
- **A fold need not read back the footer it wrote.** Each object's footer is fetched once at its write
  (`fold.rs` -> `fetch_footer`): one 20 ms GET a fold. The writer holds the entries it wrote.

## 16. Follow-ups from edge change #259 (2026-11-09)

A read whose shard engine stopped serving under it answers a retryable 503
(#259) on the raw and product reads, `:scan`, the SSE connect and a live
wait's tails. Three readers still answer the old way:

- **A long-poll parked on a fenced engine.** `wait_tail_measuring`
  (`src/application/read_request.rs`) selects only on the tail notifies
  and the deadline. `begin_close` wakes the handle, but the long-poll
  re-parks and answers its ordinary 204 at its cursor when `waitMs` runs
  out (at most 25 s). It is not a 500, but it is a latency gap. Option (an
  owner decision, edge-class): select on the engine's `close_tx` too and
  answer #259's 503 at once.
- **The consumer pull.** Its deliveries read through `read_merged`'s
  `String` boundary (`src/application/consumer/delivery.rs`), so a closed
  engine still answers `500 internal`. Type `read_merged`'s error, which is
  a `too_many_arguments` exception scope, and answer the consumer's
  `Opening` rendering, `503 shard_closing` (#137).
- **A forked stream's stitched read.** The free `read_stitched`
  (`src/application/read.rs`, under an `unwrap_used` contract whose path
  fingerprints cover its signature) keeps its `String` error, so a closed
  engine met while it reads an ancestor answers 500. Return
  `StorageFailure`, with the owner's row refresh for that contract.

## 17. Follow-ups from S4's shard split (2026-11-10)

- **SlateDB re-encodes a clone source's percent-encoded path** (found by package 6, 2026-11-10;
  `pkg6-s6-clone-path-encoding-2026-11-10.md` in the shared notes). A clone records each external
  DB's path with `Path::to_string()` (the percent-encoded form) and its readers turn it back with
  `Path::from`, which encodes the `%` again: `manifest/mod.rs:1648` (`external_ssts`), `clone.rs:357`
  and `:669`, `admin.rs:662` at the pinned rev 735b017. So a clone of a source whose path holds any
  character object_store encodes cannot read the source's own tables (`shards/001%25257E2/...sst
  not found`). S4 sidesteps it: an operation-born home lives at `shards/<prefix>-<home>`, which
  needs no encoding (a prefix is bits only, and the stored topology refuses any other). The fix
  itself is a fork patch, after #149: `Path::parse` (falling back to `Path::from` when it fails) at
  the four sites, a new `streams-*` pin tag measured in Streams first (the fork rule), and an
  upstream slatedb/slatedb issue. Filing that issue is public: it needs the owner's OK in chat.
- **A roll forward that is stuck holds the parent with no operator path out** (addendum 6's
  outcome B, DESIGN-DECISION-c3-incomplete-rig-2026-11-11, package 5, 2026-11-11). A claimant's
  `recover::publish` refuses `stuck: the topology is at X and 'T' at Y` when the stored topology
  is neither at `T.version - 1` nor past it. The fence answers `Hold`, every request on the parent
  meets 503 `shard_opening` until the open fails at 60 s, and then the gate's holdoff
  (`shard_moving`), and this repeats for good. It fails closed: the parent's log keeps every row.
  Since #249 amendment R4 the parent closes with its intent live after any attempted `'T'`, and no
  operation starts under a live intent, so the version moves under a pending `'T'` only by operator
  action or corruption; push 4 adds no handling (Fable's ruling). Wanted: an operator route, or a
  RUNBOOK procedure checked by a DST, that reads the parent's `'T'` and the stored topology and
  either re-bases the publish onto the current version (a fresh home CAS and children whose clones
  are still initialized) or removes `'T'` under a claim when no child exists, with the intent ended
  `RolledBack`. Until then RUNBOOK §11 ("Shard split") says how it shows and to escalate.

## 18. Follow-ups from S5, the topology policy (2026-11-10)

S5 (edge change #261, ratified with amendments by Fable 5.1 on 2026-11-10,
EDGE-261-RATIFICATION.md) left these:

- **A merge does not undo what the fleet axis asked for** (first of the scaling
  items; DESIGN-DECISION-convergence-cpu-loop-2026-11-11.md "Follow-up", decided
  in shape, after push 4, its own commit and its own #261 amendment). A cell
  needing `shards + 1` instances for CPU while its leaves are append-quiet
  splits on the fleet axis, its quiet children merge after the reversal age, and
  the same demand splits again: at defaults one split and one merge per 12 h
  10 min. The planner publishes `shards_wanted` through `Standing` only (the
  split demand's maximum recomputed at `scale_in_util`, within `at.max`, before
  the shards clamp); the policy's `View` carries it, and a pair is quiet only
  while `shards_wanted < view.leaves.len()`. The two divisors are the
  hysteresis. Red: a policy unit test (a leaf-quiet pair with
  `shards_wanted == leaves` never merges, with `leaves - 1` merges after the
  sustain) and a planner pin.
- **The co-location still counts `M`**
  (DESIGN-DECISION-merge-instance-full-2026-11-15.md §6, follow-up 1). The merge
  itself no longer needs room for `M` (#251 R5, which settled the old "a merge
  refused `instance_full` holds `steady`" item), but the co-location's target
  does: `+2` for the holder of a half, `+3` for another instance. At
  `FLEET_MAX` with every instance within one of its ceiling, a pair split across
  instances never merges. Decide whether the co-location's room drops `M` too
  (TLA-048's `Room2`, #261 B1's numbers).
- **Scale-in has no floor from the shard ceiling**
  (DESIGN-DECISION-merge-instance-full-2026-11-15.md §6, follow-up 2). Ownership
  at rest can pass `SHARDS_PER_INSTANCE_MAX` (PR #152's convergence run held
  four leaves on one instance at a ceiling of three). With #251 R5 this no
  longer blocks convergence. Decide what the ceiling means for ownership when
  the RSS half of `instance_full` lands.
- **Which beat the planner read for the convergence DST's late grow**
  (DESIGN-DECISION-converge-budget-2026-11-11.md, Open; after push 4). In green3
  (`s5/conv/final-a-075127`) the count went 3→4 at 230 s, with every beat's
  `split_refused` already null: one transient instance per split, as #261 allows,
  but it made count balance part `00` and `01` and cost the first merge a settle
  and a co-location. Find which beat the planner read (a planner-tick trace of a
  run that shows it), and whether the ask was stale.
- **A co-location gives the pair to the lower ordinal of actor and partner**
  (DESIGN-DECISION-converge-budget-2026-11-11.md §2c; #261 Note B1-a). Of the
  actor and the partner, both with room, the lower ordinal takes the pair: either
  choice moves exactly one shard, and the lower ordinal outlives the higher, so a
  scale-in does not drain the pair's new home (the convergence DST's green3 repeat,
  streams-2 over streams-4). Count balance and return-home are unaffected. The unit
  pin "the actor when it has room" changes, so it is an edge note on #261 B1. While
  there, `colocation_target`'s "others" tier sorts by `id` as a string
  (`streams-10` before `streams-2`): sort by ordinal.
- **A shrink floor in the gate** (DESIGN-DECISION-grow-shrink-gap-2026-11-11.md §2,
  rejected for push 4). A `SCALE_IN_SECS` under about 30 s shrinks on a view older
  than its window (#261 Note B2-a). Decide a floor in `hysteresis::Gate` (a clamp
  beside `GROW_FLOOR_MS`, not a boot refusal); `dst/tests/fleet_desired.rs` runs
  at 0 in two places. An edge change on #260 H3.
- **The heartbeat's open of a live intent's sources is not raced against its cancel**
  (DESIGN-DECISION-c3-incomplete-rig-2026-11-11 Addendum 2; push 4 raced only the stale-override
  prune). `fleet::heartbeat::run` awaits `open_unopened_sources` bare. Each `open_or_wait` carries
  a 1 s patience and an intent names at most two sources, so it delays the heartbeat's cancel by at
  most 2 s, inside the 4 s shutdown deadline, and dropping it later is safe (the single-flight open
  runs in its own task). Guard it like its neighbours when the heartbeat is next touched, with its
  own red (an open held at shutdown).
- **A merge half's waiting open answers 503, not 500, on `not_a_leaf`** (#251
  R3-d-1). C3's refusal reaches a request waiting on the open as a failed open
  (a strike, `health.failed`, `500 shard_open_failed`). The retryable form is one
  typed "retry, no strike" outcome from the opener, inside `OpenGate::get_or_open`,
  whose exception-growth row is frozen: Fable decides the row.
- **Q5's 30 s shard-log poll is blocked by flush liveness.** The shard logs'
  manifest poll (`MANIFEST_POLL_MS`, read only by
  `config::validation::shard_settings`) is also how the memtable flusher
  learns compaction freed L0 slots: 60 s polls produced 14 s flush stalls, and
  5 s was refused (RUNBOOK.md's `MANIFEST_POLL_MS` row, docs/TIGRIS-404-COST.md
  "Manifest 2000 ms"). Q5's condition holds for fencing:
  `config::shard_poll_tests::a_fenced_shard_logs_next_write_fails_at_once_under_a_30_s_poll`
  pins it. The default stays 2,000 (the lead's decision, 2026-11-10; Q5's own
  "no change" clause). Options:
  - preferred: a fork patch letting the in-process compactor wake the writer,
    so the poll no longer carries flush liveness;
  - a measured loaded-shard A/B at 2 s vs 30 s: flush stalls and append p99
    under L0 pressure, in a `meas-` leg.
- **The predicted-exhaustion emergency** (rev 4 §4.3's second emergency
  clause) waits for stage 2's evidence; the policy has the 90 % / 45 s line
  only.
- **An `actor_full` name for a split whose actor is full while a peer has
  room** (EDGE-261-RATIFICATION §2): today it asks for an instance, bounded by
  rule 4's + 1; S6's placement work can name it and move a shard instead.
- **One settle, one value** (DESIGN-DECISION-settle-scalein-2026-11-10.md, after
  #261 amendment B2). S4's `ops::fleet_settled` waits a fixed
  `FLEET_SETTLE_MS` (60 s), documented as `SHARD_TOPOLOGY_COOLDOWN_SECS`, while
  the policy's gate reads the configured cooldown: one knob, two values (a DST
  sets the knob to 1 and S4 still waits 60). The stricter wins, so it is
  harmless, but it should be one source. It changes the operator split and
  merge routes' wait, so it is its own edge change.

## 19. Follow-ups from S6, the merge (2026-11-10)

- **Why SlateDB refuses a seeded clone with "invalid clock tick"** (found by package 6,
  2026-11-10; `pkg6-merge-flakes-diagnosis-2026-11-10.md` in the shared notes; **root cause
  confirmed 2026-12-07** on pinned `prisma/slatedb` `0c76379`).
  - **The failure:** a merge's clone of `M` is refused with `invalid clock tick, must be
    monotonic. last_tick=…389, next_tick=…388`, which is the fork's `l0_ulid_cutoff`
    manifest invariant (`slatedb/src/manifest/invariants.rs:52-84`). It was seen 1 time in 12
    under load, in
    `topology_policy::a_merge_whose_actor_died_while_preparing_is_rolled_back_with_no_request`.
    The operation rolls back, which is safe.
  - **Since push 4:** `topology::clone::seeded` builds a clone refused this way again,
    within 1 s, for splits and merges. That retry is defensive and recovers from a 1 ms
    overshoot once the wall clock catches up.
  - **Confirmed double root cause in `prisma/slatedb` (`0c76379`):**
    1. `write_seed` (`slatedb/src/clone.rs:195`) mints the seed L0 SST ULID directly from
       `rand.rng().gen_ulid(system_clock.as_ref())` without clamping to
       `core.max_l0_ulid_timestamp_across_trees()`. When `clone_manifest.update(dirty)`
       (`slatedb/src/clone.rs:157`) runs `l0_ulid_cutoff`, any source DB whose
       `MonotonicClock` had advanced even 1 ms ahead of `SystemClock::now()` (burst L0
       flushes within the same millisecond or minor wall-clock step) leaves
       `sst_id.timestamp_ms() < watermark.timestamp_ms()` and fails with
       `InvalidClockTick { last_tick, next_tick }`.
    2. `Admin::create_clone_builder_from_source` (`slatedb/src/admin.rs:845-855`) constructs
       `CloneBuilder::new(...)` and forwards `.with_wal_admin(...)` but **never forwards
       `self.system_clock`**, leaving `CloneBuilder.system_clock` as `None` (which falls back
       to `DefaultSystemClock::new()`). That silently blinded
       `src/dst/tests/topology_clone_clock.rs` (its lagging `300 ms` / `5 s` clock on
       `AdminBuilder` never reached `write_seed`), which is why earlier investigation falsely
       ruled out the seed table's ULID.
  - **Fixed 2026-12-08 (`prisma/slatedb` patch 15, tag `streams-20261208-d53f98f`, rev `d53f98f`):**
    landed both fixes in `prisma/slatedb` (`write_seed` clamps its minted ULID timestamp to
    `core.max_l0_ulid_timestamp_across_trees()`; `Admin::create_clone_builder_from_source`
    forwards `self.system_clock` to `CloneBuilder`, tested red-first by
    `clone::tests::should_clamp_seed_ulid_when_clock_lags_and_forward_admin_clock`), bumped the
    pin in `Cargo.toml`/`Cargo.lock`, and widened `src/dst/tests/topology_clone_clock.rs` `LAG`
    to `3_000 ms` (3× `SKEW_BUDGET`, so retry cannot mask an unclamped seed ULID).
    `topology::clone::seeded` remains as defense-in-depth.
  - Nothing is filed upstream without the owner's OK in chat.
- **Collection passes that straddle a split's or a merge's `prepare`** (Fable 5.2,
  `DESIGN-DECISION-c3-incomplete-rig-2026-11-11.md` Addendum 8 §5; package 6). `prepare` stands
  collection down with a plain flag (`Gate::set_collection_off`) and no handshake, so a pass
  that read the flag just before goes on past it: `log_releases` can PUT a release log after
  the clone (harmless: a log names its own holder, `rel/<holder>/`, and a child is another
  holder), and an orphan sweep or a clean pass can run across the checkpoint. Addendum 8 judges
  it safe by code, on three things already in push 4: the checkpoint under the exclusive gate,
  the orphan sweep's in-flight and age rule, and the source's final flag. Two checks are left:
  - a DST that holds an orphan sweep and a clean pass in flight across `prepare` and asserts
    that every object a child's rows name still exists after the publish;
  - whether a prepared reference list that names an object a pre-quiesce clean batch then
    zeroed keeps that object from the lineage sweep for good: a storage leak, not a loss, and
    not verified.
- **A merge's publication is learnt tick by tick, so a client's three replays can all meet
  members that have not read it yet** (GATE-DECISION-s22-join-2026-11-20 Addendum 7, the
  co-location commit's C3 DST). Each instance installs the merged topology at its own tick. For
  that while, an append to the merged leaf can be sent to the old owner's view three times over
  and end `409 not_ring_owner`: retryable, and nothing written. The leg on bd9cfcc8d saw one such
  append on each half's stream, out of 959 replays.
  - `topology_colocation_load::a_colocation_move_does_not_fence_its_writer` bounds this: only that
    409, at most 1 % of the appends sent, and no replay path that visits a member twice.
  - **Open question:** should #250's forward, which learns a newer topology where it is seen, also
    cover this case, so that a member that has read the publish answers for one that has not?
- **A forwarder that has just learnt it owns the stream could resolve again and serve it**
  (GATE-DECISION-s22-join-2026-11-20 Addendum 9 (2)). Today, F6's relayed-409 refresh makes the
  forwarder read the overrides it does not hold. It then answers a `409` naming itself, and the
  client's replay is served there: one extra hop, about 16 ms in C3's trace.
  - It could serve the request itself, as the peer read hop already does for reads (A1 to A3).
  - An edge change when built; not now.

## 20. Follow-ups from edge change #260 (2026-11-09)

The fleet count's hysteresis (#260) is ratified; its field acceptance,
package 2's D ramp on a rig that applies both directions at its poll, has
not run (EDGE-260-RATIFICATION.md §5).

- **Queue and live-wait responses toward the fleet's load.** A member's
  `rps` (the rate of `admission.fleet_ops`) counts successful answers from
  the raw `/v1/stream/{name}` entry and the product `/v1/streams/{*name}`
  entry only (`AdmissionController::note_fleet_response`). The queue
  routes (`product::queues::routes()`) and the `live:wait` routes
  (`product::live_wait::routes()`) are separate routers merged beside them
  in `src/http.rs` and call nothing, so a queue-heavy cell reads a low
  `rps`, and the planner's `rps >= 5` gates keep a loaded queue member's
  ack and store-read p50 and its CPU out of the plan. One small behaviour:
  count their successful answers too (red first, a queue DST like
  `a_product_surface_request_counts_toward_the_fleets_load`), an operator
  edge line.

## 21. Follow-ups from edge change #264 (2026-11-16)

A product `409 not_stream_owner` carries `Retry-After: 1` and the SDK
sends it again within its four attempts (#264, GATE-DECISION-f4-edge-264
A5). Two older gaps it does not close, each waiting for its own ruling:

- **A settle across two owners never answers 200.** `settle`
  (`src/application/consumer/delivery.rs`, around line 516) groups its
  tokens per segment and resolves each segment's engine inside the loop.
  When a stream's segments sit on shards of two owners, this instance
  applies its own segments' tokens and then answers the other segment's
  `NotOwner` as `409 not_stream_owner`; the owner the request reaches next
  does the same with its part. Every attempt is refused although each
  owner applied what it owns, and the answer's `acked`/`retried` counts
  never sum (a resent token already settled counts `stale`, so nothing is
  applied twice). Option: settle the owned segments, forward or report the
  rest per segment, and answer `200` with the counts of all of them.
- **The SDK does not follow `Streams-Replay-To`.** It resends a refused
  request to the same base URL, so the resend reaches the owner only if
  the router (Compute's edge, the rig's nginx) or the server's own forward
  takes it there. The server forwards `/v1/stream*` routes only, so a
  queue request to a non-owner is refused on every attempt unless the
  router pins it. Option: the SDK pins the resend to the named owner
  (`Compute-Instance`, where the edge honours it), or the server forwards
  queue routes too. Ask Habanero whether Compute's edge follows
  `Streams-Replay-To` first (meas149-reshaping, (d)).

## 22. Follow-ups from F6, a planned move hands off giver first (2026-11-17)

- **A ring change at scale-out moves served shards with no handoff**
  (GATE-DECISION-f6-addendum-2026-11-17, item 4; not in F6's first code). A
  scale-out (the desired count grows) gives the new member the shards the new
  ring assigns it, with no override: each holder yields at its next tick, once
  its view names the new member, and the new member's first routed request
  opens the shard, which can fence the holder's live writer (its in-flight
  appends answered `outcome_unknown`). The 10,000 rerun did not show it (F2
  pins both children on the actor, and it had one scale-out), but every
  scale-out towards 100,000 can.
  - Direction (Fable, Q2): a ring change becomes handoffs. Each holder pins the
    shards the new ring would take from it (an override naming itself) before
    the new member counts as active, and return-home then moves them giver
    first. Its own addendum states how the pin is ordered against the member's
    first view, and what a holder that is dark at that moment does.
  - Red first: `dst::dst_tests::fleet_handoff::a_scale_out_moves_its_shards_without_fencing`.
    Expected failure today: the holder's engine of a moved shard closes
    `Fenced`, and its in-flight appends answer raw `503 shard_moving` (product
    `outcome_unknown`).
  - The full #149 rerun needs it, unless M's leg and the DST both show no fence
    at scale-out (Q4).
  - Scale-in is the same class (the drain addendum, 2026-11-18, G8): a member a
    lower desired count removes from the ring is not drained by `fleet::drain`
    (a planned drain hands off first since F6), so its shards still move by
    ring and fence until this item lands. The peer-side rule the drain
    addendum refused for the drain (peers honour a draining or leaving
    member's own entries until it holds nothing, its direction 3) belongs here.
    Its DST beside the scale-out one:
    `dst::dst_tests::fleet_handoff::a_scale_in_moves_its_shards_without_fencing`.

- **A planned move holds an append about 1 s on a 20 ms store, at most `HOLD`; the fork's build
  item is what shortens it** (GATE-DECISION-f6-prep-rows-rev2-2026-11-17, "Addendum: idle
  bound", I4; GATE-DECISION-open-cost-2026-11-17, the fork item: `build_ms` at most 250 ms on the
  20 ms store, its own track, owned by whoever holds the fork pin). Measured on the two loaded
  DSTs (F6's committed tree):

  | phase | line | measured max | share of the line |
  |---|---|---|---|
  | park to release | 0.6 s | 228 ms | 38% |
  | release to first ack, idle and hogged | 0.9 s | 855 ms | 95% |
  | park to first ack (open-cost condition 2) | 1.5 s | about 1.08 s | 72% |
  | park to first ack, the suite's assertion | `HOLD`, 2 s | about 1.08 s | 54% |

  - Release to first ack is the target's open (0.50 s build, the writer fence included) plus
    0.40 s for the rest. Its 0.9 s line is a tripwire for legs and the stress pass, not a suite
    assertion. **When the fork item lands, the line becomes 0.65 s in the same commit that moves
    the pin.**
  - No target is warmed ahead of a move (refused for good in the idle-bound addendum); rev 3
    reopens only on evidence that identity plus index exceed 0.4 s on a flushed shard with fix 1.
  - A leg that sees any move over 0.9 / 0.6 / 1.5 s, `handoff_fenced` above 0, or a shed in a
    move's seconds brings the numbers back to the owner.
  - **Latest measurement (2026-11-22, `store_first_creates::a_cold_engines_first_commits_by_task`,
    Addendum 15 of GATE-DECISION-s22-join-2026-11-20):** a lazily opened leaf on a 20 ms store
    under 700 requests at once answered them at p50 808 ms. The SlateDB open was about 540 ms of
    it (67%), and one task made 18 manifest-class round trips in series (398 ms) beside the WAL
    replay. The maintenance load took about 130 ms, the first group's cold loads about 110 ms and
    the WAL PUT about 22 ms. The fork's build item is that serial manifest chain.

## 23. Follow-ups from fix D, a split child's first seal lands under its born home's root (2026-11-19)

- **The post-open check compares the placement, not the path**
  (GATE-DECISION-bornhome-review-2026-11-19, "Follow-up (ordered, not blocking)").
  `refuse_misplaced` (`src/topology/fence.rs`) should require that the engine was built placed at
  `path` (a private accessor in `src/shard/layout.rs`, for example `placed_at(&str) -> bool` over
  `place.log`), so a lost scope fails every open, initial homes included, and the e2e run then
  proves the production opener. The two pre-built openers in `src/shard/task_lifecycle_tests.rs`
  must then build inside their futures.
  - Why it matters (the ruling's correction to its condition 8): the check today is
    `engine.log_path() == path`, and an engine built outside the scope answers the static path,
    which is the path asked for when the home is an initial one. So the e2e run, which opens only
    initial homes and does no split, does not prove that `bootstrap::run`'s opener builds its
    engine inside the scope; that rests on reading `bootstrap.rs` alone. If the production opener
    ever lost the scope, initial homes would keep serving and the first split's children would be
    refused at open, after the split published: loud but late.
  - Cost: it edits `fence.rs`, which stales TLA-045 and TLA-048 (about 36 min), so it rides with
    the next change that already touches `fence.rs`.

## 24. Follow-ups from the convergence DST's grow budget (2026-11-19)

GATE-DECISION-convergence-grow-budget-2026-11-19 (Fable, under the owner's delegation): the
convergence DST's grow deadline is derived from its waits (340 s). Its follow-ups:

- **A per-leaf override cooldown (option (c), a product and edge candidate, outside F6).**
  - S4's settle (`topology::ops::settled`) and the policy's `override_recent` (`policy.rs`,
    `gate`) both hold on the fleet's youngest override, not on the leaf's own. So every override
    any instance stamps (a born child's, a room move's) holds every split in the cell for the move
    cooldown (60 s), and a cell grows one topology step a minute.
  - In the convergence DST, 1 -> 4 leaves takes three serial 60 s cooldowns: 290-296 s idle.
  - A cooldown per leaf (an override holds only its own prefix's operations, and its parent's
    or children's where they overlap) would let independent leaves split in parallel.
  - It changes who may split when, so it is an edge change for the owner.
  - Every DST budget derived from the serial chain (`grow_budget`, `converge_budget`) is
    re-derived with it.
- **The handoff's flush bounds are missed on an idle host (measure, then decide).**
  - In the room rig (`topology_colocation::a_split_refused_for_room_*`), the giver-first
    handoff's unparked flush (`PRE_FLUSH`, 2 s) ran out at exactly 2.0 s, and then the flush
    under the park (`FLUSH`, 300 ms) missed: `handoff: missed its bound; nothing held`. That
    happened 2 and 3 times in `room-new-idle-{1,2}.log` (`~/.streams-k2/analysis/f6/or`), at
    both 735a638bb and 9cd0f2dc3.
  - Each miss returns `NotStarted`, and the policy retries on its next pass (edge #266), which
    costs 10 s in production.
  - Measure the miss rate and the memtable flush's time on the rig's store and in the field,
    then decide whether the 2 s / 300 ms bounds fit (and why a memtable flush on an in-memory
    store takes over 2 s), before any bound changes.
  - The count-balance DST (`fleet_handoff::a_count_balance_move_does_not_fence_its_writer`,
    GATE-DECISION-s22-3b-step4-2026-11-21 Addendum 4 (b); 5 runs 2026-11-20, a 20 ms store,
    steady appenders): every attempt, the successful one included, spent the unparked flush's
    whole 2 s; an attempt ended `NotStarted` (2.30 s) when the flush under the park missed its
    300 ms, and `Moved` (2.22 s) when it fit (86-111 ms). Misses followed the host's load:
    three at a load of 7 to 12, one at 5 to 6, six (the 30 s bound) at the gate's 8.4. Each costs
    a 4.3 s cycle and parks the shard's writers for up to half a second for nothing.
  - Every leg reports each `missed its bound` line with its member's CPU in that second. Come
    back to the ruling if a leg shows a move `NotStarted` at `step=flush` three times running on
    one shard, or a shard left on a member over 80% CPU for 30 s by such misses.
  - Measured next, without load: whether the unparked flush returns under steady appends and
    after how long, and the parked flush's delta with a pre-flush of 0, 200 ms and 2 s (Addendum 4
    (a)); D3 is re-ruled on them, which also sets 3b's `PRE_FLUSH`.
  - **The flush under the park misses even after the unparked flush finished**
    (GATE-DECISION-s22-join-2026-11-20 Addendum 28; #181's one CI red, run 45041068006,
    `fleet_handoff::a_returned_child_moves_without_fencing_its_writer`, "a child returns home").
    Package 6's 40 traces (`~/.streams-k2/analysis/pr181-returned-child/`): 45 lines "missed its
    bound", every one `step=flush` (base 25, tip 20). Paired with the unparked flush before each:

    | unparked flush (step 0) | parked flush missed | moved |
    |---|---|---|
    | did not finish in 2 s | 18 | 1 |
    | finished | 27 | 39 |

    (The pairing is by log order across leaves; treat it as approximate.)
    - With the unparked flush finished, the flush under the park still missed 300 ms in about 4
      of 10 tries, on a 20 ms store, with two appenders a stream. A planned move then starts at
      the second or third tick. One return took 25.9 s on an idle machine.
    - A join's returns, count balance and co-location all go through this step; a wave of them
      under real append load stretches by the miss rate, and a pin stands meanwhile (Addendum
      25). For an evacuable request the same miss is `Evacuate`, which fences. On a drain every
      miss spends the 32 s handoff phase, past which the drainer evacuates: the path to a fenced
      writer on scale-in, under a no-shed bar.
    - It joins D3's open re-ruling (above; the 3b ruling, Addendum 4). Missing, from package 1, by
      hook and not by wall clock: where a parked flush that follows a finished unparked one spends
      its time (WAL flush, memtable to L0, manifest write), and its distribution at 20 ms an op.
      No bound is changed before that figure: raising `FLUSH` moves the 0.6 s park-to-release
      line and spends the hold Addendum 26 gave to the commit.
    - Not a hold on the join's build or push: a reading its scouting leg makes. Package 6 counts
      from the leg's logs, by member and step, "missed its bound" lines, `Moved`, `Kept`,
      `Evacuate`, and first attempt to `Moved` for each move
      (`analysis/tuning-2026-11-03/handoff-attempts.py`). Come back from the leg if misses at
      `step=flush` exceed one for every two `Moved` over a step, any planned move takes over 30 s
      from its first attempt to `Moved`, or any `Evacuate` with `step=flush` or `step=park` on a
      scale-in, or a drain reaches its 32 s phase bound.
    - The handoff DSTs' `MoveWait` counts the moves that did not start apart (a line of 8, the
      last one's step named; Addendum 28 §2), with 30 s the backstop. A second CI red of this
      shape is evidence for this item, not a rerun.

## 25. Follow-ups from the stream-count seed (2026-11-19)

GATE-DECISION-meas-full-forward-wedge-2026-11-19, Addenda 2 and 5 (Fable, under the owner's
delegation): the seed counts every descriptor not tombstoned (edge change #268), which is what
`release_stream` frees. Its follow-up:

- **A raw create in a seeded project does not count (fix: a raw create in a seeded project
  counts).**
  - Only a product create reserves a `max_streams` slot (`creation/product.rs`); the raw
    create path (`creation/raw.rs`, `claim.rs`, half-built descriptors included) never does.
  - Every terminal hard delete calls `release_stream` (`creation/deletion.rs`), whatever made
    the stream. So a raw stream created after the project's count was seeded lowers the count
    by one when it is deleted, and the count drifts below the catalog until the next restart.
  - The raw surface is an operator's (the deployment tenant), so customer projects rarely meet
    it; the boot seed already counts raw streams.


## 26. Follow-ups from the store count bound (2026-11-20)

GATE-DECISION-meas-full-forward-wedge-2026-11-19, Addenda 17 and 19 (Fable, under the owner's
delegation): one instance holds at most 320 store requests in flight (`store_timing::count_gate`:
256 general permits shared by SST transfers and every other request, 64 of their own for the WAL,
the manifest and the fleet); `a_store_from_store_for_waits_for_its_runtimes_count_bound` pins that
the server's stores pass through it. Its follow-ups:

- **A split's topology requests in the reserved class (a lever, built only on evidence).**
  - A split's topology requests are class 4, so they share the general pool with a pile's
    descriptor revalidations. In `split_pause_with_a_pile_in_flight` a pile of 2,500 filling
    the general pool lengthened the pause from 651 and 653 ms to 700 and 740 ms (+49, +87 ms).
  - Moving `topology/` objects into the reserved class would take them out of that queue. It
    is not built: come back to Fable if a leg shows a split pause of 900 ms or more in a second
    in which the general pool waited.
- **The gate's waits are not observable in production.** `/v1/debug/store` reports the bulk
  gate (`bulk_gate`), not the count bound's pools; a scouting leg on the fix sees their effect
  only through store connections and latency.

## 27. Follow-ups from the split's barrier waits (2026-11-20)

GATE-DECISION-meas-full-forward-wedge-2026-11-19, Addenda 25 and 28 (Fable, under the owner's
delegation):

- **A queue operation held at a split's barrier is refused, not rerouted (after the leave; an edge
  change when built).**
  - A split's barrier reroutes only appends to the child engine this instance owns
    (`commit_and_park`). Every other held operation is rejected `Splitting`, and a native queue
    operation's reply is dropped (`CommitTransaction::reject_op`, its `_` arm). So a queue send,
    claim or settle that meets a split's pause is answered `503 queue_unavailable`, retryable,
    with nothing stored.
  - This is not a shed: admission never refuses it, and nothing is lost. But it is one refusal a
    client sees per such operation per split.
  - The DST `parked_waits::a_queues_sends_parked_at_a_splits_barrier_leave_the_write_gate` pins
    today's answer exactly: each send is `201` with its message stored once, or
    `503 queue_unavailable` with nothing stored. The reroute's commit turns it into every send
    `201`, with its edge record.

## 28. Follow-ups from the write gate's burst count (2026-11-20)

- **The cell's effective quotas have no type of their own** (GATE-DECISION-meas-full-forward-wedge-2026-11-19,
  Addendum 29). `ProjectQuotas` is one type for what a feed states and for what the cell holds a
  project to, so `QuotaRegistry::park_share` can be handed a feed's quotas unclamped (a request
  weight of 8 on a cell shared eight ways, which the cell holds as 7): #272's burst DST did, and its
  own fair-shed judgement then disagreed with the gate's. It is safe today only because
  `CellCeiling::effective` clamps the feed when it loads (`auth/ceiling.rs`). The item: give the
  cell's effective quotas their own type, made only by `CellCeiling::effective`, and have
  `park_share`, project admission and the gates take that type. Its first step is listing every
  constructor of a principal.

## 29. Follow-ups from the fleet settle following the topology cooldown (2026-11-21)

- **"The fleet has settled" is a clock** (GATE-DECISION-s22-join-2026-11-20, Addendum 5). A split or a
  merge waits until the fleet's published count is `SHARD_TOPOLOGY_COOLDOWN_SECS` old
  (`topology::ops::settle_ms`), a stand-in for "the new member is listed". After §22's join it could
  be read from the membership document instead: the count's members live in it, so the topology
  waits exactly as long as the fleet needs and no longer.

## 30. Follow-ups from the merge's pause, measured (2026-11-21)

- **The merge's open is not warmed** (GATE-DECISION-s22-join-2026-11-20, Addendum 10). At 2,500
  streams on a store 20 ms away (`dst_tests::merge_pause`) a merge pauses about 0.8 s, half a second
  of it its clones and most of the rest the merged leaf's open, and a paced writer's longest gap
  between acks is 1.55 s: 0.45 s under `HOLD`, at about the largest pair the merge line admitted at
  `HANDLE_MAX_RESIDENT = 8,192`. Re-measured on 2026-12-16 for edge change #294 (`HANDLE_MAX_RESIDENT
  = 16,384`, 25% merge line = 4,096 handles, 3 release runs at `7ba84d6e`, Linux x86_64 32-vCPU
  dev host, idle; not directly comparable to the 2026-11-21 M1 row): pause 571–573 ms, start
  to publish 1,565–1,568 ms, clones 403–404 ms, open 662–666 ms, checkpoints 145–148 ms, writers'
  longest gap 1.32 s (`0.68 s` under `HOLD`), 252/252 writes `204`. The split had its log reads (F5)
  and its warmed tails (fix 2); the merge has neither. Any further raise of `SHARD_MERGE_LINE_PCT`
  or `HANDLE_MAX_RESIDENT` is re-measured with `merge_pause` first.

## 31. Follow-ups from the merge's lists and the scout's opens (2026-11-22)

- **The folds' and gc's scans read at SlateDB's defaults** (GATE-DECISION-s22-join-2026-11-20,
  Addendum 14). `seal::fold`'s `scan_unfolded` (the directory and `'O'` prefixes) and the other
  `scan_prefix(.., ..)` sites under `shard/seal/` (`gc`, `purge`, `release`, `open`) fetch one
  4 KiB block a GET, one at a time and uncached, as the merge's sentinel scans did before
  `sentinel_scan_opts`. Off the pause they hold no writer, but they cost the same per block: they
  are the 19 s of the scout's merge `0` `prepare` that is not its lists (59.4 s against 40.4 s), a
  merge that starts a minute late. Each such site moves to read-ahead and concurrent fetches with
  its own count test, as F5's and the merge's did.
- **A merge's `prepare` passes 64 GETs at the 40,000 step's sizes** (Addendum 20). With the
  sentinel scans' read-ahead, halves of sealed streams, cold, 20 ms away, make 77 `prepare` GETs
  and 11 `lists` GETs (131 ms) at 20,000 sealed streams, and 165 and 18 (196 ms) at 40,000; the
  pause is 818 and 895 ms (`merge_pause`'s header). `lists`, on the pause, is within its bound
  (64 GETs, under 250 ms), so nothing more is owed for it. `prepare` still grows with the halves'
  tables, but it runs before the park and holds no writer: it delays the merge's start, as the
  folds' scans above do, and no write waits on it.
- **Every request pays one conditional descriptor GET once its 5 s entry lapses** (Addendum 15).
  On the scout that is 700 to 1,140 a second on each instance in steady state (1,085,168 answers of
  `304` over the leg); at an hourly touch every touch is such a read. It is not billed as a `200`,
  but it is a store round trip on the request path of every write. Not for #149.

## 32. Follow-ups from confirm-94c92b22c, the combined L5 leg (2026-12-03)

- **The Retired-verdict open loop** (the lead's verdict L6 on GATE-DECISION-s22-join-2026-11-20).
  A request for a merged-away shard is held 10 s and answered `503`. In the drain of
  confirm-94c92b22c, the merge of `01` published on streams-3 at 04:16:24.10 and retired `010`
  and `011` (topology version 6). At 04:16:24.50, streams-4 opened `010` for a request
  (`open_reason="request"`). Its fence read answered
  `a split holds the open shard=010 verdict=Retired` once a second, 59 times, until 04:17:24.68,
  and the engine terminated at 04:17:25.87. Three requests (GET ramp-100, POST ramp-101, GET
  ramp-102) waited the full 10 s and got `503`; their retries succeeded in 0.07-0.2 s on other
  members, and the read-back lost nothing. The loop predates the L5 stack: ramp-20261201T125012Z
  has the same 59 reads and one 10 s `503`. A Retired verdict is final, unlike a split's hold:
  the open should re-read the topology and redirect the request to the merged leaf's owner, not
  wait as if a split held it. Pin it with a DST that opens a merged-away leaf on a member with a
  stale topology and asserts the request is answered by the product's owner within one fence read.
- **The 2.5x post-publish burst at a split** (verdict L6; A159 (d)). At 40k, streams-3's split of
  leaf `1` published at 04:02:55.12 (pause 868 ms). Between 04:02:55.1 and 04:02:55.5, 632 requests
  arrived at streams-3: 1,642 a second, against 651 a second before the split. They stayed in
  flight for p50 465 ms (max 777 ms) behind the paced release (`split_released` shard 10,
  `headroom_waits=165`). At the 26 `shed_by.inflight` sheds, 574 requests were in flight, and
  only 24-70 of them were appends held across the pause; before the split the member held 61-109.
  The rig's driver is open-loop by design (`bench/ramp/ramp.py`), so the burst means requests
  were buffered somewhere upstream of the router during the pause, but where has not been
  established. Find where (driver, router keepalive, client connection pool), then decide whether
  the paced release should count that backlog toward its headroom. Option 5 (the L5 write-up in
  `pkg6-70k-handoff-2026-12-03.md`) stays deferred until a leg shows a hot shard's moves missing
  on a saturated giver.
- **The overrides' entries are walked in a random order** (the lead, 2026-12-03, from the fixup
  for PR #209's `fleet_moves` survivors). `Overrides.entries` is a `std::collections::HashMap`
  (`src/fleet.rs`), so `Tick::returns` and every other pass that walks it decide in an order
  random per process. Both orders are correct today: of two returns that would together open a
  gap of two, whichever the pass judges first goes and the other is held as `spread`. But a DST
  run is not reproducible, and two members' planners can choose differently from one document.
  The candidate fix is a `BTreeMap`, or a sorted walk where order decides. First measure what it
  changes (formal receipts, the wire form of `fleet/overrides.json`), and land it on its own.

## 33. Follow-ups from the lead's ruling L8, the 40k capacity case (2026-12-03)

- **Chunk and run-index cache sizing** (the lead's ruling L8 on GATE-DECISION-s22-join-2026-11-20,
  from pkg1-40k-burst, pkg1-40k-reads and pkg1-chunk-cache). The 40k sheds were accepted as
  admission control under a synthetic post-publish burst. The cap filled because the rig's
  deferred reads (append, then read) arrived at once at publish and ran slowly (p50 473 ms) on a
  saturated `GENERAL_PERMITS` = 256 pool. Behind them, the chunk cache (`CHUNK_CACHE_BYTES`,
  8 MiB, `src/spill/cache.rs`) hits 0% on the rig's once-a-minute re-read, whose working set is
  51-55 MiB per member. At 64 MiB or more:
  - it hits 85%;
  - GETs per read fall from 11.3 to 5.5;
  - it saves about $2.86 per million reads;
  - each member's RSS grows by about 56 MiB.

  The chunk cache alone leaves no margin under the cap (peak 396-538 in flight against 512), so
  the item also adds a run-index cache (about 343 with both). Judge the sizes against the RSS line
  (with the item "The scaler and admission count the chunk cache's evictable bytes as committed
  memory", section 10) and a 40k leg's peak in-flight. The performance acceptance stays the
  owner's, as a cache-policy change. Fold in the post-publish burst question from section 32: why
  the driver arrives at 2.5x its steady rate after a publish.

## 34. Follow-ups from the room DST's merge race (2026-12-03)

- **A room-moved parent's children may go back to the ring home** (the lead's ruling on the room
  DST race, 2026-12-03). After a room move's split, return-home or count balance may move a child
  back to its ring home (`streams-1`) while the room move's reason still holds. Decide whether a
  child of a room-moved parent inherits the parent's placement hold. Seen once, in the race count
  on 8b9ff48f8 (L5 run 7 of `a_split_refused_for_room_moves_its_shard_to_an_instance_with_room`,
  with the test's old 20 s merge sustain):
  - the leaves were [00, 01, 1] at 52033 ms;
  - at 72048 ms the entry of `00` was dropped, so `00` went back to its ring home;
  - the test then found `00` on `streams-1`.
  The trail records entries and topology decisions, not which pass moved `00` or why, so
  return-home and count balance are both open. The test now never merges (its fix), so it no
  longer reaches this path.

## 35. Follow-ups from the lead's ruling L12, the 40k double move (2026-12-04)

The ruling built the tie rule (C: a return lands no leaf on a home that would then hold more
than the giver keeps) and count balance's premise re-check at its commit (B). On
record-72a4c7392's 40k settle, shard `1` moved four times in 27 s, and the receiver of the
second move went to 3/4 of the keyspace on one vCPU. C and B prevent that sequence. These are
the items it left:

- **A, the arrival hold for return-home.** Return-home holds a leaf for one move cooldown after
  it arrives here. This is count balance's rule (Addendum 148 §3, `count_balance::arrivals`),
  shared through `Standing` so the tick and count balance read one record. In the leg it cuts
  five moves to three: `1` stays on its receiver until about 22 s, count balance moves `01`
  (warm, smaller) to the joiner, and then return-home holds `1` as `over_share`. It also covers
  a re-move after a legitimate, count-improving arrival, which C does not. About 40 lines; it
  stales TLA-049 (`moves.rs`). The lead's call when opened.
- **d2, a load-aware receive check.** A planned move is held when the receiver's beat CPU plus
  the leaf's share of the giver's load would cross the scale-out line (80%). This is the
  general guard for unequal leaves, where the count-optimal placement is not the load-optimal
  one. In the leg, a 1/2 leaf onto a member at 75-80% CPU took it to 92-106%, and its store
  GET p50 doubled from CPU wait (`pkg1-L11-fix-options-2026-12-04.md`). Beats carry
  per-member `cpu_pct` but per-shard only appends (`ShardLoad`), so the leaf's read share needs a
  new field or an estimate. It is a design item and needs a ruling.
- **A joiner may stay empty** (the lead's ruling on L12 item 6, option (i)). Under the tie rule a
  join's pin of its holder's only leaf stands (a 1/0 move adds no capacity and costs a cold open),
  so a joiner is fed only by a split's children (a 2/0 return is allowed) or by count balance from
  a member holding two. At 100k most members hold one leaf, so a joiner may idle until the next
  split. Watch for idle joiners in the record rerun, and judge them against the scale-in rule.
- **A joiner idles up to one count-balance cooldown when the returns leave it empty** (the lead's
  ruling L15, mode A of the record red). Settled 1-2-1 with 01 pinned on `streams-2`, a rise to
  four gives `streams-4` the homes 00 and 10, each its giver's only leaf (a 1-0 return the tie
  rule holds), while `streams-2`'s two leaves are not its homes. No return feeds it; count balance
  on `streams-2` does, after `rebalance_move_cooldown_secs` (60 s): its boot's hold, or (from the code) the hold
  after a read that lands while the join is pending (`nothing_to_move`), and then two consecutive
  reads (two 2 s passes). Measured in the DST with the clocks stepped (place-l15-step2): fed at
  72 s simulated after the giver's boot; the exact test
  (`fleet_count_premise::count_balance_gives_a_joiner_*`) pins nothing a second short of the
  cooldown and the leaf a second past it. At scale-out this is up to a minute of a booted member
  serving nothing. Watch for it in the record leg (the lead); shortening it is a design item
  (e.g. a pending join's end releasing count balance's hold), not built.
- **A join pin on its own home that is never dropped (predates C).** Seen in a four-leaf
  version of the brownout cell (`fleet_brownout`, 00/01/10/11 over `streams-1` and `streams-2`)
  run under the focused-set load. It reproduced 2/2 on 72a4c7392 and 2/2 with C (leg
  place-l12-ab, 2026-12-03). In every run, in both boot orders, the document ends with
  `"10": {"to": "streams-2", "ms": 0}`, both views ring [s1,s2], and `joined` waits until its
  bound.
  - Run alone, the cell passes on both trees.
  - The outbox holds only `rebalance_return` events, so the entry is not a count, lag or room
    move. The only writer of ms 0 is the join's member pin (`join.rs`, `Planned::of_member`,
    `Write::Pinned`, `to: me`).
  - With `streams-2` booted first nobody else ever pins 10, and no `return/10` event is ever
    written, so C6(b) never drops the entry although `counted_home` names its holder.
  - With `streams-1` booted first, 10's return comes 131 s after 11's in all four runs.
  - Likely mechanism, unconfirmed: `pins` judges ownership over the member's own ring, where an
    entry counts only while it names a ring member. A pass in which `streams-2` rings only itself
    under load sees 10 as its own, while the prospective [s1,s2] gives it to another member
    (`streams-1`'s pin, or the ring), so it pins 10 to itself.
  - It cannot stop or delay the leaf's split, checked from the code. `gate()`'s OverrideRecent
    and `fleet_settled` read entry ms, and 0 is never recent. The split route refuses only an
    override placing the leaf elsewhere, while this one names its ring home. Arrival follows
    effective-owner changes. Birth writes only the children's entries, and the stale prune drops
    the parent's.
  - Next: trace `of_member` and the C6(b) drop on that cell under load. The one-leaf brownout
    stays as the committed case.
- **L5 option 5 stays deferred** (a planned move off a giver at admission capacity becomes
  evacuable after N misses, `pkg6-70k-handoff-2026-12-03.md`). Its trigger in this leg, a flush
  miss on a saturated giver, came from the churn C and B remove. Reopen it only if a confirming
  leg shows such misses without churn.

## 36. Follow-ups from the record leg's 100k split cycle (L13, L14; 2026-12-03)

The record leg on 72a4c7392 went red at 100k (`pkg6-record-72a4c73-100k-L13-2026-12-03.md`).
Ruling L14 has package 6 build fix 1 (heat-ordered split arbitration, #261 amendment B7) and
fix 2 (a shorter serial cycle), and package 1 build C+B (L12). Fix 3 (concurrent splits, a
doubling round) is the owner's call, and only if the rerun on the combined top still fails 100k.
Fix 4 (stop carrying a hot leaf to each joiner) is package 1's to check against C+B. These items
wait:

- **A split pause longer than the barrier's hold on a saturated parent** (L13 fix 5). At 100k
  `streams-7` split leaf `10` at about 97% CPU:
  - prepared in 10.07 s (`fold=5009`, `plan=1201`, `warm=964`, `barrier=310`);
  - published with `pause_ms=4641` (`sentinel=1093`, `clones=1813`, `checkpoint=414`).

  The committer's barrier holds a parked queue at most `HOLD` = 2 s
  (`src/shard/transaction/barrier.rs`), then answers it `Splitting`, which the append maps to
  503 `temporarily_unavailable`. The router counted 5,027 503s in 17:24:41-17:24:44: 3,471 at
  `streams-7`, the rest relayed. All were retried and served. The leaf's late close took
  13,587 ms (`split_released` `longest_from_park` 5,727 ms). The mapping from the barrier to these
  503s comes from the code and the timing; the server does not log the code per request.

  Two options:
  - (a) tie the hold to the pause in progress, e.g. hold while the pause's own stages advance, up
    to a bound;
  - (b) have the policy prefer moving a leaf off a parent past its admission cap before it splits
    it there (the room move's path, `policy_loop::room`).

  First find which pause stage grows with CPU (the sentinel's 1,093 ms and the clones' 1,813 ms
  are 3-5x the other splits'). Pin either option with a DST that saturates the parent. Effect
  small (one burst of retried 503s per saturated split); cost low to medium. (b) is a #261
  amendment; (a) changes when a client sees 503, so it is an edge change.
- **The scaler at a scale-out** (L13 item 6, asked by the lead; no change proposed).
  - (a) Growing straight to need: already so. `fleet::hysteresis::Gate::decide` publishes `need`,
    not one more.
  - (b) H6 (the settle after a publish) blinding the headroom or refusal term: they read 0 for
    only 10 s after a publish. At every grow of the 100k step the clamp to the shard count bound
    first (`need = wanted.min(shards)`, S4 §10.1 rule 4), so H6 alone changed nothing.
  - (c) Lifting the shard clamp: the first grow would have asked 24 (capped at 12) unclamped. An
    instance past the leaf count gets no leaf until a split makes one, so lifting the clamp saves
    only the boot and join, about 5 s per split cycle. It changes S4 §10.1 rule 4.

  Revisit (c) only if the rerun on the combined top shows joins on the critical path once fixes 1
  and 2 have shortened the cycle.

### 2026-12-09 local 100k closure update

Under the stepped local counts (`10 100 1000 10000 20000 40000 70000 100000`, `docs/SCALE-VALIDATION-149.md` §6.1 and §6.3), all three `#149` local arms passed 8/8 `RAMP_HELD every step` + `DRAIN_HELD` with **0 sheds** across every settle chunk and measured window, **0 OOMs**, and exact 200-stream pre/post-drain readback:

- `final-one-7514f840` (`--tenancy one`, `7514f840`): 100k `held=1.0002`, window `p99=329.5 ms`, settle `max_p99=999.4 ms`, `8` instances / `8` shards, peak RSS `399.5 MiB`, drain `2,370 s`, readback `3,126 == 3,126`.
- `final-each-64fe2d91` (`--tenancy each`, `64fe2d91`): 100k `held=1.0001`, window `p99=351.7 ms`, settle `max_p99=1,289.2 ms`, `9` instances / `10` shards, peak RSS `450.9 MiB`, drain `2,640 s`, readback `3,603 == 3,603`.
- `final-queues-64fe2d91` (`--tenancy one --queues 1000 --queue-gate`, `64fe2d91`): 100k `held=1.0002`, window `p99=343.6 ms`, settle `max_p99=625.2 ms`, queue gate 8/8 PASS (`100k` `p99=450.6 ms`, `errors={}`), `8` instances / `8` shards, peak RSS `385.8 MiB`, drain `2,445 s`, readback `3,598 == 3,598`.

Nothing has been posted to GitHub `#149` yet (awaiting owner sign-off before opening the Habanero external-scaling Compute run). The two saturated-parent / scaler-clamp notes above remain open follow-ups for instantaneous 10× compressed shocks and 1M–10M Compute validation.
