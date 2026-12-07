# Prisma Streams on SlateDB — Architecture & Specification

> **Status: pre-cutover for the API surface.** The engine, storage and
> operational material below is current. The customer-facing API is
> not: the product surface, its routes, the typed creation document,
> consumer groups, watches and the layout-version gate are specified in
> `handover/prisma_streams_surface_spec_prelaunch_hard_cutover/` and
> reported in `docs/RELEASE-PRODUCT-SURFACE.md`. Where the two disagree
> about the API, those documents win.

A multi-tenant Durable Streams service built on [SlateDB](https://slatedb.io)
(object-store-native LSM), running on Prisma Compute, storing everything in
Tigris. This document is the spec of record: decisions, architecture,
guarantees and how we uphold them, scalability properties, customer-facing
notes, limitations, and open questions.

Companion documents:
- [DESIGN.md](./DESIGN.md) — the original single-database rewrite design and
  ingest mechanics (superseded where this document says otherwise)
- [BENCHMARKS.md](./BENCHMARKS.md) — measured results vs the existing Bun/TS
  implementation under 25 ms emulated object-store latency
- [COMPUTE-SPEC.md](./COMPUTE-SPEC.md) — routing, autoscaling, and lifecycle
  spec for Prisma Compute (the storage-tiering section, §7, is **deferred**)

---

## 1. What this is

An implementation of the Durable Streams HTTP protocol (append-only streams,
opaque 26-char Crockford base32 offsets, byte/JSON appends, long-poll/SSE
tails, routing-key reads) re-architected so that:

- **an append is acknowledged only after its bytes are durable in object
  storage** — many concurrent requests are bundled into shared PUTs to make
  this fast;
- **servers are stateless** — all durable state lives in object storage;
  local disk and memory are caches (≤ 500 MB) and in-flight buffers;
- **streams are the tenant isolation boundary** — each stream's data is
  encrypted with a stream-specific key that is attached to requests and never
  persisted by the service;
- **the fleet scales horizontally with no coordination service** — placement
  is derived from heartbeats; safety comes from object-store CAS fencing, not
  from routing correctness.

## 2. Decision log

| # | decision | rationale |
|---|----------|-----------|
| D1 | Rust + SlateDB 0.17.0 (`prisma/slatedb` fork pinned in `Cargo.toml`) | SlateDB natively implements the machinery the TS version hand-built (WAL on object storage, group commit, compaction, manifest CAS, block caching, fencing); Rust is its first-class binding |
| D2 | ACK point = object-store durability | product requirement; implemented via SlateDB's durable-seq watermark (writes applied with `await_durable=false`, acked when `DbStatus.durable_seq` passes their seqnum) |
| D3 | **Dynamic shard topology** (extendible-hashing trie): shards are bit-prefixes of the stream hash; the service starts at **one shard** and splits a hot shard into its two children (doubling *that* shard) via SlateDB clone-with-projection; merges via manifest-union | separates the scaling unit from the isolation unit (stream); restores cross-stream WAL bundling; the PUT-cost floor and operational footprint scale *with actual usage* instead of a provisioned shard count; each split is one metadata-only operation on one shard, never a global resharding |
| D4 | One **shard log** SlateDB per shard: ingest, durable+speculative tails, transient tail storage | group commit across all streams on the shard → PUT rate ∝ active shards (bounded), not active streams |
| D5 | **Two-tier storage** (introduced in layout 6, now `LAYOUT_VERSION = 8` in `src/registry.rs` with entity-tagged keyspaces in `src/keyspace.rs` and shard identity in `src/shard/open_index.rs`): each shard's sealer moves its streams' unsealed pages out of the shard log into immutable **segment objects**, one per seal, located by the seal directory (§3.6) | the shard log's memtable never carries pages into an L0, sealed reads cost one ranged GET per chunk, and a stream's physical size is the length of its chunks plus its unsealed bytes (G10). It replaced the absorber and the per-shard history partitions (layout 6A decision D4) |
| D6 | **One shared bucket** for the three roles (ops, shard logs, data; roles and streams are key prefixes), not per-stream buckets. The decision was three shared buckets, one per role. The binary takes one bucket name (`SLATE_S3_BUCKET`) and one credential pair, and since 2026-09-29 it accepts no per-role bucket argument (edge record #80, which awaits the owner's ratification): a split of the roles over buckets is a code change | avoids bucket-quota and provisioning friction at billions of streams; isolation moves into cryptography (D7); per-stream physical accounting comes from the per-stream DB manifest. Tigris has a global namespace with no per-prefix throughput limits, so bucket *pools* are unnecessary; splitting into pools remains a later option if provider limits ever appear |
| D7 | Per-stream encryption keys attached to requests, never persisted; **payloads encrypted under per-routing-key subkeys**, since layout 5 as pages under page keys derived from them, with random nonces (see §3.7) | the shard log and the segment objects store the same pages: one append request's records of one routing key, compressed together when that pays, then encrypted once ([docs/crypto-page-v6.md](docs/crypto-page-v6.md)); history copies them without decrypting; tenant deletion = crypto-erasure + async prefix delete. (The original design, per-record ciphertext with deterministic nonces and a block-transformer-encrypted history tier, was replaced by random-nonce frames in R01 and by pages in layout 5.) |
| D8 | No zstd dictionaries | complexity rejected; per-page zstd (layout 5) is enough |
| D9 | Tigris for **everything** (WAL + SSTs); no S3 Express | benchmarked ~14–18 ms small-object ops → durable tail latency ~25–45 ms; single provider, zero egress fees on Standard |
| D10 | Archive Instant Retrieval tiering **deferred** | designed (COMPUTE-SPEC §7) but not built now |
| D11 | Optional **speculative tails** (`DurabilityLevel::Memory`) with transient `persisted`/`aborted` events | opt-in low-latency mode for UIs; checkpoints (`Stream-Next-Offset`) only ever advance with the durable watermark |
| D12 | **CDN is the read fan-out tier**: canonical-chunked immutable catch-up reads + collapsed long-polls for durable tails | protocol is built for it (immutable offset-addressed slices, `ETag` + `Cache-Control: immutable`); 50k tails cost the origin ~#POPs requests |
| D13 | Coordination via ops bucket only: heartbeat objects, **derived** weighted-rendezvous ring, CAS'd `overrides.json` and `desired.json` | no controller, no consensus service; every mechanism is allowed to be stale because fencing (D14) is the arbiter |
| D14 | SlateDB **manifest CAS fencing** is the sole ownership arbiter | shard moves need no coordination: the new owner opens the shard log and the old owner is fenced mid-flight; routing errors cost latency, never data |
| D15 | **Inverted autoscaling**: instances jointly compute `desired.json`; the platform converges the fleet to it | the platform never interprets Streams metrics; deterministic formula over shared heartbeats makes CAS races benign |
| D16 | **Replay-header routing** (`409` + `Streams-Replay-To`) | router needs no authoritative map — guess (ring), correction (replay), safety net (fencing) |
| D17 | Separate **compactor service** for shard logs | shard-log values are record-encrypted, so compaction there needs no tenant keys; keeps CPU off 1-core gateways. Segment objects are immutable and never compacted |
| D18 | Stream registry = CAS'd JSON objects in ops bucket (not a control stream) | idempotent provisioning, no bootstrap circularity, any server reads+caches descriptors directly |
| D19 | **The CDN caches ciphertext only**; decryption happens client-side in an SDK using HKDF per-routing-key subkeys | tenant payloads are never at rest decrypted in edge caches; a routing-key subkey grants access to exactly that key's records (e.g. one chat), enabling end-user-granular access |
| D20 | Key lifecycle and authn/authz are **delegated to an external service**; this repo ships a baseline `streams-keys` CLI (generate stream keys, derive routing subkeys, encrypt/decrypt records) used for development and benchmarking | keeps the data plane key-stateless; the CLI pins the envelope format the future service must implement |
| D21 | **Globally unique stream names**; registry sharded by name hash (`registry/by-name/…`) with per-customer listing markers (`registry/by-customer/…`); target scale **billions of streams total, up to 1M per customer** | one lookup path, no tenancy in the stream identity; idle streams cost only their registry object + settled SSTs |
| D22 | `flush_interval ≥ max(25 ms, backend PUT p90)` (amended twice) | 5 ms minted WAL SSTs ~7× faster than SlateDB's WAL GC reaps them; the backlog degraded per-DB durable-watermark latency to 0.3–1 s (EXPERIMENT-PILOT run 3). 25 ms holds the ack floor at ≈ flush + PUT ≈ 40–60 ms and cuts WAL churn 5×. Bench round 2 adds the RTT rider: the WAL flusher PUTs serially, so a flush interval below the backend's PUT latency mints SSTs faster than one pipe can ship them (Tigris p50 ~45 ms → 25 ms flush = durable-wait p90 518 ms; 50 ms flush = p90 82 ms). Local/fast backends keep 25 ms. **Under the group-commit pump, the binary's default since 2026-09-29 (edge record #77), this interval is the flush cadence no longer:** SlateDB's own timer is a fixed 60 s failsafe (owner decision of 2026-10-07; this interval stretched to at least 1 s until then), which no acknowledgement waits for, and the interval is read only as the gap when `WAL_FLUSH_GAP_MS=0`. The pump flushes a shard's WAL when commits wait, one flush after the other (the serial shipping the RTT rider asks for), and starts a flush no sooner than `WAL_FLUSH_GAP_MS` after the previous one started, 1 ms later still for the herd-settle. That gap is the one write tier, 100 ms since the owner's decision of 2026-10-07 (10 ms before, which permitted more WAL objects per second than the 25 ms floor): a busy shard writes at most about 9.9 WAL objects per second, and an append waits for the rest of the gap since its shard's last flush started, then the settle and one PUT. The floor is the cadence only with `WAL_GROUP_COMMIT=0` |
| D23 | **No open handle runs default background loops** (response to V4): shard logs poll their manifest at 30–60 s with no default upstream compactor/GC cadences (fencing correctness comes from CAS write failures, not polls); segment objects are immutable and read by ranged GET, so they hold no open handle at all, and the sealer fires on byte, WAL-object or age thresholds (`3/4 × L0_SST_SIZE_BYTES` L0 estimate — 6 MiB at the 8 MiB default, 24 MiB at 32 MiB cell profiles — 24 MiB unsealed, 42 WAL objects, 45 s; §3.6) and flushes the memtable every 3 seals (`seals_per_flush = 3`) so its PUTs amortize | turns idle cost from per-open-database (8.26 ops/s measured at defaults ≈ $10/mo each) into **per-shard baseline (~0.1 ops/s) + per-activity increments**; closed DBs cost zero; idle streams cost zero requests |

## 3. Architecture

> **Cell scoping (COMPUTE-SPEC §10):** every path below roots under the
> owning cell — `cells/<cell-id>/shards/…`, `cells/<cell-id>/streams/…` —
> so per-cell IAM prefixes (§10.1a) and per-cell shard tries compose
> without collision; the registry descriptor pins the stream's cell. The
> single-cell pilot uses the degenerate `pilot/<ns>/` root via the same
> prefix mechanism.

### 3.1 Storage layout

```
ops role            control plane: stream registry (registry/by-name/<name>.json,
                    registry/by-customer/<cust>/<name>), topology.json (shard trie),
                    fleet heartbeats, desired.json, overrides.json, audit stream
shard-log role      shard logs: shards/<bit-prefix>/ (SlateDB: WAL + SSTs) and,
                    since layout 6, each shard's segment objects under
                    shards/<bit-prefix>/hseg/<epoch>/<seq> (§3.6)
```

One bucket holds the three roles, each under its own key prefixes: the
binary takes one bucket name (`SLATE_S3_BUCKET`) and one credential pair, and
since 2026-09-29 it accepts no per-role bucket argument (edge record #80).
Tigris's global namespace has no per-prefix limits, so a split over buckets
or pools is deferred until a provider limit demands it, and is then a code
change (D6). The key names in the block are the design's. One that was
checked against the code differs: the binary writes stream descriptors under
`registry/v5/containers/`. Layout 6 has no history tier: a stream's sealed
pages live in its shard's segment objects (§3.6).

### 3.2 Shard topology (dynamic)

A shard is a **bit-prefix of the stream hash**; the live topology is a
complete prefix code (an extendible-hashing trie) stored in a CAS'd
`topology.json`. Service birth: one shard with the empty prefix. Routing:
stream → `hash16` → longest matching prefix in the topology → owner via the
rendezvous ring.

**Split** (trigger: sustained > `SHARD_SPLIT_LINE_PCT` = 70% of a shard's
limits, or 50% when a single live member can grow, `src/config/cli.rs`): the shard's
owner CASes a split intent, briefly holds that shard's appends in the ingest
queue (bounded by the append timeout), flushes, then clones the shard log
into two children with hash-range projections (`p0…`, `p1…`) — metadata-only,
no data copy — CASes the new topology, and resumes. Children are assigned by
the ring (usually one stays local, one hands off via normal fencing). The
parent database is retired; its SSTs remain referenced by the children until
their compaction ages them out (verification item V8). **Merge** is the
reverse via manifest-union when two sibling shards are cold.

The keyspaces below are **hash-first** precisely so that a hash range is one
contiguous key range — a split is a single `projection_range` per child.

### 3.3 Keyspaces

Shard log (one SlateDB per shard; payload bytes are ciphertext). Under
**`LAYOUT_VERSION = 8`** (`src/keyspace.rs`, `src/registry.rs`,
`src/shard/open_index.rs`), every per-entity key starts with the 16-byte
entity hash (`RouteHash` leading 3 bytes + rest of `SegmentHash`) followed
by a family byte, so a shard's rows (a bit prefix of the hash) are one
contiguous key range in a single compaction tree:
```
<hash16> S t                      tail: next_offset, last_ts, last Stream-Seq,
                                  cumulative logical bytes, the sealed boundary
                                  (`absorbed`), unsealed page bytes, usage counters
<hash16> S P                      pending row: the stream's unsealed pages back to
                                  back, as merge operands (one per commit group); a
                                  seal puts the remainder. A page holds one append
                                  request's records, at most 64 KiB and 4,096 of
                                  them, behind a clear header (first offset, count,
                                  routing key, nonce); the body is zstd-1
                                  compressed when that pays, then encrypted once
                                  (src/crypto_page.rs, src/spill/pending.rs)
<hash16> S s / q / G / ...        idempotent producer state, legacy consumer-group
                                  queue state, durable seal fence, billing rows
                                  (descriptors and tombstones live in the ops-bucket
                                  registry under `registry/v5/containers/...`, never
                                  in the shard log)
<hash16> Q ...                    every native-queue row (state, metadata, indexes,
                                  dedup, message pages, the queue stream's tail);
                                  a queue's sealed message pages live in segment
                                  objects like any stream's (docs/QUEUES-DESIGN.md)
<hash16> V ...                    usage month finals (its own family so a purge's
                                  `hash ‖ 'S'` scan never reaches them)
FF×16 Y                           shard identity row (`LAYOUT_VERSION u32 BE ‖ home u32 BE`,
                                  written once at log creation; `src/shard/open_index.rs`)
FF×16 K <epoch> <seq>             seal directory row: one per seal, every chunk of
                                  its segment object with its offsets and routing-
                                  key summary (src/spill/directory.rs)
FF×16 R <epoch> <seq>             the seal object's refcount row
FF×16 G / I / H / X / ...         garbage rows (`G`), run-index pointers (`I`),
                                  purge heads (`H`), open-index repair marker (`X`),
                                  usage outbox, indexes (`src/keyspace.rs`, sentinel
                                  `FF×16` sorts after every entity's rows)
```
One compaction tree holds every family; the queue collector compacts the
whole log, and a queue's sealed pages are reclaimed chunk by chunk by GC
trim (`src/shard/seal/gc/trim.rs`, docs/QUEUES-DESIGN.md §8.2).

Segment objects (one per seal, `src/spill/object.rs`): chunks of one
stream's sealed pages, byte for byte, each with a header, a page directory,
256 KiB anchors and a CRC-32C, then a table and a trailer.

`hash16` = 16-byte container-qualified entity hash (`RouteHash` leading 3
bytes + rest of `SegmentHash`, `src/keyspace.rs` / `src/crypto.rs`). Offsets are a
per-stream u64 sequence; the wire encoding is the canonical 26-char Crockford
base32 of (epoch u32, rawSeq=seq+1 u64, in_block u32), `-1` = start.

### 3.4 The append path

```
client append (+ stream key)
  → owner instance (router: stream → shard → instance)
  → validate, compress-then-encrypt payloads (per-routing-key subkey, §3.7)
  → bounded ingest queue (full ⇒ 429)
  → committer loop: drain queue → one WriteBatch
      records + tail pointers + auto-create meta, batch-locally staged
    → db.write(await_durable=false)   # ordered memtable/WAL-buffer apply
    → push {seqnum, acks, tail snapshots} in-flight
  → WAL flush: by default the per-shard group-commit pump, which flushes
    when commits wait, no sooner than 100 ms (WAL_FLUSH_GAP_MS, the one
    write tier) and the 1 ms herd-settle after its previous flush started
    (with WAL_GROUP_COMMIT=0: SlateDB's flusher, flush_interval = 25 ms; D22),
    bundles everything written since the last flush into ONE WAL SST PUT to
    Tigris
  → acker loop: durable_seq watermark passes seqnum
    → promote tails to readers' durable view, ACK requests,
      wake long-pollers, emit `persisted` events to speculative tails
```

Group commit composes at three levels: HTTP requests → WriteBatch;
WriteBatches → one WAL object per flush interval; commits pipeline while PUTs
are in flight. Measured (25 ms emulated store): p50 ≈ 36 ms at moderate
concurrency, 17k durable appends/s per instance at c=1024, ~490 records per
PUT. On Tigris (~15 ms PUTs) expect ~25–45 ms durable tail latency.
Those figures predate the 100 ms write tier. Under it, an append on a shard
whose last flush started at least 100 ms ago still waits only for the 1 ms
herd-settle and one PUT; on a shard that flushed more recently it first waits
for the rest of the gap, so a producer with one append in flight is
acknowledged once per ~101 ms (`bootstrap::tests::write_tier` measures both
against a 50 ms PUT).

No rollback paths exist by construction: shared stream state is published
only after a successful memtable apply; the acker only advances on the
watermark; a failed batch write touches nothing; an object-store outage
stalls the watermark until backpressure (429) surfaces.

### 3.5 The read paths

- **Durable tail** (default): served by the shard owner from the shard-log
  memtable; long-pollers/SSE woken by the watermark notify. Zero object-store
  ops on this path. Via CDN: all caught-up clients long-poll the same
  canonical URL; request coalescing collapses them to one origin request per
  stream per POP.
- **Speculative tail** (opt-in, `no-store`, direct to owner): records
  streamed at memtable-apply time carrying their offsets in-band, followed by
  transient `persisted` (watermark passed) or `aborted` (flush failed /
  fenced) control events. `Stream-Next-Offset` never advances past the
  durable watermark; on disconnect the client resumes from the durable
  checkpoint and re-receives anything unconfirmed.
- **Catch-up / replay**: canonical fixed chunk boundaries; responses are
  byte-immutable forever (`ETag` + `Cache-Control: immutable`) → CDN cache
  hits. Origin misses read the ring, then the stream's sealed chunks (one
  ranged GET per chunk, from the in-memory seal directory), then its
  unsealed pages, which its handle holds in memory (§3.6).
- **Routing-key streaming**: a keyed read skips every sealed chunk whose
  routing-key summary excludes the key without a GET, and filters fetched
  and unsealed pages by their clear headers. Unlimited key cardinality.

### 3.6 The sealer (layout 6+, now `LAYOUT_VERSION = 8`)

Per shard, on the owner (`src/shard/seal.rs`): a committed page is appended
to its stream's pending row as a merge operand and held in memory by the
stream's handle, which is never evicted while it holds one. The sealer moves
the durable unsealed pages of every stream into one segment object per seal:
an awaited WAL flush and durable dispatch, a snapshot of the pages from
memory, the object's PUT, its chunks published in the in-memory directory,
then one commit that moves each stream's boundary, puts its pending row's
remainder (every page above the boundary at that moment, from the live
stream: REVIEW-6A F1) and stages the directory (`K`) and refcount (`R`) rows;
then a wait until the pump's WAL flush makes the commit durable and durable
dispatch publishes each sealed stream's new boundary, and every
`seals_per_flush = 3` seals (or sooner at the memtable trigger, a deadline,
or a requested seal) one forced memtable flush. No forced memtable flush
awaits a WAL flush first (REVIEW-6A F2): with the WAL enabled, SlateDB keeps
versions a memtable shadows only above the memtable's own last sequence
(`slatedb/slatedb#2208`), so a later seal's remainder put drops the earlier
seals' page operands at the flush, durable or not, and no flush carries
sealed pages into an L0. The directory is published before the commit can
move a boundary, so a read never meets a hole between sealed and unsealed
data.

Triggers (`SealSettings::default` in `src/shard/seal.rs`): SlateDB's L0
estimate of the memtable's writes since the last forced flush
(`memtable_bytes = 3/4 × L0_SST_SIZE_BYTES`: 6 MiB at the 8 MiB default,
24 MiB at the 32 MiB shared/dedicated cell profiles), unsealed page bytes
(24 MiB), WAL objects since the last seal started (`wal_objects_seal = 42`),
or the oldest unsealed page's age (`age_seal = 45 s`). Deadlines flush the
memtable whatever a seal does (`wal_objects_deadline = 128` WAL objects or
`age_deadline = 60 s`, waiting for an in-flight seal up to twice the
deadline). A failed seal backs off 0.5–16 s. The open rebuilds the directory
from the `K` rows (and run-index pointers) and loads every unsealed stream
with its pending row tiled against its tail (or the open fails). The idle
release seals instead of flushing.

### 3.7 Encryption envelope & SDK

Decided (D19/D20): the CDN caches **ciphertext**; clients decrypt in an SDK.
The envelope that makes this coherent across both tiers and the wire:

- **Keys:** `streamKey` (customer-held, request-attached, never persisted) →
  `subkey = HKDF(streamKey, routingKey ‖ keyVersion ‖ streamEpoch)`. A reader
  holding only a subkey can decrypt exactly that routing key's records (a
  chat user sees only their chat); a stream-key holder can derive any subkey.
  Two mandates from the crypto review (VERIFICATION.md V9): a stream
  identity change (delete + recreate) always mints a new `streamKey`, and
  `streamEpoch` (minted per creation) is bound into the derivation so a
  violated rule fails closed; key rotation bumps `keyVersion`.
- **Stored format (layout 5):** pages. One append request's records of one
  routing key and key version, cut at 64 KiB of body and 4,096 records,
  compressed together with zstd-1 when that pays, then encrypted once with
  AES-256-GCM-SIV under a page key derived from the subkey and the physical
  segment identity. The clear header (first offset, record count, timestamp,
  key version, routing key, nonce) is bound as AAD; record lengths and
  timestamps are inside the ciphertext. A page is admitted against its row
  key before any key is touched and opens only whole and authenticated
  ([docs/crypto-page-v6.md](docs/crypto-page-v6.md)).
- **Wire format:** `format=frames` re-encrypts each served record as its own
  version 4 frame (AES-256-GCM-SIV under a segment frame key derived from
  the subkey, header bound as AAD, never compressed); JSON and raw reads
  return plaintext ([docs/crypto-frame-v4.md](docs/crypto-frame-v4.md)).
- **Random nonces:** 12 bytes from the OS per page and per frame, stored in
  the authenticated header; AES-GCM-SIV tolerates an accidental repeat. The
  original design's deterministic nonces (nonce = offset, byte-identical
  re-encryption) were replaced in R01, so a frames response is not
  byte-identical across tiers or reads.
- **Tiers:** the shard log's pending rows and the segment objects store the
  same pages; a seal copies them byte for byte without decrypting. Reads
  open pages and serve the records of their window.
- **Visibility boundary (accepted):** routing keys are *not* confidential to
  infrastructure — they appear in read URLs (CDN cache keys) and record
  headers. Payloads are confidential everywhere. Customers must not put
  secrets in routing keys (C10).
- **`streams-keys` CLI (built, D20, `src/bin/keys.rs`):** `generate`,
  `fingerprint`, `derive-touch-token`, `derive-subkey`, and `decrypt-frame`
  — the baseline the external key service implements, and what local/benchmark
  tooling uses.

### 3.8 Fleet, routing, scaling

See [COMPUTE-SPEC.md](./COMPUTE-SPEC.md) for the full spec. Summary:
1 CPU / 1 GB instances, symmetric (gateway + shard owner + sealer);
heartbeat objects every 2 s carrying a load vector; shard→instance assignment
is weighted rendezvous hashing over the live set (derived, not stored);
router corrections via `409` + `Streams-Replay-To`; instances jointly CAS a
`desired.json` instance count that the platform autoscaler converges to;
shard-log compaction/GC currently runs embedded (`COMPACTOR_MAX_CONCURRENT=1`,
keyless by design; the detached compactor service is deferred); drains hand off shards one at a time and pace SSE closures; shard
splits/merges follow the dynamic-topology procedure in §3.2 (the ring and
router consume `topology.json` alongside the heartbeat set).

## 4. Guarantees, and how we uphold them

**G1 — Durability at ACK.** A `200` append response means the entry is
durably stored in object storage. *Upheld by:* acks issued only when
SlateDB's `durable_seq` watermark (updated on WAL SST PUT completion) passes
the write's seqnum. There is no local-disk-durable intermediate state.

**G2 — Reads serve only durable data** (except opt-in speculative tails).
*Upheld by:* readers observe the promoted durable tail; scans run with
`DurabilityLevel::Remote`; speculative delivery never moves checkpoints.

**G3 — Per-stream total order with contiguous offsets; no holes, no
duplicates.* *Upheld by:* exactly one writer per shard (fencing), one
committer task per shard (offsets assigned under batch-local staging in
submission order), WAL flushes are prefix-consistent, and offset state is
recovered from the tail pointer written atomically with its records.
Verified: 500 concurrent appends → exactly-once, contiguous.

**G4 — Atomic multi-entry appends.** A JSON-array append lands entirely or
not at all. *Upheld by:* all entries + tail pointer in one `WriteBatch`.

**G5 — Read-your-writes for acking producers.** After a `200`, a read
returns the entry. *Upheld by:* G1 + G2 share the same watermark.

**G6 — Crash/move safety with zero coordination.** A stream continues
operating after its shard moves servers without notice. *Upheld by:* SlateDB
manifest-CAS + WAL fencing: the new owner's open fences the old writer
mid-flight; acked data is in WAL SSTs the new owner replays; unacked
in-flight appends fail into the client retry contract. Recovery is bounded
(`max_wal_flushes_before_l0_flush`) to keep moves ~sub-second per shard.
Verified: full restart against the emulator recovered all data from object
storage alone.

**G7 — Append ambiguity is explicit.** On timeout/`408` or a move, an append
may or may not have landed; clients must check `Stream-Next-Offset` (or use
`Stream-Seq`) before retrying. This is inherited from the protocol and is
the honest contract for any at-least-once boundary.

**G8 — Tenant confidentiality.** Stream data is encrypted with the
stream-specific key everywhere at rest in shared infrastructure. *Upheld
by:* the envelope in §3.7 (per-routing-key subkeys, ciphertext on the wire
and at the CDN, client-side decryption); every stored page encrypted
(post-compression) under its routing key's page key, in the shard log and
in the segment objects alike; keys held in memory only while
streams are active; crypto-erasure on deletion. *Boundaries:* routing keys
are visible metadata (C10, L6); physical reclamation on delete and expiry
is built (C6, L4, edge changes #230/#231, `src/shard/seal/gc.rs`): shard-log
rows are purged ~10 minutes after delete once usage reaches the ledger, and
segment objects are deleted by reference count after a 10-minute grace once
no live chunk remains (with the segment cleaner rewriting fragmented objects
once dead bytes exceed half the object and pay for the copy). Until removal
(or while dead bytes sit below the cleaner's threshold in a shared segment
object), the bytes remain ciphertext under keys the server never stored, and
the deleted stream's name, routing keys, and sizes stay visible to the
operator.

**G9 — Bounded resources, explicit overload.** Ingest queues, connection
counts, cache, and memtables are capped; overload surfaces as `429`/`503`,
never unbounded buffering. *Upheld by:* bounded mpsc + `max_unflushed_bytes`
+ connection caps + shared 500 MB cache budget.

**G10 — Accurate size reporting.** Logical size = cumulative payload-byte
counter in the tail record (exact, crash-safe). Physical size (layout 6) =
the lengths of the stream's sealed chunks in the seal directory + its unsealed
page bytes in the tail record (owner decision D3, by the lead under
delegation, 2026-10-27).

## 5. Scalability properties

- **Writes** scale horizontally with shards/instances, and the shard count
  itself scales with the workload (D3): the service starts at one shard and
  splits under pressure, so the object-store PUT floor tracks actual usage —
  a near-idle deployment does a handful of PUTs per second; a loaded one
  bundles heavily per shard. Measured per instance (1 core class): ~17k
  durable appends/s.
- **A single stream never exceeds one server** (by design): its ceiling is
  one shard's capacity — tens of thousands of appends/s. Hot shards split
  (metadata-only, §3.2) but a *single* stream cannot; see C3.
- **Durable-tail fan-out is CDN-bounded, not server-bounded**: collapsed
  long-polls make 50k subscribers cost ~#POPs origin requests.
- **Catch-up/replay is CDN-bounded**: immutable chunks are cache hits.
- **Provisioned streams are ~free when idle**: an idle stream is registry
  JSON + settled SSTs; no open database, no polling, no memory.
- **Billions of provisioned streams total (up to 1M per customer, D21)** is
  a registry-scale property only: lookups are one keyed GET (cached),
  per-customer listing is a prefix LIST; active-stream count is what
  consumes serving resources.
- **Recovery/moves** are bounded by WAL replay caps: shard move ≈ sub-second,
  instance crash → p99 < 15 s to full reassignment.

## 6. What customers need to be aware of

The customer reference for the public beta's shared cells (per-project
limits, error answers, retry rules, what the beta does not promise) is
[docs/BETA-REFERENCE.md](docs/BETA-REFERENCE.md); its data posture (where data
lives, encryption, retention, erasure as built, backups) is
[docs/BETA-DATA-POSTURE.md](docs/BETA-DATA-POSTURE.md).

- **C1 Append latency includes durability**: an append is acknowledged
  after its WAL write to object storage, and at the default 100 ms write
  tier (`WAL_FLUSH_GAP_MS=100`, edge change #97) it first waits for the
  next flush, up to the rest of the gap. Not re-measured at 100 ms; the
  interpolated p50 in fra is about 0.09-0.14 s (docs/OPS-RELEASE.md).
  Producers wanting throughput should use JSON-array batched appends and/or
  concurrency — batching is where this architecture excels.
- **C2 Ambiguous appends**: on `408`/disconnect, check `Stream-Next-Offset`
  or use `Stream-Seq` before retrying (G7). On the product surface, append
  through a producer (`producer-id`, `producer-epoch`, `producer-seq`),
  whose retry the server answers as a duplicate, or read before resending;
  a plain append's `503 outcome_unknown` is ambiguous in the same way.
- **C3 Per-stream write ceiling**: one stream = one server's capacity. Model
  high-fan-in workloads as one stream per product with routing keys inside
  it (unlimited), not as one global firehose stream.
- **C4 Keys are the customer's responsibility**: the service never stores
  stream keys. A lost key means the data is cryptographically unrecoverable
  — that is the deletion guarantee working as intended. Key rotation: see O1.
- **C5 Speculative tails are optimistic**: entries may be followed by
  `aborted`; render accordingly (e.g., pending-state styling) and rely on
  the durable checkpoint for resume.
- **C6 Deletion semantics**: a delete tombstones the stream at once (reads
  and writes answer 404/410). Its data is removed physically later (edge
  change #230): its shard-log rows (tail, pending pages, producers, seq
  lanes, seal fence; not its billing row) about 10 minutes after the delete
  once its usage reached the ledger, and each segment object once none of
  its chunks is live, 10 minutes after the last one died and once no read
  that may hold it runs. A recreation's replaced incarnation is removed the
  same way, and so is an expired stream: about 10 minutes after its
  expiry the walk makes it a deleted tombstone (edge change #231; a renewal
  landing later no longer revives it), unless a fork reads through it.
  Until removal its objects stay in the bucket as
  ciphertext under keys the server never stored, and their names, routing
  keys and sizes stay visible to the operator (G8). Crypto-erasure is
  complete once the customer destroys the stream key.
- **C7 Offsets are opaque**: treat `Stream-Next-Offset` as a cursor; never
  arithmetic on it.
- **C8 Reads of sealed data by routing key** cost one ranged GET per
  segment-object chunk whose routing-key summary admits the key; freshly
  appended, unsealed data is served from memory. Semantics are identical.
- **C9 Limits (initial, stated AND enforced — enforcement mechanics in
  COMPUTE-SPEC §12; the product statement of them, per project, stream and
  queue, is docs/LIMITS.md):** storage is unlimited; throughput is capped;
  a project that needs more throughput than a shared cell's share moves to
  a dedicated cell (the owner's decision of 2026-11-03, edge change #244).

  | limit | value | enforcement |
  |---|---|---|
  | append body | 32 MiB by default (`MAX_REQUEST_BODY_BYTES`); 8 MiB on a shared cell (`deploy/profiles/shared-cell.env`), stored with the namespace at creation | body buffering: 413 `body_too_large` |
  | record | 131,072 bytes as stored, by default (`MAX_RECORD_PAYLOAD_BYTES`; on a non-JSON stream the request body is one record, so the ceiling bounds the body there) | 413 `record_too_large` (raw) / `body_too_large` (product); with a producer, 400 `invalid_body` |
  | response chunk | 8 MB | engine |
  | per-stream sustained appends | measured (engine, 2026-07-14 round 2): **12.4k req/s, 55k ev/s, 56 MB/s** peak; **~750 req/s / 48k ev/s / ~49 MB/s pinned-sustained** with the absorber that preceded the sealer active — the earlier ~0.4–1.7 MB/s figure was two config defaults (`l0_max_ssts_per_key`, manifest-poll staleness), not a compaction defect. Stated product limit: 5k req/s / 50k ev/s / 50 MB/s per ordered stream, latency floor 2× flush + PUT (EXPERIMENT-PILOT bench round 2) | admission token bucket + committer fair-share |
  | live tail connections per instance | 1,200 direct by default (`SSE_MAX_CONNECTIONS`, the 1 GiB Compute class value; all streams of the instance share it; unbounded via CDN/mux tier — OPERATIONS.md §4) | connection counter: 503 `subscription_capacity`, `retry-after: 5` |
  | per-project streams | the project's `max_streams`; on a shared cell at most 65,536 ÷ `CONTAINER_SHARE_K` × its `request_weight` (1 unless its policy sets one, held to 1..k-1; edge change #196), 8,192 at k = 8 and weight 1 (`src/auth/ceiling.rs`) | create-time reservation: 429 `stream_limit` |
  | per-project live subscriptions | the project's `max_live_subscriptions`; on a shared cell at most `SSE_MAX_CONNECTIONS` ÷ k, 150 at k = 8 | 429 `container_concurrency_limit` |
  | per-project stored bytes | unlimited: `CONTAINER_STORED_BYTES_DEFAULT` is 0, no limit, in the shipped profiles and by default (edge change #244); an operator may set one project a `max_stored_bytes` as a cost guard | where one is set: 429 `stored_bytes_limit` on appends (edge change #158) |
  | stream lifetime / retention | bytes unbounded, unless an operator set the project a stored-bytes cap; a whole-stream expiry set at creation (`expiry: {idle}` or `{at}`), default none; no per-record maximum age yet, and no archive tier (Prisma Buckets expose one storage class) | an expired stream ends as a deleted one does (C6): about 10 minutes after its expiry it becomes a deleted tombstone, and a renewal that lands later no longer revives it (edge change #231) |
  | request rate 429 contract | integer-second `Retry-After` + typed error body (`container_rate_limit`, `rate_limited`, `container_memory_pressure`, `retryable: true`) | [docs/BETA-REFERENCE.md](docs/BETA-REFERENCE.md) (supersedes the earlier July draft in `COMPUTE-SPEC.md` §12.2) |

  Stream names are UTF-8 and unique **within a project**: the registry
  keeps each project's descriptors under its own prefix
  (`registry/v5/containers/<project>/streams/`, `src/registry.rs`), so two
  projects can use the same name and a create reveals nothing about
  another project's streams (O13).
- **C10 Routing keys are metadata, not secrets**: they appear in read URLs,
  CDN cache keys, and record headers (§3.7). Payloads are encrypted
  everywhere; routing keys are not. Don't encode confidential data in them.
- **C11 Reading requires the SDK (or the envelope spec)**: read responses
  carry ciphertext records; decryption happens client-side with the stream
  key or a per-routing-key subkey (D19). The `streams-keys` CLI documents
  the envelope for non-SDK consumers.
- **C12 JSON records are stored as the client wrote them**: a JSON
  collection stores each record (each top-level element of an array body)
  as the exact text of the client's JSON value with the insignificant
  whitespace outside strings removed. Number literals, key order, duplicate
  keys and string escapes are kept byte for byte; every reader of a
  duplicate key resolves it last-wins. A record is admitted only if it is
  valid JSON whose every number is finite when correctly rounded to f64 and
  whose strings hold no lone surrogate escape. The per-record ceiling, the
  per-stream ingest capacity and billed ingest bytes all measure these
  stored bytes (the project append quota and the queued-body charge are
  taken before the parse, on the client body, which is never smaller).
  Every read surface (reads, scans, SSE, cross-node reads, consumer
  Receive `value`, dead-letter copies) returns them unchanged; server-side
  interpretation (watch keys) parses them correctly rounded and renders
  numbers as JavaScript's `String(v)`. Identities cover client bytes: a
  producer retry must be byte-identical to be a duplicate, and a retry
  reformatted at the same sequence is `producer_sequence_reused` (409).

### JSON record fidelity change (September 2026)

- **Records written before this change** were stored as a serde_json
  re-encoding: whitespace removed, object keys sorted, duplicate keys
  collapsed (last wins), escapes normalised, and every non-integer number
  rewritten through a parse that was not correctly rounded, up to 2 ulp
  per store (a seal's final was stored twice, a dead-letter copy three
  times). They are immutable and are still served exactly as stored; the
  drift cannot be recovered.
- **Seal operation ids moved to `prisma-seal-v3`**, which hashes the
  final's stored client text instead of a re-serialisation (v2), so old and
  new ids never collide. A seal-with-final in flight across the rollout is
  a different operation on the new build: its retry is answered 409
  ("a seal with a final record is in flight") until the claim is abandoned
  after `SEAL_CLAIM_MS` (15 s) and the retry takes it over; the retry of a
  seal the old build completed is answered as `AlreadySealed`, not the
  idempotent success. Roll out when no descriptor owes a final
  (`SealState::owes_final`), or accept and release-note this.
- **Dead-letter copies** embed the source record's stored text, and a pass
  that finds the message's own `dlq:{consumer}:{message}` producer already
  committed at sequence 0 (`producer_sequence_reused`) settles the source
  lease: that sequence is the delivery. A copy committed by an earlier build
  just before a crash therefore no longer blocks its message for good.
- **Watch keys** render every number as the SDK's `String(v)`: integral
  values of 2^63 and beyond no longer saturate to `i64::MAX`, and decimals
  from 1e-6 are no longer written in exponent form.

## 7. Limitations

- **L1 Single-writer per stream** (and per shard): no multi-region active
  writes; a region-affine owner serves each shard (multi-region strategy: O7).
- **L2 Protocol subset (v1)**: generic profile only. Not yet ported from the
  TS implementation: evlog/metrics/otel-traces/state-protocol profiles,
  schema registry + lenses, `filter=` expressions, `since=` time seeks,
  search/aggregation companions, live/touch. Roadmap: O8.
- **L3 Sealing needs no key**: the sealer copies pages byte for byte, so a
  stream's pages are sealed within the age trigger (45 s) whether or not a
  keyed request follows.
- **L4 Segment objects are reclaimed by reference count**: each object's
  refcount row counts its live chunks; an object a consolidation or a purge
  leaves with none is deleted after a 10 min grace (C6). An object whose
  live chunks are under half its bytes is rewritten by the segment cleaner
  once its dead bytes pay for the copy within a month (about 295 KB at the
  −50% price basis): the live chunks are copied into a new object and the
  old one is released the same way. Below that floor, dead bytes stay
  until the object's last live chunk dies.
- **L5 Shard-log compression is per request** (layout 5): a request's
  records are compressed together in pages of up to 64 KiB before they are
  encrypted, and the segment objects hold the same pages. Requests of one small record,
  and data that is already compressed or random, do not shrink.
- **L6 Routing-key exposure**: routing keys are visible metadata (C10):
  each stored page's clear header names its routing key, and the seal
  directory's chunk summaries hold key fingerprints or blooms.
- **L7 Tigris dependency**: durability, latency, and CAS semantics all ride
  one provider (V2). The design is provider-portable (anything with
  conditional writes), but no second provider is wired.
- **L8 A fenced-but-alive old owner** may serve stale *reads* after a move
  (writes are impossible; sealed pages are immutable so responses are never
  wrong, only behind the head). The staleness window is BOUNDED to ≤ 5 s,
  not the manifest-poll interval: an owner only serves tail reads while it
  can prove recent ownership — any durable write in the last 5 s proves it
  (the CAS would have failed if fenced), and an idle owner revalidates via
  a conditional manifest HEAD before serving a tail older than 5 s. G5's
  cross-client read-your-writes therefore degrades to at most 5 s of
  bounded staleness during a move, and only for readers still pinned to
  the old owner by a stale route (R3 corrects them on the next request).
- **L9 Shard splits pause that shard's appends briefly** (queue-held up to
  the 2 s barrier hold while the owner flushes and clones; appends held past
  2 s receive retryable `503 shard_splitting` with `Retry-After: 1`, never
  written — edge change #249, `RUNBOOK.md`). Split frequency is inherently low
  (each split doubles that shard's headroom).

## 8. Open questions & assumptions to confirm

Resolved and promoted to the decision log: dynamic sharding (D3), ciphertext
at the CDN + SDK decryption (D19), external key/auth service with a baseline
CLI (D20), globally unique names at billions-of-streams scale (D21), 5 ms
flush interval (D22) and shared buckets, one bucket for every role since
2026-09-29 (D6). Conservative starting
numbers retained: 1,200 conns/instance on the 1 GiB class (10k was the
certification rung; revisit upward after an in-VPC ladder), 30 s max long-poll,
min 3 / max 64 instances.

**Decisions still needing confirmation**

- **O3 CDN choice & mechanics**: which CDN fronts this (does the chosen one
  support request coalescing for long-polls?); canonical chunk size
  (assumed ~1 MB / 1k records).
- **O4 Speculative-tail API shape**: SSE event names (`persisted`/`aborted`
  assumed), and whether long-poll mode also gets a speculative variant.
- **O7 Multi-region**: Tigris is global; are instances single-region (assumed)
  with latency-based routing later, or do we want region-pinned shards?
- **O8 Protocol roadmap**: which of L2's features are commitments (evlog
  profile? filters?) and in what order.
- **O10 Billing dimensions**: assumed logical-bytes appended + storage
  (logical or physical?) + egress-ish read bytes; G10 supports all three.
- **O11 Key-service interface**: D20 defers key lifecycle/authn to an
  external service; its API contract (issue, rotate, revoke, wrong-key error
  mapping — AEAD failure → `403` assumed) needs defining once the CLI
  baseline exists. Per-customer stream quotas (≤ 1M, D21) are enforced where
  — registry CAS or the external service?
- **O12 Provider commitments**: contract-level per-prefix request-rate and
  volume-pricing commitments from Tigris (OPERATIONS.md §1 parameterizes
  the SLA and unit-economics math on these).
- **O14 (GA gate) SlateDB performance defects**: (a) the
  fence/reopen-correlated per-DB durable-watermark degradation
  (EXPERIMENT-PILOT runs 3–4; 25 ms flush cut incidence ~16×, now
  self-heals, but 773 ms excursions remain and the 250 ms ack-p99 SLO is
  exposed); (b) ~~L0-compaction throughput~~ **RESOLVED (bench round 2)**
  — the "near-zero compaction progress" was misattributed: the flusher was
  gated by `l0_max_ssts_per_key` (default 8; per-key L0 overlap == L0
  count for an ordered stream) plus a stale manifest view (60 s poll).
  With the per-key cap raised (the server now always sets it to
  `L0_MAX_SSTS`) and `MANIFEST_POLL_MS=1–2 s`, one
  stream sustains 50+ MB/s locally. Remaining upstream ask: flusher
  should learn compaction results via in-process notification, not
  manifest polling, and write-stall must surface as 429s (§12 backstop),
  not hangs.
- **O15 (GA gate) Speculative-tail API shape (O4)**: event names and the
  long-poll variant of D11 are public API; close before shipping D11.
- **O13 Customer-scoped stream naming — RESOLVED**: descriptors are
  container-scoped under `registry/v5/containers/<container>/streams/` (§6,
  `src/registry.rs`, `docs/MULTITENANCY.md`, edge change #253), removing the
  cross-tenant existence oracle and squatting surface.


**Technical verification items** — executed against live Tigris
(single-region Singapore) on 2026-07-08; full results and methodology in
[VERIFICATION.md](./VERIFICATION.md).

- **V1** Block-transformer coverage — ✅ **pass** (source-verified): data,
  index, filter, and stats blocks are all transformed; routing keys in `k!`
  index entries are encrypted at rest. L6 resolved.
- **V2** Tigris conditional writes — ✅ **pass** (live): Create/Update CAS
  semantics exact, concurrent create race yields exactly one winner. G6's
  foundation verified. Live fencing test also passed (zombie writer rejected
  in 0 ms, nothing leaked).
- **V3** `wal_disable` — ✅ **pass** with a required pattern (finding F2):
  with WAL off there is no timer-driven memtable flush, so `await_durable`
  hangs below the L0 size threshold; the absorber must use non-durable
  writes + an explicit `flush()` before advancing `absorbed_through`.
- **V4** Idle per-open-DB overhead — ⚠️ **real, resolved by D23**: 8.26
  object-store ops/s per idle DB at defaults (~$10/month each at Tigris
  Class B prices) came from the default manifest-poll/compactor/GC loops.
  D23 removes those loops from every open handle; cost becomes per-shard
  baseline + per-activity. **V4b measured**: with the D23 profile, idle
  open DBs drop to **0.03 ops/s** (275× reduction; ~$1/month for a
  24-shard instance). Remaining to measure: ops-per-open/close cycle for
  transient history-DB opens (projected ~3 ops, amortized by absorption
  thresholds).
- **V5** CDN request coalescing — deferred pending CDN choice (O3).
- **V6** Compression — ✅ **target met, no dictionaries**: 64 KiB block zstd
  reaches 90.5% (evlog) / 92.4% (chat), within half a point of the old
  256 KiB segments; the per-record shard-log form is 15–24% as expected.
- **V7** Clone/union — ✅ **pass** (live): projection split is zero-copy
  (children = 2 objects), contents exactly partitioned, union re-merges
  correctly including post-split writes. ~4.7 s per op cross-border ⇒
  ~1 s expected in-region.
- **V8** Retired-parent GC — ◐ **partial**: checkpoint pinning confirmed;
  the long-horizon path (children compact → parent objects become
  GC-eligible) needs a soak test before unattended splits.
- **V9** Crypto envelope — ⚠️ **sound with two mandates**, folded into §3.7:
  a new streamKey on stream re-creation (with `streamEpoch` bound into HKDF
  so violations fail closed) and a keyVersion bump on rotation. Independent
  review still recommended before GA.
- **V10** Split-under-load pause — deferred to the split implementation;
  first timing input from V7 (in-region clone ≈ 1 s, so the quiesce window
  fits the append timeout in-region only — cross-region splits would need
  an async cutover; finding F3).

**New findings folded back into the design**

- **F1**: WAL replay is sequential object-store GETs; a post-bench restart
  with ~500 accumulated WAL SSTs took 25 s. `max_wal_flushes_before_l0_flush
  = 64` is now set explicitly in the server — it is the crash-recovery and
  shard-move time budget, not a tuning nicety.
- **F2/F3**: see V3/V10 above.

---

## Implementation status (updated 2026-12)

Authoritative launch verdicts live in [docs/READINESS.md](./docs/READINESS.md),
open work in [docs/reviews/2026-09-hardening/NEXT-WORK.md](./docs/reviews/2026-09-hardening/NEXT-WORK.md),
and the full wire contract in [docs/refactor/WIRE-MATRIX.md](./docs/refactor/WIRE-MATRIX.md).

- **Built — storage and shard engine (`LAYOUT_VERSION = 8`):**
  SlateDB 0.17.0 (`prisma/slatedb` fork) per-shard committer/acker pipeline
  with group-commit pump (`WAL_FLUSH_GAP_MS=100` write tier, D22); entity-tagged
  shard keyspaces (`src/keyspace.rs`, `src/shard/open_index.rs`); per-page
  zstd-1 + AES-256-GCM-SIV encryption (`src/crypto_page.rs`, `src/crypto.rs`);
  sealer moving unsealed pages to immutable segment objects with run-index
  folding (`src/shard/seal.rs`, `src/spill/`); refcount GC, 10-minute
  tombstone/expiry purge, and segment cleaner (`src/shard/seal/gc.rs`, edge
  changes #230/#231); maintenance backpressure and L0 watermark shedding;
  `streams-keys` CLI (`src/bin/keys.rs`).
- **Built — HTTP surfaces and SDK:**
  - `/v1/streams/{name}` product API (`src/product.rs`): typed collections,
    routing-key records, producer sessions, consumer groups (pull/settle/leases/DLQ),
    watches with signed observation URLs, generation-fenced sealing, `Streams-*` /
    `Prisma-*` header aliases (`src/header_alias.rs`).
  - `/v1/queues/{name}` native queues (`src/product/queues.rs`, `src/native_queue/`,
    [docs/QUEUES-DESIGN.md](./docs/QUEUES-DESIGN.md)).
  - `POST /v1/containers/{container}/live:wait` multiplexed long-poll
    (`src/product/live_wait.rs`) and `GET /v1/containers/{container}/usage`.
  - `/v1/stream/{name}` raw Durable Streams standards surface (internal-only
    under enforce; pinned upstream conformance suite: 332 pass, 6 skipped,
    [CONFORMANCE.md](./CONFORMANCE.md)).
  - `@prisma/streams` TypeScript SDK (`sdk/`, gated in CI on Node 18/22/24,
    Bun, and Deno).
- **Built — fleet, dynamic topology, and live delivery:**
  Heartbeat-based fleet membership and `overrides.json` ring of record
  (`src/fleet.rs`, `src/ownership.rs`), `desired.json` autoscaling with
  hysteresis, giver-first planned shard handoffs (edge #266), dynamic shard
  splits and merges with automated topology policy (`src/topology/`,
  `POST /operator/topology/{split,merge}`), and the LiveFeed SSE engine
  (`src/sse/`). Per-stream segment splitting (`src/scaler3.rs`) runs in
  standalone mode and is declined in fleet mode (edge #119).
- **Built — multitenancy, billing, and operations:**
  Enforce-mode per-request JWT principals and policy/grant feeds (`src/auth/`,
  `src/auth_feed.rs`), container-scoped registry and quotas (`src/quota/`),
  fair memory/in-flight shedding (`src/admission/`), usage ledger + read spool
  + rollup database (`src/billing.rs`, `src/rollup/`), durable audit and ops
  journals (`src/audit.rs`, `src/ops.rs`), bearer-gated `/operator` dashboard
  and `/v1/debug/*` routes (`src/operator.rs`, `src/http/debug.rs`), plus
  `deploy/cell-admin`, `deploy/issuer`, `deploy/cell-watch`, and Composer
  wrappers.
- **Not yet built / deferred:**
  Speculative tails (D11), detached compactor service (D17 — compaction runs
  embedded under `COMPACTOR_MAX_CONCURRENT=1` on 1 GiB), Tigris Archive-IR
  tiering (D10, COMPUTE-SPEC §7), backup/PITR copy actor and scrubber
  (`OPERATIONS.md` §2), global `cells.json` multi-cell layer and
  without-rewrite container transfer, per-stream max-age retention, invoice
  export and live-month billing reconciliation, CDN canonical chunking /
  `since=`, and external security review for GA (waived for public beta).

## Appendix: measured baseline

From [BENCHMARKS.md](./BENCHMARKS.md) (25 ms emulated object-store latency,
256 B records): appends at concurrency 1/64/256/1024 → 31/1,581/4,189/17,091
req/s at p50 30/36/61/54 ms, p99 ≤ 68 ms, zero errors; ~490 records per PUT
at c=1024; batched JSON appends 41k entries/s; ack→object-store-durability
gap 0 ms by construction (vs ~800 ms for the tuned TS implementation, whose
ack is local-SQLite only and which plateaued at ~187 req/s); warm reads
240–355 MB/s, cold replay 77 MB/s; full recovery from object storage alone
~3.6 s.
