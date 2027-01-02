# Prisma Streams public beta: data posture

This page states what the public beta does with a customer's data, as
the code at the time of writing does it. It is the engineering half of
the beta's terms. **The legal statements a customer agrees to are to be
reviewed by Prisma legal**; the sections that need that review are
marked. Where this page and a design document disagree, this page
describes what runs, and the design document describes a target.

Limits, error answers and retry rules are in
[BETA-REFERENCE.md](BETA-REFERENCE.md).

## Where data lives

- One beta cell is one server on Prisma Compute and one Tigris bucket
  (`SLATE_S3_BUCKET`) in the cell's Compute project. Every stream's
  records, the registry of stream descriptors, the usage ledgers and the
  usage rollup are objects under one prefix (`PATH_PREFIX`) of that
  bucket. Source: `RUNBOOK.md` §11 ("Storage layout", "Usage
  databases").
- Projects, credentials and the allow-list are kept in a separate
  control bucket, and the access policy the cell reads in a separate
  feeds bucket (`deploy/cell-admin/README.md`, "The state in buckets").
- A bucket takes its Compute project's region when it is created, and a
  project cannot be moved to another region (`docs/OPS-RELEASE.md`,
  bucket placement rule). **The production region is not chosen yet**
  (NEXT-WORK "Public beta" item 8); it will be named here before the
  first customer is admitted. There is no multi-region copy.
- *To be reviewed by Prisma legal:* whether this is a data-residency
  commitment, and which sub-processors (Prisma Compute, Tigris) are
  named.

## What is encrypted, and with which keys

- **Record content.** The client sends its stream key with every
  request that reads or writes records (`Streams-Encryption-Key`, also
  accepted as `Prisma-Encryption-Key`; `docs/BETA-REFERENCE.md`, "Request
  headers"). The
  server derives per-routing-key subkeys from it and stores records in
  pages encrypted with AES-256-GCM-SIV (`src/crypto_page.rs`,
  `docs/crypto-page-v6.md`, `SPEC.md` §3.7). The server never writes the
  stream key to storage. It keeps a stream's key in memory for at most
  15 minutes after the last request that carried it (`KeyCache`,
  `KEY_TTL` in `src/history.rs`), and then forgets it.
- **What is not encrypted.** Each page's header is stored in clear: its
  routing key, first offset, record count, timestamp and key version.
  The registry keeps each stream's descriptor as plain JSON: its name,
  project, creation time, expiry, fork links and a fingerprint derived
  from the key (`PersistedDescriptor` in `src/registry.rs`;
  `StreamKey::fingerprint` in `src/crypto.rs`, which does not reveal the
  key). Object names and sizes are visible in the bucket. Routing keys
  are metadata, not secrets (`SPEC.md` C10).
- **Usage data.** Metering records (`_usage`) name the project and no
  stream (edge change #315); they, the operations journals and the audit journal are
  encrypted under the cell's own key, `USAGE_STREAM_KEY`, which the
  operator holds (`src/billing.rs`, `RUNBOOK.md` §12). The usage rollup
  and the read spool are databases in the same bucket that hold metering
  figures by project; they are not encrypted under a customer
  key.
- **Catalog cursors.** `STREAMS_CURSOR_KEY` signs the cursors of stream
  listings (`src/product.rs`, `product_list`). It encrypts nothing.
  Record cursors are signed with a key derived from the stream key
  (`src/product_cursor.rs`).

## What the operator can and cannot read

- With the bucket's keys alone, the operator cannot read record content:
  it is encrypted under keys derived from the customer's stream key,
  which is not stored. The operator can see stream names, routing keys,
  sizes, timestamps and usage.
- The server decrypts records while it serves a request that carries the
  key, and JSON and raw reads return plaintext over TLS. So content is
  unreadable to the operator **at rest**, not end to end: someone who
  controls the running server can see keys and content while requests
  are served. A client that wants content no server can read must
  encrypt it before it appends.
- The operator's own credentials (`AUTH_TOKEN`, the `/operator` and
  `/v1/debug` surfaces) show operational metadata and per-stream usage
  counters, never record content: they carry no stream key
  (`docs/refactor/WIRE-MATRIX.md` §3).
- The issuer keeps an audit of management actions with the Prisma user
  id and e-mail address of the person who acted
  (`deploy/issuer/audit.ts`). Entries are kept for 13 UTC calendar months:
  the issuer runs a bounded 6-hour retention fallback sweep that deletes
  entries strictly older than 13 months (idempotent alongside a control-bucket
  lifecycle rule if configured). *To be reviewed by Prisma legal:* the
  privacy notice for these.

## Retention

- Records are kept until their stream is deleted or expires. There is no
  per-record maximum age yet. A stream may be created with an expiry
  (`expiry: {idle}` or `{at}`), after which it ends as a deleted stream
  does (`docs/refactor/WIRE-MATRIX.md` §2.2). The segment-object storage
  stack (`LAYOUT_VERSION = 12`) is built; per-stream max-age retention
  policies remain unbuilt (NEXT-WORK item 2).
- Storage is unlimited: a project has no stored-bytes limit unless the
  operator sets it one as a cost guard (edge change #244;
  [LIMITS.md](LIMITS.md), [BETA-REFERENCE.md](BETA-REFERENCE.md)).

## Erasure, as built

- **At once:** a delete writes a tombstone in the registry
  (`src/application/creation/deletion.rs`). From then on the stream
  answers `404` or `410`, and nothing reads its records through the API.
  The server holds no stored copy of the stream key, so the remaining
  bytes are ciphertext nobody at Prisma can decrypt from storage. This
  is crypto-erasure from the operator's side. A customer who keeps the
  stream key could still decrypt a copy of those objects; destroying the
  key completes the erasure.
- **Later:** the stream's rows in its shard log (tail, unsealed pages,
  producers, sequence lanes) are deleted about 10 minutes after the delete,
  and each encrypted segment object is
  deleted once none of its chunks is live, after a further 10-minute grace
  (edge change #230; layout 6A package 6). An object that also holds other
  streams' live chunks stays until the segment cleaner rewrites it (once dead
  bytes exceed half the object and pay for the copy) or those sibling chunks
  die (`src/shard/seal/gc/clean.rs`). The descriptor's tombstone
  stays: it is Prisma's record. An expired
  stream becomes a deleted tombstone about 10 minutes after its expiry and
  is removed the same way (edge change #231). Until
  removal, the stream's name, routing keys and sizes stay visible to the
  operator (`SPEC.md` G8).
- A project's usage records stay in the usage ledgers and the rollup: they
  are Prisma's metering record. None names a stream.
- *To be reviewed by Prisma legal:* whether the built erasure path above
  (immediate crypto-erasure and API tombstone, ~10-minute shard-log purge,
  10-minute segment-object grace, dead chunks in shared segment objects
  that stay encrypted until the segment cleaner rewrites them or sibling
  chunks die, and retained tombstones) meets a deletion
  request under GDPR or a DPA.

## Availability and backups

- **One instance.** Each cell is one server with no spare. A deploy, a
  restart or a crash stops every project on the cell until it is back.
- **No SLA.** There is no availability or latency commitment during the
  beta. *To be reviewed by Prisma legal:* the disclaimer wording.
- **Backups:** none beyond the object store's own durability until the
  durability posture (NEXT-WORK "Public beta" item 18) is decided. The
  backup, point-in-time recovery and restore design in `OPERATIONS.md`
  §2 is not built (`RUNBOOK.md` §11). An operator error or a defect that
  deletes or corrupts objects cannot be undone today.
- No data reset is planned for the beta: the owner chose to open it after
  the segment-object storage cutover (NEXT-WORK "What the public beta is"),
  so no layout change forces one. That storage stack is built and the code
  writes **`LAYOUT_VERSION = 12`** (`src/registry.rs`, `src/shard/open_index.rs`,
  `src/keyspace.rs`), which comprises layout 6's sealer and segment objects,
  the container rename (edge change #253), and layout 8's entity-tagged
  keyspaces (`hash16 ‖ 'S'|'Q'|'V'`, sentinel `FF×16`) and shard identity row.
