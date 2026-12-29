//! The segment cleaner (layout 6, package 6's follow-up; the lead's ruling of
//! 2026-10-31 under the owner's delegation, DESIGN-cleaner rev 2 after Fable
//! 5.1's review): an object kept stored by a few live chunks (a long-lived
//! stream's, sealed beside streams that died) is rewritten. Its live chunks
//! are copied into a new object, which supersedes them (a newer object wins
//! an equal span, `spill::runindex::tiling`; a stream's contiguous chunks are
//! joined into one), and the old object is released through the
//! collector's decrements, pins and grace.
//!
//! The rule, `clean_pays`: rewrite when a month of the dead bytes' storage
//! costs more than the copy. For an object of `object_len` O bytes holding
//! `live_chunks` k chunks of `live_bytes` L bytes, the copy is one GET of the
//! old object's table, one ranged GET per live chunk, the copy object's PUT
//! and the batch's WAL flush (a second PUT), moving L bytes in (the cost
//! model charges transfer on PUT bytes only); it saves the D = O - L dead
//! bytes, for at least a month (a ledger's chunk pins its object for the
//! ledger's whole life, so the month is the floor of the saving). At the cost
//! model's -50% basis (`bench/k2cost/packing.py`: Class A $3.75e-6 and Class B
//! $0.375e-6 at the ab50 multiplier 0.5, storage $0.015 per GiB-month,
//! transfer $0.01 per GB):
//!
//! ```text
//! rewrite  <=>  D * s  >  2 * c_put + (k + 1) * c_get + t * L
//! s = 0.015 / 2^30 $/B-month,  t = 0.01 / 1e9 $/B,
//! c_put = 1.875e-6 $,  c_get = 1.875e-7 $
//! ```
//!
//! So an object needs at least ~295 KB dead (L -> 0, k = 1); a large one
//! would pay up to s / (s + t) ~ 58% live, and the rule refuses an object
//! half live or more, whatever the prices. Prices are code: a change of them
//! is a change of this rule and its test.
//!
//! The pass (`clean_pass`, one per collector tick while candidates wait):
//! - candidates come from the decrements (`stage_decrements` offers a row
//!   left non-zero) and the hourly recount, in a bounded set; an object is
//!   due once `purge_delay` passed since its last decrement (an expiry wave
//!   settles first), in object order;
//! - per due object: its table from one ranged GET of its tail; per stream
//!   of it, an `'H'` row skips the stream (its chunks are the purge's), else
//!   the reclaim's own live set (`live_entries` of `index_entries`) decides
//!   which chunks still count; an object whose remaining live chunks are all
//!   `'H'`-pinned backs off (from a tick or the purge delay, doubling to the
//!   recount's interval);
//! - a native queue (a stream with a queue state row; S3b-DESIGN §7.4, the
//!   cleaner ruling of 2026-11-16): live (`'H'` absent or Trimming, not
//!   deleting), its live set loses what its trim released, below
//!   `reclaimed`; Requested, Purged or deleting, it is the purge's. An object
//!   holding a queue chunk nothing holds any more waits for the trim (backs
//!   off), which reaches it once nothing holds a chunk before it. The saving
//!   counts a month when the copy holds an ordinary chunk, else until its
//!   queue chunks' latest hold (`clean_pays_over`); a queue's chunks are never
//!   joined in the copy;
//! - the live chunks are fetched (ranged GETs, self-verifying) and the copy
//!   object PUT before the refcount lock, within a pass budget of bytes and
//!   GETs, under the process's one merge permit: what a pass holds is inside
//!   the merge's budget line (`spill::budget::MERGE_BUFFER_BYTES`);
//! - under the lock every copied chunk is checked again (still in its
//!   stream's live set, a queue's `'H'` row read again, never from the
//!   gather); any change abandons the copy object whole (its claim drops, the
//!   sweep deletes it). Then one batch: the old objects' decrements, the
//!   copy's `'K'`, `'R'` and `'O'` rows; the copy's entries are published
//!   before it and withdrawn if it fails.
//!
//! No pass while the shard log is at its L0 watermark's yield mark.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::sync::{Mutex, PoisonError};

use bytes::Bytes;
use object_store::{ObjectStoreExt, PutMode, PutOptions, PutPayload};
use slatedb::WriteBatch;

use super::trim::{Hold, LiveQueue, QueueView};
use super::{GcError, duration_ms, lock};
use crate::shard::ShardEngine;
use crate::spill::directory::{self, DirEntry};
use crate::spill::gc::{self, Decrements, HeadState, Refcount};
use crate::spill::object::{self, ObjectId};
use crate::spill::object_table::{self, Table};
use crate::spill::postings::{self, Seeded, Summary};
use crate::spill::runindex::{self, Orphans};

// The rule in integers: both sides times 1e15 * 2^30 (no rounding):
//   D * 0.015 * 1e15  >  (2 * 1.875e-6 + (k + 1) * 1.875e-7 + L * 1e-11) * 1e15 * 2^30
/// Storage of one byte for a month, times 1e15 * 2^30 ($0.015 per GiB-month).
const STORAGE_BYTE_MONTH: u128 = 15_000_000_000_000;
/// One PUT, times 1e15 (Class A $3.75e-6 at the -50% basis); times 2^30 below.
const PUT: u128 = 1_875_000_000;
/// One GET, times 1e15 (Class B $0.375e-6 at the -50% basis).
const GET: u128 = 187_500_000;
/// Moving one byte in, times 1e15 ($0.01 per GB).
const TRANSFER_BYTE: u128 = 10_000;
const GIB: u128 = 1 << 30;

/// Whether rewriting an object of `object_len` bytes that holds `live_chunks`
/// chunks of `live_bytes` bytes saves more in a month than the copy costs,
/// and the object is less than half live.
pub(crate) fn clean_pays(object_len: u64, live_bytes: u64, live_chunks: u64) -> bool {
    if live_chunks == 0 || 2 * u128::from(live_bytes) >= u128::from(object_len) {
        return false;
    }
    let dead = u128::from(object_len - live_bytes);
    let copy =
        2 * PUT + (u128::from(live_chunks) + 1) * GET + TRANSFER_BYTE * u128::from(live_bytes);
    dead * STORAGE_BYTE_MONTH > copy * GIB
}

/// A month, the saving a rewrite counts at most (30 days).
pub(crate) const MONTH_MS: u64 = 30 * 24 * 3_600_000;

/// `clean_pays` with the dead bytes' storage saved for `saving_ms` rather
/// than a month (the cleaner ruling of 2026-11-16, Q3): a queue chunk frees
/// its object by itself once nothing holds it. Exactly `clean_pays` at a
/// month or more; never a rewrite whose comparison would overflow.
pub(crate) fn clean_pays_over(
    object_len: u64,
    live_bytes: u64,
    live_chunks: u64,
    saving_ms: u64,
) -> bool {
    if saving_ms >= MONTH_MS {
        return clean_pays(object_len, live_bytes, live_chunks);
    }
    if live_chunks == 0 || 2 * u128::from(live_bytes) >= u128::from(object_len) {
        return false;
    }
    let dead = u128::from(object_len - live_bytes);
    let copy =
        2 * PUT + (u128::from(live_chunks) + 1) * GET + TRANSFER_BYTE * u128::from(live_bytes);
    let saved = (dead * STORAGE_BYTE_MONTH).checked_mul(u128::from(saving_ms));
    let cost = (copy * GIB).checked_mul(u128::from(MONTH_MS));
    matches!((saved, cost), (Some(saved), Some(cost)) if saved > cost)
}

/// A rewrite rule with its saving horizon (`clean_pays_over`; tests rewrite
/// small objects).
pub(crate) type Rule = fn(u64, u64, u64, u64) -> bool;

/// Candidates held at most (the smallest dead bytes leave first).
const CANDIDATES: usize = 4096;
/// One pass's copies at most: live bytes and GETs.
const PASS_BYTES: u64 = 4 << 20;
const PASS_GETS: u64 = 64;
/// What a pass holds at most; a larger chunk is never copied.
const HELD_BYTES: u64 = 8 << 20;
const _: () = assert!(HELD_BYTES < crate::spill::budget::MERGE_BUFFER_BYTES);

#[derive(Clone, Copy, Debug)]
struct Candidate {
    row: Refcount,
    /// When its row was last decremented (a wave settles first).
    decremented_ms: u64,
    /// Skipped until then (its live chunks were all `'H'`-pinned).
    skip_until_ms: u64,
    backoff_ms: u64,
}

/// The partly dead objects the rule would rewrite (part of `GcState`).
#[derive(Default)]
pub(crate) struct Candidates {
    set: Mutex<BTreeMap<ObjectId, Candidate>>,
}

impl Candidates {
    /// A decrement left `id`'s row at `row` at `now_ms`.
    pub(crate) fn offer(&self, id: ObjectId, row: Refcount, now_ms: u64, pays: Rule) {
        let mut set = lock(&self.set);
        if !pays(row.object_len, row.live_bytes, row.live_chunks, MONTH_MS) {
            set.remove(&id);
            return;
        }
        set.insert(
            id,
            Candidate {
                row,
                decremented_ms: now_ms,
                skip_until_ms: 0,
                backoff_ms: 0,
            },
        );
        if set.len() > CANDIDATES {
            let dead = |c: &Candidate| c.row.object_len - c.row.live_bytes;
            let smallest = set.iter().min_by_key(|(_, c)| dead(c)).map(|(id, _)| *id);
            if let Some(id) = smallest {
                set.remove(&id);
            }
        }
    }

    /// The recount found `id` at `row`: a candidate it did not know yet is
    /// offered (one it knows keeps its times).
    pub(crate) fn seed(&self, id: ObjectId, row: Refcount, now_ms: u64, pays: Rule) {
        if !lock(&self.set).contains_key(&id) {
            self.offer(id, row, now_ms, pays);
        }
    }

    pub(crate) fn forget(&self, id: ObjectId) {
        lock(&self.set).remove(&id);
    }

    pub(crate) fn len(&self) -> usize {
        lock(&self.set).len()
    }

    /// The candidates due at `now_ms`, in object order.
    fn due(&self, now_ms: u64, quiet_ms: u64) -> Vec<(ObjectId, Refcount)> {
        lock(&self.set)
            .iter()
            .filter(|(_, c)| {
                c.decremented_ms.saturating_add(quiet_ms) <= now_ms && c.skip_until_ms <= now_ms
            })
            .map(|(id, c)| (*id, c.row))
            .collect()
    }

    /// `id`'s live chunks were all `'H'`-pinned: skip it a while, doubling
    /// from `first_ms` up to `most_ms`.
    fn back_off(&self, id: ObjectId, now_ms: u64, first_ms: u64, most_ms: u64) {
        if let Some(c) = lock(&self.set).get_mut(&id) {
            c.backoff_ms = (c.backoff_ms.saturating_mul(2)).clamp(first_ms.max(1), most_ms.max(1));
            c.skip_until_ms = now_ms.saturating_add(c.backoff_ms);
        }
    }
}

/// What one object holds that still counts.
enum Live {
    /// Its live chunks (none `'H'`-pinned), a copy of which pays.
    Chunks(Vec<DirEntry>),
    /// It waits: every live chunk is a dead stream's (the purge's to
    /// reclaim), a queue chunk of it is free (the trim's to give back), or a
    /// copy would not pay over its horizon.
    Pinned,
    /// Nothing to copy (its row zeroes, or it changed).
    Nothing,
}

/// A stream as the cleaner counts it: the entries that still count, and
/// its live queue when it is one.
struct Counted {
    entries: Vec<DirEntry>,
    queue: Option<LiveQueue>,
}

/// Each stream's counted entries, or `None` when its chunks are the purge's.
type LiveSets = HashMap<[u8; 16], Option<Counted>>;

/// A live queue's chunk in a candidate object: its queue's hash, the queue
/// as read, and its span.
type QueueChunk = ([u8; 16], LiveQueue, (u64, u64));

/// What a pass did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CleanReport {
    /// Old objects whose rows the copy zeroed.
    pub(crate) released: u64,
    pub(crate) copied_chunks: u64,
    pub(crate) abandoned: bool,
}

/// The chunks a pass copies: (old entry, its whole chunk's bytes).
type Copied = Vec<(DirEntry, Bytes)>;
/// Chunks by stream: gathered, and once the copy holds their bytes.
type ByStream<C> = BTreeMap<[u8; 16], Vec<C>>;

/// A copy object the store has: what its batch needs of it, and the entries it
/// supersedes.
struct CopyObject<'a> {
    claim: super::ObjectClaim<'a>,
    len: usize,
    chunks: Vec<object::EncodedChunk>,
    keys: Vec<Summary>,
    old: ByStream<DirEntry>,
}

impl ShardEngine {
    /// One cleaning pass (see the module).
    pub(crate) async fn clean_pass(&self) -> Result<CleanReport, GcError> {
        let gc = self.gc_state();
        if gc.clean.len() == 0 || gc.gate.collection_off() || self.layout.l0.at_yield_mark() {
            return Ok(CleanReport::default());
        }
        // Held while the pass holds chunks, and no lock is taken under it: a
        // merge waits for it with its shard's fold lock held, and a purge for
        // that lock with `refs` held.
        let Ok(one) = crate::spill::budget::merge_permit().acquire().await else {
            return Ok(CleanReport::default());
        };
        let copied = self.gather().await?;
        if copied.is_empty() {
            return Ok(CleanReport::default());
        }
        self.write_copy(copied, one).await
    }

    /// The due candidates' live chunks, fetched within the pass budget.
    async fn gather(&self) -> Result<Copied, GcError> {
        let gc = self.gc_state();
        let s = gc.settings();
        let now = crate::shard::now_ms().unsigned_abs();
        let first = duration_ms(s.purge_delay).max(duration_ms(s.tick));
        let most = duration_ms(s.totals_every);
        let mut sets = LiveSets::new();
        let mut copied = Copied::new();
        let mut budget = (0u64, 0u64);
        for (id, row) in gc.clean.due(now, duration_ms(s.purge_delay)) {
            if budget.0 >= PASS_BYTES || budget.1 >= PASS_GETS {
                break;
            }
            let chunks = match self.live_of(id, row, &mut sets).await? {
                Live::Chunks(chunks) => chunks,
                Live::Pinned => {
                    gc.clean.back_off(id, now, first, most);
                    continue;
                }
                Live::Nothing => {
                    gc.clean.forget(id);
                    continue;
                }
            };
            budget.1 = budget.1.saturating_add(1);
            let copyable: Vec<DirEntry> = chunks
                .into_iter()
                .filter(|e| u64::from(e.chunk_len) <= HELD_BYTES)
                .collect();
            if copyable.is_empty() {
                gc.clean.back_off(id, now, first, most);
                continue;
            }
            if !self.fetch_held(copyable, &mut copied, &mut budget).await? {
                break;
            }
        }
        Ok(copied)
    }

    /// Fetches `chunks` while the pass holds at most `HELD_BYTES`, judged
    /// before each GET; whether every one fit.
    async fn fetch_held(
        &self,
        chunks: Vec<DirEntry>,
        copied: &mut Copied,
        budget: &mut (u64, u64),
    ) -> Result<bool, GcError> {
        for e in chunks {
            let held = budget.0.saturating_add(u64::from(e.chunk_len));
            let fits = held <= HELD_BYTES;
            if !fits {
                return Ok(false);
            }
            let body = self.chunk_bytes(&e).await?;
            copied.push((e, body));
            budget.0 = held;
            budget.1 = budget.1.saturating_add(1);
        }
        Ok(true)
    }

    /// What of `id` (whose row is `row`) still counts: its table's chunks of
    /// streams in this shard's range, then per stream the reclaim's live set.
    async fn live_of(
        &self,
        id: ObjectId,
        row: Refcount,
        sets: &mut LiveSets,
    ) -> Result<Live, GcError> {
        let range = self.range();
        let entries = self.table_of(id, row.object_len).await?;
        let (mut live, mut pinned) = (Vec::new(), 0usize);
        let mut queued: Vec<QueueChunk> = Vec::new();
        // A child counts only its range's chunks of a shared object (L2).
        for entry in entries
            .into_iter()
            .filter(|e| range.contains(crate::keyspace::EntityHash::from_stored(e.hash)))
        {
            let Some(set) = self.live_set(entry.hash, sets).await? else {
                pinned += 1;
                continue;
            };
            let found = set
                .entries
                .iter()
                .find(|e| e.object == id && e.chunk_off == entry.offset);
            let Some(e) = found else {
                continue;
            };
            if let Some(q) = set.queue {
                queued.push((entry.hash, q, (e.first, e.last)));
            }
            live.push(e.clone());
        }
        if live.is_empty() {
            return Ok(if pinned == 0 {
                Live::Nothing
            } else {
                Live::Pinned
            });
        }
        let Some(saving) = self.saving_of(&queued, live.len() > queued.len()).await? else {
            return Ok(Live::Pinned);
        };
        let pays = self.gc_state().settings().clean_pays;
        if !pays(row.object_len, row.live_bytes, row.live_chunks, saving) {
            return Ok(Live::Pinned);
        }
        Ok(Live::Chunks(live))
    }

    /// The saving a copy of an object's live chunks counts (the cleaner
    /// ruling of 2026-11-16, Q3): a month when it holds an `ordinary` chunk,
    /// else until the latest hold of its `queued` chunks (at most a month);
    /// `None` when one of them is free: the object waits for the trim,
    /// whose decrement offers it again.
    async fn saving_of(
        &self,
        queued: &[QueueChunk],
        ordinary: bool,
    ) -> Result<Option<u64>, GcError> {
        let now = crate::shard::now_ms();
        let mut latest = now;
        for (hash, q, span) in queued {
            match self.chunk_hold(hash, *q, *span, now).await? {
                Hold::Free => return Ok(None),
                Hold::Until(t) => latest = latest.max(t),
            }
        }
        if ordinary {
            return Ok(Some(MONTH_MS));
        }
        let held = u64::try_from(latest - now).unwrap_or(0);
        Ok(Some(held.min(MONTH_MS)))
    }

    /// `id`'s chunk table: one ranged GET of its tail, a second only for a
    /// table longer than the tail.
    async fn table_of(
        &self,
        id: ObjectId,
        object_len: u64,
    ) -> Result<Vec<object::ChunkEntry>, GcError> {
        let store = |e: object_store::Error| GcError::Store(e.to_string());
        let path = object_store::path::Path::from(self.object_path_of(gc::ObjectKind::Segment, id));
        let mut from = object_len.saturating_sub(object_table::TAIL_BYTES);
        for _ in 0..2 {
            let tail = self
                .data_store
                .get_range(&path, from..object_len)
                .await
                .map_err(store)?;
            match object_table::decode_table(&tail, object_len).map_err(GcError::Index)? {
                Table::Chunks(entries) => return Ok(entries),
                Table::StartsAt(at) => from = at,
            }
        }
        Err(GcError::Index(format!("{id:?}: no table")))
    }

    /// `hash` as the cleaner counts it (`counted`), cached in `sets`.
    async fn live_set<'a>(
        &self,
        hash: [u8; 16],
        sets: &'a mut LiveSets,
    ) -> Result<Option<&'a Counted>, GcError> {
        if let std::collections::hash_map::Entry::Vacant(slot) = sets.entry(hash) {
            slot.insert(self.counted(hash).await?);
        }
        Ok(sets.get(&hash).and_then(Option::as_ref))
    }

    /// What of `hash` still counts, read now (S3b-DESIGN §7.4, the cleaner
    /// ruling of 2026-11-16, Q1 and Q4): an ordinary stream's live entries;
    /// a live queue's (a state row, not deleting; `'H'` absent or Trimming)
    /// less what its trim released, below `reclaimed`. `None` when its chunks
    /// are the purge's: `'H'` Requested or Purged, a deleting queue, or a
    /// Trimming row with no state row.
    async fn counted(&self, hash: [u8; 16]) -> Result<Option<Counted>, GcError> {
        let head = self.head_row(&hash).await?;
        if head.is_some_and(|h| h.state != HeadState::Trimming) {
            return Ok(None);
        }
        let queue = match self.queue_view(&hash).await? {
            QueueView::Live(q) => Some(q),
            QueueView::NotQueue if head.is_none() => None,
            QueueView::NotQueue | QueueView::Deleting => return Ok(None),
        };
        let mut entries =
            gc::live_entries(self.index_entries(hash).await?).map_err(GcError::Index)?;
        if let Some(head) = head {
            entries.retain(|e| e.last >= head.reclaimed);
        }
        Ok(Some(Counted { entries, queue }))
    }

    /// Which of `hashes` are native queues (a queue state row): their chunks
    /// are never joined in a copy.
    async fn queue_streams<'a>(
        &self,
        hashes: impl Iterator<Item = &'a [u8; 16]>,
    ) -> Result<BTreeSet<[u8; 16]>, GcError> {
        let mut queues = BTreeSet::new();
        for hash in hashes {
            if self.queue_view(hash).await? != QueueView::NotQueue {
                queues.insert(*hash);
            }
        }
        Ok(queues)
    }

    /// One chunk's bytes (a ranged GET, verified).
    async fn chunk_bytes(&self, e: &DirEntry) -> Result<Bytes, GcError> {
        let path =
            object_store::path::Path::from(self.object_path_of(gc::ObjectKind::Segment, e.object));
        let body = self
            .data_store
            .get_range(&path, e.chunk_off..e.chunk_off + u64::from(e.chunk_len))
            .await
            .map_err(|err| GcError::Store(err.to_string()))?;
        object::decode_chunk(&body)
            .map_err(|err| GcError::Index(format!("{:?}: {err:?}", e.object)))?;
        Ok(body)
    }

    /// Write `copied` as one copy object, its bytes let go with the permit
    /// `one` once the store has them, and commit it in place of them;
    /// abandoned whole when a copied chunk changed meanwhile.
    async fn write_copy(
        &self,
        copied: Copied,
        one: tokio::sync::SemaphorePermit<'static>,
    ) -> Result<CleanReport, GcError> {
        let copy = self.put_copy(copied).await?;
        drop(one);
        #[cfg(test)]
        self.gc_state().after_clean_put().await?;
        let gc = self.gc_state();
        let _refs = gc.refs.lock().await;
        if !self.still_live(&copy.old).await? {
            gc.counters.clean_abandoned.fetch_add(1, Ordering::Relaxed);
            return Ok(CleanReport {
                abandoned: true,
                ..CleanReport::default()
            });
        }
        self.commit_copy(&copy).await
    }

    /// Encodes `copied` as one copy object and PUTs it.
    async fn put_copy(&self, copied: Copied) -> Result<CopyObject<'_>, GcError> {
        let by_stream = by_stream(copied)?;
        let queues = self.queue_streams(by_stream.keys()).await?;
        let inputs = copy_inputs(&by_stream, &queues)?;
        let index = GcError::Index;
        let keys: Vec<Summary> = inputs
            .iter()
            .map(Summary::of)
            .collect::<Result<_, _>>()
            .map_err(index)?;
        let encoded = object::encode(&inputs).map_err(|e| GcError::Index(format!("{e:?}")))?;
        let claim = self.claim_object();
        let id = claim.id;
        let path = object_store::path::Path::from(self.object_path_of(gc::ObjectKind::Segment, id));
        self.data_store
            .put_opts(
                &path,
                encoded.parts.iter().cloned().collect::<PutPayload>(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| GcError::Store(e.to_string()))?;
        let entries = |(hash, chunks): ([u8; 16], Copied)| {
            (hash, chunks.into_iter().map(|(e, _)| e).collect())
        };
        Ok(CopyObject {
            claim,
            len: encoded.len,
            chunks: encoded.chunks,
            keys,
            old: by_stream.into_iter().map(entries).collect(),
        })
    }

    /// The copy's batch (the caller holds `refs`): the old chunks'
    /// decrements, the copy's `'K'`, `'R'` and `'O'` rows; its entries
    /// published before it, withdrawn if it fails.
    async fn commit_copy(&self, copy: &CopyObject<'_>) -> Result<CleanReport, GcError> {
        let id = copy.claim.id;
        let old: Vec<&DirEntry> = copy.old.values().flatten().collect();
        let mut superseded = Decrements::new();
        for e in &old {
            gc::decrement(&mut superseded, e);
        }
        let mut batch = WriteBatch::new();
        let zeroed = self.stage_decrements(&mut batch, &superseded).await?;
        let rows: Vec<(&object::EncodedChunk, &Summary)> =
            copy.chunks.iter().zip(&copy.keys).collect();
        batch.put(directory::directory_key(id), postings::encode(&rows));
        let row = Refcount {
            live_bytes: copy.chunks.iter().map(|c| u64::from(c.entry.len)).sum(),
            live_chunks: copy.chunks.len() as u64,
            created_ms: crate::shard::now_ms().unsigned_abs(),
            object_len: copy.len as u64,
        };
        batch.put(gc::refcount_key(id), gc::encode_refcount(&row));
        let orphans = Orphans {
            chunks: old.len() as u64,
            bytes: old.iter().map(|e| u64::from(e.chunk_len)).sum(),
        };
        batch.put(runindex::orphan_key(id), runindex::encode_orphans(orphans));
        let entries: Vec<([u8; 16], Seeded)> = copy
            .chunks
            .iter()
            .zip(&copy.keys)
            .map(|(c, k)| (c.entry.hash, Seeded::of(id, c, k)))
            .collect();
        self.publish_copy(&entries, true);
        if let Err(e) = self.write_decrements(batch, &zeroed).await {
            self.publish_copy(&entries, false);
            return Err(e);
        }
        self.unpublish_superseded(&copy.old);
        self.layout.seal.fold.note_orphans(id, orphans);
        let c = &self.gc_state().counters;
        c.cleaned.fetch_add(zeroed.len() as u64, Ordering::Relaxed);
        c.cleaned_chunks
            .fetch_add(orphans.chunks, Ordering::Relaxed);
        c.clean_copied_bytes
            .fetch_add(copy.len as u64, Ordering::Relaxed);
        c.clean_passes.fetch_add(1, Ordering::Relaxed);
        Ok(CleanReport {
            released: zeroed.len() as u64,
            copied_chunks: orphans.chunks,
            abandoned: false,
        })
    }

    /// Publish (or withdraw) a copy's directory entries.
    fn publish_copy(&self, entries: &[([u8; 16], Seeded)], publish: bool) {
        let mut dir = self
            .layout
            .seal
            .directory
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        for (hash, e) in entries {
            if publish {
                dir.insert(*hash, e.clone());
            } else {
                dir.remove(hash, e.last, e.object);
            }
        }
    }

    /// Remove superseded originals from the in-memory directory once the
    /// cleaner copy has committed (`S-3`), so `directory_window` never retains
    /// dead originals past its cut while truncating their live joined copy.
    fn unpublish_superseded(&self, old: &ByStream<DirEntry>) {
        let mut dir = self
            .layout
            .seal
            .directory
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        for (hash, entries) in old {
            for e in entries {
                dir.remove(hash, e.last, e.object);
            }
        }
    }

    /// Under the refcount lock: every copied chunk's stream still counts
    /// the chunk (`counted`, its `'H'` row read again now, never the
    /// gather's).
    async fn still_live(&self, by_stream: &ByStream<DirEntry>) -> Result<bool, GcError> {
        for (hash, chunks) in by_stream {
            let Some(live) = self.counted(*hash).await? else {
                return Ok(false);
            };
            let counted = |e: &DirEntry| {
                live.entries
                    .iter()
                    .any(|l| l.object == e.object && l.chunk_off == e.chunk_off)
            };
            if !chunks.iter().all(counted) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// The copied chunks by stream, in offset order.
fn by_stream(mut copied: Copied) -> Result<ByStream<(DirEntry, Bytes)>, GcError> {
    copied.sort_by_key(|(e, _)| (e.first, e.object));
    let mut by_stream = ByStream::new();
    for (e, body) in copied {
        let hash = object::decode_chunk(&body)
            .map_err(|err| GcError::Index(format!("{err:?}")))?
            .hash;
        by_stream.entry(hash).or_default().push((e, body));
    }
    Ok(by_stream)
}

/// The copy's inputs: a stream's chunks that continue each other become one
/// chunk, but a native queue's (`queues`) stay apart, as the sealer cut them
/// (S3b-DESIGN §7.4).
fn copy_inputs(
    by_stream: &ByStream<(DirEntry, Bytes)>,
    queues: &BTreeSet<[u8; 16]>,
) -> Result<Vec<object::ChunkInput>, GcError> {
    let mut inputs = Vec::new();
    for (hash, chunks) in by_stream {
        let mut start = 0;
        for i in 1..=chunks.len() {
            let ends = queues.contains(hash)
                || chunks
                    .get(i)
                    .is_none_or(|(e, _)| chunks[i - 1].0.last.saturating_add(1) != e.first);
            if ends {
                let run = &chunks[start..i];
                inputs.push(joined_input(*hash, run).map_err(GcError::Index)?);
                start = i;
            }
        }
    }
    Ok(inputs)
}

/// One chunk's input from `chunks` of `hash`, which must continue each other
/// from the first's first offset: every page of them, byte for byte.
fn joined_input(
    hash: [u8; 16],
    chunks: &[(DirEntry, Bytes)],
) -> Result<object::ChunkInput, String> {
    let mut pages = Vec::new();
    let mut max_ts = i64::MIN;
    let first = chunks.first().map_or(0, |(e, _)| e.first);
    let mut due = first;
    for (e, body) in chunks {
        let chunk = object::decode_chunk(body).map_err(|err| format!("{err:?}"))?;
        if chunk.hash != hash
            || chunk.first != due
            || chunk.first != e.first
            || chunk.last != e.last
        {
            return Err(format!(
                "chunk [{}, {}] does not continue at {due}",
                chunk.first, chunk.last
            ));
        }
        due = chunk.last.saturating_add(1);
        max_ts = max_ts.max(chunk.max_ts);
        pages.extend(chunk.pages);
    }
    Ok(object::ChunkInput {
        hash,
        first,
        max_ts,
        pages,
    })
}

#[cfg(test)]
mod queue_tests;
#[cfg(test)]
mod race_tests;
#[cfg(test)]
mod tests;
