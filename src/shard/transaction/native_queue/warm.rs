//! A commit group's cold native queues (docs/QUEUES-DESIGN.md §6.1-§6.2):
//! what the group's operations on a queue will read from the shard log is
//! read before the group stages, together with its other cold streams'
//! loads (`prepare`), so the operations find it in the block cache instead
//! of waiting for the store one after another on the shard's one serial
//! commit path. A queue touched once an hour is cold at every touch, and
//! at every sweep its debt brings it to an hour later: its state row, its
//! index blocks and its settled rows have left the memtable and the cache.
//! The rows an operator's verb names are cold whenever it is used: a cancel
//! of 1,000 ids that read them one after another held the shard 1.7 s.
use std::collections::BTreeSet;
use std::sync::Arc;

use futures_util::StreamExt;

use super::stage::{NativeStage, family_range, index_range, key_time};
use crate::native_queue::{NqOp, keys};
use crate::shard::resident::{HotRow, HotRows, NativeHot};
use crate::shard::transaction::CommitTransaction;
use crate::shard::{ShardEngine, StreamHandle, now_ms};

/// The rows of one queue a read-ahead keeps in flight.
const ROWS_AT_ONCE: usize = 16;

/// A row a group's operations read by its key.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Row {
    /// The delivery row of the message at an offset.
    Delivery(u64),
    /// The range row of an index (`range::index_of`).
    Range(u64),
    /// What a scheduled message at an offset left: its by-offset row, then
    /// the scheduled entry that row names.
    Scheduled(u64),
    /// The dedup entry of a tag.
    Dedup([u8; 16]),
}

/// What a group's operations on one native queue read before they stage.
#[derive(Default)]
pub(in crate::shard::transaction) struct NativeReads {
    /// The largest claim the group makes of the queue; 0 when it makes none.
    claim: usize,
    /// The rows the group's operations name, each once.
    rows: BTreeSet<Row>,
    /// The most failed deliveries the group redrives without naming them; 0
    /// when it does not.
    redrive: usize,
    /// Whether the group sweeps the queue.
    sweep: bool,
}

/// The families a sweep walks (`nq_sweep`), in its order.
const SWEPT: [u8; 5] = [
    keys::LEASES,
    keys::RETRIES,
    keys::AVAIL,
    keys::FAIL_EXPIRY,
    keys::DEDUP_EXPIRY,
];

impl NativeReads {
    /// Add what `op` will read.
    pub(in crate::shard::transaction) fn add(&mut self, op: &NqOp) {
        match op {
            NqOp::Claim { max, .. } => self.claim = self.claim.max(*max),
            NqOp::Send { messages, .. } => {
                let tags = messages.iter().filter_map(|m| m.dedup_tag);
                self.rows.extend(tags.map(Row::Dedup));
            }
            NqOp::Settle { items } => self.messages(items.iter().map(|item| item.token.offset)),
            NqOp::Discard { offsets } => self.messages(offsets.iter().copied()),
            NqOp::Cancel { offsets } => {
                self.messages(offsets.iter().copied());
                self.rows
                    .extend(offsets.iter().copied().map(Row::Scheduled));
            }
            NqOp::Redrive {
                all: true, limit, ..
            } => self.redrive = self.redrive.max(*limit),
            // A redriven message keeps its reference: no range row is read.
            NqOp::Redrive { offsets, .. } => {
                self.rows.extend(offsets.iter().copied().map(Row::Delivery));
            }
            NqOp::Sweep { .. } => self.sweep = true,
            NqOp::Batch(ops) => {
                for sub in ops {
                    self.add(sub);
                }
            }
            _ => {}
        }
    }

    /// The rows an operation that ends messages reads: each one's delivery
    /// row, which carries its facts, and the range row holding it.
    fn messages(&mut self, offsets: impl Iterator<Item = u64>) {
        for offset in offsets {
            self.rows.insert(Row::Delivery(offset));
            let index = crate::native_queue::range::index_of(offset);
            self.rows.insert(Row::Range(index));
        }
    }
}

/// Context for warming one queue before a commit group stages.
struct WarmTarget<'a> {
    engine: &'a ShardEngine,
    hash: &'a [u8; 16],
    handle: Option<&'a Arc<StreamHandle>>,
}

impl WarmTarget<'_> {
    fn seed(&self, seeded: &mut Option<NativeHot>, f: impl FnOnce(&mut NativeHot)) {
        if let Some(hot) = seeded.as_mut() {
            f(hot);
            return;
        }
        let Some(h) = self.handle else {
            return;
        };
        h.hot(|hot| {
            if let Some(n) = hot.native_mut() {
                f(n);
            }
        });
    }

    /// Whether the handle's hot rows, or those seeded so far, hold a row.
    fn held(&self, seeded: Option<&NativeHot>, row: Row) -> bool {
        let holds = |hot: &NativeHot| match row {
            Row::Delivery(offset) => hot.has_delivery(offset),
            Row::Range(index) => hot.has_range(index),
            Row::Scheduled(_) | Row::Dedup(_) => false,
        };
        let resident = self
            .handle
            .and_then(|h| h.hot(|hot| hot.native().is_some_and(holds)));
        resident.unwrap_or(false) || seeded.is_some_and(holds)
    }

    /// One stored row of the queue: `None` when there is none, or when it
    /// could not be read (staging reads it again and reports the error).
    async fn get(&self, key: Vec<u8>) -> Option<Option<Vec<u8>>> {
        #[cfg(test)]
        crate::shard::test_support::held_native_row_read(&self.engine.prefix).await;
        let raw = self.engine.db.get(key).await.ok()?;
        Some(raw.map(|row| row.to_vec()))
    }

    /// Read `row`, leaving its block cached, and answer it when a handle can
    /// hold it (`seed_row`).
    async fn read(&self, row: Row) -> (Row, Option<Option<Vec<u8>>>) {
        let found = match row {
            Row::Delivery(offset) => {
                self.get(keys::by_offset(self.hash, keys::DELIVERY, offset))
                    .await
            }
            Row::Range(index) => {
                self.get(keys::by_offset(self.hash, keys::RANGE, index))
                    .await
            }
            Row::Dedup(tag) => self.get(keys::dedup(self.hash, &tag)).await,
            Row::Scheduled(offset) => {
                let at = self.get(keys::by_offset(self.hash, keys::SCHEDULED_AT, offset));
                let at = at.await.flatten();
                let at = at.and_then(|raw| <[u8; 8]>::try_from(raw).ok());
                if let Some(at) = at.map(i64::from_le_bytes) {
                    self.get(keys::by_time(self.hash, keys::AVAIL, at, offset))
                        .await;
                }
                None
            }
        };
        (row, found)
    }

    /// Leave a row read ahead where staging looks first.
    fn seed_row(&self, seeded: &mut Option<NativeHot>, row: Row, found: Option<Vec<u8>>) {
        match (row, found) {
            (Row::Delivery(offset), Some(raw)) => {
                self.seed(seeded, |n| n.seed_delivery(offset, raw));
            }
            (Row::Range(index), found) => self.seed(seeded, |n| n.seed_range(index, found)),
            _ => {}
        }
    }
}

impl CommitTransaction<'_> {
    /// Read what the group's operations on the native queue `hash` will
    /// read: its state row, the stored rows a claim's or a sweep's walk of
    /// each index reads, and the rows its other operations name. Rows
    /// already resident on `handle`'s `HotRows` are skipped. A successful
    /// lookup seeds the handle even when the row was absent. A failed
    /// lookup leaves staging to load the row and report any error.
    pub(in crate::shard::transaction) async fn warm_native(
        engine: &ShardEngine,
        hash: &[u8; 16],
        handle: Option<&Arc<StreamHandle>>,
        reads: &NativeReads,
    ) -> HotRow<NativeHot> {
        let target = WarmTarget {
            engine,
            hash,
            handle,
        };
        let mut seeded: Option<NativeHot> = None;
        // Discard any unconsumed absence from a group aborted before staging.
        let cached = handle.and_then(|h| h.hot(HotRows::take_native_state));
        let mut st = match cached {
            Some(HotRow::Hit(Some(state))) => NativeStage::from_cached(state),
            _ => {
                let Ok(st) = NativeStage::load(engine, hash).await else {
                    return HotRow::Miss;
                };
                if !st.exists {
                    return HotRow::Hit(None);
                }
                seeded = Some(NativeHot::new(st.state.clone()));
                st
            }
        };
        if reads.claim > 0 {
            Self::warm_claim(&target, &mut seeded, &mut st, reads.claim).await;
        }
        if reads.sweep {
            Self::warm_sweep(&target, &mut seeded, &mut st).await;
        }
        let failed = Self::warm_failed(&target, reads.redrive).await;
        let rows = reads.rows.iter().copied().chain(failed);
        Self::warm_rows(&target, &mut seeded, rows).await;
        seeded.map_or(HotRow::Miss, |hot| HotRow::Hit(Some(hot)))
    }

    /// The stored rows a claim of at most `max` messages walks, of each
    /// index whose floor says something is due (`nq_candidates`).
    async fn warm_claim(
        target: &WarmTarget<'_>,
        seeded: &mut Option<NativeHot>,
        st: &mut NativeStage,
        max: usize,
    ) {
        let t = now_ms().max(st.state.clock);
        let want = super::claim::due_want(max);
        for fam in super::claim::FAMILIES {
            if !st.state.floors.of(fam).is_some_and(|floor| *floor > t) {
                Self::warm_index(target.engine, target.hash, st, fam, (want, Some(t))).await;
            }
        }
        Self::warm_lane(target, seeded, st).await;
    }

    /// The stored rows a sweep walks: every family it sweeps, the retry
    /// index only once a retry's cycle deadline has come (`nq_sweep`).
    async fn warm_sweep(
        target: &WarmTarget<'_>,
        seeded: &mut Option<NativeHot>,
        st: &mut NativeStage,
    ) {
        let t = now_ms().max(st.state.clock);
        let step = crate::native_queue::SWEEP_STEP;
        for fam in SWEPT {
            if fam != keys::RETRIES || st.state.floors.retry_cycle <= t {
                Self::warm_index(target.engine, target.hash, st, fam, (step, None)).await;
            }
        }
        let lane_due = st.state.lane_expire_at;
        if lane_due != 0 && lane_due <= t {
            Self::warm_lane(target, seeded, st).await;
        }
    }

    /// The rows the group's operations name, `ROWS_AT_ONCE` at a time. A
    /// handle keeps a bounded number of them; the rest are found again in the
    /// blocks these reads cached.
    async fn warm_rows(
        target: &WarmTarget<'_>,
        seeded: &mut Option<NativeHot>,
        rows: impl Iterator<Item = Row>,
    ) {
        let cold: Vec<Row> = rows
            .filter(|row| !target.held(seeded.as_ref(), *row))
            .collect();
        let mut read = futures_util::stream::iter(cold)
            .map(|row| target.read(row))
            .buffer_unordered(ROWS_AT_ONCE);
        while let Some((row, found)) = read.next().await {
            if let Some(found) = found {
                target.seed_row(seeded, row, found);
            }
        }
    }

    /// The delivery rows a redrive of `limit` unnamed failed deliveries
    /// reads (`nq_failed_offsets`), found by the failure index it walks.
    async fn warm_failed(target: &WarmTarget<'_>, limit: usize) -> Vec<Row> {
        let mut out = Vec::new();
        if limit == 0 {
            return out;
        }
        let (from, to) = family_range(target.hash, keys::FAILED);
        let prefix = from.len();
        #[cfg(test)]
        crate::shard::test_support::held_native_index_read(&target.engine.prefix).await;
        let options = crate::native_queue::scan_options();
        let scan = target.engine.db.scan_with_options(from..to, &options);
        let Ok(mut rows) = scan.await else {
            return out;
        };
        while out.len() < limit
            && let Ok(Some(row)) = rows.next().await
        {
            let offset = keys::decode_time_key(prefix, &row.key).map(|(_, offset)| offset);
            out.extend(offset.map(Row::Delivery));
        }
        out
    }

    /// The range row at the lane's frontier, which a claim or a sweep of
    /// the lane reads (`nq_range`). The lane's pages are unsealed in the
    /// handle the group loads beside this (S3b-DESIGN §6.1).
    async fn warm_lane(target: &WarmTarget<'_>, seeded: &mut Option<NativeHot>, st: &NativeStage) {
        let index = crate::native_queue::range::index_of(st.state.frontier);
        Self::warm_rows(target, seeded, std::iter::once(Row::Range(index))).await;
    }

    /// The stored rows a walk of `fam` reads: from where it starts
    /// (`index_range`), at most `want` rows, through the first entry past
    /// `stop` when one is given (a claim's, `nq_due_scan`; a sweep's reads
    /// every row up to its limit, `nq_index_scan`).
    async fn warm_index(
        engine: &ShardEngine,
        hash: &[u8; 16],
        st: &mut NativeStage,
        fam: u8,
        read: (usize, Option<i64>),
    ) {
        let (want, stop) = read;
        let Some((from, to)) = index_range(hash, fam, st) else {
            return;
        };
        #[cfg(test)]
        crate::shard::test_support::held_native_index_read(&engine.prefix).await;
        let options = crate::native_queue::scan_options();
        let Ok(mut rows) = engine.db.scan_with_options(from..to, &options).await else {
            return;
        };
        for _ in 0..want {
            let Ok(Some(row)) = rows.next().await else {
                return;
            };
            #[cfg(test)]
            crate::shard::test_support::counted_native_index_row(&engine.prefix);
            if !stop.is_none_or(|t| key_time(&row.key).is_some_and(|at| at <= t)) {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests;
