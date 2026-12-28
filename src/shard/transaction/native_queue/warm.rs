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

use futures_util::StreamExt;

use super::stage::{NativeStage, family_range, index_range, key_time};
use crate::native_queue::delivery::DeliveryRow;
use crate::native_queue::{NqOp, SettleItem, keys};
use crate::shard::transaction::CommitTransaction;
use crate::shard::{ShardEngine, now_ms};

/// The rows of one queue a read-ahead keeps in flight.
const ROWS_AT_ONCE: usize = 16;

/// A row a group's operations read by its key.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Row {
    /// A message's delivery row, by its id, and the lease it names.
    Delivery(u64),
    /// The lease a token names: by its message's id and first deadline, else
    /// where the message's delivery row says it moved.
    Lease(u64, i64),
    /// What a scheduled message left: the row under its id, then the
    /// scheduled entry that row names.
    Scheduled(u64),
    /// The markers an offset may carry for the frontier.
    Marks(u64),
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
    /// Whether the group cancels messages: any may be leased.
    cancel: bool,
}

/// The families a sweep walks (`nq_sweep`), in its order.
const SWEPT: [u8; 4] = [keys::LEASES, keys::RETRIES, keys::AVAIL, keys::FAIL_EXPIRY];

impl NativeReads {
    /// Add what `op` will read.
    pub(in crate::shard::transaction) fn add(&mut self, op: &NqOp) {
        match op {
            NqOp::Claim { settle, max, .. } => {
                self.claim = self.claim.max(*max);
                self.leases(settle);
            }
            NqOp::Send { messages, .. } => {
                let tags = messages.iter().filter_map(|m| m.dedup_tag);
                self.rows.extend(tags.map(Row::Dedup));
            }
            NqOp::Settle { items } => self.leases(items),
            NqOp::Cancel { offsets } => {
                self.cancel = true;
                self.rows.extend(offsets.iter().copied().map(Row::Delivery));
                self.rows
                    .extend(offsets.iter().copied().map(Row::Scheduled));
                self.rows.extend(offsets.iter().copied().map(Row::Marks));
            }
            NqOp::Redrive {
                all: true, limit, ..
            } => self.redrive = self.redrive.max(*limit),
            NqOp::Redrive { offsets, .. } | NqOp::Discard { offsets } => {
                self.rows.extend(offsets.iter().copied().map(Row::Delivery));
            }
            NqOp::Sweep { .. } => self.sweep = true,
            _ => {}
        }
    }

    /// The leases `settle` names.
    fn leases(&mut self, settle: &[SettleItem]) {
        let leases = settle.iter().map(|item| item.token);
        self.rows
            .extend(leases.map(|lease| Row::Lease(lease.offset, lease.initial_deadline)));
    }
}

/// Context for warming one queue before a commit group stages.
struct WarmTarget<'a> {
    engine: &'a ShardEngine,
    hash: &'a [u8; 16],
}

impl WarmTarget<'_> {
    /// One stored row of the queue: `None` when there is none, or when it
    /// could not be read (staging reads it again and reports the error).
    async fn get(&self, key: Vec<u8>) -> Option<bytes::Bytes> {
        #[cfg(test)]
        crate::shard::test_support::held_native_row_read(&self.engine.prefix).await;
        self.engine.db.get(key).await.ok()?
    }

    async fn lease(&self, id: u64, deadline: i64) -> Option<bytes::Bytes> {
        self.get(keys::by_time(self.hash, keys::LEASES, deadline, id))
            .await
    }

    /// The delivery row of the message `id`, and the lease it says was moved.
    async fn delivery(&self, id: u64) {
        let row = self.get(keys::by_offset(self.hash, keys::DELIVERY, id));
        let row = row.await.map(|raw| DeliveryRow::decode(&raw));
        if let Some(Ok(DeliveryRow::Extended { deadline, .. })) = row {
            self.lease(id, deadline).await;
        }
    }

    /// Read `row`, leaving its block cached for the operation that stages.
    async fn read(&self, row: Row) {
        match row {
            Row::Delivery(id) => self.delivery(id).await,
            Row::Lease(id, deadline) => {
                if self.lease(id, deadline).await.is_none() {
                    self.delivery(id).await;
                }
            }
            Row::Marks(offset) => {
                for fam in [keys::SKIP_SCHEDULED, keys::CANCELLED] {
                    self.get(keys::by_offset(self.hash, fam, offset)).await;
                }
            }
            Row::Dedup(tag) => {
                self.get(keys::dedup(self.hash, &tag)).await;
            }
            Row::Scheduled(offset) => {
                let at = self.get(keys::by_offset(self.hash, keys::SCHEDULED_AT, offset));
                let at = at.await.and_then(|raw| <[u8; 8]>::try_from(&raw[..]).ok());
                if let Some(at) = at.map(i64::from_le_bytes) {
                    self.get(keys::by_time(self.hash, keys::AVAIL, at, offset))
                        .await;
                }
            }
        }
    }
}

impl CommitTransaction<'_> {
    /// Read what the group's operations on the native queue `hash` will
    /// read: its state row, the stored rows a claim's or a sweep's walk of
    /// each index reads, and the rows its other operations name. A row that
    /// cannot be read here is read again, and refuses its operation, when the
    /// operation stages.
    pub(in crate::shard::transaction) async fn warm_native(
        engine: &ShardEngine,
        hash: &[u8; 16],
        reads: &NativeReads,
    ) {
        let Ok(mut st) = NativeStage::load(engine, hash).await else {
            return;
        };
        if !st.exists {
            return;
        }
        let target = WarmTarget { engine, hash };
        if reads.claim != 0 {
            Self::warm_claim(&target, &mut st, reads.claim).await;
        }
        if reads.sweep {
            Self::warm_sweep(&target, &mut st).await;
        }
        if reads.cancel {
            let leased = usize::try_from(st.state.leased).unwrap_or(usize::MAX);
            Self::warm_index(engine, hash, &mut st, keys::LEASES, (leased, None)).await;
        }
        let failed = Self::warm_failed(&target, reads.redrive).await;
        let marked = st.state.cleanup_markers != 0;
        let named = reads.rows.iter().copied();
        let rows = named.filter(|row| marked || !matches!(row, Row::Marks(_)));
        let rows = rows.chain(failed);
        futures_util::stream::iter(rows)
            .map(|row| target.read(row))
            .buffer_unordered(ROWS_AT_ONCE)
            .collect::<()>()
            .await;
    }

    /// The stored rows a claim of at most `max` messages walks, of each
    /// index whose floor says something is due (`nq_candidates`).
    async fn warm_claim(target: &WarmTarget<'_>, st: &mut NativeStage, max: usize) {
        let t = now_ms().max(st.state.clock);
        let want = super::claim::due_want(max);
        for fam in super::claim::FAMILIES {
            if !st.state.floors.of(fam).is_some_and(|floor| *floor > t) {
                Self::warm_index(target.engine, target.hash, st, fam, (want, Some(t))).await;
            }
        }
        Self::warm_lane(target, st, want).await;
    }

    /// The stored rows a sweep walks: every family it sweeps, the retry
    /// index only once a retry's cycle deadline has come (`nq_sweep`).
    async fn warm_sweep(target: &WarmTarget<'_>, st: &mut NativeStage) {
        let t = now_ms().max(st.state.clock);
        let step = crate::native_queue::SWEEP_STEP;
        for fam in SWEPT {
            if fam != keys::RETRIES || st.state.floors.retry_cycle <= t {
                Self::warm_index(target.engine, target.hash, st, fam, (step, None)).await;
            }
        }
        let lane_due = st.state.lane_expire_at;
        if lane_due != 0 && lane_due <= t {
            Self::warm_lane(target, st, step).await;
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

    /// The markers a walk of the lane from its frontier meets (`nq_lane`), at
    /// most `limit` offsets on. The lane's pages are unsealed in the handle the
    /// group loads beside this (S3b-DESIGN §6.1).
    async fn warm_lane(target: &WarmTarget<'_>, st: &NativeStage, limit: usize) {
        if st.state.cleanup_markers == 0 {
            return;
        }
        let from = st.state.frontier;
        let to = from.saturating_add(u64::try_from(limit).unwrap_or(u64::MAX));
        for fam in [keys::SKIP_SCHEDULED, keys::CANCELLED] {
            let span = [from, to].map(|offset| keys::by_offset(target.hash, fam, offset));
            let [from, to] = span;
            Self::warm_scan(target.engine, (from, to), (limit, None)).await;
        }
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
        if let Some(range) = index_range(hash, fam, st) {
            Self::warm_scan(engine, range, read).await;
        }
    }

    /// The rows in `range`, at most as many as `read` says, through the first
    /// past its time when it gives one.
    async fn warm_scan(
        engine: &ShardEngine,
        range: (Vec<u8>, Vec<u8>),
        read: (usize, Option<i64>),
    ) {
        let ((from, to), (want, stop)) = (range, read);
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
