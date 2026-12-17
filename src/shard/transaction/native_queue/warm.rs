//! A commit group's cold native queues (docs/QUEUES-DESIGN.md §6.1-§6.2):
//! what the group's operations on a queue will read from the shard log is
//! read before the group stages, together with its other cold streams'
//! loads (`prepare`), so the operations find it in the block cache instead
//! of waiting for the store one after another on the shard's one serial
//! commit path. A queue touched once an hour is cold at every touch, and
//! at every sweep its debt brings it to an hour later: its state row, its
//! index blocks and its settled rows have left the memtable and the cache.
use std::collections::BTreeSet;
use std::sync::Arc;

use super::stage::{NativeStage, index_range, key_time};
use crate::native_queue::{NqOp, keys};
use crate::shard::resident::{HotRow, HotRows, NativeHot};
use crate::shard::transaction::CommitTransaction;
use crate::shard::{ShardEngine, StreamHandle, now_ms};

/// What a group's operations on one native queue read before they stage.
#[derive(Default)]
pub(in crate::shard::transaction) struct NativeReads {
    /// The largest claim the group makes of the queue; 0 when it makes none.
    claim: usize,
    /// The offsets the group's settles name.
    settles: BTreeSet<u64>,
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
            NqOp::Settle { items } => {
                self.settles
                    .extend(items.iter().map(|item| item.token.offset));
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
}

impl CommitTransaction<'_> {
    /// Read what the group's operations on the native queue `hash` will
    /// read: its state row, the stored rows a claim's or a sweep's walk of
    /// each index reads, and each settled delivery's delivery row. Rows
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
        Self::warm_settles(&target, &mut seeded, &reads.settles).await;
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

    /// The delivery row of each settled delivery (`nq_settle_one`), which
    /// carries the message's facts, and the range rows holding them.
    async fn warm_settles(
        target: &WarmTarget<'_>,
        seeded: &mut Option<NativeHot>,
        offsets: &BTreeSet<u64>,
    ) {
        for &offset in offsets {
            let cached = target
                .handle
                .and_then(|h| h.hot(|hot| hot.native().is_some_and(|n| n.has_delivery(offset))))
                .unwrap_or(false);
            if cached {
                continue;
            }
            #[cfg(test)]
            crate::shard::test_support::held_native_row_read(&target.engine.prefix).await;
            match target
                .engine
                .db
                .get(keys::by_offset(target.hash, keys::DELIVERY, offset))
                .await
            {
                Ok(Some(raw)) => {
                    let bytes = raw.to_vec();
                    target.seed(seeded, |n| n.seed_delivery(offset, bytes));
                }
                Ok(None) => {}
                Err(_) => return,
            }
        }
        let range_indices: BTreeSet<u64> = offsets
            .iter()
            .map(|o| crate::native_queue::range::index_of(*o))
            .collect();
        for index in range_indices {
            Self::warm_range_index(target, seeded, index).await;
        }
    }

    /// The range row at the lane's frontier, which a claim or a sweep of
    /// the lane reads (`nq_range`). The lane's pages are unsealed in the
    /// handle the group loads beside this (S3b-DESIGN §6.1).
    async fn warm_lane(target: &WarmTarget<'_>, seeded: &mut Option<NativeHot>, st: &NativeStage) {
        let index = crate::native_queue::range::index_of(st.state.frontier);
        Self::warm_range_index(target, seeded, index).await;
    }

    async fn warm_range_index(target: &WarmTarget<'_>, seeded: &mut Option<NativeHot>, index: u64) {
        let cached = target
            .handle
            .and_then(|h| h.hot(|hot| hot.native().is_some_and(|n| n.has_range(index))))
            .unwrap_or(false)
            || seeded.as_ref().is_some_and(|n| n.has_range(index));
        if cached {
            return;
        }
        #[cfg(test)]
        crate::shard::test_support::held_native_row_read(&target.engine.prefix).await;
        if let Ok(raw) = target
            .engine
            .db
            .get(keys::by_offset(target.hash, keys::RANGE, index))
            .await
        {
            let value = raw.map(|b| b.to_vec());
            target.seed(seeded, |n| n.seed_range(index, value));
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
mod tests {
    use super::NativeReads;
    use crate::native_queue::{NqOp, SettleItem, SettleKind, Token};

    #[test]
    fn batch_op_registers_child_claim_settle_and_sweep_reads() {
        let mut reads = NativeReads::default();
        reads.add(&NqOp::Batch(vec![
            NqOp::Settle {
                items: vec![
                    SettleItem {
                        token: Token {
                            offset: 7,
                            lease_gen: 1,
                        },
                        kind: SettleKind::Ack,
                        code: None,
                    },
                    SettleItem {
                        token: Token {
                            offset: 12,
                            lease_gen: 2,
                        },
                        kind: SettleKind::Release,
                        code: None,
                    },
                ],
            },
            NqOp::Claim {
                max: 5,
                max_bytes: 1024,
                lease_ms: None,
                prepared: Vec::new(),
            },
            NqOp::Sweep {
                prepared: Vec::new(),
            },
        ]));
        assert_eq!(reads.claim, 5);
        assert_eq!(
            reads.settles.iter().copied().collect::<Vec<_>>(),
            vec![7, 12]
        );
        assert!(reads.sweep);
    }
}
