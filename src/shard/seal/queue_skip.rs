//! Skip-sealing permanently resolved native-queue prefixes (edge change #288).
//!
//! A native queue's needed set is
//! `N = { o < frontier : o referenced } ∪ [frontier, ∞)` where a reference is
//! either an open `DELIVERY` row (leased, retrying, or failed) or an unresolved
//! scheduled message's `sbits` bit in its `RANGE` row. Because `frontier` only
//! moves forward and references are only ever created at or past `frontier`,
//! `N` only shrinks (`gc/trim.rs`).
//!
//! Reading durable `StateRow` first, durable `DELIVERY` second, and durable
//! `RANGE` `sbits` third has no torn-read window even for a scheduled message
//! leased between the `DELIVERY` and `RANGE` reads: `nq_claim_scheduled` leaves
//! `sbits` set when it creates `DELIVERY`, and `nq_end_message` clears `sbits`
//! and deletes `DELIVERY` in the same `WriteBatch`. Every offset in
//! `[from, skip_upto)` is therefore permanently outside `N` and can be retired
//! from `pending` by advancing `absorbed` without uploading a dead segment
//! chunk to object storage.
use slatedb::config::{DurabilityLevel, ReadOptions, ScanOptions};

use crate::native_queue::intervals::Released;
use crate::native_queue::keys;
use crate::native_queue::range::{RangeRow, SPAN, index_of};
use crate::native_queue::rows::StateRow;
use crate::shard::ShardEngine;
use crate::spill::directory::DirEntry;

fn remote_read() -> ReadOptions {
    ReadOptions {
        durability_filter: DurabilityLevel::Remote,
        ..Default::default()
    }
}

fn remote_scan() -> ScanOptions {
    ScanOptions {
        durability_filter: DurabilityLevel::Remote,
        ..crate::native_queue::scan_options()
    }
}

impl ShardEngine {
    /// Highest offset `sealed_from` in `[from, upto]` such that every offset in
    /// `[from, sealed_from)` is durably behind `frontier` and has neither an
    /// open `DELIVERY` row nor a scheduled `sbits` bit.
    ///
    /// Fails closed to `from` (upload normally) if the queue has no durable
    /// state row, is deleting, or holds an undecodable row.
    pub(super) async fn resolved_queue_prefix(
        &self,
        hash: &[u8; 16],
        from: u64,
        upto: u64,
    ) -> Result<u64, String> {
        let Some(raw) = self
            .db
            .get_with_options(keys::state(hash), &remote_read())
            .await
            .map_err(|e| e.to_string())?
        else {
            return Ok(from);
        };
        let Ok(state) = StateRow::decode(&raw) else {
            return Ok(from);
        };
        if state.deleting {
            return Ok(from);
        }
        let limit = upto.min(state.frontier);
        let Some(_) = limit.checked_sub(1).filter(|&l| l >= from) else {
            return Ok(from);
        };
        let delivery_cap = if state.leased == 0 && state.retrying == 0 && state.failed == 0 {
            limit
        } else {
            let Some(cap) = self.first_delivery_in(hash, from, limit).await? else {
                return Ok(from);
            };
            cap
        };
        let sbit_limit = limit.min(delivery_cap);
        let Some(last) = sbit_limit.checked_sub(1).filter(|&l| l >= from) else {
            return Ok(from);
        };
        let sbit_cap = if state.scheduled == 0 {
            sbit_limit
        } else {
            let Some(cap) = self.first_sbit_in(hash, from, last).await? else {
                return Ok(from);
            };
            cap
        };
        Ok(sbit_cap)
    }

    /// Lowest durable `DELIVERY` offset in `[from, limit)`, `Some(limit)` when
    /// none exists, or `None` if a key failed to decode (fail closed).
    async fn first_delivery_in(
        &self,
        hash: &[u8; 16],
        from: u64,
        limit: u64,
    ) -> Result<Option<u64>, String> {
        let start = keys::by_offset(hash, keys::DELIVERY, from);
        let end = keys::by_offset(hash, keys::DELIVERY, limit);
        let mut rows = self
            .db
            .scan_with_options(start..end, &remote_scan())
            .await
            .map_err(|e| e.to_string())?;
        let Some(kv) = rows.next().await.map_err(|e| e.to_string())? else {
            return Ok(Some(limit));
        };
        let prefix = keys::family(hash, keys::DELIVERY).len();
        Ok(keys::decode_offset_key(prefix, &kv.key))
    }

    /// Lowest durable scheduled `sbits` offset in `[from, last]`,
    /// `Some(last + 1)` when none exists, or `None` if a `RANGE` row failed to
    /// decode (fail closed).
    async fn first_sbit_in(
        &self,
        hash: &[u8; 16],
        from: u64,
        last: u64,
    ) -> Result<Option<u64>, String> {
        let limit = last + 1;
        for index in index_of(from)..=index_of(last) {
            let Some(raw) = self
                .db
                .get_with_options(keys::by_offset(hash, keys::RANGE, index), &remote_read())
                .await
                .map_err(|e| e.to_string())?
            else {
                continue;
            };
            let Ok(row) = RangeRow::decode(&raw) else {
                return Ok(None);
            };
            let lo = from.max(index * SPAN);
            let hi = limit.min((index + 1) * SPAN);
            if let Some(off) = (lo..hi).find(|&o| row.sbits.contains(o)) {
                return Ok(Some(off));
            }
        }
        Ok(Some(limit))
    }
}

/// Advance `released.reclaimed` across any skip-sealed offset gap that holds no
/// directory entry in `live` (all live chunks of the queue, including in-flight
/// seals), up to either the first remaining unreleased chunk or the highest
/// released interval when every live chunk is now released.
///
/// Offsets below the first unreleased live chunk (or below a released interval
/// when no unreleased chunk remains) with no entry in `live` were either
/// already folded after release or skip-sealed (never placed in any segment
/// object), so advancing `reclaimed` across them changes zero refcounts and
/// collapses disconnected `'k'` interval rows.
pub(super) fn advance_reclaimed_over_skip_gaps(live: &[DirEntry], released: &mut Released) {
    let target = match live
        .iter()
        .filter(|e| !released.holds(e.first, e.last))
        .map(|e| e.first)
        .min()
    {
        Some(next) => next,
        None => released
            .intervals()
            .last()
            .map_or(released.reclaimed, |iv| iv.last.saturating_add(1)),
    };
    if target > released.reclaimed {
        released.release(released.reclaimed, target - 1);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::advance_reclaimed_over_skip_gaps;
    use crate::native_queue::intervals::{Interval, Released};
    use crate::native_queue::keys;
    use crate::native_queue::range::{RangeRow, SPAN};
    use crate::native_queue::rows::StateRow;
    use crate::native_queue::{NqOp, NqOut, QueueConfig, SendMessage, SettleItem, SettleKind};
    use crate::shard::{ShardConfig, ShardEngine};
    use crate::spill::directory::{DirEntry, KeySummary};
    use crate::spill::object::ObjectId;

    fn chunk(first: u64, last: u64) -> DirEntry {
        DirEntry {
            first,
            last,
            object: ObjectId {
                home: 0,
                epoch: 1,
                seq: 1,
            },
            chunk_off: 0,
            chunk_len: 64,
            page_count: 1,
            max_ts_ms: 1,
            anchors: Vec::new(),
            keys: KeySummary::Keys(Vec::new()),
        }
    }

    async fn engine_with_fault(
        name: &str,
    ) -> (
        Arc<ShardEngine>,
        Arc<slatedb::Db>,
        Arc<crate::dst::FaultStore>,
    ) {
        let store = crate::dst::FaultStore::uniform(
            Arc::new(object_store::memory::InMemory::new()),
            0x288,
            crate::dst::FaultPlan::CLEAN,
        );
        let db = Arc::new(
            crate::keyspace::db_builder(name, store.clone())
                .with_settings(slatedb::config::Settings {
                    flush_interval: Some(std::time::Duration::from_secs(60)),
                    ..Default::default()
                })
                .build()
                .await
                .unwrap(),
        );
        let cfg = ShardConfig {
            wal_group_commit: true,
            wal_flush_gap: std::time::Duration::from_millis(2),
            ..Default::default()
        };
        let engine = ShardEngine::start(
            name.to_owned(),
            db.clone(),
            store.clone(),
            cfg,
            None,
            Default::default(),
        );
        (engine, db, store)
    }

    async fn flush_wal(db: &slatedb::Db) {
        db.flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::Wal,
        })
        .await
        .unwrap();
    }

    #[test]
    fn advance_reclaimed_collapses_leading_interior_and_trailing_skip_gaps() {
        // Unsorted live input: [4, 4] listed before unreleased [3, 3].
        let live = [chunk(4, 4), chunk(3, 3)];
        let mut r = Released::new(0, &[Interval { first: 4, last: 4 }]);
        advance_reclaimed_over_skip_gaps(&live, &mut r);
        assert_eq!(r.reclaimed, 3);
        assert_eq!(r.intervals(), [Interval { first: 4, last: 4 }]);

        // Retiring [3, 3] now absorbs [4, 4] immediately.
        r.release(3, 3);
        advance_reclaimed_over_skip_gaps(&live, &mut r);
        assert_eq!(r.reclaimed, 5);
        assert!(r.intervals().is_empty());

        // Interior skip-sealed gap [1, 4) between [0, 0] and already-retired [4, 4].
        let live2 = [chunk(0, 0), chunk(4, 4)];
        let mut r2 = Released::new(0, &[Interval { first: 4, last: 4 }]);
        advance_reclaimed_over_skip_gaps(&live2, &mut r2);
        assert_eq!(r2.reclaimed, 0);
        r2.release(0, 0);
        advance_reclaimed_over_skip_gaps(&live2, &mut r2);
        assert_eq!(r2.reclaimed, 5);
        assert!(r2.intervals().is_empty());

        // Empty live set with no intervals is a no-op.
        let mut r3 = Released::new(0, &[]);
        advance_reclaimed_over_skip_gaps(&[], &mut r3);
        assert_eq!(r3.reclaimed, 0);
        assert!(r3.intervals().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn resolved_queue_prefix_handles_span_boundaries_and_corrupt_rows() {
        let (engine, db, _store) = engine_with_fault("queue-skip-span").await;
        let h = [0x61u8; 16];
        // Absent StateRow fails closed to `from`.
        assert_eq!(engine.resolved_queue_prefix(&h, 0, 2).await.unwrap(), 0);

        // One-message window [0, 1) with frontier == 1 skip-seals to 1; frontier == 0 stays 0.
        let mut state = StateRow {
            cfg: QueueConfig::default(),
            project_id: Some(crate::shard::project("p")),
            ..StateRow::default()
        };
        db.put(keys::state(&h), state.encode()).await.unwrap();
        flush_wal(&db).await;
        assert_eq!(engine.resolved_queue_prefix(&h, 0, 1).await.unwrap(), 0);
        state.frontier = 1;
        db.put(keys::state(&h), state.encode()).await.unwrap();
        flush_wal(&db).await;
        assert_eq!(engine.resolved_queue_prefix(&h, 0, 1).await.unwrap(), 1);
        // Delivery at offset 1 in [0, 2) caps skip-seal at 1 (not 2) whenever any
        // delivery counter (leased, retrying, or failed) is non-zero.
        state.frontier = 2;
        db.put(keys::by_offset(&h, keys::DELIVERY, 1), b"x")
            .await
            .unwrap();
        for (leased, retrying, failed) in [(1, 0, 0), (0, 1, 0), (0, 0, 1)] {
            state.leased = leased;
            state.retrying = retrying;
            state.failed = failed;
            db.put(keys::state(&h), state.encode()).await.unwrap();
            flush_wal(&db).await;
            assert_eq!(engine.resolved_queue_prefix(&h, 0, 2).await.unwrap(), 1);
        }
        state.leased = 0;
        state.retrying = 0;
        state.failed = 0;
        db.delete(keys::by_offset(&h, keys::DELIVERY, 1))
            .await
            .unwrap();

        // High-offset SPAN = 4096 range row (index == 1) checks.
        state.frontier = 2 * SPAN;
        state.scheduled = 1;
        db.put(keys::state(&h), state.encode()).await.unwrap();
        let mut range = RangeRow::default();
        range.sbits.set(2 * SPAN - 1); // bit 4095 in index 1 (offset 8191)
        range.sched = range.sbits.count();
        db.put(keys::by_offset(&h, keys::RANGE, 1), range.encode())
            .await
            .unwrap();
        flush_wal(&db).await;
        // `from = 4095` has bit 4095 in index 0, NOT index 1; must stop at 8191, not 4095.
        assert_eq!(
            engine
                .resolved_queue_prefix(&h, SPAN - 1, 2 * SPAN)
                .await
                .unwrap(),
            2 * SPAN - 1
        );
        // sbit at 4099 in [4095, 4100) stops at 4099; sbit at 4096 stops at 4096.
        let mut r_hi = RangeRow::default();
        r_hi.sbits.set(SPAN + 3);
        r_hi.sched = r_hi.sbits.count();
        db.put(keys::by_offset(&h, keys::RANGE, 1), r_hi.encode())
            .await
            .unwrap();
        flush_wal(&db).await;
        assert_eq!(
            engine
                .resolved_queue_prefix(&h, SPAN - 1, SPAN + 4)
                .await
                .unwrap(),
            SPAN + 3
        );
        r_hi.sbits.set(SPAN);
        r_hi.sched = r_hi.sbits.count();
        db.put(keys::by_offset(&h, keys::RANGE, 1), r_hi.encode())
            .await
            .unwrap();
        flush_wal(&db).await;
        assert_eq!(
            engine
                .resolved_queue_prefix(&h, SPAN - 1, SPAN + 4)
                .await
                .unwrap(),
            SPAN
        );
        engine.begin_close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn resolved_queue_prefix_fails_closed_on_corrupt_rows() {
        let (engine, db, _store) = engine_with_fault("queue-skip-corrupt").await;
        let h = [0x64u8; 16];
        let state = StateRow {
            cfg: QueueConfig::default(),
            project_id: Some(crate::shard::project("p")),
            frontier: 2 * SPAN,
            leased: 1,
            scheduled: 1,
            ..StateRow::default()
        };
        db.put(keys::state(&h), state.encode()).await.unwrap();
        // Corrupt RANGE row fails closed to `from` when scheduled > 0.
        db.put(keys::by_offset(&h, keys::RANGE, 1), b"bad")
            .await
            .unwrap();
        flush_wal(&db).await;
        assert_eq!(
            engine
                .resolved_queue_prefix(&h, SPAN - 1, SPAN + 4)
                .await
                .unwrap(),
            SPAN - 1
        );
        // Corrupt DELIVERY key (9-byte suffix falls inside [0, 2) scan range, fails decode).
        let mut bad_deliv = keys::family(&h, keys::DELIVERY).to_vec();
        bad_deliv.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 1]);
        db.put(bad_deliv, b"x").await.unwrap();
        flush_wal(&db).await;
        assert_eq!(engine.resolved_queue_prefix(&h, 0, 2).await.unwrap(), 0);
        // Corrupt StateRow fails closed to `from`.
        db.put(keys::state(&h), b"bad").await.unwrap();
        flush_wal(&db).await;
        assert_eq!(engine.resolved_queue_prefix(&h, 0, 2).await.unwrap(), 0);
        engine.begin_close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn resolved_queue_prefix_skips_delivery_and_range_reads_when_counters_zero() {
        let (engine, db, _store) = engine_with_fault("queue-skip-zero-counters").await;
        let h = [0x65u8; 16];
        // Zero open deliveries and zero scheduled messages: durable StateRow proves
        // neither DELIVERY scans nor RANGE gets are needed in [0, frontier).
        // Plant corrupt DELIVERY and RANGE rows that would fail closed to 0 if read.
        let state = StateRow {
            cfg: QueueConfig::default(),
            project_id: Some(crate::shard::project("p")),
            frontier: 4,
            leased: 0,
            retrying: 0,
            failed: 0,
            scheduled: 0,
            ..StateRow::default()
        };
        db.put(keys::state(&h), state.encode()).await.unwrap();
        let mut bad_deliv = keys::family(&h, keys::DELIVERY).to_vec();
        bad_deliv.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 1]);
        db.put(bad_deliv, b"x").await.unwrap();
        db.put(keys::by_offset(&h, keys::RANGE, 0), b"bad")
            .await
            .unwrap();
        flush_wal(&db).await;
        assert_eq!(
            engine.resolved_queue_prefix(&h, 0, 4).await.unwrap(),
            4,
            "zero delivery/scheduled counters must skip DELIVERY scan and RANGE lookup"
        );
        // Any single nonzero counter must take the conservative scan/lookup path
        // (hitting the planted corrupt DELIVERY or RANGE row and failing closed to 0).
        for (leased, retrying, failed, scheduled) in
            [(1, 0, 0, 0), (0, 1, 0, 0), (0, 0, 1, 0), (0, 0, 0, 1)]
        {
            let nonzero = StateRow {
                leased,
                retrying,
                failed,
                scheduled,
                ..state.clone()
            };
            db.put(keys::state(&h), nonzero.encode()).await.unwrap();
            flush_wal(&db).await;
            assert_eq!(
                engine.resolved_queue_prefix(&h, 0, 4).await.unwrap(),
                0,
                "nonzero ({leased},{retrying},{failed},{scheduled}) must not skip scan/lookup"
            );
        }
        engine.begin_close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn resolved_queue_prefix_ignores_unflushed_memory_writes() {
        use crate::dst::{ObjClass, StoreOp};
        let (engine, db, store) = engine_with_fault("queue-skip-remote").await;
        let h = [0x62u8; 16];
        engine
            .submit_native_queue(
                h,
                NqOp::Create {
                    cfg: QueueConfig::default(),
                    project: crate::shard::project("p"),
                },
            )
            .await
            .unwrap();
        let send = NqOp::Send {
            messages: vec![SendMessage {
                envelope: bytes::Bytes::from_static(b"m0"),
                dedup_tag: None,
                deliver_at: None,
            }],
            subkey: [0x22; 32],
            key_version: 0,
        };
        engine.submit_native_queue(h, send).await.unwrap();
        let NqOut::Claimed { deliveries, .. } = engine
            .submit_native_queue(
                h,
                NqOp::Claim {
                    settle: Vec::new(),
                    max: 1,
                    max_bytes: 1 << 20,
                    lease_ms: Some(30_000),
                    prepared: Vec::new(),
                },
            )
            .await
            .unwrap()
        else {
            panic!("claim returns delivery");
        };
        // Frontier is durably 1 with durable DELIVERY at 0 -> skip prefix is 0.
        assert_eq!(engine.resolved_queue_prefix(&h, 0, 1).await.unwrap(), 0);

        // Hold WAL PUTs: an in-memory-only ack deletes DELIVERY in memory only;
        // `remote_scan()` MUST still see the durable DELIVERY row and return 0.
        let _hold = store.hold_class(StoreOp::Put, ObjClass::Wal, 16);
        let ack_opts = slatedb::config::WriteOptions::default();
        let mut batch = slatedb::WriteBatch::new();
        batch.delete(keys::by_offset(&h, keys::DELIVERY, deliveries[0].offset));
        db.write_with_options(batch, &ack_opts).await.unwrap();
        assert_eq!(
            engine.resolved_queue_prefix(&h, 0, 1).await.unwrap(),
            0,
            "remote_scan must not observe memory-only DELIVERY delete"
        );

        // Also verify `remote_read()` ignores a memory-only StateRow frontier advance.
        let h2 = [0x63u8; 16];
        let s2 = StateRow {
            cfg: QueueConfig::default(),
            project_id: Some(crate::shard::project("p")),
            frontier: 2,
            ..StateRow::default()
        };
        let mut b2 = slatedb::WriteBatch::new();
        b2.put(keys::state(&h2), s2.encode());
        db.write_with_options(b2, &ack_opts).await.unwrap();
        assert_eq!(
            engine.resolved_queue_prefix(&h2, 0, 2).await.unwrap(),
            0,
            "remote_read must not observe memory-only StateRow"
        );
        store.release_hold();
        // Now settle cleanly through the committer and confirm durable skip-seal sees 1.
        engine
            .submit_native_queue(
                h,
                NqOp::Settle {
                    items: vec![SettleItem {
                        token: crate::native_queue::Token {
                            offset: deliveries[0].offset,
                            lease_gen: deliveries[0].lease_gen,
                        },
                        kind: SettleKind::Ack,
                        code: None,
                    }],
                },
            )
            .await
            .unwrap();
        assert_eq!(engine.resolved_queue_prefix(&h, 0, 1).await.unwrap(), 1);
        engine.begin_close();
    }
}
