//! Skip-sealing permanently resolved native-queue prefixes (edge change #288).
//!
//! A native queue's needed set is
//! `N = { o < frontier : o referenced } ∪ [frontier, ∞)` where a reference is
//! either an open `DELIVERY` row (leased, retrying, or failed) or an unresolved
//! scheduled message's `sbits` bit in its `RANGE` row. Because `frontier` only
//! moves forward and references are only ever created at or past `frontier`,
//! `N` only shrinks (`gc/trim.rs`).
//!
//! Therefore, reading the queue's durable `StateRow` FIRST and its durable
//! references SECOND gives a sound lock-free over-approximation of `N`: every
//! offset in `[from, skip_upto)` is permanently outside `N` and can be retired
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
        let mut limit = upto.min(state.frontier);
        if limit <= from {
            return Ok(from);
        }
        let Some(delivery_cap) = self.first_delivery_in(hash, from, limit).await? else {
            return Ok(from);
        };
        limit = limit.min(delivery_cap);
        if limit <= from {
            return Ok(from);
        }
        let Some(sbit_cap) = self.first_sbit_in(hash, from, limit).await? else {
            return Ok(from);
        };
        Ok(limit.min(sbit_cap))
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

    /// Lowest durable scheduled `sbits` offset in `[from, limit)`,
    /// `Some(limit)` when none exists, or `None` if a `RANGE` row failed to
    /// decode (fail closed).
    async fn first_sbit_in(
        &self,
        hash: &[u8; 16],
        from: u64,
        limit: u64,
    ) -> Result<Option<u64>, String> {
        for index in index_of(from)..=index_of(limit - 1) {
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
            let lo = from.max(index.saturating_mul(SPAN));
            let hi = limit.min(index.saturating_add(1).saturating_mul(SPAN));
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
    let target = match live.iter().find(|e| !released.holds(e.first, e.last)) {
        Some(next) => next.first,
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
    use super::advance_reclaimed_over_skip_gaps;
    use crate::native_queue::intervals::{Interval, Released};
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

    #[test]
    fn advance_reclaimed_collapses_leading_interior_and_trailing_skip_gaps() {
        // Leading skip-sealed gap [0, 3) before held chunk [3, 3] and retired [4, 4].
        let live = [chunk(3, 3), chunk(4, 4)];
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
        // While [0, 0] is unreleased, reclaimed stays 0.
        advance_reclaimed_over_skip_gaps(&live2, &mut r2);
        assert_eq!(r2.reclaimed, 0);
        // Once [0, 0] retires, [1, 4) and [4, 4] collapse into reclaimed = 5.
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
}
