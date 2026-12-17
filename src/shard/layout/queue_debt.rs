//! Conservative in-memory upper bound on the shard's undeleted native-queue
//! deletion debt (`shard::queue_maintenance`).
//!
//! `capture_debt` scans the shard's roster and reads every rostered queue's
//! state row from one consistent snapshot. When the shard's total debt is far
//! below `FORCE_BYTES` and younger than `MAX_INTERVAL_MS`, re-scanning every
//! 30 s wastes cold SST reads on unchanged queues.
//!
//! This summary caches a conservative upper bound `(upper_bytes, earliest_ms)`
//! seeded from `capture_debt` and incremented by the committer whenever a
//! group stages new queue debt (`keep_hot_rows`). Any decrease (`ClearDebt`)
//! or test-only cache reset invalidates the bound back to unseeded, and a
//! poisoned lock fails closed to `None` (unseeded), so `maybe_collect` never
//! skips a pass that is due.
use std::sync::Mutex;

/// Newly staged queue debt across one commit group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DebtBatch {
    bytes: u64,
    earliest_ms: Option<i64>,
}

impl DebtBatch {
    /// Fold one queue's positive debt increase into this group's delta.
    pub(crate) fn add(&mut self, bytes: u64, oldest_at: i64) {
        if bytes > 0 {
            self.bytes = self.bytes.saturating_add(bytes);
            self.earliest_ms = min_opt(self.earliest_ms, Some(oldest_at));
        }
    }
}

#[derive(Default)]
pub(crate) struct QueueDebtSummary {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    seeded: bool,
    upper_bytes: u64,
    earliest_ms: Option<i64>,
    /// Most recent group's staged debt delta. Because the single committer
    /// calls `note_staged` before `db.write_with_options`, at most this one
    /// group can be absent from a `db.snapshot()` taken concurrently with it.
    prev: DebtBatch,
    /// Generation bumped by `begin_capture` and `invalidate`.
    epoch: u64,
    /// Conservative delta accumulated while a `capture_debt` snapshot is open
    /// (initialized from `prev` on `begin_capture`).
    pending: DebtBatch,
}

fn min_opt(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

impl QueueDebtSummary {
    /// Conservative `(upper_bytes, earliest_ms)` bound if seeded; `None` means
    /// the collector must run an authoritative `capture_debt`.
    pub(crate) fn bound(&self) -> Option<(u64, Option<i64>)> {
        let g = self.inner.lock().ok()?;
        g.seeded.then_some((g.upper_bytes, g.earliest_ms))
    }

    /// Record a commit group's newly staged queue debt delta before its write
    /// lands. Called on every group (even empty) so `prev` reflects only the
    /// single group whose write may still be in flight.
    pub(crate) fn note_staged(&self, batch: DebtBatch) {
        let Ok(mut g) = self.inner.lock() else {
            return;
        };
        g.prev = batch;
        if batch.bytes > 0 {
            if g.seeded {
                g.upper_bytes = g.upper_bytes.saturating_add(batch.bytes);
                g.earliest_ms = min_opt(g.earliest_ms, batch.earliest_ms);
            }
            g.pending.bytes = g.pending.bytes.saturating_add(batch.bytes);
            g.pending.earliest_ms = min_opt(g.pending.earliest_ms, batch.earliest_ms);
        }
    }

    /// Open a `capture_debt` snapshot window. Must be called before
    /// `db.snapshot()`.
    pub(crate) fn begin_capture(&self) -> Option<u64> {
        let mut g = self.inner.lock().ok()?;
        g.epoch = g.epoch.wrapping_add(1);
        g.pending = g.prev;
        Some(g.epoch)
    }

    /// Seed the bound from a completed `capture_debt` snapshot, folding in any
    /// debt staged concurrently with or right before the snapshot. Ignored if
    /// another capture or `invalidate` raced with this capture.
    pub(crate) fn finish_capture(
        &self,
        epoch: Option<u64>,
        snap_bytes: u64,
        snap_earliest: Option<i64>,
    ) {
        let Some(epoch) = epoch else {
            return;
        };
        let Ok(mut g) = self.inner.lock() else {
            return;
        };
        if g.epoch != epoch {
            return;
        }
        g.seeded = true;
        g.upper_bytes = snap_bytes.saturating_add(g.pending.bytes);
        g.earliest_ms = min_opt(snap_earliest, g.pending.earliest_ms);
    }

    /// Drop the cached bound so the next collector tick runs an authoritative
    /// `capture_debt`.
    pub(crate) fn invalidate(&self) {
        let Ok(mut g) = self.inner.lock() else {
            return;
        };
        g.seeded = false;
        g.epoch = g.epoch.wrapping_add(1);
    }
}

#[cfg(test)]
mod tests {
    use super::{DebtBatch, QueueDebtSummary};

    fn batch(bytes: u64, at: i64) -> DebtBatch {
        let mut b = DebtBatch::default();
        b.add(bytes, at);
        b
    }

    #[test]
    fn debt_batch_folds_only_positive_deltas_and_keeps_earliest() {
        let mut b = DebtBatch::default();
        b.add(0, 10);
        assert_eq!(b.bytes, 0);
        assert_eq!(b.earliest_ms, None);
        b.add(40, 200);
        b.add(60, 150);
        b.add(10, 300);
        assert_eq!(b.bytes, 110);
        assert_eq!(b.earliest_ms, Some(150));
    }

    #[test]
    fn summary_seeds_tracks_staged_growth_and_invalidates() {
        let s = QueueDebtSummary::default();
        assert_eq!(s.bound(), None);
        s.note_staged(batch(100, 500));
        assert_eq!(s.bound(), None, "unseeded stays unseeded until captured");

        // Group 1 was staged right before capture began (still in flight when
        // snapshot opened); snapshot saw 0, so finish_capture folds `prev`.
        let epoch = s.begin_capture();
        assert!(epoch.is_some());
        s.finish_capture(epoch, 0, None);
        assert_eq!(s.bound(), Some((100, Some(500))));

        // Group 2 adds more debt while seeded (older timestamp wins).
        s.note_staged(batch(50, 400));
        assert_eq!(s.bound(), Some((150, Some(400))));

        // Group 3 adds no debt: bound stays, and `prev` clears so a fresh
        // capture seeing 0 produces (0, None).
        s.note_staged(DebtBatch::default());
        assert_eq!(s.bound(), Some((150, Some(400))));
        let epoch = s.begin_capture();
        s.finish_capture(epoch, 0, None);
        assert_eq!(s.bound(), Some((0, None)));

        // Concurrent staged write during an open capture folds into the seed.
        let epoch = s.begin_capture();
        s.note_staged(batch(80, 900));
        s.note_staged(batch(20, 700));
        s.finish_capture(epoch, 10, Some(800));
        assert_eq!(s.bound(), Some((110, Some(700))));

        // Invalidation racing an open capture prevents stale seeding.
        let stale_epoch = s.begin_capture();
        s.invalidate();
        assert_eq!(s.bound(), None);
        s.finish_capture(stale_epoch, 5, Some(100));
        assert_eq!(s.bound(), None);

        // `None` epoch is ignored.
        s.finish_capture(None, 5, Some(100));
        assert_eq!(s.bound(), None);
    }

    #[test]
    fn poisoned_summary_fails_closed_to_unseeded() {
        let s = QueueDebtSummary::default();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _guard = s.inner.lock().unwrap();
                panic!("poison");
            }))
            .is_err()
        );
        assert_eq!(s.bound(), None);
        assert_eq!(s.begin_capture(), None);
        s.note_staged(batch(10, 100));
        s.finish_capture(Some(1), 10, Some(100));
        s.invalidate();
        assert_eq!(s.bound(), None);
    }
}
