//! Group-commit WAL flush pump and adaptive token-bucket pacer.
//!
//! Keeps sustained unfunded WAL PUTs strictly capped at `1 / gap` (`10 PUT/s`
//! at the `100 ms` default), while eliminating the `100 ms` gap tax for:
//! 1. **Interactive bursts:** up to [`WAL_BURST_TOKENS`] (`8`) rapid unfunded
//!    flushes start immediately at object-store PUT RTT, refilling at `1 / gap`.
//! 2. **Self-funding batches:** pending load `>= 128 KiB` or `>= 32` requests
//!    has already paid for its own Class A WAL PUT at owner pricing, so it
//!    bypasses the gap immediately (even waking mid-wait) and charges `0` tokens.
//!    Only requests that staged a write count (`CommitTransaction::stage`): an
//!    empty claim or a duplicate append pays for nothing.
//!
//! The batches the engine writes beside the committer (a fold's, a merge's, the
//! collectors': `seal::fold`) ride the same flushes, so they cost a WAL PUT only
//! on a shard with nothing else to flush.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use slatedb::config::{FlushOptions, FlushType};

use super::{ShardConfig, ShardEngine};

/// Pending payload bytes that self-fund one WAL PUT at owner pricing.
pub(crate) const WAL_SELF_FUND_BYTES: u64 = 128 * 1024;
/// Pending write requests that self-fund one WAL PUT whatever their bytes.
pub(crate) const WAL_SELF_FUND_REQS: u32 = 32;
/// Unfunded interactive burst depth (in `gap`-sized tokens).
pub(crate) const WAL_BURST_TOKENS: u32 = 8;

/// Deterministic start-to-start WAL flush pacer: token bucket of capacity
/// `WAL_BURST_TOKENS * gap` refilling at `1 token / gap`, with a zero-cost
/// early-flush bypass once pending load is self-funding.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WalFlushPacer {
    gap: Duration,
    credit: Duration,
    last_refill: Option<Instant>,
}

impl WalFlushPacer {
    pub(crate) fn new(gap: Duration) -> Self {
        Self {
            gap,
            credit: gap.saturating_mul(WAL_BURST_TOKENS),
            last_refill: None,
        }
    }

    pub(crate) fn is_self_funded(pending_reqs: u32, pending_bytes: u64) -> bool {
        pending_reqs >= WAL_SELF_FUND_REQS || pending_bytes >= WAL_SELF_FUND_BYTES
    }

    fn refill(&mut self, now: Instant) {
        if let Some(prev) = self.last_refill {
            let cap = self.gap.saturating_mul(WAL_BURST_TOKENS);
            self.credit = self
                .credit
                .saturating_add(now.saturating_duration_since(prev))
                .min(cap);
        }
        self.last_refill = Some(now);
    }

    /// How long to wait before starting a WAL flush for the current backlog.
    pub(crate) fn wait_for(
        &mut self,
        now: Instant,
        pending_reqs: u32,
        pending_bytes: u64,
    ) -> Duration {
        self.refill(now);
        if self.gap.is_zero() || Self::is_self_funded(pending_reqs, pending_bytes) {
            return Duration::ZERO;
        }
        self.gap.saturating_sub(self.credit)
    }

    /// Account for a WAL flush starting at `now`. Self-funded flushes spend
    /// zero burst credit; unfunded flushes spend one `gap` token.
    pub(crate) fn record_flush(&mut self, now: Instant, self_funded: bool) {
        self.refill(now);
        if !self_funded {
            self.credit = self.credit.saturating_sub(self.gap);
        }
    }
}

#[derive(Clone, Copy)]
struct PumpSettings {
    gap: Duration,
    gather: Duration,
    skip_reqs: u32,
    skip_bytes: u64,
}

#[derive(Clone, Copy)]
struct PendingLedger {
    target_seq: Option<u64>,
    reqs: u32,
    records: u64,
    bytes: u64,
}

impl ShardEngine {
    pub(super) fn spawn_wal_pump(self: &Arc<Self>, cfg: &ShardConfig) {
        if !cfg.wal_group_commit {
            return;
        }
        let settings = PumpSettings {
            gap: cfg.wal_flush_gap,
            gather: cfg.wal_post_ack_gather,
            skip_reqs: cfg.wal_gather_skip_reqs,
            skip_bytes: cfg.wal_gather_skip_bytes,
        };
        tracing::info!(
            shard = %self.prefix,
            gap_ms = u64::try_from(settings.gap.as_millis()).unwrap_or(u64::MAX),
            gather_ms = u64::try_from(settings.gather.as_millis()).unwrap_or(u64::MAX),
            "WAL group-commit pump on"
        );
        self.layout.seal.fold.pump_started();
        let pump = Arc::clone(self);
        self.spawn_required("pump", async move {
            pump.wal_pump_loop(settings).await;
        });
    }

    /// Snapshot pending handoff counts without unwrapping a poisoned lock
    /// (returning `None` exits the required pump task and fails closed). An
    /// index batch waiting for its flush (`seal::fold`) counts as one request.
    fn pending_ledger(&self) -> Option<PendingLedger> {
        let index = self
            .layout
            .seal
            .fold
            .index_target(self.db.status().durable_seq);
        let q = self.in_flight.lock().ok()?;
        let pending = q.pending();
        let reqs = pending
            .iter()
            .fold(0u32, |acc, g| acc.saturating_add(g.reqs));
        let records = pending
            .iter()
            .fold(0u64, |acc, g| acc.saturating_add(u64::from(g.records_n)));
        let bytes = pending
            .iter()
            .fold(0u64, |acc, g| acc.saturating_add(g.bytes));
        Some(PendingLedger {
            target_seq: pending.last().map(|g| g.seq).max(index),
            reqs: reqs.saturating_add(u32::from(index.is_some())),
            records,
            bytes,
        })
    }

    async fn wait_for_pacing(&self, pacer: &mut WalFlushPacer) -> Option<bool> {
        loop {
            if self.is_closed() {
                return None;
            }
            let ledger = self.pending_ledger()?;
            if ledger.target_seq.is_none() {
                return Some(false);
            }
            let wait = pacer.wait_for(Instant::now(), ledger.reqs, ledger.bytes);
            if wait.is_zero() {
                return Some(true);
            }
            let _woke = tokio::time::timeout(wait, self.pump_wake.notified())
                .await
                .is_ok();
        }
    }

    async fn wal_pump_loop(&self, settings: PumpSettings) {
        let mut status_rx = self.db.subscribe();
        let mut pacer = WalFlushPacer::new(settings.gap);
        loop {
            self.pump_wake.notified().await;
            if self.is_closed() {
                return;
            }
            match self.wait_for_pacing(&mut pacer).await {
                None => return,
                Some(false) => continue,
                Some(true) => {}
            }
            if !self
                .flush_one_batch(&mut status_rx, settings, &mut pacer)
                .await
            {
                return;
            }
        }
    }

    async fn flush_one_batch(
        &self,
        status_rx: &mut tokio::sync::watch::Receiver<slatedb::DbStatus>,
        settings: PumpSettings,
        pacer: &mut WalFlushPacer,
    ) -> bool {
        // Herd-settle: a synced herd's requests arrive within microseconds
        // of each other; up to 1 ms keeps them in one WAL while adding ~1 ms
        // to a solo write (Duration::ZERO yields immediately when gather is off).
        tokio::time::sleep(settings.gather.min(Duration::from_millis(1))).await;
        if self.is_closed() {
            return false;
        }
        let Some(ledger) = self.pending_ledger() else {
            return false;
        };
        pacer.record_flush(
            Instant::now(),
            WalFlushPacer::is_self_funded(ledger.reqs, ledger.bytes),
        );
        let res = self
            .db
            .flush_with_options(FlushOptions {
                flush_type: FlushType::Wal,
            })
            .await;
        if let Err(e) = res {
            if self.is_closed() {
                return false;
            }
            tracing::warn!(shard = %self.prefix, "group-commit WAL flush failed: {e}");
            tokio::time::sleep(Duration::from_millis(50)).await;
            return true;
        }
        self.pump_flushes.fetch_add(1, Ordering::Relaxed);
        self.pump_flushed_reqs
            .fetch_add(u64::from(ledger.reqs), Ordering::Relaxed);
        self.pump_flushed_records
            .fetch_add(ledger.records, Ordering::Relaxed);
        self.pump_flushed_bytes
            .fetch_add(ledger.bytes, Ordering::Relaxed);
        self.finish_pump_flush(status_rx, settings, ledger.target_seq)
            .await
    }

    /// Wait for the durable watermark barrier, dispatch acks, and run the
    /// adaptive post-ack gather window. Returns `false` when the pump should exit.
    async fn finish_pump_flush(
        &self,
        status_rx: &mut tokio::sync::watch::Receiver<slatedb::DbStatus>,
        settings: PumpSettings,
        target_seq: Option<u64>,
    ) -> bool {
        if settings.gather.is_zero() {
            return true;
        }
        let Some(target) = target_seq else {
            return true;
        };
        let seen = match tokio::time::timeout(
            Duration::from_millis(250),
            status_rx.wait_for(|s| barrier_ready(s.durable_seq, target, s.close_reason.is_some())),
        )
        .await
        {
            Ok(Ok(sref)) => {
                barrier_durable_seq(sref.durable_seq, sref.close_reason.is_some()).ok_or(false)
            }
            Ok(Err(_)) => Err(true),
            Err(_) => Err(false),
        };
        let durable_seq = match seen {
            Ok(seq) => seq,
            Err(true) => return false,
            Err(false) => return true,
        };
        let acked = self.dispatch_checked(durable_seq).await;
        self.pump_barrier_acked
            .fetch_add(u64::from(acked), Ordering::Relaxed);
        let elapsed_us = u64::try_from(self.epoch.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.ack_armed_at_us
            .store(elapsed_us.max(1), Ordering::Relaxed);
        self.maybe_gather_after_ack(settings).await
    }

    async fn maybe_gather_after_ack(&self, settings: PumpSettings) -> bool {
        let Some(before) = self.pending_ledger() else {
            return false;
        };
        if before.target_seq.is_none() {
            return true;
        }
        if should_skip_gather(
            before.reqs,
            before.bytes,
            settings.skip_reqs,
            settings.skip_bytes,
        ) {
            self.pump_gathers_skipped_busy
                .fetch_add(1, Ordering::Relaxed);
            return true;
        }
        self.pump_gathers.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(settings.gather).await;
        if self.is_closed() {
            return false;
        }
        let Some(after) = self.pending_ledger() else {
            return false;
        };
        self.pump_gathered_reqs.fetch_add(
            u64::from(after.reqs.saturating_sub(before.reqs)),
            Ordering::Relaxed,
        );
        true
    }
}

fn barrier_ready(durable_seq: u64, target: u64, closed: bool) -> bool {
    durable_seq >= target || closed
}

fn barrier_durable_seq(durable_seq: u64, closed: bool) -> Option<u64> {
    (!closed).then_some(durable_seq)
}

fn should_skip_gather(reqs: u32, bytes: u64, skip_reqs: u32, skip_bytes: u64) -> bool {
    reqs >= skip_reqs || bytes >= skip_bytes
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{
        WAL_BURST_TOKENS, WAL_SELF_FUND_BYTES, WAL_SELF_FUND_REQS, WalFlushPacer,
        barrier_durable_seq, barrier_ready, should_skip_gather,
    };

    #[test]
    fn barrier_and_gather_skip_helpers_hold_exact_boundaries() {
        assert!(!barrier_ready(10, 11, false));
        assert!(barrier_ready(10, 10, false));
        assert!(barrier_ready(5, 11, true));
        assert_eq!(barrier_durable_seq(10, false), Some(10));
        assert_eq!(barrier_durable_seq(5, true), None);

        assert!(!should_skip_gather(3, 99, 4, 100));
        assert!(should_skip_gather(4, 0, 4, 100));
        assert!(should_skip_gather(0, 100, 4, 100));
    }

    #[test]
    fn self_funding_thresholds_hold_exact_boundaries() {
        assert_eq!(WAL_SELF_FUND_BYTES, 131_072);
        assert!(!WalFlushPacer::is_self_funded(31, 131_071));
        assert!(WalFlushPacer::is_self_funded(32, 0));
        assert!(WalFlushPacer::is_self_funded(0, 131_072));
    }

    #[test]
    fn token_bucket_allows_burst_then_enforces_sustained_gap_and_caps_refill() {
        let gap = Duration::from_millis(100);
        let mut pacer = WalFlushPacer::new(gap);
        let t0 = Instant::now();

        // Full initial burst: 8 rapid unfunded flushes pay zero wait.
        for i in 0..WAL_BURST_TOKENS {
            assert_eq!(
                pacer.wait_for(t0, 1, 512),
                Duration::ZERO,
                "burst flush #{i} should not wait"
            );
            pacer.record_flush(t0, false);
        }
        // 9th unfunded flush at t0 must wait the full gap.
        assert_eq!(pacer.wait_for(t0, 1, 512), gap);

        // Partial refill: 30 ms elapsed leaves 70 ms to wait.
        let t30 = t0 + Duration::from_millis(30);
        assert_eq!(pacer.wait_for(t30, 1, 512), Duration::from_millis(70));

        // Full 1-token refill at 100 ms allows one more flush, then empty again.
        let t100 = t0 + gap;
        assert_eq!(pacer.wait_for(t100, 1, 512), Duration::ZERO);
        pacer.record_flush(t100, false);
        assert_eq!(pacer.wait_for(t100, 1, 512), gap);

        // Long idle caps refill at WAL_BURST_TOKENS (not unbounded).
        let t_idle = t100 + gap * (WAL_BURST_TOKENS + 5);
        for _ in 0..WAL_BURST_TOKENS {
            assert_eq!(pacer.wait_for(t_idle, 1, 512), Duration::ZERO);
            pacer.record_flush(t_idle, false);
        }
        assert_eq!(pacer.wait_for(t_idle, 1, 512), gap);
    }

    #[test]
    fn self_funded_flushes_bypass_empty_bucket_and_preserve_credit() {
        let gap = Duration::from_millis(100);
        let mut pacer = WalFlushPacer::new(gap);
        let t0 = Instant::now();

        // Drain 7 of 8 tokens so exactly 1 unfunded token remains.
        for _ in 0..(WAL_BURST_TOKENS - 1) {
            pacer.record_flush(t0, false);
        }
        // A self-funded flush (by bytes or reqs) waits 0 and spends 0 tokens.
        assert_eq!(pacer.wait_for(t0, 1, WAL_SELF_FUND_BYTES), Duration::ZERO);
        pacer.record_flush(t0, true);
        assert_eq!(pacer.wait_for(t0, WAL_SELF_FUND_REQS, 64), Duration::ZERO);
        pacer.record_flush(t0, true);

        // The 1 remaining unfunded token is still intact.
        assert_eq!(pacer.wait_for(t0, 1, 64), Duration::ZERO);
        pacer.record_flush(t0, false);
        // Now bucket is empty: unfunded waits full gap, self-funded still waits 0.
        assert_eq!(pacer.wait_for(t0, 1, 64), gap);
        assert_eq!(pacer.wait_for(t0, 1, WAL_SELF_FUND_BYTES), Duration::ZERO);
        assert_eq!(pacer.wait_for(t0, WAL_SELF_FUND_REQS, 64), Duration::ZERO);
    }

    #[test]
    fn zero_gap_never_waits() {
        let mut pacer = WalFlushPacer::new(Duration::ZERO);
        let t0 = Instant::now();
        for _ in 0..(WAL_BURST_TOKENS + 4) {
            assert_eq!(pacer.wait_for(t0, 1, 64), Duration::ZERO);
            pacer.record_flush(t0, false);
        }
    }
}
