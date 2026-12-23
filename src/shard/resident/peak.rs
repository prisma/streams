//! The most stream handles a shard held between two heartbeats (the lead's ruling L3 on
//! GATE-DECISION-s22-join-2026-11-20, edge change #277). The beat's per-shard `resident_streams`
//! is the count the topology policy's split line judges on the `streams` axis. Taken at the beat,
//! it read the moment after or before the sealer's idle sweep: under a short idle window
//! (`HANDLE_IDLE_EVICT_SECS=10`, the ramp rig's compression of time) a shard that refilled between
//! sweeps read anywhere from half to nine tenths of its cap, and the owner's 20 s sustain never saw
//! three passes over its line (confirm-020827982, 40k). The beat now reads the most the shard held
//! since the previous beat: the count before each sweep since then, and the count now. With the
//! product's 600 s window the count does not saw, and the two readings are the same.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::super::ShardEngine;

/// The highest resident count noted since the last beat took it.
#[derive(Debug, Default)]
pub(crate) struct ResidentPeak(AtomicUsize);

impl ResidentPeak {
    /// The shard held `count` handles: kept if it is the most since the last take.
    fn note(&self, count: usize) {
        self.0.fetch_max(count, Ordering::Relaxed);
    }

    /// The most noted since the last take, or `now` if that is more; `now` is the next take's
    /// floor, so a beat after a quiet interval reads the count then.
    fn take(&self, now: usize) -> usize {
        self.0.swap(now, Ordering::Relaxed).max(now)
    }
}

impl ShardEngine {
    /// The sealer's idle sweep (`ShardEngine::evict_idle_handles`), noting the count it found
    /// first: between sweeps a load takes at most one handle out for the one it brings, so that is
    /// about the most the shard held since the sweep before. How many it dropped.
    pub(crate) fn evict_idle_noting(
        &self,
        idle: std::time::Duration,
        max_resident: usize,
    ) -> usize {
        self.layout.seal.resident_peak.note(self.resident_streams());
        self.evict_idle_handles(idle, max_resident)
    }

    /// The most stream handles this shard held since the last call: the heartbeat's per-shard
    /// `resident_streams`, read once per beat.
    pub(crate) fn resident_streams_peak(&self) -> usize {
        self.layout.seal.resident_peak.take(self.resident_streams())
    }
}

#[cfg(test)]
mod tests {
    use super::ResidentPeak;

    /// **A take reads the most noted since the last take, and the count now after that**: 5, then a
    /// sweep that found 12 and left 2, read 12; the next take with nothing noted reads the count
    /// then, 2; a count now above everything noted reads itself.
    #[test]
    fn a_take_reads_the_most_noted_since_the_last_and_floors_the_next_at_the_count_now() {
        let peak = ResidentPeak::default();
        peak.note(5);
        peak.note(12);
        assert_eq!(peak.take(2), 12);
        assert_eq!(peak.take(2), 2);
        peak.note(4);
        assert_eq!(peak.take(9), 9);
    }
}
