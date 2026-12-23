//! The most stream handles a shard held between two heartbeats that nothing can evict: the count
//! the topology policy's split line judges on the `streams` axis (edge change #312, the peak from
//! the lead's ruling L3 on GATE-DECISION-s22-join-2026-11-20, edge change #277).
//!
//! A clean handle nothing holds is a cache entry: the shard gives it up at the next load past its
//! cap (`evict`), so a shard full of them is not full, and splitting it would double its cache and
//! relieve nothing. What fills a shard is the handles it cannot give up: those of streams with
//! unsealed records, and those a request holds.
//!
//! That count saws: a seal lets every unsealed stream go at once. Read at the beat alone it says
//! anything from none to all, and a split sustain that must find every pass over its line never
//! completes. So the sealer notes the count as each seal starts, when it is highest, and at its
//! idle sweep, and the beat reads the most noted since the beat before, or the count then.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::super::ShardEngine;

/// The highest count noted since the last beat took it.
#[derive(Debug, Default)]
pub(crate) struct UnevictablePeak(AtomicUsize);

impl UnevictablePeak {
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
    /// Note the handles nothing can evict now, for the next beat.
    pub(in crate::shard) fn note_unevictable(&self) {
        let peak = &self.layout.seal.unevictable_peak;
        peak.note(self.unevictable_streams());
    }

    /// The sealer's idle sweep (`ShardEngine::evict_idle_handles`), noting the count first. How
    /// many handles it dropped.
    pub(crate) fn evict_idle_noting(
        &self,
        idle: std::time::Duration,
        max_resident: usize,
    ) -> usize {
        self.note_unevictable();
        self.evict_idle_handles(idle, max_resident)
    }

    /// The most handles nothing could evict that this shard held since the last call: the
    /// heartbeat's per-shard `resident_streams`, read once per beat.
    pub(crate) fn unevictable_streams_peak(&self) -> usize {
        let peak = &self.layout.seal.unevictable_peak;
        peak.take(self.unevictable_streams())
    }
}

#[cfg(test)]
mod tests {
    use super::UnevictablePeak;

    /// **A take reads the most noted since the last take, and the count now after that**: 5, then a
    /// sweep that found 12 and left 2, read 12; the next take with nothing noted reads the count
    /// then, 2; a count now above everything noted reads itself.
    #[test]
    fn a_take_reads_the_most_noted_since_the_last_and_floors_the_next_at_the_count_now() {
        let peak = UnevictablePeak::default();
        peak.note(5);
        peak.note(12);
        assert_eq!(peak.take(2), 12);
        assert_eq!(peak.take(2), 2);
        peak.note(4);
        assert_eq!(peak.take(9), 9);
    }
}
