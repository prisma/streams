//! The RSS write gate's peak sample for `/v1/debug/load` (GATE-DECISION-s22-join-2026-11-20 Addendum
//! 95). It is the largest of the 250 ms samples `record_rss_mb` keeps since the report last took it;
//! each take resets it to the current sample, so a read right after another still shows the level
//! then. The ops snapshot's peak (`ops::RSS_PEAK_MB`) is its own counter with its own reader. Two
//! readers of the load report share this one, as they share `inflight_peak`.
use super::AdmissionController;
use std::sync::atomic::Ordering;

impl AdmissionController {
    /// The largest sample the RSS write gate compared since the last take; the peak restarts at the
    /// current sample.
    pub(crate) fn take_rss_peak_mb(&self) -> u64 {
        let now = self.rss_mb();
        self.inner.rss_peak_mb.swap(now, Ordering::Relaxed).max(now)
    }
}
