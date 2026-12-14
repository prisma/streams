//! Bounded latch for solo-sustained minority split candidates across a `live: 1 -> 2` join.
//!
//! When a one-member cell (`live == 1`, `fleet_max > 1`) sustains a minority of leaves over
//! `SOLO_SPLIT_LINE_PCT` (50%) and asks for a second instance (`Decision::AskInstance`), the new
//! member raises `split_line` to `split_line_pct` (70%), wiping `sustain.over` during
//! `FleetSettling` before the split can execute. Latching the already-sustained prefixes across
//! that join lets the requested split finish while staying bounded by load, incarnation
//! (`born_ms`), beat freshness, and wall-clock TTL.
use super::{Limits, View, fresh, over};

/// Latched `(prefix, born_ms)` pairs from a completed solo-line sustain.
pub(super) type LatchedLeaves = Vec<(String, i64)>;

/// Bounded latch of leaves that completed a solo-line split sustain and emitted `AskInstance`.
#[derive(Debug, Default)]
pub(super) struct SoloLatch {
    /// Latched `(prefix, born_ms)` entries.
    leaves: LatchedLeaves,
    /// Inclusive wall-clock deadline (`now_ms <= until_ms`).
    until_ms: i64,
}

impl SoloLatch {
    /// Prune expired, vanished, recreated, stale, or quiet latched leaves.
    pub(super) fn prune(&mut self, view: &View, at: &Limits) {
        if view.now_ms > self.until_ms {
            self.leaves.clear();
            return;
        }
        self.leaves.retain(|(prefix, born_ms)| {
            view.leaves.iter().any(|leaf| {
                leaf.prefix == *prefix
                    && leaf.born_ms == *born_ms
                    && fresh(view, at, leaf)
                    && over(&leaf.load, at.solo_split_line_pct)
            })
        });
    }

    /// Latch `leaves` (`(prefix, born_ms)`) from a completed solo-line sustain.
    pub(super) fn record(&mut self, now_ms: i64, at: &Limits, leaves: LatchedLeaves) {
        self.leaves = leaves;
        self.until_ms = now_ms.saturating_add(ttl_ms(at));
    }

    /// Whether `prefix` is currently latched from a completed solo split sustain.
    pub(super) fn contains(&self, prefix: &str) -> bool {
        self.leaves.iter().any(|(latched, _)| latched == prefix)
    }
}

/// Maximum lifetime of a solo split latch once `AskInstance` fires.
fn ttl_ms(at: &Limits) -> i64 {
    at.split_sustain_ms.max(at.cooldown_ms.saturating_mul(3))
}
