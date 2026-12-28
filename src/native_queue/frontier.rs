//! The frontier's step at one page (S3b-DESIGN §4.2, §5.3): what the
//! frontier does at the page it stands at, from the page's markers and the
//! clock. Pure, so that Kani checks it (KANI-110).

/// What the frontier does at a page it reaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AtFrontier {
    /// A scheduled message's: pass it; its entry or its delivery has it.
    Scheduled,
    /// Cancelled untaken: pass it, its bytes go.
    Cancelled,
    /// Untaken past its retention end: into the gap.
    Expired,
    /// Untaken and live: lease it, or stop.
    Live,
}

/// The markers a page's offset may carry (`keys::SKIP_SCHEDULED`,
/// `keys::CANCELLED`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Marks {
    pub scheduled: bool,
    pub cancelled: bool,
}

/// The frontier's step at a page sent at `ts` (its header's time, an immediate
/// message's `availableAt`), from its markers and the clock `t`.
pub(crate) fn at_frontier(marks: Marks, ts: i64, retention_ms: i64, t: i64) -> AtFrontier {
    if marks.scheduled {
        AtFrontier::Scheduled
    } else if marks.cancelled {
        AtFrontier::Cancelled
    } else if ts.saturating_add(retention_ms) <= t {
        AtFrontier::Expired
    } else {
        AtFrontier::Live
    }
}

#[cfg(kani)]
mod proofs;
