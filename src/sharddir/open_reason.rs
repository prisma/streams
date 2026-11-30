//! Why a shard log's open started (GATE-DECISION-s22-join-2026-11-20 Addendum 120, diagnosis
//! only). The gate starts an open on a task of its own, so the reason cannot travel with the open's
//! future: each caller registers its reason while it waits on the gate (`OpenWaiters::waiting`, its
//! guard), and the fenced open reads the reasons registered for its prefix when its log's open
//! starts (`topology::fence`'s start line). The reasons read are those of the callers waiting at
//! that moment: the caller that started the open among them, joined callers too.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

/// One caller's reason to open a shard log, most specific first: a line names the most specific
/// reason among those waiting.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum OpenReason {
    /// A split's open of its parent, before it starts (`topology::ops`).
    SplitParent,
    /// A split's open of a child at its publication (`topology::split`).
    SplitChild,
    /// A merge's open of a source half, before it starts (`topology::ops::merge`).
    MergeSource,
    /// A merge's open of its product (`topology::merge`).
    MergeProduct,
    /// The beat's open of a live intent's source (`fleet::heartbeat`).
    IntentSource,
    /// An open with an explicit patience (`ShardDirectory::open_or_wait`): the fleet tick's eager
    /// move-in and the billing sweep's discovery, when no more specific reason waits.
    Eager,
    /// A customer's request (`Adoption::External`).
    Request,
    /// Any other internal resolution (`Adoption::Internal`): a seal, a tombstone walk, a fence.
    Internal,
}

impl OpenReason {
    /// The reason's name on the line.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::SplitParent => "split_parent",
            Self::SplitChild => "split_child",
            Self::MergeSource => "merge_source",
            Self::MergeProduct => "merge_product",
            Self::IntentSource => "intent_source",
            Self::Eager => "eager",
            Self::Request => "request",
            Self::Internal => "internal",
        }
    }
}

/// The reasons of the callers now waiting on each prefix's open, one entry per waiting caller.
#[derive(Default)]
pub(crate) struct OpenWaiters(
    // mt-lint: allow(name-keyed-map): keys are shard prefixes (the gate's opens), never stream or tenant names.
    Mutex<HashMap<String, Vec<OpenReason>>>,
);

impl OpenWaiters {
    /// Register `reason` for `prefix` until the returned guard drops.
    pub(crate) fn waiting(self: &Arc<Self>, prefix: &str, reason: OpenReason) -> Waiting {
        let mut waiting = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        waiting.entry(prefix.to_string()).or_default().push(reason);
        Waiting {
            waiters: self.clone(),
            prefix: prefix.to_string(),
            reason,
        }
    }

    /// The most specific reason waiting on `prefix` and how many callers wait; `None` when none
    /// waits (an open no caller registered for: a test's gate, or a reopen after its callers gave
    /// up).
    pub(crate) fn reason(&self, prefix: &str) -> (Option<OpenReason>, usize) {
        let waiting = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        waiting.get(prefix).map_or((None, 0), |reasons| {
            (reasons.iter().min().copied(), reasons.len())
        })
    }
}

/// A caller's registered reason; dropping it ends the registration.
pub(crate) struct Waiting {
    waiters: Arc<OpenWaiters>,
    prefix: String,
    reason: OpenReason,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut waiting = self
            .waiters
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(reasons) = waiting.get_mut(&self.prefix) else {
            return;
        };
        if let Some(at) = reasons.iter().position(|r| *r == self.reason) {
            reasons.swap_remove(at);
        }
        if reasons.is_empty() {
            waiting.remove(&self.prefix);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{OpenReason, OpenWaiters};
    use std::sync::Arc;

    /// The line names the most specific reason among the callers waiting on the prefix, counts
    /// them, and forgets each caller when its guard drops: other prefixes are not read.
    #[test]
    fn the_most_specific_waiting_reason_names_the_open_until_its_caller_stops_waiting() {
        let waiters = Arc::new(OpenWaiters::default());
        assert_eq!(waiters.reason("01"), (None, 0));
        let request = waiters.waiting("01", OpenReason::Request);
        let child = waiters.waiting("01", OpenReason::SplitChild);
        let other = waiters.waiting("10", OpenReason::Eager);
        assert_eq!(waiters.reason("01"), (Some(OpenReason::SplitChild), 2));
        assert_eq!(waiters.reason("10"), (Some(OpenReason::Eager), 1));
        drop(child);
        assert_eq!(waiters.reason("01"), (Some(OpenReason::Request), 1));
        drop(request);
        drop(other);
        assert_eq!(waiters.reason("01"), (None, 0));
        assert_eq!(waiters.reason("10"), (None, 0));
        assert!(
            waiters.0.lock().is_ok_and(|w| w.is_empty()),
            "no prefix is kept once none waits"
        );
    }

    /// Two callers with one reason are two registrations: the first guard's drop leaves the second.
    #[test]
    fn two_callers_with_one_reason_are_counted_apart() {
        let waiters = Arc::new(OpenWaiters::default());
        let first = waiters.waiting("0", OpenReason::Internal);
        let second = waiters.waiting("0", OpenReason::Internal);
        assert_eq!(waiters.reason("0"), (Some(OpenReason::Internal), 2));
        drop(first);
        assert_eq!(waiters.reason("0"), (Some(OpenReason::Internal), 1));
        drop(second);
        assert_eq!(waiters.reason("0"), (None, 0));
    }

    /// Every reason has its own name, in the order of specificity.
    #[test]
    fn every_reason_names_itself() {
        let named: Vec<&str> = [
            OpenReason::SplitParent,
            OpenReason::SplitChild,
            OpenReason::MergeSource,
            OpenReason::MergeProduct,
            OpenReason::IntentSource,
            OpenReason::Eager,
            OpenReason::Request,
            OpenReason::Internal,
        ]
        .into_iter()
        .map(OpenReason::as_str)
        .collect();
        assert_eq!(
            named,
            [
                "split_parent",
                "split_child",
                "merge_source",
                "merge_product",
                "intent_source",
                "eager",
                "request",
                "internal"
            ]
        );
    }
}
