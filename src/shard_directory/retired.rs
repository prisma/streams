//! An open of a shard the installed topology retired while it ran (the lead's ruling L6; the drain
//! of confirm-94c92b22c, 2026-12-03). The open's fence fails it at the first retired verdict
//! (`topology::fence`), and the request that waited on it answers the retryable
//! `503 shard_retired` with `Retry-After: 0`, so its retry resolves the key against the topology
//! that retired the prefix, instead of waiting out its patience for a `503 shard_opening`.

use crate::sharddir::OpenOutcome;

/// The code of a request whose shard stopped being a leaf while it opened.
pub(crate) const SHARD_RETIRED: &str = "shard_retired";

impl super::ShardDirectory {
    /// `outcome`, or, when it did not serve and `prefix` is no longer a leaf of the installed
    /// topology (a merge or a split retired it while the open ran), `Wait{shard_retired, 0}`.
    pub(super) fn unless_retired(&self, prefix: &str, outcome: OpenOutcome) -> OpenOutcome {
        if matches!(outcome, OpenOutcome::Ready(_))
            || self.prefixes().shards.leaves.contains_key(prefix)
        {
            return outcome;
        }
        OpenOutcome::Wait {
            code: SHARD_RETIRED,
            retry_after_secs: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{OpenTiming, ShardDirectory};
    use super::SHARD_RETIRED;
    use crate::ownership::OwnershipService;
    use crate::sharddir::{EngineIncarnation, OpenOutcome};
    use std::time::Duration;

    /// A directory over the leaves `0` and `1` whose opener never runs.
    fn directory() -> ShardDirectory {
        let topology = crate::config::validation::InitialShards::new(2)
            .unwrap()
            .topology(1 << 20);
        let opener: crate::sharddir::OpenAt = Box::new(
            move |_prefix: String, _path: String, _inc: EngineIncarnation| {
                Box::pin(std::future::ready(Err(anyhow::anyhow!("must not open"))))
            },
        );
        ShardDirectory::new_at(
            topology.shards,
            OwnershipService::new(""),
            OpenTiming {
                open_deadline: Duration::from_secs(60),
                open_wait: Duration::from_millis(500),
            },
            |_notifier| opener,
        )
    }

    impl ShardDirectory {
        /// The most specific reason waiting on `prefix`'s open and how many callers wait: a DST
        /// learns from it which caller an open it parked is serving.
        pub(crate) fn waiting_on(
            &self,
            prefix: &str,
        ) -> (Option<crate::sharddir::open_reason::OpenReason>, usize) {
            self.inner.waiters.reason(prefix)
        }
    }

    fn answer(outcome: &OpenOutcome) -> (&'static str, u64, String) {
        match outcome {
            OpenOutcome::Ready(_) => ("ready", 0, String::new()),
            OpenOutcome::Wait {
                code,
                retry_after_secs,
            } => ("wait", *retry_after_secs, (*code).to_string()),
            OpenOutcome::Failed(error) => ("failed", 0, error.clone()),
        }
    }

    /// **Only a prefix that is no longer a leaf answers `shard_retired`.** Over the leaves `0` and
    /// `1`, a failed or slow open of the leaf `0` keeps its own answer; the same outcomes for
    /// `10`, no leaf, answer `Wait{shard_retired, 0}`.
    #[test]
    fn an_unserved_open_answers_shard_retired_only_off_the_leaves() {
        let dir = directory();
        let failed = || OpenOutcome::Failed("retired: x".to_string());
        let slow = || OpenOutcome::Wait {
            code: "shard_opening",
            retry_after_secs: 3,
        };
        let retired = ("wait", 0, SHARD_RETIRED.to_string());
        assert_eq!(
            answer(&dir.unless_retired("0", failed())),
            ("failed", 0, "retired: x".to_string())
        );
        assert_eq!(
            answer(&dir.unless_retired("0", slow())),
            ("wait", 3, "shard_opening".to_string())
        );
        assert_eq!(answer(&dir.unless_retired("10", failed())), retired);
        assert_eq!(answer(&dir.unless_retired("10", slow())), retired);
    }
}
