//! Tests: where a fold or merge stops, and the faults a test injects.
#![cfg(test)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use super::{FoldError, FoldState};

/// Where a test stops a fold or merge: after its PUT, after the read-back,
/// after its batch is durable (before the set and directory change).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FoldStep {
    Put,
    Verified,
    Committed,
}

#[derive(Default)]
pub(crate) struct FoldHooks {
    pub(crate) abort_at: Mutex<Option<FoldStep>>,
    pub(crate) fail_puts: AtomicBool,
    /// Fail the next index batch before it reaches the log.
    pub(crate) fail_next_batch: AtomicBool,
    /// Fail the n-th index batch from now (1 = the next one; 0 = none).
    pub(crate) fail_nth_batch: std::sync::atomic::AtomicU64,
    /// Park every index batch before it reaches the log.
    pub(crate) batch_hold: Mutex<Option<Arc<crate::shard::seal::test_hooks::Hold>>>,
    /// Park the next index batch once it is applied to the log, before its WAL flush: written,
    /// not yet durable.
    pub(crate) written_hold: Mutex<Option<Arc<crate::shard::seal::test_hooks::Hold>>>,
}

impl FoldState {
    pub(super) fn check_abort(&self, step: FoldStep) -> Result<(), FoldError> {
        if *self.hooks.abort_at.lock().unwrap() == Some(step) {
            return Err(FoldError::Aborted(step));
        }
        Ok(())
    }

    pub(super) fn before_put(&self) -> Result<(), FoldError> {
        if self.hooks.fail_puts.load(Ordering::Relaxed) {
            return Err(FoldError::Store("injected PUT failure".into()));
        }
        Ok(())
    }

    pub(super) async fn before_batch(&self) -> Result<(), FoldError> {
        let hold = self.hooks.batch_hold.lock().unwrap().clone();
        if let Some(hold) = hold {
            hold.park().await;
        }
        let nth =
            self.hooks
                .fail_nth_batch
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1));
        if nth == Ok(1) || self.hooks.fail_next_batch.swap(false, Ordering::Relaxed) {
            return Err(FoldError::Store("injected batch failure".into()));
        }
        Ok(())
    }

    /// The pump owes a flush for the index batch at `seq`, just handed to it: checked at once, so
    /// a test fails a ledger that misses one instead of waiting out the rig's 60 s failsafe flush.
    pub(super) fn check_owed(&self, seq: u64) -> Result<(), slatedb::Error> {
        if self.index_target(seq - 1) >= Some(seq) {
            return Ok(());
        }
        Err(slatedb::Error::unavailable(
            "the pump owes an index batch no flush".to_string(),
        ))
    }

    /// The next index batch, applied and not yet flushed, parks at the hold a test set, once.
    pub(super) async fn after_write(&self) {
        let hold = self.hooks.written_hold.lock().unwrap().take();
        if let Some(hold) = hold {
            hold.park().await;
        }
    }
}

impl crate::shard::ShardEngine {
    /// Tests: the next index batch of this engine parks once it is applied to the log and before
    /// its WAL flush (written, not yet durable), until the returned hold is released.
    pub(crate) fn hold_next_written_batch(&self) -> Arc<crate::shard::seal::test_hooks::Hold> {
        let hold = crate::shard::seal::test_hooks::Hold::new();
        *self.layout.seal.fold.hooks.written_hold.lock().unwrap() = Some(hold.clone());
        hold
    }
}

/// Tests: an index batch is durable once its own awaited WAL flush returns,
/// so a test fails it when it is not (a missed flush) instead of waiting
/// out the rig's 60 s failsafe flush. Bounded by yields, not a timer, so a
/// paused test clock cannot fire it.
pub(crate) async fn durable_after_flush(
    handle: &slatedb::WriteHandle,
) -> Result<(), slatedb::Error> {
    use futures_util::FutureExt;
    let mut durable = Box::pin(handle.await_durable());
    for _ in 0..1_000 {
        if let Some(outcome) = durable.as_mut().now_or_never() {
            return outcome;
        }
        tokio::task::yield_now().await;
    }
    Err(slatedb::Error::unavailable(
        "an index batch was not durable after its WAL flush".to_string(),
    ))
}
