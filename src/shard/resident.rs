//! A resident stream handle and what it keeps beside its stream's state.
//!
//! A billed stream's billing meta is resident on the handle's applied tail
//! (layout 6, f3: `billing_for_commit`), and its lanes stay pinned here until
//! their groups are durable. A native queue's rows are not: a commit group
//! reads them from the shard log, whose memtable and block cache hold the ones
//! in use within the shard's budgets, and the handle keeps only how far the
//! queue's frontier is (`StreamHandle::native_frontier`).
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use super::{ShardEngine, StreamHandle, StreamState, TailFields, TailRing, now_ms};

/// Which handles are resident, and which leave (`evict`).
pub(super) mod evict;
/// What each stream took between two beats (`growth`).
pub(super) mod growth;
/// The most handles a shard held between two beats (`peak`, the lead's ruling L3).
pub(super) mod peak;

/// A handle that knows no frontier: a queue's is a count of messages sent.
const NO_FRONTIER: u64 = u64::MAX;

/// The rows a resident handle holds for the committer.
#[derive(Default)]
pub(crate) struct HotRows {
    /// The lanes pinned on this handle until their groups are durable
    /// (`lane_rows::lane_cache`).
    pub(super) lanes: super::lane_rows::lane_cache::Lanes,
}

impl ShardEngine {
    /// A fresh handle for `hash` at the stored `tail`, holding its unsealed
    /// `pending` pages, no row resident.
    pub(super) fn fresh_handle(
        &self,
        hash: [u8; 16],
        tail: TailFields,
        pending: crate::spill::pending::PendingPages,
    ) -> Arc<StreamHandle> {
        Arc::new(StreamHandle {
            owner: Arc::downgrade(&self.db),
            hash,
            native_queue: tail.is_queue.into(),
            native_frontier: NO_FRONTIER.into(),
            state: Mutex::new(StreamState {
                durable: tail.clone(),
                applied: tail,
                producers: HashMap::new(),
                seqs: HashMap::new(),
                hot: HotRows::default(),
                pending,
            }),
            waiter: super::waiters::HandleWaiter::of(&self.layout.waiters, &hash),
            ring: Mutex::new(TailRing::default()),
            ring_pins: 0.into(),
            last_touch_ms: now_ms().unsigned_abs().into(),
            pressure: std::sync::OnceLock::new(),
        })
    }

    /// How many stream handles are resident. A count, so a poisoned
    /// handle map is still counted.
    pub(crate) fn resident_streams(&self) -> usize {
        self.streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
    /// The records each stream took since the last call, which the heartbeat makes once a beat
    /// (S5, `hot_entity`); `None` the first time. It locks no stream.
    pub(crate) fn take_append_growth(&self) -> Option<growth::Growth> {
        self.layout.append_growth.take()
    }

    /// Resident handle for `hash`, if currently loaded.
    pub(crate) fn resident_handle(&self, hash: &[u8; 16]) -> Option<Arc<StreamHandle>> {
        self.streams.lock().ok()?.get(hash).cloned()
    }
}

impl StreamHandle {
    /// Whether this handle's container pressure attribution is already bound.
    pub(crate) fn has_pressure(&self) -> bool {
        self.pressure.get().is_some()
    }

    /// Whether anything but the resident map and the tail ring holds this
    /// handle: a reader, a commit group, or the unsealed set.
    pub(super) fn held(self: &Arc<Self>) -> bool {
        let pins = self.ring_pins.load(std::sync::atomic::Ordering::Relaxed);
        Arc::strong_count(self) > 1 + pins as usize
    }

    /// The queue's frontier as the last group that staged the queue left it;
    /// `None` when none has since the handle loaded, or the queue is gone.
    pub(super) fn native_frontier(&self) -> Option<u64> {
        let at = self.native_frontier.load(Ordering::Relaxed);
        (at != NO_FRONTIER).then_some(at)
    }

    /// Leave the queue's frontier for its seals and its claims' preparations:
    /// `None` when the queue does not exist.
    pub(super) fn keep_native_frontier(&self, frontier: Option<u64>) {
        let at = frontier.unwrap_or(NO_FRONTIER);
        self.native_frontier.store(at, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn hot_rows_hold_the_pinned_lanes_and_nothing_of_a_queue() {
        assert_eq!(
            std::mem::size_of::<super::HotRows>(),
            std::mem::size_of::<super::super::lane_rows::lane_cache::Lanes>(),
        );
    }
}
