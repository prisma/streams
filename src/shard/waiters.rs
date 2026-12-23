//! What a stream's waiting readers wait on, apart from its handle.
//!
//! A `StreamWaiter` outlives the handle that fires it: a reader parks on the
//! waiter alone, the handle can be evicted meanwhile, and the handle the next
//! commit loads fires the same waiter. An engine keeps its own (`LayoutState`),
//! so a close wakes every one of its waiting readers, evicted handles' too.
//!
//! A stream has one only once a reader waits on it: a handle nobody waits on
//! pays for a pointer and an empty cell. That is safe because a handle comes
//! into service either with the waiter its stream had when it loaded, or, if
//! a reader waited since, not at all: the reader held a resident handle, so
//! the load finds that one, or its eviction counted (`resident::evict`) and
//! loads again.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use tokio::sync::Notify;

use super::StreamHandle;

/// The dead entries a table may hold before the live ones are counted.
const MIN_SWEEP: usize = 1_024;

/// One stream's wakes.
#[derive(Debug, Default)]
pub(crate) struct StreamWaiter {
    /// Fired at durable dispatch: the durable tail moved, or the consumers'
    /// state with it.
    pub(crate) durable: Notify,
    /// Fired by the committer at write success (apply), before the
    /// durability barrier: the wake for `Deliver::Applied` waiters. Durable
    /// waiters wait on `durable`; the separate wake keeps the pinned durable
    /// read path free of spurious wakeups.
    pub(crate) applied: Notify,
    moves: AtomicU64,
}

impl StreamWaiter {
    /// How many groups' effects on the stream this waiter saw published. A
    /// reader takes it before it looks at the stream's state: while it is the
    /// same, the stream stands as the reader saw it, whether or not its handle
    /// is still resident.
    pub(crate) fn moves(&self) -> u64 {
        self.moves.load(Ordering::Acquire)
    }

    /// Count a published group and wake those waiting on `wake`.
    fn moved(&self, wake: &Notify) {
        self.moves.fetch_add(1, Ordering::Release);
        wake.notify_waiters();
    }

    fn wake(&self) {
        self.durable.notify_waiters();
        self.applied.notify_waiters();
    }
}

/// An engine's waiters, by stream: those a handle or a waiting reader holds.
#[derive(Default)]
pub(crate) struct StreamWaiters(Mutex<Table>);

#[derive(Default)]
struct Table {
    by_stream: HashMap<[u8; 16], Weak<StreamWaiter>>,
    /// The size at which dead entries are dropped: a quarter over the live
    /// ones when they last were, so dropping them costs each new one little.
    sweep_at: usize,
}

impl Table {
    fn held(&self, hash: &[u8; 16]) -> Option<Arc<StreamWaiter>> {
        self.by_stream.get(hash)?.upgrade()
    }
}

impl StreamWaiters {
    /// Every table operation leaves it whole, so a poisoned one is used.
    fn table(&self) -> std::sync::MutexGuard<'_, Table> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `hash`'s waiter: the one held, or a new one.
    fn of(&self, hash: [u8; 16]) -> Arc<StreamWaiter> {
        let mut table = self.table();
        if let Some(held) = table.held(&hash) {
            return held;
        }
        if table.by_stream.len() == table.sweep_at {
            table.by_stream.retain(|_, w| w.strong_count() > 0);
            let live = table.by_stream.len();
            table.sweep_at = live + (live / 4).max(MIN_SWEEP);
        }
        let waiter = Arc::new(StreamWaiter::default());
        table.by_stream.insert(hash, Arc::downgrade(&waiter));
        waiter
    }

    /// Wake every waiting reader of the engine.
    pub(super) fn wake_all(&self) {
        for waiter in self.table().by_stream.values() {
            if let Some(waiter) = waiter.upgrade() {
                waiter.wake();
            }
        }
    }
}

/// A handle's side of its stream's waiter.
pub(super) struct HandleWaiter {
    engine: Arc<StreamWaiters>,
    /// The waiter, once a reader waited on the stream.
    held: OnceLock<Arc<StreamWaiter>>,
}

impl HandleWaiter {
    /// For a new handle of `hash` in the engine of `waiters`.
    pub(super) fn of(waiters: &Arc<StreamWaiters>, hash: &[u8; 16]) -> Self {
        let held = waiters.table().held(hash);
        Self {
            engine: waiters.clone(),
            held: held.map_or_else(OnceLock::new, OnceLock::from),
        }
    }
}

impl StreamHandle {
    /// What a reader waits on for this stream to move. A reader takes it, and
    /// its wakes (`Notify::notified`), before it looks at the stream's state:
    /// a group publishes its state before it wakes, so whichever the reader
    /// misses it gets by the other.
    pub(crate) fn waiter(&self) -> &Arc<StreamWaiter> {
        let waiter = &self.waiter;
        waiter.held.get_or_init(|| waiter.engine.of(self.hash))
    }

    /// A group with more than a seal of this stream is durable.
    pub(super) fn wake_durable(&self) {
        if let Some(waiter) = self.waiter.held.get() {
            waiter.moved(&waiter.durable);
        }
    }

    /// The same group is applied.
    pub(super) fn wake_applied(&self) {
        if let Some(waiter) = self.waiter.held.get() {
            waiter.moved(&waiter.applied);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use futures_util::FutureExt;

    use super::StreamWaiters;

    fn stream(n: u128) -> [u8; 16] {
        n.to_be_bytes()
    }

    /// A stream has one waiter while anything holds it, and streams do not
    /// share one.
    #[test]
    fn a_stream_has_one_waiter_while_it_is_held() {
        let waiters = StreamWaiters::default();
        let held = waiters.of(stream(1));
        assert!(Arc::ptr_eq(&held, &waiters.of(stream(1))));
        assert!(!Arc::ptr_eq(&held, &waiters.of(stream(2))));
        let gone = Arc::downgrade(&held);
        drop(held);
        waiters.of(stream(1));
        assert!(gone.upgrade().is_none());
    }

    /// The waiters nothing holds stay in the table only until they are a
    /// quarter of the held ones: with 8,192 held, streams that come and go
    /// never take it past 10,240 entries.
    #[test]
    fn the_table_drops_the_waiters_nothing_holds() {
        let waiters = StreamWaiters::default();
        let held: Vec<_> = (0..8_192).map(|n| waiters.of(stream(n))).collect();
        let sizes = (8_192..20_000).map(|n| {
            waiters.of(stream(n));
            waiters.table().by_stream.len()
        });
        assert_eq!(sizes.max(), Some(10_240));
        for (n, waiter) in (0..).zip(&held) {
            assert!(Arc::ptr_eq(waiter, &waiters.of(stream(n))), "stream {n}");
        }
    }

    /// **An evicted handle's waiter still wakes**: the handle the stream loads
    /// next fires it, and every close of the engine does, the second one too
    /// (a fence closes the engine before the ownership map moves, and only the
    /// close after the move lets a reader see its new owner).
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_waiter_outlives_its_handle_and_wakes_at_every_close() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let db = crate::keyspace::db_builder("waiter-tests", store.clone())
            .build()
            .await
            .unwrap();
        let engine = crate::shard::ShardEngine::start(
            "waiter-tests".into(),
            Arc::new(db),
            store,
            crate::shard::ShardConfig::default(),
            None,
            crate::shard::ShardMaintenance::default(),
        );
        let handle = engine.stream_handle(stream(1)).await.unwrap();
        let waiter = handle.waiter().clone();
        drop(handle);
        tokio::time::sleep(Duration::from_millis(3)).await;
        assert_eq!(engine.evict_idle_handles(Duration::from_millis(1), 0), 1);
        let again = engine.stream_handle(stream(1)).await.unwrap();
        assert!(Arc::ptr_eq(again.waiter(), &waiter));
        drop(again);
        tokio::time::sleep(Duration::from_millis(3)).await;
        assert_eq!(engine.evict_idle_handles(Duration::from_millis(1), 0), 1);
        for close in ["first", "second"] {
            let (durable, applied) = (waiter.durable.notified(), waiter.applied.notified());
            engine.begin_close();
            let woken = (durable.now_or_never(), applied.now_or_never());
            assert_eq!(woken, (Some(()), Some(())), "the {close} close");
        }
    }
}
