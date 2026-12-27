//! What a stream's waiting readers wait on, apart from its handle, and what a
//! native queue's parked claims wait on.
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
//!
//! A queue's claims park on one `Notify`, which its engine keeps too: a queue
//! is served by one engine, whose close wakes them all. The committer leaves
//! what its group owes them on the queue stream's handle (`QueueWake`), and the
//! group's durable dispatch pays it, so a claim is woken for what it may
//! lease, never before, and no handler that went away can lose a wake.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use tokio::sync::Notify;

use super::{ShardEngine, StreamHandle};

/// The dead entries a table may hold before the live ones are counted.
const MIN_SWEEP: usize = 1_024;
/// The most parked claims one group's durable dispatch wakes: what is left for
/// more of them the woken ones hand on.
const CLAIMS_WOKEN: usize = 64;
/// `HandleWaiter::owed` from here on: every parked claim is owed a wake. No
/// number of claims reaches it.
const EVERY_CLAIM: u64 = 1 << 32;

/// The parked claims of a queue a commit group leaves something for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum QueueWake {
    #[default]
    None,
    /// This many, the longest parked first.
    Claims(u32),
    /// Every one: what a claim answers changed (a pause, a resume, a delete).
    All,
}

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

/// An engine's waiters, by stream: those a handle or a waiting reader holds;
/// and what the parked claims of each of its queues wait on, by queue.
#[derive(Default)]
pub(crate) struct StreamWaiters {
    streams: Mutex<Table<StreamWaiter>>,
    claims: Mutex<Table<Notify>>,
}

/// Waiters by stream or queue, each held by those that wait on it.
struct Table<W> {
    by_hash: HashMap<[u8; 16], Weak<W>>,
    /// The size at which dead entries are dropped: a quarter over the live
    /// ones when they last were, so dropping them costs each new one little.
    sweep_at: usize,
}

impl<W> Default for Table<W> {
    fn default() -> Self {
        Self {
            by_hash: HashMap::new(),
            sweep_at: 0,
        }
    }
}

impl<W: Default> Table<W> {
    fn held(&self, hash: &[u8; 16]) -> Option<Arc<W>> {
        self.by_hash.get(hash)?.upgrade()
    }

    /// `hash`'s waiter: the one held, or a new one.
    fn of(&mut self, hash: [u8; 16]) -> Arc<W> {
        if let Some(held) = self.held(&hash) {
            return held;
        }
        if self.by_hash.len() == self.sweep_at {
            self.by_hash.retain(|_, w| w.strong_count() > 0);
            let live = self.by_hash.len();
            self.sweep_at = live + (live / 4).max(MIN_SWEEP);
        }
        let waiter = Arc::new(W::default());
        self.by_hash.insert(hash, Arc::downgrade(&waiter));
        waiter
    }

    fn all(&self) -> Vec<Arc<W>> {
        self.by_hash.values().filter_map(Weak::upgrade).collect()
    }
}

/// Every table operation leaves it whole, so a poisoned one is used.
fn lock<W>(table: &Mutex<Table<W>>) -> std::sync::MutexGuard<'_, Table<W>> {
    table.lock().unwrap_or_else(PoisonError::into_inner)
}

impl StreamWaiters {
    fn of(&self, hash: [u8; 16]) -> Arc<StreamWaiter> {
        lock(&self.streams).of(hash)
    }

    /// Wake at most `claims` of those parked on the queue `hash`, and never
    /// more than there are: a wake nobody waits for would send the next claim
    /// to park back for nothing. Each parked claim holds its queue's `Notify`
    /// once.
    fn wake_claims(&self, hash: &[u8; 16], claims: u64) {
        let Some(parked) = lock(&self.claims).held(hash) else {
            return;
        };
        if claims >= EVERY_CLAIM {
            parked.notify_waiters();
            return;
        }
        let waiting = Arc::strong_count(&parked) - 1;
        let claims = usize::try_from(claims).unwrap_or(usize::MAX);
        for _ in 0..claims.min(waiting).min(CLAIMS_WOKEN) {
            parked.notify_one();
        }
    }

    /// Wake every waiting reader and every parked claim of the engine.
    pub(super) fn wake_all(&self) {
        let (streams, claims) = (lock(&self.streams).all(), lock(&self.claims).all());
        for waiter in streams {
            waiter.wake();
        }
        for parked in claims {
            parked.notify_waiters();
        }
    }
}

impl ShardEngine {
    /// What a claim of the queue `hash` parks on. A claim registers with it
    /// (`Notify::notified`, enabled) before it asks the committer, so whatever
    /// a group leaves after the claim's own answer wakes it.
    pub(crate) fn parked_claims(&self, hash: [u8; 16]) -> Arc<Notify> {
        lock(&self.layout.waiters.claims).of(hash)
    }

    /// Wake one claim parked on the queue `hash`, in place of one that was to
    /// look again and does not.
    pub(crate) fn wake_a_claim(&self, hash: &[u8; 16]) {
        self.layout.waiters.wake_claims(hash, 1);
    }
}

/// A handle's side of its stream's waiter.
pub(super) struct HandleWaiter {
    engine: Arc<StreamWaiters>,
    /// The waiter, once a reader waited on the stream.
    held: OnceLock<Arc<StreamWaiter>>,
    /// The parked claims groups not yet durable owe a wake, for a queue's
    /// stream: a number of them, or `EVERY_CLAIM` and more.
    owed: AtomicU64,
}

impl HandleWaiter {
    /// For a new handle of `hash` in the engine of `waiters`.
    pub(super) fn of(waiters: &Arc<StreamWaiters>, hash: &[u8; 16]) -> Self {
        let held = lock(&waiters.streams).held(hash);
        Self {
            engine: waiters.clone(),
            held: held.map_or_else(OnceLock::new, OnceLock::from),
            owed: AtomicU64::new(0),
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

    /// A group with more than a seal of this stream is durable. The claims
    /// owed a wake by a later group are woken with its own: they wait for that
    /// group's barrier in the committer instead of here.
    pub(super) fn wake_durable(&self) {
        if let Some(waiter) = self.waiter.held.get() {
            waiter.moved(&waiter.durable);
        }
        let owed = self.waiter.owed.swap(0, Ordering::AcqRel);
        if owed != 0 {
            self.waiter.engine.wake_claims(&self.hash, owed);
        }
    }

    /// Owe this queue's parked claims `wake` once the group that leaves it is
    /// durable.
    pub(super) fn owe_claims(&self, wake: QueueWake) {
        let claims = match wake {
            QueueWake::None => 0,
            QueueWake::Claims(n) => u64::from(n),
            QueueWake::All => EVERY_CLAIM,
        };
        if claims != 0 {
            self.waiter.owed.fetch_add(claims, Ordering::AcqRel);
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

    use super::{EVERY_CLAIM, StreamWaiters};
    use tokio::sync::Notify;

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
            super::lock(&waiters.streams).by_hash.len()
        });
        assert_eq!(sizes.max(), Some(10_240));
        for (n, waiter) in (0..).zip(&held) {
            assert!(Arc::ptr_eq(waiter, &waiters.of(stream(n))), "stream {n}");
        }
    }

    /// `n` claims parked on the queue `hash`: each holds its queue's `Notify`.
    fn claims(waiters: &StreamWaiters, hash: u128, n: usize) -> Vec<Arc<Notify>> {
        let park = |_| super::lock(&waiters.claims).of(stream(hash));
        (0..n).map(park).collect()
    }

    /// The claims a wake reached, of those registered on `parked`.
    fn woken(parked: &[Arc<Notify>], wake: impl FnOnce()) -> Vec<bool> {
        let mut waits: Vec<_> = parked.iter().map(|p| Box::pin(p.notified())).collect();
        for wait in &mut waits {
            assert!(!wait.as_mut().enable(), "no wake was left for a later one");
        }
        wake();
        let woken = waits.iter_mut().map(|wait| wait.as_mut().enable());
        woken.collect()
    }

    /// A wake reaches as many of the queue's parked claims as it names, the
    /// longest parked first, at most 64, and leaves nothing for a later claim
    /// when it names more than are parked; another queue's claims hear nothing.
    #[test]
    fn a_wake_reaches_the_claims_it_names_and_no_later_one() {
        let waiters = StreamWaiters::default();
        let parked = claims(&waiters, 1, 3);
        let other = claims(&waiters, 2, 1);
        let queue = stream(1);
        let two = woken(&parked, || waiters.wake_claims(&queue, 2));
        assert_eq!(two, [true, true, false]);
        let all = woken(&parked, || waiters.wake_claims(&queue, 9));
        assert_eq!(all, [true; 3]);
        let none = woken(&other, || waiters.wake_claims(&queue, EVERY_CLAIM));
        assert_eq!(none, [false]);
        let every = woken(&parked, || waiters.wake_claims(&queue, EVERY_CLAIM + 1));
        assert_eq!(every, [true; 3]);
        let closing = [&parked[..], &other[..]].concat();
        assert_eq!(woken(&closing, || waiters.wake_all()), [true; 4]);

        let many = claims(&waiters, 3, 70);
        let reached = woken(&many, || waiters.wake_claims(&stream(3), 1_000));
        assert_eq!(reached.iter().filter(|w| **w).count(), 64);
        drop(many);
        waiters.wake_claims(&stream(3), 1);
        let later = claims(&waiters, 3, 1);
        assert_eq!(woken(&later, || ()), [false], "nobody was parked then");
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
