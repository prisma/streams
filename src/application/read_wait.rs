//! A long-poll's parked wait for its stream's tail (M1; its read reservation,
//! public-beta phase B item B8).
//!
//! The wait holds the stream's waiter and not its handle, so an idle stream's
//! handle can be evicted while clients wait on it. It looks at the tail again,
//! loading the stream if it must, only once a group moved it.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::futures::Notified;
use tokio::time::Instant;

use super::read::ReadFailure;
use crate::shard::{Deliver, ShardEngine, StreamHandle};

/// A tail a read sees: where it ends, whether it is closed, and its durable end.
type Tail = (u64, bool, u64);

/// What a woken long-poll's page may render beside the payload appended
/// while it waited (public-beta phase B item B8): a JSON page frames each
/// record with one delimiter and itself with two, so 64 B a record and
/// 4 KiB a page are slack.
const WOKEN_RECORD_FRAMING: u64 = 64;
const WOKEN_PAGE_FRAMING: u64 = 4096;

/// A long-poll's wait for the tail to pass `start`, parked (M1). A wait
/// that ends with records to read takes its page's read reservation again
/// first (`resumed`), at most what was appended since it saw the tail at
/// most `start` (`parked_at`, the payload bytes before the tail then).
/// It leaves in `wait` what its deadline had left, so a read refreshed
/// across a split waits only that on the successor: no long-poll waits
/// more than 25 s in all (the owner's round-3 call 11 of 2026-10-13).
pub(super) async fn wait_tail(
    engine: &ShardEngine,
    handle: Arc<StreamHandle>,
    visibility: Deliver,
    start: u64,
    wait: &mut Duration,
) -> Result<Tail, ReadFailure> {
    let mut parked = TailWait::new(engine, visibility, start, *wait);
    parked.measured = true;
    let tail = parked.run(handle).await?;
    *wait = parked.deadline.saturating_duration_since(Instant::now());
    Ok(tail)
}

/// A fork's long-poll wait for its durable tail to pass `start`: one that
/// ends with records to read takes its whole page budget again, as
/// `park::resume` does (the owner's round-3 call 3 of 2026-10-13). A
/// fork's page is read from the tail once its fork chain is resolved,
/// after awaits on its ancestors' descriptors (`read_stitched`), so what
/// was appended while it waited cannot bound it.
pub(super) async fn wait_fork_tail(
    engine: &ShardEngine,
    handle: Arc<StreamHandle>,
    start: u64,
    wait: Duration,
) -> Result<Tail, ReadFailure> {
    let mut parked = TailWait::new(engine, Deliver::Durable, start, wait);
    parked.run(handle).await
}

/// The parked wait of both.
struct TailWait<'a> {
    engine: &'a ShardEngine,
    visibility: Deliver,
    /// The wait is over once the tail passes it.
    start: u64,
    deadline: Instant,
    /// Whether the wait records `parked_at`, so its take is at most what was
    /// appended while it waited. Any other never does: `appended_since`
    /// measures nothing, and the take is the whole page budget.
    measured: bool,
    parked_at: Option<u64>,
    /// The tail as last looked at.
    tail: Tail,
}

impl<'a> TailWait<'a> {
    /// A wait of at most 25 s.
    fn new(engine: &'a ShardEngine, visibility: Deliver, start: u64, wait: Duration) -> Self {
        Self {
            engine,
            visibility,
            start,
            deadline: Instant::now() + wait.min(Duration::from_secs(25)),
            measured: false,
            parked_at: None,
            tail: (start, false, start),
        }
    }

    async fn run(&mut self, handle: Arc<StreamHandle>) -> Result<Tail, ReadFailure> {
        let _parked = crate::admission::park::park();
        let (stream, waiter) = (handle.hash, handle.waiter().clone());
        let (mut held, mut seen, mut expired) = (Some(handle), None, false);
        loop {
            // Taken before the tail is looked at, so a group after it is not
            // missed.
            let wakes = (waiter.durable.notified(), waiter.applied.notified());
            let moves = Some(waiter.moves());
            if moves != seen && self.over(held.take(), stream).await? {
                return Ok(self.tail);
            }
            if expired {
                return Ok(self.tail);
            }
            seen = moves;
            let Some(left) = self.deadline.checked_duration_since(Instant::now()) else {
                return Ok(self.tail);
            };
            expired = tokio::time::timeout(left, self.woken(wakes)).await.is_err();
        }
    }

    /// Look at the tail of `stream`, through its handle if it is `held`:
    /// whether it passed `start` or closed. If it did, the page's read
    /// reservation is taken again (`resumed`).
    async fn over(
        &mut self,
        held: Option<Arc<StreamHandle>>,
        stream: [u8; 16],
    ) -> Result<bool, ReadFailure> {
        let handle = match held {
            Some(handle) => handle,
            None => {
                let load = Box::pin(self.engine.read_handle(stream)).await;
                load.map_err(ReadFailure::Storage)?
            }
        };
        let (tail, payload) = look(&handle, self.visibility)?;
        self.tail = tail;
        if tail.0 <= self.start && !tail.1 {
            let payload = self.measured.then_some(payload);
            self.parked_at = self.parked_at.or(payload);
            return Ok(false);
        }
        let appended = || appended_since(&handle, self.visibility, self.start, self.parked_at);
        let resumed = resumed(tail, self.start, self.deadline, appended).await;
        self.tail = resumed;
        Ok(true)
    }

    /// Until a durable group, or for an applied read an applied one too.
    async fn woken(&self, (durable, applied): (Notified<'_>, Notified<'_>)) {
        if self.visibility == Deliver::Applied {
            let (durable, applied) = (std::pin::pin!(durable), std::pin::pin!(applied));
            futures_util::future::select(durable, applied).await;
        } else {
            durable.await;
        }
    }
}

/// The tail a wait at `visibility` sees and the payload bytes before it
/// (`TailFields.logical`). A poisoned state fails the read: it may hold a
/// partially advanced boundary.
fn look(handle: &StreamHandle, visibility: Deliver) -> Result<(Tail, u64), ReadFailure> {
    let Ok(state) = handle.state.lock() else {
        return Err(ReadFailure::Storage(
            "the stream's state is poisoned".into(),
        ));
    };
    let durable = &state.durable;
    let (end, payload) = match visibility {
        Deliver::Durable => (durable.next, durable.logical),
        Deliver::Applied => (
            state.applied.next.max(durable.next),
            state.applied.logical.max(durable.logical),
        ),
    };
    Ok(((end, durable.closed, durable.next), payload))
}

/// What a woken long-poll's page may render: the payload appended since
/// its wait saw the tail at most `start` (`parked_at`, the payload bytes
/// before that tail) and its framing. `None`, its whole reservation, when
/// its wait never saw the tail there or the handle is poisoned.
fn appended_since(
    handle: &StreamHandle,
    visibility: Deliver,
    start: u64,
    parked_at: Option<u64>,
) -> Option<u64> {
    let parked_at = parked_at?;
    let ((next, ..), payload) = look(handle, visibility).ok()?;
    Some(
        payload.saturating_sub(parked_at)
            + WOKEN_RECORD_FRAMING * next.saturating_sub(start)
            + WOKEN_PAGE_FRAMING,
    )
}

/// The tail `state` a long-poll's wait ended with. With records past
/// `start` to read, the request's read reservation (H3: released while it
/// waited) is taken again first, at most what `appended` measures when
/// room comes, waiting, still parked, until `deadline`; when no room comes
/// the wait ends as if nothing had arrived, holding the cursor, and the
/// client's next read is admitted under its own reservation.
async fn resumed(
    state: Tail,
    start: u64,
    deadline: Instant,
    appended: impl Fn() -> Option<u64>,
) -> Tail {
    if state.0 > start && !crate::admission::park::resume_at_most(deadline, appended).await {
        return (start, false, state.2.min(start));
    }
    state
}

#[cfg(test)]
pub(crate) async fn resumed_for_test(
    state: (u64, bool, u64),
    start: u64,
    deadline: Instant,
    appended: impl Fn() -> Option<u64>,
) -> (u64, bool, u64) {
    resumed(state, start, deadline, appended).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use futures_util::FutureExt;
    use tokio::sync::Notify;

    use super::{TailWait, wait_tail};
    use crate::shard::{Deliver, ShardConfig, ShardEngine, ShardMaintenance};

    /// A durable long-poll whose start offset lies past the stream's tail
    /// (`tail.0 < start`) still parks until its deadline instead of returning
    /// immediately.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_past_tail_wait_parks_until_its_deadline() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let db = crate::keyspace::db_builder("read-wait-tests", store.clone())
            .build()
            .await
            .unwrap();
        let engine = ShardEngine::start(
            "read-wait-tests".into(),
            Arc::new(db),
            store,
            ShardConfig::default(),
            None,
            ShardMaintenance::default(),
        );
        let handle = engine.stream_handle([7; 16]).await.unwrap();
        let mut wait = Duration::from_millis(50);
        let tail = tokio::time::timeout(
            Duration::from_secs(2),
            wait_tail(&engine, handle, Deliver::Durable, 2, &mut wait),
        )
        .await
        .expect("past-tail wait should return at its deadline")
        .unwrap();
        assert_eq!(tail, (0, false, 0));
        assert!(
            wait.is_zero(),
            "past-tail wait should park until deadline, left {wait:?}"
        );
        engine.begin_close();
    }

    /// `TailWait::woken` stays pending until its visibility's notify fires.
    #[tokio::test(crate = "crate::test_rt")]
    async fn woken_waits_until_notified() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let db = crate::keyspace::db_builder("read-wait-woken", store.clone())
            .build()
            .await
            .unwrap();
        let engine = ShardEngine::start(
            "read-wait-woken".into(),
            Arc::new(db),
            store,
            ShardConfig::default(),
            None,
            ShardMaintenance::default(),
        );
        let (durable, applied) = (Notify::new(), Notify::new());
        for visibility in [Deliver::Durable, Deliver::Applied] {
            let wait = TailWait::new(&engine, visibility, 0, Duration::from_secs(1));
            let mut fut = Box::pin(wait.woken((durable.notified(), applied.notified())));
            assert!(
                fut.as_mut().now_or_never().is_none(),
                "{visibility:?} wait must stay pending before a wake"
            );
            match visibility {
                Deliver::Durable => durable.notify_waiters(),
                Deliver::Applied => applied.notify_waiters(),
            }
            assert!(
                fut.now_or_never().is_some(),
                "{visibility:?} wait must resolve once notified"
            );
        }
        engine.begin_close();
    }
}
