//! The split's barrier (S4-DESIGN §5.2): it rides `CommitOp::Seal` as `SealCommit::Barrier`, and
//! takes effect **after the group that contains it**. The committer commits that group, makes it
//! durable and answers it, then answers the barrier ("parked") and parks: operations dequeued
//! after the barrier's group wait in the queue, never offered to a group, until the split releases
//! the barrier.
//! - **The hold** ([`HOLD`], provisional, S4-DESIGN §8): a barrier not released within it sets
//!   the gate's `splitting`, and the committer resumes only to answer every group it gathers
//!   `Splitting` (`503 shard_splitting`, `Retry-After: 1`), the held operations first, until
//!   the release. So nothing waits on a long pause past the hold.
//! - **`Resume`** (a rollback): the queue proceeds in order.
//! - **`Retired`** (the split published, its snapshot installed): every held operation, then
//!   every later one, is rerouted (`commit_and_park`): an append to the child engine this
//!   instance owns for its route, acked with the child's offset; any other is answered
//!   `Splitting`, which the append path re-resolves into the new owner's `409`.
//!
//! Built for tests until the split sends the first barrier (S4 step 11); until then the committer
//! runs exactly `commit_group`.
//! - **A barrier dropped unreleased** (its split died mid-pause) closes the engine: the next open
//!   runs the open-path fence (S4 step 9), which decides from the stored intent and `'T'`
//!   whether the parent serves again. A parked parent never resumes on its own.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::future;
use tokio::sync::oneshot;

use crate::shard::seal::SealCommit;
use crate::shard::{CommitOp, ShardEngine};

/// How long a parked committer holds its queue before it answers it `Splitting`.
pub(crate) const HOLD: Duration = Duration::from_secs(2);

/// Signal sent across the barrier's release channel.
struct Released;

/// The barrier as the committer receives it.
pub(crate) struct BarrierReq {
    /// Answered once the barrier's group is durable and answered: the committer is parked.
    parked: oneshot::Sender<()>,
    release: oneshot::Receiver<Released>,
    resumed: Arc<Mutex<bool>>,
    #[cfg(test)]
    hold_race: Option<Arc<HoldRace>>,
}

#[cfg(test)]
struct HoldRace {
    state: std::sync::Mutex<u8>,
    cv: std::sync::Condvar,
}

#[cfg(test)]
impl HoldRace {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(0),
            cv: std::sync::Condvar::new(),
        })
    }

    fn before_send(&self) {
        let mut s = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *s = 1;
        self.cv.notify_all();
        drop(
            self.cv
                .wait_timeout_while(s, Duration::from_secs(3), |s| *s < 2),
        );
    }

    fn after_timeout(&self) {
        let s = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(
            self.cv
                .wait_timeout_while(s, Duration::from_millis(200), |s| *s < 1),
        );
    }

    fn finish_timeout(&self) {
        let mut s = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *s = 2;
        self.cv.notify_all();
    }
}

/// A parked committer, held by its split. Dropped without a release, it closes the engine.
pub(crate) struct Barrier {
    engine: Arc<ShardEngine>,
    release: Option<oneshot::Sender<Released>>,
    resumed: Arc<Mutex<bool>>,
    #[cfg(test)]
    hold_race: Option<Arc<HoldRace>>,
}

/// Why a barrier did not park its committer.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BarrierError {
    /// The engine closed before its committer parked.
    Closed,
}

impl Barrier {
    /// Release the committer: the held operations proceed in order.
    pub(crate) fn resume(mut self) {
        let Some(release) = self.release.take() else {
            return;
        };
        let mut resumed = self.resumed.lock().unwrap_or_else(PoisonError::into_inner);
        *resumed = true;
        let gate = &self.engine.gc_state().gate;
        gate.set_splitting(false);
        gate.set_parked(false);
        drop(resumed);
        #[cfg(test)]
        if let Some(race) = self.hold_race.take() {
            race.before_send();
        }
        // A committer past its hold, or one that exited (its engine closed), receives none.
        drop(release.send(Released));
    }
}

impl Barrier {
    /// The split published: from now on each append goes to the child engine `reroute` names
    /// for its route, and every other operation is answered `Splitting` (see the module).
    pub(crate) fn retire(mut self, reroute: crate::topology::gate::Reroute) {
        let Some(release) = self.release.take() else {
            return;
        };
        self.engine.gc_state().gate.set_retired(reroute);
        drop(release.send(Released));
    }
}

impl Barrier {
    /// A planned move released the committer (F6, step 4): its engine leaves this instance. From
    /// now on every held operation, then every later one, is answered `Splitting`, never offered
    /// to a group, until the engine closes; the append path re-resolves it into the directory's
    /// hold, and a resolve that finds the shard here again answers it as the move's
    /// (`MaintenanceGate::handed_off`).
    pub(crate) fn hand_off(mut self) {
        let Some(release) = self.release.take() else {
            return;
        };
        let gate = &self.engine.gc_state().gate;
        gate.set_handed_off();
        let nowhere: crate::topology::gate::Reroute =
            Arc::new(|_| Box::pin(futures_util::future::ready(None)));
        gate.set_retired(nowhere);
        drop(release.send(Released));
    }
}

impl Drop for Barrier {
    fn drop(&mut self) {
        if let Some(_release) = self.release.take() {
            tracing::error!(shard = %self.engine.prefix, "a split dropped its barrier unreleased; closing");
            self.engine.begin_close();
        }
    }
}

impl ShardEngine {
    /// Park this engine's committer after the group its barrier joins (see the module).
    pub(crate) async fn barrier(self: &Arc<Self>) -> Result<Barrier, BarrierError> {
        self.park_barrier(
            #[cfg(test)]
            None,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn barrier_for_hold_race(self: &Arc<Self>) -> Result<Barrier, BarrierError> {
        self.park_barrier(Some(HoldRace::new())).await
    }

    async fn park_barrier(
        self: &Arc<Self>,
        #[cfg(test)] hold_race: Option<Arc<HoldRace>>,
    ) -> Result<Barrier, BarrierError> {
        let (parked, parked_rx) = oneshot::channel();
        let (release_tx, release) = oneshot::channel();
        let resumed = Arc::new(Mutex::new(false));
        let commit = SealCommit::Barrier(BarrierReq {
            parked,
            release,
            resumed: resumed.clone(),
            #[cfg(test)]
            hold_race: hold_race.clone(),
        });
        self.tx
            .send(CommitOp::Seal(Box::new(commit)))
            .await
            .map_err(|_| BarrierError::Closed)?;
        parked_rx.await.map_err(|_| BarrierError::Closed)?;
        Ok(Barrier {
            engine: self.clone(),
            release: Some(release_tx),
            resumed,
            #[cfg(test)]
            hold_race,
        })
    }
}

/// One commit group, then the park if the group carried a barrier.
pub(super) async fn commit_and_park(engine: &ShardEngine, mut ops: Vec<CommitOp>) {
    let barrier = take_barrier(&mut ops);
    engine.commit_group(ops).await;
    if let Some(req) = barrier {
        park(engine, req).await;
    }
}

/// The group's barrier, taken out of it: a barrier stages nothing. A second one in the same group
/// stays, and `stage_seal` drops it: its split sees `Closed` (one split per engine at a time).
fn take_barrier(ops: &mut Vec<CommitOp>) -> Option<BarrierReq> {
    let at = ops.iter().position(
        |op| matches!(op, CommitOp::Seal(commit) if matches!(**commit, SealCommit::Barrier(_))),
    )?;
    match ops.remove(at) {
        CommitOp::Seal(commit) => match *commit {
            SealCommit::Barrier(req) => Some(req),
            _ => None,
        },
        _ => None,
    }
}

/// Answer the barrier and hold the queue until its split releases it, at most [`HOLD`].
async fn park(engine: &ShardEngine, req: BarrierReq) {
    let BarrierReq {
        parked,
        mut release,
        resumed,
        #[cfg(test)]
        hold_race,
    } = req;
    engine.gc_state().gate.set_parked(true);
    if engine.is_closed() || parked.send(()).is_err() {
        engine.gc_state().gate.set_parked(false);
        // Closed (the split sees `Closed`), or the split gave up before the park: nothing held.
        return;
    }
    let closed = Box::pin(engine.closed());
    // Closed, resumed, or dropped (the handle closed the engine): the park ends.
    let Err(_) = tokio::time::timeout(HOLD, future::select(closed, &mut release)).await else {
        return;
    };
    #[cfg(test)]
    if let Some(race) = &hold_race {
        race.after_timeout();
    }
    let resumed = resumed.lock().unwrap_or_else(PoisonError::into_inner);
    if !*resumed {
        engine.gc_state().gate.set_splitting(true);
    }
    drop(resumed);
    #[cfg(test)]
    if let Some(race) = hold_race {
        race.finish_timeout();
    }
}
