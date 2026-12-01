//! What an engine's gate keeps for a paced release (#261 amendment E-pace, to be ratified;
//! GATE-DECISION-s22-join-2026-11-20 Addenda 148-150).
//!
//! - **On a split's parent, or a merge's source:** the admission controller its held requests
//!   named when they parked (`parked::answered`), when its barrier parked, and when it was retired.
//!   From them, the deadline of its children's pace: the earlier of the release plus 1 s and the
//!   park plus 2 s, so the pace never adds to a held request's wait beyond 2 s from the park
//!   (A150 (iv) and Fable's note after it; what comes before a held request reaches the pace, the
//!   pause and the new shard's open, is the hold, #249's).
//! - **On a child, or a merge's product:** the front of its pace while one runs. The held appends
//!   its sources reroute (`Paced::Held`) and every append, close and seal fence a request sends it
//!   (`Paced::Direct`) enter one queue, in arrival order, which the pace drains into the engine
//!   (`shard::transaction::pace`). So an append sent after the publication waits behind the pile
//!   and never overtakes a held append on its stream.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::admission::AdmissionController;
use crate::shard::CommitOp;

/// How long after the release the pile may wait at most (A148 B4).
pub(crate) const RELEASE_WAIT: Duration = Duration::from_secs(1);
/// How long after the park any held request is answered at most (A150 (iv)).
pub(crate) const FROM_PARK: Duration = Duration::from_secs(2);

/// One operation entering a paced engine.
pub(crate) enum Paced {
    /// An append a split's or a merge's pause held, rerouted here.
    Held(CommitOp),
    /// An operation a request sends this engine while its pace runs.
    Direct(CommitOp),
}

impl Paced {
    /// The operation, held or not.
    pub(crate) fn into_op(self) -> CommitOp {
        match self {
            Paced::Held(op) | Paced::Direct(op) => op,
        }
    }
}

/// Where `Release::send` put an operation.
pub(crate) enum Sent {
    Queued,
    /// The pace's queue is full: handed back.
    Full(Paced),
    /// No pace runs: handed back, for the committer.
    NoPace(Paced),
}

/// What a paced release reads (its sources' side) and where it is fed (its child's side).
#[derive(Default)]
pub(crate) struct Release {
    admission: OnceLock<AdmissionController>,
    parked_at: Mutex<Option<Instant>>,
    retired_at: Mutex<Option<Instant>>,
    front: Mutex<Option<mpsc::Sender<Paced>>>,
    begun: AtomicBool,
    /// A pace runs: an engine with none sends to its committer without taking `front`'s lock.
    running: AtomicBool,
    /// Tests: the pace's counts once it logged them (`shard::transaction::pace`): released,
    /// placed, bounded, headroom waits, place waits, the longest answer from the park in ms.
    #[cfg(test)]
    reported: Mutex<Option<[u64; 6]>>,
    /// Tests: when the pace began, and each held append's source and arrival (`note_arrival`).
    #[cfg(test)]
    begun_at: Mutex<Option<Instant>>,
    #[cfg(test)]
    arrived: Mutex<Vec<(String, Instant)>>,
}

/// The pace a source's children run: the instance's admission controller, the park, and the
/// deadline.
pub(crate) struct Spec {
    pub(crate) admission: AdmissionController,
    pub(crate) parked: Instant,
    pub(crate) until: Instant,
}

/// Each section of these locks moves one value in or out and panics nowhere.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Release {
    /// A held request names the instance's admission controller (the first one keeps it).
    pub(crate) fn note_admission(&self, admission: AdmissionController) {
        drop(self.admission.set(admission));
    }

    /// The barrier parked.
    pub(super) fn note_parked(&self) {
        *lock(&self.parked_at) = Some(Instant::now());
    }

    /// The source was retired: its held operations are released.
    pub(super) fn note_retired(&self) {
        *lock(&self.retired_at) = Some(Instant::now());
    }

    /// The pace this source's children run, once a held request named the admission controller:
    /// the deadline is the earlier of the release + `RELEASE_WAIT` and the park + `FROM_PARK`.
    pub(crate) fn spec(&self) -> Option<Spec> {
        let admission = self.admission.get()?.clone();
        let released = lock(&self.retired_at).unwrap_or_else(Instant::now);
        let parked = lock(&self.parked_at).unwrap_or(released);
        Some(Spec {
            admission,
            parked,
            until: (released + RELEASE_WAIT).min(parked + FROM_PARK),
        })
    }

    /// Begins this engine's pace once: its front is `front` from now. False when one already
    /// began (a merge's second source finds its product paced already).
    pub(crate) fn begin(&self, front: mpsc::Sender<Paced>) -> bool {
        if self.begun.swap(true, Ordering::SeqCst) {
            return false;
        }
        *lock(&self.front) = Some(front);
        self.running.store(true, Ordering::Release);
        #[cfg(test)]
        {
            *lock(&self.begun_at) = Some(Instant::now());
        }
        true
    }

    /// `paced` into the front while a pace runs: handed back when none runs (or it ended), or
    /// when the front is full.
    pub(crate) fn send(&self, paced: Paced) -> Sent {
        if !self.running.load(Ordering::Acquire) {
            return Sent::NoPace(paced);
        }
        let mut front = lock(&self.front);
        let Some(sender) = front.as_ref() else {
            return Sent::NoPace(paced);
        };
        match sender.try_send(paced) {
            Ok(()) => Sent::Queued,
            Err(mpsc::error::TrySendError::Full(paced)) => Sent::Full(paced),
            Err(mpsc::error::TrySendError::Closed(paced)) => {
                *front = None;
                self.running.store(false, Ordering::Release);
                Sent::NoPace(paced)
            }
        }
    }

    /// Tests: a held append from the source `source` arrived for this engine's pace.
    #[cfg(test)]
    pub(crate) fn note_arrival(&self, source: &str) {
        lock(&self.arrived).push((source.to_string(), Instant::now()));
    }

    /// Tests: when this engine's pace began, and each held append's source and arrival.
    #[cfg(test)]
    pub(crate) fn arrivals(&self) -> (Option<Instant>, Vec<(String, Instant)>) {
        (*lock(&self.begun_at), lock(&self.arrived).clone())
    }

    /// Tests: the pace logged `counts`.
    #[cfg(test)]
    pub(crate) fn report(&self, counts: [u64; 6]) {
        *lock(&self.reported) = Some(counts);
    }

    /// Tests: the counts this engine's pace logged, once it ended.
    #[cfg(test)]
    pub(crate) fn reported(&self) -> Option<[u64; 6]> {
        *lock(&self.reported)
    }

    /// Ends the pace if nothing is left in its queue, under the front's lock, so nothing is sent
    /// to it after the check: `drain` moves what is still queued into the engine and answers
    /// whether all of it went. True when the pace ended.
    pub(crate) fn end(&self, drain: impl FnOnce() -> bool) -> bool {
        let mut front = lock(&self.front);
        if !drain() {
            return false;
        }
        *front = None;
        self.running.store(false, Ordering::Release);
        true
    }
}
