//! What an engine's gate keeps for a paced release (#261 amendment B4, to be ratified;
//! GATE-DECISION-s22-join-2026-11-20 Addenda 148-152).
//!
//! - **On a split's parent, or a merge's source:** the admission controller its held requests
//!   named when they parked (`parked::answered`), when its barrier parked, and when it was retired.
//!   From them, how long its children's pace lasts: until every held request's own deadline has
//!   passed. Each held request's deadline is its own arrival plus `HELD_AT_MOST` (A152 (a)): the
//!   pace never holds a request past 2 s from its own arrival (what comes before a held request
//!   reaches the pace, the pause and the new shard's open, is the hold, #249's).
//! - **On a child, or a merge's product:** the front of its pace while one runs. The held appends
//!   its sources reroute (`Paced::Held`) and every append, close and seal fence a request sends it
//!   (`Paced::Direct`) enter one queue, in arrival order, which the pace drains into the engine
//!   (`shard::transaction::pace`). So an append sent after the publication waits behind the pile
//!   and never overtakes a held append on its stream.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::admission::AdmissionController;
use crate::shard::CommitOp;

/// How long after its own arrival a held request waits at the pace at most (A152 (a)).
pub(crate) const HELD_AT_MOST: Duration = Duration::from_secs(2);

/// RAII token tracking one paced item (`Paced::Held` or a piled `Paced::Direct`)
/// while it remains queued in a pace; drops automatically on pop, channel drop,
/// or shard close so the counter can never leak.
pub(crate) struct HeldItem(Arc<AtomicUsize>);

impl Drop for HeldItem {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// One operation entering a paced engine.
pub(crate) enum Paced {
    /// An append a split's or a merge's pause held, rerouted here.
    Held(CommitOp, HeldItem),
    /// An operation a request sends this engine while its pace runs; carries
    /// `Some((enqueued_at, held))` when queued behind an active pile or while
    /// holding a waiting place so it drains through the release budget before
    /// subsequent arrivals stop parking.
    Direct(CommitOp, Option<(Instant, HeldItem)>),
}

impl Paced {
    /// The operation, held or not.
    pub(crate) fn into_op(self) -> CommitOp {
        match self {
            Paced::Held(op, held) => {
                drop(held);
                op
            }
            Paced::Direct(op, held) => {
                drop(held);
                op
            }
        }
    }

    /// Whether this item must drain through the release budget (`has_headroom` +
    /// `release_places`, bounded by `HELD_AT_MOST`).
    pub(crate) fn is_paced(&self) -> bool {
        matches!(self, Paced::Held(_, _) | Paced::Direct(_, Some(_)))
    }
}

/// Where `Release::send` put an operation.
pub(crate) enum Sent {
    Queued {
        /// True when a `Paced::Direct` write was queued while at least one
        /// `Paced::Held` item was still queued ahead of it.
        behind_pile: bool,
    },
    /// The pace's queue is full: handed back.
    Full(Paced),
    /// No pace runs: handed back, for the committer.
    NoPace(Paced),
}

/// What a paced release reads (its sources' side) and where it is fed (its child's side).
#[derive(Clone, Default)]
pub(crate) struct Release(Arc<ReleaseInner>);

#[derive(Default)]
struct ReleaseInner {
    admission: OnceLock<AdmissionController>,
    parked_at: Mutex<Option<Instant>>,
    retired_at: Mutex<Option<Instant>>,
    /// Merged `(earliest_parked, latest_until)` across auto-started direct waiters
    /// and rerouted `pace::held` sources.
    window: Mutex<Option<(Instant, Instant)>>,
    front: Mutex<Option<mpsc::Sender<Paced>>>,
    begun: AtomicBool,
    /// A pace runs: an engine with none sends to its committer without taking `front`'s lock.
    running: AtomicBool,
    /// Number of `Paced::Held` items currently queued in this engine's pace.
    held_queued: Arc<AtomicUsize>,
    /// Tests: the pace's counts once it logged them (`shard::transaction::pace`): released,
    /// placed, bounded, headroom waits, place waits, the longest answer from the park in ms.
    #[cfg(test)]
    reported: Mutex<Option<[u64; 6]>>,
    /// Tests: when the pace began, and each held append's source and arrival (`note_arrival`).
    #[cfg(test)]
    begun_at: Mutex<Option<Instant>>,
    #[cfg(test)]
    arrived: Mutex<Vec<(String, Instant)>>,
    /// Tests: each held append the pace released, in order: its arrival and its release.
    #[cfg(test)]
    released: Mutex<Vec<(Instant, Instant)>>,
}

/// The pace a source's children run: the instance's admission controller, the park, and when
/// the last held request's deadline has passed.
pub(crate) struct Spec {
    pub(crate) admission: AdmissionController,
    pub(crate) parked: Instant,
    /// Every held request arrived before the release, so none has a deadline after this.
    pub(crate) until: Instant,
}

/// Each section of these locks moves one value in or out and panics nowhere.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Release {
    /// A held request names the instance's admission controller (the first one keeps it).
    pub(crate) fn note_admission(&self, admission: AdmissionController) {
        drop(self.0.admission.set(admission));
    }

    /// The barrier parked.
    pub(super) fn note_parked(&self) {
        *lock(&self.0.parked_at) = Some(Instant::now());
    }

    /// The source was retired: its held operations are released.
    pub(super) fn note_retired(&self) {
        *lock(&self.0.retired_at) = Some(Instant::now());
    }

    /// Merge `(parked, until)` into the running pace's window: earliest `parked`,
    /// latest `until`.
    pub(crate) fn adopt_window(&self, parked: Instant, until: Instant) {
        let mut window = lock(&self.0.window);
        *window = Some(match *window {
            Some((earliest, latest)) => (earliest.min(parked), latest.max(until)),
            None => (parked, until),
        });
    }

    /// The merged `(earliest_parked, latest_until)` window adopted so far.
    pub(crate) fn window(&self) -> Option<(Instant, Instant)> {
        *lock(&self.0.window)
    }

    /// The pace this source's children run, once a held request named the admission controller:
    /// it lasts until the release + `HELD_AT_MOST`, the latest deadline a held request can have.
    pub(crate) fn spec(&self) -> Option<Spec> {
        let admission = self.0.admission.get()?.clone();
        let released = lock(&self.0.retired_at).unwrap_or_else(Instant::now);
        let parked = lock(&self.0.parked_at).unwrap_or(released);
        Some(Spec {
            admission,
            parked,
            until: released + HELD_AT_MOST,
        })
    }

    /// Begins this engine's pace once: its front is `front` from now. False when one already
    /// began (a merge's second source or racing parked direct waiter finds its product paced already).
    pub(crate) fn begin(&self, front: mpsc::Sender<Paced>) -> bool {
        let mut slot = lock(&self.0.front);
        if self.0.begun.swap(true, Ordering::SeqCst) {
            return false;
        }
        *slot = Some(front);
        self.0.running.store(true, Ordering::Release);
        #[cfg(test)]
        {
            *lock(&self.0.begun_at) = Some(Instant::now());
        }
        true
    }

    /// Mint a [`HeldItem`] guard for one `Paced::Held` operation entering this pace.
    pub(crate) fn hold_item(&self) -> HeldItem {
        self.0.held_queued.fetch_add(1, Ordering::AcqRel);
        HeldItem(Arc::clone(&self.0.held_queued))
    }

    fn send_locked(
        &self,
        front: &mut Option<mpsc::Sender<Paced>>,
        paced: Paced,
        behind_pile: bool,
    ) -> Sent {
        let Some(sender) = front.as_ref() else {
            return Sent::NoPace(paced);
        };
        match sender.try_send(paced) {
            Ok(()) => Sent::Queued { behind_pile },
            Err(mpsc::error::TrySendError::Full(paced)) => Sent::Full(paced),
            Err(mpsc::error::TrySendError::Closed(paced)) => {
                *front = None;
                self.0.running.store(false, Ordering::Release);
                Sent::NoPace(paced)
            }
        }
    }

    /// `paced` into the front while a pace runs: handed back when none runs (or it ended), or
    /// when the front is full.
    pub(crate) fn send(&self, paced: Paced) -> Sent {
        if !self.0.running.load(Ordering::Acquire) {
            return Sent::NoPace(paced);
        }
        let mut front = lock(&self.0.front);
        self.send_locked(&mut front, paced, false)
    }

    /// Sends a direct operation into the running pace: if a paced pile is active
    /// (`held_queued > 0`) or the caller already holds a waiting place (`parked`,
    /// e.g. after waiting on child open), it mints a `HeldItem` under `front`'s
    /// lock so it drains through the release budget and keeps subsequent arrivals
    /// parked until the backlog clears.
    pub(crate) fn send_direct(&self, op: CommitOp, parked: bool) -> Sent {
        if !self.0.running.load(Ordering::Acquire) {
            return Sent::NoPace(Paced::Direct(op, None));
        }
        let mut front = lock(&self.0.front);
        let behind_pile = self.0.held_queued.load(Ordering::Acquire) > 0;
        let paced = if behind_pile || parked {
            Paced::Direct(op, Some((Instant::now(), self.hold_item())))
        } else {
            Paced::Direct(op, None)
        };
        self.send_locked(&mut front, paced, behind_pile)
    }

    /// Tests: a held append from the source `source` arrived for this engine's pace.
    #[cfg(test)]
    pub(crate) fn note_arrival(&self, source: &str) {
        lock(&self.0.arrived).push((source.to_string(), Instant::now()));
    }

    /// Tests: when this engine's pace began, and each held append's source and arrival.
    #[cfg(test)]
    pub(crate) fn arrivals(&self) -> (Option<Instant>, Vec<(String, Instant)>) {
        (*lock(&self.0.begun_at), lock(&self.0.arrived).clone())
    }

    /// Tests: the pace released a held append that arrived `arrival`.
    #[cfg(test)]
    pub(crate) fn note_released(&self, arrival: Instant) {
        lock(&self.0.released).push((arrival, Instant::now()));
    }

    /// Tests: each held append this engine's pace released, in order: its arrival and its release.
    #[cfg(test)]
    pub(crate) fn releases(&self) -> Vec<(Instant, Instant)> {
        lock(&self.0.released).clone()
    }

    /// Tests: the pace logged `counts`.
    #[cfg(test)]
    pub(crate) fn report(&self, counts: [u64; 6]) {
        *lock(&self.0.reported) = Some(counts);
    }

    /// Tests: the counts this engine's pace logged, once it ended.
    #[cfg(test)]
    pub(crate) fn reported(&self) -> Option<[u64; 6]> {
        *lock(&self.0.reported)
    }

    /// Ends the pace if nothing is left in its queue, under the front's lock, so nothing is sent
    /// to it after the check: `drain` moves what is still queued into the engine and answers
    /// whether all of it went. True when the pace ended.
    pub(crate) fn end(&self, drain: impl FnOnce() -> bool) -> bool {
        let mut front = lock(&self.0.front);
        if !drain() {
            return false;
        }
        *front = None;
        self.0.running.store(false, Ordering::Release);
        true
    }
}

#[cfg(test)]
mod tests;
