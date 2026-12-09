//! A split's or a merge's paced release (#261 amendment B4, to be ratified;
//! GATE-DECISION-s22-join-2026-11-20 Addenda 148-152): the bounded set of places its held appends
//! take, #179's count, and the headroom they are released under.
//!
//! - **The places** (A148): a quarter of the in-flight cap (128 with no cap), the count a
//!   forward's places have (`AdmissionController::enter_forward`, #179). A released append holds
//!   one until its child answers it, and waits for one in order: the set is a fair semaphore,
//!   one per instance, shared by every child a split or a merge releases into. #179's forward
//!   places (`admission::forwards::Places`) are the other set; they are not one type because under
//!   the headroom rule these places are a secondary limit (Fable, after Addendum 150).
//! - **The headroom** (A149): a held append is released only while the write gate's judged count,
//!   read through the gate's own accessor (`judged`, A150 (v)), is under the cap less the places.
//!   One release's worth of answers fits under the cap.
//! - **The wake** (A150 (v)): every path that lowers the judged count (a counted request's slot
//!   dropping, a cancelled request's included, a request taking a waiting place, a wait parking)
//!   wakes a pace waiting for headroom, at the cost of one atomic load when none waits.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use tokio::sync::{Notify, Semaphore};

use super::AdmissionController;

/// The forward places, and the release places, when no in-flight cap is set: a quarter of 512.
const UNCAPPED: i64 = 128;

/// The places a cap gives: a quarter of it, at least one; `UNCAPPED` with no cap.
pub(crate) fn release_places(cap: i64) -> i64 {
    if cap > 0 { (cap / 4).max(1) } else { UNCAPPED }
}

/// One controller's release places and the paces waiting for headroom.
#[derive(Default)]
pub(crate) struct ReleaseState {
    places: OnceLock<Arc<Semaphore>>,
    waiters: AtomicUsize,
    headroom: Notify,
}

/// A pace waiting for headroom, counted while it waits.
struct Waiting<'a>(&'a AtomicUsize);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl AdmissionController {
    /// The instance's release places, sized from the cap when first asked for.
    pub(crate) fn release_places(&self) -> Arc<Semaphore> {
        let state = &self.inner.release;
        Arc::clone(state.places.get_or_init(|| {
            let places = release_places(self.max_inflight());
            Arc::new(Semaphore::new(usize::try_from(places).unwrap_or(1)))
        }))
    }

    /// Whether a held append may be released now: the judged count is under the cap less the
    /// places, or no cap is set.
    pub(crate) fn has_headroom(&self) -> bool {
        let cap = self.max_inflight();
        cap <= 0 || self.judged() < cap - release_places(cap)
    }

    /// How many release places a pace may take right now without pushing
    /// `judged() + in_flight` past `cap - places / 2` (leaving a `places / 2`
    /// cushion below `cap` for concurrent open-loop arrivals). Returns `0` when
    /// `has_headroom()` is false, and `usize::MAX` when no cap is set.
    pub(crate) fn release_budget(&self) -> usize {
        let cap = self.max_inflight();
        if cap <= 0 {
            return usize::MAX;
        }
        if !self.has_headroom() {
            return 0;
        }
        let places = release_places(cap);
        let avail = i64::try_from(self.release_places().available_permits()).unwrap_or(0);
        let in_flight = places - avail;
        let ceiling = cap - places / 2;
        usize::try_from(ceiling - (self.judged() + in_flight)).unwrap_or(0)
    }

    /// Waits until there is headroom, or `until`: whether there is.
    #[cfg(test)]
    pub(crate) async fn headroom_by(&self, until: tokio::time::Instant) -> bool {
        let state = &self.inner.release;
        state.waiters.fetch_add(1, Ordering::SeqCst);
        let _waiting = Waiting(&state.waiters);
        loop {
            let notified = state.headroom.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.has_headroom() {
                return true;
            }
            if tokio::time::timeout_at(until, notified).await.is_err() {
                return self.has_headroom();
            }
        }
    }

    /// Waits until `release_budget() > 0`, or `until`: whether there is budget.
    pub(crate) async fn budget_by(&self, until: tokio::time::Instant) -> bool {
        let state = &self.inner.release;
        state.waiters.fetch_add(1, Ordering::SeqCst);
        let _waiting = Waiting(&state.waiters);
        loop {
            let mut notified = Box::pin(state.headroom.notified());
            notified.as_mut().enable();
            if self.release_budget() != 0 {
                return true;
            }
            if tokio::time::timeout_at(until, notified).await.is_err() {
                return self.release_budget() != 0;
            }
        }
    }

    /// A release place returned to the semaphore: wake paces waiting on `budget_by`.
    pub(crate) fn release_returned(&self) {
        self.lowered();
    }

    /// The judged count went down: wake the paces waiting for headroom, if any.
    pub(super) fn lowered(&self) {
        let state = &self.inner.release;
        if state.waiters.load(Ordering::SeqCst) == 0 {
            return;
        }
        state.headroom.notify_waiters();
    }

    /// Tests: the paces waiting for headroom now.
    #[cfg(test)]
    pub(crate) fn headroom_waiters(&self) -> usize {
        self.inner.release.waiters.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests;
