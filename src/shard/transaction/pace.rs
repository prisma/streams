//! A split's or a merge's paced release, on the engine it releases into (#261 amendment B4, to be
//! ratified; GATE-DECISION-s22-join-2026-11-20 Addenda 148-152).
//!
//! The first held append a source reroutes here begins the pace (`held`): from then until it ends,
//! every operation for this engine enters one queue in arrival order (`topology::gate::pace`), the
//! held appends and what requests send alike, and the pace drains it into the committer:
//! - an operation a request sent goes when its turn comes;
//! - a held append goes only while the write gate's judged count is under the cap less the places
//!   (`AdmissionController::has_headroom`), and takes one of the instance's places
//!   (`AdmissionController::release_places`), kept until this engine answers it. The places free
//!   now are taken together, the oldest held appends first; with none free, or no headroom, the
//!   queue waits;
//! - a held append whose own deadline came (its arrival plus 2 s, `HELD_AT_MOST`; A152 (a)) goes
//!   then, counted `bounded`, whatever the headroom and the places. The pile is in arrival order,
//!   so the head's deadline governs: with no headroom at all the pile leaves at the rate its
//!   requests arrived, two seconds later. Pacing refuses and answers nothing: every append is
//!   answered by this engine's commit, as without it.
//!
//! The pace ends once its queue is empty and no held request can still have a deadline to come
//! (the release plus 2 s); from then operations go to the committer directly. It logs one
//! `split_released` line.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::shard::{CommitOp, EnqueueError, ShardEngine};
use crate::topology::gate::pace::{HELD_AT_MOST, Paced, Release, Sent, Spec};

/// The pace's queue: as long as the committer's.
const FRONT: usize = 65_536;

/// How long a released append keeps its release permit after answering its
/// client (clamped to the pace's deadline) so a closed-loop client's 1-RTT
/// follow-up read registers in `judged()` before the next wave fires.
const POST_ACK_HOLD: Duration = Duration::from_millis(50);

/// Lightweight handle a `Pacer` holds onto its engine without requiring an `Arc<ShardEngine>`.
struct EngineTarget {
    prefix: String,
    tx: mpsc::Sender<CommitOp>,
    closed: watch::Receiver<bool>,
    release: Release,
}

impl EngineTarget {
    fn from_engine(engine: &ShardEngine) -> Self {
        Self {
            prefix: engine.prefix.clone(),
            tx: engine.tx.clone(),
            closed: engine.close_tx.subscribe(),
            release: engine.gc_state().gate.release.clone(),
        }
    }

    async fn closed(&self) {
        let mut closed = self.closed.clone();
        drop(closed.wait_for(|&is_closed| is_closed).await);
    }
}

/// How one engine's pile was released.
#[derive(Default)]
struct Tally {
    released: u64,
    placed: u64,
    bounded: u64,
    headroom_waits: u64,
    /// Held appends placed with a place their wait was given (none was free when they reached the
    /// head): at most the pile less the places, since a wait comes only with every place in flight.
    place_waits: u64,
    longest_from_park_ms: u64,
}

/// What ended one of the pace's waits.
enum Woke {
    Op(Option<Box<Paced>>),
    Answered(u64),
    Place(OwnedSemaphorePermit),
    Other,
}

/// One engine's pace while it runs.
struct Pacer {
    engine: EngineTarget,
    spec: Spec,
    places: Arc<Semaphore>,
    queue: VecDeque<Paced>,
    answering: FuturesUnordered<BoxFuture<'static, u64>>,
    tally: Tally,
}

fn start_engine_pace(engine: &ShardEngine, spec: Spec) {
    let release = &engine.gc_state().gate.release;
    release.adopt_window(spec.parked, spec.until);
    let (front, rx) = mpsc::channel(FRONT);
    if release.begin(front) {
        let pacer = Pacer {
            engine: EngineTarget::from_engine(engine),
            places: spec.admission.release_places(),
            spec,
            queue: VecDeque::new(),
            answering: FuturesUnordered::new(),
            tally: Tally::default(),
        };
        engine.start_pace(pacer.run(rx));
    }
}

impl ShardEngine {
    /// Runs this engine's pace beside its workers, until it ends or the engine closes.
    fn start_pace(&self, pace: impl std::future::Future<Output = ()> + Send + 'static) {
        if !self.tasks.transient("release-pace", pace) {
            // The engine is stopping: its pace never runs, and what it would queue goes direct.
            self.gc_state().gate.release.end(|| true);
        }
    }

    /// `command` for this engine: into its pace's queue while one runs, to its committer otherwise.
    /// If the caller holds a waiting place (e.g. an `OpenGate` waiter woken before `pace::held`
    /// started the child's pace), auto-start the pace so the waiter drains under the release budget.
    pub(in crate::shard) fn try_paced(&self, command: CommitOp) -> Result<(), EnqueueError> {
        if self.is_closed() {
            return self.try_command(command);
        }
        let parked = crate::admission::park::holds_waiting_place();
        let command = match self.gc_state().gate.release.send_direct(command, parked) {
            Sent::Queued { behind_pile } => {
                if behind_pile {
                    crate::admission::park::waits_on_owner();
                }
                return Ok(());
            }
            Sent::Full(_) => return Err(EnqueueError::Full),
            Sent::NoPace(paced) => paced.into_op(),
        };
        if parked && let Some(admission) = crate::admission::park::controller() {
            let now = Instant::now();
            start_engine_pace(
                self,
                Spec {
                    admission,
                    parked: now,
                    until: now + HELD_AT_MOST,
                },
            );
            return match self.gc_state().gate.release.send_direct(command, true) {
                Sent::Queued { .. } => Ok(()),
                Sent::Full(_) => Err(EnqueueError::Full),
                Sent::NoPace(paced) => self.try_command(paced.into_op()),
            };
        }
        self.try_command(command)
    }
}

/// A held append `source` reroutes to `child`: into `child`'s pace, begun now if `source`'s held
/// requests named the admission controller and none ran yet. `Some` hands it back to be sent to the
/// committer directly (no pace, or its queue full).
pub(super) fn held(
    source: &ShardEngine,
    child: &Arc<ShardEngine>,
    op: CommitOp,
) -> Option<CommitOp> {
    let release = &child.gc_state().gate.release;
    #[cfg(test)]
    release.note_arrival(&source.prefix);
    if let Some(spec) = source.gc_state().gate.release.spec() {
        start_engine_pace(child, spec);
    }
    match release.send(Paced::Held(op, release.hold_item())) {
        Sent::Queued { .. } => None,
        Sent::Full(paced) | Sent::NoPace(paced) => Some(paced.into_op()),
    }
}

/// `op` to `engine`'s committer; a closed engine drops it, and its request sees the engine gone.
async fn forward(engine: &EngineTarget, op: Option<CommitOp>) {
    if let Some(op) = op {
        drop(engine.tx.send(op).await);
    }
}

/// Everything still in `rx`, into `left`: whether there was none.
fn queued(rx: &mut mpsc::Receiver<Paced>, left: &mut Vec<Paced>) -> bool {
    while let Ok(paced) = rx.try_recv() {
        left.push(paced);
    }
    left.is_empty()
}

impl Pacer {
    fn earliest_parked(&self) -> Instant {
        self.engine
            .release
            .window()
            .map_or(self.spec.parked, |(parked, _)| parked)
    }

    fn latest_until(&self) -> Instant {
        self.engine
            .release
            .window()
            .map_or(self.spec.until, |(_, until)| until)
    }

    async fn run(mut self, mut rx: mpsc::Receiver<Paced>) {
        loop {
            // Each turn spends the task's cooperative budget, so a turn that waits on nothing still
            // yields to the runtime: the pace never holds a worker, nor its engine's close.
            tokio::task::consume_budget().await;
            while let Ok(paced) = rx.try_recv() {
                self.queue.push_back(paced);
            }
            if *self.engine.closed.borrow() {
                break;
            }
            let ended = match self.queue.front() {
                None => self.idle(&mut rx).await,
                Some(Paced::Direct(_, None)) => {
                    let op = self.queue.pop_front().map(Paced::into_op);
                    forward(&self.engine, op).await;
                    false
                }
                Some(Paced::Held(_, _) | Paced::Direct(_, Some(_))) => {
                    self.release_held(&mut rx).await;
                    false
                }
            };
            if ended {
                break;
            }
        }
        while let Some(ms) = self.answering.next().await {
            self.answered(ms);
        }
        self.log();
    }

    /// Nothing queued: past the deadline the pace ends (true); before it, waits for an operation,
    /// an answer or the deadline.
    async fn idle(&mut self, rx: &mut mpsc::Receiver<Paced>) -> bool {
        let until = self.latest_until();
        if Instant::now() >= until {
            let mut left = Vec::new();
            let ended = self.engine.release.end(|| queued(rx, &mut left));
            self.queue.extend(left);
            return ended;
        }
        let woke = tokio::select! {
            got = rx.recv() => Woke::Op(got.map(Box::new)),
            Some(ms) = self.answering.next() => Woke::Answered(ms),
            () = tokio::time::sleep_until(until) => Woke::Other,
            () = self.engine.closed() => Woke::Op(None),
        };
        self.woke(woke)
    }

    /// Pops the head if it is a paced item (`Held` or piled `Direct`), dropping its `HeldItem`
    /// guard and returning `(op, is_held)`.
    fn pop_paced(&mut self) -> Option<(CommitOp, bool)> {
        if !self.queue.front().is_some_and(Paced::is_paced) {
            return None;
        }
        let item = self.queue.pop_front()?;
        let is_held = matches!(item, Paced::Held(_, _));
        Some((item.into_op(), is_held))
    }

    /// Drains leading paced items whose own deadline has passed.
    async fn release_bounded(&mut self) {
        while self.head_due().is_some_and(|due| Instant::now() >= due) {
            let Some((op, is_held)) = self.pop_paced() else {
                break;
            };
            if is_held {
                #[cfg(test)]
                self.note_released(Some(&op));
                self.tally.released += 1;
                self.tally.bounded += 1;
            }
            forward(&self.engine, Some(op)).await;
        }
    }

    /// Held appends at the head: those whose own deadline came go now; otherwise, with headroom,
    /// as many as the dynamic budget and free places allow (waiting when none is), the oldest first.
    async fn release_held(&mut self, rx: &mut mpsc::Receiver<Paced>) {
        let Some(due) = self.head_due() else {
            return;
        };
        if Instant::now() >= due {
            self.release_bounded().await;
            return;
        }
        let budget = self.spec.admission.release_budget();
        if budget == 0 {
            self.tally.headroom_waits += 1;
            let admission = self.spec.admission.clone();
            let woke = tokio::select! {
                _ = admission.budget_by(due) => Woke::Other,
                Some(ms) = self.answering.next() => Woke::Answered(ms),
                got = rx.recv() => Woke::Op(got.map(Box::new)),
            };
            self.woke(woke);
            return;
        }
        let mut permits = self.free_places(budget);
        if permits.is_empty() {
            let places = self.places.clone();
            let woke = tokio::select! {
                Ok(permit) = places.acquire_owned() => Woke::Place(permit),
                Some(ms) = self.answering.next() => Woke::Answered(ms),
                got = rx.recv() => Woke::Op(got.map(Box::new)),
                () = tokio::time::sleep_until(due) => Woke::Other,
            };
            match woke {
                Woke::Place(permit) => {
                    self.tally.place_waits += 1;
                    permits.push(permit);
                }
                other => {
                    self.woke(other);
                    return;
                }
            }
        }
        for permit in permits {
            let Some((op, is_held)) = self.pop_paced() else {
                break;
            };
            self.placed(op, permit, is_held).await;
        }
    }

    /// What a wait woke on: an operation queued, an answer counted. True when the queue's
    /// senders are gone or the engine closed.
    fn woke(&mut self, woke: Woke) -> bool {
        match woke {
            Woke::Op(Some(paced)) => self.queue.push_back(*paced),
            Woke::Op(None) => return true,
            Woke::Answered(ms) => self.answered(ms),
            Woke::Place(permit) => drop(permit),
            Woke::Other => {}
        }
        false
    }

    /// The deadline of the paced operation at the head: its arrival/enqueue plus `HELD_AT_MOST`
    /// (now, for a paced operation that is not an append); `None` when the head is an un-paced
    /// direct operation.
    fn head_due(&self) -> Option<Instant> {
        match self.queue.front()? {
            Paced::Held(CommitOp::Append(req), _) => {
                Some(Instant::from_std(req.enqueued_at) + HELD_AT_MOST)
            }
            Paced::Direct(CommitOp::Append(_), Some((at, _))) => Some(*at + HELD_AT_MOST),
            Paced::Held(_, _) | Paced::Direct(_, Some(_)) => Some(Instant::now()),
            Paced::Direct(_, None) => None,
        }
    }

    /// Tests: a held append `op` released now, with its arrival.
    #[cfg(test)]
    fn note_released(&self, op: Option<&CommitOp>) {
        if let Some(CommitOp::Append(req)) = op {
            self.engine
                .release
                .note_released(Instant::from_std(req.enqueued_at));
        }
    }

    /// The places free now, at most one per paced operation at the head and at most `budget`.
    fn free_places(&self, budget: usize) -> Vec<OwnedSemaphorePermit> {
        let held = self
            .queue
            .iter()
            .take_while(|paced| paced.is_paced())
            .count()
            .min(budget);
        let mut permits = Vec::new();
        for _ in 0..held {
            match self.places.clone().try_acquire_owned() {
                Ok(permit) => permits.push(permit),
                Err(_) => break,
            }
        }
        permits
    }

    /// A paced append with its place: to the committer, the place kept until its answer plus
    /// `POST_ACK_HOLD` (clamped to the pace's deadline) so a closed-loop client's follow-up read
    /// lands in `judged()` before the permit recycles. The client receives its answer immediately.
    async fn placed(&mut self, op: CommitOp, permit: OwnedSemaphorePermit, count_held: bool) {
        if count_held {
            #[cfg(test)]
            self.note_released(Some(&op));
            self.tally.released += 1;
            self.tally.placed += 1;
        }
        let CommitOp::Append(mut req) = op else {
            drop(permit);
            return forward(&self.engine, Some(op)).await;
        };
        let (answer, answered) = oneshot::channel();
        let client = std::mem::replace(&mut req.resp, answer);
        let parked = self.earliest_parked();
        let until = self.latest_until();
        let admission = self.spec.admission.clone();
        self.answering.push(Box::pin(async move {
            if let Ok(result) = answered.await {
                drop(client.send(result));
            }
            let waited = u64::try_from(parked.elapsed().as_millis()).unwrap_or(u64::MAX);
            tokio::time::sleep_until((Instant::now() + POST_ACK_HOLD).min(until)).await;
            drop(permit);
            admission.release_returned();
            waited
        }));
        forward(&self.engine, Some(CommitOp::Append(req))).await;
    }

    fn answered(&mut self, ms: u64) {
        self.tally.longest_from_park_ms = self.tally.longest_from_park_ms.max(ms);
    }

    fn log(&self) {
        let t = &self.tally;
        #[cfg(test)]
        self.engine.release.report([
            t.released,
            t.placed,
            t.bounded,
            t.headroom_waits,
            t.place_waits,
            t.longest_from_park_ms,
        ]);
        tracing::info!(
            shard = %self.engine.prefix,
            released = t.released,
            placed = t.placed,
            bounded = t.bounded,
            headroom_waits = t.headroom_waits,
            place_waits = t.place_waits,
            longest_from_park_ms = t.longest_from_park_ms,
            "split_released"
        );
    }
}

#[cfg(test)]
mod tests;
