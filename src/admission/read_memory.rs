//! Read memory (shared cells H3): a page read reserves the bytes it may
//! materialize before it runs, and its response body holds the bytes it
//! rendered until the body ends.
//!
//! Two ledgers move together, both exact:
//! - the instance's read memory (`ReadMemory`), a quarter of the RSS shed
//!   line;
//! - its project's read bytes (`quota::read_reservation`), which its
//!   memory-pressure estimate counts and its memory line bounds.
//!
//! A read that does not fit in either ledger waits for reads and bodies to
//! release enough (`READ_MEMORY_WAIT`), then is refused retryably, so a
//! burst of a project's reads (a herd of long-polls re-arming) queues for
//! milliseconds and only memory held for seconds refuses. One read always
//! fits, so a page larger than a budget is served alone. A read a request
//! makes beside its page (a settle's dead-letter handoff) reserves without
//! waiting (`ReadHold::try_reserve`) and, without room, is deferred by its
//! caller rather than refused.
//!
//! A request's hold (`ReadHold`) lives in its request scope
//! (`admission::park`): it reserves `min(maxBytes, READ_INITIAL_RESERVE)`
//! at admission and grows, without waiting, as its read claims the chunks
//! it fetches from the store (`ReadHold::claim`; a claim that finds no room
//! ends the page there, a shorter page rather than a refusal),
//! releases the reservation while the request waits for data (a waiting
//! long-poll materializes nothing), takes it again before a woken wait
//! renders (`ReadHold::resume_with`, waiting for room until the wait's own
//! deadline, so a fan-out wake of one project's waits stays inside its
//! line: a woken long-poll takes only what was appended while it waited,
//! measured when room comes), becomes the rendered page's exact size when
//! the page renders, and rides the response body from there
//! (`ReadHold::attach`), released when the body ends or is dropped: a
//! client that never drains it holds it until the connection's drain
//! floor (`http::serve`) closes the connection.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::response::Response;
use bytes::Bytes;
use hyper::body::{Frame, SizeHint};

use super::AdmissionController;
use crate::quota::read_reservation::ProjectReadBytes;

/// The instance's read memory is the RSS shed line divided by this: a
/// read burst alone stays inside the line from the certified 1 GiB
/// baseline (362 MB + 125 MiB < 500 MB).
const READ_MEMORY_SHARE_OF_SHED: u64 = 4;

/// What a page read reserves at admission, at most: 256 KiB, so the
/// instance's read memory admits 500 reads waiting on the store where an
/// 8 MiB default page admitted 15 (tuning P1 item 2). A read grows its hold
/// past it chunk by chunk as it fetches (`ReadHold::claim`).
pub(crate) const READ_INITIAL_RESERVE: u64 = 256 << 10;

/// Request state a deep (sealed-tier) read holds beside its page while it
/// runs (mpsc blocks, hyper buffers and connection state, SlateDB scan
/// blocks; edge change #280): charged into its project's read ledger once
/// its first sealed chunk is claimed (`ReadHold::claim_until`) and released
/// when the page settles, parks or drops, so a project's memory line bounds
/// its concurrent deep reads (32 MiB / 1.5 MiB ≈ 21 at K = 8) without
/// tripping the instance's read memory or RSS shed on other tenants.
pub(crate) const READ_REQUEST_STATE_BYTES: u64 = 512 << 10;

/// How long a read waits for room under its project's line and in the
/// instance's read memory before it is refused (429
/// `container_memory_pressure` or 503 `read_memory_busy`, both retryable).
pub(crate) const READ_MEMORY_WAIT: Duration = Duration::from_secs(2);

/// A held body is served in frames of at most this many bytes, so it ends,
/// and its hold drops, only once hyper's write buffer (`h1_max_buf`) has
/// taken all but its last frames rather than when hyper takes the page.
const HELD_FRAME_BYTES: usize = 64 * 1024;

/// The instance's read-memory budget and what holds it.
pub(crate) struct ReadMemory {
    /// 0 = no budget.
    capacity: AtomicU64,
    held: AtomicU64,
    released: tokio::sync::Notify,
    /// Reads refused after their wait, at either line, since boot: the
    /// heartbeat's read-memory refusals (fleet item 6).
    refused: AtomicU64,
}

impl ReadMemory {
    pub(super) fn new(rss_shed_mb: u64) -> Self {
        Self {
            capacity: AtomicU64::new(
                rss_shed_mb.saturating_mul(1 << 20) / READ_MEMORY_SHARE_OF_SHED,
            ),
            held: AtomicU64::new(0),
            released: tokio::sync::Notify::new(),
            refused: AtomicU64::new(0),
        }
    }

    /// Take `bytes` if they fit, or if nothing is held and `strict` is false.
    fn try_take(&self, bytes: u64, strict: bool) -> bool {
        let capacity = self.capacity.load(Ordering::Relaxed);
        let mut now = self.held.load(Ordering::Relaxed);
        loop {
            if capacity > 0 && (strict || now > 0) && now.saturating_add(bytes) > capacity {
                return false;
            }
            match self.held.compare_exchange_weak(
                now,
                now.saturating_add(bytes),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(moved) => now = moved,
            }
        }
    }

    fn charge(&self, bytes: u64) {
        self.held.fetch_add(bytes, Ordering::Relaxed);
    }

    fn release(&self, bytes: u64) {
        let mut now = self.held.load(Ordering::Relaxed);
        while let Err(moved) = self.held.compare_exchange_weak(
            now,
            now.saturating_sub(bytes),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            now = moved;
        }
        self.released.notify_waiters();
    }
}

impl AdmissionController {
    /// The instance's read memory: (held, capacity), capacity 0 = none.
    pub(crate) fn read_memory(&self) -> (u64, u64) {
        let memory = &self.inner.read_memory;
        (
            memory.held.load(Ordering::Relaxed),
            memory.capacity.load(Ordering::Relaxed),
        )
    }

    /// Reads refused after their wait, at the project's line or the
    /// instance's, since boot.
    pub(crate) fn read_memory_refusals(&self) -> u64 {
        self.inner.read_memory.refused.load(Ordering::Relaxed)
    }

    /// Refusals that more instances could relieve, since boot (fleet item
    /// 6): reads refused for read memory and the instance-wide sheds (in
    /// flight, RSS, survival: `shed.total`). A per-stream shed (one stream's
    /// cap is no instance's), a wedged shard's (it wants a rebalance) and a
    /// fair shed (it blames one project on purpose) are left out.
    pub(crate) fn instance_refusals(&self) -> u64 {
        self.read_memory_refusals()
            .saturating_add(self.inner.shed_snapshot().total)
    }

    /// Rigs size the instance's read memory (the rig sheds no RSS).
    #[cfg(test)]
    pub(crate) fn set_read_memory_capacity(&self, bytes: u64) {
        self.inner
            .read_memory
            .capacity
            .store(bytes, Ordering::Relaxed);
    }
}

/// What a read claims as it takes data into its page (`ReadHold::claim`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Claim {
    /// Stored chunk bytes it is about to fetch from the store.
    Fetched,
    /// Plaintext it is about to admit to its page.
    Decoded,
}

/// Why a read's reservation was refused after its wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadRefusal {
    /// Its project's read bytes would have passed the project's line.
    Project,
    /// The instance's read memory had no room.
    Instance,
}

impl ReadRefusal {
    /// A refusal at a project's line is one of the project's memory sheds.
    fn counted(self, project: Option<&ProjectReadBytes>) -> Self {
        if let (Self::Project, Some(project)) = (self, project) {
            project.refused();
        }
        self
    }
}

/// One request's read memory, in both ledgers.
pub(crate) struct ReadHold {
    ctl: AdmissionController,
    project: Option<ProjectReadBytes>,
    /// Its project's byte weight: a woken wait takes again under its
    /// project's memory line at it, read when it wakes
    /// (`AdmissionController::project_memory_line`).
    byte_weight: u64,
    /// What admission reserved: what a woken wait takes again before it
    /// renders. 0 for a hold no admission reserved.
    budget: u64,
    bytes: AtomicU64,
    /// What the read has claimed since it was last reserved, of stored
    /// chunks it fetched and of plaintext it decoded: its hold grows to
    /// cover the larger (`claim`).
    fetched: AtomicU64,
    decoded: AtomicU64,
    /// Deep-read request state charged into `project` beside the page
    /// (`READ_REQUEST_STATE_BYTES` once a sealed chunk is claimed, 0
    /// otherwise); released on `settle`, `unreserve`, or `drop`.
    state_bytes: AtomicU64,
    rendered: AtomicBool,
}

#[derive(Clone, Copy)]
struct SplitTake {
    mem: u64,
    proj: u64,
    own: u64,
    strict_mem: bool,
}

impl ReadHold {
    /// Reserve `bytes` for a page read in both ledgers: its project's,
    /// under the project's `line`, and the instance's. A read that does not
    /// fit waits up to `READ_MEMORY_WAIT` for reads and bodies to release
    /// enough, then is refused for the ledger that last refused it.
    pub(crate) async fn reserve(
        ctl: &AdmissionController,
        project: Option<ProjectReadBytes>,
        line: u64,
        bytes: u64,
    ) -> Result<Self, ReadRefusal> {
        let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
        Self::take_until(
            &ctl.inner.read_memory,
            project.as_ref(),
            line,
            || bytes,
            deadline,
        )
        .await?;
        Ok(Self::holding(ctl, project, bytes))
    }

    /// Reserve `bytes` as `reserve` does, waiting for room until `deadline`
    /// rather than `READ_MEMORY_WAIT`: a read whose request is already
    /// parked waits for room within its own wait.
    pub(crate) async fn reserve_until(
        ctl: &AdmissionController,
        project: Option<ProjectReadBytes>,
        line: u64,
        bytes: u64,
        deadline: tokio::time::Instant,
    ) -> Result<Self, ReadRefusal> {
        let memory = &ctl.inner.read_memory;
        Self::take_until(memory, project.as_ref(), line, || bytes, deadline).await?;
        Ok(Self::holding(ctl, project, bytes))
    }

    /// Reserve `bytes` in both ledgers as `reserve` does, without waiting:
    /// `None` when either has no room now. Tests hold memory with it.
    #[cfg(test)]
    pub(crate) fn try_reserve(
        ctl: &AdmissionController,
        project: Option<ProjectReadBytes>,
        line: u64,
        bytes: u64,
    ) -> Option<Self> {
        let memory = &ctl.inner.read_memory;
        Self::take(memory, project.as_ref(), line, bytes).ok()?;
        Some(Self::holding(ctl, project, bytes))
    }

    /// The hold of `bytes` a reservation took in both ledgers.
    fn holding(ctl: &AdmissionController, project: Option<ProjectReadBytes>, bytes: u64) -> Self {
        Self {
            ctl: ctl.clone(),
            project,
            byte_weight: 1,
            budget: bytes,
            bytes: AtomicU64::new(bytes),
            fetched: AtomicU64::new(0),
            decoded: AtomicU64::new(0),
            state_bytes: AtomicU64::new(0),
            rendered: AtomicBool::new(false),
        }
    }

    /// The read is about to hold `bytes` more of `claim` (stored chunks it
    /// fetches, or plaintext it admits to its page): what it has claimed of
    /// that kind so far plus these, or of the other kind if larger, must fit
    /// in its hold, which grows, without waiting, in both ledgers to cover
    /// it. False when it cannot: the read takes nothing more and its page
    /// ends there. `forced` takes the bytes whatever the room (a read's
    /// first chunk or record: one read always makes progress, as one read
    /// always fits). A rendered hold claims nothing: its page's exact size
    /// replaced the reservation.
    pub(crate) fn claim(&self, claim: Claim, bytes: u64, forced: bool) -> bool {
        if self.rendered.load(Ordering::Relaxed) {
            return true;
        }
        let (mine, other) = match claim {
            Claim::Fetched => (&self.fetched, &self.decoded),
            Claim::Decoded => (&self.decoded, &self.fetched),
        };
        let claimed = mine.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let short = claimed
            .max(other.load(Ordering::Relaxed))
            .saturating_sub(self.bytes());
        if short == 0 {
            return true;
        }
        if forced {
            self.resize(self.bytes() + short);
            return true;
        }
        let line = self.ctl.project_memory_line(self.byte_weight);
        let memory = &self.ctl.inner.read_memory;
        if Self::take(memory, self.project.as_ref(), line, short).is_ok() {
            self.bytes.fetch_add(short, Ordering::Relaxed);
            return true;
        }
        mine.fetch_sub(bytes, Ordering::Relaxed);
        false
    }

    /// A woken wait is about to render: take again what its page may
    /// materialize, `at_most()` (its whole admission budget when that is
    /// `None`) and never more than that budget, under the project's line
    /// and the instance's read memory, as admission did, waiting for room
    /// until `deadline` (the wait's own). `at_most` is measured on every
    /// attempt, so what arrives while the wait waits for room is taken
    /// too, never only what had arrived when it woke (public-beta phase B
    /// item B8). False when no room came by then: the wait must end
    /// without a page. A rendered hold, or one that already holds its
    /// budget, takes nothing.
    pub(crate) async fn resume_with(
        &self,
        deadline: tokio::time::Instant,
        at_most: impl Fn() -> Option<u64>,
    ) -> bool {
        let short = self.budget.saturating_sub(self.bytes());
        if self.rendered.load(Ordering::Relaxed) || short == 0 {
            return true;
        }
        let line = self.ctl.project_memory_line(self.byte_weight);
        let memory = &self.ctl.inner.read_memory;
        let wanted = || at_most().map_or(short, |bytes| bytes.min(short));
        match Self::take_until(memory, self.project.as_ref(), line, wanted, deadline).await {
            Ok(taken) => {
                self.bytes.fetch_add(taken, Ordering::Relaxed);
                true
            }
            Err(_) => false,
        }
    }

    /// `take` of what `bytes` measures, measured again and retried on
    /// every release until it fits or `deadline` has passed: the bytes
    /// taken, or refused for the ledger that refused it last.
    async fn take_until(
        memory: &ReadMemory,
        project: Option<&ProjectReadBytes>,
        line: u64,
        bytes: impl Fn() -> u64,
        deadline: tokio::time::Instant,
    ) -> Result<u64, ReadRefusal> {
        Self::take_split_until(
            memory,
            project,
            line,
            || {
                let b = bytes();
                SplitTake {
                    mem: b,
                    proj: b,
                    own: 0,
                    strict_mem: false,
                }
            },
            deadline,
        )
        .await
        .map(|req| req.mem)
    }

    /// `take_split` of what `req` measures, retried on every release until
    /// both ledgers fit or `deadline` has passed.
    async fn take_split_until(
        memory: &ReadMemory,
        project: Option<&ProjectReadBytes>,
        line: u64,
        req: impl Fn() -> SplitTake,
        deadline: tokio::time::Instant,
    ) -> Result<SplitTake, ReadRefusal> {
        let first = req();
        if Self::take_split(memory, project, line, first).is_ok() {
            return Ok(first);
        }
        loop {
            // Registered before the retry so a release between the check and
            // parking is never missed. Wait on the ledger that refused this
            // attempt: rolling back a project reservation on instance refusal
            // wakes sibling project-blocked waiters without spinning this
            // instance-blocked attempt.
            let mut inst_released = Box::pin(memory.released.notified());
            inst_released.as_mut().enable();
            let mut proj_released = project.map(|p| {
                let mut n = Box::pin(p.released().notified());
                n.as_mut().enable();
                n
            });
            let next = req();
            let refusal = match Self::take_split(memory, project, line, next) {
                Ok(()) => return Ok(next),
                Err(refusal) => refusal,
            };
            let timed_out = match (refusal, proj_released.as_mut()) {
                (ReadRefusal::Project, Some(n)) => {
                    tokio::time::timeout_at(deadline, n).await.is_err()
                }
                _ => tokio::time::timeout_at(deadline, inst_released)
                    .await
                    .is_err(),
            };
            if timed_out {
                memory.refused.fetch_add(1, Ordering::Relaxed);
                return Err(refusal.counted(project));
            }
        }
    }

    /// Take `bytes` in both ledgers at once, or in neither.
    fn take(
        memory: &ReadMemory,
        project: Option<&ProjectReadBytes>,
        line: u64,
        bytes: u64,
    ) -> Result<(), ReadRefusal> {
        Self::take_split(
            memory,
            project,
            line,
            SplitTake {
                mem: bytes,
                proj: bytes,
                own: 0,
                strict_mem: false,
            },
        )
    }

    /// Take `req.mem` from the instance's read memory and `req.proj` from
    /// `project` under `line` (beside `req.own` already held by this read)
    /// at once, or in neither.
    fn take_split(
        memory: &ReadMemory,
        project: Option<&ProjectReadBytes>,
        line: u64,
        req: SplitTake,
    ) -> Result<(), ReadRefusal> {
        if let Some(project) = project
            && !project.try_reserve_beside(req.proj, line, req.own)
        {
            return Err(ReadRefusal::Project);
        }
        if req.mem == 0 || memory.try_take(req.mem, req.strict_mem) {
            return Ok(());
        }
        // Roll back the project reservation: `project.release` notifies
        // sibling project-blocked waiters without waking this attempt's own
        // `ReadRefusal::Instance` wait on `memory.released`.
        if let Some(project) = project {
            project.release(req.proj);
        }
        Err(ReadRefusal::Instance)
    }

    /// A hold for a page no admission reserved (a consumer pull's batch):
    /// it holds nothing until the page renders.
    pub(crate) fn unreserved(ctl: &AdmissionController, project: Option<ProjectReadBytes>) -> Self {
        Self {
            ctl: ctl.clone(),
            project,
            byte_weight: 1,
            budget: 0,
            bytes: AtomicU64::new(0),
            fetched: AtomicU64::new(0),
            decoded: AtomicU64::new(0),
            state_bytes: AtomicU64::new(0),
            rendered: AtomicBool::new(true),
        }
    }

    /// The same hold, for a project of byte weight `byte_weight`, whose
    /// memory line its woken wait takes again under (layout 6A package 1).
    pub(crate) fn weighted(mut self, byte_weight: u64) -> Self {
        self.byte_weight = byte_weight;
        self
    }

    /// The bytes this hold holds now.
    fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Move both ledgers from what this hold holds to `bytes`: a growth is
    /// charged (the bytes already exist), a shrink released.
    fn resize(&self, bytes: u64) {
        let before = self.bytes.swap(bytes, Ordering::Relaxed);
        if bytes > before {
            let grown = bytes - before;
            self.ctl.inner.read_memory.charge(grown);
            if let Some(project) = &self.project {
                project.charge(grown);
            }
        } else if before > bytes {
            // The project's first: the instance's release notifies the
            // reads waiting on either ledger.
            let shrunk = before - bytes;
            if let Some(project) = &self.project {
                project.release(shrunk);
            }
            self.ctl.inner.read_memory.release(shrunk);
        }
    }

    /// `claim` as a read's first sealed chunk takes it: what it has claimed
    /// of `claim` so far plus `bytes`, or of the other kind if larger, must
    /// fit in its hold, which grows in both ledgers to cover it, waiting for
    /// room until `deadline` as admission does (`take_split_until`). On the
    /// first `Claim::Fetched` with a project ledger, the project ledger also
    /// charges `READ_REQUEST_STATE_BYTES` beside the page (edge change #280)
    /// until `settle`, `unreserve`, or `drop`. `Err` is the ledger that
    /// stayed full, as admission refuses: the claim is undone and the read
    /// takes nothing. A rendered hold claims nothing.
    pub(crate) async fn claim_until(
        &self,
        claim: Claim,
        bytes: u64,
        deadline: tokio::time::Instant,
    ) -> Result<(), ReadRefusal> {
        if self.rendered.load(Ordering::Relaxed) {
            return Ok(());
        }
        let (mine, other) = match claim {
            Claim::Fetched => (&self.fetched, &self.decoded),
            Claim::Decoded => (&self.decoded, &self.fetched),
        };
        let before = mine.fetch_add(bytes, Ordering::Relaxed);
        let other_now = other.load(Ordering::Relaxed);
        let need = (before + bytes).max(other_now);
        let held = self.bytes();
        let page_short = need.saturating_sub(held);
        let cur_state = self.state_bytes.load(Ordering::Relaxed);
        let state_add = match (&self.project, claim, cur_state) {
            (Some(_), Claim::Fetched, 0) if self.budget <= READ_INITIAL_RESERVE => {
                READ_REQUEST_STATE_BYTES
            }
            _ => 0,
        };
        let proj_short = page_short.saturating_add(state_add);
        if proj_short == 0 {
            return Ok(());
        }
        let line = self.ctl.project_memory_line(self.byte_weight);
        let memory = &self.ctl.inner.read_memory;
        let fast = SplitTake {
            mem: page_short,
            proj: proj_short,
            own: held.saturating_add(cur_state),
            strict_mem: true,
        };
        if Self::take_split(memory, self.project.as_ref(), line, fast).is_ok() {
            self.bytes.fetch_add(page_short, Ordering::Relaxed);
            self.state_bytes.fetch_add(state_add, Ordering::Relaxed);
            return Ok(());
        }
        // Release unused pre-reservation before waiting so concurrent readers
        // holding 256 KiB cannot deadlock each other waiting for state or
        // first-chunk room.
        let backed = before.max(other_now);
        let unused = held.saturating_sub(backed);
        self.resize(backed);
        let slow = SplitTake {
            mem: page_short.saturating_add(unused),
            proj: proj_short.saturating_add(unused),
            own: backed.saturating_add(cur_state),
            strict_mem: true,
        };
        match Self::take_split_until(memory, self.project.as_ref(), line, || slow, deadline).await {
            Ok(taken) => {
                self.bytes.fetch_add(taken.mem, Ordering::Relaxed);
                self.state_bytes.fetch_add(state_add, Ordering::Relaxed);
                Ok(())
            }
            Err(refusal) => {
                mine.fetch_sub(bytes, Ordering::Relaxed);
                Err(refusal)
            }
        }
    }

    fn release_state(&self) {
        let state = self.state_bytes.swap(0, Ordering::Relaxed);
        if state == 0 {
            return;
        }
        if let Some(project) = &self.project {
            project.release(state);
        }
    }

    /// The request waits for data: nothing is materialized while it waits,
    /// so an unrendered reservation is released.
    pub(crate) fn unreserve(&self) {
        if !self.rendered.load(Ordering::Relaxed) {
            self.fetched.store(0, Ordering::Relaxed);
            self.decoded.store(0, Ordering::Relaxed);
            self.release_state();
            self.resize(0);
        }
    }

    /// A page of `served` bytes rendered: the first replaces the
    /// reservation with the page's exact size (releasing any deep-read
    /// request state), a later one adds to it.
    pub(crate) fn settle(&self, served: u64) {
        self.release_state();
        if self.rendered.swap(true, Ordering::Relaxed) {
            self.resize(self.bytes().saturating_add(served));
        } else {
            self.resize(served);
        }
    }

    /// The response the request answered: a rendered page's hold rides its
    /// body until the body ends or is dropped; anything else releases the
    /// hold now (a refusal or a failure renders no page).
    pub(crate) fn attach(self, response: Response) -> Response {
        if !self.rendered.load(Ordering::Relaxed) || self.bytes() == 0 {
            return response;
        }
        let (parts, inner) = response.into_parts();
        let held = HeldBody {
            inner,
            pending: Bytes::new(),
            _hold: self,
        };
        Response::from_parts(parts, Body::new(held))
    }
}

impl Drop for ReadHold {
    fn drop(&mut self) {
        self.release_state();
        self.resize(0);
    }
}

/// A response body that holds its page's read memory until it ends.
struct HeldBody {
    inner: Body,
    /// The rest of the frame the inner body last yielded.
    pending: Bytes,
    _hold: ReadHold,
}

impl hyper::body::Body for HeldBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let this = self.get_mut();
        if this.pending.is_empty() {
            match Pin::new(&mut this.inner).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) => this.pending = data,
                    Err(other) => return Poll::Ready(Some(Ok(other))),
                },
                other => return other,
            }
        }
        let next = this.pending.len().min(HELD_FRAME_BYTES);
        Poll::Ready(Some(Ok(Frame::data(this.pending.split_to(next)))))
    }

    fn is_end_stream(&self) -> bool {
        self.pending.is_empty() && self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let inner = self.inner.size_hint();
        let pending = self.pending.len() as u64;
        match inner.exact() {
            Some(exact) => SizeHint::with_exact(exact + pending),
            None => {
                let mut hint = SizeHint::new();
                hint.set_lower(inner.lower() + pending);
                if let Some(upper) = inner.upper() {
                    hint.set_upper(upper + pending);
                }
                hint
            }
        }
    }
}

#[cfg(test)]
mod tests;
