//! Public replay/long-poll application operation. Protocol adapters decode their
//! own cursors and render these typed positions; neither surface invokes the
//! other surface's HTTP handler.
use super::{Continuation, ObservationKey, ReadPosition, ReadService, ReadTopology, WriterHistory};
use crate::crypto::StreamKey;
use crate::registry::StreamDesc;
use crate::shard::{Deliver, StreamHandle};
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
pub(crate) enum ReadStart {
    Beginning,
    Now,
    /// A durable position: valid across owner changes.
    Position(ReadPosition),
    /// A position past the durable frontier when it was minted, bound to the
    /// history that served the suffix below it (TLA-018-F3).
    Continue(ReadPosition, Continuation),
}
impl ReadStart {
    /// The continuation a page starting at `start` in `segment` carries
    /// forward: only a page that begins exactly at the continued position.
    pub(crate) fn continuation_at(&self, segment: u32, start: u64) -> Option<&Continuation> {
        match self {
            Self::Continue(at, continuation) if at.segment == segment && at.after == start => {
                Some(continuation)
            }
            Self::Beginning | Self::Now | Self::Position(_) | Self::Continue(..) => None,
        }
    }
}
/// Where a span scan starts. "Now" has its own variant so that every scan
/// index, `u64::MAX` included, is an ordinary position with ordinary
/// past-the-tail semantics; no number selects live-tail behaviour.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScanStart {
    /// The span's tail at the moment the owner executes the read.
    Now,
    At(u64),
}
impl ScanStart {
    /// A span's first record.
    const FIRST: Self = Self::At(0);
    /// The scan index this start denotes in a span whose tail is `tail`.
    const fn against(self, tail: u64) -> u64 {
        match self {
            Self::Now => tail,
            Self::At(at) => at,
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum ReadMode {
    Replay,
    LongPoll(Duration),
    Head,
}
#[derive(Clone)]
pub(crate) struct ReadCommand {
    pub descriptor: StreamDesc,
    pub key: Option<StreamKey>,
    pub start: ReadStart,
    pub selector: Option<String>,
    pub mode: ReadMode,
    pub visibility: Deliver,
    pub max_bytes: usize,
    pub tail_max_bytes: usize,
    pub allow_remote: bool,
    pub refresh: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum ReadResultKind {
    Data,
    Snapshot,
    Timeout,
    Head,
    Handoff,
}
#[expect(
    clippy::struct_excessive_bools,
    reason = "ReadOutcome; the outcome reports independent facts (up to date, closed, waited, filtered) that the wire renders as separate headers; an enum would force one axis onto independent flags. The next position's continuation is an optional value, not another flag"
)]
pub(crate) struct ReadOutcome {
    pub descriptor: StreamDesc,
    pub records: super::PlainBatch,
    pub next: ReadPosition,
    pub durable: Option<ReadPosition>,
    /// Set when `next` continues a provisional suffix; `None` means `next`
    /// is a durable position.
    pub continuation: Option<Continuation>,
    pub pending_from: Option<usize>,
    pub up_to_date: bool,
    pub closed: bool,
    pub kind: ReadResultKind,
    pub segmented: bool,
    pub identity: [u8; 16],
    pub scan_from: u64,
    pub end: u64,
    pub waited: bool,
    pub wait_micros: u64,
    pub read_micros: u64,
}
#[derive(Debug)]
pub(crate) enum ReadFailure {
    Missing,
    Gone,
    Creating,
    MissingKey,
    WrongKey,
    InvalidCursor,
    ChangedIncarnation,
    CursorBeyondTail,
    /// A continuation's provisional suffix was lost and cannot be proven
    /// unchanged; the client resumes from this durable recovery position.
    HistoryReplaced(ReadPosition),
    KeylessLive,
    AppliedFork,
    Resolve(crate::shard_directory::ResolveError),
    /// The read's storage step failed; an engine that stopped serving under
    /// it is typed inside (edge #259).
    Storage(super::StorageFailure),
    Remote(crate::application::read_remote::RemoteSpanError),
}
impl std::fmt::Display for ReadFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for ReadFailure {}

impl ReadOutcome {
    #[expect(
        clippy::too_many_arguments,
        reason = "ReadOutcome::empty; an empty outcome still carries every fact the wire renders (cursor, closure, waiting, filtering), and now takes the serving writer's history because its cursor may continue a provisional suffix; a builder would exist for this single call site"
    )]
    fn empty(
        command: &ReadCommand,
        position: ReadPosition,
        end: u64,
        durable: u64,
        history: WriterHistory,
        closed: bool,
        kind: ReadResultKind,
        identity: [u8; 16],
    ) -> Self {
        let segmented = command
            .descriptor
            .segments
            .as_ref()
            .is_some_and(|map| map.segments.len() > 1 || map.pending.is_some());
        let records = super::PlainBatch::default();
        let durable = (command.visibility == Deliver::Applied).then_some(ReadPosition {
            segment: position.segment,
            after: position.after.min(durable),
        });
        let observer = command
            .key
            .as_ref()
            .map(|key| ObservationKey::of(key, &command.descriptor.epoch()));
        let continuation = durable.zip(observer).and_then(|(durable, observer)| {
            let incoming = command
                .start
                .continuation_at(position.segment, position.after);
            Continuation::after_page(
                incoming,
                position.after,
                &records,
                position,
                durable,
                history,
                &observer,
            )
        });
        Self {
            descriptor: command.descriptor.clone(),
            records,
            next: position,
            durable,
            continuation,
            pending_from: None,
            up_to_date: !matches!(kind, ReadResultKind::Handoff | ReadResultKind::Head)
                && !(segmented && kind == ReadResultKind::Timeout),
            closed,
            kind,
            segmented,
            identity,
            scan_from: position.after,
            end,
            waited: false,
            wait_micros: 0,
            read_micros: 0,
        }
    }
}

impl ReadService {
    /// Authenticate the immutable incarnation before any shard/history work.
    pub(crate) fn authorize_read(command: &ReadCommand) -> Result<(), ReadFailure> {
        let desc = &command.descriptor;
        if !crate::application::creation::desc_alive(desc) {
            return Err(if desc.soft_deleted {
                ReadFailure::Gone
            } else {
                ReadFailure::Missing
            });
        }
        if desc.init.is_some() {
            return Err(ReadFailure::Creating);
        }
        let segmented = desc
            .segments
            .as_ref()
            .is_some_and(|m| m.segments.len() > 1 || m.pending.is_some());
        if !matches!(command.mode, ReadMode::Head) || segmented || desc.forked_from.is_some() {
            let key = command.key.as_ref().ok_or(ReadFailure::MissingKey)?;
            if !crate::application::read_keys::fingerprint_matches(
                key,
                &desc.epoch(),
                &desc.key_fingerprint,
            ) {
                return Err(ReadFailure::WrongKey);
            }
        }
        if command.visibility == Deliver::Applied && desc.forked_from.is_some() {
            return Err(ReadFailure::AppliedFork);
        }
        if segmented && matches!(command.mode, ReadMode::LongPoll(_)) && command.selector.is_none()
        {
            return Err(ReadFailure::KeylessLive);
        }
        Ok(())
    }

    /// Refresh is bounded to one attempt and must retain the exact project and
    /// incarnation. A replacement at the same name is never an implicit retry.
    async fn refreshed_read(&self, mut command: ReadCommand) -> Result<ReadOutcome, ReadFailure> {
        let original = command.descriptor;
        self.registry.invalidate(&original.sref());
        let fresh = self
            .registry
            .get(&original.sref())
            .await
            .map_err(|e| ReadFailure::Storage(e.into()))?
            .ok_or(ReadFailure::Missing)?;
        if fresh.epoch() != original.epoch() {
            return Err(ReadFailure::ChangedIncarnation);
        }
        command.descriptor = fresh;
        command.refresh = false;
        let command = self.with_lineage(command).await?;
        Box::pin(self.execute_read(command)).await
    }

    /// A page of `segment` from `owner`, through the peer read hop (F6, addendum 2026-11-18 A2).
    /// A `409` naming this instance (its view was stale; the peer client refreshed it from that
    /// answer) resolves the read once more from the top, here, when the refreshed view gives this
    /// instance the segment. Otherwise the page's answer stands: no third hop.
    ///
    /// The re-resolve runs with no peer hop (`allow_remote: false`,
    /// GATE-DECISION-f6-reresolve-bound-2026-11-18), so a read enters this function at most once
    /// and re-resolves at most once. A re-resolved page that reaches a segment another instance
    /// owns ends there (empty, its cursor at that segment, not up to date); one whose entry
    /// segment is no longer here is answered as a read with no peer hop (`NotOwner`).
    async fn remote_page(
        &self,
        owner: &str,
        command: &ReadCommand,
        segment: u32,
        from: ScanStart,
    ) -> Result<ReadOutcome, ReadFailure> {
        use crate::application::read_remote::RemoteSpanError::RedirectLoop;
        let page = crate::application::read_remote::remote_read_page(
            &self.peer, owner, command, segment, from,
        );
        let page = page.await;
        let me = self.ownership.instance();
        let named_here =
            matches!(&page, Err(ReadFailure::Remote(RedirectLoop { second, .. })) if second == me);
        if named_here && self.owns_here(command, segment) {
            let here = ReadCommand {
                allow_remote: false,
                ..command.clone()
            };
            return Box::pin(self.execute_read(here)).await;
        }
        page
    }

    /// Whether this instance's view gives it `segment` of `command`'s stream.
    fn owns_here(&self, command: &ReadCommand, segment: u32) -> bool {
        let Some(route) = command.descriptor.segment_route_by_id(segment) else {
            return false;
        };
        let owner = self
            .ownership
            .effective_owner(&self.shards.prefix_for(&route));
        owner.as_deref() == Some(self.ownership.instance())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "ReadService::execute_read; one read resolves, checks the start of its entry span, waits, executes and meters in the order the wire contract promises, handing the serving writer's history to every outcome it builds; splitting it would hide which step each header reports"
    )]
    #[expect(
        clippy::let_underscore_must_use,
        reason = "ReadService::execute_read; a topology schedule the rebalancer cannot take is re-driven by the next read of the same stream; a handled result would only restate that the schedule is advisory. Neither the entry-span start check nor the writer history passed to empty outcomes discards a result"
    )]
    #[expect(
        clippy::excessive_nesting,
        reason = "ReadService::execute_read; the read nests the remote redirect inside the not-owner branch and the refresh and resume decisions inside the long-poll wait; flattening them would separate the decisions from the wait and the ownership verdict they follow. The entry-span start check (one call at loop depth) and the writer history passed to empty outcomes add no nested block"
    )]
    pub(crate) async fn execute_read(
        &self,
        mut command: ReadCommand,
    ) -> Result<ReadOutcome, ReadFailure> {
        Self::authorize_read(&command)?;
        command.max_bytes = command.max_bytes.clamp(1, 8 << 20);
        command.tail_max_bytes = command.tail_max_bytes.clamp(1, command.max_bytes);
        if command.descriptor.forked_from.is_some() {
            return self.execute_fork_read(command).await;
        }
        let desc = &command.descriptor;
        let segmented = desc
            .segments
            .as_ref()
            .is_some_and(|m| m.segments.len() > 1 || m.pending.is_some());
        let topology = ReadTopology::new(desc, command.selector.as_deref());
        let desc = &topology.descriptor;
        let spans = &topology.spans;
        if spans.is_empty() {
            return Err(ReadFailure::Storage("empty read lineage".into()));
        }
        let (mut index, mut from) = match command.position_in(&topology) {
            Ok(position) => position,
            Err(_) if command.refresh => return self.refreshed_read(command).await,
            Err(error) => return Err(error),
        };
        let entry_index = index;
        loop {
            let span = &spans[index];
            let identity = desc.dynamic_segment_identity(span.seg_id);
            let route = desc.segment_route(span);
            let engine = match self
                .shards
                .resolve_routed(&route, crate::shard_directory::Adoption::External)
                .await
            {
                Ok(engine) => engine,
                Err(error) => {
                    if let crate::shard_directory::ResolveError::NotOwner { owner, .. } = &error {
                        if command.allow_remote && !matches!(command.mode, ReadMode::LongPoll(_)) {
                            return self.remote_page(owner, &command, span.seg_id, from).await;
                        }
                        if !command.allow_remote && index > entry_index {
                            return Ok(ReadOutcome::empty(
                                &command,
                                ReadPosition {
                                    segment: span.seg_id,
                                    after: 0,
                                },
                                0,
                                0,
                                WriterHistory::UNKNOWN,
                                false,
                                ReadResultKind::Handoff,
                                identity,
                            ));
                        }
                    }
                    return Err(ReadFailure::Resolve(error));
                }
            };
            let handle = engine
                .stream_handle(identity)
                .await
                .map_err(|e| ReadFailure::Storage(e.into()))?;
            if let Some(key) = &command.key {
                self.keys.put(identity, key.clone(), desc.epoch());
            }
            let (mut end, mut closed, mut durable) = tail_state(&handle, command.visibility);
            let last = index + 1 == spans.len();
            let live_last = span.sealed_next_offset.is_none() && last;
            if closed && live_last && command.refresh {
                let _ = self.topology.schedule(desc);
                return self.refreshed_read(command).await;
            }
            let seal_gap = closed
                && live_last
                && desc
                    .segments
                    .as_ref()
                    .and_then(|m| m.pending.as_ref())
                    .is_some_and(|p| p.segs.contains(&span.seg_id));
            end = span.sealed_next_offset.unwrap_or(end);
            let start = from.against(end);
            if index == entry_index {
                check_entry_start(&command, &engine, &handle, start, durable).await?;
            }
            if command.visibility == Deliver::Applied && start > end {
                return Err(ReadFailure::CursorBeyondTail);
            }
            if start >= end && !last {
                index += 1;
                from = ScanStart::FIRST;
                continue;
            }
            let position = ReadPosition {
                segment: span.seg_id,
                after: start,
            };
            if matches!(command.mode, ReadMode::Head) {
                return Ok(ReadOutcome::empty(
                    &command,
                    ReadPosition {
                        after: end,
                        ..position
                    },
                    end,
                    durable,
                    WriterHistory::of(&engine),
                    closed && last && !seal_gap,
                    ReadResultKind::Head,
                    identity,
                ));
            }
            if from == ScanStart::Now && matches!(command.mode, ReadMode::Replay) {
                let mut out = ReadOutcome::empty(
                    &command,
                    position,
                    end,
                    durable,
                    WriterHistory::of(&engine),
                    closed && !seal_gap,
                    ReadResultKind::Snapshot,
                    identity,
                );
                out.up_to_date = !seal_gap;
                return Ok(out);
            }
            let wait_started = std::time::Instant::now();
            let mut waited = false;
            if let ReadMode::LongPoll(wait) = &mut command.mode
                && last
                && start >= end
                && !closed
            {
                (end, closed, durable) = wait_tail(&handle, command.visibility, start, wait).await;
                waited = end > start;
                if closed && command.refresh {
                    let _ = self.topology.schedule(desc);
                    return self.refreshed_read(command).await;
                }
            }
            #[expect(
                clippy::cast_possible_truncation,
                reason = "ReadService::execute_read; the long-poll wait stamp: a wait measured in microseconds fits u64 for any request lifetime; a checked conversion would only restate the clock"
            )]
            let wait_micros = wait_started.elapsed().as_micros() as u64;
            if matches!(command.mode, ReadMode::LongPoll(_)) && start >= end {
                let resume = if segmented {
                    position
                } else {
                    ReadPosition {
                        after: end,
                        ..position
                    }
                };
                let mut out = ReadOutcome::empty(
                    &command,
                    resume,
                    end,
                    durable,
                    WriterHistory::of(&engine),
                    closed && !seal_gap,
                    ReadResultKind::Timeout,
                    identity,
                );
                out.up_to_date = !segmented && !seal_gap;
                out.wait_micros = wait_micros;
                return Ok(out);
            }
            return ResolvedRead {
                command: &command,
                topology: &topology,
                index,
                start,
                engine,
                handle,
                closed,
                seal_gap,
                segmented,
                waited,
                wait_micros,
            }
            .execute()
            .await;
        }
    }

    async fn execute_fork_read(&self, command: ReadCommand) -> Result<ReadOutcome, ReadFailure> {
        let desc = &command.descriptor;
        let (_, handle) = self.handle_of(desc).await.map_err(ReadFailure::Storage)?;
        let key = command.key.as_ref().ok_or(ReadFailure::MissingKey)?;
        self.keys.put(handle.hash, key.clone(), desc.epoch());
        let (mut end, mut closed, mut durable) = tail_state(&handle, Deliver::Durable);
        let segment = desc.resolve_segment("").seg_id;
        let start = match command.start {
            ReadStart::Beginning => 0,
            ReadStart::Now => end,
            ReadStart::Position(p) if p.segment == segment => p.after,
            _ => return Err(ReadFailure::InvalidCursor),
        };
        let position = ReadPosition {
            segment,
            after: start,
        };
        if matches!(command.mode, ReadMode::Head) {
            return Ok(ReadOutcome::empty(
                &command,
                ReadPosition {
                    after: end,
                    ..position
                },
                end,
                durable,
                WriterHistory::UNKNOWN,
                closed,
                ReadResultKind::Head,
                handle.hash,
            ));
        }
        if let ReadMode::LongPoll(wait) = command.mode
            && start >= end
            && !closed
        {
            (end, closed, durable) = wait_fork_tail(&handle, start, wait).await;
        }
        if matches!(command.mode, ReadMode::LongPoll(_)) && start >= end {
            return Ok(ReadOutcome::empty(
                &command,
                ReadPosition {
                    after: end,
                    ..position
                },
                end,
                durable,
                WriterHistory::UNKNOWN,
                closed,
                ReadResultKind::Timeout,
                handle.hash,
            ));
        }
        let page = self
            .read_stitched(desc, key, super::ReadRange::open(start), command.max_bytes)
            .await
            .map_err(ReadFailure::Storage)?;
        let next = ReadPosition {
            segment,
            after: page.scanned_through(start),
        };
        #[expect(
            clippy::unwrap_used,
            reason = "ReadService::execute_fork_read; the closure flag read after the page: a poisoned handle state may hold a partially advanced boundary; recovering it could report a closure that was never committed"
        )]
        let closed = handle.state.lock().unwrap().durable.closed;
        Ok(ReadOutcome {
            descriptor: desc.clone(),
            records: page.recs,
            next,
            durable: None,
            continuation: None,
            pending_from: None,
            up_to_date: page.completed,
            closed: closed && page.completed,
            kind: ReadResultKind::Data,
            segmented: false,
            identity: handle.hash,
            scan_from: start,
            end: page.end,
            waited: false,
            wait_micros: 0,
            read_micros: 0,
        })
    }
}

#[expect(
    clippy::unwrap_used,
    reason = "tail_state; a poisoned handle state may hold a partially advanced boundary; recovering it could serve a tail that was never committed"
)]
fn tail_state(handle: &StreamHandle, visibility: Deliver) -> (u64, bool, u64) {
    let state = handle.state.lock().unwrap();
    let durable = state.durable.next;
    (
        match visibility {
            Deliver::Durable => durable,
            Deliver::Applied => state.applied.next.max(durable),
        },
        state.durable.closed,
        durable,
    )
}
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
async fn wait_tail(
    handle: &StreamHandle,
    visibility: Deliver,
    start: u64,
    wait: &mut Duration,
) -> (u64, bool, u64) {
    wait_tail_measuring(handle, visibility, start, wait, true).await
}

/// A fork's long-poll wait for its durable tail to pass `start`: one that
/// ends with records to read takes its whole page budget again, as
/// `park::resume` does (the owner's round-3 call 3 of 2026-10-13). A
/// fork's page is read from the tail once its fork chain is resolved,
/// after awaits on its ancestors' descriptors (`read_stitched`), so what
/// was appended while it waited cannot bound it.
async fn wait_fork_tail(handle: &StreamHandle, start: u64, mut wait: Duration) -> (u64, bool, u64) {
    wait_tail_measuring(handle, Deliver::Durable, start, &mut wait, false).await
}

/// The parked wait of both, at most 25 s: a `measured` one records
/// `parked_at`, so its take is at most what was appended while it waited;
/// any other never does, so `appended_since` measures nothing and the take
/// is the whole page budget. It ends leaving in `wait` what its deadline
/// had left.
async fn wait_tail_measuring(
    handle: &StreamHandle,
    visibility: Deliver,
    start: u64,
    wait: &mut Duration,
    measured: bool,
) -> (u64, bool, u64) {
    let deadline = tokio::time::Instant::now() + (*wait).min(Duration::from_secs(25));
    let _parked = crate::admission::park::park();
    let mut parked_at = None;
    let appended = |parked_at| move || appended_since(handle, visibility, start, parked_at);
    let tail = loop {
        let durable = handle.waiter().durable.notified();
        let applied = handle.waiter().applied.notified();
        // Read before the tail is checked, so a tail found at most `start`
        // proves nothing past `start` is counted in it.
        let before = measured.then(|| tail_payload(handle, visibility)).flatten();
        let state = tail_state(handle, visibility);
        if state.0 > start || state.1 {
            break resumed(state, start, deadline, appended(parked_at)).await;
        }
        parked_at = parked_at.or(before.map(|(_, payload)| payload));
        if visibility == Deliver::Applied {
            tokio::select! {_=durable=>{},_=applied=>{},_=tokio::time::sleep_until(deadline)=>break resumed(tail_state(handle,visibility),start,deadline,appended(parked_at)).await}
        } else {
            tokio::select! {_=durable=>{},_=tokio::time::sleep_until(deadline)=>break resumed(tail_state(handle,visibility),start,deadline,appended(parked_at)).await}
        }
    };
    *wait = deadline.saturating_duration_since(tokio::time::Instant::now());
    tail
}

/// The tail a wait at `visibility` sees and the payload bytes before it
/// (`TailFields.logical`); `None` from a poisoned handle.
fn tail_payload(handle: &StreamHandle, visibility: Deliver) -> Option<(u64, u64)> {
    let state = handle.state.lock().ok()?;
    let durable = (state.durable.next, state.durable.logical);
    Some(match visibility {
        Deliver::Durable => durable,
        Deliver::Applied => (
            state.applied.next.max(durable.0),
            state.applied.logical.max(durable.1),
        ),
    })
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
    let (next, payload) = tail_payload(handle, visibility)?;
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
    state: (u64, bool, u64),
    start: u64,
    deadline: tokio::time::Instant,
    appended: impl Fn() -> Option<u64>,
) -> (u64, bool, u64) {
    if state.0 > start && !crate::admission::park::resume_at_most(deadline, appended).await {
        return (start, false, state.2.min(start));
    }
    state
}

/// A resolved local physical span carries all inputs that may cross the async
/// history read. Completion derives scanned and durable cursors from one page.
#[expect(
    clippy::struct_excessive_bools,
    reason = "ResolvedRead; a resolved read carries independent facts about its request (filtered, waiting, raw, fork) that the executor consults separately; an enum would force one axis onto independent flags"
)]
struct ResolvedRead<'a> {
    command: &'a ReadCommand,
    topology: &'a ReadTopology,
    index: usize,
    start: u64,
    engine: std::sync::Arc<crate::shard::ShardEngine>,
    handle: std::sync::Arc<StreamHandle>,
    closed: bool,
    seal_gap: bool,
    segmented: bool,
    waited: bool,
    wait_micros: u64,
}
impl ResolvedRead<'_> {
    async fn execute(self) -> Result<ReadOutcome, ReadFailure> {
        let command = self.command;
        let topology = self.topology;
        let span = &topology.spans[self.index];
        let desc = &command.descriptor;
        let last = self.index + 1 == topology.spans.len();
        let identity = self.handle.hash;
        let Self {
            start,
            handle,
            engine,
            closed,
            seal_gap,
            segmented,
            waited,
            wait_micros,
            ..
        } = self;
        let key = command.key.as_ref().ok_or(ReadFailure::MissingKey)?;
        let read_started = std::time::Instant::now();
        let page = super::ReadPlan::segment(
            key,
            &desc.epoch(),
            &handle,
            &engine,
            super::ReadRange::bounded(start, span.sealed_next_offset.unwrap_or(u64::MAX)),
            command.selector.as_deref(),
            if waited {
                command.max_bytes.min(command.tail_max_bytes)
            } else {
                command.max_bytes
            },
            command.visibility,
        )
        .execute()
        .await
        .map_err(ReadFailure::Storage)?;
        #[expect(
            clippy::cast_possible_truncation,
            reason = "ResolvedRead::execute; the page read stamp: a read measured in microseconds fits u64 for any request lifetime; a checked conversion would only restate the clock"
        )]
        let read_micros = read_started.elapsed().as_micros() as u64;
        let (next, mut durable_resume, drained) = topology
            .page_progress(span.seg_id, start, &page)
            .ok_or(ReadFailure::InvalidCursor)?;
        #[expect(
            clippy::unwrap_used,
            reason = "ResolvedRead::execute; the durable floor read after the page: a poisoned handle state may hold a partially advanced boundary; recovering it could serve a floor that was never committed"
        )]
        let floor = handle.state.lock().unwrap().durable.next;
        let hopped = next.segment != span.seg_id;
        if !hopped {
            durable_resume.after = next.after.min(floor);
        }
        let pending = page.recs.iter().position(|record| record.off >= floor);
        let complete = drained && last;
        let durable = (command.visibility == Deliver::Applied).then_some(durable_resume);
        let continuation = durable.and_then(|durable| {
            Continuation::after_page(
                command.start.continuation_at(span.seg_id, start),
                start,
                &page.recs,
                next,
                durable,
                WriterHistory::of(&engine),
                &ObservationKey::of(key, &desc.epoch()),
            )
        });
        Ok(ReadOutcome {
            descriptor: desc.clone(),
            records: page.recs,
            next,
            durable,
            continuation,
            pending_from: (command.visibility == Deliver::Applied)
                .then_some(pending)
                .flatten(),
            up_to_date: complete && !seal_gap,
            closed: complete && closed && !seal_gap,
            kind: ReadResultKind::Data,
            segmented,
            identity,
            scan_from: start,
            end: page.end,
            waited,
            wait_micros,
            read_micros,
        })
    }
}

/// The start of the entry span. A continuation must prove its history; a
/// durable position carries none, so past the durable frontier it may
/// continue a lost suffix and is refused in applied mode.
async fn check_entry_start(
    command: &ReadCommand,
    engine: &std::sync::Arc<crate::shard::ShardEngine>,
    handle: &std::sync::Arc<StreamHandle>,
    start: u64,
    durable: u64,
) -> Result<(), ReadFailure> {
    match &command.start {
        ReadStart::Continue(at, continuation) => {
            verify_continuation(command, engine, handle, *at, continuation).await
        }
        ReadStart::Position(_) if command.visibility == Deliver::Applied && start > durable => {
            Err(ReadFailure::CursorBeyondTail)
        }
        ReadStart::Beginning | ReadStart::Now | ReadStart::Position(_) => Ok(()),
    }
}

/// A continuation continues only the history that served it. Another writer
/// continues it only if a read of `[from, at)` holds exactly what the client
/// observed there; otherwise the suffix was lost and possibly rewritten at
/// the same offsets, and the client must resume from the recovery position,
/// even when the replacement tail has passed `at`.
async fn verify_continuation(
    command: &ReadCommand,
    engine: &std::sync::Arc<crate::shard::ShardEngine>,
    handle: &std::sync::Arc<StreamHandle>,
    at: ReadPosition,
    continuation: &Continuation,
) -> Result<(), ReadFailure> {
    if continuation.history() == WriterHistory::of(engine) {
        return Ok(());
    }
    let key = command.key.as_ref().ok_or(ReadFailure::MissingKey)?;
    let page = super::ReadPlan::segment(
        key,
        &command.descriptor.epoch(),
        handle,
        engine,
        super::ReadRange::bounded(continuation.from(), at.after),
        command.selector.as_deref(),
        8 << 20,
        command.visibility,
    )
    .execute()
    .await
    .map_err(ReadFailure::Storage)?;
    if continuation.observed_in(
        &page,
        at.after,
        &ObservationKey::of(key, &command.descriptor.epoch()),
    ) {
        return Ok(());
    }
    Err(ReadFailure::HistoryReplaced(ReadPosition {
        segment: at.segment,
        after: continuation.recover(),
    }))
}

impl ReadService {
    /// Resolves a continuation start into a verified position for a caller
    /// that serves its own records (SSE), which has no page to carry it.
    pub(crate) async fn settle_continuation(
        &self,
        command: &mut ReadCommand,
    ) -> Result<(), ReadFailure> {
        let ReadStart::Continue(at, continuation) = command.start else {
            return Ok(());
        };
        let desc = &command.descriptor;
        let route = desc
            .segment_route_by_id(at.segment)
            .ok_or(ReadFailure::InvalidCursor)?;
        let engine = self
            .shards
            .resolve_routed(&route, crate::shard_directory::Adoption::External)
            .await
            .map_err(ReadFailure::Resolve)?;
        let handle = engine
            .stream_handle(desc.dynamic_segment_identity(at.segment))
            .await
            .map_err(|e| ReadFailure::Storage(e.into()))?;
        verify_continuation(command, &engine, &handle, at, &continuation).await?;
        command.start = ReadStart::Position(at);
        Ok(())
    }
}

impl ReadCommand {
    fn position_in(&self, topology: &ReadTopology) -> Result<(usize, ScanStart), ReadFailure> {
        match self.start {
            ReadStart::Beginning => Ok((0, ScanStart::FIRST)),
            ReadStart::Now => Ok((topology.spans.len() - 1, ScanStart::Now)),
            ReadStart::Position(position) | ReadStart::Continue(position, _) => topology
                .spans
                .iter()
                .position(|span| span.seg_id == position.segment)
                .map(|index| (index, ScanStart::At(position.after)))
                .ok_or(ReadFailure::InvalidCursor),
        }
    }
}
