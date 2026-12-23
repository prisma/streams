//! A consumer pull's wait between walks of its lineage (shared cells M1
//! and the cost review's 2.4). A pull with `waitMs` that found nothing to
//! lease parks until something can have made a message deliverable, not
//! for a fixed 50 ms between walks:
//!
//! - a record became durable in a lineage segment: the segment handle's
//!   commit notification;
//! - the consumer's own queue state moved (a settle, a nack, a lease taken
//!   by another pull of the consumer): published by a commit, which also
//!   notifies;
//! - one of the consumer's leases expires: its deadline.
//!
//! Every commit that touches the stream notifies its handle, other
//! consumers' receives included, so a wake walks again only when a
//! segment's durable tail or this consumer's state moved, or its engine
//! closed; otherwise the pull parks again. A walk that leases nothing
//! leaves the consumer's state as it was, so idle pulls never wake one
//! another.
//!
//! A wait that ends to walk again first takes the pull's coverage
//! reservation again (shared cells H3: released while it waited), waiting,
//! still parked, for room under its project's line and in the instance's
//! read memory until its deadline; with no room by then it answers empty.
//!
//! A pull pays for the walks that leased nothing (public-beta phase B C7):
//! each wait first has the pull's project pay the coverage those walks
//! read from its read quota, and a wait that ends to walk again first
//! waits, still parked, while the project is in read debt; with the debt
//! standing at its deadline it answers empty.
//!
//! The first wait of each pull always walks once more: its view is taken
//! after the first walk, so a record committed during that walk could
//! otherwise go unseen. From then on each wait compares the view the
//! previous wait recorded as it ended, before the walk that followed.
//!
//! A pull waits on the segments that could deliver next (its frontier,
//! `walk`). One that another instance owns is waited on there: the owner
//! holds a `segment-ready` request until the segment shows the consumer
//! something other than what the pull last saw (A2), so a commit on
//! another server wakes the pull as a local one does. Only a pull whose
//! engine closed, or whose segment's owner does not answer, walks again
//! after a pause instead.
//!
//! No wait holds a stream's handle: an idle segment's can be evicted, and
//! what it last showed stands until a commit moves it (`Watched`).

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use super::ConsumerService;
use super::frontier::Segment;
use crate::application::consumer_remote::{ReadyReply, ReadyRequest, relay_ready};
use crate::shard::waiters::StreamWaiter;
use crate::shard::{ShardEngine, StreamHandle, StreamState};

#[cfg(test)]
mod tests;

/// The pause before a pull walks again when it has nothing to wait on: its
/// engine closed, or a segment's owner did not answer.
const UNWATCHED_PAUSE: Duration = Duration::from_millis(50);

/// A segment a pull that leased nothing waits on, and the instance that
/// owns it when this one does not.
#[derive(Clone, Debug)]
pub(crate) struct Waiting {
    pub segment: Segment,
    pub owner: Option<String>,
}

/// What a pull waits on: its frontier's segments, for one consumer
/// generation of one incarnation.
pub(crate) struct Waits<'a> {
    pub desc: &'a crate::registry::StreamDesc,
    pub consumer: &'a str,
    pub generation: u64,
    pub segments: &'a [Waiting],
}

impl Waits<'_> {
    /// What foreign segment `waiting` shows the consumer at its owner, once
    /// it differs from `seen` or `wait` passes; `None` when the owner did
    /// not answer.
    pub(crate) async fn ready(
        &self,
        service: &ConsumerService,
        waiting: &Waiting,
        seen: Option<View>,
        wait: Duration,
    ) -> Option<View> {
        let owner = waiting.owner.as_deref()?;
        let request = ReadyRequest {
            consumer: self.consumer.to_string(),
            generation: self.generation,
            wait_ms: u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
            seen: seen.map(View::reply),
        };
        let shown = relay_ready(service, self.desc, owner, &waiting.segment, &request);
        shown.await.map(View::of)
    }
}

/// One pull's waits: the view of its lineage each wait last saw.
#[derive(Default)]
pub(crate) struct PullPark {
    seen: Mutex<Option<Vec<View>>>,
}

/// What a segment shows a waiting pull: its durable tail and a digest of
/// the consumer's queue state there (generation, cursor, settled marks and
/// every lease with its deadline and generation).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct View {
    durable: u64,
    consumer: u64,
}

impl View {
    fn of(reply: ReadyReply) -> Self {
        View {
            durable: reply.durable,
            consumer: reply.digest,
        }
    }

    fn reply(self) -> ReadyReply {
        ReadyReply {
            durable: self.durable,
            digest: self.consumer,
        }
    }
}

/// A lineage segment this instance serves, watched for the length of a wait
/// on one consumer's behalf. It holds the segment's waiter and not its handle,
/// which may be evicted meanwhile.
struct Watched {
    engine: Arc<ShardEngine>,
    segment: [u8; 16],
    waiter: Arc<StreamWaiter>,
    /// What the segment showed the consumer when it was last looked at.
    last: Mutex<Option<Look>>,
}

/// What a segment's state holds for a consumer.
#[derive(Clone, Copy)]
struct Look {
    /// The groups the segment's waiter had seen before the look.
    moves: u64,
    view: View,
    /// Whether the segment's queue state was loaded: without it `cursor` and
    /// the view's digest are a consumer's with no rows.
    loaded: bool,
    cursor: u64,
    /// The mean payload of the segment's records.
    mean: u64,
    /// The earliest deadline among the consumer's leases in flight.
    lease: Option<i64>,
}

impl Look {
    fn at(state: &StreamState, consumer: &str, moves: u64, now_ms: i64) -> Self {
        let held = state.queue.consumers.get(consumer);
        let (digest, lease) = held.map_or((0, None), |cs| consumer_digest(cs, now_ms));
        Look {
            moves,
            view: View {
                durable: state.durable.next,
                consumer: digest,
            },
            loaded: state.queue.loaded,
            cursor: held.map_or(0, |cs| cs.cursor),
            mean: state.durable.logical / state.durable.next.max(1),
            lease,
        }
    }

    /// Whether it still holds with the segment's waiter at `moves`: no group
    /// moved the segment and none of the leases ended since.
    fn stands(&self, moves: u64, now_ms: i64) -> bool {
        self.moves == moves && self.lease.is_none_or(|at| at > now_ms)
    }
}

impl Watched {
    /// Watch the segment of `handle` for `consumer`.
    fn of(engine: Arc<ShardEngine>, handle: &StreamHandle, consumer: &str) -> Self {
        let watched = Watched {
            engine,
            segment: handle.hash,
            waiter: handle.waiter().clone(),
            last: Mutex::default(),
        };
        watched.look(consumer);
        watched
    }

    /// What the segment shows the consumer now, from its resident handle. With
    /// the handle evicted, or loaded again without the queue state only a
    /// group loads, what it showed last if that stands. `None` when neither is
    /// known, or the state is poisoned: only a walk can tell.
    fn look(&self, consumer: &str) -> Option<Look> {
        let now_ms = crate::shard::now_ms();
        let moves = self.waiter.moves();
        let mut last = self.last.lock().ok()?;
        let stands = last.filter(|look| look.stands(moves, now_ms));
        let look = match self.engine.resident_handle(&self.segment) {
            Some(handle) => {
                let look = Look::at(&*handle.state.lock().ok()?, consumer, moves, now_ms);
                stands.filter(|_| !look.loaded).unwrap_or(look)
            }
            None => stands?,
        };
        *last = Some(look);
        Some(look)
    }
}

/// What woke a wait.
enum Woke {
    /// A local segment committed.
    Local,
    /// Foreign segment `0` answered what it shows now, or did not answer.
    Foreign(usize, Option<View>),
}

type Wake<'a> = std::pin::Pin<Box<dyn Future<Output = Woke> + Send + 'a>>;

impl PullPark {
    /// Wait, parked, until the consumer may have a deliverable message in
    /// one of the segments it waits on or `deadline` passes, having its
    /// project pay the coverage of the walks that leased nothing first.
    /// True: walk again; false: the deadline passed (already, or while the
    /// project was in read debt, or with no read memory free) and the pull
    /// answers empty.
    pub(crate) async fn wait(
        &self,
        service: &Arc<ConsumerService>,
        waits: &Waits<'_>,
        deadline: Instant,
    ) -> bool {
        crate::admission::park::pay_coverage();
        if Instant::now() >= deadline {
            return false;
        }
        let watched = watch_local(service, waits).await;
        let _parked = crate::admission::park::park();
        let walk = match watched {
            Some(watched) => self.until_moved(service, &watched, waits, deadline).await,
            None => pause(deadline).await,
        };
        walk && crate::admission::park::out_of_read_debt(deadline).await
            && crate::admission::park::resume(deadline).await
    }

    /// Wait on the local segments `watched` and on the foreign ones of
    /// `waits` until a view moved, a lease expired or `deadline` passed:
    /// true, walk again.
    async fn until_moved(
        &self,
        service: &ConsumerService,
        watched: &[Watched],
        waits: &Waits<'_>,
        deadline: Instant,
    ) -> bool {
        let foreign: Vec<&Waiting> = waits
            .segments
            .iter()
            .filter(|w| w.owner.is_some())
            .collect();
        // What each foreign segment last showed; asked once, without
        // waiting, before the first comparison.
        let mut shown: Vec<Option<View>> = Vec::with_capacity(foreign.len());
        for waiting in &foreign {
            shown.push(waits.ready(service, waiting, None, Duration::ZERO).await);
        }
        loop {
            // Registered before the view is read, so no commit after the
            // read goes unnoticed.
            let notified: Vec<_> = watched
                .iter()
                .map(|w| Box::pin(w.waiter.durable.notified()))
                .collect();
            let Some((mut views, lease)) = observe(watched, waits.consumer) else {
                return pause(deadline).await;
            };
            let Some(remote) = shown.iter().copied().collect::<Option<Vec<View>>>() else {
                return pause(deadline).await;
            };
            views.extend(remote);
            if self.moved(views) {
                return true;
            }
            let wake = lease.map_or(deadline, |at| at.min(deadline));
            let left = wake.saturating_duration_since(Instant::now());
            let mut wakes: Vec<Wake<'_>> = notified.into_iter().map(local_wake).collect();
            for (i, waiting) in foreign.iter().enumerate() {
                let seen = shown.get(i).copied().flatten();
                wakes.push(foreign_wake(service, waits, waiting, (i, seen, left)));
            }
            if wakes.is_empty() {
                tokio::time::sleep_until(wake).await;
                return true;
            }
            let woken = futures_util::future::select_all(wakes);
            match tokio::time::timeout_at(wake, woken).await {
                Err(_) => return true,
                Ok((Woke::Local, ..)) => {}
                Ok((Woke::Foreign(i, view), ..)) => shown[i] = view,
            }
        }
    }

    /// Record `views` as seen: whether they differ from the views the
    /// previous wait saw (always, on a pull's first wait).
    fn moved(&self, views: Vec<View>) -> bool {
        let Ok(mut seen) = self.seen.lock() else {
            return true;
        };
        let moved = seen.as_ref() != Some(&views);
        *seen = Some(views);
        moved
    }
}

/// A local segment's commit as a wake.
fn local_wake<'a>(notified: std::pin::Pin<Box<tokio::sync::futures::Notified<'a>>>) -> Wake<'a> {
    Box::pin(async move {
        notified.await;
        Woke::Local
    })
}

/// Foreign segment `at.0`'s readiness at its owner as a wake: what it
/// shows once that differs from `at.1`, within `at.2`.
fn foreign_wake<'a>(
    service: &'a ConsumerService,
    waits: &'a Waits<'a>,
    waiting: &'a Waiting,
    at: (usize, Option<View>, Duration),
) -> Wake<'a> {
    let (i, seen, left) = at;
    Box::pin(async move { Woke::Foreign(i, waits.ready(service, waiting, seen, left).await) })
}

/// The owner's side of `segment-ready`: what the segment of `handle` shows
/// the request's consumer, once it differs from what the request saw or
/// its wait passes. `None` when the engine closed or the state is
/// poisoned.
pub(super) async fn shown(
    engine: Arc<ShardEngine>,
    handle: Arc<StreamHandle>,
    request: &ReadyRequest,
) -> Option<ReadyReply> {
    let watched = [Watched::of(engine, &handle, &request.consumer)];
    let waiter = handle.waiter().clone();
    drop(handle);
    let deadline = Instant::now() + Duration::from_millis(request.wait_ms.min(25_000));
    let seen = request.seen.map(View::of);
    loop {
        let notified = waiter.durable.notified();
        let (views, lease) = observe(&watched, &request.consumer)?;
        let view = *views.first()?;
        if seen != Some(view) || Instant::now() >= deadline {
            return Some(view.reply());
        }
        let wake = lease.map_or(deadline, |at| at.min(deadline));
        if tokio::time::timeout_at(wake, notified).await.is_err() && lease.is_some() {
            // A lease expired: the consumer may lease its record again,
            // though no view moved.
            let expired = View {
                consumer: view.consumer.wrapping_add(1),
                ..view
            };
            return Some(expired.reply());
        }
    }
}

/// A multiplexed wait's watch on one consumer's lineage (layout 6A package
/// 2): the same segments, views and lease deadlines a waiting pull watches,
/// held across the request's walks, plus whether the consumer is drained
/// there. Drained is read from the segments' queue state, so a group whose
/// consumer has nothing to deliver or lease needs no walk at all: no
/// configuration read and no Receive through the committer.
pub(crate) struct LineageWatch {
    consumer: String,
    watched: Vec<Watched>,
    /// Each watched segment's sealed end; `None` for a live one.
    ends: Vec<Option<u64>>,
    /// Each watched segment's id, parallel to `watched`.
    seg_ids: Vec<u32>,
    /// Whether another instance serves a segment of the lineage: what the
    /// consumer has there is not known here.
    foreign: bool,
    /// Archive pages on the descriptor when last observed.
    archive_pages: usize,
    registry: u64,
    epoch: [u8; 16],
    /// Consumer generation learned from an empty walk (`None` before the first).
    generation: Option<u64>,
}

/// The views a walk was taken against (`LineageWatch::seen`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Seen(Vec<View>);

impl LineageWatch {
    /// The segments of `desc`'s lineage this instance serves, and whether
    /// another instance serves some: those are waited on at their owners
    /// (`Waits::ready`). `None` when a segment's engine cannot be had here.
    pub(crate) async fn of(
        service: &Arc<ConsumerService>,
        desc: &crate::registry::StreamDesc,
        consumer: &str,
    ) -> Option<Self> {
        let lineage = super::consumer_segments(desc);
        let mut watch = Self {
            consumer: consumer.to_owned(),
            watched: Vec::with_capacity(lineage.len()),
            ends: Vec::with_capacity(lineage.len()),
            seg_ids: Vec::with_capacity(lineage.len()),
            foreign: false,
            archive_pages: desc.archive_pages().len(),
            registry: service.registry.instance(),
            epoch: desc.epoch(),
            generation: None,
        };
        for (seg_id, identity, route, end) in lineage {
            match service.engine_for(&route).await {
                Ok(engine) => {
                    let handle = engine.stream_handle(identity).await.ok()?;
                    let watched = Watched::of(engine, &handle, consumer);
                    watch.watched.push(watched);
                    watch.ends.push(end);
                    watch.seg_ids.push(seg_id);
                }
                Err(refused) if refused.owner.is_some() => watch.foreign = true,
                Err(_) => return None,
            }
        }
        Some(watch)
    }

    /// Whether archived lineage pages may still hold undrained records for
    /// the consumer.
    fn archive_open(&self) -> bool {
        if self.archive_pages == 0 {
            return false;
        }
        let Some(generation) = self.generation else {
            return true;
        };
        let who = super::frontier::Consumer {
            registry: self.registry,
            epoch: self.epoch,
            generation,
            name: self.consumer.as_str().into(),
        };
        super::frontier::memo().known(&who).1 < self.archive_pages
    }

    /// Record the generation and archive page count seen by an empty walk, and
    /// attach any locally owned waiting segment (such as an archived segment
    /// holding an in-flight lease) so commits, settles and lease expiries
    /// there wake the watch. Returns `Some(true)` if a new local segment was
    /// attached, `Some(false)` if unchanged, or `None` if a local segment's
    /// shard engine could not be opened.
    pub(crate) async fn retain_waiting(
        &mut self,
        service: &Arc<ConsumerService>,
        outcome: &super::PullOutcome,
    ) -> Option<bool> {
        self.generation = Some(outcome.generation);
        self.archive_pages = outcome.descriptor.archive_pages().len();
        let mut added = false;
        for waiting in outcome.waiting.iter().filter(|w| w.owner.is_none()) {
            if self.seg_ids.contains(&waiting.segment.seg_id) {
                continue;
            }
            let engine = service.engine_for(&waiting.segment.route).await.ok()?;
            let handle = engine.stream_handle(waiting.segment.identity).await.ok()?;
            let watched = Watched::of(engine, &handle, &self.consumer);
            self.watched.push(watched);
            self.ends.push(waiting.segment.sealed_end);
            self.seg_ids.push(waiting.segment.seg_id);
            added = true;
        }
        Some(added)
    }

    /// Whether the consumer has nothing left to lease on any segment: every
    /// segment's queue state is loaded and the consumer's cursor there has
    /// reached the segment's durable tail (or sealed end). A settle advances
    /// the cursor over every settled record at it (`settle`), so a cursor
    /// short of the tail names a record leased or still to lease. A
    /// consumer the loaded state does not hold has no rows there: cursor 0,
    /// as loading its rows would make it. A closed engine, a poisoned or
    /// unloaded state, or an evicted one a commit moved, is not drained: the
    /// walk decides.
    pub(crate) fn drained(&self) -> bool {
        let drained = |(w, end): (&Watched, &Option<u64>)| {
            !w.engine.is_closed()
                && w.look(&self.consumer).is_some_and(|look| {
                    look.loaded && look.cursor >= end.unwrap_or(look.view.durable)
                })
        };
        !self.foreign && !self.archive_open() && self.watched.iter().zip(&self.ends).all(drained)
    }

    /// What a walk of the consumer taken now may read: on each segment the
    /// records past its cursor at the segment's mean payload a record, with
    /// 64 B framing each and 4 KiB a walk, at most `whole`. A walk reads its
    /// coverage from the cursor, so these are the bytes it materializes; a
    /// segment that shows nothing (`Watched::look`) counts `whole`.
    pub(crate) fn coverage(&self, whole: u64) -> u64 {
        if self.foreign || self.archive_open() {
            return whole;
        }
        let estimate = self
            .watched
            .iter()
            .zip(&self.ends)
            .fold(4096u64, |sum, (w, end)| {
                let Some(look) = w.look(&self.consumer) else {
                    return whole;
                };
                let tail = end.unwrap_or(look.view.durable);
                let past = tail.saturating_sub(look.cursor);
                sum.saturating_add(past.saturating_mul(look.mean + 64))
            });
        estimate.min(whole)
    }

    /// The views a walk taken now is taken against, and the earliest
    /// deadline among the consumer's live leases; `None` when an engine
    /// closed or a segment shows nothing (walk again).
    pub(crate) fn seen(&self) -> Option<(Seen, Option<Instant>)> {
        observe(&self.watched, &self.consumer).map(|(views, lease)| (Seen(views), lease))
    }

    /// Every segment's commit notification, registered now.
    pub(crate) fn notified(&self) -> Vec<tokio::sync::futures::Notified<'_>> {
        self.watched
            .iter()
            .map(|w| w.waiter.durable.notified())
            .collect()
    }
}

/// Walk again after a pause (or at the deadline): the wait of a pull with
/// nothing to wait on.
async fn pause(deadline: Instant) -> bool {
    tokio::time::sleep_until((Instant::now() + UNWATCHED_PAUSE).min(deadline)).await;
    true
}

/// The segments of `waits` this instance serves, watched for the length of
/// a wait; `None` when one of them cannot be had here.
async fn watch_local(service: &Arc<ConsumerService>, waits: &Waits<'_>) -> Option<Vec<Watched>> {
    let mut watched = Vec::with_capacity(waits.segments.len());
    for waiting in waits.segments.iter().filter(|w| w.owner.is_none()) {
        let engine = service.engine_for(&waiting.segment.route).await.ok()?;
        let handle = engine.stream_handle(waiting.segment.identity).await.ok()?;
        watched.push(Watched::of(engine, &handle, waits.consumer));
    }
    Some(watched)
}

/// Each segment's view and the earliest future deadline among the
/// consumer's leases. `None` when an engine closed or a segment shows nothing
/// (`Watched::look`): the walk must run again to surface it.
fn observe(watched: &[Watched], consumer: &str) -> Option<(Vec<View>, Option<Instant>)> {
    let now_ms = crate::shard::now_ms();
    let mut views = Vec::with_capacity(watched.len());
    let mut next_lease: Option<i64> = None;
    for w in watched {
        if w.engine.is_closed() {
            return None;
        }
        let look = w.look(consumer)?;
        next_lease = next_lease.into_iter().chain(look.lease).min();
        views.push(look.view);
    }
    let lease = next_lease
        .map(|at| Instant::now() + Duration::from_millis(u64::try_from(at - now_ms).unwrap_or(0)));
    Some((views, lease))
}

/// A digest of the consumer's queue state in one segment, and the earliest
/// deadline among its leases still in flight at `now_ms`.
fn consumer_digest(cs: &crate::queue::ConsumerState, now_ms: i64) -> (u64, Option<i64>) {
    let mut digest = DefaultHasher::new();
    (cs.cgen, cs.cursor, cs.acked.len()).hash(&mut digest);
    let mut next = None;
    for (offset, lease) in &cs.leases {
        (offset, lease.deadline_ms, lease.lease_gen).hash(&mut digest);
        if lease.holds_key_at(now_ms) {
            next = next.into_iter().chain([lease.deadline_ms]).min();
        }
    }
    (digest.finish(), next)
}
