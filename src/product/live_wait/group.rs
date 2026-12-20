//! A group subscription of the multiplexed wait: a consumer pull on one
//! stream, leased by the same walk as `POST {collection}/consumers/{c}:pull`
//! (WIRE-MATRIX §2.15) with no wait of its own.
//!
//! A group whose consumer is drained on every lineage segment (its cursor at
//! the segment's tail, read from the segments' queue state) is not ready and
//! costs nothing: no configuration read and no Receive through the
//! committer. Any other group walks: once at once, then again only when a
//! segment's view moved since the walk that leased nothing, or one of the
//! consumer's leases expired, as a waiting pull walks (`pull_wait`). A walk
//! that leases is an answer; its leases start when the answer is built, and
//! a lost answer's leases expire after their visibility window, as a lost
//! pull answer's do.
use std::sync::Arc;

use serde_json::value::RawValue;
use tokio::time::Instant;

use super::super::consumer_failure_response;
use super::AppState;
use super::Refusal;
use super::wire::GroupSpec;
use crate::application::consumer::{
    ConsumerAccess, ConsumerService, LineageWatch, PULL_COVERAGE_BYTES, PullInput, PullOutcome,
    Seen, View, Waiting, Waits,
};
use crate::tenant::{Scope, TenantStreamRef};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

/// The segments another instance owns that the last walk that leased
/// nothing waits on (A2): each is waited on at its owner, which holds a
/// `segment-ready` request until the segment shows the consumer something
/// new, so a commit on another server wakes the group as a local one does.
struct Remote {
    service: Arc<ConsumerService>,
    desc: crate::registry::StreamDesc,
    generation: u64,
    waiting: Vec<Waiting>,
    /// What each segment last showed the consumer; `None` before it was
    /// asked.
    shown: Mutex<Vec<Option<View>>>,
    /// A segment showed something new since the walk.
    moved: AtomicBool,
}

impl Remote {
    /// The foreign segments of an empty walk's `outcome`, keeping what
    /// `earlier` knows each last showed.
    fn of(service: &Arc<ConsumerService>, outcome: PullOutcome, earlier: Option<&Remote>) -> Self {
        let waiting: Vec<Waiting> = outcome.waiting.into_iter().collect();
        let waiting: Vec<Waiting> = waiting.into_iter().filter(|w| w.owner.is_some()).collect();
        let known = |waiting: &Waiting| {
            let earlier = earlier?;
            let at = earlier
                .waiting
                .iter()
                .position(|w| w.segment == waiting.segment)?;
            earlier.shown.lock().ok()?.get(at).copied().flatten()
        };
        let shown = waiting.iter().map(known).collect();
        Remote {
            service: service.clone(),
            desc: outcome.descriptor,
            generation: outcome.generation,
            waiting,
            shown: Mutex::new(shown),
            moved: AtomicBool::new(false),
        }
    }

    /// Wait on segment `at` at its owner until it shows the consumer
    /// something other than what it last showed, or `deadline` passes.
    async fn wake(&self, consumer: &str, at: usize, deadline: Instant) {
        let Some(waiting) = self.waiting.get(at) else {
            return;
        };
        let seen = self
            .shown
            .lock()
            .ok()
            .and_then(|shown| shown.get(at).copied().flatten());
        let waits = Waits {
            desc: &self.desc,
            consumer,
            generation: self.generation,
            segments: &self.waiting,
        };
        let left = deadline.saturating_duration_since(Instant::now());
        let view = waits.ready(&self.service, waiting, seen, left).await;
        if view.is_none() {
            // The owner did not answer: walk again, after a pause.
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        if let Ok(mut shown) = self.shown.lock()
            && let Some(slot) = shown.get_mut(at)
        {
            *slot = view;
        }
        if view != seen || view.is_none() {
            self.moved.store(true, Ordering::Relaxed);
        }
    }
}

pub(super) struct Group {
    sref: TenantStreamRef,
    consumer: String,
    key: String,
    max: Option<usize>,
    visibility_ms: Option<u64>,
    lineage: LineageWatch,
    /// The views the last walk that leased nothing was taken against, and
    /// the earliest live lease deadline then; `None` before the first walk.
    walked: Option<(Seen, Option<Instant>)>,
    /// The foreign segments that walk waits on.
    remote: Option<Remote>,
}

/// A rendered group answer: the pull answer's fields, its messages served
/// as the pull serialises them.
pub(super) struct GroupAnswer {
    pub(super) backlog: u64,
    pub(super) messages: Box<RawValue>,
}

impl Group {
    /// Authorize the consumer's stream as a pull does (scope, project, name,
    /// key) and watch its lineage. `Err` is the per-subscription answer.
    pub(super) async fn prepare(
        state: &Arc<AppState>,
        access: &ConsumerAccess<'_>,
        sref: TenantStreamRef,
        spec: GroupSpec,
    ) -> Result<Self, Refusal> {
        let GroupSpec {
            key,
            group: consumer,
            max,
            visibility_ms,
        } = spec;
        let service = state.consumer_service();
        let context = service
            .authorize(&sref, consumer.clone(), &key, access, Scope::ConsumersPull)
            .await
            .map_err(refused)?;
        let Some(lineage) = LineageWatch::of(&service, context.descriptor()).await else {
            return Err(Box::new(super::not_owner()));
        };
        Ok(Self {
            sref,
            consumer,
            key,
            max,
            visibility_ms,
            lineage,
            walked: None,
            remote: None,
        })
    }

    /// Whether a walk may lease now.
    pub(super) fn ready(&self) -> bool {
        if self.lineage.drained(&self.consumer) {
            return false;
        }
        let Some((seen, lease)) = &self.walked else {
            return true;
        };
        if lease.is_some_and(|at| Instant::now() >= at) {
            return true;
        }
        let moved = |remote: &Remote| remote.moved.load(Ordering::Relaxed);
        if self.remote.as_ref().is_some_and(moved) {
            return true;
        }
        self.lineage
            .seen(&self.consumer)
            .is_none_or(|(now, _)| &now != seen)
    }

    /// The earliest live lease deadline the last empty walk saw.
    pub(super) fn lease_deadline(&self) -> Option<Instant> {
        self.walked.as_ref().and_then(|(_, lease)| *lease)
    }

    /// Every lineage segment's commit notification, registered now.
    pub(super) fn notified(&self) -> Vec<tokio::sync::futures::Notified<'_>> {
        self.lineage.notified()
    }

    /// One wait for each foreign segment the last empty walk waits on:
    /// each ends when its segment shows the consumer something new at its
    /// owner, or at `deadline`.
    pub(super) fn foreign_wakes(
        &self,
        deadline: Instant,
    ) -> Vec<std::pin::Pin<Box<dyn Future<Output = ()> + Send + '_>>> {
        let Some(remote) = &self.remote else {
            return Vec::new();
        };
        let wake = |at: usize| -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(remote.wake(&self.consumer, at, deadline))
        };
        (0..remote.waiting.len()).map(wake).collect()
    }

    /// What a walk now may read: the records past the consumer's cursor
    /// at their segments' mean payload, with framing, at most one whole
    /// coverage (`LineageWatch::coverage`).
    pub(super) fn coverage(&self) -> u64 {
        self.lineage
            .coverage(&self.consumer, PULL_COVERAGE_BYTES as u64)
    }

    /// One walk: `Ok(None)` when it leased nothing (the group re-arms on the
    /// views it was taken against), `Err` the per-subscription failure.
    pub(super) async fn walk(
        &mut self,
        state: &Arc<AppState>,
        access: &ConsumerAccess<'_>,
    ) -> Result<Option<GroupAnswer>, Refusal> {
        let seen = self.lineage.seen(&self.consumer);
        let service: Arc<ConsumerService> = state.consumer_service();
        let context = service
            .authorize(
                &self.sref,
                self.consumer.clone(),
                &self.key,
                access,
                Scope::ConsumersPull,
            )
            .await
            .map_err(refused)?;
        let context = service.active(context).await.map_err(refused)?;
        let input = PullInput {
            max: self.max,
            wait_ms: Some(0),
            visibility_ms: self.visibility_ms,
            park: Default::default(),
        };
        let out = crate::application::consumer::pull(context, input)
            .await
            .map_err(refused)?;
        if out.messages.is_empty() {
            let Some(added) = self.lineage.retain_waiting(&service, &out).await else {
                return Err(Box::new(super::not_owner()));
            };
            self.remote = Some(Remote::of(&service, out, self.remote.as_ref()));
            self.walked = if added { None } else { seen };
            if !added && self.walked.is_none() {
                // A closed engine or a poisoned state: nothing to watch.
                return Err(Box::new(super::not_owner()));
            }
            return Ok(None);
        }
        self.walked = None;
        self.remote = None;
        crate::billing::meter_pull(
            state,
            &out.descriptor,
            out.payload_bytes,
            out.messages.len() as u64,
        );
        let messages = serde_json::value::to_raw_value(&out.messages)
            .map_err(|e| Box::new(super::internal(&e.to_string())))?;
        Ok(Some(GroupAnswer {
            backlog: out.backlog,
            messages,
        }))
    }
}

/// A consumer failure as the subscription's refusal.
fn refused(failure: crate::application::consumer::ConsumerFailure) -> Refusal {
    Box::new(consumer_failure_response(failure))
}
