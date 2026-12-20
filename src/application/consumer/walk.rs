//! The home-coordinated consumer walk (A2). A consumer's record lives with
//! the stream's root route, so its owner, the home instance, is where
//! every pull and settle is authorized. A stream's segments may live on
//! other shards and other instances. The home walks the consumer's
//! frontier (`frontier`) and runs each segment's Receive or Settle where
//! the segment lives: on its own engine, or on the segment's owner over
//! the fleet-internal `segment-receive` and `segment-settle` routes
//! (`consumer_remote`). The owner does the coverage read, the durable
//! Receive, the dead-letter handoff and the message encoding, exactly as
//! the home does for a local segment (`delivery::receive_local`), so a
//! lease is granted by the committer that holds the records and the home
//! only chooses the order.
//!
//! A pull that leased nothing waits on the segments that could deliver
//! next (`pull_wait`): a local segment's commit notification, or a foreign
//! segment's `segment-ready` long-poll. Nothing polls.
use super::delivery::{
    Lease, Received, SegmentCall, SettleOps, SettledPart, receive_local, settle_local,
};
use super::frontier::{self, Consumer, Frontier, Segment};
use super::pull_wait::{Waiting, Waits};
use super::{
    AuthorizedConsumerContext, AuthorizedStreamContext, ConsumerFailure, ConsumerService,
    PullInput, PullOutcome,
};
use crate::application::consumer_remote as remote;
use crate::registry::StreamDesc;
use crate::registry::replaced::lineage_archive::LineageScope;
use crate::shard::ShardEngine;
use crate::shard_directory::{Adoption, ResolveError};
use std::sync::Arc;

/// Where a segment lives.
enum Place {
    Here(Arc<ShardEngine>),
    /// On the named instance.
    There(String),
}

async fn place(state: &ConsumerService, segment: &Segment) -> Result<Place, ConsumerFailure> {
    let resolved = state
        .shards
        .resolve_routed(&segment.route, Adoption::External);
    match resolved.await {
        Ok(engine) => Ok(Place::Here(engine)),
        Err(ResolveError::NotOwner { owner, .. }) => Ok(Place::There(owner)),
        Err(error) => Err(ConsumerFailure::ownership(error)),
    }
}

/// Every segment of `desc`'s incarnation, the ones its map archived
/// included: what a settle resolves a lease token's segment against.
pub(super) async fn whole_lineage(
    state: &ConsumerService,
    desc: &StreamDesc,
) -> Result<Vec<Segment>, ConsumerFailure> {
    if desc.archive_pages().is_empty() {
        return Ok(frontier::segments(desc));
    }
    let whole = state.registry.lineage_view(desc.clone(), LineageScope::ALL);
    let whole = whole
        .await
        .map_err(|error| remote::unavailable(&error.to_string()))?;
    Ok(frontier::segments(&whole))
}

/// The segments needed to settle `doc`: starts with resident segments only
/// (zero archive reads when every valid lease token names a resident segment)
/// and loads only the archive pages spanning any non-resident segment ids.
pub(super) async fn settle_lineage(
    state: &ConsumerService,
    desc: &StreamDesc,
    doc: &super::SettleInput,
    key: &crate::crypto::StreamKey,
    epoch_cgen: (&[u8; 16], u64),
) -> Result<Vec<Segment>, ConsumerFailure> {
    let resident = frontier::segments(desc);
    if desc.archive_pages().is_empty() {
        return Ok(resident);
    }
    let (epoch, cgen) = epoch_cgen;
    let tokens = doc
        .acks
        .iter()
        .map(|i| i.lease_token.as_str())
        .chain(doc.retries.iter().map(|i| i.lease_token.as_str()))
        .chain(doc.extends.iter().map(|i| i.lease_token.as_str()));
    let mut bounds: Option<(u32, u32)> = None;
    for raw in tokens {
        if let Ok(lt) =
            crate::product_cursor::LeaseToken::decode(raw, &desc.project_id, key, epoch)
            && lt.consumer_gen == cgen
            && !resident.iter().any(|s| s.seg_id == lt.msg.seg_id)
        {
            let sid = lt.msg.seg_id;
            bounds = Some(match bounds {
                None => (sid, sid),
                Some((lo, hi)) => (lo.min(sid), hi.max(sid)),
            });
        }
    }
    let Some((lo, hi)) = bounds else {
        return Ok(resident);
    };
    let view = state
        .registry
        .lineage_view(desc.clone(), LineageScope::range(lo, hi))
        .await
        .map_err(|error| remote::unavailable(&error.to_string()))?;
    Ok(frontier::segments(&view))
}

/// One settle of `call`'s consumer on `segment`, run where the segment
/// lives.
pub(super) async fn settle_segment(
    call: &SegmentCall<'_>,
    segment: &Segment,
    ops: SettleOps,
) -> Result<SettledPart, ConsumerFailure> {
    match place(call.state, segment).await? {
        Place::Here(engine) => settle_local(call, &engine, segment, ops).await,
        Place::There(owner) => remote::relay_settle(call, &owner, segment, ops).await,
    }
}

async fn receive(
    call: &SegmentCall<'_>,
    segment: &Segment,
    place: &Place,
    lease: Lease,
) -> Result<Received, ConsumerFailure> {
    let received = match place {
        Place::Here(engine) => receive_local(call, engine, segment, lease).await?,
        Place::There(owner) => remote::relay_receive(call, owner, segment, lease).await?,
    };
    crate::admission::park::note_coverage(received.coverage_bytes);
    Ok(received)
}

/// What one walk of the frontier came to.
enum Walked {
    Leased(Received),
    /// Poisoned leases were settled: keys they blocked may deliver now.
    Settled,
    /// Nothing to lease: the backlog the walk passed, and the segments
    /// that could deliver next.
    Idle {
        backlog: u64,
        waiting: Vec<Waiting>,
    },
}

/// The segments one walk considers, and which of them the map archived.
struct Lineage {
    segments: Vec<Segment>,
    /// Ids the descriptor's map holds; empty when the archive was not read.
    resident: Vec<u32>,
    pages: usize,
}

/// The consumer's lineage for one walk: the map's segments, and the
/// archive's while the memo does not know every archive page drained.
async fn lineage(call: &SegmentCall<'_>, archive_done: usize) -> Result<Lineage, ConsumerFailure> {
    let pages = call.desc.archive_pages().len();
    if pages <= archive_done {
        return Ok(Lineage {
            segments: frontier::segments(call.desc),
            resident: Vec::new(),
            pages,
        });
    }
    Ok(Lineage {
        segments: whole_lineage(call.state, call.desc).await?,
        resident: call.desc.segment_ids(),
        pages,
    })
}

/// One walk of the frontier, oldest segment first: the first segment that
/// leases answers the pull. A drained sealed segment is remembered and
/// passed; a segment that leased nothing with records still to deliver
/// holds back the later segments over its range, and only those.
async fn walk_once(call: &SegmentCall<'_>, lease: Lease) -> Result<Walked, ConsumerFailure> {
    let who = Consumer {
        registry: call.state.registry.instance(),
        epoch: call.epoch,
        generation: call.generation,
        name: call.consumer.into(),
    };
    let (known, archive_done) = frontier::memo().known(&who);
    let lineage = lineage(call, archive_done).await?;
    let mut frontier = Frontier::default();
    let mut drained = Vec::new();
    let (mut backlog, mut waiting) = (0u64, Vec::new());
    // Whether an archived segment is still to drain: the archive is read
    // again by the next walk.
    let mut archive_open = false;
    let archived = |segment: &Segment| !lineage.resident.contains(&segment.seg_id);
    let mut walked = None;
    for segment in &lineage.segments {
        if known.contains(&segment.seg_id) || segment.sealed_empty() {
            continue;
        }
        if !frontier.deliverable(segment) {
            frontier.hold(segment);
            archive_open |= archived(segment);
            continue;
        }
        let place = place(call.state, segment).await?;
        let received = receive(call, segment, &place, lease).await?;
        if received.drained {
            // Remembered only once the cursor that says so is durable.
            match received.drained_for_good {
                true => drained.push(segment.seg_id),
                false => archive_open |= archived(segment),
            }
            continue;
        }
        archive_open |= archived(segment);
        if !received.messages.is_empty() {
            walked = Some(Walked::Leased(received));
            break;
        }
        if received.settled_poison > 0 {
            walked = Some(Walked::Settled);
            break;
        }
        backlog += received.backlog;
        frontier.hold(segment);
        waiting.push(Waiting {
            segment: *segment,
            owner: match place {
                Place::Here(_) => None,
                Place::There(owner) => Some(owner),
            },
        });
    }
    // A walk that stopped early has not seen the later archived segments.
    let whole_walk = walked.is_none() && !archive_open;
    let archive_done = if whole_walk { lineage.pages } else { 0 };
    frontier::memo().remember(&who, &drained, archive_done);
    Ok(walked.unwrap_or(Walked::Idle { backlog, waiting }))
}

/// One pull: walk the frontier until a segment leases, waiting between
/// walks on the segments that could deliver next, until `waitMs` passes.
pub(crate) async fn pull(
    context: AuthorizedConsumerContext,
    doc: PullInput,
) -> Result<PullOutcome, ConsumerFailure> {
    let AuthorizedConsumerContext { stream, record } = context;
    let AuthorizedStreamContext {
        service: state,
        desc,
        key,
        epoch,
        consumer,
    } = stream;
    let config = record.config;
    let most = config.max_batch_records as usize;
    let lease = Lease {
        max: doc.max.unwrap_or(most).clamp(1, most),
        visibility_ms: crate::queue::visibility_window_ms(doc.visibility_ms, &config),
    };
    let wait = std::time::Duration::from_millis(doc.wait_ms.unwrap_or(0).min(25_000));
    let deadline = tokio::time::Instant::now() + wait;
    let outcome = |received: Received, waiting| PullOutcome {
        messages: received.messages,
        backlog: received.backlog,
        payload_bytes: received.payload_bytes,
        waiting,
        generation: record.generation,
        descriptor: desc.clone(),
    };
    let mut settled = 0..64usize;
    loop {
        let call = SegmentCall {
            state: &state,
            desc: &desc,
            key: &key,
            epoch,
            consumer: &consumer,
            generation: record.generation,
            config: &config,
        };
        let (backlog, waiting) = match walk_once(&call, lease).await? {
            Walked::Leased(received) => return Ok(outcome(received, Vec::new())),
            Walked::Settled => {
                if settled.next().is_none() {
                    return Ok(outcome(Received::default(), Vec::new()));
                }
                continue;
            }
            Walked::Idle { backlog, waiting } => (backlog, waiting),
        };
        if deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .is_zero()
        {
            crate::admission::park::pay_coverage();
            let empty = Received {
                backlog,
                ..Default::default()
            };
            return Ok(outcome(empty, waiting));
        }
        let waits = Waits {
            desc: &desc,
            consumer: &consumer,
            generation: record.generation,
            segments: &waiting,
        };
        if doc.park.wait(&state, &waits, deadline).await {
            continue;
        }
        let empty = Received {
            backlog,
            ..Default::default()
        };
        return Ok(outcome(empty, waiting));
    }
}

/// The owner's side of a relayed call: the engine of `segment` here, or
/// the ownership failure a relay answers with.
async fn engine_here(
    state: &ConsumerService,
    segment: &Segment,
) -> Result<Arc<ShardEngine>, ConsumerFailure> {
    state.engine_for(&segment.route).await
}

/// Segment `seg_id` of `desc`, or the refusal a relay naming a segment the
/// incarnation never had gets.
fn named(desc: &StreamDesc, seg_id: u32) -> Result<Segment, ConsumerFailure> {
    frontier::segment_by_id(desc, seg_id)
        .ok_or_else(|| remote::unavailable("the segment is not part of this incarnation"))
}

impl ConsumerService {
    /// The owner's side of `segment-receive`: one Receive on segment
    /// `seg_id` of `desc`, which this instance serves, for the consumer
    /// the home instance names.
    pub(crate) async fn receive_here(
        self: &Arc<Self>,
        desc: &StreamDesc,
        key: &crate::crypto::StreamKey,
        seg_id: u32,
        request: remote::ReceiveRequest,
    ) -> Result<Received, ConsumerFailure> {
        let segment = named(desc, seg_id)?;
        let engine = engine_here(self, &segment).await?;
        let call = request.who.call(self, desc, key);
        receive_local(&call, &engine, &segment, request.lease).await
    }

    /// The owner's side of `segment-settle`.
    pub(crate) async fn settle_here(
        self: &Arc<Self>,
        desc: &StreamDesc,
        key: &crate::crypto::StreamKey,
        seg_id: u32,
        request: remote::SettleRequest,
    ) -> Result<SettledPart, ConsumerFailure> {
        let segment = named(desc, seg_id)?;
        let engine = engine_here(self, &segment).await?;
        let call = request.who.call(self, desc, key);
        settle_local(&call, &engine, &segment, request.ops).await
    }

    /// The owner's side of `segment-ready`: wait until segment `seg_id`
    /// shows the consumer something other than what it saw, or the wait
    /// passes, and answer what it shows.
    pub(crate) async fn ready_here(
        self: &Arc<Self>,
        desc: &StreamDesc,
        seg_id: u32,
        request: remote::ReadyRequest,
    ) -> Result<remote::ReadyReply, ConsumerFailure> {
        let segment = named(desc, seg_id)?;
        let engine = engine_here(self, &segment).await?;
        let handle = engine.stream_handle(segment.identity).await;
        let handle = handle.map_err(|error| remote::unavailable(&error.to_string()))?;
        let shown = super::pull_wait::shown(&engine, &handle, &request).await;
        shown.ok_or_else(|| remote::unavailable("the segment's engine closed"))
    }
}
