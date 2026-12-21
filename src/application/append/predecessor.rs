//! An append's dedupe lanes across a split (ROUTING-V3 §3.6, A1).
//!
//! A lane (a routing key's producer row, or its Stream-Seq row) lives with
//! the segment that accepted its last request. A split child starts with
//! no rows, and its predecessors may be on other shards and other servers,
//! where the child's committer cannot read: it accepted a retry the parent
//! had already committed as new, and a sequence the parent had already
//! passed.
//!
//! So the lane is resolved here, before the request reaches the committer,
//! and seeded on the child's handle, which the committer reads before its
//! own store. The committer itself is unchanged.
//!
//! - The child's own row always wins: a lane the handle holds, or the
//!   child's store holds, is never seeded.
//! - Otherwise the key's chain is walked from the nearest predecessor
//!   back, each segment asked for its own row where it lives: this
//!   instance's engine, or its owner's `segment-lanes` route. The first
//!   row found is the lane's, so a nearer row on another server beats a
//!   more distant one here. The producer lane and the Stream-Seq lane are
//!   resolved independently: each stops at its own nearest row.
//! - A predecessor is sealed before its successor accepts an append, so
//!   its rows never change again: each answer, a row or its absence, is
//!   remembered in the lane cache and asked for once.
//! - A lane that cannot be resolved (an owner that does not answer) fails
//!   the append retryably. Proceeding would accept a duplicate.
//!
//! A duplicate decided from a predecessor's row committed in that
//! predecessor: [`Lanes::origin`] names the segment and offset the ack
//! must carry.
use std::sync::Arc;

use super::{AppendCode, AppendFailure, AppendService, FailureClass};
use crate::application::lineage::{KeyLineage, Span};
use crate::application::read_remote::InternalTarget;
use crate::registry::{SegRoute, StreamDesc};
use crate::shard::{AppendAck, AppendReq, ShardEngine, StreamHandle};
use crate::shard_directory::{Adoption, ResolveError};

type ProducerRow = (u64, u64, u64, [u8; 16]);

/// What an append's lane resolution leaves for its ack.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Lanes {
    /// The predecessor a seeded producer row was committed in, with the row.
    seeded_from: Option<(u32, ProducerRow)>,
}

impl Lanes {
    /// The segment an ack's offsets belong to and the ack to answer: a
    /// duplicate of exactly the request a predecessor committed is
    /// answered with that predecessor's segment and the offset it
    /// committed at, never clamped to the child's tail. Every other ack is
    /// the child's own.
    pub(super) fn origin(&self, seg_id: u32, ack: AppendAck) -> (u32, AppendAck) {
        match self.seeded_from {
            Some((origin, (epoch, seq, offset, _)))
                if ack.duplicate
                    && ack.producer == Some((epoch, seq))
                    && ack.last_offset == offset =>
            {
                let next_offset = offset.saturating_add(1);
                (origin, AppendAck { next_offset, ..ack })
            }
            _ => (seg_id, ack),
        }
    }

    /// The outcome `build` makes of an ack, over the segment and offsets
    /// the ack belongs to (`origin`).
    pub(super) fn outcome<T>(
        &self,
        seg_id: u32,
        ack: AppendAck,
        build: impl FnOnce(u32, AppendAck) -> T,
    ) -> T {
        let (seg_id, ack) = self.origin(seg_id, ack);
        build(seg_id, ack)
    }
}

pub(super) fn unresolved(why: impl std::fmt::Display) -> AppendFailure {
    AppendFailure::new(
        FailureClass::Unavailable,
        AppendCode::SegmentTransition,
        format!("the routing key's lanes before the split could not be read; retry: {why}"),
    )
    .retry(1)
}

/// The resolved local target for predecessor lane seeding.
pub(super) struct Target<'a> {
    pub desc: &'a StreamDesc,
    pub seg: &'a SegRoute,
    pub engine: &'a ShardEngine,
    pub handle: &'a Arc<StreamHandle>,
}

/// What one request still needs resolved.
struct Wanted<'a> {
    key_hash: [u8; 16],
    producer: Option<&'a str>,
    seq: bool,
}

impl Wanted<'_> {
    fn nothing(&self) -> bool {
        self.producer.is_none() && !self.seq
    }
}

/// Opaque request-scoped guard keeping seeded lanes and target handle alive
/// until `submit` finishes (or defused into durability pins on timeout).
pub(super) struct ActiveSeed {
    defuse: Box<dyn FnMut() + Send>,
}

impl ActiveSeed {
    pub(super) fn defuse_on_timeout(&mut self) {
        (self.defuse)();
    }
}

enum Attempt {
    Done(Lanes, ActiveSeed),
    StaleRev,
}

async fn seed_attempt(
    state: &AppendService,
    target: &Target<'_>,
    req: &AppendReq,
) -> Result<Attempt, AppendFailure> {
    let producer = req.producer.as_ref().map(|p| p.id.as_str());
    let seq_needed = req.seq.is_some();
    let key_hash = target.seg.key_hash.0;
    let mut guard = target.handle.begin_seed();
    let acq = guard
        .acquire(key_hash, producer, seq_needed)
        .map_err(unresolved)?;
    let mut lanes = Lanes {
        seeded_from: acq.origin,
    };
    let mut wanted = Wanted {
        key_hash,
        producer: producer.filter(|_| !acq.producer),
        seq: !acq.seq,
    };
    if wanted.nothing() {
        return Ok(done_seed(lanes, guard.into_defuse()));
    }
    let (own_row, own_seq) = target
        .engine
        .stored_lanes(&target.seg.identity, &key_hash, wanted.producer, wanted.seq)
        .await
        .map_err(unresolved)?;
    let own_prod = wanted.producer.zip(own_row).map(|(id, r)| (id, None, r));
    let own_has_seq = own_seq.is_some();
    let seeded = guard
        .install_pair(key_hash, own_prod, own_seq, acq.rev)
        .map_err(unresolved)?;
    if seeded.is_stale() {
        return Ok(Attempt::StaleRev);
    }
    if own_prod.is_some() {
        lanes.seeded_from = seeded.origin();
        wanted.producer = None;
    }
    if own_has_seq {
        wanted.seq = false;
    }
    if wanted.nothing() {
        return Ok(done_seed(lanes, guard.into_defuse()));
    }
    let mut lineage = KeyLineage::of(target.desc, &req.routing_key);
    let mut range = 0..lineage.spans().len();
    loop {
        let spans: Vec<Span> = lineage.spans()[range]
            .iter()
            .rev()
            .filter(|span| span.seg_id != target.seg.seg_id)
            .cloned()
            .collect();
        for span in &spans {
            if wanted.nothing() {
                break;
            }
            let (row, seq) = sealed_lanes(state, target.desc, target.handle, span, &wanted).await?;
            let prod = wanted
                .producer
                .zip(row)
                .map(|(id, r)| (id, Some(span.seg_id), r));
            let has_seq = seq.is_some();
            let seeded = guard
                .install_pair(key_hash, prod, seq, acq.rev)
                .map_err(unresolved)?;
            if seeded.is_stale() {
                return Ok(Attempt::StaleRev);
            }
            if prod.is_some() {
                lanes.seeded_from = seeded.origin();
                wanted.producer = None;
            }
            if has_seq {
                wanted.seq = false;
            }
        }
        if wanted.nothing() {
            break;
        }
        let before = lineage.spans().len();
        if !lineage
            .load_older(&state.registry, target.desc)
            .await
            .map_err(unresolved)?
        {
            break;
        }
        range = 0..lineage.spans().len().saturating_sub(before);
    }
    Ok(done_seed(lanes, guard.into_defuse()))
}

fn done_seed(lanes: Lanes, defuse: Box<dyn FnMut() + Send>) -> Attempt {
    Attempt::Done(lanes, ActiveSeed { defuse })
}

fn needs_seed(desc: &StreamDesc, producer: Option<&str>, seq: Option<&str>) -> bool {
    desc.segments.is_some() && (producer.is_some() || seq.is_some())
}

/// Resolve and seed the lanes of an append on the exact resolved engine and
/// handle that `submit` will enqueue to, returning an `ActiveSeed` that keeps
/// the seeded rows and handle resident until submission completes.
pub(super) async fn seed_on_handle(
    state: &AppendService,
    target: &Target<'_>,
    req: &AppendReq,
) -> Result<(Lanes, Option<ActiveSeed>), AppendFailure> {
    let prod = req.producer.as_ref().map(|p| p.id.as_str());
    if !needs_seed(target.desc, prod, req.seq.as_deref()) {
        return Ok((Lanes::default(), None));
    }
    for _ in 0..4 {
        match seed_attempt(state, target, req).await? {
            Attempt::Done(lanes, guard) => return Ok((lanes, Some(guard))),
            Attempt::StaleRev => {}
        }
    }
    Err(unresolved("concurrent lane updates on target handle"))
}

/// Sealed predecessor `span`'s own rows for the lanes still `wanted`, from
/// the lane cache or from wherever the segment lives.
async fn sealed_lanes(
    state: &AppendService,
    desc: &StreamDesc,
    handle: &crate::shard::StreamHandle,
    span: &Span,
    wanted: &Wanted<'_>,
) -> Result<(Option<ProducerRow>, Option<String>), AppendFailure> {
    let key_hash = wanted.key_hash;
    let known = handle.known_sealed_lanes(span.identity, key_hash, wanted.producer, wanted.seq);
    let ask_producer = wanted.producer.filter(|_| known.producer.is_unknown());
    let ask_seq = wanted.seq && known.seq.is_unknown();
    let mut answer = (known.producer.row(), known.seq.row());
    if ask_producer.is_none() && !ask_seq {
        return Ok(answer);
    }
    let resolved = state.shards.resolve_routed(&span.route, Adoption::Internal);
    let (row, seq) = match resolved.await {
        Ok(engine) => local_lanes(&engine, span, key_hash, ask_producer, ask_seq).await?,
        Err(ResolveError::NotOwner { owner, .. }) => {
            let ask = Ask {
                span,
                key_hash,
                producer: ask_producer,
                seq: ask_seq,
            };
            remote_lanes(state, desc, &owner, &ask).await?
        }
        Err(error) => return Err(unresolved(format!("{error:?}"))),
    };
    let remembered = ask_producer.map(|id| (id, row));
    handle.remember_sealed_lanes(span.identity, key_hash, remembered, ask_seq.then_some(&seq));
    if ask_producer.is_some() {
        answer.0 = row;
    }
    if ask_seq {
        answer.1 = seq;
    }
    Ok(answer)
}

async fn local_lanes(
    engine: &ShardEngine,
    span: &Span,
    key_hash: [u8; 16],
    producer: Option<&str>,
    seq: bool,
) -> Result<(Option<ProducerRow>, Option<String>), AppendFailure> {
    let stored = engine.stored_lanes(&span.identity, &key_hash, producer, seq);
    stored.await.map_err(unresolved)
}

/// One sealed segment's lanes as a peer is asked for them.
struct Ask<'a> {
    span: &'a Span,
    key_hash: [u8; 16],
    producer: Option<&'a str>,
    seq: bool,
}

/// The `segment-lanes` answer: a segment's own rows.
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
pub(crate) struct WireLanes {
    /// `[epoch, seq, offset]` and the request hash, hex.
    pub producer: Option<(u64, u64, u64, String)>,
    pub seq: Option<String>,
}

impl WireLanes {
    pub(crate) fn of(producer: Option<ProducerRow>, seq: Option<String>) -> Self {
        let producer = producer
            .map(|(epoch, seq, offset, hash)| (epoch, seq, offset, crate::crypto::hex(&hash)));
        Self { producer, seq }
    }

    fn rows(self) -> Result<(Option<ProducerRow>, Option<String>), AppendFailure> {
        let producer = match self.producer {
            Some((epoch, seq, offset, hash)) => {
                let hash =
                    crate::crypto::unhex(&hash).and_then(|raw| <[u8; 16]>::try_from(raw).ok());
                let hash = hash.ok_or_else(|| unresolved("malformed producer row"))?;
                Some((epoch, seq, offset, hash))
            }
            None => None,
        };
        Ok((producer, self.seq))
    }
}

fn can_follow_redirect(hop: usize, owner: &str, next: &str, known_peer: bool) -> bool {
    hop == 0 && next != owner && known_peer
}

/// Ask `owner` for the rows of the sealed segment `ask` names, following at
/// most one ownership redirect to a peer the trusted table lists.
async fn remote_lanes(
    state: &AppendService,
    desc: &StreamDesc,
    owner: &str,
    ask: &Ask<'_>,
) -> Result<(Option<ProducerRow>, Option<String>), AppendFailure> {
    let peer = &state.lifecycle.topology.peer;
    let target = InternalTarget {
        project_id: desc.project_id.clone(),
        stream_epoch: desc.epoch(),
        seg_id: ask.span.seg_id,
        identity: ask.span.identity,
    };
    let mut query = vec![("key", crate::crypto::hex(&ask.key_hash))];
    if let Some(id) = ask.producer {
        query.push(("producer", id.to_string()));
    }
    if ask.seq {
        query.push(("seq", "1".to_string()));
    }
    let name = crate::peer::encode_stream_name_path(&desc.name);
    let mut owner = owner.to_string();
    for hop in 0..2 {
        let base = peer.url_for(&owner);
        let base = base.ok_or_else(|| unresolved(format!("no peer URL for {owner}")))?;
        let sent = peer.send(|bearer| {
            let url = format!("{base}/v1/internal/segment-lanes/{name}");
            let mut request = crate::peer::client().get(url).query(&query);
            request = request.timeout(std::time::Duration::from_secs(5));
            for (header, value) in target.headers() {
                request = request.header(header, value);
            }
            match bearer {
                Some(token) => request.bearer_auth(token),
                None => request,
            }
        });
        let response = sent.await.map_err(unresolved)?;
        let status = response.status().as_u16();
        let moved = response.headers().get("streams-replay-to");
        let moved = moved.and_then(|v| v.to_str().ok()).map(str::to_owned);
        if let (409, Some(next)) = (status, moved) {
            if can_follow_redirect(hop, &owner, &next, peer.has_peer(&next)) {
                owner = next;
                continue;
            }
            return Err(unresolved(format!(
                "segment {} moved twice",
                ask.span.seg_id
            )));
        }
        if status != 200 {
            return Err(unresolved(format!("{owner} answered {status}")));
        }
        let lanes: WireLanes = response.json().await.map_err(unresolved)?;
        return lanes.rows();
    }
    Err(unresolved("two ownership redirects"))
}

#[cfg(test)]
mod tests {
    use super::{Lanes, Wanted, can_follow_redirect};
    use crate::shard::AppendAck;

    fn ack(duplicate: bool, producer: Option<(u64, u64)>, last_offset: u64) -> AppendAck {
        AppendAck {
            next_offset: last_offset + 1,
            last_offset,
            duplicate,
            closed: false,
            producer,
        }
    }

    #[test]
    fn lanes_origin_remaps_only_matching_seeded_duplicate() {
        let lanes = Lanes {
            seeded_from: Some((0, (1, 5, 42, [0; 16]))),
        };
        let (seg, out) = lanes.origin(2, ack(true, Some((1, 5)), 42));
        assert_eq!(
            (seg, out.duplicate, out.producer, out.last_offset),
            (0, true, Some((1, 5)), 42)
        );
        assert_eq!(
            lanes.origin(2, ack(false, Some((1, 5)), 42)).0,
            2,
            "fresh commit belongs to child"
        );
        assert_eq!(
            lanes.origin(2, ack(true, Some((1, 6)), 42)).0,
            2,
            "different seq belongs to child"
        );
        assert_eq!(
            lanes.origin(2, ack(true, Some((1, 5)), 99)).0,
            2,
            "different offset belongs to child"
        );
    }

    #[test]
    fn wanted_and_redirect_helpers_cover_every_guard() {
        let none = Wanted {
            key_hash: [0; 16],
            producer: None,
            seq: false,
        };
        assert!(none.nothing());
        assert!(
            !Wanted {
                producer: Some("p"),
                ..none
            }
            .nothing()
        );
        assert!(!Wanted { seq: true, ..none }.nothing());
        assert!(can_follow_redirect(0, "a", "b", true));
        assert!(!can_follow_redirect(1, "a", "b", true));
        assert!(!can_follow_redirect(0, "a", "a", true));
        assert!(!can_follow_redirect(0, "a", "b", false));
    }

    #[test]
    fn active_seed_defuse_and_needs_seed_guards() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        let called = Arc::new(AtomicBool::new(false));
        let flag = called.clone();
        let mut seed = super::ActiveSeed {
            defuse: Box::new(move || flag.store(true, Ordering::SeqCst)),
        };
        seed.defuse_on_timeout();
        assert!(called.load(Ordering::SeqCst), "defuse callback must run");

        let single = crate::sse::feed::tests::test_desc("single");
        assert!(!super::needs_seed(&single, None, None));
        assert!(!super::needs_seed(&single, Some("p"), None));
        assert!(!super::needs_seed(&single, None, Some("s")));

        let mut persisted = single.to_persisted();
        persisted.segments = Some(crate::segmap::SegmentMap::initial("", 1));
        let mapped = crate::registry::StreamDesc::try_from(persisted).unwrap();
        assert!(!super::needs_seed(&mapped, None, None));
        assert!(super::needs_seed(&mapped, Some("p"), None));
        assert!(super::needs_seed(&mapped, None, Some("s")));
    }
}
