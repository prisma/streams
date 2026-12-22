//! Crash-resumable topology transitions. Registry intent, physical closes and
//! publication remain distinct durable phases, fenced to one incarnation.
use crate::registry::{Mutation, MutationResult, Registry, StreamDesc};
use crate::scaler3::{SEGMENT_MAP_REFRESHES, SEGMENT_MERGES, SEGMENT_SPLITS, Scaler};
use crate::shard::ShardEngine;
use std::sync::Arc;

/// The most segments an incarnation's map may come to hold (edge change
/// #144, the owner's call 2 of 2026-10-13). The map keeps every segment it
/// ever had, so it grows with each transition: a split seals its parent and
/// adds two children, a merge seals two parents and adds one. Merges are
/// never declined, and a map of `s` segments with `l` live ones can still
/// merge its live segments down to one, each merge adding a segment: it can
/// come to hold `s + l - 1`. A split, after which the map holds `s + 2`
/// with `l + 1` live, is declined when that would pass the budget, that is
/// when `s + l + 2` exceeds it. A split spends three of `s + l` and a merge
/// none, so an incarnation splits at most 63 times. The largest creatable
/// descriptor with this many segments, each at its longest JSON, stays
/// under the catalog's 128 KiB per-descriptor guard (pinned by
/// `shared_cell_capacity::the_largest_creatable_descriptor_with_a_full_segment_map_fits_the_catalog_guard`).
/// It counts the segments the map holds, never the ids it has allocated:
/// sealed segments that no live segment descends from directly leave the
/// map in archive pages (`archive_sealed_lineage`), which gives their room
/// back, so the budget bounds an incarnation's live width and no longer
/// its number of splits.
pub(crate) const SEGMENT_BUDGET: usize = 192;

/// Worst-case serialized JSON growth of publishing one split (+2 10-digit
/// segments, sealing the parent, and transient pending intent).
const SPLIT_SERIALIZED_MARGIN: usize = 1_050;

/// Worst-case serialized JSON growth of each subsequent involuntary merge down
/// to a single live segment (+1 10-digit child and sealing two parents).
const MERGE_SERIALIZED_MARGIN: usize = 460;

fn fits_catalog_guard(serialized: usize, live: usize) -> bool {
    let headroom =
        SPLIT_SERIALIZED_MARGIN.saturating_add(live.saturating_mul(MERGE_SERIALIZED_MARGIN));
    serialized.saturating_add(headroom) <= crate::registry::Registry::MAX_DESCRIPTOR_BYTES
}

fn split_fits_catalog_guard(
    d: &crate::registry::PersistedDescriptor,
    map: &crate::segmap::SegmentMap,
    live: usize,
) -> bool {
    let mut probe = d.clone();
    probe.segments = Some(map.clone());
    serde_json::to_vec(&probe).is_ok_and(|bytes| fits_catalog_guard(bytes.len(), live))
}

#[derive(Clone)]
pub(crate) struct TopologyService {
    pub(crate) registry: Arc<Registry>,
    pub(crate) shards: crate::shard_directory::ShardDirectory,
    pub(crate) peer: crate::peer::PeerClient,
    pub(crate) scaler: Arc<Scaler>,
    pub(crate) work: Arc<super::request_work::RequestWork>,
}

impl crate::application::read::TopologyResume for TopologyService {
    fn schedule(
        &self,
        descriptor: &StreamDesc,
    ) -> Result<super::request_work::Ticket, super::request_work::WorkError> {
        use super::request_work::{Action, Key, Kind};
        let key = Key {
            stream: descriptor.sref(),
            epoch: descriptor.stream_epoch.clone(),
            kind: Kind::Topology,
        };
        let action = Action::Topology {
            service: self.clone(),
            stream: key.stream.clone(),
            epoch: key.epoch.clone(),
        };
        // Overflow leaves persisted transition debt for a subsequent reader or scaler hint.
        self.work.submit(key, action)
    }
}

/// Seal one segment identity through its committer: an empty close
/// append. Idempotent — re-closing a closed identity returns the same
/// frozen next offset via AppendErr::Closed. The one seal a transition's
/// parents and a collection seal's live segments both go through.
pub(crate) async fn seal_segment_identity(
    state: &TopologyService,
    desc: &StreamDesc,
    seg_id: u32,
    seal_gen: Option<u64>,
) -> Option<u64> {
    let identity = desc.dynamic_segment_identity(seg_id);
    // The seal must reach the engine that OWNS this segment's appends —
    // hard-coding the parent route here sealed the wrong shard for any
    // child with a real route (review blocker 1).
    let route = desc.segment_route_by_id(seg_id)?;
    // Round-4 follow-up review, finding 3: the scaler resolution used
    // to be `.ok()`ed into None, so a wrong-owner response, an owner
    // convergence holdoff, an open failure and a capacity refusal were
    // indistinguishable in the logs — exactly when the segment lived
    // on ANOTHER instance. Resolve typed and name the category.
    // Round-4 follow-up review, finding 2: WRONG OWNER is not an
    // error — it is a routing fact. Relay the close to the segment's
    // owner over the fleet-internal channel instead of failing the
    // whole collection seal.
    match state
        .shards
        .resolve_routed(&route, crate::shard_directory::Adoption::Internal)
        .await
    {
        Ok(engine) => close_segment_on_engine(&engine, identity, &route, seg_id, seal_gen).await,
        Err(crate::shard_directory::ResolveError::NotOwner { owner, .. }) => {
            relay_segment_close(state, desc, seg_id, seal_gen, owner).await
        }
        Err(error) => {
            tracing::error!(
                seg_id,
                ?route,
                ?error,
                "seal segment engine resolution failed"
            );
            None
        }
    }
}

/// The ONE segment-close primitive: submit an empty close append for
/// this exact segment identity to the LOCAL committer. Idempotent per
/// identity (a re-close of a closed segment answers its frozen next
/// offset via AppendErr::Closed). Shared by collection sealing,
/// split/merge transitions, and the fleet-internal segment-close
/// receiver.
pub(crate) async fn close_segment_on_engine(
    engine: &std::sync::Arc<ShardEngine>,
    identity: [u8; 16],
    route: &[u8; 16],
    seg_id: u32,
    seal_gen: Option<u64>,
) -> Option<u64> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let req = crate::shard::CloseReq {
        hash: identity,
        generation: seal_gen,
        resp: tx,
    };
    if let Err(_req) = engine.try_close(req) {
        tracing::error!(
            seg_id,
            ?route,
            "seal close never enqueued (committer queue full or closed)"
        );
        return None;
    }
    match crate::topology::gate::parked::answered(rx, engine).await {
        Ok(Ok(ack)) => Some(ack.next_offset),
        Ok(Err(crate::shard::AppendErr::Closed { next_offset })) => Some(next_offset),
        Ok(Err(other)) => {
            tracing::error!(seg_id, "seal close refused: {other:?}");
            None
        }
        Err(_) => {
            tracing::error!(
                seg_id,
                "seal close's committer answer was dropped (responder gone)"
            );
            None
        }
    }
}

/// Relay one segment close to the segment's OWNER instance over the
/// fleet-internal channel. The peer re-derives every target fact from
/// ITS OWN descriptor before submitting (the coordinator's descriptor
/// may be stale), so this carries only the coordinates plus the bound
/// target headers. One ownership redirect is followed; a SECOND means
/// ownership moved mid-relay — fail retryable rather than chase.
async fn relay_segment_close(
    state: &TopologyService,
    desc: &StreamDesc,
    seg_id: u32,
    seal_gen: Option<u64>,
    owner: String,
) -> Option<u64> {
    let Some(base) = state.peer.url_for(&owner) else {
        tracing::error!(
            seg_id,
            stream = %desc.name,
            "segment owner answered a redirect but no peer URL is configured"
        );
        return None;
    };
    let target = crate::application::read_remote::InternalTarget::of(desc, seg_id)?;
    let gen_q = seal_gen.map(|g| g.to_string()).unwrap_or_default();
    let name = crate::peer::encode_stream_name_path(&desc.name);
    let mk = |bearer: Option<&str>| {
        let mut req = crate::peer::client()
            .post(format!(
                "{base}/v1/internal/segment-close/{name}?seg_id={seg_id}&seal_gen={gen_q}"
            ))
            .timeout(std::time::Duration::from_secs(40));
        for (k, v) in target.headers() {
            req = req.header(k, v);
        }
        if let Some(t) = bearer {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        req
    };
    match state.peer.send(mk).await {
        Ok(r) if r.status() == reqwest::StatusCode::OK => {
            #[derive(serde::Deserialize)]
            struct Ack {
                next_offset: u64,
            }
            match r.json::<Ack>().await {
                Ok(a) => Some(a.next_offset),
                Err(e) => {
                    tracing::error!(
                        seg_id,
                        owner = %owner,
                        "segment-close relay answer unparsable: {e}"
                    );
                    None
                }
            }
        }
        Ok(r) if r.status() == reqwest::StatusCode::CONFLICT => {
            tracing::error!(
                seg_id,
                owner = %owner,
                "segment-close relay was redirected again; ownership moved twice — \
                 refusing to chase (retry the seal)"
            );
            None
        }
        Ok(r) => {
            let status = r.status();
            let body = r.text().await.unwrap_or_default();
            tracing::error!(
                seg_id,
                owner = %owner,
                status = %status,
                "segment-close relay refused: {}",
                &body[..body.len().min(300)]
            );
            None
        }
        Err(e) => {
            tracing::error!(
                seg_id,
                owner = %owner,
                "segment-close relay to {base} failed: {e}"
            );
            None
        }
    }
}

/// Execute (or resume) one split end-to-end. Idempotent at every step.
/// Resolves the CURRENT incarnation and splits it — the entry point for
/// direct calls that just created or inspected the stream.
#[cfg(test)]
pub(crate) async fn execute_split(
    st: &TopologyService,
    sref: &crate::tenant::TenantStreamRef,
    seg_id: u32,
    split_at: u64,
) -> bool {
    let Ok(Some(d)) = st.registry.get(sref).await else {
        return false;
    };
    execute_split_fenced(st, sref, &d.stream_epoch, seg_id, split_at).await
}

/// Phase A: persist a pending split or merge intent under `expect_epoch`, then
/// resume the incarnation's pending transition (ours or a racing peer's).
async fn install_intent(
    st: &TopologyService,
    sref: &crate::tenant::TenantStreamRef,
    expect_epoch: &str,
    build: impl Fn(
        &crate::registry::PersistedDescriptor,
        &crate::segmap::SegmentMap,
    ) -> Option<crate::segmap::PendingTransition>,
) -> bool {
    let _installed =
        st.registry
            .mutate_incarnation(sref, expect_epoch, |current| {
                if current.deleted {
                    return Mutation::Decline(false);
                }
                let mut d = current.to_persisted();
                // A sealing or sealed collection has a fixed topology: no transition may publish a
                // new live child after a seal snapshots its live segments.
                if d.sealed || d.sealing.is_some() {
                    return Mutation::Decline(false);
                }
                let mut map = d.segments.take().unwrap_or_else(|| {
                    crate::segmap::SegmentMap::initial("", crate::shard::now_ms())
                });
                if map.pending.is_some() {
                    return Mutation::Decline(false);
                }
                let Some(mut pending) = build(&d, &map) else {
                    return Mutation::Decline(false);
                };
                d.seal_gen_counter += 1;
                pending.seal_gen = d.seal_gen_counter;
                map.pending = Some(pending);
                map.version += 1;
                d.segments = Some(map);
                Mutation::Write(d, true)
            })
            .await;
    resume_incarnation(st, sref, Some(expect_epoch)).await
}

/// The fenced form: the split decision was computed from ONE
/// incarnation's segment map, and a replacement created under the same
/// name can coincidentally satisfy every structural guard (a fresh
/// stream's segment 0 is live and spans the full range, so any split
/// point "fits"). The autonomous scaler always calls this with the
/// epoch of the descriptor its decision came from.
pub(crate) async fn execute_split_fenced(
    st: &TopologyService,
    sref: &crate::tenant::TenantStreamRef,
    expect_epoch: &str,
    seg_id: u32,
    split_at: u64,
) -> bool {
    if let Ok(Some(d)) = st.registry.get(sref).await
        && d.stream_epoch == expect_epoch
        && d.segments
            .as_ref()
            .is_some_and(|m| m.archive_batch().is_some())
    {
        archive_sealed_lineage(st, &d).await;
    }
    install_intent(st, sref, expect_epoch, |d, map| {
        // Fork chains stay single-segment (audit P0): stitched fork reads resolve each ancestor
        // through its ONE empty-key segment, so both a fork and a stream with forks stay pinned.
        if d.forked_from.is_some() || !d.fork_children.is_empty() {
            return None;
        }
        let (segments, live) = (map.segments.len(), map.live().count());
        if segments + live + 2 > SEGMENT_BUDGET || !split_fits_catalog_guard(d, map, live) {
            tracing::info!(
                project = sref.project_id().as_str(),
                stream = sref.name().as_str(),
                epoch = expect_epoch,
                seg_id,
                segments,
                live,
                "split declined: the segment map or descriptor size is at its budget"
            );
            return None;
        }
        let seg = map.get(seg_id)?;
        if !seg.is_live() || split_at <= seg.lo || split_at >= seg.hi {
            return None;
        }
        Some(crate::segmap::PendingTransition {
            kind: "split".into(),
            segs: vec![seg_id],
            split_at,
            started_ms: crate::shard::now_ms(),
            seal_gen: 0,
        })
    })
    .await
}

/// Execute (or resume) one MERGE of two adjacent live segments.
/// Same two-phase discipline as split: persist the intent, seal both
/// parents, publish the child. Idempotent at every step.
#[cfg(test)]
pub(crate) async fn execute_merge(
    st: &TopologyService,
    sref: &crate::tenant::TenantStreamRef,
    a_id: u32,
    b_id: u32,
) -> bool {
    let Ok(Some(d)) = st.registry.get(sref).await else {
        return false;
    };
    execute_merge_fenced(st, sref, &d.stream_epoch, a_id, b_id).await
}

/// See [`execute_split_fenced`] — the same incarnation fence, for the
/// same reason.
pub(crate) async fn execute_merge_fenced(
    st: &TopologyService,
    sref: &crate::tenant::TenantStreamRef,
    expect_epoch: &str,
    a_id: u32,
    b_id: u32,
) -> bool {
    install_intent(st, sref, expect_epoch, |_d, map| {
        let (a, b) = (map.get(a_id)?, map.get(b_id)?);
        let adjacent = a.hi == b.lo || b.hi == a.lo;
        if !a.is_live() || !b.is_live() || !adjacent {
            return None;
        }
        Some(crate::segmap::PendingTransition {
            kind: "merge".into(),
            segs: vec![a_id, b_id],
            split_at: 0,
            started_ms: crate::shard::now_ms(),
            seal_gen: 0,
        })
    })
    .await
}

/// Complete whatever transition the descriptor's `pending` records:
/// seal the parents (idempotent), then CAS the successor publication.
/// Safe to call from any instance at any time.
pub(crate) async fn resume(st: &TopologyService, sref: &crate::tenant::TenantStreamRef) -> bool {
    resume_incarnation(st, sref, None).await
}
/// Resume only the incarnation selected by an autonomous decision.
pub(crate) async fn resume_fenced(
    st: &TopologyService,
    sref: &crate::tenant::TenantStreamRef,
    epoch: &str,
) -> bool {
    resume_incarnation(st, sref, Some(epoch)).await
}

async fn resume_incarnation(
    st: &TopologyService,
    sref: &crate::tenant::TenantStreamRef,
    expected_epoch: Option<&str>,
) -> bool {
    st.registry.invalidate(sref);
    let Ok(Some(desc)) = st.registry.get(sref).await else {
        return false;
    };
    if expected_epoch.is_some_and(|epoch| desc.stream_epoch != epoch) {
        return false;
    }
    let Some(map) = &desc.segments else {
        return false;
    };
    let Some(p) = map.pending.clone() else {
        return false;
    };
    match (p.kind.as_str(), p.segs.len()) {
        ("split", 1) => {}
        ("merge", 2) => return resume_merge(st, &desc, p).await,
        _ => return false,
    }
    let seg_id = p.segs[0];
    let tg = (p.seal_gen > 0).then_some(p.seal_gen);
    let Some(frozen) = seal_segment_identity(st, &desc, seg_id, tg).await else {
        return false;
    };
    // Phase B: publish successors + clear the intent. The low child inherits
    // the parent's route; the high child gets a fresh deterministic route that
    // the ring spreads across shard prefixes and owners.
    let prefixes = st.shards.prefixes().to_vec();
    publish_transition(
        st,
        PublishMeta {
            desc: &desc,
            pending: &p,
            counter: &SEGMENT_SPLITS,
            retired: &[seg_id],
        },
        |current, map, stream, epoch| {
            let low_route = current.segment_route_by_id(seg_id)?;
            let Some(child_id) = map.next_seg_id.checked_add(1) else {
                tracing::error!(
                    seg_id,
                    stream = %desc.name,
                    "split stays pending: no segment id is left for its high child"
                );
                return None;
            };
            let mint = child_hash(stream, epoch);
            let high_route = high_child_route(stream, child_id, &prefixes, &low_route, &mint);
            let children = [(map.next_seg_id, low_route), (child_id, high_route)];
            if mints_sentinel(&children, &mint) {
                return None;
            }
            if let Err(error) = map.split(
                seg_id,
                p.split_at,
                frozen,
                low_route,
                high_route,
                crate::shard::now_ms(),
            ) {
                tracing::error!(
                    seg_id,
                    stream = %desc.name,
                    ?error,
                    "split stays pending: the segment map refused it"
                );
                return None;
            }
            Some(())
        },
    )
    .await
}

struct PublishMeta<'a> {
    desc: &'a StreamDesc,
    pending: &'a crate::segmap::PendingTransition,
    counter: &'a std::sync::atomic::AtomicU64,
    retired: &'a [u32],
}

/// Phase B publication shared by split and merge: incarnation-fenced CAS that
/// re-checks lifecycle (`deleted`, `sealed`/`sealing`) and exact pending match,
/// applies the transition, clears `pending`, and retires parent sketches on
/// publication.
async fn publish_transition(
    st: &TopologyService,
    meta: PublishMeta<'_>,
    apply: impl Fn(
        &StreamDesc,
        &mut crate::segmap::SegmentMap,
        &crate::tenant::TenantStreamRef,
        &str,
    ) -> Option<()>,
) -> bool {
    let PublishMeta {
        desc,
        pending: p,
        counter,
        retired,
    } = meta;
    #[cfg(test)]
    crate::failpoints::pause_scaler_before_publish(&desc.name).await;
    let published = st
        .registry
        .mutate_incarnation(&desc.sref(), &desc.stream_epoch, |current| {
            if current.deleted {
                return Mutation::Decline((false, false));
            }
            let mut d = current.to_persisted();
            if d.sealed || d.sealing.is_some() {
                return Mutation::Decline((false, false));
            }
            let stream = d.sref();
            let epoch = d.stream_epoch.clone();
            let Some(map) = d
                .segments
                .as_mut()
                .filter(|m| m.pending.as_ref() == Some(p))
            else {
                return Mutation::Decline((false, false));
            };
            if apply(current, map, &stream, &epoch).is_none() {
                return Mutation::Decline((false, false));
            }
            map.pending = None;
            // Whether the map this write publishes has an archive batch due
            // and whether more than one live segment remains for convergence.
            let archive_due = map.archive_batch().is_some();
            let still_split = map.live().count() > 1;
            Mutation::Write(d, (archive_due, still_split))
        })
        .await;
    let Ok(MutationResult::Applied((archive_due, still_split))) = published else {
        return false;
    };
    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    st.scaler
        .note_transition(&desc.sref(), &desc.stream_epoch, retired, still_split);
    st.registry.invalidate(&desc.sref());
    SEGMENT_MAP_REFRESHES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if archive_due {
        archive_sealed_lineage(st, desc).await;
    }
    true
}

/// Maximum archive pages drained in one pass after a transition or before a
/// split: clears a multi-batch backlog built up during an archive-store outage
/// without bounding latency by the full stream history.
const MAX_ARCHIVE_PASSES: usize = 4;

/// After a transition published a map with an archive batch due (or before a
/// split when due batches remain): move sealed segments out of the map into
/// archive pages (`registry::lineage_archive`), so the map holds the live
/// segments and their parents rather than every segment the incarnation ever
/// had. A transition that leaves no batch due reads and writes nothing more.
/// Best effort: a batch that does not land stays due, and the next transition
/// or split drains it.
async fn archive_sealed_lineage(st: &TopologyService, desc: &StreamDesc) {
    let sref = desc.sref();
    for _ in 0..MAX_ARCHIVE_PASSES {
        match st.registry.archive_lineage(&sref, &desc.stream_epoch).await {
            Ok(Some(page)) => {
                st.registry.invalidate(&sref);
                tracing::info!(
                    project = sref.project_id().as_str(),
                    stream = sref.name().as_str(),
                    epoch = desc.stream_epoch.as_str(),
                    page_id = page.page_id,
                    segments = page.record_count,
                    "sealed lineage archived"
                );
            }
            Ok(None) => break,
            Err(error) => {
                tracing::warn!(
                    project = sref.project_id().as_str(),
                    stream = sref.name().as_str(),
                    "lineage archive batch left for the next transition: {error}"
                );
                break;
            }
        }
    }
}

/// Merge completion: seal BOTH parents (idempotent), then publish the
/// merged child on the low parent's route. Crash-resumable from the
/// persisted pending intent; the seal-gap read semantics apply to both
/// parents automatically (pending.segs names them).
async fn resume_merge(
    st: &TopologyService,
    desc: &StreamDesc,
    p: crate::segmap::PendingTransition,
) -> bool {
    let (a_id, b_id) = (p.segs[0], p.segs[1]);
    let tg = (p.seal_gen > 0).then_some(p.seal_gen);
    let Some(fa) = seal_segment_identity(st, desc, a_id, tg).await else {
        return false;
    };
    let Some(fb) = seal_segment_identity(st, desc, b_id, tg).await else {
        return false;
    };
    publish_transition(
        st,
        PublishMeta {
            desc,
            pending: &p,
            counter: &SEGMENT_MERGES,
            retired: &[a_id, b_id],
        },
        |current, map, stream, epoch| {
            let child_route = current.segment_route_by_id(a_id)?;
            if mints_sentinel(&[(map.next_seg_id, child_route)], child_hash(stream, epoch)) {
                return None;
            }
            if let Err(error) = map.merge(a_id, b_id, fa, fb, child_route, crate::shard::now_ms()) {
                tracing::error!(
                    a_id,
                    b_id,
                    stream = %desc.name,
                    ?error,
                    "merge stays pending: the segment map refused it"
                );
                return None;
            }
            Some(())
        },
    )
    .await
}

/// Bit `d` (0-indexed from the MSB of byte 0) of a 16-byte route hash.
fn route_bit(route: &[u8; 16], d: usize) -> u8 {
    (route[d / 8] >> (7 - (d % 8))) & 1
}

/// The route of a split's high child `child_id`: the first salted candidate in `0..64` whose
/// entity hash (`mint`) is not the sentinel's (S3a-DESIGN §1, F12), that lands on a shard other
/// than `low_route`'s parent shard when `prefixes.len() >= 2` (preserving salted spread across all
/// shards), and whose bit `d = parent_prefix.len()` (`d < 24`) differs from `low_route`'s bit `d`
/// (including `d = 0` on a 1-shard cell) so the parent shard's next split cut separates the two
/// children. Deterministic, so every CAS retry draws the same.
fn high_child_route(
    stream: &crate::tenant::TenantStreamRef,
    child_id: u32,
    prefixes: &[String],
    low_route: &[u8; 16],
    mint: impl Fn(u32, [u8; 16]) -> crate::keyspace::EntityHash,
) -> [u8; 16] {
    let parent_prefix = crate::registry::shard_for_hash(prefixes, low_route);
    let cut = parent_prefix.len();
    let mut fallback = [0u8; 16];
    for salt in 0u32..64 {
        // Contract r1: route-child-v1 + project + name + child_segment_id + salt — the layout-4
        // domain-separated construction (was the "\0segroute\0" delimiter string).
        let high_route =
            crate::crypto::RouteHash::for_child(stream, child_id, &salt.to_be_bytes()).0;
        if mint(child_id, high_route).is_sentinel() {
            continue;
        }
        fallback = high_route;
        let leaves_parent = prefixes.len() < 2
            || crate::registry::shard_for_hash(prefixes, &high_route) != parent_prefix;
        let crosses_cut = cut >= crate::keyspace::ROUTE_PREFIX_BITS
            || route_bit(&high_route, cut) != route_bit(low_route, cut);
        if leaves_parent && crosses_cut {
            return high_route;
        }
    }
    fallback
}

/// Whether a segment the change would mint, `(seg_id, route)`, would have the sentinel's entity hash
/// as `mint` derives it (S3a-DESIGN §1.1): odds of 2^-104. The segment map then refuses the change,
/// which is declined and stays pending.
fn mints_sentinel(
    children: &[(u32, [u8; 16])],
    mint: impl Fn(u32, [u8; 16]) -> crate::keyspace::EntityHash,
) -> bool {
    children
        .iter()
        .any(|(seg_id, route)| mint(*seg_id, *route).is_sentinel())
}

/// The entity hash a segment of `stream`'s incarnation `epoch` gets from its id and route, as the
/// registry derives it.
fn child_hash<'a>(
    stream: &'a crate::tenant::TenantStreamRef,
    epoch: &'a str,
) -> impl Fn(u32, [u8; 16]) -> crate::keyspace::EntityHash + 'a {
    move |seg_id, route| {
        let identity = crate::crypto::SegmentHash::for_segment(stream, epoch, seg_id);
        crate::keyspace::entity_hash(&crate::crypto::RouteHash(route), &identity)
    }
}

#[cfg(test)]
mod sentinel_tests {
    /// A topology change whose new segment would have the sentinel's entity hash is declined.
    #[test]
    fn a_child_in_the_sentinel_space_declines_the_change() {
        let ff = crate::keyspace::entity_hash(
            &crate::crypto::RouteHash([0xFF; 16]),
            &crate::crypto::SegmentHash([0xFF; 16]),
        );
        let stream = crate::tenant::ProjectId::new("proj-test")
            .unwrap()
            .stream_ref("s");
        let real = super::child_hash(&stream, "00112233445566778899aabbccddeeff");
        let children = [(1, [0x11; 16]), (2, [0x22; 16])];
        assert!(!super::mints_sentinel(&children, &real));
        let second = |seg_id, route| if seg_id == 2 { ff } else { real(seg_id, route) };
        assert!(super::mints_sentinel(&children, second));
    }

    /// A split whose high child's salted route would mint the sentinel's entity hash takes the next
    /// qualifying salt (the third mint site, creation's re-draw, is `creation`'s
    /// `an_entity_hash_in_the_sentinel_space_is_refused`).
    #[test]
    fn a_split_takes_its_next_salt_past_the_sentinel() {
        let ff = crate::keyspace::entity_hash(
            &crate::crypto::RouteHash([0xFF; 16]),
            &crate::crypto::SegmentHash([0xFF; 16]),
        );
        let stream = crate::tenant::ProjectId::new("proj-test")
            .unwrap()
            .stream_ref("s");
        let salted =
            |salt: u32| crate::crypto::RouteHash::for_child(&stream, 2, &salt.to_be_bytes()).0;
        let real = super::child_hash(&stream, "00112233445566778899aabbccddeeff");
        let mut low = [0u8; 16];
        low[0] = !salted(0)[0];
        assert_eq!(
            super::high_child_route(&stream, 2, &[], &low, &real),
            salted(0)
        );
        let next = (1..64)
            .map(salted)
            .find(|r| super::route_bit(r, 0) != super::route_bit(&low, 0))
            .unwrap();
        let first_is_sentinel = |id, route| {
            if route == salted(0) {
                ff
            } else {
                real(id, route)
            }
        };
        let route = super::high_child_route(&stream, 2, &[], &low, first_is_sentinel);
        assert_eq!(route, next, "the next non-sentinel salt across bit 0");
    }

    /// On one shard a split's high child takes the first salt in `0..64` whose bit 0 differs from
    /// `low_route`'s bit 0; on two or more shards it takes the first salt that lands on another
    /// shard AND differs at bit `d = parent_prefix.len()` (`d < 24`).
    #[test]
    fn a_split_puts_its_high_child_on_another_shard() {
        let stream = crate::tenant::ProjectId::new("proj-test")
            .unwrap()
            .stream_ref("s");
        let salted =
            |salt: u32| crate::crypto::RouteHash::for_child(&stream, 2, &salt.to_be_bytes()).0;
        let real = super::child_hash(&stream, "00112233445566778899aabbccddeeff");
        let low = crate::crypto::RouteHash::for_stream(&stream).0;
        let one_prefixes = [String::new()];
        let want_one = (0..64)
            .map(salted)
            .find(|r| super::route_bit(r, 0) != super::route_bit(&low, 0))
            .unwrap();
        let one = super::high_child_route(&stream, 2, &one_prefixes, &low, &real);
        assert_eq!(one, want_one, "one shard: first salt separating bit 0");
        assert_ne!(super::route_bit(&one, 0), super::route_bit(&low, 0));

        let prefixes = ["0".to_string(), "1".to_string()];
        let shard = |route: &[u8; 16]| crate::registry::shard_for_hash(&prefixes, route);
        let parent = shard(&low);
        let want_two = (0..64)
            .map(salted)
            .find(|r| shard(r) != parent && super::route_bit(r, 1) != super::route_bit(&low, 1))
            .unwrap();
        let two = super::high_child_route(&stream, 2, &prefixes, &low, &real);
        assert_eq!(
            two, want_two,
            "two shards: off parent shard and separating bit 1"
        );
        // Pin bit extraction across byte boundaries (d = 9 -> byte 1, bit 6, mask 0x40).
        let mut set = [0u8; 16];
        set[1] = 0x40;
        let mut clear = [0xFFu8; 16];
        clear[1] = 0xBF;
        assert_eq!(
            (super::route_bit(&set, 9), super::route_bit(&clear, 9)),
            (1, 0)
        );
    }

    fn test_topology_svc(reg: std::sync::Arc<crate::registry::Registry>) -> super::TopologyService {
        let ownership = crate::ownership::OwnershipService::new("inst-a");
        let shards = crate::shard_directory::ShardDirectory::new(
            vec![String::new()],
            ownership,
            crate::shard_directory::OpenTiming {
                open_deadline: std::time::Duration::from_secs(60),
                open_wait: std::time::Duration::from_millis(50),
            },
            |_| Box::new(|_, _| Box::pin(async { anyhow::bail!("unused") })),
        );
        super::TopologyService {
            registry: reg,
            shards,
            peer: crate::peer::PeerClient::new(None, None),
            scaler: std::sync::Arc::new(crate::scaler3::Scaler::new(
                &crate::config::ScaleConfig::default(),
                &crate::config::AdmissionConfig::default(),
                std::sync::Arc::new(crate::runtime::ManualClock::at(0)),
            )),
            work: std::sync::Arc::new(crate::application::request_work::RequestWork::default()),
        }
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn archive_sealed_lineage_moves_due_batch_out_of_descriptor() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("cell-arch").unwrap();
        let reg = std::sync::Arc::new(crate::registry::Registry::new(store, &cell));
        let mut map = crate::segmap::SegmentMap::initial("", 1);
        let mut live = 0;
        for round in 0..22 {
            let (a, b) = map
                .split(
                    live,
                    crate::segmap::KEYSPACE_END / 2,
                    3,
                    [1; 16],
                    [2; 16],
                    round + 2,
                )
                .unwrap();
            live = map.merge(a, b, 5, 5, [1; 16], round + 2).unwrap();
        }
        let mut persisted = crate::sse::feed::tests::test_desc("arch-due").to_persisted();
        persisted.segments = Some(map);
        let sref = persisted.project_id.stream_ref(&persisted.name);
        reg.create(persisted).await.unwrap();
        let desc = reg.get(&sref).await.unwrap().unwrap();
        let svc = test_topology_svc(reg.clone());
        super::archive_sealed_lineage(&svc, &desc).await;
        let after = reg.get(&sref).await.unwrap().unwrap();
        let map_after = after.segments.as_ref().unwrap();
        assert_eq!(map_after.archive_pages.len(), 1);
        assert!(map_after.segments.len() < desc.segments.as_ref().unwrap().segments.len());
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn execute_split_fenced_archives_due_batch_only_when_epoch_matches() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("cell-arch-fence").unwrap();
        let reg = std::sync::Arc::new(crate::registry::Registry::new(store, &cell));
        let mut map = crate::segmap::SegmentMap::initial("", 1);
        let mut live = 0;
        for round in 0..22 {
            let (a, b) = map
                .split(
                    live,
                    crate::segmap::KEYSPACE_END / 2,
                    3,
                    [1; 16],
                    [2; 16],
                    round + 2,
                )
                .unwrap();
            live = map.merge(a, b, 5, 5, [1; 16], round + 2).unwrap();
        }
        let mut persisted = crate::sse::feed::tests::test_desc("arch-fence").to_persisted();
        persisted.segments = Some(map);
        let sref = persisted.project_id.stream_ref(&persisted.name);
        reg.create(persisted).await.unwrap();
        let desc = reg.get(&sref).await.unwrap().unwrap();
        let svc = test_topology_svc(reg.clone());
        let mid = crate::segmap::KEYSPACE_END / 2;
        assert!(
            !super::execute_split_fenced(&svc, &sref, "wrong-epoch", live, mid).await,
            "mismatched epoch must decline split"
        );
        let unchanged = reg.get(&sref).await.unwrap().unwrap();
        assert!(
            unchanged.archive_pages().is_empty(),
            "mismatched epoch must not archive lineage"
        );
        let _ = super::execute_split_fenced(&svc, &sref, &desc.stream_epoch, live, mid).await;
        let archived = reg.get(&sref).await.unwrap().unwrap();
        assert_eq!(
            archived.archive_pages().len(),
            1,
            "matching epoch must archive due lineage before installing split intent"
        );
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn execute_split_fenced_declines_when_descriptor_approaches_catalog_guard() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("cell-cat-guard").unwrap();
        let reg = std::sync::Arc::new(crate::registry::Registry::new(store, &cell));
        let mut map = crate::segmap::SegmentMap::initial("", 1);
        for page_id in 0..1_475u32 {
            let base = page_id * 64 + 1;
            map.archive_pages.push(crate::segmap::ArchivePageRef {
                page_id,
                lo_seg_id: base,
                hi_seg_id: base + 63,
                record_count: 64,
                max_sealed_ms: 1,
            });
        }
        map.next_seg_id = 1_475 * 64 + 2;
        let mut persisted = crate::sse::feed::tests::test_desc("cat-guard").to_persisted();
        persisted.segments = Some(map.clone());
        let serialized = serde_json::to_vec(&persisted).unwrap().len();
        assert!(
            serialized > 129_600 && serialized <= crate::registry::Registry::MAX_DESCRIPTOR_BYTES,
            "fixture near 128 KiB: {serialized}"
        );
        // Exact boundary check on fits_catalog_guard (== allowed, +1 declined).
        let max = crate::registry::Registry::MAX_DESCRIPTOR_BYTES;
        let need = super::SPLIT_SERIALIZED_MARGIN + 2 * super::MERGE_SERIALIZED_MARGIN;
        assert!(super::fits_catalog_guard(max - need, 2));
        assert!(!super::fits_catalog_guard(max - need + 1, 2));
        let mut pad = persisted.clone();
        pad.segments = None;
        let mut room = map.clone();
        room.archive_pages.truncate(1_400);
        assert!(super::split_fits_catalog_guard(&pad, &room, 1));

        let sref = persisted.project_id.stream_ref(&persisted.name);
        reg.create(persisted).await.unwrap();
        let desc = reg.get(&sref).await.unwrap().unwrap();
        let svc = test_topology_svc(reg.clone());
        let mid = crate::segmap::KEYSPACE_END / 2;
        let _ = super::execute_split_fenced(&svc, &sref, &desc.stream_epoch, 0, mid).await;
        let after = reg.get(&sref).await.unwrap().unwrap();
        assert!(
            after.segments.as_ref().unwrap().pending.is_none(),
            "split near 128 KiB catalog guard must be declined without installing pending intent"
        );
    }
}
