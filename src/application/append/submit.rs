use super::predecessor::{self, ActiveSeed, Lanes};
use super::{APPEND_TIMEOUT, AppendCode, AppendFailure, AppendService, FailureClass, fail};
use crate::registry::{SegRoute, StreamDesc};
use crate::shard::{AppendAck, AppendErr, AppendReq, EnqueueError, ShardEngine};
use tokio::sync::oneshot;

async fn seed_for_submit(
    state: &AppendService,
    desc: &StreamDesc,
    seg: &SegRoute,
    engine: &ShardEngine,
    req: &AppendReq,
) -> Result<(Lanes, Option<ActiveSeed>), AppendFailure> {
    if desc.segments.is_none() || (req.producer.is_none() && req.seq.is_none()) {
        return Ok((Lanes::default(), None));
    }
    let handle = engine
        .stream_handle(seg.identity)
        .await
        .map_err(predecessor::unresolved)?;
    let target = predecessor::Target {
        desc,
        seg,
        engine,
        handle: &handle,
    };
    predecessor::seed_on_handle(state, &target, req).await
}

/// Re-verify a cached descriptor after a lazy shard open or cache invalidation
/// so an append never writes into a deleted, recreated, sealed, or split
/// incarnation (edge change #331).
async fn verify_post_open_target(
    registry: &crate::registry::Registry,
    desc: &StreamDesc,
    is_close: bool,
) -> Result<(), AppendFailure> {
    let fresh = registry
        .get_revalidated_all(&desc.sref())
        .await
        .map_err(|e| {
            AppendFailure::new(
                FailureClass::Unavailable,
                AppendCode::ShardOpen,
                e.to_string(),
            )
            .retry(1)
        })?
        .ok_or_else(|| {
            AppendFailure::new(
                FailureClass::Missing,
                AppendCode::NotFound,
                "stream not found",
            )
        })?;
    if !crate::application::creation::desc_alive(&fresh) {
        return if fresh.soft_deleted {
            fail(FailureClass::Gone, AppendCode::Gone, "stream is expired")
        } else {
            fail(
                FailureClass::Missing,
                AppendCode::NotFound,
                "stream not found",
            )
        };
    }
    if fresh.epoch() != desc.epoch() {
        return fail(
            FailureClass::Conflict,
            AppendCode::TargetIncarnationChanged,
            "stream incarnation changed",
        );
    }
    if !is_close && fresh.sealed {
        return fail(
            FailureClass::Conflict,
            AppendCode::Sealed,
            "collection is sealed",
        );
    }
    if fresh.segments != desc.segments {
        return fail(
            FailureClass::Unavailable,
            AppendCode::SegmentTransition,
            "stream segment map changed; retry",
        )
        .map_err(|e| e.retry(1));
    }
    Ok(())
}

pub(super) async fn submit(
    state: &AppendService,
    desc: &StreamDesc,
    seg: &SegRoute,
    req: AppendReq,
    rx: oneshot::Receiver<Result<AppendAck, AppendErr>>,
) -> Result<(Result<AppendAck, AppendErr>, Lanes), AppendFailure> {
    let hash = seg.identity;
    let sref = desc.sref();
    let name = sref.name().as_str();
    let has_entries = !req.entries.is_empty();
    let close_only = matches!(req.finish, crate::shard::AppendFinish::Close) && !has_entries;
    let engine = match state
        .shards
        .resolve_routed(&seg.shard_route, crate::shard_directory::Adoption::External)
        .await
    {
        Ok(e) => e,
        Err(e) => return Err(AppendFailure::from_resolve(e)),
    };
    if !state.registry.is_fresh_match(desc) {
        verify_post_open_target(
            &state.registry,
            desc,
            matches!(req.finish, crate::shard::AppendFinish::Close),
        )
        .await?;
    }
    #[cfg(test)]
    crate::failpoints::pause_append_after_resolve(name).await;
    // Round-13: bind this SEGMENT's durable-write pressure attribution
    // to the project's admission entry (once per resident handle
    // incarnation; seeded from the applied tail's exact
    // unabsorbed_bytes — never from zero when durable debt exists).
    if let Some(adm) = state.quotas.pressure_handle(sref.project_id())
        && let Ok(h) = engine.stream_handle(hash).await
    {
        h.bind_pressure(adm);
    }
    // R25-C: THE maintenance admission point — one, in the shared append
    // core, after `engine_for` resolved ownership. A non-owner already
    // received its Streams-Replay-To above and never reaches this, so a
    // stale local latch cannot answer for someone else's backlog. Both
    // public append surfaces converge here (raw /v1/stream/{*name}
    // including hierarchical names, product append and appendMany, every
    // routing key, split children on their own shard routes), so there
    // is no second copy of the route grammar to drift.
    //
    // Skips: close-only operations carry no entries and must stay
    // admitted (an operator closing a stream is REDUCING future work),
    // and reserved system streams stay admitted because overload
    // recovery must not deadlock on its own system-of-record writes.
    if !close_only && has_entries && !crate::billing::is_reserved_stream(name) {
        let limits = state.maintenance_limits();
        if let Some(cause) = state.admission.admit_maintenance(&engine, &limits) {
            state.admission.note_maintenance_shed();
            return fail(
                FailureClass::Unavailable,
                AppendCode::MaintenanceBackpressure,
                &format!("{}; retry after maintenance catches up", cause.as_str()),
            )
            .map_err(|e| e.retry(5));
        }
        // The L0 watermark (`shard::layout::l0_watermark`): a shard whose
        // log nears SlateDB's L0 stall takes no new records until
        // compaction drains it, so its settles and control plane never
        // meet the stall.
        if let Some(retry) = engine.shed_l0_write() {
            return fail(
                FailureClass::Unavailable,
                AppendCode::ShardL0Backpressure,
                "the shard's log is at its L0 watermark; retry after compaction drains it",
            )
            .map_err(|e| e.retry(retry));
        }
    }
    // Wedge shed: if the shard's durability pipeline is stalled — either
    // the commit db.write is blocked (unflushed-full) or committed groups
    // have waited on the durable watermark beyond the threshold (WAL flush
    // stalled behind L0-full) — reject with a retryable 429 instead of
    // queueing. Without this, appends hang until the platform front door
    // kills them at ~30 s (8-minute wedge, 2026-07-21; detector missed the
    // stale-durability mode on 2026-07-22 when it watched db.write only).
    // 5 s: healthy durable waits under load peak ~1.5 s; a real wedge
    // climbs to 30 s+, so 5 s discriminates cleanly without false sheds.
    let blocked = engine.wedge_ms();
    if blocked > 5_000 {
        state.admission.note_wedge_shed();
        return fail(
            FailureClass::Capacity,
            AppendCode::EngineBackpressure,
            "commit pipeline blocked (compaction lag); retry",
        )
        .map_err(|e| e.retry(2));
    }
    let (lanes, mut seed_guard) = seed_for_submit(state, desc, seg, &engine, &req).await?;
    if let Err(error) = engine.try_enqueue(req) {
        // Closed by a planned move after this request resolved it (F6): nothing was written, and
        // the move's hold decides where it goes.
        if matches!(error, EnqueueError::Closed) && engine.gc_state().gate.handed_off() {
            return held_by_a_split(state, seg, &engine)
                .await
                .map(|o| (o, lanes));
        }
        return Err(enqueue_refused(&error));
    }
    let answered = crate::topology::gate::parked::answered(rx, &engine);
    match tokio::time::timeout(APPEND_TIMEOUT, answered).await {
        Ok(Ok(Err(AppendErr::Splitting))) => held_by_a_split(state, seg, &engine)
            .await
            .map(|o| (o, lanes)),
        Ok(Ok(o)) => Ok((o, lanes)),
        _ => {
            if let Some(guard) = seed_guard.as_mut() {
                guard.defuse_on_timeout();
            }
            fail(
                FailureClass::Timeout,
                AppendCode::AppendTimeout,
                "append timed out; outcome unknown",
            )
        }
    }
}

/// An append a split or a planned move held, never written. Once the split published, or the
/// move's hold ended, its route resolves again: where another instance owns the shard, the answer
/// is that owner's `409` (with the topology version, which the forward takes one hop); otherwise
/// it stays the hold's `503 shard_splitting`, or, for a move that `held` released, the move's
/// `503 shard_moving` (F6 D9): not written, retried after a second.
async fn held_by_a_split(
    state: &AppendService,
    seg: &SegRoute,
    held: &crate::shard::ShardEngine,
) -> Result<Result<AppendAck, AppendErr>, AppendFailure> {
    let resolved = state
        .shards
        .resolve_routed(&seg.shard_route, crate::shard_directory::Adoption::External)
        .await;
    match resolved {
        Ok(_) if held.gc_state().gate.handed_off() => fail(
            FailureClass::Unavailable,
            AppendCode::ShardMoving,
            "shard moving; nothing was written; retry",
        )
        .map_err(|e| e.retry(1)),
        Ok(_) => Ok(Err(AppendErr::Splitting)),
        Err(e) => Err(AppendFailure::from_resolve(e)),
    }
}

/// The answer to an enqueue the engine refused. A full queue is the bounded
/// ingest queue's 429 (SPEC 3.4). A closed engine was closed after this
/// request resolved it, retired (a sweep eviction, an ownership move, a
/// fleet eviction, a shutdown) or closed by its own storage (a fence, a
/// failed write, a failed worker): the request reached no committer, so
/// nothing was written, and it is answered as the moved shard it met, as a
/// group that engine stranded (`AppendErr::Moved`) and a request meeting
/// the holdoff after a retirement are.
fn enqueue_refused(error: &EnqueueError) -> AppendFailure {
    match error {
        EnqueueError::Full => AppendFailure::new(
            FailureClass::Capacity,
            AppendCode::Overloaded,
            "append queue full",
        ),
        EnqueueError::Closed => AppendFailure::new(
            FailureClass::Unavailable,
            AppendCode::ShardMoving,
            "shard closed under the request; nothing was written; retry",
        )
        .retry(1),
    }
}

#[cfg(test)]
mod tests {
    use super::{AppendCode, EnqueueError, FailureClass, enqueue_refused};

    /// W3: an engine retired between the request's resolve and its enqueue
    /// is the moved shard its neighbours answer (the committer-stranded
    /// `AppendErr::Moved`, the holdoff after the retirement): unavailable,
    /// `shard_moving`, one second to retry. Only a full queue is the
    /// bounded-ingest 429 (SPEC 3.4), and it keeps its answer.
    #[test]
    fn a_closed_engine_is_a_moved_shard_and_a_full_queue_stays_overloaded() {
        let closed = enqueue_refused(&EnqueueError::Closed);
        assert_eq!(
            (
                closed.class,
                closed.code,
                closed.retry_after,
                closed.message.as_str()
            ),
            (
                FailureClass::Unavailable,
                AppendCode::ShardMoving,
                Some(1),
                "shard closed under the request; nothing was written; retry"
            )
        );
        let full = enqueue_refused(&EnqueueError::Full);
        assert_eq!(
            (
                full.class,
                full.code,
                full.retry_after,
                full.message.as_str()
            ),
            (
                FailureClass::Capacity,
                AppendCode::Overloaded,
                None,
                "append queue full"
            )
        );
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn verify_post_open_target_checks_liveness_epoch_seal_and_segments() {
        use super::verify_post_open_target;
        use crate::registry::{Registry, SealIntent, SealState, StreamDesc};
        use crate::segmap::SegmentMap;
        use std::sync::Arc;

        let store = Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("submit-cell").unwrap();
        let reg = Registry::new(store, &cell);
        let base_p = crate::sse::feed::tests::test_desc("vpot").to_persisted();
        let base = StreamDesc::try_from(base_p.clone()).unwrap();
        let sref = base.sref();
        let _ = reg.create(base_p.clone()).await.unwrap();

        // Unchanged live stream passes.
        assert!(verify_post_open_target(&reg, &base, false).await.is_ok());

        // Sealing still allows admitted predecessors (and owed-final close) to land.
        let _ = reg
            .update(&sref, |p| {
                p.seal_gen_counter = 1;
                p.sealing = Some(SealState {
                    operation_id: "op".into(),
                    intent: SealIntent::default(),
                    claimed_ms: 1,
                    claim_generation: 1,
                });
            })
            .await
            .unwrap();
        assert!(verify_post_open_target(&reg, &base, false).await.is_ok());
        assert!(verify_post_open_target(&reg, &base, true).await.is_ok());

        // Sealed rejects ordinary appends but permits idempotent close.
        let _ = reg
            .update(&sref, |p| {
                p.sealing = None;
                p.sealed = true;
            })
            .await
            .unwrap();
        let e = verify_post_open_target(&reg, &base, false)
            .await
            .unwrap_err();
        assert_eq!(e.code, AppendCode::Sealed);
        assert!(verify_post_open_target(&reg, &base, true).await.is_ok());

        // Segment map transition rejects with SegmentTransition.
        let _ = reg
            .update(&sref, |p| {
                p.sealed = false;
                p.segments = Some(SegmentMap::initial("", 1));
            })
            .await
            .unwrap();
        let e = verify_post_open_target(&reg, &base, false)
            .await
            .unwrap_err();
        assert_eq!(e.code, AppendCode::SegmentTransition);

        // Changed incarnation rejects with TargetIncarnationChanged.
        let _ = reg
            .update(&sref, |p| {
                p.segments = None;
                p.stream_epoch = "00000000000000000000000000000099".into();
            })
            .await
            .unwrap();
        let e = verify_post_open_target(&reg, &base, false)
            .await
            .unwrap_err();
        assert_eq!(e.code, AppendCode::TargetIncarnationChanged);

        // Deleted stream rejects with NotFound.
        let orig_epoch = base_p.stream_epoch;
        let _ = reg
            .update(&sref, |p| {
                p.stream_epoch = orig_epoch.clone();
                p.deleted = true;
            })
            .await
            .unwrap();
        let e = verify_post_open_target(&reg, &base, false)
            .await
            .unwrap_err();
        assert_eq!(e.code, AppendCode::NotFound);
    }
}
