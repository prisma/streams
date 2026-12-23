//! The shard custody the tombstone walk and the closure-debt pass
//! (`replaced.rs`) share: one segment's engine, opened within the sweep's
//! resident budget, or skipped when the ring gives its shard to another
//! instance. Every instance walks the same registry and the same debts, and
//! purges only what it owns.
use super::{
    AppState, WALK_CLOSE_SUBMITS, WALK_DEFERRED, billing_now_ms, mark, scheduler_held,
    sweep_resident_budget, walk_settle,
};
use crate::registry::StreamDesc;
use crate::shard::ShardEngine;
use std::sync::Arc;

/// Whether a pass goes on to the next segment or debt, or stops until the
/// next sweep, which resumes it at the same place (a paused read, a
/// deferred open).
#[derive(PartialEq)]
pub(super) enum Pass {
    Next,
    Stop,
}

/// R29: the walk shares the scheduler budget BEFORE opening. A shard the
/// ring gives to another instance is `Err(Pass::Next)`: skipped, never
/// opened, and purged by its owner's own pass. An engine already resident
/// is used quietly (no adoption stamp — an internal touch must not leak it
/// out of the rotation). A cold route opens only while scheduler-held
/// engines are under budget, takes custody like any discovery open, and is
/// closed (or retained as an indebted resident) by the caller right after
/// its step on that segment, whatever the step found. Over budget, or an
/// open that does not complete here, is `Err(Pass::Stop)`: the pass is
/// DEFERRED and resumes at the same place next sweep, which is the
/// continuation.
pub(super) async fn walk_engine_budgeted(
    state: &Arc<AppState>,
    route: &[u8; 16],
    budget: usize,
) -> Result<(Arc<ShardEngine>, bool), Pass> {
    let prefix = state.shards.prefix_for(route);
    if state.ownership.foreign_owner(&prefix).is_some() {
        return Err(Pass::Next);
    }
    if let Some(e) = state.shards.open(&prefix) {
        return Ok((e, false)); // resident: quiet use, not ours to close
    }
    if scheduler_held(state) >= budget {
        WALK_DEFERRED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Err(Pass::Stop);
    }
    let engine = state
        .engine_for_quiet(route)
        .await
        .map_err(|_| Pass::Stop)?;
    if mark(state, &prefix, &engine) {
        Ok((engine, true)) // scheduler-held: caller settles custody
    } else {
        // Custody declined (customer raced in): quiet use.
        Ok((engine, false))
    }
}

/// The tombstone walk's step for terminal descriptor `d`: every segment the
/// incarnation ever had, the ones its map archived included
/// (`registry::lineage_archive`), so an archived segment's rows are purged
/// like a resident one's. An archive page that cannot be read is
/// `Pass::Stop`: the walk replays the page rather than skip segments it
/// cannot name.
pub(super) async fn walk_lineage(state: &Arc<AppState>, d: &StreamDesc) -> Pass {
    use crate::registry::replaced::lineage_archive::LineageScope;
    let whole = match state
        .registry
        .lineage_view(d.clone(), LineageScope::ALL)
        .await
    {
        Ok(whole) => whole,
        Err(error) => {
            tracing::warn!(
                "tombstone walk paused (lineage archive of {}): {error}",
                d.sref()
            );
            return Pass::Stop;
        }
    };
    for sid in whole.segment_ids() {
        if walk_segment(state, &whole, sid).await == Pass::Stop {
            return Pass::Stop;
        }
    }
    Pass::Next
}

/// The tombstone walk's step for segment `sid` of `d`, a descriptor it
/// found terminal, on the engine of the segment's shard (`purge_if_dead`). A
/// segment on another instance's shard is `Pass::Next`, skipped: its owner's
/// walk purges it. A deferred or contended open, or a segment the descriptor
/// does not route, is `Pass::Stop`: the walk resumes at this page next sweep.
/// A shard this step cold-opened is settled after the step whatever it found,
/// before the walk moves on.
pub(super) async fn walk_segment(state: &Arc<AppState>, d: &StreamDesc, sid: u32) -> Pass {
    let Some(route) = d.segment_route_by_id(sid) else {
        tracing::error!(
            segment = sid,
            "billing sweep encountered missing validated segment"
        );
        return Pass::Stop;
    };
    let budget = sweep_resident_budget(&state.config.billing);
    let (engine, ours) = match walk_engine_budgeted(state, &route, budget).await {
        Ok(acquired) => acquired,
        Err(pass) => return pass,
    };
    let pass = purge_if_dead(state, d, sid, &engine).await;
    if ours {
        // Scheduler-opened for this segment: close it or keep it as an
        // indebted budgeted resident NOW, on every outcome of the step —
        // never accumulate walk opens across the page.
        walk_settle(state, &state.shards.prefix_for(&route)).await;
    }
    pass
}

/// A terminal incarnation's segment `sid` purged on `engine` once it is
/// irrevocably dead: a tombstone, or an expired incarnation the walk makes
/// one (`CreationService::tombstone_expired`, edge #231: a renewal or a
/// fork anchor that lands first keeps it alive, one that lands later is
/// refused). Its close is the tombstone's stamp, or the expiry instant.
async fn purge_if_dead(
    state: &Arc<AppState>,
    d: &StreamDesc,
    sid: u32,
    engine: &ShardEngine,
) -> Pass {
    let close = if d.deleted {
        d.logical_close_ms
    } else {
        match state.creation_service().tombstone_expired(d).await {
            Ok(true) => d.expires_at_ms,
            Ok(false) => return Pass::Next,
            Err(error) => {
                tracing::warn!(
                    "expiry tombstone of {} failed, the page replays: {error}",
                    d.sref()
                );
                return Pass::Stop;
            }
        }
    };
    request_purge(engine, d.dynamic_segment_identity(sid), close).await
}

/// Ask `engine` to purge a dead incarnation's segment `hash`
/// (`shard::seal::gc::purge`) once its purge delay passed the close. Only an
/// irrevocably dead incarnation is purged: a tombstone (`deleted`; a
/// renewal, a fork and a recreation all decline it) or a replaced one
/// (`replaced.rs`). A refused request is `Pass::Stop`, so the page replays.
pub(super) async fn request_purge(
    engine: &ShardEngine,
    hash: [u8; 16],
    close_ms: Option<i64>,
) -> Pass {
    let close = close_ms
        .unwrap_or_else(billing_now_ms)
        .max(0)
        .unsigned_abs();
    match engine.request_purge(hash, close).await {
        Ok(asked) => {
            WALK_CLOSE_SUBMITS.fetch_add(u64::from(asked), std::sync::atomic::Ordering::Relaxed);
            Pass::Next
        }
        Err(error) => {
            tracing::warn!("purge request refused, the page replays: {error}");
            Pass::Stop
        }
    }
}
