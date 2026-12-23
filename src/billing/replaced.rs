//! Settling replaced incarnations' closure debts (`registry/replaced.rs`):
//! the tombstone walk's counterpart for an incarnation whose descriptor a
//! recreation replaced. Every instance runs it and purges only the segments
//! it owns, from the persisted instant the debt carries, exactly as the walk
//! purges a terminal descriptor it can still find.
use super::walk::{Pass, walk_engine_budgeted};
use super::{AppState, sweep_resident_budget, walk_settle};
use crate::registry::StreamDesc;
use crate::registry::replaced::DebtEntry;
use std::sync::Arc;

/// Debts one sweep examines; the rest wait for the next sweep.
const DEBTS_PER_SWEEP: usize = 64;

/// One pass over the cell's closure debts. A debt whose incarnation is
/// still the stored one is judged by the stored descriptor: live (or
/// retained for its forks) means the recreation that wrote it lost to a
/// renewal and replaced nothing, so the debt is dropped; dead means the
/// walk's terminal path purges it, so the debt waits. Otherwise the
/// incarnation was replaced: each segment this instance owns is asked to
/// purge from the debt's instant, and marked settled once it was. The last
/// segment's settlement removes the debt.
pub(crate) async fn settle_replaced(state: &Arc<AppState>) {
    if state.billing.usage_key().is_none() {
        return;
    }
    let after = state.billing.debt_cursor().await;
    let page = match state
        .registry
        .replaced_page(after.as_deref(), DEBTS_PER_SWEEP)
        .await
    {
        Ok(page) => page,
        Err(error) => {
            tracing::warn!("closure-debt pass paused (registry list): {error}");
            return;
        }
    };
    // Resume after the last debt this pass finished; a short page is the
    // end of the listing, so the next sweep wraps to the start.
    let full = page.len() == DEBTS_PER_SWEEP;
    let mut done = after;
    for entry in page {
        if settle_debt(state, &entry).await == Pass::Stop {
            state.billing.set_debt_cursor(done).await;
            return;
        }
        done = Some(entry.key);
    }
    state
        .billing
        .set_debt_cursor(if full { done } else { None })
        .await;
}

async fn settle_debt(state: &Arc<AppState>, entry: &DebtEntry) -> Pass {
    let Ok(dead) = entry.debt.incarnation() else {
        tracing::error!(key = entry.key, "closure debt names an invalid descriptor");
        return Pass::Next;
    };
    let stored = match state.registry.get(&dead.sref()).await {
        Ok(stored) => stored,
        Err(error) => {
            tracing::warn!("closure-debt pass paused (descriptor read): {error}");
            return Pass::Stop;
        }
    };
    if let Some(stored) = stored.filter(|s| s.stream_epoch == dead.stream_epoch) {
        judge_unreplaced(state, entry, &stored).await;
        return Pass::Next;
    }
    // The whole lineage: the segments the dead incarnation's map archived
    // are purged like the ones it still held.
    let dead = match state.registry.replaced_lineage(&entry.debt).await {
        Ok(whole) => whole,
        Err(error) => {
            tracing::warn!("closure-debt pass paused (lineage archive): {error}");
            return Pass::Stop;
        }
    };
    let segments = dead.segment_ids();
    for sid in segments
        .into_iter()
        .filter(|s| !entry.debt.settled.contains(s))
    {
        if settle_segment(state, entry, &dead, sid).await == Pass::Stop {
            return Pass::Stop;
        }
    }
    Pass::Next
}

/// The debt's incarnation is still stored: nothing replaced it yet. Live
/// or retained, the recreation lost and the debt is spurious; dead, the
/// walk's terminal path purges it and the debt waits for a replacement.
async fn judge_unreplaced(state: &Arc<AppState>, entry: &DebtEntry, stored: &StreamDesc) {
    let now = super::billing_now_ms();
    let terminal = stored.deleted || stored.expires_at_ms.is_some_and(|e| now >= e);
    let retained = stored.soft_deleted && !stored.deleted;
    if (!terminal || retained)
        && let Err(error) = state.registry.drop_replaced(&entry.key).await
    {
        tracing::warn!("closure debt {} not dropped: {error}", entry.key);
    }
}

async fn settle_segment(
    state: &Arc<AppState>,
    entry: &DebtEntry,
    dead: &StreamDesc,
    sid: u32,
) -> Pass {
    let Some(route) = dead.segment_route_by_id(sid) else {
        tracing::error!(
            segment = sid,
            key = entry.key,
            "closure debt names a missing segment"
        );
        return Pass::Next;
    };
    let budget = sweep_resident_budget(&state.config.billing);
    // Another instance's segment is skipped: its owner's own pass settles
    // it. A deferred or contended open stops the pass, and the next sweep
    // resumes at this debt.
    let (engine, ours) = match walk_engine_budgeted(state, &route, budget).await {
        Ok(acquired) => acquired,
        Err(pass) => return pass,
    };
    let hash = dead.dynamic_segment_identity(sid);
    let pass = super::walk::request_purge(&engine, hash, Some(entry.debt.close_ms)).await;
    if pass == Pass::Next
        && let Err(error) = state.registry.settle_replaced(&entry.key, sid).await
    {
        tracing::warn!("closure debt {} not settled: {error}", entry.key);
    }
    // A shard this step cold-opened is settled now (`walk_engine_budgeted`).
    if ours {
        walk_settle(state, &state.shards.prefix_for(&route)).await;
    }
    pass
}
