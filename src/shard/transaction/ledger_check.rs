//! Tests: the maintenance ledger against the handles (GATE-DECISION-s22-join-2026-11-20 Addendum
//! 87). At a seal's commit the ledger's unabsorbed bytes equal the bytes the resident handles'
//! applied tails hold, each handle's tail equals its pending pages' bytes, and every handle with a
//! pending page is in the unsealed set (Addendum 89: the set is never smaller than the streams
//! with pages, so this holds at every seal). A break panics the committer, and its test fails.
#![cfg(test)]

use super::ShardEngine;

/// The first way the engine's ledger and its handles disagree, if any.
pub(super) fn disagreement(engine: &ShardEngine) -> Option<String> {
    let ledger = engine.maintenance_snapshot().unabsorbed_frame_bytes;
    let handles: Vec<_> = engine.streams.lock().ok()?.values().cloned().collect();
    let held: std::collections::BTreeSet<[u8; 16]> =
        engine.layout.unsealed().iter().map(|h| h.hash).collect();
    let mut total = 0u64;
    let mut faults = Vec::new();
    for handle in &handles {
        let st = handle.state.lock().ok()?;
        let tail = st.applied.unabsorbed_bytes;
        let pages: u64 = st
            .pending
            .from(st.applied.absorbed)
            .map(|(_, _, page)| page.len() as u64)
            .sum();
        total = total.saturating_add(tail);
        let hash = crate::crypto::hex(&handle.hash[..4]);
        if tail != pages {
            faults.push(format!(
                "stream {hash}: tail {tail} B, pending pages {pages} B"
            ));
        }
        if st.pending.from(0).next().is_some() && !held.contains(&handle.hash) {
            faults.push(format!(
                "stream {hash}: {pages} B pending, not in the unsealed set"
            ));
        }
    }
    if total != ledger {
        faults.push(format!(
            "ledger {ledger} B, resident handles {total} B over {} handles ({} held)",
            handles.len(),
            held.len()
        ));
    }
    (!faults.is_empty()).then(|| faults.join("; "))
}

/// Assert the engine's ledger and its handles agree after `what`.
pub(super) fn check(engine: &ShardEngine, what: &str) {
    if let Some(fault) = disagreement(engine) {
        panic!("A87_LEDGER shard={} after {what}: {fault}", engine.prefix);
    }
}
