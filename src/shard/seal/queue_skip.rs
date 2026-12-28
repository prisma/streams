//! Skip-sealing permanently resolved native-queue prefixes (edge change #288).
//!
//! An offset behind a queue's frontier that nothing references is done for
//! good (`queue_refs`), so its page can be retired from `pending` by advancing
//! `absorbed` without uploading a dead segment chunk to object storage.
use super::queue_refs::Unread;
use crate::native_queue::intervals::Released;
use crate::shard::ShardEngine;
use crate::spill::directory::DirEntry;

impl ShardEngine {
    /// Highest offset `sealed_from` in `[from, upto]` such that every offset in
    /// `[from, sealed_from)` is durably behind the frontier and referenced by
    /// nothing.
    ///
    /// Fails closed to `from` (upload normally) if the queue has no durable
    /// state row, is deleting, or holds an undecodable row.
    pub(super) async fn resolved_queue_prefix(
        &self,
        hash: &[u8; 16],
        from: u64,
        upto: u64,
    ) -> Result<u64, String> {
        let resolved = async {
            let Some(refs) = self.queue_refs(hash).await? else {
                return Ok(from);
            };
            let limit = upto.min(refs.frontier).max(from);
            let first = refs.first_in(from, limit).await?;
            Ok(first.unwrap_or(limit))
        };
        match resolved.await {
            Ok(upto) => Ok(upto),
            Err(Unread::Corrupt(_)) => Ok(from),
            Err(Unread::Store(why)) => Err(why),
        }
    }
}

/// Advance `released.reclaimed` across any skip-sealed offset gap that holds no
/// directory entry in `live` (all live chunks of the queue, including in-flight
/// seals), up to either the first remaining unreleased chunk or the highest
/// released interval when every live chunk is now released.
///
/// Offsets below the first unreleased live chunk (or below a released interval
/// when no unreleased chunk remains) with no entry in `live` were either
/// already folded after release or skip-sealed (never placed in any segment
/// object), so advancing `reclaimed` across them changes zero refcounts and
/// collapses disconnected `'k'` interval rows.
pub(super) fn advance_reclaimed_over_skip_gaps(live: &[DirEntry], released: &mut Released) {
    let target = match live
        .iter()
        .filter(|e| !released.holds(e.first, e.last))
        .map(|e| e.first)
        .min()
    {
        Some(next) => next,
        None => released
            .intervals()
            .last()
            .map_or(released.reclaimed, |iv| iv.last.saturating_add(1)),
    };
    if target > released.reclaimed {
        released.release(released.reclaimed, target - 1);
    }
}

#[cfg(test)]
mod tests;
