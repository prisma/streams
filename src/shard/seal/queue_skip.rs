//! Skip-sealing permanently resolved native-queue prefixes (edge change #288).
//!
//! An offset behind a queue's frontier that nothing references is done for
//! good (`queue_refs`), so its page can be retired from `pending` by advancing
//! `absorbed` without uploading a dead segment chunk to object storage.
use super::queue_refs::Unread;
use crate::shard::ShardEngine;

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

#[cfg(test)]
mod tests;
