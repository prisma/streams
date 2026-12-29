//! A seal's commit, staged by the committer (layout 6, REVIEW-6A F1).
//!
//! The sealer built the segment object from a snapshot of each stream's
//! durable unsealed pages `[from, upto)` and PUT it; the commit makes the
//! object the readers' source for those offsets. The committer stages it
//! under its own serialization, against each stream's **live** tail:
//! - every stream must still be exactly where the snapshot found it
//!   (`absorbed == from`, `upto <= next`, the sealed bytes within its
//!   unsealed ledger), or the whole commit is refused and changes nothing;
//! - each stream's boundary moves to `upto` and its sealed bytes leave the
//!   ledger;
//! - the group's finalization puts the stream's pending row with the
//!   **remainder**: every page in `[upto, next)` at that moment, the pages
//!   applied after the snapshot and this very group's included, so the put
//!   shadows only operands whose pages the object holds;
//! - the seal's directory row and refcount row ride the same batch.
//!
//! A refusal is answered at once; an accepted seal's reply is dropped with
//! the group's durable effects (after durable dispatch, or with the group's
//! refusal), and the sealer reads the outcome from the streams' boundaries.
use super::*;
use crate::shard::commit_plan::{apply_seal, seal_fits};
use crate::shard::seal::gc::purge::PurgeStep;
use crate::shard::seal::{SealAdvance, SealBatch, SealCommit};

/// What a seal left of a stream's pending row: the stream's applied pages
/// at or above the boundary it moved to when the seal was staged (the
/// live remainder, REVIEW-6A F1: a stream's applied pages change only when
/// a written group publishes, so they are the same when the group writes)
/// and, for the F1 negative control, the remainder a seal task would have
/// pre-built.
pub(super) struct SealedAt {
    pub applied: Vec<crate::spill::pending::PendingPage>,
    #[cfg(test)]
    pub prebuilt: Option<Vec<crate::spill::pending::PendingPage>>,
}

impl CommitTransaction<'_> {
    pub(super) async fn stage_seal(&mut self, commit: SealCommit) {
        self.flush_all_open_lanes();
        let seal = match commit {
            SealCommit::Seal(seal) => seal,
            SealCommit::Purge(step) => return self.stage_purge(step).await,
            SealCommit::Count(step) => {
                self.rows.usage.count(self.engine, &step);
                self.extra_writes = true;
                self.effects.seals.push(step.resp);
                return;
            }
            // A second barrier in one group, dropped: its split sees `Closed`.
            SealCommit::Barrier(_) => return,
        };
        let SealBatch {
            object,
            streams,
            resp,
        } = seal;
        let mut overlays = Vec::with_capacity(streams.len());
        let mut remainders = Vec::with_capacity(streams.len());
        let mut refusal = None;
        for adv in &streams {
            let local = match self.seal_overlay(adv.hash).await {
                Ok(local) => local,
                Err(error) => {
                    refusal.get_or_insert(error);
                    continue;
                }
            };
            refusal = refusal.or_else(|| moved_since_snapshot(&local, adv));
            if local.handle.native_queue.load(Ordering::Relaxed)
                && adv.sealed_from < adv.upto
                && let Err(why) = self.seed_trim_seq().await
            {
                refusal.get_or_insert(why);
            }
            match applied_from(&local.handle, adv.upto) {
                Ok(pages) => remainders.push(pages),
                Err(why) => {
                    refusal.get_or_insert(why);
                }
            }
            overlays.push(local);
        }
        if let Some(why) = refusal {
            for local in overlays {
                self.streams.insert(local.handle.hash, local);
            }
            if resp.send(why).is_err() {
                tracing::debug!("the sealer stopped waiting for its refusal");
            }
            return;
        }
        for ((mut local, adv), applied) in overlays.into_iter().zip(streams).zip(remainders) {
            apply_seal(&mut local.fields, adv.from, adv.upto, adv.bytes);
            local.frames.retired_bytes += adv.bytes;
            if local.handle.native_queue.load(Ordering::Relaxed) && adv.sealed_from < adv.upto {
                self.stage_seal_hint(&adv.hash, (adv.sealed_from, adv.upto));
            }
            #[cfg(test)]
            let prebuilt = self
                .engine
                .layout
                .seal
                .prebuilt_remainder()
                .then_some(adv.snapshot_remainder);
            local.frames.sealed = Some(SealedAt {
                applied,
                #[cfg(test)]
                prebuilt,
            });
            self.streams.insert(adv.hash, local);
        }
        if let Some(obj) = object {
            self.batch.put(obj.dir_key, obj.dir_value);
            self.batch.put(obj.ref_key, obj.ref_value);
        }
        self.extra_writes = true;
        self.effects.seals.push(resp);
    }

    /// The group's overlay of `hash`, taken out of the group's map, or new
    /// (and then the seal is the group's only op on it so far).
    async fn seal_overlay(&mut self, hash: [u8; 16]) -> Result<StreamOverlay, String> {
        if let Some(local) = self.streams.remove(&hash) {
            return Ok(local);
        }
        let handle = self
            .engine
            .stream_handle(hash)
            .await
            .map_err(|e| e.to_string())?;
        let mut local = StreamOverlay::new(handle);
        local.frames.seal_only = true;
        Ok(local)
    }
}

/// The stream's applied pages at or above `upto`; a poisoned stream state
/// refuses the seal whole rather than guess at the remainder.
fn applied_from(
    handle: &StreamHandle,
    upto: u64,
) -> Result<Vec<crate::spill::pending::PendingPage>, String> {
    let st = handle
        .state
        .lock()
        .map_err(|_| "a sealed stream's state is poisoned".to_owned())?;
    Ok(st.pending.from(upto).cloned().collect())
}

/// Why a stream's live tail no longer matches its snapshot, if it does not.
fn moved_since_snapshot(local: &StreamOverlay, adv: &SealAdvance) -> Option<String> {
    let f = &local.fields;
    let moved = local.frames.sealed.is_some() || !seal_fits(f, adv.from, adv.upto, adv.bytes);
    moved.then(|| {
        format!(
            "stream {} moved since its snapshot: absorbed {} next {} unsealed {} B, seal [{}, {}) {} B",
            crate::crypto::hex(&adv.hash[..4]),
            f.absorbed,
            f.next,
            f.unabsorbed_bytes,
            adv.from,
            adv.upto,
            adv.bytes
        )
    })
}

impl CommitTransaction<'_> {
    /// A dead stream's purge (`seal::gc::purge`, step 1): its tail and
    /// pending rows deleted and its `'H'` row Purged at its live next
    /// offset, in this group; its handle leaves the engine, and a later
    /// load of it fails. Refused, changing nothing, while the stream has
    /// another op in this group (it would put the tail back). Its unsealed
    /// bytes leave the maintenance ledger with its pending row, and the
    /// bytes it owned leave its project's usage in this group too. A
    /// native queue is purged the same way (S3b-DESIGN §5.9 step 4.2): its
    /// delete left no queue row but its released intervals, which the
    /// purge's second step deletes.
    pub(super) async fn stage_purge(&mut self, step: PurgeStep) {
        let PurgeStep { hash, prior, resp } = step;
        match self.purge_refusal(hash).await {
            Ok(Purged {
                next,
                unsealed,
                usage,
            }) => {
                let purged = crate::spill::gc::Head {
                    state: crate::spill::gc::HeadState::Purged,
                    head: next.max(prior.head),
                    ..prior
                };
                self.batch.delete(crate::shard::tail_key(&hash));
                self.batch.delete(crate::spill::pending::pending_key(&hash));
                self.batch
                    .delete(crate::shard::open_index::unsealed_key(&hash));
                self.maintenance_retired = self.maintenance_retired.saturating_add(unsealed);
                self.batch.put(
                    crate::spill::gc::head_key(&hash),
                    crate::spill::gc::encode_head(&purged),
                );
                if !purged.owes() {
                    self.stage_zero_owes_deletes(hash).await;
                }
                if let Some(usage) = usage {
                    self.rows
                        .usage
                        .purge(self.engine, &usage.project, usage.owned_bytes);
                }
                self.extra_writes = true;
                self.engine.gc_state().note_purged(hash);
                self.engine.forget_stream(&hash);
                self.effects.seals.push(resp);
            }
            Err(why) => {
                if resp.send(why).is_err() {
                    tracing::debug!("the collector stopped waiting for its purge's refusal");
                }
            }
        }
    }

    /// What a purge of the stream takes, or why it cannot be purged now.
    async fn purge_refusal(&mut self, hash: [u8; 16]) -> Result<Purged, String> {
        if self.streams.contains_key(&hash) {
            return Err("the stream has another op in this group".into());
        }
        let handle = self
            .engine
            .stream_handle(hash)
            .await
            .map_err(|e| e.to_string())?;
        let st = handle
            .state
            .lock()
            .map_err(|_| "a purged stream's state is poisoned".to_owned())?;
        let unsealed = st.applied.unabsorbed_bytes;
        Ok(Purged {
            next: st.applied.next.max(st.durable.next),
            unsealed,
            usage: st.applied.usage.clone(),
        })
    }

    async fn stage_zero_owes_deletes(&mut self, hash: [u8; 16]) {
        let limit = self.engine.gc_state().settings().reclaim_batch.max(1);
        let Ok(keys) = self.engine.all_stream_row_keys(hash, limit).await else {
            return;
        };
        for k in keys {
            self.batch.delete(k);
        }
    }
}

/// What a purge takes of its stream: its live next offset, its unsealed bytes
/// and its usage.
struct Purged {
    next: u64,
    unsealed: u64,
    usage: Option<crate::billing::tail_usage::TailUsage>,
}
