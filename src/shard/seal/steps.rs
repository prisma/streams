//! One seal's steps (`ShardEngine::seal_once`, the module's steps 1-7).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use object_store::{PutMode, PutOptions, PutPayload};

use super::{SealState, Trigger};
use crate::crypto_page::CheckedPage;
use crate::shard::{CommitOp, ShardEngine, StreamHandle};
use crate::spill::directory::{self, DirEntry};
use crate::spill::gc;
use crate::spill::object::{self, ChunkInput, ObjectError, ObjectId};
use crate::spill::pending::PendingPage;
use crate::spill::postings::{self, Seeded, Summary, seed::Seed};

/// One stream's advance in a seal's commit.
#[derive(Clone, Debug)]
pub(crate) struct SealAdvance {
    pub(crate) hash: [u8; 16],
    /// The stream's sealed boundary the snapshot found.
    pub(crate) from: u64,
    /// First offset uploaded to the segment object (`from <= sealed_from <= upto`).
    /// `[from, sealed_from)` was skip-sealed (already permanently resolved queue
    /// pages; no S3 chunk written).
    pub(crate) sealed_from: u64,
    /// Its new boundary: every page in `[sealed_from, upto)` is in the object,
    /// and every page in `[from, sealed_from)` was skip-sealed.
    pub(crate) upto: u64,
    /// The retired pages' stored bytes (skipped + uploaded).
    pub(crate) bytes: u64,
    /// Tests (REVIEW-6A F1 negative control): the remainder as a seal task
    /// would pre-build it, from the pages the snapshot knew.
    #[cfg(test)]
    pub(crate) snapshot_remainder: Vec<PendingPage>,
}

/// Directory and refcount rows written when a seal uploaded a segment object.
pub(crate) struct SealObjectRows {
    pub(crate) dir_key: Vec<u8>,
    pub(crate) dir_value: Vec<u8>,
    pub(crate) ref_key: Vec<u8>,
    pub(crate) ref_value: Vec<u8>,
}

/// What the sealer and the collector hand the committer
/// (`CommitOp::Seal`, staged by `transaction::seal`).
pub(crate) enum SealCommit {
    Seal(SealBatch),
    /// A dead stream's purge (`seal::gc::purge`).
    Purge(super::gc::purge::PurgeStep),
    /// The streams a split or a merge brought into this log (`shard::project_usage`).
    Count(crate::shard::project_usage::CountStep),
    /// A split's barrier (`transaction::barrier`): taken out of its group, never staged. Tests
    /// until the split sends it (S4 step 11).
    Barrier(crate::shard::transaction::barrier::BarrierReq),
}

/// A seal's commit, staged by the committer (`transaction::seal`).
pub(crate) struct SealBatch {
    /// `None` when every stream in the seal was a 100% skip-sealed queue prefix.
    pub(crate) object: Option<SealObjectRows>,
    pub(crate) streams: Vec<SealAdvance>,
    /// Answered with the refusal when the committer refuses the seal;
    /// dropped with the group's durable effects when it accepts it.
    pub(crate) resp: tokio::sync::oneshot::Sender<String>,
}

#[derive(Debug)]
pub(crate) enum SealError {
    Closed,
    Store(String),
    Encode(ObjectError),
    /// The committer refused the commit: a stream moved since the snapshot.
    Refused(String),
    /// A test stopped the seal at a step.
    #[cfg(test)]
    Aborted(super::test_hooks::SealStep),
}

impl std::fmt::Display for SealError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => write!(f, "the engine closed"),
            Self::Store(e) => write!(f, "store: {e}"),
            Self::Encode(e) => write!(f, "object encoding: {e:?}"),
            Self::Refused(e) => write!(f, "commit refused: {e}"),
            #[cfg(test)]
            Self::Aborted(step) => write!(f, "aborted at {step:?}"),
        }
    }
}

/// What one seal did.
#[derive(Clone, Debug, Default)]
pub(crate) struct SealReport {
    pub(crate) object: Option<ObjectId>,
    pub(crate) object_bytes: u64,
    pub(crate) streams: usize,
    pub(crate) chunks: usize,
    pub(crate) pages: u64,
    pub(crate) page_bytes: u64,
    /// Resolved native-queue pages retired without uploading an S3 chunk.
    pub(crate) skipped_pages: u64,
    /// Stored bytes of those skipped queue pages.
    pub(crate) skipped_bytes: u64,
    /// The bytes of the pending rows' remainders the commit put.
    pub(crate) remainder_bytes: u64,
}

/// One stream's window to seal: its durable unsealed pages.
struct Window {
    handle: Arc<StreamHandle>,
    from: u64,
    upto: u64,
    /// The budget cut the window short of the stream's durable end.
    cut: bool,
    pages: Vec<PendingPage>,
    #[cfg(test)]
    applied_beyond: Vec<PendingPage>,
}

/// Segment object uploaded in steps 3-5, ready to be committed in step 6.
struct UploadedObject {
    rows: SealObjectRows,
    entries: Vec<([u8; 16], DirEntry)>,
    seeds: Vec<(DirEntry, Seed)>,
    late: bool,
}

impl ShardEngine {
    /// One seal of this shard (steps 1-7), one at a time.
    pub(crate) async fn seal_once(
        self: &Arc<Self>,
        trigger: Trigger,
    ) -> Result<SealReport, SealError> {
        let sp = &self.layout.seal;
        let _serial = sp.serial.lock().await;
        tracing::trace!(shard = %self.prefix, ?trigger, "seal starts");
        self.note_seal_start();
        let result = self.seal_steps(sp, trigger).await;
        let counter = match &result {
            Ok(r) if r.pages == 0 => &sp.counters.empty_seals,
            Ok(_) => &sp.counters.seals,
            Err(SealError::Refused(_)) => &sp.counters.refused,
            Err(_) => &sp.counters.failures,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        result
    }

    async fn seal_steps(
        self: &Arc<Self>,
        sp: &SealState,
        trigger: Trigger,
    ) -> Result<SealReport, SealError> {
        // (1)
        self.catch_up_durable().await?;
        #[cfg(test)]
        sp.check_abort(super::test_hooks::SealStep::WalFlushed)?;
        // (2)
        let snapshot_at = Instant::now();
        let windows = trim_hot_queue_tips(self.admitted_windows(self.seal_snapshot()), trigger);
        let sealed_from = self.skip_resolved_queue_prefixes(&windows).await?;
        let mut report = SealReport::default();
        if !windows.is_empty() {
            self.seal_windows(sp, &windows, &sealed_from, &mut report)
                .await?;
        }
        // (7b), after (7a) in `seal_windows`, every `seals_per_flush` seals.
        #[cfg(test)]
        sp.check_abort(super::test_hooks::SealStep::Durable)?;
        if self.flush_after_seal(trigger) {
            self.forced_flush().await.map_err(SealError::Store)?;
        }
        for w in &windows {
            self.layout.release_sealed(&w.handle.hash);
        }
        self.note_leftover(snapshot_at);
        Ok(report)
    }

    /// Step 1: one awaited WAL flush, then a wait (at most 1 s) until
    /// durable dispatch published every group it covered, so each stream's
    /// durable frontier meets its applied one when step 2 reads it. The
    /// dispatch gate is taken last: an empty handoff does not mean the
    /// frontiers are published.
    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::catch_up_durable; a poisoned handoff may hold a half-published group; recovering it could snapshot a frontier no dispatch published, whereas panicking ends the sealer, a required engine task, whose exit retires the engine, and the next open rebuilds this state from the store"
    )]
    async fn catch_up_durable(&self) -> Result<(), SealError> {
        let target = self
            .in_flight
            .lock()
            .unwrap()
            .pending()
            .last()
            .map(|g| g.seq);
        self.wal_flush()
            .await
            .map_err(|e| SealError::Store(e.to_string()))?;
        let until = Instant::now() + Duration::from_secs(1);
        while let Some(target) = target {
            let behind = self
                .in_flight
                .lock()
                .unwrap()
                .pending()
                .first()
                .is_some_and(|g| g.seq <= target);
            if !behind || Instant::now() >= until {
                break;
            }
            if self.is_closed() {
                return Err(SealError::Closed);
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(self.dispatch_gate.lock().await);
        Ok(())
    }

    /// Step 2: each unsealed stream's durable pages, from its handle (never
    /// from the store).
    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::seal_snapshot; a poisoned stream state may hold half-applied pages or a half-advanced boundary; recovering it could seal pages no commit made durable, whereas panicking ends the sealer, a required engine task, whose exit retires the engine, and the next open rebuilds this state from the store"
    )]
    fn seal_snapshot(&self) -> Vec<Window> {
        let sp = &self.layout.seal;
        let settings = sp.settings();
        let mut budget = Budget::new(settings.max_object_bytes, settings.max_streams);
        let mut out = Vec::new();
        let mut capped = false;
        for handle in self.rotated_unsealed() {
            if budget.spent() {
                capped = true;
                break;
            }
            let Some(window) = self.window_of(handle, &mut budget) else {
                continue;
            };
            capped |= window.cut;
            out.push(window);
        }
        *sp.cursor.lock().unwrap() = capped.then(|| out.last().map(|w| w.handle.hash)).flatten();
        if capped {
            sp.deferred.store(true, Ordering::Release);
        }
        out
    }

    /// The unsealed streams, starting after the last stream a capped seal
    /// took.
    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::rotated_unsealed; a poisoned cursor may hold a half-written stream; recovering it could start every seal at the same stream and starve the others, whereas panicking ends the sealer, a required engine task, whose exit retires the engine, and the next open rebuilds this state from the store"
    )]
    fn rotated_unsealed(&self) -> Vec<Arc<StreamHandle>> {
        let mut handles = self.layout.unsealed();
        if let Some(after) = *self.layout.seal.cursor.lock().unwrap() {
            let split = handles.partition_point(|h| h.hash <= after);
            handles.rotate_left(split);
        }
        handles
    }

    /// One stream's durable unsealed pages within what is left of the
    /// budget; None when it has none, or they do not tile its window.
    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::window_of; a poisoned stream state may hold half-applied pages or a half-advanced boundary; recovering it could seal pages no commit made durable, whereas panicking ends the sealer, a required engine task, whose exit retires the engine, and the next open rebuilds this state from the store"
    )]
    fn window_of(&self, handle: Arc<StreamHandle>, budget: &mut Budget) -> Option<Window> {
        let st = handle.state.lock().unwrap();
        let (from, next) = (st.durable.absorbed, st.durable.next);
        if from >= next {
            return None;
        }
        let (mut pages, due) = durable_pages(&st.pending, from, next);
        if due != next {
            // The pages tile [absorbed, next) while the handle holds them
            // and the durable frontier trails the applied one.
            self.layout
                .seal
                .counters
                .snapshot_gaps
                .fetch_add(1, Ordering::Relaxed);
            tracing::error!(
                shard = %self.prefix,
                stream = %crate::crypto::hex(&handle.hash[..4]),
                "unsealed pages do not tile [{from}, {next}) at {due}; not sealed"
            );
            return None;
        }
        pages.truncate(budget.take(&pages));
        let upto = pages.last().map(|(_, last, _)| last + 1)?;
        #[cfg(test)]
        let applied_beyond = st.pending.from(upto).cloned().collect();
        drop(st);
        Some(Window {
            handle,
            from,
            upto,
            cut: upto < next,
            pages,
            #[cfg(test)]
            applied_beyond,
        })
    }

    /// The snapshot's windows less any queue window holding a page that
    /// does not admit at its own offset (S3b-DESIGN F5): a queue's pages are
    /// read back and served by offset, so such a window is not sealed, as a
    /// window that does not tile is not, and its pages stay unsealed.
    fn admitted_windows(&self, windows: Vec<Window>) -> Vec<Window> {
        windows
            .into_iter()
            .filter(|w| {
                let queue = w.handle.native_queue.load(Ordering::Relaxed);
                let admits = !queue || super::queue_cut::admits(&w.pages);
                if !admits {
                    self.layout
                        .seal
                        .counters
                        .snapshot_gaps
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::error!(
                        shard = %self.prefix,
                        queue = %crate::crypto::hex(&w.handle.hash[..4]),
                        "a queue page in [{}, {}) does not admit at its offset; not sealed",
                        w.from,
                        w.upto
                    );
                }
                admits
            })
            .collect()
    }

    /// Compute each window's first uploaded offset (`from <= sealed_from <= upto`):
    /// resolved native-queue prefixes `[from, sealed_from)` skip segment-object
    /// upload while still advancing `absorbed` to `upto`. Runs probes with bounded
    /// concurrency while preserving window order and fail-closed error propagation.
    async fn skip_resolved_queue_prefixes(
        &self,
        windows: &[Window],
    ) -> Result<Vec<u64>, SealError> {
        use futures_util::stream::{self, StreamExt, TryStreamExt};
        const QUEUE_SKIP_CONCURRENCY: usize = 16;
        let probes: Vec<_> = windows
            .iter()
            .map(|w| {
                (
                    w.handle.hash,
                    w.from,
                    w.upto,
                    w.handle.native_queue.load(Ordering::Relaxed),
                )
            })
            .collect();
        stream::iter(probes)
            .map(|(hash, from, upto, is_queue)| async move {
                if is_queue {
                    self.resolved_queue_prefix(&hash, from, upto)
                        .await
                        .map_err(SealError::Store)
                } else {
                    Ok(from)
                }
            })
            .buffered(QUEUE_SKIP_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Steps 3-5 when at least one chunk needs uploading to object storage.
    async fn upload_seal_object(
        self: &Arc<Self>,
        sp: &SealState,
        inputs: Vec<ChunkInput>,
        streams: usize,
        report: &mut SealReport,
    ) -> Result<UploadedObject, SealError> {
        let summaries = inputs
            .iter()
            .map(Summary::of)
            .collect::<Result<Vec<_>, _>>()
            .map_err(SealError::Store)?;
        let encoded = object::encode(&inputs).map_err(SealError::Encode)?;
        let claim = self.claim_object();
        let id = claim.id;
        // (4)
        self.put_object(sp, id, &encoded).await?;
        *report = SealReport {
            object: Some(id),
            object_bytes: encoded.len as u64,
            streams,
            chunks: inputs.len(),
            ..SealReport::default()
        };
        #[cfg(test)]
        sp.check_abort(super::test_hooks::SealStep::Put)?;
        #[cfg(test)]
        sp.before_commit().await;
        // (5)
        let mut entries: Vec<([u8; 16], DirEntry)> = Vec::with_capacity(encoded.chunks.len());
        let mut seeds: Vec<(DirEntry, Seed)> = Vec::new();
        for (c, keys) in encoded.chunks.iter().zip(&summaries) {
            let Seeded { entry, seed } = Seeded::of(id, c, keys);
            if !seed.bytes().is_empty() {
                seeds.push((entry.clone(), seed));
            }
            entries.push((c.entry.hash, entry));
        }
        #[cfg(test)]
        let late = sp.late_directory();
        #[cfg(not(test))]
        let late = false;
        if !late {
            self.stage_directory_seeds(&seeds);
            self.publish_directory(&entries);
        }
        #[cfg(test)]
        sp.after_publish().await;
        let rows: Vec<_> = encoded.chunks.iter().zip(&summaries).collect();
        Ok(UploadedObject {
            rows: SealObjectRows {
                dir_key: directory::directory_key(id),
                dir_value: postings::encode(&rows),
                ref_key: gc::refcount_key(id),
                ref_value: gc::encode_refcount(&gc::Refcount {
                    live_bytes: encoded.chunks.iter().map(|c| u64::from(c.entry.len)).sum(),
                    live_chunks: inputs.len() as u64,
                    created_ms: crate::shard::now_ms().unsigned_abs(),
                    object_len: encoded.len as u64,
                }),
            },
            entries,
            seeds,
            late,
        })
    }

    /// Steps 3-7a for a non-empty snapshot.
    async fn seal_windows(
        self: &Arc<Self>,
        sp: &SealState,
        windows: &[Window],
        sealed_from: &[u64],
        report: &mut SealReport,
    ) -> Result<(), SealError> {
        // (3)-(5): upload a segment object unless every page was skip-sealed.
        let inputs = chunk_inputs(
            windows,
            sealed_from,
            sp.settings().max_pages_per_chunk.max(1),
        );
        let uploaded = if inputs.is_empty() {
            report.streams = windows.len();
            None
        } else {
            Some(
                self.upload_seal_object(sp, inputs, windows.len(), report)
                    .await?,
            )
        };
        // (6)
        let streams = advances(windows, sealed_from, report);
        sp.counters
            .page_bytes
            .fetch_add(report.page_bytes, Ordering::Relaxed);
        let remainder_before = sp.counters.remainder_bytes.load(Ordering::Relaxed);
        let (resp, answer) = tokio::sync::oneshot::channel();
        let (object, entries, seeds, late) = match uploaded {
            Some(u) => (Some(u.rows), u.entries, u.seeds, u.late),
            None => (None, Vec::new(), Vec::new(), false),
        };
        let commit = SealCommit::Seal(SealBatch {
            object,
            streams,
            resp,
        });
        if let Err(e) = self.submit_seal(commit, answer, windows).await {
            if !late {
                self.withdraw_directory(&entries);
            }
            return Err(e);
        }
        report.remainder_bytes = sp
            .counters
            .remainder_bytes
            .load(Ordering::Relaxed)
            .saturating_sub(remainder_before);
        #[cfg(test)]
        sp.check_abort(super::test_hooks::SealStep::Applied)?;
        // (7a) The commit is applied; wait until the pump's WAL flush made
        // it durable and dispatch published it: a seal returns settled.
        self.wait_sealed_durable(windows).await?;
        if late {
            self.stage_directory_seeds(&seeds);
            self.publish_directory(&entries);
        }
        Ok(())
    }

    /// Step 4: the segment object's PUT, create-only, metered.
    async fn put_object(
        &self,
        sp: &SealState,
        id: ObjectId,
        encoded: &object::EncodedObject,
    ) -> Result<(), SealError> {
        #[cfg(test)]
        sp.before_put().await?;
        let path = crate::spill::object_path(&self.object_root(id.home), id);
        self.data_store
            .put_opts(
                &object_store::path::Path::from(path),
                // The body's slices as one payload, still without a copy.
                encoded.parts.iter().cloned().collect::<PutPayload>(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| SealError::Store(e.to_string()))?;
        sp.counters.objects.fetch_add(1, Ordering::Relaxed);
        sp.counters
            .object_bytes
            .fetch_add(encoded.len as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Step 6: the seal's commit, until it is applied. The committer
    /// answers a refusal at once and drops an accepted seal's reply with
    /// its group, so a reply dropped before every stream's applied
    /// boundary moved is a group that never applied.
    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::submit_seal; a poisoned stream state may hold a half-advanced boundary; recovering it could report a seal applied that no group applied, whereas panicking ends the sealer, a required engine task, whose exit retires the engine, and the next open rebuilds this state from the store"
    )]
    async fn submit_seal(
        &self,
        commit: SealCommit,
        mut answer: tokio::sync::oneshot::Receiver<String>,
        windows: &[Window],
    ) -> Result<(), SealError> {
        use tokio::sync::oneshot::error::TryRecvError;
        self.tx
            .send(CommitOp::Seal(Box::new(commit)))
            .await
            .map_err(|_| SealError::Closed)?;
        #[cfg(test)]
        self.layout
            .seal
            .hooks
            .commits_sent
            .fetch_add(1, Ordering::Release);
        let applied = || {
            windows
                .iter()
                .all(|w| w.handle.state.lock().unwrap().applied.absorbed >= w.upto)
        };
        loop {
            if applied() {
                return Ok(());
            }
            match answer.try_recv() {
                Ok(why) => return Err(SealError::Refused(why)),
                Err(TryRecvError::Closed) if applied() => return Ok(()),
                Err(TryRecvError::Closed) => {
                    return Err(SealError::Store("the seal's group was not applied".into()));
                }
                Err(TryRecvError::Empty) => {}
            }
            if self.is_closed() {
                return Err(SealError::Closed);
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn stage_directory_seeds(&self, seeds: &[(DirEntry, Seed)]) {
        if seeds.is_empty() {
            return;
        }
        if let Ok(mut dir) = self.layout.seal.directory.write() {
            for (entry, seed) in seeds {
                dir.stage_seed(entry, seed.clone());
            }
        }
    }

    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::publish_directory; a poisoned directory may hold a half-inserted seal; recovering it could serve a sealed range from chunks no seal finished publishing, whereas panicking ends the sealer, a required engine task, whose exit retires the engine, and the next open rebuilds this state from the store"
    )]
    fn publish_directory(&self, entries: &[([u8; 16], DirEntry)]) {
        let mut dir = self.layout.seal.directory.write().unwrap();
        for (hash, entry) in entries {
            dir.insert(*hash, entry.clone());
        }
    }

    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::withdraw_directory; a poisoned directory may hold a half-inserted seal; recovering it could serve a sealed range from chunks no seal finished publishing, whereas panicking ends the sealer, a required engine task, whose exit retires the engine, and the next open rebuilds this state from the store"
    )]
    fn withdraw_directory(&self, entries: &[([u8; 16], DirEntry)]) {
        let mut dir = self.layout.seal.directory.write().unwrap();
        for (hash, entry) in entries {
            dir.remove(hash, entry.last, entry.object);
        }
    }

    /// Wait until durable dispatch published each sealed stream's new
    /// boundary.
    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::wait_sealed_durable; a poisoned stream state may hold a half-advanced boundary; recovering it could flush the memtable before the seal is durable, whereas panicking ends the sealer, a required engine task, whose exit retires the engine, and the next open rebuilds this state from the store"
    )]
    async fn wait_sealed_durable(&self, windows: &[Window]) -> Result<(), SealError> {
        loop {
            let done = windows
                .iter()
                .all(|w| w.handle.state.lock().unwrap().durable.absorbed >= w.upto);
            if done {
                return Ok(());
            }
            if self.is_closed() {
                return Err(SealError::Closed);
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// After a seal: the oldest unsealed page is at most as old as the
    /// snapshot while any held stream still has a page in its pending row,
    /// applied or durable. A stream first applied during the seal is not
    /// durable yet, and its group's durability stamps no age, so counting
    /// only durable pages would leave its pages with no age trigger or
    /// deadline until another write (S16c).
    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::note_leftover; a poisoned age lock or stream state may hold a half-written value; recovering it could let the age trigger and deadline miss an unsealed page, whereas panicking ends the sealer, a required engine task, whose exit retires the engine, and the next open rebuilds this state from the store"
    )]
    fn note_leftover(&self, snapshot_at: Instant) {
        let leftover = self.layout.unsealed().iter().any(|h| {
            let st = h.state.lock().unwrap();
            #[cfg(test)]
            if let Some(control) = self.layout.seal.durable_only_leftover(&st) {
                return control;
            }
            !st.pending.holds_nothing()
        });
        *self.layout.seal.oldest_unsealed.lock().unwrap() = leftover.then_some(snapshot_at);
    }
}

/// What is left of one seal's budget.
struct Budget {
    bytes: u64,
    streams: usize,
    first: bool,
}

impl Budget {
    fn new(bytes: u64, streams: usize) -> Self {
        Self {
            bytes,
            streams,
            first: true,
        }
    }

    fn spent(&self) -> bool {
        self.bytes == 0 || self.streams == 0
    }

    /// How many of `pages` (a stream's, oldest first) fit what is left,
    /// taking them out of it; the first stream of a seal takes at least one
    /// page, so every seal makes progress.
    fn take(&mut self, pages: &[PendingPage]) -> usize {
        let mut n = 0;
        for (_, _, raw) in pages {
            let len = raw.len() as u64;
            if len > self.bytes && !(self.first && n == 0) {
                break;
            }
            self.bytes = self.bytes.saturating_sub(len);
            n += 1;
        }
        if n > 0 {
            self.streams -= 1;
            self.first = false;
        }
        n
    }
}

/// The pages tiling `[from, upto)` from `from` on, and the offset after the
/// last of them (`upto` when they tile it whole).
pub(super) fn durable_pages(
    pending: &crate::spill::pending::PendingPages,
    from: u64,
    upto: u64,
) -> (Vec<PendingPage>, u64) {
    let mut pages = Vec::new();
    let mut due = from;
    for (first, last, raw) in pending.from(from) {
        if *first != due || *last >= upto {
            break;
        }
        pages.push((*first, *last, raw.clone()));
        due = last + 1;
    }
    (pages, due)
}

/// One chunk per run of at most `max_pages` pages of a stream, skipping any
/// resolved native-queue prefix `[from, sealed_from)`.
fn chunk_inputs(windows: &[Window], sealed_from: &[u64], max_pages: usize) -> Vec<ChunkInput> {
    let mut inputs = Vec::new();
    for (window, &start) in windows.iter().zip(sealed_from) {
        let queue = window.handle.native_queue.load(Ordering::Relaxed);
        let skip = window.pages.partition_point(|(first, _, _)| *first < start);
        for run in super::queue_cut::runs(&window.pages[skip..], queue, max_pages) {
            let Some(&(first, _, _)) = run.first() else {
                continue;
            };
            let max_ts = run
                .iter()
                .filter_map(|(_, last, raw)| CheckedPage::admit(raw.clone(), *last).ok())
                .map(|p| p.ts_ms())
                .max()
                .unwrap_or(0);
            inputs.push(ChunkInput {
                hash: window.handle.hash,
                first,
                max_ts,
                pages: run
                    .iter()
                    .map(|(_, last, raw)| (*last, raw.clone()))
                    .collect(),
            });
        }
    }
    inputs
}

/// Each window's advance, counted into `report`.
fn advances(windows: &[Window], sealed_from: &[u64], report: &mut SealReport) -> Vec<SealAdvance> {
    windows
        .iter()
        .zip(sealed_from)
        .map(|(w, &start)| {
            let bytes: u64 = w.pages.iter().map(|(_, _, raw)| raw.len() as u64).sum();
            let skip = w.pages.partition_point(|(first, _, _)| *first < start);
            let skipped_bytes: u64 = w.pages[..skip]
                .iter()
                .map(|(_, _, raw)| raw.len() as u64)
                .sum();
            report.pages += w.pages.len() as u64;
            report.page_bytes += bytes;
            report.skipped_pages += skip as u64;
            report.skipped_bytes += skipped_bytes;
            SealAdvance {
                hash: w.handle.hash,
                from: w.from,
                sealed_from: start,
                upto: w.upto,
                bytes,
                #[cfg(test)]
                snapshot_remainder: w.applied_beyond.clone(),
            }
        })
        .collect()
}

/// On write-driven seals, keep a native queue's live untaken tip
/// `[frontier, upto)` unsealed when pages behind `frontier` are already
/// sealing (`from < frontier < upto`), so imminent claims serve freshly-sent
/// messages from memory without an S3 round-trip. Age and requested seals
/// still seal the whole window.
fn trim_hot_queue_tips(windows: Vec<Window>, trigger: Trigger) -> Vec<Window> {
    if !matches!(
        trigger,
        Trigger::WalObjects | Trigger::Unsealed | Trigger::Deferred | Trigger::Memtable
    ) {
        return windows;
    }
    windows
        .into_iter()
        .map(|mut w| {
            let Some(frontier) = w
                .handle
                .hot(|h| h.native().map(|n| n.state.frontier))
                .flatten()
            else {
                return w;
            };
            let split = w.pages.partition_point(|(_, last, _)| *last < frontier);
            if split == 0 || split == w.pages.len() {
                return w;
            }
            w.pages.truncate(split);
            w.upto = frontier;
            #[cfg(test)]
            if let Ok(st) = w.handle.state.lock() {
                w.applied_beyond = st.pending.from(frontier).cloned().collect();
            }
            w
        })
        .collect()
}
