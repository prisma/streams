//! The durable-tail ring: each stream's most recent published batches, held
//! under one engine-wide byte budget so live readers can chase offsets the
//! ring still covers without a canonical scan. A batch holds the group's
//! pages of one stream as (last offset, stored page); a read admits each
//! page it inspects again and slices it to the window.
use super::{FrameReadResult, RingBatch, ShardEngine, StreamHandle, TailRing, record};
use crate::crypto_page::CheckedPage;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// The oldest batches `RingFifo::pop_unheld` looks at.
const PROBES: usize = 16;

/// The handle of every batch the ring holds, in publish order. Each entry is
/// counted on its handle (`StreamHandle::ring_pins`), so a holder of a handle
/// is told from the ring.
#[derive(Default)]
pub(super) struct RingFifo(VecDeque<Arc<StreamHandle>>);

impl RingFifo {
    fn len(&self) -> usize {
        self.0.len()
    }

    fn iter(&self) -> impl Iterator<Item = &Arc<StreamHandle>> {
        self.0.iter()
    }

    fn push_back(&mut self, handle: Arc<StreamHandle>) {
        handle.ring_pins.fetch_add(1, Ordering::Relaxed);
        self.0.push_back(handle);
    }

    fn pop_front(&mut self) -> Option<Arc<StreamHandle>> {
        self.pop(0)
    }

    fn pop(&mut self, at: usize) -> Option<Arc<StreamHandle>> {
        let handle = self.0.remove(at)?;
        handle.ring_pins.fetch_sub(1, Ordering::Relaxed);
        Some(handle)
    }

    /// The first of the oldest batches whose handle only the ring and the
    /// resident map hold, without popping it yet (caller re-locks in
    /// `handle.ring -> ring_fifo` order before popping, `W-7B`).
    fn peek_unheld(&self) -> Option<Arc<StreamHandle>> {
        self.0
            .iter()
            .take(PROBES)
            .find(|handle| !handle.held())
            .cloned()
    }

    /// Pop the first entry of `target` in the oldest `PROBES` entries while
    /// nothing beyond the resident map, the ring, and `target` itself holds it.
    pub(super) fn pop_unheld_clone(&mut self, target: &Arc<StreamHandle>) -> bool {
        let pins = target.ring_pins.load(Ordering::Relaxed) as usize;
        if Arc::strong_count(target) > 2 + pins {
            return false;
        }
        let Some(at) = self
            .0
            .iter()
            .take(PROBES)
            .position(|handle| Arc::ptr_eq(handle, target))
        else {
            return false;
        };
        self.pop(at).is_some()
    }

    fn count(&self, target: &Arc<StreamHandle>) -> usize {
        self.0.iter().filter(|h| Arc::ptr_eq(h, target)).count()
    }

    fn retain(&mut self, mut keep: impl FnMut(&Arc<StreamHandle>) -> bool) {
        self.0.retain(|handle| {
            let kept = keep(handle);
            if !kept {
                handle.ring_pins.fetch_sub(1, Ordering::Relaxed);
            }
            kept
        });
    }

    fn take_all(&mut self) -> VecDeque<Arc<StreamHandle>> {
        std::mem::take(&mut self.0)
    }
}

/// One durable scan window served from the ring: offsets `[from, to)` up to
/// `max_bytes` of stored frames, the same window the canonical scan honours.
#[derive(Clone, Copy)]
pub(crate) struct RingScan {
    pub(crate) from: u64,
    pub(crate) to: u64,
    pub(crate) max_bytes: usize,
}

impl ShardEngine {
    /// Publish one group's frames for one stream into its ring, then
    /// evict globally-oldest batches until the engine-wide budget is
    /// non-negative and the FIFO pins no more handles than the shard keeps
    /// resident (`ring_over_cap`). FIFO mirrors publish order across
    /// streams, so its front IS the globally oldest batch.
    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::ring_publish; a poisoned ring or eviction FIFO may hold a half-published batch; recovering it could serve a batch that was never fully retained or evict the wrong stream"
    )]
    pub(super) fn ring_publish(&self, handle: &Arc<StreamHandle>, recs: &RingBatch) {
        let (first, bytes) = (recs.first, recs.bytes);
        {
            let mut ring = handle.ring.lock().unwrap();
            // A shard handoff replays through a fresh engine, so within
            // one engine offsets only grow. If a gap somehow appears
            // (defensive: absorber trim races ahead), reset rather than
            // serve a hole.
            if ring.ceil().is_some_and(|c| c != first) {
                let dropped = ring.bytes;
                ring.batches.clear();
                ring.bytes = 0;
                self.ring_budget
                    .fetch_add(dropped as i64, Ordering::Relaxed);
                let mut fifo = self.ring_fifo.lock().unwrap();
                fifo.retain(|h| !Arc::ptr_eq(h, handle));
            }
            ring.batches.push_back(recs.clone());
            ring.bytes += bytes;
        }
        self.ring_fifo.lock().unwrap().push_back(handle.clone());
        self.ring_published.fetch_add(1, Ordering::Relaxed);
        let after = self.ring_budget.fetch_sub(bytes as i64, Ordering::Relaxed) - bytes as i64;
        self.note_ring_peak(after);
        while self.ring_budget.load(Ordering::Relaxed) < 0 || self.ring_over_cap() {
            let Some(victim) = self.ring_fifo.lock().unwrap().pop_front() else {
                break;
            };
            let mut ring = victim.ring.lock().unwrap();
            if let Some(b) = ring.batches.pop_front() {
                ring.bytes -= b.bytes;
                self.ring_budget
                    .fetch_add(b.bytes as i64, Ordering::Relaxed);
                self.ring_evicted.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Release the ring batches of every handle idle past `idle` that nothing but the resident
    /// map and the ring's FIFO holds (Addendum 20 (b)), so the sealer's idle eviction can evict it:
    /// the FIFO pins a handle per batch and only a later publish pops it, so on an engine with no
    /// writes the rings of its last streams pinned their handles forever. A handle a reader holds
    /// keeps its ring. Each candidate is re-verified and removed under `handle.ring -> ring_fifo`
    /// lock order (matching `ring_publish`'s gap reset, `W-7B`) so a concurrent gap reset cannot
    /// desynchronize `ring.batches` from `ring_fifo`. A poisoned FIFO releases nothing.
    pub(super) fn ring_release_idle(&self, idle: std::time::Duration) {
        if idle.is_zero() {
            return;
        }
        let now = u64::try_from(super::now_ms()).unwrap_or(0);
        let cutoff = now.saturating_sub(u64::try_from(idle.as_millis()).unwrap_or(u64::MAX));
        let candidates: Vec<Arc<StreamHandle>> = {
            let Ok(fifo) = self.ring_fifo.lock() else {
                return;
            };
            let mut seen: std::collections::HashSet<*const StreamHandle> =
                std::collections::HashSet::new();
            fifo.iter()
                .filter(|handle| seen.insert(Arc::as_ptr(handle)))
                .cloned()
                .collect()
        };
        for handle in &candidates {
            self.ring_release_idle_one(handle, cutoff);
        }
    }

    /// Re-verify and atomically drain one idle candidate under `handle.ring -> ring_fifo`.
    pub(super) fn ring_release_idle_one(&self, handle: &Arc<StreamHandle>, cutoff: u64) {
        let Ok(mut ring) = handle.ring.lock() else {
            return;
        };
        let batches = {
            let Ok(mut fifo) = self.ring_fifo.lock() else {
                return;
            };
            let n = fifo.count(handle);
            if handle.last_touch_ms.load(Ordering::Relaxed) > cutoff
                || Arc::strong_count(handle) != n + 2
            {
                return;
            }
            fifo.retain(|h| !Arc::ptr_eq(h, handle));
            n
        };
        self.ring_drain_locked(&mut ring, batches);
    }

    /// Give up the oldest batch whose handle only the ring and the resident map hold, of the few
    /// oldest, for a load that found the map past its cap (`resident::evict`): its handle.
    pub(super) fn ring_release_one(&self) -> Option<Arc<StreamHandle>> {
        let handle = self.ring_fifo.lock().ok()?.peek_unheld()?;
        let mut ring = handle.ring.lock().ok()?;
        let popped = {
            let mut fifo = self.ring_fifo.lock().ok()?;
            fifo.pop_unheld_clone(&handle)
        };
        if !popped {
            return None;
        }
        self.ring_drain_locked(&mut ring, 1);
        drop(ring);
        Some(handle)
    }

    /// Release every tail-ring batch held for `hash` when its stream is purged
    /// (`forget_stream`, `W-5`), so evicting its handle from `ResidentMap`
    /// never leaves batches pinned in `ring_fifo` on write-idle shards.
    pub(super) fn ring_forget(&self, hash: &[u8; 16]) {
        let handle = {
            let Ok(fifo) = self.ring_fifo.lock() else {
                return;
            };
            fifo.iter().find(|h| &h.hash == hash).cloned()
        };
        let Some(handle) = handle else {
            return;
        };
        let Ok(mut ring) = handle.ring.lock() else {
            return;
        };
        let batches = {
            let Ok(mut fifo) = self.ring_fifo.lock() else {
                return;
            };
            let n = fifo.count(&handle);
            fifo.retain(|h| !Arc::ptr_eq(h, &handle));
            n
        };
        self.ring_drain_locked(&mut ring, batches);
    }

    /// Release every tail-ring batch and return the FIFO and per-stream deques
    /// to the allocator (called after `'T'` is flushed on a retiring split
    /// parent, so no commit can publish again). Never holds `ring_fifo` and
    /// `handle.ring` together.
    pub(super) fn clear_tail_ring(&self) {
        let entries = {
            let Ok(mut fifo) = self.ring_fifo.lock() else {
                return;
            };
            fifo.take_all()
        };
        for handle in entries {
            handle.ring_pins.fetch_sub(1, Ordering::Relaxed);
            if let Ok(mut ring) = handle.ring.lock() {
                let batches = ring.batches.len();
                self.ring_drain_locked(&mut ring, batches);
                ring.batches = VecDeque::new();
            }
        }
    }

    /// Drop the `batches` oldest batches of an already-locked `TailRing`,
    /// whose FIFO entries were just removed under the same `handle.ring` lock.
    fn ring_drain_locked(&self, ring: &mut TailRing, batches: usize) {
        let oldest = batches.min(ring.batches.len());
        let bytes: usize = ring.batches.drain(..oldest).map(|batch| batch.bytes).sum();
        ring.bytes -= bytes;
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        self.ring_budget.fetch_add(bytes, Ordering::Relaxed);
        let oldest = u64::try_from(oldest).unwrap_or(u64::MAX);
        self.ring_evicted.fetch_add(oldest, Ordering::Relaxed);
    }

    /// Record the ring's resident bytes once the budget reads `after`.
    fn note_ring_peak(&self, after: i64) {
        let resident = u64::try_from((self.ring_cfg_bytes as i64 - after).max(0)).unwrap_or(0);
        self.ring_peak_bytes.fetch_max(resident, Ordering::Relaxed);
    }

    /// The FIFO holds more batches than the shard keeps resident handles
    /// (`handle_max_resident`, 0 unbounded). Each entry pins its stream's
    /// handle, and a pinned handle is never evicted, so the ring may pin at
    /// most that many. A count, so a poisoned FIFO is still counted.
    fn ring_over_cap(&self) -> bool {
        self.handle_max_resident != 0
            && self
                .ring_fifo
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len()
                > self.handle_max_resident
    }

    pub(crate) fn ring_resident_bytes(&self) -> u64 {
        u64::try_from(
            (self.ring_cfg_bytes as i64 - self.ring_budget.load(Ordering::Relaxed)).max(0),
        )
        .unwrap_or(0)
    }

    /// Serve `scan` from the stream's ring if the ring covers its start.
    /// Returns None when it does not (the caller falls back to the canonical
    /// scan). Mirrors the DB path's contract exactly: stop at `max_bytes`,
    /// end at `to`, last_offset is the consumed progress.
    ///
    /// #272: with a `selector` this is the ring read for FILTERED durable
    /// reads. The hub pump (and any keyed tail chaser) reads one routing-key
    /// lane; scanning the covered range once, decoding only frame HEADERS
    /// (payloads stay encrypted) and keeping the frames whose routing key
    /// matches lets keyed readers never rescan match-free ranges, because the
    /// CONSUMED offset covers non-matching frames too. The stored-byte budget
    /// also charges filtered misses; truncation reports the last scanned
    /// offset at the cut. Selection affects the returned frames only; every
    /// inspected row contributes to the coverage witness.
    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::ring_read; a poisoned ring or tail state may hold a half-published batch or frontier; recovering it could serve frames that were never made durable"
    )]
    pub(crate) fn ring_read(
        &self,
        handle: &StreamHandle,
        scan: RingScan,
        selector: Option<&str>,
    ) -> Option<FrameReadResult> {
        let RingScan {
            from: scan_from,
            to: scan_to,
            max_bytes,
        } = scan;
        if !self.ring_enabled
            || handle.owner.as_ptr() != Arc::as_ptr(&self.db)
            || scan_from >= scan_to
            || scan_to > handle.state.lock().unwrap().durable.next
        {
            return None;
        }
        let ring = handle.ring.lock().unwrap();
        let (Some(floor), Some(ceil)) = (ring.floor(), ring.ceil()) else {
            self.ring_misses.fetch_add(1, Ordering::Relaxed);
            self.ring_miss_empty.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        if scan_from < floor || scan_to > ceil {
            self.ring_misses.fetch_add(1, Ordering::Relaxed);
            if scan_from < floor {
                self.ring_miss_below_floor.fetch_add(1, Ordering::Relaxed);
            }
            if scan_to > ceil {
                self.ring_miss_above_ceil.fetch_add(1, Ordering::Relaxed);
            }
            return None;
        }
        let (out, _) = ring.serve(scan_from, scan_to, max_bytes, selector)?;
        Some(self.ring_hit(out))
    }

    /// Records a served window in the hit counter.
    fn ring_hit(&self, out: FrameReadResult) -> FrameReadResult {
        self.ring_hits.fetch_add(1, Ordering::Relaxed);
        out
    }
}

impl TailRing {
    /// The window `[from, to)` up to `max_bytes` of stored page bytes from
    /// the ring's pages, each admitted again and sliced to the window, and
    /// the offset after the last inspected record. None when the pages are
    /// not dense from `from` or one fails admission: the caller then scans
    /// the store. The page that reaches `max_bytes` is kept.
    fn serve(
        &self,
        from: u64,
        to: u64,
        max_bytes: usize,
        selector: Option<&str>,
    ) -> Option<(FrameReadResult, u64)> {
        let mut out = FrameReadResult::default();
        let mut total = 0usize;
        let mut expected = from;
        // Batches are contiguous and ordered, so the window is the covering
        // batches' pages from the one holding `from` up to the end.
        let pages = self
            .batches
            .iter()
            .filter(|b| b.next > from)
            .take_while(|b| b.first < to)
            .flat_map(|b| b.frames.iter())
            .filter(|(last, _)| *last >= from);
        for (last, raw) in pages {
            let page = CheckedPage::admit(raw.clone(), *last).ok()?;
            let Some(slice) = record::PageSlice::clip(page, from, to) else {
                break;
            };
            // Floor/ceiling alone cannot prove density after eviction or
            // malformed cached batch metadata. Every inspected page counts,
            // including filtered misses and a byte-limited final page.
            if slice.first() != expected {
                return None;
            }
            expected = slice.last().checked_add(1)?;
            total = total.saturating_add(slice.stored_len());
            // Consumed progress covers NON-matching pages too.
            out.last_offset = Some(slice.last());
            if selector.is_none_or(|key| key == slice.page().routing_key()) {
                out.frames.push(slice);
            }
            if total >= max_bytes {
                return Some((out, expected));
            }
        }
        (expected == to).then_some((out, expected))
    }
}
