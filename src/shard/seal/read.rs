//! A stream's reads in layout 6 (DESIGN-6A §2.4).
//!
//! A handle's unsealed pages start at its applied boundary
//! (`StreamState::pending`); every offset below it is sealed, and its seal
//! published the chunks in the directory before the boundary moved
//! (`seal::steps`, step 5), so a read never meets a hole between the two
//! and needs no race check. A window `[from, to)` is served:
//! 1. below the boundary, from the ring when it holds the whole sealed
//!    part, else from the segment objects: the chunks of the in-memory
//!    directory and of the runs the fold wrote to run-index objects, found
//!    by the stream's locator rows, which hold the small ones themselves
//!    (`spill::postings::catalog`), tiled from the one holding `from`
//!    (`spill::runindex::tiling`: the holder with the largest last offset, so
//!    a cleaner's joined chunk wins), one ranged GET per
//!    chunk (from the last anchor at or before the offset due to the first
//!    anchor past the window or the byte budget) unless the chunk cache
//!    holds its bytes (`PlanCache`), at most `MAX_IN_FLIGHT` at
//!    once, every page admitted, tiled and clipped. A keyed read skips a
//!    dense run its bloom excludes and a chunk its key summary excludes
//!    without a GET (their offsets still count as consumed), and filters a
//!    fetched chunk's pages by their clear headers;
//! 2. from the boundary on, from the handle's unsealed pages in memory, up
//!    to the read's visibility (a durable read never sees a page past the
//!    durable frontier).
//!
//! A 404 for an object whose chunk the directory holds is retryable (the
//! directory names only objects whose PUT finished); a chunk that fails its
//! checks is corruption. A window offset no chunk holds below the boundary
//! ends the read short (an honest partial, never consumed).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{self, StreamExt};
use object_store::ObjectStoreExt;

use super::SealCounters;
use crate::crypto_page::{CheckedPage, page_extent};
use crate::shard::record::{FrameReadResult, PageSlice, RangeReadError, RecordCorruption};
use crate::shard::{Deliver, RingScan, ShardEngine, StreamHandle};
use crate::spill::cache::{CHUNK_CACHE_MAX_ITEM, chunk_cache};
use crate::spill::directory::{DirEntry, Directory};
use crate::spill::object::{self, CHUNK_CRC_LEN, CHUNK_HEADER_LEN, DIR_ENTRY_LEN};
use crate::spill::pending::PendingPage;
use crate::spill::postings::catalog::{self, Locator};
use crate::spill::runindex::tiling::{Span, tile};

mod keyed;
#[cfg(test)]
mod plan_tests;

/// The most ranged GETs one read has in flight.
const MAX_IN_FLIGHT: usize = 8;
/// The most chunks one read fetches (a stream sealed in one-page chunks
/// would otherwise turn a wide window into thousands of GETs).
const MAX_CHUNKS_PER_READ: usize = 256;
/// The most chunks one keyed read looks at, skipped ones included.
const MAX_CHUNKS_LOOKED_AT: usize = 4096;
/// Attempts per GET on a transient store error (not on a 404).
const GET_ATTEMPTS: u32 = 3;

/// One planned ranged GET: bytes `[start, end)` of a chunk (from its
/// header), whose first page starts at offset `first` and whose pages end
/// just before offset `next`.
#[derive(Clone, Debug)]
struct Plan {
    entry: DirEntry,
    start: u32,
    end: u32,
    cache: PlanCache,
    first: u64,
    next: u64,
}

/// What a plan's bytes are, which says where in the chunk cache they are kept
/// and looked for. The cache's keys carry no length, so each kind of entry has
/// offsets of its own: one offset never has two lengths.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PlanCache {
    /// The whole chunk, header and CRC included, kept at its offset.
    Whole,
    /// Pages from the first or an anchor to an anchor or the last, kept as the
    /// chunk's anchor spans they cover (`Plan::anchor_spans`), each at its
    /// first page's offset, which is past the chunk's header.
    AnchorAligned,
    /// One page, kept at its offset and `PAGE_SLICE_TAG`: an anchor's first
    /// page starts where its span does.
    SinglePage,
}

/// Added to a single page's offset in the chunk cache: no object reaches it.
const PAGE_SLICE_TAG: u64 = 1 << 63;

/// One step of a sealed read.
enum Step {
    Fetch(Plan),
    /// A chunk the key summary excludes, consumed through this offset.
    Skip(u64),
}

/// One part of a read: what it served, and whether it reached its end.
struct Part {
    out: FrameReadResult,
    /// Stored bytes of every page inspected, served or not.
    inspected: usize,
    reached: bool,
}

impl Part {
    fn new() -> Self {
        Self {
            out: FrameReadResult::default(),
            inspected: 0,
            reached: false,
        }
    }

    /// Take `slice` (inspected; served when it matches `key_filter`);
    /// whether the budget is spent.
    fn take(&mut self, slice: PageSlice, key_filter: Option<&str>, max_bytes: usize) -> bool {
        self.inspected = self.inspected.saturating_add(slice.stored_len());
        self.out.last_offset = Some(slice.last());
        if key_filter.is_none_or(|key| key == slice.page().routing_key()) {
            self.out.frames.push(slice);
        }
        self.inspected >= max_bytes
    }
}

impl Part {
    /// Take the pages of one fetched chunk from `due` on, clipped to the
    /// window; whether the budget is spent (`reached` then set).
    fn take_pages(
        &mut self,
        pages: Vec<CheckedPage>,
        due: &mut u64,
        scan: RingScan,
        key_filter: Option<&str>,
    ) -> bool {
        for page in pages {
            let Some(slice) = PageSlice::clip(page, *due, scan.to) else {
                continue;
            };
            *due = slice.last().saturating_add(1);
            if self.take(slice, key_filter, scan.max_bytes) {
                self.reached = *due >= scan.to;
                return true;
            }
        }
        false
    }
}

impl ShardEngine {
    /// `window` of `handle`'s stream as a read at `deliver` sees it, at most
    /// `max_bytes` of stored pages inspected (the page that reaches them is
    /// kept, so the first page always fits). A page of another routing key
    /// than `key_filter` is inspected and not served; its records still
    /// count as consumed progress (`last_offset`).
    #[expect(
        clippy::unwrap_used,
        reason = "ShardEngine::read_stream_window; a poisoned stream state may hold a half-advanced boundary; recovering it could serve frames past a boundary that was never committed, whereas panicking fails this read, which then serves nothing instead of frames no commit backs"
    )]
    pub(crate) async fn read_stream_window(
        &self,
        handle: &StreamHandle,
        window: RingScan,
        key_filter: Option<&str>,
        deliver: Deliver,
    ) -> Result<FrameReadResult, RangeReadError> {
        self.refuse_closed_read(handle).await?;
        // The boundary and the unsealed pages above it are read under one
        // lock: a seal that commits after it drops pages from memory, but
        // only pages its directory entries already cover (TLA-018-F4).
        let (sealed_below, to, unsealed) = {
            let st = handle.state.lock().unwrap();
            let end = match deliver {
                Deliver::Durable => st.durable.next,
                Deliver::Applied => st.applied.next.max(st.durable.next),
            };
            let to = window.to.min(end);
            let start = window.from.max(st.applied.absorbed);
            let pages = unsealed_pages(&st.pending, start, to, window.max_bytes);
            (st.applied.absorbed, to, pages)
        };
        #[cfg(test)]
        self.layout.seal.before_window_read().await;
        let mut from = window.from;
        if from >= to {
            return Ok(FrameReadResult::default());
        }
        let mut part = Part::new();
        if from < sealed_below {
            let upto = to.min(sealed_below);
            let scan = RingScan {
                from,
                to: upto,
                max_bytes: window.max_bytes,
            };
            part = match self.ring_read(handle, scan, key_filter) {
                Some(hit) => Part {
                    inspected: hit.frames.iter().map(PageSlice::stored_len).sum(),
                    reached: hit.last_offset.and_then(|l| l.checked_add(1)) == Some(upto),
                    out: hit,
                },
                None => self.read_sealed(handle.hash, scan, key_filter).await?,
            };
            if !part.reached || part.inspected >= window.max_bytes {
                return Ok(part.out);
            }
            from = upto;
        }
        // An empty rest (the window ends at the boundary) reads nothing.
        let rest = RingScan {
            from,
            to,
            max_bytes: window.max_bytes,
        };
        read_unsealed(&unsealed, &mut part, rest, key_filter)?;
        Ok(part.out)
    }

    /// A closed engine serves nothing from memory: the read meets the
    /// store's close, as a store read would (a parked live session learns
    /// of a fence that way).
    async fn refuse_closed_read(&self, handle: &StreamHandle) -> Result<(), RangeReadError> {
        if !self.is_closed() && handle.owner.as_ptr() == Arc::as_ptr(&self.db) {
            return Ok(());
        }
        self.db.get(crate::shard::tail_key(&handle.hash)).await?;
        Err(RangeReadError::Store(slatedb::Error::unavailable(
            "the shard engine closed; retry".into(),
        )))
    }

    /// Step 1 from the segment objects.
    async fn read_sealed(
        &self,
        hash: [u8; 16],
        scan: RingScan,
        key_filter: Option<&str>,
    ) -> Result<Part, RangeReadError> {
        let sp = &self.layout.seal;
        self.seal_ready()
            .await
            .map_err(|e| RangeReadError::Store(slatedb::Error::unavailable(e.to_string())))?;
        sp.counters.sealed_reads.fetch_add(1, Ordering::Relaxed);
        // Every object this read may fetch stays stored until it ends.
        let _pin = self.gc_state().pin();
        let steps = if let Some(key) = key_filter {
            self.keyed_steps(hash, scan, key).await?
        } else {
            let candidates = self.sealed_candidates(hash, scan).await?;
            let (steps, gap) = plan_steps(&sp.counters, &candidates.list, scan, None);
            self.refuse_index_gap(hash, gap, candidates.complete)?;
            steps
        };
        if steps.is_empty() && scan.max_bytes != 0 {
            // A seal publishes its chunks before its commit moves the
            // boundary, and the open rebuilds them before any read: a window
            // below the boundary that no chunk covers lost them (#213).
            return Err(RecordCorruption::Missing {
                due: scan.from,
                to: scan.to,
            }
            .into());
        }
        let steps = within_read_memory(steps).await?;
        let retries = key_filter.map(|_| {
            let planned = steps.iter().filter(|s| matches!(s, Step::Fetch(_))).count();
            AtomicUsize::new(keyed::MAX_DATA.saturating_sub(planned))
        });
        let gets: Vec<_> = steps
            .iter()
            .filter_map(|step| match step {
                Step::Fetch(plan) => Some(self.fetch_chunk(plan, retries.as_ref())),
                Step::Skip(_) => None,
            })
            .collect();
        let mut bodies = stream::iter(gets).buffered(MAX_IN_FLIGHT);
        let mut part = Part::new();
        let mut due = scan.from;
        let mut spent = false;
        for step in &steps {
            let plan = match step {
                Step::Skip(through) => {
                    part.out.last_offset = Some(*through);
                    due = through.saturating_add(1);
                    continue;
                }
                Step::Fetch(plan) => plan,
            };
            let Some(body) = bodies.next().await else {
                break;
            };
            let body = body?;
            let served_before = part.out.frames.len();
            let pages = admit_plan(hash, plan, &body)?;
            if part.take_pages(pages, &mut due, scan, key_filter) {
                spent = true;
                break;
            }
            if key_filter.is_some() && part.out.frames.len() == served_before {
                sp.counters.summary_misses.fetch_add(1, Ordering::Relaxed);
            }
        }
        if !spent {
            part.reached = due >= scan.to;
        }
        Ok(part)
    }

    /// Tests: the chunks a sealed read of `scan` would fetch, by their
    /// offsets.
    #[cfg(test)]
    pub(crate) async fn sealed_picks(
        &self,
        hash: [u8; 16],
        scan: RingScan,
    ) -> Result<Vec<Span>, RangeReadError> {
        let _pin = self.gc_state().pin();
        let candidates = self.sealed_candidates(hash, scan).await?.list;
        let spans: Vec<Span> = candidates.iter().map(Candidate::span).collect();
        let picks = tile(&spans, scan.from, scan.to, MAX_CHUNKS_LOOKED_AT);
        Ok(picks.into_iter().map(|i| spans[i]).collect())
    }

    /// The chunks that may serve an unkeyed read of `scan`: the directory's
    /// (taken first), then each run of the stream its locator rows name (read
    /// after: a fold writes its runs' locators before it removes the entries it
    /// folded, so no chunk is in neither). Runs are fetched in offset order
    /// while they start within the reach of the chunks so far, so every
    /// chunk holding an offset the read serves is a candidate (a cleaner's
    /// copy supersedes the chunks it copied, which the collector may have
    /// deleted). The directory alone serves when it tiles the window: an
    /// original's `'K'` row is older than its copy's, so it is never folded
    /// later.
    async fn sealed_candidates(
        &self,
        hash: [u8; 16],
        scan: RingScan,
    ) -> Result<Candidates, RangeReadError> {
        let entries = {
            let directory = self
                .layout
                .seal
                .directory
                .read()
                .map_err(|_| sealed_corrupt("the seal directory's lock is poisoned"))?;
            directory_window(&directory, &hash, scan.from, MAX_CHUNKS_LOOKED_AT)
        };
        let mut candidates: Vec<Candidate> = entries.into_iter().map(Candidate::Chunk).collect();
        candidates.sort_by_key(|c| c.span().first);
        if Reach::of(&candidates, scan).done(scan) {
            return Ok(Candidates {
                list: candidates,
                complete: false,
            });
        }
        // Every run starting within the reach so far is fetched, even once
        // the chunks found tile the window: a later object may hold a
        // cleaner's copy that supersedes them, whose originals' objects the
        // collector may have deleted (`seal::gc::clean`).
        for run in self.located_runs(hash, scan).await? {
            candidates.sort_by_key(|c| c.span().first);
            if run.entry.first > Reach::of(&candidates, scan).end {
                break;
            }
            let entries = self.fetch_located_run(&run, || true).await?;
            let held = entries.iter().filter(|e| e.last >= scan.from).cloned();
            candidates.extend(held.map(Candidate::Chunk));
        }
        candidates.sort_by_key(|c| c.span().first);
        Ok(Candidates {
            list: candidates,
            complete: true,
        })
    }

    /// The stream's folded runs that hold an offset of the window, by first
    /// offset: one locator row a run, whichever of the shard's run-index
    /// objects it is in (at most one a live object). The row holds what the
    /// object's footer says of the run, so no footer, which holds every stream
    /// of the shard, is fetched to find it.
    pub(super) async fn located_runs(
        &self,
        hash: [u8; 16],
        scan: RingScan,
    ) -> Result<Vec<Locator>, RangeReadError> {
        let prefix = catalog::prefix(&hash);
        // A row's key starts with its run's last offset.
        let from = scan.from.to_be_bytes();
        // Every page past the directory's reach scans its stream's locators again.
        let options = crate::native_queue::scan_options();
        let mut rows = self
            .db
            .scan_prefix_with_options(prefix.as_slice(), from.as_slice().., &options)
            .await?;
        let mut runs = Vec::new();
        while let Some(row) = rows.next().await? {
            let run = catalog::decode(hash, &row.key, &row.value)
                .ok_or_else(|| sealed_corrupt("locator"))?;
            if run.entry.first < scan.to {
                runs.push(run);
            }
        }
        runs.sort_by_key(|run| (run.entry.first, run.entry.last, run.id));
        Ok(runs)
    }

    /// A gap below the boundary where every index source was consulted,
    /// on a shard whose open or fold skipped a directory or pointer row
    /// that does not decode: the gap may be that row's chunks, so the read
    /// answers corruption instead of a short answer (edge #222).
    fn refuse_index_gap(
        &self,
        hash: [u8; 16],
        gap: Option<u64>,
        complete: bool,
    ) -> Result<(), RangeReadError> {
        let skipped = self
            .layout
            .seal
            .fold
            .counters
            .corrupt_index_rows
            .load(Ordering::Relaxed);
        match gap {
            Some(at) if complete && skipped > 0 => Err(sealed_corrupt(&format!(
                "offset {at} of {} is in no chunk the index holds, and {skipped} index rows of the shard did not decode",
                crate::crypto::hex(&hash[..4])
            ))),
            _ => Ok(()),
        }
    }

    /// A plan's bytes: from the chunk cache when it holds them, else one
    /// ranged GET, whose bytes the cache then keeps.
    async fn fetch_chunk(
        &self,
        plan: &Plan,
        retries: Option<&AtomicUsize>,
    ) -> Result<Bytes, RangeReadError> {
        let sp = &self.layout.seal;
        let path =
            crate::spill::object_path(&self.object_root(plan.entry.object.home), plan.entry.object);
        let key = sp.fold.cache_scope.key(&path);
        if let Some(body) = plan.cached(&key) {
            sp.counters.chunk_cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(body);
        }
        let body = self.get_chunk(plan, retries).await?;
        plan.keep(&key, &body);
        Ok(body)
    }

    /// One ranged GET, retried on a transient error; a 404 is retryable for
    /// the caller (the directory holds the chunk).
    async fn get_chunk(
        &self,
        plan: &Plan,
        retries: Option<&AtomicUsize>,
    ) -> Result<Bytes, RangeReadError> {
        let sp = &self.layout.seal;
        let path =
            crate::spill::object_path(&self.object_root(plan.entry.object.home), plan.entry.object);
        let path = object_store::path::Path::from(path);
        let at = plan.entry.chunk_off;
        let range = at + u64::from(plan.start)..at + u64::from(plan.end);
        #[cfg(test)]
        sp.before_get().await;
        let mut attempt = 0;
        loop {
            attempt += 1;
            sp.counters.sealed_gets.fetch_add(1, Ordering::Relaxed);
            #[cfg(test)]
            sp.hooks
                .get_bytes
                .fetch_add(range.end - range.start, Ordering::Relaxed);
            match self.data_store.get_range(&path, range.clone()).await {
                Ok(body) if body.len() as u64 == range.end - range.start => return Ok(body),
                Ok(body) => {
                    return Err(sealed_corrupt(&format!(
                        "{path}: GET {range:?} returned {} B",
                        body.len()
                    )));
                }
                Err(object_store::Error::NotFound { .. }) => {
                    return Err(RangeReadError::Store(slatedb::Error::unavailable(format!(
                        "sealed object {path} not found while the directory holds [{}, {}]",
                        plan.entry.first, plan.entry.last
                    ))));
                }
                Err(e) if attempt < GET_ATTEMPTS && retries.is_none_or(reserve_retry) => {
                    tracing::debug!("sealed-range GET {path} {range:?} failed, retrying: {e}");
                    tokio::time::sleep(Duration::from_millis(5 << attempt)).await;
                }
                Err(e) => {
                    return Err(RangeReadError::Store(slatedb::Error::unavailable(format!(
                        "sealed-range GET {path} {range:?}: {e}"
                    ))));
                }
            }
        }
    }
}

fn reserve_retry(left: &AtomicUsize) -> bool {
    left.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
        .is_ok()
}

impl Plan {
    /// The bytes of its chunk the plan fetches: its end less its start.
    fn len(&self) -> u64 {
        u64::from(self.end - self.start)
    }

    /// The ranged GET of `entry`'s chunk for a read due at `due`: from the
    /// last anchor at or before `due` (or the first page) to the first
    /// anchor past it that starts at or after `upto` or `budget` page bytes
    /// on (or the chunk's end). The whole chunk, header and CRC included,
    /// when that is every page. None for an entry whose sizes cannot hold
    /// its pages.
    fn of(entry: DirEntry, due: u64, upto: u64, budget: u64) -> Option<Self> {
        let (region, pages_end) = page_region(&entry)?;
        let (page, first, start) = entry
            .start_for(due)
            .map_or((0, entry.first, region), |a| (a.page, a.offset, a.byte));
        // An anchor at or before the start holds offsets below `upto` and no
        // bytes past `start`, so it never ends the plan (the budget is
        // never zero here).
        let end_anchor = entry
            .anchors
            .iter()
            .find(|a| a.offset >= upto || u64::from(a.byte.saturating_sub(start)) >= budget);
        let (end, next) = end_anchor.map_or((pages_end, entry.last + 1), |a| (a.byte, a.offset));
        let (start, end, cache) = if page == 0 && end_anchor.is_none() {
            (0, entry.chunk_len, PlanCache::Whole)
        } else {
            (start, end, PlanCache::AnchorAligned)
        };
        Some(Self {
            entry,
            start,
            end,
            cache,
            first,
            next,
        })
    }

    /// The chunk's anchor spans that hold a byte of the plan's, in order: a
    /// span is the pages from the first or an anchor up to the next anchor or
    /// the last page's end, so whoever plans it, its offset has one length.
    fn anchor_spans(&self) -> Vec<(u32, u32)> {
        let Some((region, pages_end)) = page_region(&self.entry) else {
            return Vec::new();
        };
        let anchors = self.entry.anchors.iter().map(|a| a.byte);
        let starts = std::iter::once(region).chain(anchors.clone());
        starts
            .zip(anchors.chain([pages_end]))
            .filter(|&(from, to)| from < self.end && to > self.start)
            .collect()
    }

    /// Where the chunk cache keeps the plan's page alone.
    fn page_slice(&self) -> u64 {
        PAGE_SLICE_TAG + self.entry.chunk_off + u64::from(self.start)
    }

    /// The plan's bytes, if the chunk cache holds them under `key`: in the
    /// whole chunk, as the page they are, or in the anchor spans they lie in.
    fn cached(&self, key: &str) -> Option<Bytes> {
        let at = self.entry.chunk_off;
        let held = |offset, len| {
            let held = chunk_cache().get(key, offset)?;
            (held.len() == len as usize).then_some(held)
        };
        let part = |held: &Bytes, from: u32, to: u32| {
            let range = from as usize..to as usize;
            held.get(range.clone()).map(|_| held.slice(range))
        };
        if let Some(chunk) = held(at, self.entry.chunk_len) {
            return part(&chunk, self.start, self.end);
        }
        match self.cache {
            PlanCache::Whole => return None,
            PlanCache::SinglePage => {
                if let Some(page) = held(self.page_slice(), self.end - self.start) {
                    return Some(page);
                }
            }
            PlanCache::AnchorAligned => {}
        }
        let mut parts = Vec::new();
        for (from, to) in self.anchor_spans() {
            let span = held(at + u64::from(from), to - from)?;
            let (from, to) = (self.start.max(from) - from, self.end.min(to) - from);
            parts.push(part(&span, from, to)?);
        }
        match &parts[..] {
            [] => None,
            [part] => Some(part.clone()),
            parts => Some(parts.concat().into()),
        }
    }

    /// Keep `body`, the plan's bytes as the store sent them, in the chunk cache
    /// under `key`. Each entry is a copy of its own: the body is a slice of the
    /// connection's read buffer, and a span of the whole GET's, which an entry
    /// would pin.
    fn keep(&self, key: &str, body: &Bytes) {
        let keep = |offset: u64, bytes: Option<&[u8]>| {
            if let Some(bytes) = bytes
                && bytes.len() as u64 <= CHUNK_CACHE_MAX_ITEM
            {
                let owned = Bytes::copy_from_slice(bytes);
                chunk_cache().insert(key, offset, owned, bytes.len() as u64);
            }
        };
        let at = self.entry.chunk_off;
        match self.cache {
            PlanCache::Whole => keep(at, Some(body)),
            PlanCache::SinglePage => keep(self.page_slice(), Some(body)),
            PlanCache::AnchorAligned => {
                for (from, to) in self.anchor_spans() {
                    let range = (from - self.start) as usize..(to - self.start) as usize;
                    keep(at + u64::from(from), body.get(range));
                }
            }
        }
    }
}

/// The bytes of `entry`'s chunk its pages take: past the header and the page
/// directory, before the CRC. None for an entry whose sizes cannot hold them.
fn page_region(entry: &DirEntry) -> Option<(u32, u32)> {
    let region = CHUNK_HEADER_LEN + DIR_ENTRY_LEN * entry.page_count as usize;
    let region = u32::try_from(region).ok()?;
    let crc = u32::try_from(CHUNK_CRC_LEN).ok()?;
    let end = entry.chunk_len.checked_sub(crc)?;
    (end >= region).then_some((region, end))
}

/// At most `max` of the directory's `entries` (ordered by last offset, then
/// object), cut only between two last offsets: a cut inside a group of one
/// last offset could keep a chunk and drop its newer copy (a cleaner's,
/// `seal::gc::clean`), whose original's object is released.
/// The directory's entries of `hash` from `from`: at most `max`, read one
/// past it so a cut never splits a group of one last offset.
fn directory_window(dir: &Directory, hash: &[u8; 16], from: u64, max: usize) -> Vec<DirEntry> {
    whole_last_groups(dir.from(hash, from, max + 1), max)
}

fn whole_last_groups(mut entries: Vec<DirEntry>, max: usize) -> Vec<DirEntry> {
    if let Some(cut) = entries.get(max).map(|e| e.last) {
        entries.truncate(max);
        while entries.last().is_some_and(|e| e.last == cut) {
            entries.pop();
        }
    }
    entries
}

/// One chunk a sealed read may fetch, or a dense run of chunks a keyed
/// read's run bloom excludes (its offsets consumed without a GET).
#[derive(Clone, Debug)]
enum Candidate {
    Chunk(DirEntry),
    Skip(Span),
}

impl Candidate {
    fn span(&self) -> Span {
        match self {
            Self::Chunk(e) => crate::shard::seal::fold::span_of(e),
            Self::Skip(span) => *span,
        }
    }
}

/// A sealed read's candidates, and whether every index source that could
/// hold an offset of the window up to the first gap was consulted.
struct Candidates {
    list: Vec<Candidate>,
    complete: bool,
}

/// How far the candidates so far tile a window.
struct Reach {
    end: u64,
    picks: usize,
    bytes: u64,
}

impl Reach {
    fn of(candidates: &[Candidate], scan: RingScan) -> Self {
        let spans: Vec<Span> = candidates.iter().map(Candidate::span).collect();
        let picks = tile(&spans, scan.from, scan.to, MAX_CHUNKS_PER_READ);
        let end = picks
            .last()
            .and_then(|&i| spans.get(i))
            .map_or(scan.from, |s| s.last.saturating_add(1));
        let bytes = picks
            .iter()
            .filter_map(|&i| match candidates.get(i) {
                Some(Candidate::Chunk(e)) => Some(u64::from(e.chunk_len)),
                _ => None,
            })
            .sum();
        Self {
            end,
            picks: picks.len(),
            bytes,
        }
    }

    fn done(&self, scan: RingScan) -> bool {
        self.end >= scan.to
            || self.picks >= MAX_CHUNKS_PER_READ
            || self.bytes >= scan.max_bytes as u64
    }
}

/// The read's first chunk of `bytes` claimed, waiting for room as admission
/// does; refused, the read fails as the store being unavailable.
async fn first_chunk_claimed(bytes: u64) -> Result<(), RangeReadError> {
    let fetched = crate::admission::read_memory::Claim::Fetched;
    if crate::admission::park::claim_read_until(fetched, bytes).await {
        return Ok(());
    }
    Err(RangeReadError::Store(slatedb::Error::unavailable(
        "no read memory for the read's first chunk; retry".into(),
    )))
}

/// The steps whose stored chunks the served request's read memory covers
/// while it fetches them: each chunk is claimed before its GET. The first
/// waits for its room as admission does (`admission::park::claim_read_until`)
/// and, refused, fails the read as the store being unavailable, which the
/// request answers with the refusal (503 `read_memory_busy` or 429
/// `container_memory_pressure`); every later chunk is claimed without waiting
/// (`claim_read`) and the plan ends before the first the hold cannot grow
/// to cover, so the page ends there (tuning P1 item 2, edge #240). The
/// decoded page is claimed again as it is admitted (`application::read_decode`).
async fn within_read_memory(steps: Vec<Step>) -> Result<Vec<Step>, RangeReadError> {
    use crate::admission::read_memory::Claim;
    let mut first = true;
    let mut kept = Vec::with_capacity(steps.len());
    for step in steps {
        if let Step::Fetch(plan) = &step {
            let bytes = plan.len();
            if first {
                first_chunk_claimed(bytes).await?;
                first = false;
            } else if !crate::admission::park::claim_read(Claim::Fetched, bytes, false) {
                break;
            }
        }
        kept.push(step);
    }
    Ok(kept)
}

/// The read's steps over the candidates (sorted by first offset), in the
/// order `tiling::tile` picks them from `scan.from`: a keyed read skips a
/// chunk its key summary excludes (its offsets consumed, without a GET),
/// every other chunk is fetched. The plan stops at the window's end, the
/// byte budget, `MAX_CHUNKS_PER_READ` fetches, or an offset no candidate
/// holds (never consumed), which it returns as the gap.
fn plan_steps(
    counters: &SealCounters,
    candidates: &[Candidate],
    scan: RingScan,
    key_filter: Option<&str>,
) -> (Vec<Step>, Option<u64>) {
    let spans: Vec<Span> = candidates.iter().map(Candidate::span).collect();
    let mut steps = Vec::new();
    let (mut due, mut fetches) = (scan.from, 0usize);
    let mut budget = scan.max_bytes as u64;
    let limit = if key_filter.is_some() {
        64
    } else {
        MAX_CHUNKS_PER_READ
    };
    let picks = tile(&spans, scan.from, scan.to, MAX_CHUNKS_LOOKED_AT);
    let tiled = picks.len() < MAX_CHUNKS_LOOKED_AT;
    let mut stopped = false;
    for pick in picks {
        if due >= scan.to || budget == 0 || fetches >= limit {
            stopped = true;
            break;
        }
        let entry = match candidates.get(pick) {
            Some(Candidate::Chunk(entry)) => entry,
            Some(Candidate::Skip(span)) => {
                let through = span.last.min(scan.to - 1);
                due = through.saturating_add(1);
                steps.push(Step::Skip(through));
                continue;
            }
            None => {
                stopped = true;
                break;
            }
        };
        if let Some(key) = key_filter
            && !entry.keys.may_hold(key)
        {
            counters.summary_skips.fetch_add(1, Ordering::Relaxed);
            let through = entry.last.min(scan.to - 1);
            due = through.saturating_add(1);
            steps.push(Step::Skip(through));
            continue;
        }
        let Some(plan) = Plan::of(entry.clone(), due, scan.to, budget) else {
            stopped = true;
            break;
        };
        budget = budget.saturating_sub(u64::from(plan.end - plan.start));
        due = plan.next;
        fetches += 1;
        steps.push(Step::Fetch(plan));
    }
    let gap = (!stopped && tiled && due < scan.to && budget > 0 && fetches < limit).then_some(due);
    (steps, gap)
}

fn sealed_corrupt(what: &str) -> RangeReadError {
    RangeReadError::Store(slatedb::Error::data(format!(
        "sealed range corrupt: {what}"
    )))
}

/// The plan's pages, admitted, in offset order from `plan.first` to just
/// before `plan.next`.
fn admit_plan(
    hash: [u8; 16],
    plan: &Plan,
    body: &Bytes,
) -> Result<Vec<CheckedPage>, RangeReadError> {
    let corrupt = |what: String| {
        sealed_corrupt(&format!(
            "{} chunk [{}, {}] of {:016x}/{:016x}: {what}",
            crate::crypto::hex(&hash[..4]),
            plan.entry.first,
            plan.entry.last,
            plan.entry.object.epoch,
            plan.entry.object.seq
        ))
    };
    let raw: Vec<(u64, Bytes)> = if plan.cache == PlanCache::Whole {
        let chunk = object::decode_chunk(body).map_err(|e| corrupt(format!("{e:?}")))?;
        // The pages are checked against the plan's first and last offsets
        // below; the stream and the page count only here.
        if chunk.hash != hash || chunk.pages.len() != plan.entry.page_count as usize {
            return Err(corrupt(
                "the chunk's header disagrees with its directory entry".into(),
            ));
        }
        chunk.pages
    } else {
        let mut pages = Vec::new();
        let mut at = 0usize;
        while let Some(rest) = body.get(at..).filter(|r| !r.is_empty()) {
            let (len, last) =
                page_extent(rest).map_err(|e| corrupt(format!("page at byte {at}: {e:?}")))?;
            pages.push((last, body.slice(at..at + len)));
            at += len;
        }
        pages
    };
    let mut next = plan.first;
    let mut out = Vec::with_capacity(raw.len());
    for (last, bytes) in raw {
        let page =
            CheckedPage::admit(bytes, last).map_err(|e| corrupt(format!("page {last}: {e:?}")))?;
        if page.first() != next {
            return Err(corrupt(format!(
                "offset {next} due, page [{}, {}]",
                page.first(),
                page.last()
            )));
        }
        next = page.last() + 1;
        out.push(page);
    }
    if next != plan.next {
        return Err(corrupt(format!(
            "pages end before {next}, the plan before {}",
            plan.next
        )));
    }
    Ok(out)
}

/// The unsealed pages holding `[start, to)` from `pending`, oldest first:
/// enough of them to pass `max_bytes` by one page (a read stops there).
pub(super) fn unsealed_pages(
    pending: &crate::spill::pending::PendingPages,
    start: u64,
    to: u64,
    max_bytes: usize,
) -> Vec<PendingPage> {
    let mut out = Vec::new();
    let mut bytes = 0usize;
    for page in pending.from(start) {
        if page.0 >= to || bytes >= max_bytes {
            break;
        }
        bytes = bytes.saturating_add(page.2.len());
        out.push(page.clone());
    }
    out
}

/// Step 2: `[from, to)` from the unsealed pages the read captured with its
/// boundary, appended to `part`. They tile from the boundary, so a page
/// that does not continue the offsets is corruption.
fn read_unsealed(
    pages: &[PendingPage],
    part: &mut Part,
    window: RingScan,
    key_filter: Option<&str>,
) -> Result<(), RangeReadError> {
    let RingScan {
        from,
        to,
        max_bytes,
    } = window;
    let mut due = from;
    for (first, last, raw) in pages.iter().filter(|(_, last, _)| *last >= from) {
        if *first >= to {
            break;
        }
        let page = CheckedPage::admit(raw.clone(), *last).map_err(RecordCorruption::Page)?;
        let Some(slice) = PageSlice::clip(page, from, to) else {
            break;
        };
        if slice.first() != due {
            return Err(RecordCorruption::Misplaced {
                due,
                first: *first,
                last: *last,
            }
            .into());
        }
        due = slice.last().saturating_add(1);
        if part.take(slice, key_filter, max_bytes) {
            return Ok(());
        }
    }
    if due != to {
        return Err(RecordCorruption::Missing { due, to }.into());
    }
    part.reached = true;
    Ok(())
}
