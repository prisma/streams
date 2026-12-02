//! The split's streamed plan (GATE-DECISION-s22-join-2026-11-20 Addenda 132 and 133): each child's
//! counts from the source's sentinel rows and the run-index objects its `'I'` rows name, with no
//! run index held decoded. A stream's live chunks are judged over all of its entries at once
//! (`gc::live_entries`: an equal span in two objects keeps the newer, a consolidated chunk drops
//! the chunks it covers), so the pass goes by stream, not by object: every object's runs are sorted
//! by stream hash, strictly, and its footer names each run's offset and length. The pass reads each
//! object's footer and keeps those boundaries only; it then reads the runs a segment of the hash
//! space at a time, every object's share of the segment by one ranged read (at most `READS` at
//! once, at most `SEGMENT_BYTES` for the segment), and decodes, judges and counts one stream at a
//! time, its entries dropped before the next. Each child is handed its counts at the end.
//!
//! What it computes is `sentinel::child_counts` over the whole run index, child by child (the test
//! oracle, `stream_tests`): the rows and the objects are the same snapshot, and an object is
//! immutable, so a later ranged read reads the same bytes; an object deleted under the pass fails
//! its read, and the split rolls back.

use std::collections::{BTreeMap, BTreeSet};

use object_store::{ObjectStore, ObjectStoreExt};

use crate::keyspace::range::Range;
use crate::keyspace::{EntityHash, SENTINEL, tag};
use crate::spill::directory::{self, DirEntry};
use crate::spill::gc::{self, IndexChunk, Refcount};
use crate::spill::object::ObjectId;
use crate::spill::runindex::format::{self, TRAILER_LEN};
use crate::spill::runindex::{self, Orphans};
use crate::topology::sentinel::{Counts, Released, Row};

/// At most this many ranged reads run at once.
const READS: usize = 16;

/// At most this many bytes of runs, across every object, are read for one segment of the hash
/// space (a stream's runs are never split across two segments, so one stream larger than this
/// reads alone).
const SEGMENT_BYTES: u64 = 8 << 20;

/// What the plan keeps of an index entry: what `live_entries` and `recompute` read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Chunk {
    object: ObjectId,
    chunk_off: u64,
    chunk_len: u32,
    first: u64,
    last: u64,
}

impl From<&DirEntry> for Chunk {
    fn from(e: &DirEntry) -> Self {
        Self {
            object: e.object,
            chunk_off: e.chunk_off,
            chunk_len: e.chunk_len,
            first: e.first,
            last: e.last,
        }
    }
}

impl IndexChunk for Chunk {
    fn object(&self) -> ObjectId {
        self.object
    }
    fn chunk_off(&self) -> u64 {
        self.chunk_off
    }
    fn chunk_len(&self) -> u32 {
        self.chunk_len
    }
    fn first(&self) -> u64 {
        self.first
    }
    fn last(&self) -> u64 {
        self.last
    }
}

/// One run of an object, from its footer: the stream, where the run is, and what its entries must
/// agree with once read.
#[derive(Clone, Copy, Debug)]
struct Run {
    hash: [u8; 16],
    off: u64,
    len: u32,
    entries: u32,
    first: u64,
    last: u64,
    flags: u8,
}

/// One run-index object the rows name: its id, its length, its path, and its runs in hash order.
struct Object {
    id: ObjectId,
    len: u64,
    path: String,
    runs: Vec<Run>,
}

/// The run boundaries of the run-index objects a pass read, by object: what Preparing keeps for
/// the pause (GATE-DECISION-s22-join-2026-11-20 Addendum 135), so the pause reads only the runs of
/// an object Preparing read (an object is immutable), and a new object whole. A run's boundary is
/// its hash, offset, length and footer counts, not its entries: it does not follow a stream's
/// history.
#[derive(Default)]
pub(crate) struct Boundaries(BTreeMap<ObjectId, Object>);

impl Boundaries {
    /// The run-index objects whose boundaries this holds.
    pub(crate) fn objects(&self) -> usize {
        self.0.len()
    }
}

/// What the pass handed the children, and what it held: each child's counts in the order of the
/// ranges, the run-index entries it read, and the most entries it held decoded at once.
pub(crate) struct Streamed {
    pub(crate) counts: Vec<Counts>,
    pub(crate) read: usize,
    pub(crate) peak: usize,
    /// The run-index objects whose trailer and footer this pass read (those it was not handed).
    pub(crate) footers_read: usize,
    pub(crate) boundaries: Boundaries,
}

/// The source's sentinel rows as the pass reads them: the `'K'` entries by stream, the first
/// stream each `'K'` row names, the `'R'` and `'O'` rows, and the objects the `'I'` rows name.
#[derive(Default)]
struct Source {
    directory: BTreeMap<[u8; 16], Vec<Chunk>>,
    first: BTreeMap<ObjectId, [u8; 16]>,
    parent: BTreeMap<ObjectId, Refcount>,
    orphans: BTreeMap<ObjectId, Orphans>,
    pointers: Vec<(ObjectId, u64)>,
}

/// The rows' entries and counts (`child_counts`'s reading of them, once for every child).
fn source(rows: &[Row]) -> Result<Source, String> {
    let mut s = Source::default();
    for (key, value) in rows {
        let corrupt = || format!("a corrupt sentinel row {key:?}");
        match key.get(SENTINEL.len()).copied() {
            Some(tag::DIRECTORY) => {
                let id = directory::parse_object_key(tag::DIRECTORY, key).ok_or_else(corrupt)?;
                let whole = directory::decode_row(id, value).ok_or_else(corrupt)?;
                if let Some((hash, _)) = whole.first() {
                    s.first.entry(id).or_insert(*hash);
                }
                for (hash, entry) in &whole {
                    s.directory
                        .entry(*hash)
                        .or_default()
                        .push(Chunk::from(entry));
                }
            }
            Some(tag::REFCOUNT) => {
                let id = directory::parse_object_key(tag::REFCOUNT, key).ok_or_else(corrupt)?;
                s.parent
                    .insert(id, gc::decode_refcount(value).ok_or_else(corrupt)?);
            }
            Some(tag::ORPHAN) => {
                let id = runindex::parse_sentinel_key(tag::ORPHAN, key).ok_or_else(corrupt)?;
                s.orphans
                    .insert(id, runindex::decode_orphans(value).ok_or_else(corrupt)?);
            }
            Some(tag::POINTER) => {
                let id = runindex::parse_sentinel_key(tag::POINTER, key)
                    .ok_or_else(|| "a corrupt 'I' key".to_string())?;
                let pointer = runindex::decode_pointer(id, value)
                    .ok_or_else(|| format!("a corrupt 'I' row of {id:?}"))?;
                s.pointers.push((id, pointer.len));
            }
            _ => {}
        }
    }
    Ok(s)
}

/// `path`'s bytes in `range`.
async fn read_range(
    store: &dyn ObjectStore,
    path: &str,
    range: std::ops::Range<u64>,
) -> Result<bytes::Bytes, String> {
    store
        .get_range(&object_store::path::Path::from(path), range)
        .await
        .map_err(|e| format!("{path}: {e}"))
}

/// The object `id` of `len` bytes at `path`, as boundaries: its trailer and its footer, both
/// checked, the footer's blooms dropped.
async fn boundaries(
    store: &dyn ObjectStore,
    path: String,
    (id, len): (ObjectId, u64),
) -> Result<Object, String> {
    let tail_at = len
        .checked_sub(TRAILER_LEN as u64)
        .ok_or_else(|| format!("{path}: shorter than its trailer"))?;
    let tail = read_range(store, &path, tail_at..len).await?;
    let (trailer, footer_crc) =
        format::decode_trailer(&tail).ok_or_else(|| format!("{path}: no trailer"))?;
    let footer_end = trailer.footer_off + u64::from(trailer.footer_len);
    if footer_end != tail_at {
        return Err(format!("{path}: length differs from its 'I' row"));
    }
    let raw = read_range(store, &path, trailer.footer_off..footer_end).await?;
    let footer = format::checked_footer(&raw, &trailer, footer_crc)
        .ok_or_else(|| format!("{path}: its footer does not check"))?;
    let runs = footer
        .into_iter()
        .map(|f| Run {
            hash: f.hash,
            off: f.run_off,
            len: f.run_len,
            entries: f.entries,
            first: f.first,
            last: f.last,
            flags: f.flags,
        })
        .collect();
    Ok(Object {
        id,
        len,
        path,
        runs,
    })
}

/// The hash segments the pass reads one at a time: inclusive `(low, high)` stream hashes that tile
/// the hash space, each holding at most [`SEGMENT_BYTES`] of runs across every object (or one
/// stream's alone).
fn segments(objects: &[Object], segment: u64) -> Vec<([u8; 16], [u8; 16])> {
    let mut by_hash: BTreeMap<[u8; 16], u64> = BTreeMap::new();
    for run in objects.iter().flat_map(|o| &o.runs) {
        *by_hash.entry(run.hash).or_default() += u64::from(run.len);
    }
    // Each segment starts at a stream hash and ends just before the next one's start, so the
    // segments tile the whole hash space and every `'K'` hash falls in one.
    let mut lows = vec![[0u8; 16]];
    let mut bytes = 0u64;
    for (hash, len) in by_hash {
        if bytes > 0 && bytes + len > segment {
            lows.push(hash);
            bytes = 0;
        }
        bytes += len;
    }
    let highs = lows
        .iter()
        .skip(1)
        .map(|next| u128::from_be_bytes(*next).saturating_sub(1).to_be_bytes())
        .chain([[0xFF; 16]]);
    lows.iter().copied().zip(highs).collect()
}

/// One object's share of a segment: the bytes of its runs whose hash the segment holds, read by
/// one ranged read, and those runs.
struct Share {
    object: usize,
    base: u64,
    bytes: bytes::Bytes,
    runs: std::ops::Range<usize>,
}

/// Every object's share of the segment `(low, high)`, at most [`READS`] read at once.
async fn shares(
    store: &dyn ObjectStore,
    objects: &[Object],
    (low, high): ([u8; 16], [u8; 16]),
) -> Result<Vec<Share>, String> {
    use futures_util::StreamExt;
    let wanted = objects.iter().enumerate().filter_map(|(at, o)| {
        let start = o.runs.partition_point(|r| r.hash < low);
        let end = o.runs.partition_point(|r| r.hash <= high);
        (start < end).then_some((at, start..end))
    });
    let reads: Vec<_> = wanted
        .map(|(at, runs)| read_share(store, &objects[at], at, runs))
        .collect();
    futures_util::stream::iter(reads)
        .buffer_unordered(READS)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect()
}

/// `object`'s share of a segment: the bytes of its `runs`, read by one ranged read.
async fn read_share(
    store: &dyn ObjectStore,
    object: &Object,
    at: usize,
    runs: std::ops::Range<usize>,
) -> Result<Share, String> {
    let first = object.runs[runs.start];
    let last = object.runs[runs.end - 1];
    let end = last.off + u64::from(last.len);
    let bytes = read_range(store, &object.path, first.off..end).await?;
    Ok(Share {
        object: at,
        base: first.off,
        bytes,
        runs,
    })
}

/// The run's entries from its bytes, checked against its footer entry.
fn decode(path: &str, run: &Run, raw: &[u8]) -> Result<Vec<DirEntry>, String> {
    let entries =
        format::decode_run(raw).ok_or_else(|| format!("{path}: a run does not decode"))?;
    let agrees = entries.len() == run.entries as usize
        && entries.first().map(|e| e.first) == Some(run.first)
        && entries.last().map(|e| e.last) == Some(run.last)
        && run.flags == format::run_flags(&entries);
    agrees
        .then_some(entries)
        .ok_or_else(|| format!("{path}: a run differs from its footer"))
}

/// The pass's state as it walks the streams in hash order: each child's range and the rows its
/// streams' live entries add up to, the runs' first stream for each object an `'O'` row names (by
/// run-index object, then hash: `child_counts`'s order), and what it read and held.
struct Pass<'a> {
    source: &'a Source,
    released: &'a Released,
    children: Vec<(Range, BTreeMap<ObjectId, Refcount>)>,
    run_first: BTreeMap<ObjectId, (ObjectId, [u8; 16])>,
    read: usize,
    peak: usize,
}

impl<'a> Pass<'a> {
    fn new(source: &'a Source, ranges: &[Range], released: &'a Released) -> Self {
        Self {
            source,
            released,
            children: ranges.iter().map(|r| (*r, BTreeMap::new())).collect(),
            run_first: BTreeMap::new(),
            read: 0,
            peak: 0,
        }
    }

    /// One segment: every stream it holds, in hash order, from the `'K'` entries and each
    /// object's run of it, judged and counted one at a time.
    fn segment(
        &mut self,
        objects: &[Object],
        shares: &[Share],
        (low, high): ([u8; 16], [u8; 16]),
    ) -> Result<(), String> {
        let mut hashes: BTreeSet<[u8; 16]> = self
            .source
            .directory
            .range(low..=high)
            .map(|(h, _)| *h)
            .collect();
        for share in shares {
            hashes.extend(
                objects[share.object].runs[share.runs.clone()]
                    .iter()
                    .map(|r| r.hash),
            );
        }
        let mut at: Vec<usize> = shares.iter().map(|s| s.runs.start).collect();
        for hash in hashes {
            let mut chunks = self
                .source
                .directory
                .get(&hash)
                .cloned()
                .unwrap_or_default();
            for (share, next) in shares.iter().zip(at.iter_mut()) {
                chunks.extend(self.run_of(&objects[share.object], share, next, hash)?);
            }
            self.stream(hash, chunks)?;
        }
        Ok(())
    }

    /// The chunks of `hash`'s run in `object`, if its share holds it at `next` (which then moves
    /// past it): decoded, checked against its footer entry, and dropped as chunks.
    fn run_of(
        &mut self,
        object: &Object,
        share: &Share,
        next: &mut usize,
        hash: [u8; 16],
    ) -> Result<Vec<Chunk>, String> {
        // `share.runs` ends at the first run past the segment, never `hash`'s: no bound beside it.
        let Some(run) = object.runs.get(*next).filter(|r| r.hash == hash) else {
            return Ok(Vec::new());
        };
        *next += 1;
        let start = usize::try_from(run.off - share.base).map_err(|e| e.to_string())?;
        let raw = share
            .bytes
            .get(start..start + run.len as usize)
            .ok_or_else(|| format!("{}: a run outside its read", object.path))?;
        let entries = decode(&object.path, run, raw)?;
        self.note_first(object.id, hash, &entries);
        self.read += entries.len();
        Ok(entries.iter().map(Chunk::from).collect())
    }

    /// The runs' first stream of each object an `'O'` row names, the least by run-index object.
    fn note_first(&mut self, run: ObjectId, hash: [u8; 16], entries: &[DirEntry]) {
        for e in entries {
            if self.source.orphans.contains_key(&e.object) {
                let at = self.run_first.entry(e.object).or_insert((run, hash));
                *at = (*at).min((run, hash));
            }
        }
    }

    /// One stream's entries: its child's live ones, less those it released, counted per object.
    fn stream(&mut self, hash: [u8; 16], chunks: Vec<Chunk>) -> Result<(), String> {
        self.peak = self.peak.max(chunks.len());
        let held = EntityHash::from_stored(hash);
        let Some((_, rows)) = self.children.iter_mut().find(|(r, _)| r.contains(held)) else {
            return Ok(());
        };
        let live = gc::live_entries(chunks)?;
        let kept: Vec<Chunk> = live
            .into_iter()
            .filter(|c| !self.released.holds(&hash, c))
            .collect();
        for (id, r) in gc::recompute::recompute(&kept, &self.source.parent) {
            let at = rows.entry(id).or_insert(Refcount {
                live_bytes: 0,
                live_chunks: 0,
                ..r
            });
            at.live_bytes += r.live_bytes;
            at.live_chunks += r.live_chunks;
        }
        Ok(())
    }

    /// Each child's counts (its rows, and the orphans of the objects whose first stream, the
    /// `'K'` rows' first else the runs', its range holds), the entries read, and the peak.
    fn finish(self) -> (Vec<Counts>, usize, usize) {
        let first = |id: &ObjectId| {
            self.source
                .first
                .get(id)
                .copied()
                .or_else(|| self.run_first.get(id).map(|(_, h)| *h))
        };
        let counts = self
            .children
            .iter()
            .map(|(range, rows)| Counts {
                refcounts: rows.iter().map(|(id, r)| (*id, *r)).collect(),
                orphans: self
                    .source
                    .orphans
                    .iter()
                    .filter(|(id, _)| {
                        first(id).is_some_and(|h| range.contains(EntityHash::from_stored(h)))
                    })
                    .map(|(id, o)| (*id, *o))
                    .collect(),
            })
            .collect();
        (counts, self.read, self.peak)
    }
}

/// Each child's counts over `ranges` from the source's sentinel `rows` and the run-index objects
/// its `'I'` rows name under `root_of(their home)` (see the module), less what `released` holds.
pub(crate) async fn counts(
    store: &dyn ObjectStore,
    root_of: impl Fn(u32) -> String,
    rows: &[Row],
    (ranges, released): (&[Range], &Released),
    known: Boundaries,
) -> Result<Streamed, String> {
    pass(
        store,
        root_of,
        rows,
        (ranges, released, known),
        SEGMENT_BYTES,
    )
    .await
}

/// [`counts`], a segment holding at most `segment` bytes of runs (the tests' small segments).
async fn pass(
    store: &dyn ObjectStore,
    root_of: impl Fn(u32) -> String,
    rows: &[Row],
    (ranges, released, known): (&[Range], &Released, Boundaries),
    segment: u64,
) -> Result<Streamed, String> {
    let source = source(rows)?;
    let (objects, footers_read) = objects_of(store, root_of, &source, known).await?;
    let mut walk = Pass::new(&source, ranges, released);
    for bounds in segments(&objects, segment) {
        let shares = shares(store, &objects, bounds).await?;
        walk.segment(&objects, &shares, bounds)?;
    }
    let (counts, read, peak) = walk.finish();
    let boundaries = Boundaries(objects.into_iter().map(|o| (o.id, o)).collect());
    Ok(Streamed {
        counts,
        read,
        peak,
        footers_read,
        boundaries,
    })
}

/// The objects the source's `'I'` rows name, by id: those `known` holds at the same length as they
/// are, the others' boundaries read (at most [`READS`] at once); and how many were read.
async fn objects_of(
    store: &dyn ObjectStore,
    root_of: impl Fn(u32) -> String,
    source: &Source,
    known: Boundaries,
) -> Result<(Vec<Object>, usize), String> {
    use futures_util::StreamExt;
    let Boundaries(mut known) = known;
    let mut objects = Vec::with_capacity(source.pointers.len());
    let mut reads = Vec::new();
    for (id, len) in &source.pointers {
        match known.remove(id).filter(|o| o.len == *len) {
            Some(object) => objects.push(object),
            None => {
                let path = runindex::run_index_path(&root_of(id.home), *id);
                reads.push(boundaries(store, path, (*id, *len)));
            }
        }
    }
    let read = reads.len();
    let fresh: Vec<Object> = futures_util::stream::iter(reads)
        .buffered(READS)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<_, _>>()?;
    objects.extend(fresh);
    objects.sort_by_key(|o| o.id);
    Ok((objects, read))
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;
