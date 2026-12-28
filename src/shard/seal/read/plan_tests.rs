#![cfg(test)]
//! A sealed read's plan over its candidates (`plan_steps`): a skip consumes
//! offsets only up to the window's end; the plan reports a gap only for an
//! offset no candidate holds below the window's end, never for a stop at
//! the byte budget, the fetch cap, the look-at cap or an entry whose sizes
//! cannot hold its pages.

use super::{
    Candidate, MAX_CHUNKS_LOOKED_AT, MAX_CHUNKS_PER_READ, Plan, PlanCache, Step, directory_window,
    plan_steps, whole_last_groups,
};
use crate::shard::RingScan;
use crate::shard::seal::SealCounters;
use crate::spill::directory::{DirEntry, Directory, KeySummary};
use crate::spill::object::ObjectId;
use crate::spill::runindex::tiling::Span;

const LEN: u32 = 1000;

fn entry(first: u64, last: u64, len: u32, keys: Vec<u64>) -> Candidate {
    Candidate::Chunk(DirEntry {
        object: ObjectId {
            home: 0,
            epoch: 1,
            seq: first,
        },
        chunk_off: 0,
        chunk_len: len,
        first,
        last,
        page_count: 1,
        max_ts_ms: 0,
        keys: KeySummary::Keys(keys),
        anchors: Vec::new(),
    })
}

fn chunk(first: u64, last: u64) -> Candidate {
    entry(first, last, LEN, Vec::new())
}

fn scan(from: u64, to: u64, max_bytes: usize) -> RingScan {
    RingScan {
        from,
        to,
        max_bytes,
    }
}

/// A plan's steps as `(fetched, first, next)`, and its gap.
type Planned = (Vec<(bool, u64, u64)>, Option<u64>);

/// The plan of `candidates` over `scan`.
fn plan(candidates: &[Candidate], scan: RingScan, key: Option<&str>) -> Planned {
    let counters = SealCounters::default();
    let (steps, gap) = plan_steps(&counters, candidates, scan, key);
    let steps = steps
        .iter()
        .map(|s| match s {
            Step::Fetch(p) => (true, p.first, p.next),
            Step::Skip(through) => (false, *through, through + 1),
        })
        .collect();
    (steps, gap)
}

#[test]
fn a_plan_reports_a_gap_only_below_the_windows_end() {
    let big = usize::MAX;
    assert_eq!(
        plan(&[chunk(0, 4), chunk(5, 9)], scan(0, 10, big), None),
        (vec![(true, 0, 5), (true, 5, 10)], None),
        "tiled to the window's end"
    );
    assert_eq!(
        plan(&[chunk(0, 4), chunk(7, 9)], scan(0, 10, big), None),
        (vec![(true, 0, 5)], Some(5)),
        "offset 5 is in no chunk"
    );
    assert_eq!(
        plan(&[chunk(0, 4)], scan(0, 10, LEN as usize), None),
        (vec![(true, 0, 5)], None),
        "the byte budget is spent"
    );
    assert_eq!(
        plan(&[chunk(0, 4), chunk(5, 9)], scan(0, 10, LEN as usize), None),
        (vec![(true, 0, 5)], None),
        "budget == 0 stops before the next chunk even while due < scan.to"
    );
    let left = std::sync::atomic::AtomicUsize::new(1);
    assert!(super::reserve_retry(&left));
    assert!(!super::reserve_retry(&left));
    assert_eq!(
        plan(&[entry(0, 4, 0, Vec::new())], scan(0, 10, big), None),
        (Vec::new(), None),
        "an entry too short for its pages stops the plan"
    );
}

#[test]
fn a_plan_stops_without_a_gap_at_its_fetch_cap() {
    let n = MAX_CHUNKS_PER_READ as u64;
    let at_cap: Vec<_> = (0..n).map(|o| chunk(o, o)).collect();
    let (steps, gap) = plan(&at_cap, scan(0, 2 * n, usize::MAX), None);
    assert_eq!((steps.len(), gap), (MAX_CHUNKS_PER_READ, None));
    let below: Vec<_> = (0..n - 1).map(|o| chunk(o, o)).collect();
    let (steps, gap) = plan(&below, scan(0, 2 * n, usize::MAX), None);
    assert_eq!((steps.len(), gap), (MAX_CHUNKS_PER_READ - 1, Some(n - 1)));
}

#[test]
fn a_keyed_plan_stops_without_a_gap_at_its_look_at_cap() {
    let n = MAX_CHUNKS_LOOKED_AT as u64;
    let excluded = |count: u64| -> Vec<_> { (0..count).map(|o| chunk(o, o)).collect() };
    let (steps, gap) = plan(&excluded(n), scan(0, 2 * n, usize::MAX), Some("k"));
    assert_eq!((steps.len(), gap), (MAX_CHUNKS_LOOKED_AT, None));
    assert!(steps.iter().all(|&(fetched, _, _)| !fetched));
    let (steps, gap) = plan(&excluded(n - 1), scan(0, 2 * n, usize::MAX), Some("k"));
    assert_eq!((steps.len(), gap), (MAX_CHUNKS_LOOKED_AT - 1, Some(n - 1)));
}

#[test]
fn a_skip_consumes_offsets_only_up_to_the_windows_end() {
    let window = scan(0, 10, usize::MAX);
    let run = Candidate::Skip(Span {
        first: 0,
        last: 100,
        rank: (0, 0, 0),
    });
    assert_eq!(
        plan(&[run], window, Some("k")),
        (vec![(false, 9, 10)], None)
    );
    assert_eq!(
        plan(&[chunk(0, 100)], window, Some("k")),
        (vec![(false, 9, 10)], None),
        "a chunk the key summary excludes"
    );
}

/// The directory's cut keeps whole groups of one last offset: a chunk is
/// never kept without its newer copy (a cleaner's, ordered after it).
#[test]
fn the_directory_cut_never_splits_a_chunk_from_its_copy() {
    let at = |seq, last| DirEntry {
        object: ObjectId {
            home: 0,
            epoch: 1,
            seq,
        },
        chunk_off: 0,
        chunk_len: 10,
        first: last - 9,
        last,
        page_count: 1,
        max_ts_ms: 0,
        keys: KeySummary::Keys(Vec::new()),
        anchors: Vec::new(),
    };
    let seqs = |v: Vec<DirEntry>| v.iter().map(|e| (e.object.seq, e.last)).collect::<Vec<_>>();
    // Ordered by (last, object): the original 1 then its copy 2 at 19.
    let dir = vec![at(1, 9), at(1, 19), at(2, 19), at(1, 29)];
    assert_eq!(
        seqs(whole_last_groups(dir.clone(), 2)),
        [(1, 9)],
        "the 19 group split: dropped whole"
    );
    assert_eq!(
        seqs(whole_last_groups(dir.clone(), 3)),
        [(1, 9), (1, 19), (2, 19)]
    );
    assert_eq!(
        seqs(whole_last_groups(dir.clone(), 4)).len(),
        4,
        "nothing cut"
    );
    assert_eq!(seqs(whole_last_groups(dir, 9)).len(), 4);
}

/// A sealed read's directory window reads one entry past its cap, so the
/// cut sees that the last group continues and drops it whole.
#[test]
fn the_directory_window_drops_a_group_its_cap_would_split() {
    let at = |seq, last| DirEntry {
        object: ObjectId {
            home: 0,
            epoch: 1,
            seq,
        },
        chunk_off: 0,
        chunk_len: 10,
        first: last - 9,
        last,
        page_count: 1,
        max_ts_ms: 0,
        keys: KeySummary::Keys(Vec::new()),
        anchors: Vec::new(),
    };
    let hash = [7; 16];
    let mut dir = Directory::default();
    for e in [at(1, 9), at(1, 19), at(2, 19), at(1, 29)] {
        dir.insert(hash, e);
    }
    let got = |max| -> Vec<(u64, u64)> {
        directory_window(&dir, &hash, 0, max)
            .iter()
            .map(|e| (e.object.seq, e.last))
            .collect()
    };
    assert_eq!(got(2), [(1, 9)], "the 19 group dropped whole");
    assert_eq!(got(3), [(1, 9), (1, 19), (2, 19)]);
    assert_eq!(got(4).len(), 4, "nothing cut");
}

/// A plan due past a chunk's anchor fetches from that anchor to the chunk's
/// last page byte, and its length (the bytes a read's memory claims for it)
/// is exactly that span: end less start, never their sum.
#[test]
fn a_plan_from_an_anchor_fetches_and_claims_exactly_its_span() {
    let pages_end = 9_000 - u32::try_from(crate::spill::object::CHUNK_CRC_LEN).unwrap();
    let entry = DirEntry {
        object: ObjectId {
            home: 0,
            epoch: 1,
            seq: 1,
        },
        chunk_off: 0,
        chunk_len: 9_000,
        first: 0,
        last: 3,
        page_count: 4,
        max_ts_ms: 0,
        keys: KeySummary::Keys(Vec::new()),
        anchors: vec![crate::spill::object::Anchor {
            page: 2,
            offset: 2,
            byte: 5_000,
        }],
    };
    let plan = Plan::of(entry, 3, 4, u64::MAX).expect("a plan");
    assert_eq!(
        (plan.start, plan.end, plan.cache),
        (5_000, pages_end, PlanCache::AnchorAligned)
    );
    assert_eq!(plan.len(), u64::from(pages_end - 5_000));
}

/// The spans of a chunk with anchors at 4,000 and 8,000 that a plan covers:
/// each starts at the first page or an anchor and ends at the next anchor or
/// the pages' end, and every read plans the same ones.
#[test]
fn a_plan_covers_its_chunks_anchor_spans() {
    let entry = DirEntry {
        object: ObjectId {
            home: 0,
            epoch: 1,
            seq: 1,
        },
        chunk_off: 1_000,
        chunk_len: 12_000,
        first: 0,
        last: 8,
        page_count: 9,
        max_ts_ms: 0,
        keys: KeySummary::Keys(Vec::new()),
        anchors: vec![
            crate::spill::object::Anchor {
                page: 3,
                offset: 3,
                byte: 4_000,
            },
            crate::spill::object::Anchor {
                page: 6,
                offset: 6,
                byte: 8_000,
            },
        ],
    };
    let first = u32::try_from(super::CHUNK_HEADER_LEN + 9 * super::DIR_ENTRY_LEN).unwrap();
    let end = 12_000 - u32::try_from(super::CHUNK_CRC_LEN).unwrap();
    let spans = [(first, 4_000), (4_000, 8_000), (8_000, end)];
    let whole = Plan::of(entry.clone(), 0, 9, u64::MAX).unwrap();
    assert_eq!(whole.cache, PlanCache::Whole);
    assert_eq!((whole.start, whole.end), (0, 12_000));
    for (due, upto, covered) in [
        (0, 1, 0..1),
        (3, 4, 1..2),
        (7, 8, 2..3),
        (0, 6, 0..2),
        (3, 9, 1..3),
    ] {
        let plan = Plan::of(entry.clone(), due, upto, u64::MAX).unwrap();
        assert_eq!(plan.cache, PlanCache::AnchorAligned);
        let covered = &spans[covered];
        assert_eq!(plan.anchor_spans(), covered, "[{due}, {upto})");
        let ends = (covered[0].0, covered[covered.len() - 1].1);
        assert_eq!((plan.start, plan.end), ends);
    }
    // One page, in a span or from its first byte to its last.
    for (start, end, span) in [(first, first + 10, 0), (4_000, 8_000, 1), (7_999, 8_000, 1)] {
        let page = Plan {
            start,
            end,
            cache: PlanCache::SinglePage,
            ..whole.clone()
        };
        assert_eq!(page.anchor_spans(), [spans[span]], "[{start}, {end})");
        assert_eq!(page.page_slice(), (1 << 63) + 1_000 + u64::from(start));
    }
    let empty = DirEntry {
        chunk_len: first,
        ..entry
    };
    let none = Plan {
        entry: empty,
        ..whole
    };
    assert_eq!(none.anchor_spans(), [], "an entry too short for its pages");
}

/// A chunk over 256 KiB is cached span by span, each at `chunk_off` and its
/// first byte: repeated point reads (such as queue claims) and reads of
/// several spans serve each other, and a read of a span the cache does not
/// hold fetches all it plans.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn point_reads_and_reads_of_several_spans_share_the_spans_they_cache() {
    use crate::shard::Deliver;
    use std::sync::atomic::Ordering;

    let chunk = OneChunk::sealed("anchor-cache", 24, &[""]).await;
    let [a0, a1] = chunk.entry.anchors[..] else {
        panic!("three spans: {:?}", chunk.entry.anchors)
    };
    let engine = &chunk.rig.engine;
    let handle = engine.stream_handle(chunk.hash).await.unwrap();
    let c = &engine.layout.seal.counters;
    let read = async |from, to| {
        let seen = || {
            let n = |c: &std::sync::atomic::AtomicU64| c.load(Ordering::Relaxed);
            (n(&c.sealed_gets), n(&c.chunk_cache_hits))
        };
        let before = seen();
        let window = scan(from, to, usize::MAX);
        let read = engine.read_stream_window(&handle, window, None, Deliver::Durable);
        assert_eq!(read.await.unwrap().last_offset, Some(to - 1));
        let after = seen();
        (after.0 - before.0, after.1 - before.1)
    };
    let (get, hit) = ((1, 0), (0, 1));
    assert_eq!(read(0, 1).await, get, "span 0");
    assert_eq!(read(1, 2).await, hit, "span 0 again");
    assert_eq!(read(0, a1.offset).await, get, "spans 0 and 1");
    assert_eq!(read(a0.offset, a0.offset + 1).await, hit, "span 1");
    assert_eq!(read(0, a1.offset).await, hit, "spans 0 and 1 again");
    assert_eq!(read(a0.offset, 24).await, get, "spans 1 and 2");
    assert_eq!(read(23, 24).await, hit, "span 2");
    let span = u64::from(a1.byte - a0.byte);
    assert_eq!(chunk.cached(u64::from(a0.byte)), Some(span), "span 1 alone");
    assert_eq!(chunk.cached(0), None, "never as the whole chunk");
    engine.begin_close();
}

/// A stream sealed into one chunk: a page a record of 32 KiB, the `i`th under
/// `keys[i % keys.len()]`.
struct OneChunk {
    rig: crate::shard::seal::tests::Rig,
    hash: [u8; 16],
    entry: DirEntry,
    keys: &'static [&'static str],
    records: Vec<bytes::Bytes>,
}

impl OneChunk {
    async fn sealed(label: &str, pages: usize, keys: &'static [&'static str]) -> Self {
        use crate::shard::seal::tests::{append_lane, hashes, manual, random_bytes, rig_with};
        use rand::{SeedableRng, rngs::StdRng};
        let gap = std::time::Duration::from_millis(2);
        let rig = rig_with(label, manual(), 0, gap).await;
        let mut rng = StdRng::seed_from_u64(0x317);
        let hash = hashes(&mut rng, 1)[0];
        let records: Vec<_> = (0..pages)
            .map(|_| random_bytes(&mut rng, 32 << 10))
            .collect();
        for (record, key) in records.iter().zip(keys.iter().cycle()) {
            append_lane(&rig.engine, hash, key, vec![record.clone()]).await;
        }
        let trigger = crate::shard::seal::Trigger::Requested;
        rig.engine.seal_once(trigger).await.unwrap();
        let directory = &rig.engine.layout.seal.directory;
        let entries = directory.read().unwrap().from(&hash, 0, 2);
        let [entry] = &entries[..] else {
            panic!("one chunk: {entries:?}")
        };
        Self {
            entry: entry.clone(),
            rig,
            hash,
            keys,
            records,
        }
    }

    /// The GETs of a walk of the records under `key` (or every one) in reads
    /// of `max_bytes`, which finds each of them once, as it was appended.
    async fn walk(&self, key: Option<&str>, max_bytes: usize) -> u64 {
        use crate::shard::seal::tests::{ReadAt, merged};
        let gets = &self.rig.engine.layout.seal.counters.sealed_gets;
        let before = gets.load(std::sync::atomic::Ordering::Relaxed);
        let mut due = (0..self.records.len()).filter(|i| {
            let of = self.keys[i % self.keys.len()];
            key.is_none_or(|key| key == of)
        });
        let mut from = 0;
        while from < self.records.len() as u64 {
            let at = ReadAt {
                from,
                selector: key,
                max_bytes,
            };
            let deliver = crate::shard::Deliver::Durable;
            let page = merged(&self.rig.engine, self.hash, at, deliver)
                .await
                .unwrap();
            for read in page.recs.iter() {
                let i = due.next().expect("a record due");
                assert_eq!(read.off, i as u64);
                assert!(read.payload[..] == self.records[i][..], "record {i}");
            }
            let last = page.last.filter(|last| *last >= from);
            from = last.expect("progress") + 1;
        }
        assert_eq!(due.next(), None, "a record not read");
        gets.load(std::sync::atomic::Ordering::Relaxed) - before
    }

    /// The length of what the chunk cache holds at `offset` of the chunk.
    fn cached(&self, offset: u64) -> Option<u64> {
        let path = crate::spill::object_path(&self.rig.path, self.entry.object);
        let key = self.rig.engine.layout.seal.fold.cache_scope.key(&path);
        crate::spill::cache::chunk_cache()
            .get(&key, self.entry.chunk_off + offset)
            .map(|bytes| bytes.len() as u64)
    }
}

/// A walk in reads of 1 MiB over a chunk too large to be cached whole leaves
/// its anchor spans in the cache: a second walk costs no GET, nor does one in
/// reads of 64 KiB, and one of those leaves the same for reads of 1 MiB.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_chunk_over_a_mebibyte_is_walked_again_with_no_get() {
    let chunk = OneChunk::sealed("span-walk", 64, &[""]).await;
    assert!(chunk.entry.chunk_len > 2 << 20, "{:?}", chunk.entry);
    let first = chunk.walk(None, 1 << 20).await;
    assert!(first >= 2, "{first} GETs");
    let again = [
        chunk.walk(None, 1 << 20).await,
        chunk.walk(None, 64 << 10).await,
    ];
    assert_eq!(again, [0, 0], "GETs of a walk by 1 MiB and one by 64 KiB");
    chunk.rig.engine.begin_close();

    let chunk = OneChunk::sealed("span-walk-small", 64, &[""]).await;
    let spans = chunk.entry.anchors.len() as u64 + 1;
    assert_eq!(chunk.walk(None, 64 << 10).await, spans, "a GET a span");
    assert_eq!(chunk.walk(None, 1 << 20).await, 0);
    chunk.rig.engine.begin_close();
}

/// A key's pages of a chunk it shares are cached one by one, at offsets no
/// anchor span has: the first page of a span and the span are both held, each
/// at its length, and serve their own reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_keys_pages_of_a_mixed_chunk_are_read_again_with_no_get() {
    let chunk = OneChunk::sealed("page-slices", 24, &["a", "b"]).await;
    assert_eq!(chunk.walk(Some("a"), 1 << 20).await, 12, "a GET a page");
    assert_eq!(chunk.walk(Some("a"), 1 << 20).await, 0, "cached");
    assert_eq!(chunk.walk(Some("b"), 1 << 20).await, 12, "not b's");

    let anchor = chunk.entry.anchors[0];
    assert_eq!(chunk.cached(u64::from(anchor.byte)), None);
    let page = chunk.cached((1 << 63) + u64::from(anchor.byte)).unwrap();
    let spans = chunk.entry.anchors.len() as u64 + 1;
    assert_eq!(chunk.walk(None, 64 << 10).await, spans, "a GET a span");
    let span = chunk.cached(u64::from(anchor.byte)).unwrap();
    assert!(page < 40 << 10 && span >= 256 << 10, "{page} and {span} B");
    for key in [Some("a"), Some("b"), None] {
        assert_eq!(chunk.walk(key, 64 << 10).await, 0, "{key:?}");
    }
    chunk.rig.engine.begin_close();
}

/// A key's pages are cut from the anchor spans an unkeyed walk left, and from
/// the whole chunk an unkeyed read left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_keys_pages_come_from_what_an_unkeyed_read_cached() {
    let chunk = OneChunk::sealed("page-of-span", 24, &["a", "b"]).await;
    assert!(chunk.walk(None, 300 << 10).await > 0);
    assert_eq!(chunk.cached(0), None, "not whole");
    assert_eq!(chunk.walk(Some("b"), 1 << 20).await, 0, "from its spans");
    chunk.rig.engine.begin_close();

    let chunk = OneChunk::sealed("page-of-chunk", 24, &["a", "b"]).await;
    assert_eq!(chunk.walk(None, 8 << 20).await, 1);
    let whole = u64::from(chunk.entry.chunk_len);
    assert_eq!(chunk.cached(0), Some(whole));
    for key in [Some("b"), None] {
        assert_eq!(chunk.walk(key, 64 << 10).await, 0, "{key:?}");
    }
    chunk.rig.engine.begin_close();
}
