#![cfg(test)]
//! A sealed read's plan over its candidates (`plan_steps`): a skip consumes
//! offsets only up to the window's end; the plan reports a gap only for an
//! offset no candidate holds below the window's end, never for a stop at
//! the byte budget, the fetch cap, the look-at cap or an entry whose sizes
//! cannot hold its pages.

use super::{
    Candidate, MAX_CHUNKS_LOOKED_AT, MAX_CHUNKS_PER_READ, Plan, Step, directory_window, plan_steps,
    whole_last_groups,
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
        (plan.start, plan.end, plan.whole, plan.single_anchor),
        (5_000, pages_end, false, true)
    );
    assert_eq!(plan.len(), u64::from(pages_end - 5_000));
}

#[test]
fn plan_single_anchor_classifies_whole_single_and_multi_anchor_spans() {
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
    let whole = Plan::of(entry.clone(), 0, 9, u64::MAX).unwrap();
    assert!((whole.whole, whole.single_anchor) == (true, false));

    let a0 = Plan::of(entry.clone(), 0, 1, u64::MAX).unwrap();
    assert!((a0.whole, a0.single_anchor) == (false, true));

    let a1 = Plan::of(entry.clone(), 3, 4, u64::MAX).unwrap();
    assert_eq!(
        (a1.start, a1.end, a1.whole, a1.single_anchor),
        (4_000, 8_000, false, true)
    );

    let a2 = Plan::of(entry.clone(), 7, 8, u64::MAX).unwrap();
    assert!((a2.whole, a2.single_anchor) == (false, true));

    let multi_from_0 = Plan::of(entry.clone(), 0, 6, u64::MAX).unwrap();
    assert_eq!(
        (
            multi_from_0.end,
            multi_from_0.whole,
            multi_from_0.single_anchor
        ),
        (8_000, false, false)
    );

    let multi_from_a0 = Plan::of(entry, 3, 9, u64::MAX).unwrap();
    assert_eq!(
        (
            multi_from_a0.start,
            multi_from_a0.whole,
            multi_from_a0.single_anchor
        ),
        (4_000, false, false)
    );
}

/// Single-anchor slices of a chunk over 256 KiB are cached at
/// `chunk_off + start` so repeated point reads (such as queue claims) avoid
/// re-fetching the 256 KiB anchor interval, while a wider multi-anchor read
/// starting at the same offset never hits the shorter slice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn single_anchor_slices_are_cached_without_colliding_with_multi_anchor_reads() {
    use crate::shard::Deliver;
    use crate::shard::seal::Trigger;
    use crate::shard::seal::tests::{append_lane, hashes, manual, random_bytes, rig_with};
    use rand::{SeedableRng, rngs::StdRng};
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    let rig = rig_with("anchor-cache", manual(), 0, Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xA4C0);
    let hash = hashes(&mut rng, 1)[0];
    for _ in 0..12 {
        append_lane(
            &rig.engine,
            hash,
            "",
            vec![random_bytes(&mut rng, 64 << 10)],
        )
        .await;
    }
    rig.engine.seal_once(Trigger::Requested).await.unwrap();
    let entries = rig
        .engine
        .layout
        .seal
        .directory
        .read()
        .unwrap()
        .from(&hash, 0, 2);
    assert_eq!(entries.len(), 1);
    assert!(
        entries[0].anchors.len() >= 2,
        "need >= 2 anchors: {:?}",
        entries[0].anchors
    );

    let handle = rig.engine.stream_handle(hash).await.unwrap();
    let c = &rig.engine.layout.seal.counters;
    let gets = || c.sealed_gets.load(Ordering::Relaxed);
    let hits = || c.chunk_cache_hits.load(Ordering::Relaxed);
    let read = |from, to, max_bytes| {
        let w = RingScan {
            from,
            to,
            max_bytes,
        };
        rig.engine
            .read_stream_window(&handle, w, None, Deliver::Durable)
    };

    assert_eq!(read(0, 1, usize::MAX).await.unwrap().last_offset, Some(0));
    assert_eq!(gets(), 1);

    let hits_before = hits();
    assert_eq!(read(1, 2, usize::MAX).await.unwrap().last_offset, Some(1));
    assert_eq!(gets(), 1, "second point read in anchor 0 must hit cache");
    assert_eq!(hits() - hits_before, 1);

    let multi = read(0, 10, 350 << 10).await.unwrap();
    assert!(multi.frames.len() >= 6);
    assert_eq!(gets(), 2);

    let a0 = entries[0].anchors[0];
    let path = crate::spill::object_path(&rig.path, entries[0].object);
    let cache_key = rig.engine.layout.seal.fold.cache_scope.key(&path);
    assert_eq!(
        read(a0.offset, 12, usize::MAX).await.unwrap().last_offset,
        Some(11)
    );
    assert!(
        crate::spill::cache::chunk_cache()
            .get(&cache_key, entries[0].chunk_off + u64::from(a0.byte))
            .is_none(),
        "multi-anchor partial read must not insert into the chunk cache"
    );

    assert_eq!(
        read(11, 12, usize::MAX).await.unwrap().last_offset,
        Some(11)
    );
    assert_eq!(gets(), 4);
    let hits_before = hits();
    assert_eq!(
        read(10, 11, usize::MAX).await.unwrap().last_offset,
        Some(10)
    );
    assert_eq!(gets(), 4, "second point read in trailing anchor must hit");
    assert_eq!(hits() - hits_before, 1);
    rig.engine.begin_close();
}
