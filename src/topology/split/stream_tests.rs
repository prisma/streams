#![cfg(test)]
//! The streamed plan counts what the whole-map plan counts (GATE-DECISION-s22-join-2026-11-20
//! Addendum 133): over generated run indexes, `pass` (at the production segment and at segments of
//! a few bytes, so every stream is its own) hands each child exactly the `Counts` that today's
//! `sentinel::child_counts` makes from the whole run index read at once (`run_entries`, the
//! oracle). The cases: streams in both halves and in one only (an empty side), a run-index object
//! naming streams on both sides of the cut, an equal span in two objects (the newer kept), a
//! consolidation in one object covering chunks in another, a stream present only in `'K'` rows,
//! and released entries; and an object deleted mid-pass fails it.

use std::collections::BTreeMap;

use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use std::sync::atomic::Ordering;

use super::{Boundaries, pass};
use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
use crate::keyspace::range::Range;
use crate::spill::directory::{DirEntry, KeySummary, directory_key, encode_row};
use crate::spill::gc::{self, Refcount};
use crate::spill::object::{ChunkInput, ObjectId, encode};
use crate::spill::runindex::format::ObjectWriter;
use crate::spill::runindex::{self, Orphans, Pointer};
use crate::spill::test_pages::keyed_page;
use crate::topology::sentinel::{Counts, Released, Row, child_counts};
use crate::topology::split::{Runs, run_entries};

const ROOT: &str = "shards/p-1";

/// A run-index object's id, `seq` its age (newer larger).
fn ridx(seq: u64) -> ObjectId {
    ObjectId {
        home: 1,
        epoch: 1,
        seq,
    }
}

/// A segment object's id.
fn segment(seq: u64) -> ObjectId {
    ObjectId {
        home: 1,
        epoch: 2,
        seq,
    }
}

/// An index entry of the chunk `[first, last]` in `object` (its offset there follows its span, so
/// an equal span in one object is one chunk).
fn entry(object: ObjectId, first: u64, last: u64) -> DirEntry {
    DirEntry {
        object,
        chunk_off: first * 100,
        chunk_len: u32::try_from(10 + last - first).unwrap(),
        first,
        last,
        page_count: 1,
        max_ts_ms: 0,
        keys: KeySummary::Keys(vec![first]),
        anchors: Vec::new(),
    }
}

/// A small deterministic generator (xorshift).
struct Gen(u64);

impl Gen {
    fn next(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % below
    }
}

/// A generated run index: per run-index object, per stream, its run (ordered: no entry contains
/// another). Each stream's chunks `[10k, 10k+9]` go to random objects; some get a copy (the same
/// span, another segment object) in a newer object, and some a consolidation covering two
/// neighbours in another object.
fn generated(seed: u64, streams: &[[u8; 16]]) -> Index {
    let mut g = Gen(seed.max(1));
    let mut objects: Index = BTreeMap::new();
    for hash in streams {
        for k in 0..(3 + g.next(5)) {
            let (first, last) = (10 * k, 10 * k + 9);
            let at = (ridx(1 + g.next(3)), *hash);
            place(&mut objects, at, entry(segment(1 + g.next(4)), first, last));
            if g.next(4) == 0 {
                let copy = entry(segment(5 + g.next(2)), first, last);
                place(&mut objects, (ridx(4), *hash), copy);
            }
            if k > 0 && g.next(5) == 0 {
                let consolidated = entry(segment(7), first - 10, last);
                place(&mut objects, (ridx(1 + g.next(4)), *hash), consolidated);
            }
        }
    }
    objects
}

/// A generated run index: per run-index object, per stream, its run.
type Index = BTreeMap<ObjectId, BTreeMap<[u8; 16], Vec<DirEntry>>>;

/// `e` added to its run in `object`, unless it would contain or be contained by an entry there (a
/// run never holds such a pair).
fn place(objects: &mut Index, (object, hash): (ObjectId, [u8; 16]), e: DirEntry) {
    let run = objects.entry(object).or_default().entry(hash).or_default();
    let apart = |p: &DirEntry| {
        (p.first < e.first && p.last < e.last) || (p.first > e.first && p.last > e.last)
    };
    if run.iter().all(apart) {
        run.push(e);
        run.sort_by_key(|p| p.first);
    }
}

/// Each object PUT under `ROOT`, and its `'I'` row.
async fn put_objects(store: &InMemory, objects: &Index) -> Vec<Row> {
    let mut rows = Vec::new();
    for (id, runs) in objects {
        let mut w = ObjectWriter::new();
        for (hash, entries) in runs {
            w.push(*hash, entries).unwrap();
        }
        let (bytes, trailer) = w.finish(0).unwrap().unwrap();
        let path = object_store::path::Path::from(runindex::run_index_path(ROOT, *id));
        let len = u64::try_from(bytes.len()).unwrap();
        store.put(&path, PutPayload::from(bytes)).await.unwrap();
        let pointer = Pointer {
            id: *id,
            level: trailer.level,
            len,
            footer_off: trailer.footer_off,
            footer_len: trailer.footer_len,
            runs: u64::from(trailer.runs),
            entries: trailer.entries,
            seals: 0,
            orphans: Orphans::default(),
            created_ms: 0,
        };
        rows.push((
            runindex::pointer_key(*id),
            runindex::encode_pointer(&pointer),
        ));
    }
    rows
}

/// The source's other rows: a `'K'` row naming a stream with runs and one present only there,
/// `'R'` and `'O'` rows for every segment object, and `released`'s `'H'` rows.
fn sentinel_rows(with_runs: [u8; 16], only_k: [u8; 16], released: &[([u8; 16], u64)]) -> Vec<Row> {
    let chunk = |hash: [u8; 16]| ChunkInput {
        hash,
        first: 0,
        max_ts: 7,
        pages: vec![keyed_page(&hash, "k", 0, &[b"r".to_vec()], 7)],
    };
    let inputs = [chunk(with_runs), chunk(only_k)];
    let object = encode(&inputs).unwrap();
    let summaries: Vec<_> = inputs.iter().map(|c| KeySummary::of(c).unwrap()).collect();
    let k_object = segment(9);
    let mut rows = vec![(
        directory_key(k_object),
        encode_row(&[
            (&object.chunks[0], &summaries[0]),
            (&object.chunks[1], &summaries[1]),
        ]),
    )];
    for id in (1..=9).map(segment) {
        let parent = Refcount {
            live_bytes: 10,
            live_chunks: 1,
            created_ms: 7,
            object_len: 900 + id.seq,
        };
        rows.push((gc::refcount_key(id), gc::encode_refcount(&parent)));
        let orphans = Orphans {
            chunks: id.seq,
            bytes: 10 * id.seq,
        };
        rows.push((runindex::orphan_key(id), runindex::encode_orphans(orphans)));
    }
    for (hash, reclaimed) in released {
        let head = gc::Head {
            state: gc::HeadState::Purged,
            not_before_ms: 0,
            head: *reclaimed,
            reclaimed: *reclaimed,
        };
        rows.push((gc::head_key(hash), gc::encode_head(&head)));
    }
    rows.sort();
    rows
}

/// Today's whole-map plan: the run index read at once, each child counted from all of it.
async fn oracle(
    store: &InMemory,
    rows: &[Row],
    ranges: &[Range],
    released: &Released,
) -> Vec<Counts> {
    let runs: Runs = run_entries(store, |_| ROOT.to_string(), rows, Runs::new())
        .await
        .unwrap();
    ranges
        .iter()
        .map(|r| child_counts(rows, runs.values().flatten(), *r, released).unwrap())
        .collect()
}

/// A stream hash in the lower (`0x00..`) or upper (`0x80..`) half.
fn hash(upper: bool, n: u8) -> [u8; 16] {
    let mut h = [n; 16];
    h[0] = if upper { 0x80 | n } else { n & 0x7F };
    h
}

/// **The streamed plan equals the whole-map plan.** Forty generated run indexes, with streams in
/// both halves or (every fifth) in the lower half only, each planned at the production segment
/// and at one-byte segments (every stream its own segment), hand both children exactly the
/// oracle's counts; and the pass reads every run-index entry the oracle does.
#[tokio::test(crate = "crate::test_rt")]
async fn the_streamed_plan_counts_what_the_whole_map_plan_counts() {
    let ranges = [Range::of("0"), Range::of("1")];
    for seed in 1..=40u64 {
        let one_side = seed % 5 == 0;
        let streams: Vec<[u8; 16]> = (1..=6u8)
            .map(|n| hash(!one_side && n % 2 == 0, n * 7))
            .collect();
        let store = InMemory::new();
        let objects = generated(seed, &streams);
        let mut rows = put_objects(&store, &objects).await;
        let released = [(streams[1], 20 + seed % 3 * 10)];
        rows.extend(sentinel_rows(streams[0], hash(!one_side, 0x55), &released));
        rows.sort();
        let release = Released::of(&rows).unwrap();
        let want = oracle(&store, &rows, &ranges, &release).await;
        let read: usize = objects
            .values()
            .flat_map(|o| o.values())
            .map(Vec::len)
            .sum();
        for segment in [super::SEGMENT_BYTES, 1] {
            let got = pass(
                &store,
                |_| ROOT.to_string(),
                &rows,
                (&ranges, &release, Boundaries::default()),
                segment,
            )
            .await
            .unwrap();
            assert_eq!(got.counts, want, "seed {seed}, segment {segment}");
            assert_eq!(got.read, read, "seed {seed}: every entry read once");
        }
        if one_side {
            assert!(
                want[1].refcounts.is_empty(),
                "seed {seed}: the upper child is empty"
            );
        }
    }
}

/// **The pass holds one stream's entries, not the run index.** Sixty streams of eight chunks in
/// four objects: the oracle holds all 480 entries at once; the pass at most one stream's (its eight
/// entries, a copy and a consolidation among them at most), whatever the segment.
#[tokio::test(crate = "crate::test_rt")]
async fn the_pass_holds_one_streams_entries_at_once() {
    let store = InMemory::new();
    let streams: Vec<[u8; 16]> = (0..60u8).map(|n| hash(n % 2 == 1, n)).collect();
    let mut objects: Index = BTreeMap::new();
    for (i, h) in streams.iter().enumerate() {
        for k in 0..8u64 {
            let object = ridx(1 + (k % 4));
            let run = objects.entry(object).or_default().entry(*h).or_default();
            run.push(entry(segment(1 + (i as u64 % 3)), 10 * k, 10 * k + 9));
        }
    }
    let rows = put_objects(&store, &objects).await;
    let ranges = [Range::of("0"), Range::of("1")];
    for segment in [super::SEGMENT_BYTES, 1] {
        let got = pass(
            &store,
            |_| ROOT.to_string(),
            &rows,
            (&ranges, &Released::default(), Boundaries::default()),
            segment,
        )
        .await
        .unwrap();
        assert_eq!(got.read, 480);
        assert_eq!(got.peak, 8, "segment {segment}: one stream's eight entries");
    }
}

/// **An object deleted mid-pass fails it with the store's error** (Addendum 133 (4)). One run-index
/// object names three streams; at one-byte segments its trailer, its footer and its first stream's
/// run are read, its second stream's read parks, and the object is deleted before that read lands.
/// The pass fails with the store's `NotFound`: the split rolls back on it (as on any plan error),
/// and never counts without the object.
#[tokio::test(crate = "crate::test_rt")]
async fn an_object_deleted_mid_pass_fails_it() {
    let inner = std::sync::Arc::new(InMemory::new());
    let faults = FaultStore::uniform(inner.clone(), 0x0133, FaultPlan::CLEAN);
    let streams = [hash(false, 1), hash(false, 2), hash(true, 3)];
    let mut objects: Index = BTreeMap::new();
    for h in &streams {
        place(&mut objects, (ridx(1), *h), entry(segment(1), 0, 9));
    }
    let rows = put_objects(&inner, &objects).await;
    let path = runindex::run_index_path(ROOT, ridx(1));
    let seen = faults.hold_under_after(StoreOp::Get, ObjClass::Other, &path, 3);
    let ranges = [Range::of("0"), Range::of("1")];
    let none = Released::default();
    let store: std::sync::Arc<dyn ObjectStore> = faults.clone();
    let planned = pass(
        &*store,
        |_| ROOT.to_string(),
        &rows,
        (&ranges, &none, Boundaries::default()),
        1,
    );
    let deleting = async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        while seen.load(Ordering::SeqCst) < 4 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let read = seen.load(Ordering::SeqCst);
        assert!(
            read >= 4,
            "the pass read the object {read} of 4 times within 20 s"
        );
        let gone = object_store::path::Path::from(path.as_str());
        inner.delete(&gone).await.unwrap();
        faults.release_hold();
    };
    let (failed, ()) = tokio::join!(planned, deleting);
    let why = failed
        .err()
        .expect("an object deleted mid-pass fails the pass");
    assert!(
        why.contains("not found") || why.contains("NotFound"),
        "{why}"
    );
    assert_eq!(
        seen.load(Ordering::SeqCst),
        4,
        "the trailer, the footer and the first segment read the object before its delete"
    );
}

/// **The pause reads only the runs of an object Preparing read** (Addendum 135). A pass handed the
/// boundaries an earlier pass kept counts exactly what that pass counted and reads no trailer or
/// footer; one more object written since is read whole, its trailer and footer among them. Each
/// pass keeps every object's boundaries, the new one's among them (the split's `objects=`).
#[tokio::test(crate = "crate::test_rt")]
async fn a_pass_handed_kept_boundaries_reads_only_new_objects_footers() {
    let store = InMemory::new();
    let streams = [hash(false, 1), hash(false, 2), hash(true, 3), hash(true, 4)];
    let objects = generated(11, &streams);
    let rows = put_objects(&store, &objects).await;
    let ranges = [Range::of("0"), Range::of("1")];
    let none = Released::default();
    let root = |_| ROOT.to_string();
    let first = pass(
        &store,
        root,
        &rows,
        (&ranges, &none, Boundaries::default()),
        1,
    )
    .await
    .unwrap();
    assert_eq!(first.footers_read, objects.len());
    assert_eq!(
        first.boundaries.objects(),
        objects.len(),
        "every object's boundaries kept"
    );
    let again = pass(&store, root, &rows, (&ranges, &none, first.boundaries), 1)
        .await
        .unwrap();
    assert_eq!((again.counts, again.footers_read), (first.counts, 0));
    let mut newer: Index = BTreeMap::new();
    place(
        &mut newer,
        (ridx(9), streams[0]),
        entry(segment(8), 500, 509),
    );
    let mut with_new = rows.clone();
    with_new.extend(put_objects(&store, &newer).await);
    with_new.sort();
    let after = pass(
        &store,
        root,
        &with_new,
        (&ranges, &none, again.boundaries),
        1,
    )
    .await
    .unwrap();
    assert_eq!(
        after.footers_read, 1,
        "only the new object's trailer and footer"
    );
    assert_eq!(
        after.boundaries.objects(),
        objects.len() + 1,
        "the kept objects' boundaries and the new one's"
    );
    let whole = pass(
        &store,
        root,
        &with_new,
        (&ranges, &none, Boundaries::default()),
        1,
    )
    .await
    .unwrap();
    assert_eq!(after.counts, whole.counts);
}

/// **Two chunks of one span in one segment object fail the pass, as they fail the whole-map plan**
/// (no writer makes them, `gc::live_entries`). Two run-index objects name one stream's chunk
/// `[10, 19]` of one segment object at two offsets: the oracle refuses the run index, and the pass
/// refuses it with the same error at the production segment and at one-byte segments, counting
/// neither chunk.
#[tokio::test(crate = "crate::test_rt")]
async fn two_chunks_of_one_span_in_one_object_fail_the_pass_as_the_oracle() {
    let store = InMemory::new();
    let stream = hash(false, 1);
    let mut moved = entry(segment(1), 10, 19);
    moved.chunk_off += 1;
    let mut objects: Index = BTreeMap::new();
    place(&mut objects, (ridx(1), stream), entry(segment(1), 10, 19));
    place(&mut objects, (ridx(2), stream), moved);
    let mut rows = put_objects(&store, &objects).await;
    rows.extend(sentinel_rows(stream, hash(false, 0x55), &[]));
    rows.sort();
    let ranges = [Range::of("0"), Range::of("1")];
    let none = Released::default();
    let runs: Runs = run_entries(&store, |_| ROOT.to_string(), &rows, Runs::new())
        .await
        .unwrap();
    let whole = child_counts(&rows, runs.values().flatten(), ranges[0], &none)
        .err()
        .map(|e| format!("{e:?}"));
    let refused = "two chunks hold [10, 19]";
    assert!(
        whole.as_deref().is_some_and(|e| e.contains(refused)),
        "the oracle: {whole:?}"
    );
    for segment in [super::SEGMENT_BYTES, 1] {
        let streamed = pass(
            &store,
            |_| ROOT.to_string(),
            &rows,
            (&ranges, &none, Boundaries::default()),
            segment,
        )
        .await
        .err();
        assert!(
            streamed.as_deref().is_some_and(|e| e.contains(refused)),
            "segment {segment}: {streamed:?}"
        );
    }
}

/// **A segment holds runs up to its bytes, a stream that fills it exactly included** (Addendum
/// 133: each segment holds at most its bytes, and no more segments are read than that needs).
/// Two streams of 50 bytes each at a segment of 100 bytes are one segment over the whole hash
/// space; at 99 bytes, two, cut at the second stream's hash.
#[test]
fn a_segment_holds_runs_that_fill_it_exactly() {
    let run = |n: u8| super::Run {
        hash: [n; 16],
        off: 0,
        len: 50,
        entries: 1,
        first: 0,
        last: 0,
        flags: 0,
    };
    let objects = [super::Object {
        id: ridx(1),
        len: 100,
        path: String::new(),
        runs: vec![run(1), run(2)],
    }];
    assert_eq!(
        super::segments(&objects, 100),
        [([0; 16], [0xFF; 16])],
        "one segment, filled exactly"
    );
    let below = (u128::from_be_bytes([2; 16]) - 1).to_be_bytes();
    assert_eq!(
        super::segments(&objects, 99),
        [([0; 16], below), ([2; 16], [0xFF; 16])],
        "a byte less: two, cut at the second stream's hash"
    );
}

/// **A run that differs from its footer fails, whatever its flags**: a run of the chunks `[10, 19]`
/// and `[20, 29]` decodes against the footer entry it was written with; a footer with the same
/// flags but one entry more, another first or another last each fails it.
#[test]
fn a_run_that_differs_from_its_footer_fails_whatever_its_flags() {
    use crate::spill::runindex::format;
    let entries = vec![entry(segment(1), 10, 19), entry(segment(1), 20, 29)];
    let raw = format::encode_run(&entries).unwrap();
    let run = |count: u32, first: u64, last: u64| super::Run {
        hash: [1; 16],
        off: 0,
        len: u32::try_from(raw.len()).unwrap(),
        entries: count,
        first,
        last,
        flags: format::run_flags(&entries),
    };
    assert!(
        super::decode("p", &run(2, 10, 29), &raw).is_ok(),
        "the footer agrees"
    );
    for (count, first, last) in [(3, 10, 29), (2, 11, 29), (2, 10, 28)] {
        let refused = super::decode("p", &run(count, first, last), &raw).err();
        assert_eq!(
            refused.as_deref(),
            Some("p: a run differs from its footer"),
            "a footer of {count} entries [{first}, {last}] with the run's flags"
        );
    }
}

#[tokio::test(crate = "crate::test_rt")]
async fn recount_reads_only_chronological_bytes_after_a_postings_prefix() {
    use crate::spill::runindex::format;
    let store = InMemory::new();
    let id = ridx(1);
    let mut w = ObjectWriter::new();
    let e = entry(segment(1), 0, 3);
    w.push_indexed(hash(false, 1), std::slice::from_ref(&e), 1000)
        .unwrap();
    let (suffix, trailer) = w.finish(0).unwrap().unwrap();
    let mut raw = vec![0xa5; usize::try_from(format::posting_len(1000)).unwrap()];
    let off = raw.len() as u64;
    raw.extend_from_slice(&suffix);
    let len = raw.len() as u64;
    let path = runindex::run_index_path(ROOT, id);
    store
        .put(&object_store::path::Path::from(path.as_str()), raw.into())
        .await
        .unwrap();
    let object = super::boundaries(&store, path, (id, len)).await.unwrap();
    let share = super::read_share(&store, &object, 0, 0..1).await.unwrap();
    assert_eq!(share.base, off);
    assert_eq!(share.bytes.len() as u64, trailer.footer_off - off);
    assert_eq!(format::decode_run(&share.bytes).unwrap(), [e]);
}
