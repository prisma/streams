#![cfg(test)]
//! Merges (DESIGN-6A §2.3): which objects the next merge takes (each
//! input at most a quarter of the budget, together at most half, at least
//! two, `fan_in` of the lowest level that has them); what the merged object
//! keeps and counts; and that the loop's merge step merges until none is
//! due.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rand::{SeedableRng, rngs::StdRng};

use super::merge::{Input, merge_inputs, merged};
use super::{FoldSettings, Reclaimed, finish};
use crate::shard::seal::Trigger;
use crate::shard::seal::tests::{append_recorded, manual, random_bytes, rig_with};
use crate::spill::directory::{DirEntry, KeySummary};
use crate::spill::object::ObjectId;
use crate::spill::runindex::format::{self, ObjectWriter, TRAILER_LEN};
use crate::spill::runindex::{Orphans, Pointer};

fn pointer(seq: u64, level: u8, len: u64) -> (ObjectId, Pointer) {
    let id = ObjectId {
        home: 0,
        epoch: 1,
        seq,
    };
    let p = Pointer {
        id,
        level,
        len,
        footer_off: 0,
        footer_len: 0,
        runs: 1,
        entries: 1,
        seals: 1,
        orphans: Orphans::default(),
        created_ms: 0,
    };
    (id, p)
}

/// The sequence numbers of the next merge's inputs over objects of
/// `(level, len)`, numbered from 1, under a 1000-byte budget.
fn picked(objects: &[(u8, u64)], fan_in: [usize; 2]) -> Option<Vec<u64>> {
    let set: BTreeMap<ObjectId, Pointer> = (1..)
        .zip(objects)
        .map(|(seq, &(level, len))| pointer(seq, level, len))
        .collect();
    let s = FoldSettings {
        fan_in,
        merge_bytes: 1000,
        ..FoldSettings::default()
    };
    merge_inputs(&set, &s).map(|inputs| inputs.iter().map(|p| p.id.seq).collect())
}

#[test]
fn a_merge_takes_the_oldest_inputs_within_its_budget() {
    assert_eq!(picked(&[(0, 100), (0, 100)], [2, 2]), Some(vec![1, 2]));
    assert_eq!(picked(&[(0, 100)], [2, 2]), None, "one object is no merge");
    assert_eq!(
        picked(&[(0, 251), (0, 100), (0, 100)], [2, 2]),
        Some(vec![2, 3]),
        "an object over a quarter of the budget is never an input"
    );
    assert_eq!(
        picked(&[(0, 200), (0, 200), (0, 100)], [3, 2]),
        Some(vec![1, 2, 3]),
        "inputs filling exactly half the budget"
    );
    assert_eq!(
        picked(&[(0, 250), (0, 250), (0, 250)], [3, 2]),
        Some(vec![1, 2]),
        "the inputs stop before passing half the budget"
    );
    assert_eq!(
        picked(&[(1, 100), (0, 100), (1, 100)], [3, 2]),
        Some(vec![1, 3]),
        "a level short of its fan-in waits; the next level merges"
    );
    assert_eq!(
        picked(&[(2, 100), (2, 100)], [2, 2]),
        None,
        "daily objects never merge"
    );
}

fn entry(seq: u64, first: u64, last: u64) -> DirEntry {
    DirEntry {
        object: ObjectId {
            home: 0,
            epoch: 1,
            seq,
        },
        chunk_off: 0,
        chunk_len: 100,
        first,
        last,
        page_count: 1,
        max_ts_ms: 0,
        keys: KeySummary::Keys(vec![1]),
        anchors: Vec::new(),
    }
}

/// An input object of `streams`, read back as a merge reads it.
fn input(seq: u64, seals: u64, orphans: Orphans, streams: &[([u8; 16], Vec<DirEntry>)]) -> Input {
    let mut writer = ObjectWriter::new();
    for (hash, entries) in streams {
        writer.push(*hash, entries).unwrap();
    }
    let built = finish(
        ObjectId {
            home: 0,
            epoch: 1,
            seq,
        },
        writer,
        0,
        seals,
        orphans,
    )
    .unwrap()
    .unwrap();
    let body = Bytes::from(built.bytes);
    let split = body.len() - TRAILER_LEN;
    let (trailer, crc) = format::decode_trailer(&body[split..]).unwrap();
    let start = usize::try_from(trailer.footer_off).unwrap();
    let footer = format::checked_footer(&body[start..split], &trailer, crc).unwrap();
    Input {
        pointer: built.pointer,
        path: String::new(),
        base: 0,
        offsets: BTreeMap::new(),
        body,
        footer,
    }
}

#[test]
fn a_merge_drops_the_entries_a_later_chunk_contains_and_sums_its_inputs() {
    let (a, b) = ([0xA1; 16], [0xB2; 16]);
    let o = |chunks, bytes| Orphans { chunks, bytes };
    let inputs = [
        input(
            10,
            2,
            o(1, 10),
            &[
                (a, vec![entry(1, 0, 3), entry(2, 4, 7)]),
                (b, vec![entry(3, 0, 0)]),
            ],
        ),
        input(11, 3, o(2, 20), &[(a, vec![entry(4, 0, 7)])]),
    ];
    let built = merged(
        ObjectId {
            home: 0,
            epoch: 1,
            seq: 12,
        },
        1,
        &inputs,
        &Reclaimed::new(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(built.dropped, 2, "the two chunks the joined one holds");
    let p = &built.pointer;
    assert_eq!((p.level, p.runs, p.entries, p.seals), (1, 2, 2, 5));
    assert_eq!(p.orphans, o(3, 30));
    let reclaimed = Reclaimed::from([(a, 8)]);
    let built = merged(
        ObjectId {
            home: 0,
            epoch: 1,
            seq: 13,
        },
        1,
        &inputs,
        &reclaimed,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        (built.dropped, built.pointer.runs, built.pointer.entries),
        (3, 1, 1),
        "a dead stream's entries below its reclaimed offset leave too"
    );
}

/// The loop's merge step merges until none is due: four fold objects
/// under a fan-in of two become one daily object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_merge_step_merges_until_none_is_due() {
    let rig = rig_with("merge-logged", manual(), 0, Duration::from_millis(2)).await;
    rig.engine.layout.seal.fold.configure(|s| {
        s.fan_in = [2, 2];
        s.auto = false;
    });
    let oracle = std::sync::Mutex::new(crate::shard::seal::tests::Oracle::new());
    let mut rng = StdRng::seed_from_u64(0x3E6);
    for _ in 0..4 {
        let records = vec![random_bytes(&mut rng, 300)];
        append_recorded(&rig.engine, &oracle, [0x3E; 16], records).await;
        rig.engine.seal_once(Trigger::Requested).await.unwrap();
        rig.engine.fold_once().await.unwrap();
    }
    let levels = |engine: &Arc<crate::shard::ShardEngine>| {
        let set = engine.layout.seal.fold.set();
        set.values().map(|p| p.level).collect::<Vec<_>>()
    };
    assert_eq!(levels(&rig.engine), vec![0; 4]);
    tokio::time::timeout(Duration::from_secs(10), rig.engine.merge_logged())
        .await
        .expect("the merges settle");
    assert_eq!(levels(&rig.engine), vec![2]);
    rig.engine.begin_close();
}

/// The run of `hash` a built object holds, read back.
fn run_of(built: &super::Built, hash: [u8; 16]) -> Vec<DirEntry> {
    let body = &built.bytes;
    let split = body.len() - TRAILER_LEN;
    let (trailer, crc) = format::decode_trailer(&body[split..]).unwrap();
    let start = usize::try_from(trailer.footer_off).unwrap();
    let footer = format::checked_footer(&body[start..split], &trailer, crc).unwrap();
    let f = footer
        .iter()
        .find(|f| f.hash == hash)
        .expect("a run of the stream");
    let at = usize::try_from(f.run_off).unwrap();
    format::decode_run(&body[at..at + f.run_len as usize]).unwrap()
}

/// Of a chunk and a copy of it (one span, two objects: the cleaner,
/// `seal::gc::clean`), a fold and a merge keep the copy, whichever comes
/// first in their input.
#[test]
fn a_fold_and_a_merge_keep_the_newer_of_two_chunks_of_one_span() {
    for (x, y) in [(5, 9), (9, 5)] {
        let (kept, dropped) = super::kept_entries(vec![entry(x, 0, 7), entry(y, 0, 7)], None);
        let objects: Vec<u64> = kept.iter().map(|e| e.object.seq).collect();
        assert_eq!((objects, dropped), (vec![9], 1), "fold of {x}, {y}");
        let a = [0xC3; 16];
        let none = Orphans {
            chunks: 0,
            bytes: 0,
        };
        let inputs = [
            input(20, 1, none, &[(a, vec![entry(x, 0, 7)])]),
            input(21, 1, none, &[(a, vec![entry(y, 0, 7)])]),
        ];
        let id = ObjectId {
            home: 0,
            epoch: 1,
            seq: 22,
        };
        let built = merged(id, 1, &inputs, &Reclaimed::new()).unwrap().unwrap();
        let objects: Vec<u64> = run_of(&built, a).iter().map(|e| e.object.seq).collect();
        assert_eq!((objects, built.dropped), (vec![9], 1), "merge of {x}, {y}");
    }
}

/// A split child (range `"0"`) merges run-index objects that also list its
/// sibling's streams: the merged object keeps only the child's own streams
/// (S6-DESIGN rev 6 §3.1), so it never carries the other half's entries.
/// The streams' hashes are the registry's entity hashes of a stream it
/// routes inside the range and one it routes outside.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_childs_merge_keeps_only_its_own_ranges_streams() {
    let own = crate::shard::seal::minted::stream_routed("0", true, "own");
    let sibling = crate::shard::seal::minted::stream_routed("0", false, "sibling");
    let rig = rig_with("merge-range", manual(), 0, Duration::from_millis(2)).await;
    rig.engine.layout.seal.fold.configure(|s| {
        s.fan_in = [2, 2];
        s.auto = false;
    });
    let oracle = std::sync::Mutex::new(crate::shard::seal::tests::Oracle::new());
    let mut rng = StdRng::seed_from_u64(0x3E7);
    for _ in 0..2 {
        for hash in [own, sibling] {
            let records = vec![random_bytes(&mut rng, 300)];
            append_recorded(&rig.engine, &oracle, hash, records).await;
        }
        rig.engine.seal_once(Trigger::Requested).await.unwrap();
        rig.engine.fold_once().await.unwrap();
    }
    assert_eq!(rig.engine.index_entries(sibling).await.unwrap().len(), 2);
    *rig.engine.gc_state().range_override.lock().unwrap() =
        Some(crate::keyspace::range::Range::of("0"));
    let merge = rig.engine.merge_once().await.expect("a merge is due");
    let merged = merge.unwrap().expect("one merged object");
    assert_eq!(rig.engine.layout.seal.fold.set().len(), 1);
    assert_eq!(rig.engine.index_entries(own).await.unwrap().len(), 2);
    let footer = rig.engine.fetch_footer(&merged).await.unwrap();
    let carried: Vec<_> = footer.iter().map(|f| (f.hash, f.entries)).collect();
    assert_eq!(carried, [(own, 2)], "the sibling's entries are not carried");
    rig.engine.begin_close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_multipart_merge_streams_postings_larger_than_the_input_cap() {
    use super::postings::{Segment, Source};
    use crate::spill::object::{CHUNK_CRC_LEN, CHUNK_HEADER_LEN, DIR_ENTRY_LEN};
    use crate::spill::postings::seed::Seed;
    use object_store::ObjectStoreExt;
    let rig = rig_with("posting-merge", manual(), 0, Duration::from_millis(2)).await;
    let engine = &rig.engine;
    let fs = engine.fold_state();
    fs.configure(|s| {
        s.auto = false;
        s.fan_in = [2, 2];
    });
    let hash = [32; 16];
    let mut first = 0;
    for count in [260_000u32, 1000] {
        let mut e = entry(100 + first, first, first + u64::from(count) - 1);
        e.keys = KeySummary::Keys(vec![1, 2]);
        e.page_count = count;
        e.chunk_len =
            u32::try_from(CHUNK_HEADER_LEN + CHUNK_CRC_LEN + (DIR_ENTRY_LEN + 1) * count as usize)
                .unwrap();
        let mut bytes = Vec::new();
        for i in 0..count {
            bytes.extend_from_slice(&i.reverse_bits().to_be_bytes());
            bytes.extend_from_slice(&[0, 1, 1]);
        }
        let seed = Seed::checked(Bytes::from(bytes), &e).unwrap();
        let mut writer = ObjectWriter::new();
        writer
            .push_indexed(hash, std::slice::from_ref(&e), count)
            .unwrap();
        let claim = engine.claim_object();
        let mut built = finish(claim.id, writer, 0, 1, Orphans::default())
            .unwrap()
            .unwrap();
        built.segments.push(Segment {
            count,
            source: Source::Seeds(vec![(0, e, seed)]),
        });
        engine.put_verified(&mut built).await.unwrap();
        publish_synthetic(engine, &built).await;
        first += u64::from(count);
    }
    let merged = engine.merge_once().await.unwrap().unwrap().unwrap();
    assert!(merged.len > 8 << 20);
    let footer = engine.fetch_footer(&merged).await.unwrap();
    assert_eq!(footer[0].posting_count, 261_000);
    assert_eq!(footer[0].run_off, format::posting_len(261_000));
    let path = object_store::path::Path::from(engine.run_index_path(merged.id));
    let object = engine.data_store.get(&path).await.unwrap();
    let body = object.bytes().await.unwrap();
    let at = usize::try_from(footer[0].run_off).unwrap();
    let run = &body[at..at + footer[0].run_len as usize];
    let runs = format::decode_run(run).unwrap();
    assert_eq!(
        runs.iter().map(|e| e.first).collect::<Vec<_>>(),
        [0, 260_000]
    );
    engine.begin_close();
}

#[test]
fn merge_inputs_charges_full_len_at_exact_eight_mib_boundary() {
    let mut set = BTreeMap::new();
    for seq in [1u64, 2] {
        let (id, mut p) = pointer(seq, 0, 8 << 20);
        p.footer_len = 64;
        p.entries = 1;
        set.insert(id, p);
    }
    let s = FoldSettings {
        fan_in: [2, 2],
        merge_bytes: 1000,
        ..FoldSettings::default()
    };
    assert!(
        merge_inputs(&set, &s).is_none(),
        "len == 8 MiB uses full len, not streaming suffix charge"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn postings_sink_output_and_two_stream_merge_preserve_bases() {
    use crate::shard::Deliver;
    use crate::shard::seal::tests::{ReadAt, append_lane, merged as read_merged};
    let rig = rig_with("postings-2stream", manual(), 0, Duration::from_millis(2)).await;
    let engine = &rig.engine;
    super::postings::test_sink_and_output_guards(engine).await;

    let fs = engine.fold_state();
    fs.configure(|s| {
        s.auto = false;
        s.fan_in = [2, 2];
    });
    let (h1, h2) = ([0x11; 16], [0x22; 16]);
    for round in 0..2u8 {
        for (h, key) in [(h1, "ka"), (h1, "kb"), (h2, "ka"), (h2, "kb")] {
            append_lane(engine, h, key, vec![Bytes::from(vec![round, 7])]).await;
        }
        engine.seal_once(Trigger::Requested).await.unwrap();
        engine.fold_once().await.unwrap();
    }
    let merged_ptr = engine.merge_once().await.unwrap().unwrap().unwrap();
    assert_eq!(merged_ptr.runs, 2);
    for h in [h1, h2] {
        let page = read_merged(
            engine,
            h,
            ReadAt {
                from: 0,
                selector: Some("kb"),
                max_bytes: 1 << 20,
            },
            Deliver::Durable,
        )
        .await
        .unwrap();
        assert_eq!(
            page.recs.iter().map(|r| r.off).collect::<Vec<_>>(),
            vec![1, 3],
            "stream {h:?} postings must keep non-zero base across fold and merge"
        );
    }
    engine.begin_close();
}

/// Bloom-heavy >8 MiB run-index objects (Astra #11): an object whose real
/// chronological suffix exceeds `merge_bytes / 4` (even when `footer_len +
/// entries * 64` undercounts it) must be excluded by exact suffix sizing so
/// remaining eligible objects at the same level still merge cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn merge_excludes_oversized_bloom_suffix_and_packs_exact_suffix_within_budget() {
    use super::postings::{Segment, Source};
    use crate::spill::object::{CHUNK_CRC_LEN, CHUNK_HEADER_LEN, DIR_ENTRY_LEN};
    use crate::spill::postings::seed::Seed;

    let rig = rig_with("bloom-suffix-cap", manual(), 0, Duration::from_millis(2)).await;
    let engine = &rig.engine;
    let fs = engine.fold_state();
    fs.configure(|s| {
        s.auto = false;
        s.fan_in = [2, 2];
        s.merge_bytes = 2400; // item_cap = 600, half_budget = 1200
    });
    let hash = [0x44; 16];

    // Object 1: >8 MiB via 260,000 postings + 4 incompressible bloom DirEntries (>1,200 B suffix).
    let mut rng = StdRng::seed_from_u64(11);
    let count = 260_000u32;
    let mut e0 = entry(10, 0, u64::from(count) - 1);
    e0.keys = KeySummary::Bloom(random_bytes(&mut rng, 256).to_vec());
    e0.page_count = count;
    e0.chunk_len =
        u32::try_from(CHUNK_HEADER_LEN + CHUNK_CRC_LEN + (DIR_ENTRY_LEN + 1) * count as usize)
            .unwrap();
    let mut bytes = Vec::with_capacity(count as usize * 7);
    for i in 0..count {
        bytes.extend_from_slice(&i.reverse_bits().to_be_bytes());
        bytes.extend_from_slice(&[0, 1, 1]);
    }
    let seed = Seed::checked(Bytes::from(bytes), &e0).unwrap();
    let mut run1 = vec![e0.clone()];
    for k in 1..6u64 {
        let mut ek = entry(10 + k, u64::from(count) + k, u64::from(count) + k);
        ek.keys = KeySummary::Bloom(random_bytes(&mut rng, 256).to_vec());
        ek.page_count = 0;
        run1.push(ek);
    }
    let mut w1 = ObjectWriter::new();
    w1.push_indexed(hash, &run1, count).unwrap();
    let c1 = engine.claim_object();
    let mut b1 = finish(c1.id, w1, 0, 1, Orphans::default())
        .unwrap()
        .unwrap();
    b1.segments.push(Segment {
        count,
        source: Source::Seeds(vec![(0, e0, seed)]),
    });
    engine.put_verified(&mut b1).await.unwrap();
    assert!(b1.pointer.len > 8 << 20);
    let obj1_id = c1.id;
    publish_synthetic(engine, &b1).await;

    // Objects 2 & 3: small valid level-0 run-index objects; set `merge_bytes`
    // so their exact chronological suffix equals `item_cap` (`merge_bytes / 4`).
    let mut small_suffix = 0u64;
    for (idx, first) in [(2u64, 500_000u64), (3, 500_010)] {
        let e = entry(100 + idx, first, first);
        let mut w = ObjectWriter::new();
        w.push(hash, std::slice::from_ref(&e)).unwrap();
        let claim = engine.claim_object();
        let mut b = finish(claim.id, w, 0, 1, Orphans::default())
            .unwrap()
            .unwrap();
        engine.put_verified(&mut b).await.unwrap();
        small_suffix = small_suffix.max(b.pointer.footer_off);
        publish_synthetic(engine, &b).await;
    }
    fs.configure(|s| {
        s.merge_bytes = small_suffix * 4;
    });

    let merged = engine
        .merge_once()
        .await
        .expect("objects 2 and 3 must merge even with oversized object 1 present")
        .expect("exact suffix sizing must not fail with merge suffix exceeds budget")
        .expect("merged pointer");
    assert_eq!(merged.level, 1);
    assert_eq!(merged.entries, 2);
    assert!(
        fs.set().contains_key(&obj1_id),
        "oversized object 1 stays untouched"
    );
    engine.begin_close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn select_merge_inputs_enforces_item_cap_and_half_budget() {
    let rig = rig_with("merge-cap-half", manual(), 0, Duration::from_millis(2)).await;
    let engine = &rig.engine;
    let fs = engine.fold_state();
    fs.configure(|s| {
        s.auto = false;
        s.fan_in = [3, 2];
    });
    let hash = [0x45; 16];
    let mut small_off = 0u64;
    for idx in 0..3u64 {
        let e = entry(10 + idx, idx * 10, idx * 10);
        let mut w = ObjectWriter::new();
        w.push(hash, std::slice::from_ref(&e)).unwrap();
        let claim = engine.claim_object();
        let mut b = finish(claim.id, w, 0, 1, Orphans::default())
            .unwrap()
            .unwrap();
        engine.put_verified(&mut b).await.unwrap();
        small_off = small_off.max(b.pointer.footer_off);
        publish_synthetic(engine, &b).await;
    }
    // item_cap = small_off, half_budget = 2 * small_off: 3 eligible objects with fan_in = 3 pack only 2.
    fs.configure(|s| s.merge_bytes = small_off * 4);
    let merged = engine.merge_once().await.unwrap().unwrap().unwrap();
    assert_eq!(merged.entries, 2, "half_budget must cap batch to 2 objects");
    assert_eq!(
        fs.set().len(),
        2,
        "one level-0 object and one level-1 remain"
    );

    // One medium object (> item_cap) + one small object whose sum fits half_budget:
    // item_cap must exclude the medium object so level-0 stays below fan_in = 2.
    let mut rng = StdRng::seed_from_u64(45);
    let mut e_med = entry(99, 1000, 1000);
    e_med.keys = KeySummary::Bloom(random_bytes(&mut rng, 48).to_vec());
    let mut w_med = ObjectWriter::new();
    w_med.push(hash, std::slice::from_ref(&e_med)).unwrap();
    let claim_med = engine.claim_object();
    let mut b_med = finish(claim_med.id, w_med, 0, 1, Orphans::default())
        .unwrap()
        .unwrap();
    engine.put_verified(&mut b_med).await.unwrap();
    let med_off = b_med.pointer.footer_off;
    assert!(
        med_off > small_off && med_off + small_off <= (med_off - 1) * 2,
        "med_off={med_off} small_off={small_off}"
    );
    fs.replace_set(|set| {
        set.retain(|_, p| p.level == 0);
    });
    publish_synthetic(engine, &b_med).await;
    fs.configure(|s| {
        s.fan_in = [2, 2];
        s.merge_bytes = (med_off - 1) * 4;
    });
    assert!(
        engine.merge_once().await.is_none(),
        "item_cap (merge_bytes / 4) must exclude medium object even when sum <= half_budget"
    );
    engine.begin_close();
}

async fn publish_synthetic(engine: &Arc<crate::shard::ShardEngine>, built: &super::Built) {
    let mut batch = slatedb::WriteBatch::new();
    super::stage_locators(&mut batch, built).unwrap();
    batch.put(
        crate::spill::runindex::pointer_key(built.pointer.id),
        crate::spill::runindex::encode_pointer(&built.pointer),
    );
    engine.db.write(batch).await.unwrap();
    engine.fold_state().replace_set(|set| {
        set.insert(built.pointer.id, built.pointer.clone());
    });
}

/// Regression test for `S-2`: after a split (`CopyToBoth` on `'I'`), an
/// asymmetric L0->L1 merge on one child, and a shard merge (`MergeRule::Union`
/// on `'I'`), the merged shard holds an inherited L0 run `R0` whose `'J'`
/// locator for stream `h0` was already deleted by the child's merge. Merging
/// `R0` on the merged shard must NOT resurrect `h0` (nor duplicate `'J'`
/// locators).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn merge_skips_unlocated_inherited_runs() {
    use crate::shard::seal::tests::append_lane;
    use crate::spill::gc::{Head, encode_head, head_key};
    use crate::spill::postings::catalog;

    let rig = rig_with("s2-merge-dup", manual(), 0, Duration::from_millis(2)).await;
    let engine = &rig.engine;
    engine.fold_state().configure(|s| {
        s.auto = false;
        s.fan_in = [2, 2];
    });
    let (h0, h1, h_trim) = ([0x51; 16], [0x52; 16], [0x53; 16]);
    for round in 0..2u8 {
        for h in [h0, h1, h_trim] {
            append_lane(engine, h, "ka", vec![Bytes::from(vec![round, 1])]).await;
            append_lane(engine, h, "kb", vec![Bytes::from(vec![round, 2])]).await;
        }
        engine.seal_once(Trigger::Requested).await.unwrap();
        engine.fold_once().await.unwrap();
    }
    let l0: Vec<Pointer> = engine.fold_state().set().values().cloned().collect();
    assert_eq!(l0.len(), 2);
    let r0 = &l0[0];
    let f0 = engine.fetch_footer(r0).await.unwrap();
    let f_h0 = f0.iter().find(|f| f.hash == h0).unwrap();
    let f_trim = f0.iter().find(|f| f.hash == h_trim).unwrap();
    engine.db.delete(catalog::key(f_h0, r0.id)).await.unwrap();
    engine.db.delete(catalog::key(f_trim, r0.id)).await.unwrap();
    engine
        .db
        .put(
            head_key(&h_trim),
            encode_head(&Head::trimming(f_trim.last, f_trim.last)),
        )
        .await
        .unwrap();
    engine.db.flush().await.unwrap();
    engine.gc_state().signal_heads();

    let l1 = engine.merge_once().await.unwrap().unwrap().unwrap();
    let l1_footer = engine.fetch_footer(&l1).await.unwrap();
    let h0_l1 = l1_footer.iter().find(|f| f.hash == h0).unwrap();
    let trim_l1 = l1_footer.iter().find(|f| f.hash == h_trim).unwrap();
    assert_eq!(
        h0_l1.entries, 1,
        "r0's already-merged h0 entry must not be resurrected into L1"
    );
    assert_eq!(
        trim_l1.entries, 1,
        "r0's already-merged h_trim entry with reclaimed == last must not be resurrected"
    );
    engine.begin_close();
}

/// Defense-in-depth for `S-2`: when two mixed-key inputs carry the exact same
/// `(object, chunk_off)` chunk, `merged()` assigns its ordinal to at most one
/// posting cursor so L1->L2 compaction never wedges with `invalid posting stream`.
#[test]
fn merged_assigns_duplicate_mixed_key_chunk_ordinal_once() {
    let h0 = [0x51; 16];
    let mut e = entry(77, 0, 1);
    e.keys = KeySummary::Keys(vec![1, 2]);
    e.page_count = 2;
    let make_indexed = |seq: u64| {
        let mut w = ObjectWriter::new();
        w.push_indexed(h0, std::slice::from_ref(&e), 2).unwrap();
        let b = finish(
            ObjectId {
                home: 0,
                epoch: 1,
                seq,
            },
            w,
            1,
            1,
            Orphans::default(),
        )
        .unwrap()
        .unwrap();
        let base = format::posting_len(2);
        let body = Bytes::from(b.bytes);
        let split = body.len() - TRAILER_LEN;
        let (trailer, crc) = format::decode_trailer(&body[split..]).unwrap();
        let start = usize::try_from(trailer.footer_off - base).unwrap();
        let footer = format::checked_footer(&body[start..split], &trailer, crc).unwrap();
        Input {
            pointer: b.pointer,
            path: String::new(),
            base,
            offsets: BTreeMap::from([(h0, 0)]),
            body,
            footer,
        }
    };
    let dup_inputs = [make_indexed(80), make_indexed(81)];
    let built = merged(
        ObjectId {
            home: 0,
            epoch: 1,
            seq: 82,
        },
        2,
        &dup_inputs,
        &Reclaimed::new(),
    )
    .unwrap()
    .unwrap();
    let super::postings::Source::Runs(cursors) = &built.segments[0].source else {
        panic!("expected runs source");
    };
    assert_eq!(cursors[0].remap, vec![Some(0)]);
    assert_eq!(
        cursors[1].remap,
        vec![None],
        "duplicate mixed-key chunk must be claimed by at most one cursor"
    );
}
