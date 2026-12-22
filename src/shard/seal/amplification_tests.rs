#![cfg(test)]
//! What a sealed read costs: a ranged GET starts at the last anchor at or
//! before its window and stops at the first anchor past the window or the
//! byte budget, so its bytes exceed the pages it serves by at most about one
//! anchor span at each end (HIS-018); one read has at most eight GETs in
//! flight and fetches at most 256 chunks (HIS-017).

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rand::{SeedableRng, rngs::StdRng};

use super::Trigger;
use super::test_hooks::Hold;
use super::tests::{
    Oracle, ReadAt, append_recorded, hashes, manual, merged, random_bytes, rig_with,
};
use crate::shard::Deliver;
use crate::spill::object::ANCHOR_BYTES;

fn get(c: &AtomicU64) -> u64 {
    c.load(Ordering::Relaxed)
}

/// One record a page, this large.
const RECORD: usize = 16 << 10;
/// A page's bytes besides its record (header, tag, page table), generously.
const PAGE_OVERHEAD: u64 = 1 << 10;

/// **HIS-018.** One stream sealed in a single 8 MiB chunk of 16 KiB pages
/// (anchors every 256 KiB), read without a ring from offsets across it with
/// budgets from one byte to 1 MiB: every read's GETs ask for at most the
/// bytes of the pages it served plus two anchor spans and two pages, while
/// for a read of up to 64 KiB the whole chunk is at least eight times that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_sealed_read_fetches_at_most_an_anchor_span_beyond_its_pages() {
    let mut settings = manual();
    settings.max_pages_per_chunk = 1024;
    let rig = rig_with("amplification", settings, 0, Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xA4F);
    let hash = hashes(&mut rng, 1)[0];
    let oracle = std::sync::Mutex::new(Oracle::new());
    for _ in 0..512 {
        append_recorded(
            &rig.engine,
            &oracle,
            hash,
            vec![random_bytes(&mut rng, RECORD)],
        )
        .await;
    }
    let report = rig.engine.seal_once(Trigger::Requested).await.unwrap();
    assert_eq!((report.chunks, report.pages), (1, 512), "{report:?}");
    let sp = &rig.engine.layout.seal;
    let page = RECORD as u64 + PAGE_OVERHEAD;
    for (from, budget) in [
        (0, 1),
        (100, 1),
        (255, 64 << 10),
        (300, 300 << 10),
        (128, 1 << 20),
        (511, 1),
    ] {
        let (bytes, gets) = (get(&sp.hooks.get_bytes), get(&sp.counters.sealed_gets));
        let read = merged(
            &rig.engine,
            hash,
            ReadAt::all(from, budget),
            Deliver::Durable,
        )
        .await
        .unwrap();
        let fetched = get(&sp.hooks.get_bytes) - bytes;
        let served = read.recs.len() as u64;
        assert!(served > 0, "no progress from {from}");
        assert_eq!(read.recs.iter().next().map(|r| r.off), Some(from));
        assert_eq!(
            get(&sp.counters.sealed_gets) - gets,
            1,
            "one ranged GET for one chunk"
        );
        let bound = served * page + 2 * ANCHOR_BYTES + 2 * page;
        assert!(
            fetched <= bound,
            "from {from}, budget {budget}: fetched {fetched} B for {served} pages (bound {bound} B)"
        );
        if budget <= 64 << 10 {
            assert!(
                bound * 8 <= report.page_bytes,
                "the bound is no bound: chunk {} B",
                report.page_bytes
            );
        }
    }
    rig.engine.begin_close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn hot_postings_resume_exactly_after_the_sixty_fourth_range() {
    use super::tests::append_lane;
    use bytes::Bytes;
    let rig = super::gc_tests::gc_rig("hot-postings").await;
    let hash = [97; 16];
    for i in 0..140 {
        let key = if i % 2 == 0 { "wanted" } else { "other" };
        append_lane(&rig.engine, hash, key, vec![Bytes::from_static(b"v")]).await;
    }
    rig.engine.seal_once(Trigger::Requested).await.unwrap();
    rig.engine.fold_once().await.unwrap();
    let gets = &rig.engine.layout.seal.counters.sealed_gets;
    for (from, last, expected) in [(0, 126, 64), (127, 139, 6)] {
        let before = get(gets);
        let at = ReadAt {
            from,
            selector: Some("wanted"),
            max_bytes: 1 << 20,
        };
        let page = merged(&rig.engine, hash, at, Deliver::Durable)
            .await
            .unwrap();
        assert_eq!(get(gets) - before, expected);
        assert_eq!(page.last, Some(last));
        assert_eq!(page.completed, last == 139);
        assert_eq!(
            page.recs.iter().map(|r| r.off).collect::<Vec<_>>(),
            (from..=last).filter(|n| n % 2 == 0).collect::<Vec<_>>()
        );
    }
    rig.engine.begin_close();
}

fn tenant_in(prefix: &str) -> [u8; 16] {
    use crate::crypto::{RouteHash, SegmentHash};
    use crate::tenant::{CanonicalStreamName, ProjectId, TenantStreamRef};
    let range = crate::keyspace::range::Range::of(prefix);
    (1..200)
        .map(|i| {
            let name = CanonicalStreamName::new("events").unwrap();
            let tenant =
                TenantStreamRef::new(ProjectId::new(&format!("project-{i}")).unwrap(), name);
            crate::keyspace::entity_hash(
                &RouteHash::for_stream(&tenant),
                &SegmentHash::for_stream(&tenant, "00000000000000000000000000000001"),
            )
        })
        .find(|h| range.contains(*h))
        .unwrap()
        .bytes()
}

async fn locator_rows(db: &slatedb::Db, hash: [u8; 16]) -> Vec<(bytes::Bytes, bytes::Bytes)> {
    let prefix = crate::spill::postings::catalog::prefix(&hash);
    let mut rows = db.scan_prefix(&prefix[..], ..).await.unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        assert!(crate::spill::postings::catalog::decode(hash, &row.key, &row.value).is_some());
        out.push((row.key, row.value));
    }
    out
}

async fn projected_child(
    rig: &super::tests::Rig,
    prefix: &str,
    hash: [u8; 16],
    other: [u8; 16],
) -> slatedb::CloneSourceSpec {
    use crate::topology::split::key_bounds;
    use slatedb::config::{CheckpointOptions, CheckpointScope};
    let cp = rig
        .engine
        .db
        .create_checkpoint(CheckpointScope::All, &CheckpointOptions::default())
        .await
        .unwrap();
    let source = slatedb::CloneSourceSpec::with_checkpoint(rig.path.clone(), cp.id)
        .with_projection_range(key_bounds(prefix));
    let path = format!("{}-child-{prefix}", rig.path);
    slatedb::admin::AdminBuilder::new(path.as_str(), rig.store.clone())
        .build()
        .create_clone_builder_from_source(source)
        .build()
        .await
        .unwrap();
    let db = crate::keyspace::db_builder(path.as_str(), rig.store.clone())
        .build()
        .await
        .unwrap();
    assert_eq!(
        locator_rows(&db, hash).await,
        locator_rows(&rig.engine.db, hash).await
    );
    assert!(locator_rows(&db, other).await.is_empty());
    let cp = db
        .create_checkpoint(CheckpointScope::All, &CheckpointOptions::default())
        .await
        .unwrap();
    db.close().await.unwrap();
    slatedb::CloneSourceSpec::with_checkpoint(path, cp.id).with_projection_range(key_bounds(prefix))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn same_pk_in_two_tenants_survives_projected_children_and_union_clone() {
    use super::tests::append_lane;
    use bytes::Bytes;
    let rig = super::gc_tests::gc_rig("catalog-projection").await;
    let (a, b) = (tenant_in("0"), tenant_in("1"));
    for (hash, value) in [(a, b"A"), (b, b"B")] {
        append_lane(&rig.engine, hash, "pk=42", vec![Bytes::from_static(value)]).await;
        append_lane(
            &rig.engine,
            hash,
            "different",
            vec![Bytes::from_static(b"x")],
        )
        .await;
    }
    rig.engine.seal_once(Trigger::Requested).await.unwrap();
    rig.engine.fold_once().await.unwrap();
    for (hash, value) in [(a, b"A"), (b, b"B"), (a, b"A")] {
        let at = ReadAt {
            from: 0,
            selector: Some("pk=42"),
            max_bytes: 1024,
        };
        let page = merged(&rig.engine, hash, at, Deliver::Durable)
            .await
            .unwrap();
        assert_eq!(page.recs.len(), 1);
        assert_eq!(page.recs.iter().next().unwrap().payload.as_ref(), value);
        assert_eq!(locator_rows(&rig.engine.db, hash).await.len(), 1);
    }
    let low = projected_child(&rig, "0", a, b).await;
    let high = projected_child(&rig, "1", b, a).await;
    let path = format!("{}-union", rig.path);
    slatedb::admin::AdminBuilder::new(path.as_str(), rig.store.clone())
        .build()
        .create_clone_builder_from_source(low)
        .with_source(high)
        .build()
        .await
        .unwrap();
    let db = crate::keyspace::db_builder(path.as_str(), rig.store.clone())
        .build()
        .await
        .unwrap();
    for hash in [a, b] {
        assert_eq!(
            locator_rows(&db, hash).await,
            locator_rows(&rig.engine.db, hash).await
        );
    }
    db.close().await.unwrap();
    rig.engine.begin_close();
}

pub(super) fn force_seed_collision(
    rig: &super::tests::Rig,
    hash: [u8; 16],
    entry: &crate::spill::directory::DirEntry,
    key: &str,
) {
    use crate::spill::postings::{
        Seeded,
        seed::{Seed, fingerprint},
    };
    let mut d = rig.engine.layout.seal.directory.write().unwrap();
    let mut raw = d.seed(entry).unwrap().bytes().to_vec();
    raw[..5].copy_from_slice(&fingerprint(&hash, key));
    let seed = Seed::checked(bytes::Bytes::from(raw), entry).unwrap();
    d.insert(
        hash,
        Seeded {
            entry: entry.clone(),
            seed,
        },
    );
}

/// **HIS-017.** One stream sealed one page a chunk, 300 chunks, read without
/// a ring and with every GET parked: exactly eight are in flight at once;
/// released, the read fetches 256 chunks and serves their 256 records, and
/// the next read goes on from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_sealed_read_has_eight_gets_in_flight_and_fetches_at_most_256_chunks() {
    let mut settings = manual();
    settings.max_pages_per_chunk = 1;
    let rig = rig_with("inflight", settings, 0, Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x1F8);
    let hash = hashes(&mut rng, 1)[0];
    let oracle = std::sync::Mutex::new(Oracle::new());
    for _ in 0..300 {
        append_recorded(&rig.engine, &oracle, hash, vec![random_bytes(&mut rng, 64)]).await;
    }
    let report = rig.engine.seal_once(Trigger::Requested).await.unwrap();
    assert_eq!(report.chunks, 300, "{report:?}");
    let sp = &rig.engine.layout.seal;
    let hold = Hold::new();
    *sp.hooks.get_hold.lock().unwrap() = Some(hold.clone());
    let gets = get(&sp.counters.sealed_gets);
    let peak = async {
        let t0 = Instant::now();
        while hold.entered.load(Ordering::Acquire) < 8 {
            assert!(
                t0.elapsed() < Duration::from_secs(10),
                "the read never had eight GETs in flight"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // Long enough for a ninth GET to start if the reader allowed one.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let peak = hold.entered.load(Ordering::Acquire);
        hold.release();
        peak
    };
    let (read, peak) = tokio::join!(
        merged(
            &rig.engine,
            hash,
            ReadAt::all(0, 64 << 20),
            Deliver::Durable
        ),
        peak
    );
    let read = read.unwrap();
    assert_eq!(peak, 8, "GETs in flight at once");
    assert_eq!(
        get(&sp.counters.sealed_gets) - gets,
        256,
        "chunks one read fetches"
    );
    let offsets: Vec<u64> = read.recs.iter().map(|r| r.off).collect();
    assert_eq!(offsets, (0..256).collect::<Vec<_>>());
    assert!(
        !read.completed,
        "the read stopped at its chunk cap, not the stream's end"
    );
    let rest = merged(
        &rig.engine,
        hash,
        ReadAt::all(256, 64 << 20),
        Deliver::Durable,
    )
    .await
    .unwrap();
    assert_eq!(
        rest.recs.iter().map(|r| r.off).collect::<Vec<_>>(),
        (256..300).collect::<Vec<_>>()
    );
    rig.engine.begin_close();
}

/// Key filters can cross an offset desert in a single bounded read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_keyed_page_reaches_a_match_fifty_thousand_offsets_ahead() {
    use super::tests::append_lane;
    use bytes::Bytes;
    let rig = rig_with("far-key", manual(), 0, Duration::from_millis(2)).await;
    let hash = [12; 16];
    for _ in 0..51 {
        append_lane(
            &rig.engine,
            hash,
            "other",
            vec![Bytes::from_static(b"x"); 1000],
        )
        .await;
    }
    append_lane(&rig.engine, hash, "mine", vec![Bytes::from_static(b"hit")]).await;
    rig.engine.seal_once(Trigger::Requested).await.unwrap();
    let at = ReadAt {
        from: 0,
        selector: Some("mine"),
        max_bytes: 1 << 20,
    };
    let page = merged(&rig.engine, hash, at, Deliver::Durable)
        .await
        .unwrap();
    assert_eq!(
        page.recs.iter().map(|r| r.off).collect::<Vec<_>>(),
        [51_000]
    );
    assert_eq!(page.last, Some(51_000));
    assert!(page.completed);
    rig.engine.begin_close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_fold_publishes_an_entity_scoped_locator() {
    use super::tests::append_lane;
    use bytes::Bytes;
    let rig = rig_with("locator", manual(), 0, Duration::from_millis(2)).await;
    let hash = [3; 16];
    append_lane(&rig.engine, hash, "k", vec![Bytes::from_static(b"1")]).await;
    rig.engine.seal_once(Trigger::Requested).await.unwrap();
    rig.engine.fold_once().await.unwrap();
    let mut prefix = crate::keyspace::stream_row(&hash, 1);
    prefix.push(b'J');
    let mut rows = rig.engine.db.scan_prefix(&prefix[..], ..).await.unwrap();
    let mut count = 0;
    while rows.next().await.unwrap().is_some() {
        count += 1;
    }
    assert_eq!(count, 1, "one locator for a folded run");
    rig.engine.begin_close();
}

/// **A repeated keyed read finds its stream's locator rows in the block cache.** Eight folds leave
/// eight locators in the shard log's SST; the first keyed read scans them from the store, and the
/// second asks the store for no block of the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_repeated_locator_scan_reads_its_blocks_from_the_cache() {
    use super::tests::append_lane;
    use crate::dst::{ObjClass, StoreOp};
    let rig = super::gc_tests::gc_rig("locator-cache").await;
    let hash = [4; 16];
    for _ in 0..8 {
        append_lane(
            &rig.engine,
            hash,
            "k",
            vec![bytes::Bytes::from_static(b"v")],
        )
        .await;
        rig.engine.seal_once(Trigger::Requested).await.unwrap();
        rig.engine.fold_once().await.unwrap();
    }
    // Eight KiB between the locators and the stream's tail, which the next open reads: the
    // locators' block is not the tail's.
    let mut gap = crate::keyspace::stream_row(&hash, 1);
    gap.push(b'a');
    rig.engine.db.put(gap, [0; 8 << 10]).await.unwrap();
    rig.engine
        .db
        .flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        })
        .await
        .unwrap();
    // Opened again: its block cache starts empty.
    let rig = super::tests::reopen(rig).await;
    super::gc_tests::quiet(&rig.engine);
    let mut gets = Vec::new();
    for _ in 0..2 {
        let before = rig.fault.count(StoreOp::Get, ObjClass::Sst);
        let at = ReadAt {
            from: 0,
            selector: Some("k"),
            max_bytes: 1 << 20,
        };
        let page = merged(&rig.engine, hash, at, Deliver::Durable)
            .await
            .unwrap();
        assert_eq!(
            page.recs.iter().map(|r| r.off).collect::<Vec<_>>(),
            (0..8).collect::<Vec<_>>()
        );
        gets.push(rig.fault.count(StoreOp::Get, ObjClass::Sst) - before);
    }
    assert!(gets[0] > 0, "the first read scans the store: {gets:?}");
    assert_eq!(gets[1], 0, "SST GETs of the second read");
    rig.engine.begin_close();
}

const HITS: [u64; 3] = [17, 50_042, 100_003];

/// Build real encrypted pages in batches, avoiding a hundred thousand
/// committer round trips. Publish their K rows and use the production fold.
async fn historic_run(rig: &super::tests::Rig, hash: [u8; 16], start: u64) {
    use crate::spill::test_pages::keyed_page;
    use crate::spill::{directory, object, postings};
    use object_store::{ObjectStoreExt, PutPayload};
    let mut inputs = Vec::new();
    for i in 0..5 {
        let first = start + i * 5100;
        let pages = (first..first + 5100)
            .map(|off| {
                let key = if HITS.contains(&off) {
                    "pk=42".to_string()
                } else {
                    format!("other-{}", off % 500)
                };
                keyed_page(&hash, &key, off, &[off.to_be_bytes().to_vec()], 7)
            })
            .collect();
        inputs.push(object::ChunkInput {
            hash,
            first,
            max_ts: 7,
            pages,
        });
    }
    let summaries: Vec<_> = inputs
        .iter()
        .map(|c| postings::Summary::of(c).unwrap())
        .collect();
    let object = object::encode(&inputs).unwrap();
    let claim = rig.engine.claim_object();
    let id = claim.id;
    let path = crate::spill::object_path(&rig.engine.object_root(id.home), id);
    rig.store
        .put(
            &object_store::path::Path::from(path),
            object.parts.iter().cloned().collect::<PutPayload>(),
        )
        .await
        .unwrap();
    let rows: Vec<_> = object.chunks.iter().zip(&summaries).collect();
    let mut batch = slatedb::WriteBatch::new();
    batch.put(directory::directory_key(id), postings::encode(&rows));
    rig.engine.write_index_batch(batch).await.unwrap();
    let report = rig.engine.fold_once().await.unwrap();
    assert_eq!(report.entries, 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn three_matches_in_102000_mixed_pages_fetch_only_their_three_ranges() {
    let rig = super::gc_tests::gc_rig("historic-key").await;
    let hash = [78; 16];
    for i in 0..4 {
        historic_run(&rig, hash, i * 25_500).await;
    }
    let handle = rig.engine.stream_handle(hash).await.unwrap();
    {
        let mut state = handle.state.lock().unwrap();
        state.applied.next = 102_000;
        state.applied.absorbed = 102_000;
        state.durable.next = 102_000;
        state.durable.absorbed = 102_000;
    }
    check_historic_hits(&rig, hash).await;
    while let Some(result) = rig.engine.merge_once().await {
        result.unwrap();
    }
    assert_eq!(rig.engine.layout.seal.fold.set().len(), 1);
    check_historic_hits(&rig, hash).await;
    rig.engine.begin_close();
}

async fn check_historic_hits(rig: &super::tests::Rig, hash: [u8; 16]) {
    let sp = &rig.engine.layout.seal;
    for selector in ["absent", "pk=42"] {
        let data = get(&sp.counters.sealed_gets);
        let bytes = get(&sp.hooks.get_bytes);
        let index = get(&sp.hooks.index_gets);
        let ib = get(&sp.hooks.index_bytes);
        let page = merged(
            &rig.engine,
            hash,
            ReadAt {
                from: 0,
                selector: Some(selector),
                max_bytes: 1 << 20,
            },
            Deliver::Durable,
        )
        .await
        .unwrap();
        let want = if selector == "absent" {
            &[][..]
        } else {
            &HITS[..]
        };
        let got: Vec<_> = page
            .recs
            .iter()
            .map(|r| {
                assert_eq!(r.payload.as_ref(), r.off.to_be_bytes());
                r.off
            })
            .collect();
        assert_eq!(got, want);
        assert_eq!(page.last, Some(101_999));
        assert!(page.completed);
        assert_eq!(get(&sp.counters.sealed_gets) - data, want.len() as u64);
        assert!(get(&sp.hooks.get_bytes) - bytes <= 512 * want.len() as u64);
        assert!(get(&sp.hooks.index_gets) - index <= 12);
        assert!(get(&sp.hooks.index_bytes) - ib <= 80 << 10);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_keyed_page_stops_before_a_partial_run_at_the_index_budget() {
    use super::tests::append_lane;
    use bytes::Bytes;
    let rig = super::gc_tests::gc_rig("budget-postings").await;
    let hash = [56; 16];
    for _ in 0..24 {
        for key in ["wanted", "other"] {
            append_lane(&rig.engine, hash, key, vec![Bytes::from_static(b"v")]).await;
        }
        rig.engine.seal_once(Trigger::Requested).await.unwrap();
        rig.engine.fold_once().await.unwrap();
    }
    let hooks = &rig.engine.layout.seal.hooks;
    for (from, last) in [(0, 41), (42, 47)] {
        let before = get(&hooks.index_gets);
        let bytes = get(&hooks.index_bytes);
        let at = ReadAt {
            from,
            selector: Some("wanted"),
            max_bytes: 1 << 20,
        };
        let page = merged(&rig.engine, hash, at, Deliver::Durable)
            .await
            .unwrap();
        assert!(get(&hooks.index_gets) - before <= 64);
        assert!(get(&hooks.index_bytes) - bytes <= 1 << 20);
        assert_eq!(page.last, Some(last));
        assert_eq!(page.completed, last == 47);
        assert_eq!(
            page.recs.iter().map(|r| r.off).collect::<Vec<_>>(),
            (from..=last).step_by(2).collect::<Vec<_>>()
        );
    }
    rig.engine.begin_close();
}

#[test]
fn catalog_checksum_golden_and_decode_rejects_every_boundary() {
    use crate::spill::crc32c::crc32c;
    use crate::spill::object::ObjectId;
    use crate::spill::postings::catalog;
    use crate::spill::runindex::format::{
        DENSE, FooterEntry, InlineBloom, MAX_LEVEL, TRAILER_LEN, posting_len,
    };
    use crate::spill::runindex::{Orphans, Pointer};

    let hash = [0x61; 16];
    let p = Pointer {
        id: ObjectId {
            home: 1,
            epoch: 2,
            seq: 3,
        },
        level: MAX_LEVEL,
        len: 100 + 20 + TRAILER_LEN as u64,
        footer_off: 120,
        footer_len: 10,
        runs: 1,
        entries: 1,
        seals: 1,
        orphans: Orphans::default(),
        created_ms: 0,
    };
    let f = FooterEntry {
        hash,
        run_off: 100,
        run_len: 20,
        first: 7,
        last: 7,
        entries: 1,
        flags: DENSE,
        bloom: InlineBloom::new(&[0xAB; 9]),
        posting_count: 1,
    };
    let (key, val) = catalog::encode(&p, &f, 0);
    let body = &val[..val.len() - 4];
    let want_crc = crc32c(&[key.as_slice(), body].concat());
    assert_ne!(want_crc, 0);
    assert_ne!(want_crc, 1);
    assert_eq!(&val[val.len() - 4..], &want_crc.to_be_bytes());
    assert!(
        catalog::decode(hash, &key, &val).is_some(),
        "exact boundaries (first==last, bloom=9, run_off+run_len+TRAILER==len) must decode"
    );

    let re_crc = |mut v: Vec<u8>| {
        let len = v.len();
        let c = crc32c(&[key.as_slice(), &v[..len - 4]].concat());
        v[len - 4..].copy_from_slice(&c.to_be_bytes());
        v
    };
    let patch_u64 = |off: usize, n: u64| {
        let mut v = val.clone();
        v[off..off + 8].copy_from_slice(&n.to_be_bytes());
        re_crc(v)
    };
    let patch_u32 = |off: usize, n: u32| {
        let mut v = val.clone();
        v[off..off + 4].copy_from_slice(&n.to_be_bytes());
        re_crc(v)
    };
    let mut bad_flags = val.clone();
    bad_flags[2] = 0x80;
    assert!(catalog::decode(hash, &key, &re_crc(bad_flags)).is_none());

    let mut bad_level = val.clone();
    bad_level[1] = MAX_LEVEL + 1;
    assert!(catalog::decode(hash, &key, &re_crc(bad_level)).is_none());

    assert!(
        catalog::decode(hash, &key, &patch_u64(4, 8)).is_none(),
        "first > last"
    );
    assert!(
        catalog::decode(hash, &key, &patch_u32(48, 0)).is_none(),
        "entries == 0"
    );

    let mut big_bloom = val[..val.len() - 4].to_vec();
    big_bloom.push(0xCC);
    big_bloom.extend_from_slice(&[0; 4]);
    assert!(
        catalog::decode(hash, &key, &re_crc(big_bloom)).is_none(),
        "bloom > 9"
    );

    assert!(
        catalog::decode(hash, &key, &patch_u64(36, posting_len(1) + 1)).is_none(),
        "bytes != posting_len"
    );
    assert!(
        catalog::decode(hash, &key, &patch_u64(28, 100)).is_none(),
        "base + bytes > run_off"
    );
    assert!(
        catalog::decode(hash, &key, &patch_u32(44, 4)).is_none(),
        "run_len <= 4"
    );
    assert!(
        catalog::decode(hash, &key, &patch_u64(12, p.len - 1)).is_none(),
        "run_off + run_len + TRAILER > len"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn keyed_window_plan_run_cache_and_locator_boundaries() {
    let rig = rig_with("keyed-guards", manual(), 0, Duration::from_millis(2)).await;
    rig.engine.test_keyed_guards().await;
    rig.engine.begin_close();
}
