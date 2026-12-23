#![cfg(test)]
//! What a stream's locator rows (`spill::postings::catalog`) save and what
//! they must outlive:
//! - a stream of at most four small chunks is read, whole or by key, with no
//!   GET of the run-index object it was folded into, by an owner whose caches
//!   are cold; a fifth chunk costs one;
//! - a purge finds its chunks by them, and reads no object's footer, which
//!   has an entry for every stream of the shard; stopped between two batches,
//!   or before its first with a fold after it, it finds the rest after a
//!   restart, and its last batch deletes them;
//! - a cleaner's joined copy in a later run wins over the originals an
//!   earlier run holds;
//! - each names its own stream's postings in the object;
//! - a merge that is not due asks each object's footer once.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use rand::{SeedableRng, rngs::StdRng};

use super::Trigger;
use super::gc::purge::PurgeOutcome;
use super::gc_tests::{audit, copy_everything, gc_rig, purge_now, quiet, rounds};
use super::tests::{
    Oracle, ReadAt, Rig, append_lane, append_recorded, merged, random_bytes, read_back, reopen,
};
use crate::shard::Deliver;
use crate::spill::postings::catalog::{self, Locator};

const SMALL: [u8; 16] = [0x31; 16];
const LARGE: [u8; 16] = [0x32; 16];

fn get(c: &AtomicU64) -> u64 {
    c.load(Ordering::Relaxed)
}

/// `rig` under a new owner, its caches cold and its loops the test's.
async fn cold(rig: Rig) -> Rig {
    let rig = reopen(rig).await;
    quiet(&rig.engine);
    rig
}

/// Seals `hash`'s next message, of key `k`, as a chunk of its own.
async fn chunk(rig: &Rig, hash: [u8; 16], n: u8) {
    append_lane(&rig.engine, hash, "k", vec![Bytes::from(vec![n; 32])]).await;
    let seal = rig.engine.seal_once(Trigger::Requested).await.unwrap();
    assert_eq!((seal.chunks, seal.pages), (1, 1));
}

/// The locator rows of `hash`.
async fn locators(rig: &Rig, hash: [u8; 16]) -> Vec<Locator> {
    let prefix = catalog::prefix(&hash);
    let mut rows = rig.engine.db.scan_prefix(&prefix[..], ..).await.unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        out.push(catalog::decode(hash, &row.key, &row.value).unwrap());
    }
    out
}

/// **A few small chunks are read from the stream's own row**: no GET of the
/// run-index object they were folded into, whole or by key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_stream_of_four_chunks_is_read_with_no_get_of_its_run_index() {
    let rig = gc_rig("loc-inline").await;
    for n in 0..4 {
        chunk(&rig, SMALL, n).await;
        chunk(&rig, LARGE, n).await;
    }
    chunk(&rig, LARGE, 4).await;
    rig.engine.fold_once().await.unwrap();
    let rig = cold(rig).await;
    let gets = &rig.engine.layout.seal.hooks.index_gets;
    for (hash, chunks, cost) in [(SMALL, 4, 0), (LARGE, 5, 1)] {
        let before = get(gets);
        for selector in [None, Some("k")] {
            let at = ReadAt {
                from: 0,
                selector,
                max_bytes: 1 << 20,
            };
            let page = merged(&rig.engine, hash, at, Deliver::Durable)
                .await
                .unwrap();
            let read: Vec<_> = page.recs.iter().map(|r| (r.off, r.payload[0])).collect();
            let want: Vec<_> = (0..chunks).map(|n| (u64::from(n), n)).collect();
            assert_eq!(read, want, "{selector:?}");
        }
        assert_eq!(
            get(gets) - before,
            cost,
            "GETs of the run-index object, {chunks} chunks"
        );
    }
    let held = locators(&rig, SMALL).await;
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].run.as_ref().map(|run| run.len()), Some(4));
    rig.engine.begin_close();
}

/// **A purge reads no footer**: a new owner purges a stream folded into two
/// run-index objects by its own rows, and gives back exactly its chunks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_purge_finds_its_chunks_with_no_footer() {
    let rig = gc_rig("loc-purge").await;
    for n in 0..4 {
        chunk(&rig, SMALL, n).await;
        chunk(&rig, LARGE, n).await;
    }
    rig.engine.fold_once().await.unwrap();
    for n in 4..10 {
        chunk(&rig, LARGE, n).await;
    }
    rig.engine.fold_once().await.unwrap();
    let rig = cold(rig).await;
    assert_eq!(rig.engine.layout.seal.fold.set().len(), 2);
    let footers = &rig.engine.layout.seal.fold.counters.footer_gets;
    let purged = [
        purge_now(&rig.engine, SMALL).await,
        purge_now(&rig.engine, LARGE).await,
    ];
    assert_eq!(
        (purged, get(footers)),
        ([4, 10], 0),
        "(chunks, footer GETs)"
    );
    audit(&rig, &BTreeSet::new(), "after the purges").await;
    assert_eq!(rig.engine.refcount_rows().await.unwrap().len(), 0);
    for hash in [SMALL, LARGE] {
        assert!(locators(&rig, hash).await.is_empty());
    }
    rig.engine.begin_close();
}

/// **A purge that stops keeps the rows that name what it has left**: its
/// first batch fails with entries not yet folded, a fold then writes their
/// locator, and after a restart the reclaim's second batch fails; the owner
/// after that one still finds the rest, and the last batch deletes the
/// locators.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_purge_stopped_between_batches_finds_the_rest_by_its_locators() {
    let rig = gc_rig("loc-resume").await;
    for n in 0..5 {
        chunk(&rig, LARGE, n).await;
    }
    rig.engine.fold_once().await.unwrap();
    for n in 5..10 {
        chunk(&rig, LARGE, n).await;
    }
    rig.engine.request_purge(LARGE, 0).await.unwrap();
    let mut rig = rig;
    let mut left = Vec::new();
    for batch in [1, 2] {
        rig.engine.gc_state().configure(|s| s.reclaim_batch = 4);
        let hooks = &rig.engine.layout.seal.fold.hooks;
        hooks.fail_nth_batch.store(batch, Ordering::Relaxed);
        let stopped = rig.engine.purge_stream(LARGE).await;
        assert!(stopped.is_err(), "{stopped:?}");
        rig.engine.fold_once().await.unwrap();
        rig = cold(rig).await;
        let head = rig.engine.head_row(&LARGE).await.unwrap().unwrap();
        left.push((head.reclaimed, locators(&rig, LARGE).await.len()));
        audit(&rig, &BTreeSet::new(), "after the stop").await;
    }
    assert_eq!(left, [(0, 2), (4, 2)], "(reclaimed, locators)");
    let done = rig.engine.purge_stream(LARGE).await.unwrap();
    assert_eq!(done, PurgeOutcome::Reclaimed { chunks: 6 });
    assert!(locators(&rig, LARGE).await.is_empty());
    audit(&rig, &BTreeSet::new(), "after the reclaim").await;
    rig.engine.begin_close();
}

/// **A joined copy in a later run wins over an earlier run's originals**, even
/// in a window the earlier run tiles alone: the collector may have deleted
/// their objects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_later_runs_joined_copy_wins_in_a_window_an_earlier_run_tiles() {
    let rig = gc_rig("loc-copy").await;
    let oracle = Mutex::new(Oracle::new());
    let mut rng = StdRng::seed_from_u64(0xD2);
    for i in 0..24 {
        let records = vec![random_bytes(&mut rng, 500)];
        append_recorded(&rig.engine, &oracle, LARGE, records).await;
        rig.engine.seal_once(Trigger::Requested).await.unwrap();
        if i == 11 {
            rig.engine.fold_once().await.unwrap();
        }
    }
    copy_everything(&rig.engine).await;
    let copy = rig.engine.clean_pass().await.unwrap();
    assert_eq!((copy.copied_chunks, copy.released), (24, 24));
    let fold = rig.engine.fold_once().await.unwrap();
    assert_eq!(fold.rows, 13, "the twelve seals left and the copy's row");
    assert_eq!(fold.dropped, 12, "the chunks the copy contains");
    let orphans = rig.engine.layout.seal.fold.orphans();
    assert_eq!(orphans.chunks, 24);
    let rig = cold(rig).await;
    let fold = &rig.engine.layout.seal.fold;
    assert_eq!(fold.orphans(), orphans, "the orphan gauge is durable");
    assert_eq!(fold.set().len(), 2, "the originals' run and the later one");
    let first_run = crate::shard::RingScan {
        from: 0,
        to: 12,
        max_bytes: 1 << 20,
    };
    let picks = rig.engine.sealed_picks(LARGE, first_run).await.unwrap();
    let spans: Vec<_> = picks.iter().map(|s| (s.first, s.last)).collect();
    assert_eq!(spans, [(0, 23)], "the copy alone");
    assert_eq!(get(&fold.counters.footer_gets), 0);
    assert_eq!(rig.engine.collect().await.unwrap(), 24);
    let acked = oracle.lock().unwrap()[&LARGE].clone();
    read_back(&rig.engine, LARGE, &acked, Deliver::Durable)
        .await
        .unwrap();
    rig.engine.begin_close();
}

/// The second stream's postings start past the first's in the object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_streams_postings_start_where_the_streams_before_it_end() {
    let rig = gc_rig("loc-base").await;
    for hash in [SMALL, LARGE] {
        for key in ["k1", "k2"] {
            append_lane(&rig.engine, hash, key, vec![Bytes::from_static(b"x")]).await;
        }
    }
    rig.engine.seal_once(Trigger::Requested).await.unwrap();
    rig.engine.fold_once().await.unwrap();
    let (first, second) = (locators(&rig, SMALL).await, locators(&rig, LARGE).await);
    let bytes = crate::spill::runindex::format::posting_len(first[0].entry.posting_count);
    assert!(bytes > 0);
    assert_eq!((first[0].base, second[0].base), (0, bytes));
    rig.engine.begin_close();
}

/// A merge asks each object's footer once, however often the loop asks whether
/// one is due: two objects too large to merge stay a level's inputs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_merge_that_never_fits_asks_each_footer_once() {
    let rig = gc_rig("loc-charge").await;
    let mut rng = StdRng::seed_from_u64(0xD3);
    let oracle = Mutex::new(Oracle::new());
    for _ in 0..2 {
        rounds(&rig, &mut rng, &[SMALL, LARGE], &oracle, 1).await;
        rig.engine.fold_once().await.unwrap();
    }
    let rig = cold(rig).await;
    let fold = &rig.engine.layout.seal.fold;
    fold.configure(|s| s.merge_bytes = 4);
    for _ in 0..3 {
        assert!(rig.engine.merge_once().await.is_none(), "nothing fits");
    }
    assert_eq!(get(&fold.counters.footer_gets), 2);
    fold.configure(|s| s.merge_bytes = crate::spill::budget::MERGE_BUFFER_BYTES);
    let merged = rig.engine.merge_once().await.unwrap().unwrap().unwrap();
    assert_eq!(merged.level, 1);
    assert!(rig.engine.merge_once().await.is_none(), "one object");
    rig.engine.begin_close();
}
