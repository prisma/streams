#![cfg(test)]
//! The segment cleaner (DESIGN-cleaner rev 2): its rule in dollars, and in
//! process, on a shard where a long-lived stream (the ledger) shares every
//! seal object with a stream that dies:
//! - the dead stream's purge leaves each object pinned by one ledger chunk;
//!   a pass joins the ledger's chunks into one in its copy, the old
//!   objects are released and deleted, the ledger reads back exactly, and
//!   the refcounts stay exact (the gc audit after every step);
//! - a crash after the copy's PUT leaves an orphan the sweep deletes, the
//!   old objects untouched; a restart after the commit serves the copy;
//! - a read that started before the copy keeps the old objects stored;
//! - a purge request landing mid-pass abandons the copy whole; a purge after
//!   it reclaims the copy; a fold after it keeps the copy;
//! - a copy folded into a later run-index object wins over the originals the
//!   earlier one names; only chunks that continue each other join;
//! - an object pinned only by dead streams backs off; nothing runs inside
//!   the quiet period or at the L0 watermark's yield mark.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::Duration;

use bytes::Bytes;

use super::super::super::gc_tests::{audit, gc_rig, purge_now, stored, unnamed, whole_chunks};
use super::super::super::minted;
use super::super::super::test_hooks::Hold;
use super::super::super::tests::{Oracle, Rig, append_recorded, read_back, reopen};
use super::super::CleanHook;
use super::{
    CANDIDATES, Candidates, CleanReport, MONTH_MS, PASS_BYTES, clean_pays, clean_pays_over,
    joined_input,
};
use crate::shard::Deliver;
use crate::spill::directory::{DirEntry, KeySummary};
use crate::spill::gc::Refcount;
use crate::spill::object::{ChunkInput, ObjectId};
use crate::spill::test_pages::keyed_page;

const KB: u64 = 1000;
const MB: u64 = 1000 * KB;

/// The dead-byte floor: a nearly dead object is rewritten from about 295 KB
/// dead (two PUTs and two GETs), not below.
#[test]
fn an_object_needs_about_295_kb_dead_bytes() {
    assert!(
        !clean_pays(290 * KB, 0, 1),
        "290 KB dead is not worth a copy"
    );
    assert!(clean_pays(300 * KB, 0, 1), "300 KB dead pays");
    assert!(!clean_pays(300 * KB, 0, 20), "twenty GETs more");
}

/// A large object pays below half live; the rule never rewrites from half.
#[test]
fn a_large_object_is_rewritten_below_half_live() {
    let o = 100 * MB;
    assert!(clean_pays(o, 49 * MB, 4), "49% live pays");
    assert!(!clean_pays(o, o / 2, 1), "half live never");
    assert!(!clean_pays(o, o, 1), "all live never");
}

/// The soak's case: a 560 KB seal object kept by one 4 KB ledger chunk.
#[test]
fn the_soaks_ledger_pinned_object_is_rewritten() {
    assert!(clean_pays(560 * KB, 4 * KB, 1));
}

#[test]
fn an_object_with_no_live_or_no_dead_bytes_is_not_rewritten() {
    assert!(!clean_pays(10 * MB, 0, 0), "no live chunk: the collector's");
    assert!(!clean_pays(10 * MB, 10 * MB, 3), "nothing dead");
    assert!(!clean_pays(0, 0, 1));
}

/// The rule's edges: dead bytes are the object's length less its live
/// bytes, the copy's transfer is charged per live byte, and an exact tie
/// does not pay.
#[test]
fn the_rule_counts_dead_bytes_transfer_per_byte_and_no_tie() {
    assert!(
        !clean_pays(300 * KB, 100 * KB, 1),
        "200 KB dead is under the floor"
    );
    assert!(
        !clean_pays(1_100 * KB, 500 * KB, 1),
        "600 KB dead does not pay a 500 KB copy's transfer"
    );
    // 2^22 dead bytes x storage equals the copy x GiB exactly at k = 68 and
    // 4,190,625 live bytes.
    assert!(!clean_pays(8_384_929, 4_190_625, 68), "a tie does not pay");
    assert!(
        clean_pays(8_384_930, 4_190_625, 68),
        "one dead byte more does"
    );
}

/// **The saving-scaled rule is `clean_pays` at a month** (the cleaner
/// ruling of 2026-11-16, Q3, T6): equal for every input of the rule's tests
/// and an object too large to scale, at a month or more; the soak's object
/// pays over a month, not over a day, and nothing pays over no saving; and
/// at half a month the dead bytes must double for the same copy, a tie
/// paying nothing.
#[test]
fn the_saving_scaled_rule_is_clean_pays_at_a_month() {
    let inputs = [
        (290 * KB, 0, 1),
        (300 * KB, 0, 1),
        (300 * KB, 0, 20),
        (100 * MB, 49 * MB, 4),
        (100 * MB, 50 * MB, 1),
        (10 * MB, 0, 0),
        (10 * MB, 10 * MB, 3),
        (0, 0, 1),
        (300 * KB, 100 * KB, 1),
        (1_100 * KB, 500 * KB, 1),
        (8_384_929, 4_190_625, 68),
        (8_384_930, 4_190_625, 68),
        (u64::MAX, 0, 1),
    ];
    for (o, l, k) in inputs {
        for saving in [MONTH_MS, 2 * MONTH_MS] {
            assert_eq!(
                clean_pays_over(o, l, k, saving),
                clean_pays(o, l, k),
                "{o} {l} {k}"
            );
        }
    }
    // Days in milliseconds, not fractions of `MONTH_MS`: they pin the month
    // at thirty days.
    let day: u64 = 86_400_000;
    assert!(clean_pays_over(560 * KB, 4 * KB, 1, MONTH_MS));
    assert!(!clean_pays_over(560 * KB, 4 * KB, 1, day), "a day");
    assert!(!clean_pays_over(560 * KB, 4 * KB, 1, 0), "no saving");
    assert!(!clean_pays_over(u64::MAX, 0, 1, day), "too large to scale");
    let half = 15 * day;
    assert!(!clean_pays_over(12_579_233, 4_190_625, 68, half), "a tie");
    assert!(
        clean_pays_over(12_579_234, 4_190_625, 68, half),
        "one dead byte more"
    );
    assert!(!clean_pays_over(10 * MB, 0, 0, half), "no live chunk");
    assert!(!clean_pays_over(100 * MB, 50 * MB, 1, half), "half live");
    assert!(
        !clean_pays_over(100 * MB, 50 * MB, 1, MONTH_MS - 1),
        "half live: its dead half would pay over a month less a millisecond"
    );
}

fn row(object_len: u64, live_bytes: u64) -> Refcount {
    Refcount {
        live_bytes,
        live_chunks: 1,
        created_ms: 0,
        object_len,
    }
}

fn always(_: u64, _: u64, _: u64, _: u64) -> bool {
    true
}

fn id(seq: u64) -> ObjectId {
    ObjectId {
        home: 0,
        epoch: 1,
        seq,
    }
}

/// At its cap the candidate set drops the one with the fewest dead bytes
/// (not the smallest length plus live bytes, nor the smallest ratio).
#[test]
fn a_full_candidate_set_drops_the_fewest_dead_bytes() {
    let c = Candidates::default();
    let cap = CANDIDATES as u64;
    // 70 KB dead (length per live byte 3); the 75 KB objects have the
    // smallest sum (76 KB), the 300 KB ones the smallest ratio (2).
    c.offer(id(0), row(100_000, 30_000), 0, always);
    for seq in 1..cap {
        let r = if seq % 2 == 0 {
            row(75_000, 1_000)
        } else {
            row(300_000, 149_000)
        };
        c.offer(id(seq), r, 0, always);
    }
    assert_eq!(c.len(), CANDIDATES, "full: nothing dropped yet");
    c.offer(id(cap), row(300_000, 149_000), 0, always);
    assert_eq!(c.len(), CANDIDATES);
    let set = c.set.lock().unwrap();
    assert!(!set.contains_key(&id(0)), "the fewest dead bytes left");
    assert!(set.contains_key(&id(cap)));
}

/// The recount's seed adds a candidate the set did not know and keeps the
/// decrement time of one it knows.
#[test]
fn a_seed_adds_unknown_candidates_and_keeps_known_times() {
    let c = Candidates::default();
    c.offer(id(1), row(100_000, 1_000), 0, always);
    c.seed(id(1), row(100_000, 1_000), 1_000, always);
    c.seed(id(2), row(100_000, 1_000), 1_000, always);
    assert_eq!(c.len(), 2);
    let due: Vec<ObjectId> = c.due(600, 500).into_iter().map(|(id, _)| id).collect();
    assert_eq!(due, [id(1)], "the known one kept its decrement at 0");
}

const LEDGER: [u8; 16] = [0x50; 16];
const DEAD: [u8; 16] = [0x51; 16];

/// A test rule: anything less than half live (the rig's objects are small).
fn half_dead(object_len: u64, live_bytes: u64, live_chunks: u64, _saving_ms: u64) -> bool {
    live_chunks > 0 && 2 * live_bytes < object_len
}

/// A rig of `n` seal objects, each holding a small ledger chunk and a large
/// chunk of a stream that is then purged: every object a candidate, pinned
/// by its ledger chunk. The ledger's acked records in `oracle`.
async fn pinned(label: &str, n: usize, oracle: &Mutex<Oracle>) -> (Rig, BTreeSet<ObjectId>) {
    let ledger = |i: usize| vec![Bytes::from(vec![u8::try_from(i).unwrap(); 32])];
    let dead = |_| vec![Bytes::from(vec![0xDD; 900]), Bytes::from(vec![0xEE; 900])];
    pinned_with(label, n, oracle, ledger, dead).await
}

/// A gc rig whose purges are due at once and whose cleaner rewrites a
/// half-dead object. Its L0 line is its own and high: under the process's line
/// (yield at 16) a rig's 40 seals reach the yield mark under suite load (real
/// L0 counts of 24 and 39 seen), and a pass at the mark releases nothing. The
/// test of the yield sets its own line.
async fn clean_rig(label: &str) -> Rig {
    let rig = gc_rig(label).await;
    rig.engine.gc_state().configure(|s| {
        s.purge_delay = Duration::ZERO;
        s.clean_pays = half_dead;
    });
    rig.engine.set_l0_line(4_096);
    rig
}

/// `pinned` with each seal's ledger and dead records from `ledger` and
/// `dead`.
async fn pinned_with(
    label: &str,
    n: usize,
    oracle: &Mutex<Oracle>,
    ledger: impl Fn(usize) -> Vec<Bytes>,
    big: impl Fn(usize) -> Vec<Bytes>,
) -> (Rig, BTreeSet<ObjectId>) {
    let rig = clean_rig(label).await;
    let dead = Mutex::new(Oracle::new());
    for i in 0..n {
        append_recorded(&rig.engine, oracle, LEDGER, ledger(i)).await;
        append_recorded(&rig.engine, &dead, DEAD, big(i)).await;
        rig.engine
            .seal_once(crate::shard::seal::Trigger::Requested)
            .await
            .expect("seal");
    }
    let objects: BTreeSet<ObjectId> = stored(&rig, "hseg").await.into_keys().collect();
    assert_eq!(objects.len(), n, "one object per seal");
    purge_now(&rig.engine, DEAD).await;
    assert_eq!(rig.engine.gc_state().clean.len(), n, "each a candidate");
    (rig, objects)
}

fn ledger(oracle: &Mutex<Oracle>) -> std::collections::BTreeMap<u64, Bytes> {
    oracle
        .lock()
        .unwrap()
        .get(&LEDGER)
        .cloned()
        .unwrap_or_default()
}

/// The cleaner stands down while collection is off: a pass then copies and
/// releases nothing, and every candidate stays; with it on, the next pass
/// releases them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_pass_stands_down_while_collection_is_off() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, old) = pinned("clean-off", 2, &oracle).await;
    let gate = &rig.engine.gc_state().gate;
    gate.set_collection_off(true);
    assert_eq!(
        rig.engine.clean_pass().await.unwrap(),
        CleanReport::default()
    );
    assert_eq!(
        rig.engine.gc_state().clean.len(),
        2,
        "both still candidates"
    );
    let objects: BTreeSet<ObjectId> = stored(&rig, "hseg").await.into_keys().collect();
    assert_eq!(objects, old);
    gate.set_collection_off(false);
    assert_eq!(rig.engine.clean_pass().await.unwrap().released, 2);
    rig.engine.begin_close();
}

/// A pass copies the ledger's chunks into one chunk of one object; the old
/// objects are released and deleted; the ledger reads back exactly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_pass_rewrites_objects_a_ledger_chunk_pins_and_releases_them() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, old) = pinned("clean-basic", 4, &oracle).await;
    let none = BTreeSet::new();
    audit(&rig, &none, "before the pass").await;
    let report = rig.engine.clean_pass().await.unwrap();
    assert_eq!(
        report,
        CleanReport {
            released: 4,
            copied_chunks: 4,
            abandoned: false
        }
    );
    let a = audit(&rig, &none, "after the pass").await;
    assert_eq!(
        (a.live_objects, a.live_chunks, a.garbage),
        (1, 1, 4),
        "one joined chunk"
    );
    assert_eq!(rig.engine.collect().await.unwrap(), 4);
    let left: BTreeSet<ObjectId> = stored(&rig, "hseg").await.into_keys().collect();
    assert!(left.is_disjoint(&old) && left.len() == 1, "{left:?}");
    read_back(&rig.engine, LEDGER, &ledger(&oracle), Deliver::Durable)
        .await
        .unwrap();
    assert_eq!(rig.engine.gc_state().clean.len(), 0);
    rig.engine.begin_close();
}

/// A crash after the copy's PUT: the old objects are untouched, the copy an
/// orphan the sweep deletes; the next pass completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_crash_after_the_copys_put_leaves_an_orphan_the_sweep_deletes() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, old) = pinned("clean-crash-put", 3, &oracle).await;
    *rig.engine.gc_state().clean_hook.lock().unwrap() = Some(CleanHook::Abort);
    assert!(rig.engine.clean_pass().await.is_err());
    *rig.engine.gc_state().clean_hook.lock().unwrap() = None;
    let orphans = unnamed(&rig, &["hseg"]).await;
    assert_eq!(orphans.len(), 1, "the copy, named by no row");
    audit(&rig, &orphans, "after the crash").await;
    assert!(old.iter().all(|id| !orphans.contains(id)));
    assert_eq!(rig.engine.sweep_orphans().await.unwrap().orphans, 1);
    audit(&rig, &BTreeSet::new(), "after the sweep").await;
    let report = rig.engine.clean_pass().await.unwrap();
    assert_eq!((report.released, report.abandoned), (3, false));
    read_back(&rig.engine, LEDGER, &ledger(&oracle), Deliver::Durable)
        .await
        .unwrap();
    rig.engine.begin_close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn keyed_history_survives_cleaning_refolding_collection_and_purge() {
    use crate::shard::seal::tests::{ReadAt, append_lane, merged};
    let rig = clean_rig("keyed-relocation").await;
    let engine = &rig.engine;
    for n in 0..4u8 {
        append_lane(engine, LEDGER, "keep", vec![Bytes::from(vec![n])]).await;
        append_lane(engine, LEDGER, "other", vec![Bytes::from_static(b"skip")]).await;
        append_lane(engine, DEAD, "keep", vec![noise(u64::from(n), 4096)]).await;
        engine
            .seal_once(crate::shard::seal::Trigger::Requested)
            .await
            .unwrap();
    }
    engine.fold_once().await.unwrap();
    purge_now(engine, DEAD).await;
    let prefix = crate::spill::postings::catalog::prefix(&DEAD);
    for round in 0..3 {
        if round == 1 {
            assert_eq!(engine.clean_pass().await.unwrap().released, 4);
            assert_eq!(engine.collect().await.unwrap(), 4);
        }
        if round == 2 {
            engine.fold_once().await.unwrap();
            engine.merge_once().await.unwrap().unwrap();
            engine.collect().await.unwrap();
        }
        let mut rows = engine.db.scan_prefix(&prefix[..], ..).await.unwrap();
        assert!(
            rows.next().await.unwrap().is_none(),
            "a purge survives refolding"
        );
        let at = ReadAt {
            from: 0,
            selector: Some("keep"),
            max_bytes: 1 << 20,
        };
        let page = merged(engine, LEDGER, at, Deliver::Durable).await.unwrap();
        assert_eq!(
            page.recs
                .iter()
                .map(|r| (r.off, r.payload[0]))
                .collect::<Vec<_>>(),
            [(0, 0), (2, 1), (4, 2), (6, 3)]
        );
        assert_eq!(page.last, Some(7));
    }
    engine.begin_close();
}

/// A restart after the commit: the copy's entries come back from its `'K'`
/// row and win their spans; the old objects' `'G'` rows are collected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_restart_after_the_commit_serves_the_copy() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, _) = pinned("clean-restart", 3, &oracle).await;
    rig.engine.clean_pass().await.unwrap();
    let rig = reopen(rig).await;
    super::super::super::gc_tests::quiet(&rig.engine);
    assert_eq!(rig.engine.collect().await.unwrap(), 3);
    audit(&rig, &BTreeSet::new(), "after the restart").await;
    read_back(&rig.engine, LEDGER, &ledger(&oracle), Deliver::Durable)
        .await
        .unwrap();
    rig.engine.begin_close();
}

/// A read that started before the copy's commit keeps the old objects
/// stored until it ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_read_started_before_the_copy_keeps_the_old_objects() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, old) = pinned("clean-pin", 3, &oracle).await;
    let pin = rig.engine.gc_state().pin();
    rig.engine.clean_pass().await.unwrap();
    assert_eq!(rig.engine.collect().await.unwrap(), 0, "pinned");
    let kept: BTreeSet<ObjectId> = stored(&rig, "hseg").await.into_keys().collect();
    assert!(old.is_subset(&kept));
    drop(pin);
    assert_eq!(rig.engine.collect().await.unwrap(), 3);
    read_back(&rig.engine, LEDGER, &ledger(&oracle), Deliver::Durable)
        .await
        .unwrap();
    rig.engine.begin_close();
}

/// A purge request for the ledger landing while the pass holds its copy
/// abandons the copy whole; the old objects stay counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_purge_request_mid_pass_abandons_the_copy() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, _) = pinned("clean-race-purge", 3, &oracle).await;
    let hold = Hold::new();
    *rig.engine.gc_state().clean_hook.lock().unwrap() = Some(CleanHook::Hold(hold.clone()));
    let race = async {
        hold.wait_entered().await;
        let later = crate::shard::now_ms().unsigned_abs() + 3_600_000;
        rig.engine.request_purge(LEDGER, later).await.unwrap();
        hold.release();
    };
    let (report, ()) = tokio::join!(rig.engine.clean_pass(), race);
    assert!(report.unwrap().abandoned, "the ledger got an 'H' row");
    let orphans = unnamed(&rig, &["hseg"]).await;
    assert_eq!(orphans.len(), 1);
    audit(&rig, &orphans, "after the abandoned copy").await;
    rig.engine.begin_close();
}

/// After a copy, a purge of the ledger reclaims the copy; a fold keeps the
/// copy over the old entries; the audit stays exact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_fold_after_the_copy_keeps_it_and_a_purge_reclaims_it() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, _) = pinned("clean-fold-purge", 4, &oracle).await;
    rig.engine.clean_pass().await.unwrap();
    rig.engine.fold_once().await.unwrap();
    assert_eq!(rig.engine.collect().await.unwrap(), 4);
    audit(&rig, &BTreeSet::new(), "after the fold").await;
    read_back(&rig.engine, LEDGER, &ledger(&oracle), Deliver::Durable)
        .await
        .unwrap();
    purge_now(&rig.engine, LEDGER).await;
    let a = audit(&rig, &BTreeSet::new(), "after the ledger's purge").await;
    assert_eq!((a.live_objects, a.live_chunks), (0, 0));
    rig.engine.begin_close();
}

/// An object whose live chunks are all a dead stream's backs off: a pass
/// reads it and copies nothing, the next one does not read it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_object_pinned_by_dead_streams_backs_off() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, _) = pinned("clean-backoff", 2, &oracle).await;
    let later = crate::shard::now_ms().unsigned_abs() + 3_600_000;
    rig.engine.request_purge(LEDGER, later).await.unwrap();
    let gets = || {
        rig.fault
            .count(crate::dst::StoreOp::Get, crate::dst::ObjClass::Other)
    };
    let before = gets();
    let report = rig.engine.clean_pass().await.unwrap();
    assert_eq!(report, CleanReport::default(), "nothing to copy");
    let read = gets();
    assert!(read > before, "the first pass read the tables");
    rig.engine.clean_pass().await.unwrap();
    assert_eq!(gets(), read, "the next one backed off: no table read");
    assert_eq!(rig.engine.gc_state().clean.len(), 2, "still candidates");
    rig.engine.begin_close();
}

/// Inside the quiet period after a decrement, and at the L0 watermark's
/// yield mark, a pass copies nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn nothing_runs_in_the_quiet_period_or_at_the_yield_mark() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, _) = pinned("clean-quiet", 2, &oracle).await;
    rig.engine
        .gc_state()
        .configure(|s| s.purge_delay = Duration::from_secs(3600));
    assert_eq!(
        rig.engine.clean_pass().await.unwrap(),
        CleanReport::default()
    );
    rig.engine
        .gc_state()
        .configure(|s| s.purge_delay = Duration::ZERO);
    rig.engine.set_l0_line(4);
    rig.engine.layout.l0.observe(2);
    assert_eq!(
        rig.engine.clean_pass().await.unwrap(),
        CleanReport::default()
    );
    rig.engine.layout.l0.observe(0);
    assert_eq!(rig.engine.clean_pass().await.unwrap().released, 2);
    rig.engine.begin_close();
}

/// A pass stops at 64 GETs: 40 objects of one ledger chunk each (a table
/// GET and a chunk GET apiece) take two passes, 32 and 8.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_pass_stops_at_its_get_budget() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, _) = pinned("clean-budget-gets", 40, &oracle).await;
    assert_eq!(rig.engine.clean_pass().await.unwrap().released, 32);
    assert_eq!(rig.engine.clean_pass().await.unwrap().released, 8);
    audit(&rig, &BTreeSet::new(), "after both passes").await;
    rig.engine.begin_close();
}

/// Random bytes: pages that do not compress.
fn noise(seed: u64, len: usize) -> Bytes {
    use rand::{RngCore, SeedableRng};
    let mut b = vec![0u8; len];
    rand::rngs::StdRng::seed_from_u64(seed).fill_bytes(&mut b);
    Bytes::from(b)
}

/// A pass stops once its copies reach 4 MiB: the first pass takes the
/// objects in order until their ledger chunks (two per object here) sum to
/// the budget, the next one the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_pass_stops_at_its_byte_budget() {
    let oracle = Mutex::new(Oracle::new());
    let seed = |i: usize, r: usize| u64::try_from(i * 100 + r).unwrap();
    let ledger = |i| (0..12).map(|r| noise(seed(i, r), 30_000)).collect();
    let big = |i| (0..30).map(|r| noise(seed(i, 50 + r), 30_000)).collect();
    let (rig, _) = pinned_with("clean-budget-bytes", 15, &oracle, ledger, big).await;
    // Per object, in the pass's (object) order: its ledger chunks' bytes.
    let mut per_object = std::collections::BTreeMap::<ObjectId, u64>::new();
    for (e, _) in whole_chunks(&rig, LEDGER).await {
        *per_object.entry(e.object).or_default() += u64::from(e.chunk_len);
    }
    let lens: Vec<u64> = per_object.into_values().collect();
    assert_eq!(lens.len(), 15);
    let mut sum = 0;
    let first = 1 + lens
        .iter()
        .take_while(|&&l| {
            sum += l;
            sum < PASS_BYTES
        })
        .count();
    assert!(first < 15, "the budget binds: {lens:?}");
    let released = |r: CleanReport| usize::try_from(r.released).unwrap();
    assert_eq!(released(rig.engine.clean_pass().await.unwrap()), first);
    assert_eq!(released(rig.engine.clean_pass().await.unwrap()), 15 - first);
    rig.engine.begin_close();
}

/// The copy's PUT never overwrites: an object already at the path its claim
/// names fails the pass and stays as it was; the next pass, on a new
/// claim, completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_copy_never_overwrites_an_object_at_its_path() {
    use object_store::ObjectStoreExt;
    let oracle = Mutex::new(Oracle::new());
    let (rig, _) = pinned("clean-put-create", 3, &oracle).await;
    let seq = rig
        .engine
        .layout
        .seal
        .next_seq
        .load(std::sync::atomic::Ordering::Relaxed)
        + 1;
    let taken = ObjectId {
        home: 0,
        epoch: rig.engine.writer_epoch,
        seq,
    };
    let path = object_store::path::Path::from(crate::spill::object_path(&rig.path, taken));
    let squatter = Bytes::from_static(b"not a segment object");
    rig.store.put(&path, squatter.clone().into()).await.unwrap();
    assert!(rig.engine.clean_pass().await.is_err(), "the PUT is refused");
    let body = rig.store.get(&path).await.unwrap().bytes().await.unwrap();
    assert_eq!(body, squatter, "untouched");
    let report = rig.engine.clean_pass().await.unwrap();
    assert_eq!((report.released, report.abandoned), (3, false));
    read_back(&rig.engine, LEDGER, &ledger(&oracle), Deliver::Durable)
        .await
        .unwrap();
    rig.engine.begin_close();
}

/// After a restart the candidates come back from the recount, which seeds
/// every partly dead row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_restart_finds_its_candidates_at_the_recount() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, _) = pinned("clean-seed", 3, &oracle).await;
    let rig = reopen(rig).await;
    super::super::super::gc_tests::quiet(&rig.engine);
    rig.engine
        .gc_state()
        .configure(|s| s.clean_pays = half_dead);
    assert_eq!(rig.engine.gc_state().clean.len(), 0, "a new opening");
    rig.engine.recount_totals().await;
    assert_eq!(rig.engine.gc_state().clean.len(), 3);
    rig.engine.begin_close();
}

/// Turn the rig into a split child of range `"0"`: each object's row counts
/// only its chunks of streams in the range, as S4's copy rule writes it.
async fn as_child_of_range_0(rig: &Rig) {
    let range = crate::keyspace::range::Range::of("0");
    *rig.engine.gc_state().range_override.lock().unwrap() = Some(range);
    for (id, row) in rig.engine.refcount_rows().await.unwrap() {
        let row = row.expect("a row");
        let own: Vec<_> = rig
            .engine
            .table_of(id, row.object_len)
            .await
            .unwrap()
            .into_iter()
            .filter(|e| range.contains(crate::keyspace::EntityHash::from_stored(e.hash)))
            .collect();
        let child = Refcount {
            live_bytes: own.iter().map(|e| u64::from(e.len)).sum(),
            live_chunks: own.len() as u64,
            ..row
        };
        rig.engine
            .db
            .put(
                &crate::spill::gc::refcount_key(id),
                &crate::spill::gc::encode_refcount(&child),
            )
            .await
            .unwrap();
    }
}

/// A split child holds the ledger's and a dead stream's chunks of objects
/// that also hold its sibling's live stream. Once the dead stream is purged,
/// a pass copies exactly the child's ledger chunks and its decrement equals
/// the child's count, so every object is released (L2 per range,
/// S6-DESIGN rev 6 §3.1). The three streams' hashes are the registry's
/// entity hashes of streams it routes inside and outside the range.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_child_rewrites_exactly_its_half_of_a_shared_object() {
    let own = minted::stream_routed("0", true, "ledger");
    let dead_hash = minted::stream_routed("0", true, "dead");
    let sibling_hash = minted::stream_routed("0", false, "sibling");
    let oracle = Mutex::new(Oracle::new());
    let sibling = Mutex::new(Oracle::new());
    let small = |i: usize| vec![Bytes::from(vec![u8::try_from(i).unwrap(); 32])];
    let big = |_: usize| vec![Bytes::from(vec![0xDD; 900]), Bytes::from(vec![0xEE; 900])];
    let rig = clean_rig("clean-two-half").await;
    let dead = Mutex::new(Oracle::new());
    for i in 0..3 {
        append_recorded(&rig.engine, &oracle, own, small(i)).await;
        append_recorded(&rig.engine, &dead, dead_hash, big(i)).await;
        let other = vec![Bytes::from(vec![0xAA; 64])];
        append_recorded(&rig.engine, &sibling, sibling_hash, other).await;
        rig.engine
            .seal_once(crate::shard::seal::Trigger::Requested)
            .await
            .expect("seal");
    }
    as_child_of_range_0(&rig).await;
    purge_now(&rig.engine, dead_hash).await;
    assert_eq!(rig.engine.gc_state().clean.len(), 3, "each a candidate");
    let report = rig.engine.clean_pass().await.unwrap();
    assert_eq!(
        report,
        CleanReport {
            released: 3,
            copied_chunks: 3,
            abandoned: false
        }
    );
    let inexact = rig
        .engine
        .gc_state()
        .counters
        .inexact
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(inexact, 0);
    let acked = oracle
        .lock()
        .unwrap()
        .get(&own)
        .cloned()
        .unwrap_or_default();
    read_back(&rig.engine, own, &acked, Deliver::Durable)
        .await
        .unwrap();
    rig.engine.begin_close();
}

/// Candidates whose live chunks exceed the 8 MiB a pass may hold (Astra #10):
/// 1. An object holding >8 MiB of live chunks (`<= 8 MiB` each) must make partial
///    forward progress across passes instead of fetching all chunks and
///    spinning forever.
/// 2. An object whose only live chunk exceeds 8 MiB must back off instead of
///    starving later candidates.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn cleaner_makes_partial_progress_above_what_it_may_hold_and_backs_off_oversized_chunk() {
    let rig = clean_rig("clean-over-cap").await;
    rig.engine.configure_seal(|s| {
        s.max_object_bytes = 32 << 20;
        s.max_pages_per_chunk = 64;
    });
    let oracle = Mutex::new(Oracle::new());
    let dead = Mutex::new(Oracle::new());

    // Object 1: 5 live streams x ~1.8 MiB (~9.0 MiB > 8 MiB pool) + ~10.5 MiB dead.
    let live_streams: Vec<[u8; 16]> = (0..5u8).map(|i| [0x60 + i; 16]).collect();
    for (idx, &h) in live_streams.iter().enumerate() {
        let recs: Vec<Bytes> = (0..9)
            .map(|r| noise((idx * 100 + r) as u64, 210_000))
            .collect();
        append_recorded(&rig.engine, &oracle, h, recs).await;
    }
    let dead_recs: Vec<Bytes> = (0..52).map(|r| noise(9000 + r, 210_000)).collect();
    append_recorded(&rig.engine, &dead, DEAD, dead_recs).await;
    rig.engine
        .seal_once(crate::shard::seal::Trigger::Requested)
        .await
        .unwrap();
    purge_now(&rig.engine, DEAD).await;
    assert_eq!(rig.engine.gc_state().clean.len(), 1);

    let r1 = rig.engine.clean_pass().await.unwrap();
    assert!(
        r1.copied_chunks > 0 && r1.copied_chunks < 5,
        "partial pass progress: {r1:?}"
    );
    assert_eq!(r1.released, 0, "object 1 still has remaining chunks");
    let r2 = rig.engine.clean_pass().await.unwrap();
    assert_eq!(
        r1.copied_chunks + r2.copied_chunks,
        5,
        "second pass finishes remaining chunks"
    );
    assert_eq!(
        r2.released, 1,
        "object 1 released once its last chunk moves"
    );
    audit(&rig, &BTreeSet::new(), "after two-pass >8 MiB clean").await;

    // Object 2: one >8 MiB live chunk (~8.4 MiB) + ~9 MiB dead.
    // Object 3: one tiny live chunk + small dead chunk.
    let huge = [0x70; 16];
    let tiny = [0x71; 16];
    let dead2 = [0x72; 16];
    let huge_recs: Vec<Bytes> = (0..42).map(|r| noise(20_000 + r, 210_000)).collect();
    append_recorded(&rig.engine, &oracle, huge, huge_recs).await;
    let dead_huge: Vec<Bytes> = (0..45).map(|r| noise(30_000 + r, 210_000)).collect();
    append_recorded(&rig.engine, &dead, dead2, dead_huge).await;
    rig.engine
        .seal_once(crate::shard::seal::Trigger::Requested)
        .await
        .unwrap();

    append_recorded(&rig.engine, &oracle, tiny, vec![Bytes::from_static(b"ok")]).await;
    append_recorded(
        &rig.engine,
        &dead,
        dead2,
        vec![Bytes::from(vec![0xCC; 4096])],
    )
    .await;
    rig.engine
        .seal_once(crate::shard::seal::Trigger::Requested)
        .await
        .unwrap();
    purge_now(&rig.engine, dead2).await;
    assert_eq!(rig.engine.gc_state().clean.len(), 2);

    let r3 = rig.engine.clean_pass().await.unwrap();
    assert_eq!(
        r3.released, 1,
        "oversized chunk must back off so tiny candidate releases: {r3:?}"
    );
    assert_eq!(r3.copied_chunks, 1);
    let r4 = rig.engine.clean_pass().await.unwrap();
    assert_eq!(
        r4.copied_chunks, 0,
        "backed-off oversized candidate must not spin"
    );
    rig.engine.begin_close();
}

/// One stored chunk of `hash`: offsets `first..first + n`, one page each,
/// as its own object, and the entry that names it (its first and last offset
/// as `claim` says, when it does).
fn chunk_of(hash: [u8; 16], first: u64, n: u64, claim: Option<(u64, u64)>) -> (DirEntry, Bytes) {
    let input = ChunkInput {
        hash,
        first,
        max_ts: i64::try_from(first).unwrap(),
        pages: (first..first + n)
            .map(|o| keyed_page(&hash, "k", o, &[vec![u8::try_from(o).unwrap()]], 1))
            .collect(),
    };
    let object = crate::spill::object::encode(std::slice::from_ref(&input)).unwrap();
    let c = object.chunks.first().unwrap();
    let at = usize::try_from(c.entry.offset).unwrap();
    let end = at + usize::try_from(c.entry.len).unwrap();
    let body = object.to_bytes().slice(at..end);
    let mut e = DirEntry::of(id(first), c, KeySummary::of(&input).unwrap());
    if let Some((first, last)) = claim {
        (e.first, e.last) = (first, last);
    }
    (e, body)
}

#[test]
fn only_chunks_that_continue_as_their_entries_say_join() {
    let h = [0x41; 16];
    let ok = [chunk_of(h, 3, 2, None), chunk_of(h, 5, 3, None)];
    let input = joined_input(h, &ok).unwrap();
    assert_eq!((input.hash, input.first, input.max_ts), (h, 3, 5));
    let pages: Vec<u64> = input.pages.iter().map(|(last, _)| *last).collect();
    assert_eq!(pages, [3, 4, 5, 6, 7]);
    let refused = [
        ("another stream's chunk", chunk_of([0x42; 16], 5, 3, None)),
        ("a gap", chunk_of(h, 6, 3, None)),
        (
            "an entry naming another first",
            chunk_of(h, 5, 3, Some((4, 7))),
        ),
        (
            "an entry naming another last",
            chunk_of(h, 5, 3, Some((5, 8))),
        ),
    ];
    for (what, chunk) in refused {
        let chunks = [chunk_of(h, 3, 2, None), chunk];
        assert!(joined_input(h, &chunks).is_err(), "{what}");
    }
}

/// Regression test for `S-3`: committing a cleaner copy removes superseded
/// originals from the in-memory `Directory`, and reopening the shard before a
/// fold still drops covered `'K'` entries so `directory_window` cannot retain
/// dead originals while truncating their live joined replacement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn clean_pass_and_reopen_drop_superseded_entries_from_directory() {
    let oracle = Mutex::new(Oracle::new());
    let (rig, old) = pinned("s3-clean-dir", 2, &oracle).await;
    assert_eq!(rig.engine.clean_pass().await.unwrap().released, 2);
    let in_dir = |r: &Rig| {
        r.engine
            .layout
            .seal
            .directory
            .read()
            .unwrap()
            .from(&LEDGER, 0, usize::MAX)
    };
    let live = in_dir(&rig);
    assert_eq!(
        live.len(),
        1,
        "superseded originals must leave Directory after commit_copy: {live:?}"
    );
    assert!(!old.contains(&live[0].object));
    let reopened = reopen(rig).await;
    reopened.engine.seal_ready().await.unwrap();
    let after_open = in_dir(&reopened);
    assert_eq!(
        after_open.len(),
        1,
        "rebuilt Directory must drop covered entries before fold: {after_open:?}"
    );
    assert!(!old.contains(&after_open[0].object));
    reopened.engine.begin_close();
}
