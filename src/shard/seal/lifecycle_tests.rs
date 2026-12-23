#![cfg(test)]
//! The sealer across a handle's and an engine's life: unsealed pages are
//! never evicted (a ring that holds nothing, handles evicted as fast as
//! possible, everything read back after a restart); a corrupt pending row
//! fails only its stream at the open; a close leaves a seal in flight at
//! once; and an open seals what the engine before it left unsealed.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::Bytes;
use rand::{Rng, SeedableRng, rngs::StdRng};

use super::test_hooks::Hold;
use super::tests::{
    Oracle, Rig, append, append_recorded, hashes, manual, open, random_bytes, random_record,
    read_back, reopen, rig, rig_with, settle, start,
};
use super::{SealError, SealSettings, Trigger};
use crate::shard::Deliver;
use crate::spill::pending::pending_key;

/// **Unsealed pages are never evicted.** A ring of 1 KiB (it holds no
/// batch) and handles evicted down to one resident as fast as possible:
/// every stream with unsealed pages stays resident, every seal's snapshot
/// finds its pages in memory, and after a restart everything reads back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn unsealed_pages_are_never_evicted() {
    let mut rig = rig_with("noevict", manual(), 1024, Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xE71C);
    let streams = hashes(&mut rng, 40);
    let oracle = std::sync::Mutex::new(Oracle::new());
    for round in 0..6 {
        for hash in &streams {
            let records = (0..rng.random_range(1..=2))
                .map(|_| random_record(&mut rng, 100, 4000))
                .collect();
            append_recorded(&rig.engine, &oracle, *hash, records).await;
            rig.engine.evict_idle_handles(Duration::from_millis(1), 1);
        }
        let resident = rig.engine.resident_streams();
        assert!(
            resident >= streams.len(),
            "round {round}: a stream with unsealed pages was evicted ({resident} resident)"
        );
        if round % 2 == 1 {
            rig.engine.seal_once(Trigger::Requested).await.unwrap();
            settle(&rig.engine).await;
            rig.engine.evict_idle_handles(Duration::from_millis(1), 1);
        }
    }
    assert_eq!(
        rig.engine
            .layout
            .seal
            .counters
            .snapshot_gaps
            .load(Ordering::Relaxed),
        0
    );
    assert!(
        rig.engine.ring_evicted.load(Ordering::Relaxed) > 0,
        "the ring never evicted: the test proves nothing"
    );
    rig = reopen(rig).await;
    let oracle = oracle.into_inner().unwrap();
    for hash in &streams {
        read_back(&rig.engine, *hash, &oracle[hash], Deliver::Durable)
            .await
            .unwrap();
    }
    rig.engine.begin_close();
}

/// A stream whose pending row does not tile its tail fails alone at the
/// open: the sealer opens, every other stream reads back, the stream's own
/// load meets the corruption, and the open counts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_corrupt_pending_row_fails_only_its_stream_at_the_open() {
    let mut rig = rig("corrupt-open", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xC0DE);
    let streams = hashes(&mut rng, 2);
    let oracle = std::sync::Mutex::new(Oracle::new());
    for hash in &streams {
        for _ in 0..3 {
            append_recorded(
                &rig.engine,
                &oracle,
                *hash,
                vec![random_bytes(&mut rng, 300)],
            )
            .await;
        }
    }
    settle(&rig.engine).await;
    let (bad, good) = (streams[0], streams[1]);
    let path = rig.path.clone();
    rig.engine.begin_close();
    if tokio::time::timeout(Duration::from_secs(10), rig.engine.closed())
        .await
        .is_err()
    {
        eprintln!("corrupt open: the old engine did not close within 10 s");
    }
    // The engine's own close may have closed the log first.
    if let Err(e) = rig.engine.db.close().await {
        assert_eq!(
            e.kind(),
            slatedb::ErrorKind::Closed(slatedb::CloseReason::Clean),
            "{e}"
        );
    }
    {
        let db = crate::keyspace::db_builder(path.as_str(), rig.store.clone())
            .build()
            .await
            .unwrap();
        db.put(pending_key(&bad), b"not pages").await.unwrap();
        db.close().await.unwrap();
    }
    rig.engine = open(
        rig.store.clone(),
        &rig.prefix,
        rig.settings,
        rig.ring_bytes,
        Duration::from_millis(2),
    )
    .await;
    assert_eq!(
        rig.engine
            .layout
            .seal
            .counters
            .corrupt_streams
            .load(Ordering::Relaxed),
        1
    );
    let oracle = oracle.into_inner().unwrap();
    read_back(&rig.engine, good, &oracle[&good], Deliver::Durable)
        .await
        .unwrap();
    assert!(
        rig.engine.stream_handle(bad).await.is_err(),
        "the corrupt stream fails its own load"
    );
    rig.engine.begin_close();
}

/// A fence the open's stream loads meet fails the open, which retries; no
/// stream is counted corrupt. Two streams hold unsealed pages; the reopened
/// engine's first load meets a fence (the next owner opened the log): the
/// open fails once, the retry loads both, the open counts no corrupt
/// stream, and both read back. Before: the fenced load was counted as a
/// corrupt stream and skipped (109 of them on one D-ramp instance).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_fence_the_opens_loads_meet_fails_the_open_not_a_stream() {
    let mut rig = rig("fence-open", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xFE7C);
    let streams = hashes(&mut rng, 2);
    let oracle = std::sync::Mutex::new(Oracle::new());
    for hash in &streams {
        for _ in 0..3 {
            let records = vec![random_bytes(&mut rng, 300)];
            append_recorded(&rig.engine, &oracle, *hash, records).await;
        }
    }
    settle(&rig.engine).await;
    crate::shard::test_support::inject_seal_open_load_fences(&rig.prefix, 1);
    rig = reopen(rig).await;
    let counters = &rig.engine.layout.seal.counters;
    let counts = (
        counters.corrupt_streams.load(Ordering::Relaxed),
        counters.open_failures.load(Ordering::Relaxed),
    );
    assert_eq!(counts, (0, 1), "(corrupt streams, failed opens)");
    let oracle = oracle.into_inner().unwrap();
    for hash in &streams {
        read_back(&rig.engine, *hash, &oracle[hash], Deliver::Durable)
            .await
            .unwrap();
    }
    rig.engine.begin_close();
}

/// A close does not wait for a seal in flight. The sealer's seal parks
/// before its commit (as one parks in a forced memtable flush while the
/// log is at its L0 cap) and the engine closes: the sealer and deadline
/// loops leave it at once, so the engine terminates well inside the
/// workers' 5 s grace instead of at the grace's abort.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_close_leaves_a_seal_in_flight_at_once() {
    let rig = rig("close-inflight", manual(), Duration::from_millis(2)).await;
    let sp = &rig.engine.layout.seal;
    append(&rig.engine, [7; 16], vec![Bytes::from_static(b"parked")]).await;
    let hold = Hold::new();
    *sp.hooks.before_commit.lock().unwrap() = Some(hold.clone());
    sp.configure(|s| {
        s.auto = true;
        s.age_seal = Duration::ZERO;
    });
    let parked = Instant::now();
    while hold.entered.load(Ordering::Acquire) == 0 {
        assert!(
            parked.elapsed() < Duration::from_secs(10),
            "the sealer never started a seal"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let closing = Instant::now();
    rig.engine.begin_close();
    rig.engine
        .shutdown_handle()
        .wait(Duration::from_secs(10))
        .await
        .unwrap();
    let took = closing.elapsed();
    assert!(
        took < Duration::from_secs(2),
        "the close waited {took:?} for the parked seal"
    );
    assert_eq!(hold.entered.load(Ordering::Acquire), 1);
}

/// **The open loads only the streams holding unsealed pages.** Three
/// streams sealed whole, then one of them appended to: after a restart the
/// open made that one stream resident and left the two sealed ones to their
/// first touch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_open_loads_only_streams_holding_unsealed_pages() {
    let mut rig = rig("open-loads", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x0BE7);
    let streams = hashes(&mut rng, 3);
    for hash in &streams {
        append(&rig.engine, *hash, vec![random_bytes(&mut rng, 500)]).await;
    }
    settle(&rig.engine).await;
    rig.engine.seal_once(Trigger::Requested).await.unwrap();
    append(&rig.engine, streams[0], vec![random_bytes(&mut rng, 500)]).await;
    settle(&rig.engine).await;
    rig = reopen(rig).await;
    let is_resident = |hash: &&[u8; 16]| rig.engine.resident_handle(hash).is_some();
    let resident: Vec<_> = streams.iter().filter(is_resident).collect();
    assert_eq!(resident, [&streams[0]], "only the unsealed stream");
    rig.engine.begin_close();
}

/// The unsealed index follows the committer (S3a §4.1): every stream an append leaves with
/// unsealed pages has its `'W'` row, a seal that takes its pages deletes it, and the reopened
/// engine's ledger is exactly the unsealed bytes of the one stream the index still names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_unsealed_index_follows_appends_and_seals() {
    let mut rig = rig("open-index-w", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x1DE0);
    let streams = hashes(&mut rng, 3);
    for hash in &streams {
        append(&rig.engine, *hash, vec![random_bytes(&mut rng, 500)]).await;
    }
    settle(&rig.engine).await;
    let members = |rig: &Rig| {
        let db = rig.engine.db.clone();
        async move {
            let mut m = crate::shard::open_index::unsealed_members(&db)
                .await
                .unwrap();
            m.sort_unstable();
            m
        }
    };
    let mut all = streams.clone();
    all.sort_unstable();
    assert_eq!(members(&rig).await, all, "every appended stream");
    rig.engine.seal_once(Trigger::Requested).await.unwrap();
    settle(&rig.engine).await;
    assert_eq!(
        members(&rig).await,
        Vec::<[u8; 16]>::new(),
        "the seal took every page"
    );
    append(&rig.engine, streams[0], vec![random_bytes(&mut rng, 500)]).await;
    settle(&rig.engine).await;
    assert_eq!(members(&rig).await, vec![streams[0]]);
    let unsealed = rig.engine.stream_handle(streams[0]).await.unwrap();
    let bytes = unsealed.state.lock().unwrap().durable.unabsorbed_bytes;
    rig = reopen(rig).await;
    assert_eq!(
        rig.engine.maintenance_snapshot().unabsorbed_frame_bytes,
        bytes
    );
    assert_eq!(members(&rig).await, vec![streams[0]]);
    rig.engine.begin_close();
}

/// A stream load that finds unsealed pages the unsealed index does not name counts an index fault
/// and marks the log for repair (S3a §4.1); the next open repairs the index, and its ledger then
/// holds the stream's bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_stream_load_that_finds_an_index_fault_marks_the_log_for_repair() {
    let mut rig = rig("index-fault", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xFA17);
    let hash = hashes(&mut rng, 1)[0];
    append(&rig.engine, hash, vec![random_bytes(&mut rng, 500)]).await;
    settle(&rig.engine).await;
    let index = crate::shard::open_index::unsealed_key(&hash);
    rig.engine.db.delete(&index).await.unwrap();
    rig = reopen(rig).await;
    assert_eq!(
        rig.engine.maintenance_snapshot().unabsorbed_frame_bytes,
        0,
        "the lost row hid it"
    );
    let handle = rig.engine.stream_handle(hash).await.unwrap();
    let bytes = handle.state.lock().unwrap().durable.unabsorbed_bytes;
    drop(handle);
    let faults = rig
        .engine
        .layout
        .seal
        .counters
        .index_faults
        .load(Ordering::Relaxed);
    assert_eq!(faults, 1);
    let marker = crate::shard::open_index::repair_key();
    assert!(
        rig.engine.db.get(&marker).await.unwrap().is_some(),
        "the load marked the log"
    );
    rig = reopen(rig).await;
    assert!(
        rig.engine.db.get(&index).await.unwrap().is_some(),
        "the open repaired the row"
    );
    assert_eq!(rig.engine.db.get(&marker).await.unwrap(), None);
    assert_eq!(
        rig.engine.maintenance_snapshot().unabsorbed_frame_bytes,
        bytes
    );
    rig.engine.begin_close();
}

/// A repair runs in the open before the engine exists, so no index row is written between its
/// read of the tails and its write: a stream that gains unsealed pages after the repairing open
/// keeps the row its append put, and the repaired stream keeps its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_repair_at_the_open_cannot_delete_a_row_written_after_its_read() {
    let mut rig = rig("repair-order", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x0DE2);
    let streams = hashes(&mut rng, 2);
    append(&rig.engine, streams[0], vec![random_bytes(&mut rng, 500)]).await;
    settle(&rig.engine).await;
    crate::shard::open_index::mark_for_repair(&rig.engine.db)
        .await
        .unwrap();
    rig = reopen(rig).await;
    append(&rig.engine, streams[1], vec![random_bytes(&mut rng, 500)]).await;
    settle(&rig.engine).await;
    rig = reopen(rig).await;
    let mut members = crate::shard::open_index::unsealed_members(&rig.engine.db)
        .await
        .unwrap();
    members.sort_unstable();
    let mut want = streams.clone();
    want.sort_unstable();
    assert_eq!(members, want);
    rig.engine.begin_close();
}

/// **A handle load racing a seal reads one state.** A load parked after it
/// read a stream's tail while a seal takes the stream's only page: the load
/// still sees a tail and a pending row of one moment, before the seal or
/// after it, never the tail before and the row after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_handle_load_racing_a_seal_reads_one_state() {
    let rig = rig("load-race", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x10AD);
    let hash = hashes(&mut rng, 1)[0];
    append(&rig.engine, hash, vec![random_bytes(&mut rng, 300)]).await;
    settle(&rig.engine).await;
    let hold = Hold::new();
    *rig.engine.layout.seal.hooks.load_hold.lock().unwrap() = Some(hold.clone());
    let drive = async {
        let t0 = Instant::now();
        while hold.entered.load(Ordering::Acquire) == 0 {
            assert!(
                t0.elapsed() < Duration::from_secs(10),
                "the load never parked"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        *rig.engine.layout.seal.hooks.load_hold.lock().unwrap() = None;
        let report = rig.engine.seal_once(Trigger::Requested).await.unwrap();
        assert_eq!(report.pages, 1, "the seal took the page");
        hold.release();
    };
    let (loaded, ()) = futures_util::future::join(rig.engine.load_tail(&hash, false), drive).await;
    loaded.expect("the load reads one state");
    rig.engine.begin_close();
}

/// **A load never makes an older tail resident than the engine committed.** A
/// cold load parked on the tail it read, while a commit appends to the stream,
/// a seal takes the page and the stream's clean handle is evicted: the load
/// serves the tail as it is now. The one it read would give the next append an
/// offset a record already has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_load_overtaken_by_a_commit_and_an_eviction_reads_the_tail_again() {
    // No tail ring: one would pin the handle.
    let rig = rig_with("load-overtaken", manual(), 0, Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x57A1);
    let hash = hashes(&mut rng, 1)[0];
    let page = random_bytes(&mut rng, 300);
    let append_and_evict = async || {
        append(&rig.engine, hash, vec![page.clone()]).await;
        rig.engine.seal_once(Trigger::Requested).await.unwrap();
        settle(&rig.engine).await;
        tokio::time::sleep(Duration::from_millis(3)).await;
        rig.engine.evict_idle_handles(Duration::from_millis(1), 0);
        assert!(rig.engine.resident_handle(&hash).is_none(), "evicted");
    };
    append_and_evict().await;
    let hold = Hold::new();
    *rig.engine.layout.seal.hooks.load_hold.lock().unwrap() = Some(hold.clone());
    let drive = async {
        hold.wait_entered().await;
        *rig.engine.layout.seal.hooks.load_hold.lock().unwrap() = None;
        append_and_evict().await;
        hold.release();
    };
    let (loaded, ()) = futures_util::future::join(rig.engine.stream_handle(hash), drive).await;
    let next = loaded.unwrap().state.lock().unwrap().durable.next;
    assert_eq!(next, 2, "the tail the load serves");
    rig.engine.begin_close();
}

/// **A seal whose group fails publishes nothing.** The commit group that
/// stages the seal fails: the seal reports that its group was not applied,
/// the directory holds none of its chunks, the stream's boundary has not
/// moved, and the next seal takes the same pages and publishes them once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_seal_whose_group_fails_publishes_nothing() {
    let rig = rig("group-fails", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xFA11);
    let hash = hashes(&mut rng, 1)[0];
    for _ in 0..3 {
        append(&rig.engine, hash, vec![random_bytes(&mut rng, 300)]).await;
    }
    settle(&rig.engine).await;
    let entries = || rig.engine.layout.seal.directory.read().unwrap().entries();
    rig.engine.fail_next_seal_group();
    let failed = tokio::time::timeout(
        Duration::from_secs(10),
        rig.engine.seal_once(Trigger::Requested),
    )
    .await
    .expect("a failed group ends the seal");
    assert!(
        matches!(&failed, Err(SealError::Store(why)) if why == "the seal's group was not applied"),
        "{failed:?}"
    );
    assert_eq!(entries(), 0, "the failed seal's chunks were withdrawn");
    let handle = rig.engine.stream_handle(hash).await.unwrap();
    assert_eq!(handle.state.lock().unwrap().applied.absorbed, 0);
    let report = rig.engine.seal_once(Trigger::Requested).await.unwrap();
    assert_eq!(report.pages, 3);
    assert_eq!(
        entries(),
        report.chunks as u64,
        "the next seal published once"
    );
    rig.engine.begin_close();
}

/// **No sealer, no wait.** An engine whose sealer task is gone before its
/// open finished answers a sealed read's readiness wait at once, naming the
/// missing task, instead of leaving the read waiting for an open no task
/// will finish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn readiness_without_a_sealer_task_fails_at_once() {
    let store: std::sync::Arc<dyn object_store::ObjectStore> =
        std::sync::Arc::new(object_store::memory::InMemory::new());
    let prefix = super::tests::unique("no-sealer");
    crate::shard::inject_seal_open_faults(&prefix, u32::MAX);
    let db = std::sync::Arc::new(
        crate::keyspace::db_builder(
            crate::sharddir::shard_db_path(&prefix).as_str(),
            store.clone(),
        )
        .build()
        .await
        .unwrap(),
    );
    let engine = crate::shard::ShardEngine::start(
        prefix.clone(),
        db,
        store,
        crate::shard::ShardConfig::default(),
        None,
        crate::shard::ShardMaintenance::default(),
    );
    let sealer = engine.test_abort_task("sealer");
    let t0 = Instant::now();
    while !sealer.is_finished() {
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "the sealer never stopped"
        );
        tokio::task::yield_now().await;
    }
    let refused = tokio::time::timeout(Duration::from_secs(5), engine.seal_ready())
        .await
        .expect("readiness answers at once");
    let error = refused.expect_err("no sealer is ready").to_string();
    assert!(error.contains("no sealer task"), "{error}");
    crate::shard::inject_seal_open_faults(&prefix, 0);
    engine.begin_close();
}

/// **A close settles while the sealer's open fails** (GATE-DECISION-meas-full-forward-wedge
/// Addendum 21 (a); the 3a diagnostic leg's drain). The reopened engine's sealer open meets a fence
/// at every try, so the sealer never marks its state ready; the engine is then closed. Every worker
/// ends within the close's grace and the close settles with the engine's real end. Before: the
/// deadline loop waited for the sealer's readiness without watching the close, was aborted at the
/// 5 s grace, and the close settled `seal-deadlines: Cancelled`, a failed close for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_close_while_the_sealers_open_is_fenced_settles_within_its_grace() {
    let rig = rig("close-unready", manual(), Duration::from_millis(2)).await;
    append(&rig.engine, [9; 16], vec![Bytes::from_static(b"unsealed")]).await;
    settle(&rig.engine).await;
    rig.engine.begin_close();
    let closed = tokio::time::timeout(Duration::from_secs(10), rig.engine.closed()).await;
    assert!(closed.is_ok(), "the first engine closes");
    // The engine's storage close closes its Db: the test waits for it rather than racing it
    // with a close of its own, so the Db is closed Clean, in one order, before the reopen.
    let terminated = rig.engine.await_terminated(Duration::from_secs(10)).await;
    assert_eq!(terminated, Ok(()), "the first engine's storage close ends");
    let again = rig.engine.db.close().await.map_err(|error| error.kind());
    assert_eq!(
        again,
        Err(slatedb::ErrorKind::Closed(slatedb::CloseReason::Clean)),
        "the first engine's storage close closed its Db"
    );
    crate::shard::test_support::inject_seal_open_load_fences(&rig.prefix, u32::MAX);
    let engine = start(
        rig.store.clone(),
        &rig.prefix,
        rig.settings,
        rig.ring_bytes,
        Duration::from_millis(2),
    )
    .await;
    let t0 = Instant::now();
    while engine
        .layout
        .seal
        .counters
        .open_failures
        .load(Ordering::Relaxed)
        == 0
    {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "the sealer's open meets the fence"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    engine.begin_close();
    let settled = engine
        .shutdown_handle()
        .settle(Duration::from_secs(8))
        .await;
    crate::shard::test_support::inject_seal_open_load_fences(&rig.prefix, 0);
    assert_eq!(settled, Some(Ok(())));
}

/// **One handle per stream.** After a restart, each stream the sealer
/// holds is held through the very handle the engine serves it from, also
/// when requests load the streams while the sealer's open does: a load
/// holds nothing itself, so the sealer never seals a handle the committer
/// does not write to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_sealer_holds_only_the_handle_the_engine_serves() {
    let mut rig = rig("one-handle", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x0AE1);
    let streams = hashes(&mut rng, 16);
    for hash in &streams {
        append(&rig.engine, *hash, vec![random_bytes(&mut rng, 100)]).await;
    }
    settle(&rig.engine).await;
    rig = reopen(rig).await;
    let held = rig.engine.layout.unsealed();
    assert_eq!(held.len(), streams.len(), "every stream with pages is held");
    for handle in held {
        assert!(
            std::sync::Arc::ptr_eq(&handle, &rig.engine.resident_handle(&handle.hash).unwrap()),
            "the sealer holds the served handle"
        );
    }
    rig.engine.begin_close();
}

/// An engine started with `cfg`'s handle eviction, its sealer open.
async fn eviction_engine(
    label: &str,
    cfg: crate::shard::ShardConfig,
) -> std::sync::Arc<crate::shard::ShardEngine> {
    let store: std::sync::Arc<dyn object_store::ObjectStore> =
        std::sync::Arc::new(object_store::memory::InMemory::new());
    let prefix = super::tests::unique(label);
    let db = std::sync::Arc::new(
        crate::keyspace::db_builder(
            crate::sharddir::shard_db_path(&prefix).as_str(),
            store.clone(),
        )
        .build()
        .await
        .unwrap(),
    );
    let engine = crate::shard::ShardEngine::start(
        prefix,
        db,
        store,
        cfg,
        None,
        crate::shard::ShardMaintenance::default(),
    );
    engine.seal_ready().await.unwrap();
    engine
}

/// Wait (at most 10 s) until at most `left` handles are resident.
async fn evicted_down_to(engine: &crate::shard::ShardEngine, left: usize) {
    let t0 = Instant::now();
    while engine.resident_streams() > left {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "the sealer's loop never evicted down to {left}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// **The sealer's loop evicts idle handles.** An engine whose handles idle
/// out after a millisecond: a stream loaded and left alone (no unsealed
/// page, so not held) is evicted by the loop's next eviction round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_sealer_loop_evicts_an_idle_handle() {
    let engine = eviction_engine(
        "idle-evict",
        crate::shard::ShardConfig {
            handle_idle_evict: Duration::from_millis(1),
            ..Default::default()
        },
    )
    .await;
    let hash = hashes(&mut StdRng::seed_from_u64(0x1D1E), 1)[0];
    drop(engine.stream_handle(hash).await.unwrap());
    assert_eq!(engine.resident_streams(), 1, "the load made it resident");
    evicted_down_to(&engine, 0).await;
    engine.begin_close();
}

/// **With idle eviction off, the cap still evicts.** An engine that never
/// evicts by age but keeps at most one resident handle: of three streams
/// held together and let go, the loop's next round leaves one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_sealer_loop_evicts_down_to_the_cap_with_idle_eviction_off() {
    let engine = eviction_engine(
        "cap-evict",
        crate::shard::ShardConfig {
            handle_idle_evict: Duration::ZERO,
            handle_max_resident: 1,
            ..Default::default()
        },
    )
    .await;
    let mut held = Vec::new();
    for hash in hashes(&mut StdRng::seed_from_u64(0xCA9), 3) {
        held.push(engine.stream_handle(hash).await.unwrap());
    }
    assert_eq!(engine.resident_streams(), 3, "a held handle stays");
    drop(held);
    evicted_down_to(&engine, 1).await;
    engine.begin_close();
}

/// **A segment object is never overwritten.** The name the next seal's
/// object takes already holds bytes: the seal's create-only PUT is refused,
/// the seal fails, the bytes stay, and the stream's pages stay unsealed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_seal_never_overwrites_an_existing_object() {
    use object_store::ObjectStoreExt;
    let rig = rig("create-only", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xC4EA);
    let hash = hashes(&mut rng, 1)[0];
    append(&rig.engine, hash, vec![random_bytes(&mut rng, 300)]).await;
    settle(&rig.engine).await;
    let sp = &rig.engine.layout.seal;
    let id = crate::spill::object::ObjectId {
        home: 0,
        epoch: rig.engine.writer_epoch,
        seq: sp.next_seq.load(Ordering::Relaxed) + 1,
    };
    let path = object_store::path::Path::from(crate::spill::object_path(&rig.path, id));
    rig.store
        .put(&path, Bytes::from_static(b"not this seal's").into())
        .await
        .unwrap();
    let refused = rig.engine.seal_once(Trigger::Requested).await;
    assert!(matches!(refused, Err(SealError::Store(_))), "{refused:?}");
    let kept = rig.store.get(&path).await.unwrap().bytes().await.unwrap();
    assert_eq!(&kept[..], b"not this seal's", "the object was overwritten");
    let handle = rig.engine.stream_handle(hash).await.unwrap();
    assert_eq!(
        handle.state.lock().unwrap().applied.absorbed,
        0,
        "nothing sealed"
    );
    rig.engine.begin_close();
}

/// A live engine's task registry answers by role and state: its sealer is
/// running, a role nobody spawned is not, and an aborted sealer is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_task_registry_answers_by_role_and_state() {
    let rig = rig("roles", manual(), Duration::from_millis(2)).await;
    let tasks = &rig.engine.tasks;
    assert!(tasks.running("sealer"), "the sealer runs");
    assert!(tasks.running("committer"), "the committer runs");
    assert!(!tasks.running("no-such-role"), "nobody spawned this role");
    let sealer = rig.engine.test_abort_task("sealer");
    let t0 = Instant::now();
    while !sealer.is_finished() {
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "the sealer never stopped"
        );
        tokio::task::yield_now().await;
    }
    assert!(!tasks.running("sealer"), "an aborted sealer is not running");
    rig.engine.begin_close();
}

/// Settings under which no trigger fires within a test: only an open's
/// inherited seal (or a test) seals.
fn quiet() -> SealSettings {
    SealSettings {
        age_seal: Duration::from_secs(3600),
        age_deadline: Duration::from_secs(7200),
        tick: Duration::from_millis(50),
        ..SealSettings::default()
    }
}

/// An engine closed with pages below every trigger, the engine that opened
/// after it on the same store (sealing only when `sealing`), and the
/// records the first one acked.
async fn inherited(label: &str, sealing: bool) -> (Rig, std::sync::Mutex<Oracle>) {
    let mut rig = rig(label, quiet(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x5EA1);
    let oracle = std::sync::Mutex::new(Oracle::default());
    for hash in hashes(&mut rng, 4) {
        append_recorded(
            &rig.engine,
            &oracle,
            hash,
            vec![random_bytes(&mut rng, 1000)],
        )
        .await;
    }
    let backlog = rig.engine.maintenance_snapshot().unabsorbed_frame_bytes;
    assert!(backlog > 0, "the appends left a backlog");
    let seals = rig
        .engine
        .layout
        .seal
        .counters
        .seals
        .load(Ordering::Relaxed);
    assert_eq!(seals, 0, "the appends stay below every trigger");
    rig.settings.auto = sealing;
    (reopen(rig).await, oracle)
}

/// Wait until the engine has no unsealed backlog and has counted the seal
/// that retired it (the backlog drops before the seal's counters move),
/// failing after `within`.
async fn wait_sealed(rig: &Rig, within: Duration) {
    let deadline = Instant::now() + within;
    let seals = &rig.engine.layout.seal.counters.seals;
    while rig.engine.maintenance_snapshot().unabsorbed_frame_bytes > 0
        || seals.load(Ordering::Relaxed) == 0
    {
        assert!(
            Instant::now() < deadline,
            "the inherited backlog was not sealed within {within:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The new engine's seal counters: seals, empty seals, failures, objects.
fn seal_counts(rig: &Rig) -> [u64; 4] {
    let c = &rig.engine.layout.seal.counters;
    [&c.seals, &c.empty_seals, &c.failures, &c.objects].map(|n| n.load(Ordering::Relaxed))
}

async fn read_all(rig: &Rig, oracle: &std::sync::Mutex<Oracle>) {
    let oracle = oracle.lock().unwrap().clone();
    for (hash, records) in &oracle {
        read_back(&rig.engine, *hash, records, Deliver::Durable)
            .await
            .unwrap();
    }
}

/// **An open seals what the engine before it left unsealed.** The pages an
/// engine closes with sit below every trigger, and an open restarts their
/// age; a fresh engine on the same store seals them at its first
/// evaluation instead of at the age trigger, so a moved shard's backlog is
/// not counted as maintenance without progress until then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_open_seals_the_pages_the_engine_before_it_left_unsealed() {
    let (rig, oracle) = inherited("inherit", true).await;
    wait_sealed(&rig, Duration::from_secs(5)).await;
    assert_eq!(seal_counts(&rig), [1, 0, 0, 1], "one seal, one object");
    read_all(&rig, &oracle).await;
    rig.engine.begin_close();
}

/// **A failed inherited seal is retried at its backoff.** The first seal
/// the open asks for fails at its object PUT; the next one runs once the
/// backoff ends, not at the age trigger the open restarted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_failed_inherited_seal_is_retried_at_its_backoff() {
    // The new engine opens with sealing off, so the PUT fails from its
    // first seal on, however soon after the open the sealer evaluates.
    let (rig, oracle) = inherited("inherit-retry", false).await;
    let seal = &rig.engine.layout.seal;
    seal.hooks.fail_puts.store(true, Ordering::Relaxed);
    seal.configure(|s| s.auto = true);
    let t0 = Instant::now();
    while seal.counters.failures.load(Ordering::Relaxed) == 0 {
        assert!(t0.elapsed() < Duration::from_secs(5), "no seal failed");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    seal.hooks.fail_puts.store(false, Ordering::Relaxed);
    wait_sealed(&rig, Duration::from_secs(3)).await;
    assert_eq!(
        seal_counts(&rig),
        [1, 0, 1, 1],
        "one failure, then one seal"
    );
    read_all(&rig, &oracle).await;
    rig.engine.begin_close();
}

/// **An open with nothing unsealed seals nothing.** An engine that sealed
/// everything before it closed leaves its successor no seal to run, so a
/// cell's restart adds no object PUT.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_open_with_nothing_unsealed_seals_nothing() {
    let rig = rig("inherit-none", quiet(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x5EA2);
    let oracle = std::sync::Mutex::new(Oracle::default());
    for hash in hashes(&mut rng, 4) {
        append_recorded(
            &rig.engine,
            &oracle,
            hash,
            vec![random_bytes(&mut rng, 1000)],
        )
        .await;
    }
    rig.engine.seal_once(Trigger::Requested).await.unwrap();
    let backlog = rig.engine.maintenance_snapshot().unabsorbed_frame_bytes;
    assert_eq!(backlog, 0, "the requested seal took every page");
    let rig = reopen(rig).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(seal_counts(&rig), [0, 0, 0, 0], "the open sealed nothing");
    read_all(&rig, &oracle).await;
    rig.engine.begin_close();
}

/// **A seal its stream moved away from is refused whole**
/// (`transaction::seal`): the stream's sealed boundary stands at 0, so a
/// seal of `[1, 2)` (a snapshot it no longer matches) is answered "moved
/// since its snapshot" and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_seal_its_stream_moved_away_from_is_refused() {
    let rig = rig_with("moved", manual(), 1 << 20, Duration::from_millis(2)).await;
    let hash = [0x5E; 16];
    let records = vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")];
    append(&rig.engine, hash, records).await;
    let id = crate::spill::object::ObjectId {
        home: 0,
        epoch: rig.engine.writer_epoch,
        seq: u64::MAX,
    };
    let (resp, refusal) = tokio::sync::oneshot::channel();
    let commit = super::SealCommit::Seal(super::SealBatch {
        object: Some(super::SealObjectRows {
            dir_key: crate::spill::directory::directory_key(id),
            dir_value: Vec::new(),
            ref_key: crate::spill::gc::refcount_key(id),
            ref_value: Vec::new(),
        }),
        streams: vec![super::SealAdvance {
            hash,
            from: 1,
            sealed_from: 1,
            upto: 2,
            bytes: 1,
            snapshot_remainder: Vec::new(),
        }],
        resp,
    });
    let seal = crate::shard::CommitOp::Seal(Box::new(commit));
    rig.engine.commit_group(vec![seal]).await;
    let why = refusal.await.expect("a refused seal is answered");
    assert!(why.contains("moved since its snapshot"), "{why}");
    let key = crate::spill::gc::refcount_key(id);
    assert_eq!(
        rig.engine.db.get(key).await.unwrap(),
        None,
        "no row of its own"
    );
    rig.engine.begin_close();
}

/// **One opening names each object once, and a failed PUT burns its sequence** (the write-once
/// obligation, GATE-DECISION-s22-join-2026-11-20 Addenda 79, 80). Every object writer takes its id
/// from `claim_object`: the home, this opening's writer epoch and the next sequence. A seal whose
/// PUT fails has used the sequence after a claim's, so the seal that lands names the one after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn one_opening_names_each_object_once_and_a_failed_put_burns_its_sequence() {
    let rig = rig("named-once", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x0B1E);
    let hash = hashes(&mut rng, 1)[0];
    let first = rig.engine.claim_object().id;
    append(&rig.engine, hash, vec![random_bytes(&mut rng, 300)]).await;
    settle(&rig.engine).await;
    let seal = &rig.engine.layout.seal;
    seal.hooks.fail_puts.store(true, Ordering::Relaxed);
    let failed = rig.engine.seal_once(Trigger::Requested).await;
    assert!(failed.is_err(), "the PUT fails: {failed:?}");
    seal.hooks.fail_puts.store(false, Ordering::Relaxed);
    let landed = rig
        .engine
        .seal_once(Trigger::Requested)
        .await
        .unwrap()
        .object;
    let landed = landed.expect("the retry seals an object");
    let after = rig.engine.claim_object().id;
    let seqs = (first.seq, landed.seq, after.seq);
    assert_eq!(
        seqs,
        (first.seq, first.seq + 2, first.seq + 3),
        "(a claim, the seal after a failed one, a claim)"
    );
    assert!(
        [first, landed, after]
            .iter()
            .all(|id| (id.home, id.epoch) == (first.home, first.epoch))
    );
    rig.engine.begin_close();
}

/// **Two openings of one home's log never name one path** (Addenda 79, 80): the reopened engine's
/// writer epoch is past the first's, so its objects' paths are new while the first's keep their bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn two_openings_of_one_homes_log_never_name_one_path() {
    let mut rig = rig("named-apart", manual(), Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0x0B1F);
    let hash = hashes(&mut rng, 1)[0];
    let mut named = Vec::new();
    for _ in 0..2 {
        append(&rig.engine, hash, vec![random_bytes(&mut rng, 300)]).await;
        settle(&rig.engine).await;
        let report = rig.engine.seal_once(Trigger::Requested).await.unwrap();
        named.push(report.object.expect("an object"));
        rig = reopen(rig).await;
    }
    let paths: Vec<String> = named
        .iter()
        .map(|id| {
            rig.engine
                .object_path_of(crate::spill::gc::ObjectKind::Segment, *id)
        })
        .collect();
    assert_eq!(named[0].home, named[1].home, "one home's log");
    assert!(
        named[1].epoch > named[0].epoch,
        "the reopened epoch is past the first: {named:?}"
    );
    assert_ne!(paths[0], paths[1]);
    rig.engine.begin_close();
}
