#![cfg(test)]
//! Appends and seals on one task, cold walks on three, folds and merges on
//! another, cleaning passes and deletes on a fifth, where every object pays a
//! copy: a copy joins chunks that reads hold and folds move, and every record
//! acked before a walk is read by it, exactly; then a restart, and every
//! record reads back at both visibilities.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rand::{Rng, SeedableRng, rngs::StdRng};

use super::super::super::Trigger;
use super::super::super::gc_tests::{copy_everything, gc_rig};
use super::super::super::tests::{
    Oracle, ReadAt, append_recorded, hashes, merged, random_bytes, read_back, reopen,
};
use crate::shard::{Deliver, ShardEngine};

type Shared = Arc<Mutex<Oracle>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn copies_racing_reads_seals_folds_and_deletes_lose_nothing() {
    let rig = gc_rig("clean-race").await;
    let engine = &rig.engine;
    let mut rng = StdRng::seed_from_u64(0xC0A1);
    let streams = hashes(&mut rng, 3);
    let oracle = Shared::default();
    let stop = AtomicBool::new(false);
    let appender = async {
        for _ in 0..120 {
            let hash = streams[rng.random_range(0..streams.len())];
            let len = rng.random_range(50..2000);
            let records = vec![random_bytes(&mut rng, len)];
            append_recorded(engine, &oracle, hash, records).await;
            let seal = rng.random_bool(0.5);
            seal_if(engine, seal).await;
        }
        stop.store(true, Ordering::Relaxed);
    };
    let walkers = (0..3).map(|seed| walker(engine, &oracle, &stop, &streams, seed));
    tokio::join!(
        appender,
        futures_util::future::join_all(walkers),
        folder(engine, &stop),
        cleaner(engine, &stop),
    );
    let copied = engine
        .gc_state()
        .counters
        .cleaned_chunks
        .load(Ordering::Relaxed);
    assert!(copied > 0, "the passes copied something");
    let rig = reopen(rig).await;
    let oracle = oracle.lock().unwrap().clone();
    for (hash, acked) in &oracle {
        for deliver in [Deliver::Durable, Deliver::Applied] {
            read_back(&rig.engine, *hash, acked, deliver).await.unwrap();
        }
    }
    rig.engine.begin_close();
}

async fn seal_if(engine: &Arc<ShardEngine>, seal: bool) {
    if seal {
        engine.seal_once(Trigger::Requested).await.unwrap();
    }
}

/// Cold walks of random streams until `stop`, each checked against the
/// records acked before it started.
async fn walker(
    engine: &Arc<ShardEngine>,
    oracle: &Shared,
    stop: &AtomicBool,
    streams: &[[u8; 16]],
    seed: u64,
) {
    let mut rng = StdRng::seed_from_u64(seed);
    while !stop.load(Ordering::Relaxed) {
        let hash = streams[rng.random_range(0..streams.len())];
        let acked = oracle.lock().unwrap().get(&hash).cloned();
        walk(engine, hash, &acked.unwrap_or_default()).await;
        tokio::task::yield_now().await;
    }
}

/// Read `hash` from 0 to the end of `acked`, every record exact (records
/// appended since may follow; they are not checked).
async fn walk(engine: &Arc<ShardEngine>, hash: [u8; 16], acked: &BTreeMap<u64, Bytes>) {
    let end = acked.keys().next_back().map_or(0, |last| last + 1);
    let mut from = 0;
    let began = Instant::now();
    while from < end {
        assert!(
            began.elapsed() < Duration::from_secs(30),
            "the walk stalled at {from} of {end}"
        );
        let page = merged(engine, hash, ReadAt::all(from, 256 << 10), Deliver::Durable)
            .await
            .unwrap();
        for r in page.recs.iter().take_while(|r| r.off < end) {
            assert_eq!(r.off, from, "dense from 0");
            assert_eq!(acked.get(&from).map(|b| &b[..]), Some(&r.payload[..]));
            from += 1;
        }
        tokio::task::yield_now().await;
    }
}

/// Folds, and merges what is due, every 30 ms until `stop`.
async fn folder(engine: &Arc<ShardEngine>, stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        engine.fold_once().await.unwrap();
        if let Some(merge) = engine.merge_once().await {
            merge.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

/// Copies every object, then deletes what the copies released, every 20 ms
/// until `stop`.
async fn cleaner(engine: &Arc<ShardEngine>, stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        copy_everything(engine).await;
        engine.clean_pass().await.unwrap();
        engine.collect().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
