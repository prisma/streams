#![cfg(test)]
//! The resident cap holds at every load, not at the sealer's next sweep
//! (Wave 2, W2.2a): on a real engine, what a burst of cold loads evicts and
//! what it never does.
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;

use crate::shard::{RingBatch, ShardConfig, ShardEngine, ShardMaintenance, StreamHandle};

/// An engine that keeps `cap` handles, never evicts by age, and holds a tail
/// ring of `ring` bytes.
async fn engine(cap: usize, ring: usize) -> Arc<ShardEngine> {
    let store = Arc::new(object_store::memory::InMemory::new());
    let db = crate::keyspace::db_builder("evict-tests", store.clone())
        .build()
        .await
        .unwrap();
    let cfg = ShardConfig {
        tail_ring_bytes: ring,
        handle_idle_evict: Duration::ZERO,
        handle_max_resident: cap,
        ..Default::default()
    };
    let ledger = ShardMaintenance::default();
    ShardEngine::start("evict-tests".into(), Arc::new(db), store, cfg, None, ledger)
}

fn stream(n: u8) -> [u8; 16] {
    [n; 16]
}

async fn load(engine: &ShardEngine, n: u8) -> Arc<StreamHandle> {
    engine.stream_handle(stream(n)).await.unwrap()
}

/// Load each of `streams` and let go of it; the most handles resident after
/// any load.
async fn burst(engine: &ShardEngine, streams: std::ops::Range<u8>) -> usize {
    let mut most = 0;
    for n in streams {
        drop(load(engine, n).await);
        most = most.max(engine.resident_streams());
    }
    most
}

fn resident(engine: &ShardEngine, streams: std::ops::Range<u8>) -> Vec<u8> {
    streams
        .filter(|n| engine.resident_handle(&stream(*n)).is_some())
        .collect()
}

/// **A burst of cold loads holds no more handles than the cap**: 200 streams
/// read one after another on an engine capped at 16. The sealer's sweep, every
/// five seconds, let the whole burst in first.
#[tokio::test(crate = "crate::test_rt")]
async fn a_burst_of_cold_loads_holds_no_more_handles_than_the_cap() {
    let engine = engine(16, 0).await;
    assert_eq!(burst(&engine, 0..200).await, 16);
    assert_eq!(resident(&engine, 0..200), (184..200).collect::<Vec<u8>>());
    engine.begin_close();
}

/// A load evicts the stream longest untouched, not the one loaded first: of
/// four, the first is read again, so the fifth takes the second's place.
#[tokio::test(crate = "crate::test_rt")]
async fn a_load_evicts_the_stream_longest_untouched() {
    let engine = engine(4, 0).await;
    burst(&engine, 0..4).await;
    tokio::time::sleep(Duration::from_millis(3)).await;
    drop(load(&engine, 0).await);
    drop(load(&engine, 4).await);
    assert_eq!(resident(&engine, 0..5), [0, 2, 3, 4]);
    engine.begin_close();
}

/// A handle something holds is never evicted, whatever the cap: four held on
/// an engine capped at four stay, and each cold load beside them evicts the
/// one before it.
#[tokio::test(crate = "crate::test_rt")]
async fn a_held_handle_outlives_every_load_past_the_cap() {
    let engine = engine(4, 0).await;
    let mut held = Vec::new();
    for n in 0..4 {
        held.push(load(&engine, n).await);
    }
    assert_eq!(burst(&engine, 4..40).await, 5);
    for (n, handle) in (0..4).zip(&held) {
        assert!(Arc::ptr_eq(handle, &load(&engine, n).await), "stream {n}");
    }
    engine.begin_close();
}

/// One 1 KiB record at `offset`.
fn batch(offset: u64) -> RingBatch {
    RingBatch {
        first: offset,
        next: offset + 1,
        frames: vec![(offset, Bytes::from(vec![0; 1024]))],
        bytes: 1024,
    }
}

/// An engine capped at 8 whose ring holds one batch of each of the streams 0
/// to 7, published in stream order.
async fn ringed() -> Arc<ShardEngine> {
    let engine = engine(8, 1 << 20).await;
    for n in 0..8 {
        engine.ring_publish(&load(&engine, n).await, &batch(0));
    }
    assert_eq!(engine.resident_streams(), 8);
    engine
}

/// **A burst of cold loads evicts through the tail ring**: with every
/// resident handle pinned by a ring batch and nothing else, a load gives up
/// the oldest batch and evicts its stream, and the bytes return to the budget.
/// The rest of the burst takes one another's place, and the ring keeps the
/// other seven tails.
#[tokio::test(crate = "crate::test_rt")]
async fn a_burst_of_cold_loads_evicts_the_streams_only_the_ring_pins() {
    let engine = ringed().await;
    assert_eq!(burst(&engine, 8..60).await, 8);
    assert_eq!(resident(&engine, 0..60), [1, 2, 3, 4, 5, 6, 7, 59]);
    assert_eq!(engine.ring_evicted.load(Ordering::Relaxed), 1);
    assert_eq!(engine.ring_resident_bytes(), 7 * 1024);
    engine.begin_close();
}

/// A stream with two batches in the ring leaves with its second: the ring
/// gives up one batch a load, the oldest first, so streams 0 and 1, published
/// in turn twice, leave at the third load and the fourth.
#[tokio::test(crate = "crate::test_rt")]
async fn a_stream_leaves_with_its_last_ring_batch() {
    let engine = engine(4, 1 << 20).await;
    for offset in 0..2 {
        for n in 0..2 {
            engine.ring_publish(&load(&engine, n).await, &batch(offset));
        }
    }
    let mut held = vec![load(&engine, 2).await, load(&engine, 3).await];
    let mut left = Vec::new();
    for n in 4..8 {
        held.push(load(&engine, n).await);
        left.push((resident(&engine, 0..2), engine.ring_resident_bytes() / 1024));
    }
    let want = [(vec![0, 1], 3), (vec![0, 1], 2), (vec![1], 1), (vec![], 0)];
    assert_eq!(left, want, "(streams 0 and 1 resident, KiB in the ring)");
    engine.begin_close();
}

/// A ring batch of a stream something else holds is not given up: evicting
/// its handle is not possible, so its tail would be lost for nothing.
#[tokio::test(crate = "crate::test_rt")]
async fn a_held_streams_ring_batch_is_not_given_up() {
    let engine = ringed().await;
    let mut held = Vec::new();
    for n in 0..8 {
        held.push(load(&engine, n).await);
    }
    burst(&engine, 8..60).await;
    assert_eq!(engine.ring_evicted.load(Ordering::Relaxed), 0);
    assert_eq!(engine.ring_resident_bytes(), 8 * 1024);
    engine.begin_close();
}

/// The ring gives nothing up until the map is past the cap, and nothing at
/// all on a shard without one.
#[tokio::test(crate = "crate::test_rt")]
async fn the_ring_gives_nothing_up_at_the_cap_or_without_one() {
    for cap in [2, 0] {
        let engine = engine(cap, 1 << 20).await;
        engine.ring_publish(&load(&engine, 0).await, &batch(0));
        assert_eq!(burst(&engine, 1..2).await, 2);
        assert_eq!(engine.ring_evicted.load(Ordering::Relaxed), 0, "cap {cap}");
        engine.begin_close();
    }
}

/// Without a cap every handle stays, at a load and at a sweep.
#[tokio::test(crate = "crate::test_rt")]
async fn a_shard_without_a_cap_keeps_every_handle() {
    let engine = engine(0, 0).await;
    assert_eq!(burst(&engine, 0..40).await, 40);
    let an_hour = Duration::from_secs(3_600);
    assert_eq!(engine.evict_idle_handles(an_hour, 0), 0);
    assert_eq!(engine.evict_idle_handles(Duration::ZERO, 0), 0);
    assert_eq!(engine.resident_streams(), 40);
    engine.begin_close();
}

/// A load looks at sixteen handles: with sixteen held ones before it the one
/// clean handle stays, and the next load, starting there, evicts it.
#[tokio::test(crate = "crate::test_rt")]
async fn a_load_looks_at_sixteen_handles() {
    let engine = engine(17, 0).await;
    let mut held = Vec::new();
    for n in 0..16 {
        held.push(load(&engine, n).await);
    }
    burst(&engine, 16..18).await;
    assert_eq!(resident(&engine, 16..19), [16, 17], "past the sixteen");
    burst(&engine, 18..19).await;
    assert_eq!(resident(&engine, 16..19), [17, 18]);
    engine.begin_close();
}

/// A sweep evicts a handle touched at its cutoff and none touched since; past
/// the cap it goes on, longest untouched first, to all that nothing holds.
/// The queue forgets the streams that left.
#[tokio::test(crate = "crate::test_rt")]
async fn a_sweep_evicts_to_its_cutoff_and_then_to_the_cap() {
    let engine = engine(8, 0).await;
    let held = load(&engine, 0).await;
    for n in 1..8 {
        let handle = load(&engine, n).await;
        handle
            .last_touch_ms
            .store(100 + u64::from(n), Ordering::Relaxed);
    }
    held.last_touch_ms.store(0, Ordering::Relaxed);
    let sweep = |cutoff, cap| {
        let mut map = engine.streams.lock().unwrap();
        (map.sweep(cutoff, cap), map.clock.len())
    };
    assert_eq!(sweep(Some(102), 8), (2, 6), "(evicted, queued): by age");
    assert_eq!(resident(&engine, 0..8), [0, 3, 4, 5, 6, 7]);
    assert_eq!(sweep(Some(103), 4), (2, 4), "by age and past the cap");
    assert_eq!(resident(&engine, 0..8), [0, 5, 6, 7]);
    assert_eq!(sweep(None, 1), (3, 1), "every one nothing holds");
    assert_eq!(resident(&engine, 0..8), [0]);
    let before_forget = engine.streams.lock().unwrap().evictions(&stream(0));
    engine.forget_stream(&stream(0));
    assert_eq!(
        engine.streams.lock().unwrap().evictions(&stream(0)),
        before_forget + 1,
        "a purged stream bumps its eviction counter"
    );
    assert_eq!(sweep(None, 8), (0, 0), "a purged stream leaves the queue");
    engine.begin_close();
}

/// A backward clock step on an unheld handle (`touched < queued`) still lets
/// the next cold load evict it instead of re-queuing it behind newer streams.
#[tokio::test(crate = "crate::test_rt")]
async fn a_backward_touch_clock_still_evicts_the_unheld_handle() {
    let engine = engine(4, 0).await;
    burst(&engine, 0..4).await;
    engine
        .resident_handle(&stream(0))
        .unwrap()
        .last_touch_ms
        .store(0, Ordering::Relaxed);
    drop(load(&engine, 4).await);
    assert_eq!(resident(&engine, 0..5), [1, 2, 3, 4]);
    engine.begin_close();
}

/// An eviction counts against its own stream, so only a load of that one
/// reads again, and a load that found the stream resident takes that handle
/// whatever was counted.
#[tokio::test(crate = "crate::test_rt")]
async fn an_eviction_counts_against_its_own_stream() {
    let engine = engine(0, 0).await;
    let (a, b) = (stream(1), stream(2));
    let (first, second) = (load(&engine, 1).await, load(&engine, 1).await);
    assert!(Arc::ptr_eq(&first, &second));
    let mut map = engine.streams.lock().unwrap();
    let before = (map.evictions(&a), map.evictions(&b));
    map.evict(&a);
    assert_eq!(
        (map.evictions(&a), map.evictions(&b)),
        (before.0 + 1, before.1)
    );
    assert!(map.keep(first.clone(), before.0, 0).is_none(), "read again");
    assert!(map.keep(first.clone(), before.0 + 1, 0).is_some());
    let kept = map.keep(second, before.0, 0).unwrap();
    assert!(Arc::ptr_eq(&kept, &first), "the one resident");
    drop(map);
    engine.begin_close();
}

/// Repeated direct `evict()` + reload cycles must never accumulate duplicate
/// entries for the same stream in `ResidentMap::clock`, which would survive
/// `sweep()` and exhaust `PROBES = 16` without evicting unheld streams (`W-6`).
#[tokio::test(crate = "crate::test_rt")]
async fn evict_and_reload_never_duplicates_clock_entries() {
    let engine = engine(4, 0).await;
    for _ in 0..20 {
        drop(load(&engine, 0).await);
        engine.streams.lock().unwrap().evict(&stream(0));
    }
    let _pinned = load(&engine, 0).await;
    let clock_len = engine.streams.lock().unwrap().clock.len();
    assert_eq!(
        clock_len, 1,
        "clock must hold at most one entry per stream across evict+reload churn"
    );
    // Loading unheld streams 1..4 fills the cap of 4; loading 4 must evict 1
    // rather than burning PROBES on duplicate entries of stream 0.
    burst(&engine, 1..5).await;
    assert_eq!(
        engine.resident_streams(),
        4,
        "cap holds when stream 0 is pinned after churn"
    );
    assert_eq!(resident(&engine, 0..5), [0, 2, 3, 4]);

    // Reloading stream 1 (which `evict_next()` evicted) re-queues it cleanly.
    drop(load(&engine, 1).await);
    {
        let map = engine.streams.lock().unwrap();
        assert_eq!(map.clock.len(), map.len());
        assert_eq!(map.queued.len(), map.len());
    }

    // Directly evicting stream 2, then running `sweep`, clears `queued` so
    // reloading stream 2 re-queues it cleanly.
    engine.streams.lock().unwrap().evict(&stream(2));
    engine.streams.lock().unwrap().sweep(None, 4);
    drop(load(&engine, 2).await);
    {
        let map = engine.streams.lock().unwrap();
        assert_eq!(map.clock.len(), map.len());
        assert_eq!(map.queued.len(), map.len());
    }

    // Directly evicting the front stream, then letting `evict_next()` pop the
    // stale entry, also clears `queued` so reloading it re-queues it.
    let front = engine.streams.lock().unwrap().clock.front().unwrap().0;
    let reload_byte = front[0];
    engine.streams.lock().unwrap().evict(&front);
    // Re-fill to cap (4) with stream 9, then trigger `evict_next()` with stream 10.
    drop(load(&engine, 9).await);
    drop(load(&engine, 10).await);
    drop(load(&engine, reload_byte).await);
    {
        let map = engine.streams.lock().unwrap();
        assert_eq!(map.clock.len(), map.len());
        assert_eq!(map.queued.len(), map.len());
    }

    engine.begin_close();
}

/// `ResidentMap::clear_all` drops every handle, releases the table capacities,
/// and bumps every eviction counter so a racing cold load re-reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn clear_all_drops_handles_and_advances_eviction_counters() {
    let engine = engine(4, 0).await;
    burst(&engine, 0..4).await;
    let hash = stream(0);
    let handle = load(&engine, 0).await;
    let before = engine.streams.lock().unwrap().evictions(&hash);
    assert_eq!(engine.resident_streams(), 4);

    engine.streams.lock().unwrap().clear_all();
    {
        let mut map = engine.streams.lock().unwrap();
        assert_eq!(map.len(), 0);
        assert_eq!(map.map.capacity(), 0);
        assert_eq!(map.clock.len(), 0);
        assert_eq!(map.queued.len(), 0);
        assert_eq!(map.evictions(&hash), before.wrapping_add(1));
        assert!(
            map.keep(handle.clone(), before, 4).is_none(),
            "stale eviction count must force a reload"
        );
    }
    drop(handle);
    engine.begin_close();
}
