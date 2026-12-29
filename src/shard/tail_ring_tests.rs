//! The durable-tail ring's eviction bookkeeping across a gap reset, and the
//! pages a ring read inspects.
use crate::crypto::{StreamKey, derive_subkey};
use crate::crypto_page::{PageCipher, PageLane, stamped};
use crate::shard::{RingBatch, RingScan, ShardConfig, ShardEngine, ShardMaintenance, StreamHandle};
use bytes::Bytes;
use std::sync::Arc;

async fn engine(tail_ring_bytes: usize) -> Arc<ShardEngine> {
    let store = Arc::new(object_store::memory::InMemory::new());
    let db = Arc::new(
        crate::keyspace::db_builder("tail-ring-tests", store.clone())
            .build()
            .await
            .unwrap(),
    );
    ShardEngine::start(
        "tail-ring-tests".into(),
        db,
        store,
        ShardConfig {
            tail_ring_bytes,
            ..Default::default()
        },
        None,
        ShardMaintenance::default(),
    )
}

/// A batch of `n` opaque one-record pages of `size` bytes at consecutive
/// offsets from `from`.
fn frames(from: u64, n: u64, size: usize) -> RingBatch {
    let mut batch = RingBatch::default();
    for offset in from..from + n {
        batch.push_page(offset, offset, Bytes::from(vec![0u8; size]));
    }
    batch
}

fn batch_starts(handle: &StreamHandle) -> Vec<u64> {
    handle
        .ring
        .lock()
        .unwrap()
        .batches
        .iter()
        .map(|b| b.first)
        .collect()
}

/// A gap reset drops the reset stream's stale batches and forgets only
/// ITS eviction slot: the other streams keep theirs, so budget pressure
/// still evicts them in publish order while the reset stream's later
/// batches survive behind them.
#[tokio::test(crate = "crate::test_rt")]
async fn gap_reset_keeps_the_other_streams_eviction_slots() {
    let engine = engine(3 * 1024).await;
    let a = engine.stream_handle([1; 16]).await.unwrap();
    let b = engine.stream_handle([2; 16]).await.unwrap();
    engine.ring_publish(&a, &frames(0, 1, 1024));
    engine.ring_publish(&b, &frames(0, 1, 1024));
    // A's next batch skips offsets 1..5: its stale batch is dropped and its
    // slot re-queued behind B's.
    engine.ring_publish(&a, &frames(5, 1, 1024));
    assert_eq!(batch_starts(&a), vec![5]);
    assert_eq!(engine.ring_resident_bytes(), 2 * 1024);
    // Two more frames overrun the budget by one: the slot at the front of
    // the queue, B's, is evicted; A's batches are untouched.
    engine.ring_publish(&a, &frames(6, 2, 1024));
    assert_eq!(
        batch_starts(&a),
        vec![5, 6],
        "the reset stream keeps its later batches"
    );
    assert!(
        batch_starts(&b).is_empty(),
        "the other stream's slot was evicted first"
    );
    assert_eq!(engine.ring_resident_bytes(), 3 * 1024);
    assert_eq!((pins(&a), pins(&b)), (2, 0), "one a batch left");
}

/// The FIFO entries counted on `handle`.
fn pins(handle: &StreamHandle) -> u32 {
    handle.ring_pins.load(std::sync::atomic::Ordering::Relaxed)
}

/// **The oldest unheld batch is given up for a load past the cap**, of the
/// sixteen oldest: with those held none is, and with one let go, its is.
#[tokio::test(crate = "crate::test_rt")]
async fn the_oldest_unheld_batch_of_sixteen_is_given_up() {
    let engine = engine(1 << 20).await;
    let mut held = Vec::new();
    for n in 0..17 {
        let handle = engine.stream_handle([n; 16]).await.unwrap();
        engine.ring_publish(&handle, &frames(0, 1, 1024));
        held.push(handle);
    }
    held.truncate(16);
    assert!(engine.ring_release_one().is_none(), "the seventeenth");
    drop(held.remove(5));
    let given = engine.ring_release_one().unwrap();
    assert_eq!((given.hash, pins(&given)), ([5; 16], 0));
    assert_eq!(ring_bytes(&given), (0, 0));
    assert_eq!(engine.ring_resident_bytes(), 16 * 1024);
    let next = engine.ring_release_one().unwrap();
    assert_eq!(next.hash, [16; 16], "now among the sixteen oldest");
    assert!(engine.ring_release_one().is_none(), "the rest are held");
    assert_eq!(
        engine
            .ring_evicted
            .load(std::sync::atomic::Ordering::Relaxed),
        2
    );
}

/// The bytes the ring of `handle` counts and the bytes of its batches.
fn ring_bytes(handle: &StreamHandle) -> (usize, usize) {
    let ring = handle.ring.lock().unwrap();
    (ring.bytes, ring.batches.iter().map(|b| b.bytes).sum())
}

/// An idle release empties the ring of a handle idle past the window that only the
/// resident map holds, and returns its bytes to the budget; a handle a reader holds and a
/// handle touched inside the window keep their rings, and every ring's count stays its
/// batches' bytes.
#[tokio::test(crate = "crate::test_rt")]
async fn an_idle_release_empties_only_the_rings_of_unheld_idle_handles() {
    use std::sync::atomic::Ordering;
    let engine = engine(16 * 1024).await;
    let idle = engine.stream_handle([1; 16]).await.unwrap();
    let held = engine.stream_handle([2; 16]).await.unwrap();
    let touched = engine.stream_handle([3; 16]).await.unwrap();
    for handle in [&idle, &held, &touched] {
        engine.ring_publish(handle, &frames(0, 1, 1024));
        engine.ring_publish(handle, &frames(1, 2, 1024));
    }
    idle.last_touch_ms.store(0, Ordering::Relaxed);
    held.last_touch_ms.store(0, Ordering::Relaxed);
    drop(idle);
    assert_eq!(engine.ring_resident_bytes(), 9 * 1024);

    engine.ring_release_idle(std::time::Duration::from_secs(60));

    let idle = engine.stream_handle([1; 16]).await.unwrap();
    assert_eq!(
        batch_starts(&idle),
        Vec::<u64>::new(),
        "the unheld idle handle's ring is empty"
    );
    assert_eq!(ring_bytes(&idle), (0, 0));
    assert_eq!((pins(&idle), pins(&held), pins(&touched)), (0, 2, 2));
    assert_eq!(
        batch_starts(&held),
        vec![0, 1],
        "a held handle keeps its ring"
    );
    assert_eq!(ring_bytes(&held), (3 * 1024, 3 * 1024));
    assert_eq!(
        batch_starts(&touched),
        vec![0, 1],
        "a touched handle keeps its ring"
    );
    assert_eq!(ring_bytes(&touched), (3 * 1024, 3 * 1024));
    assert_eq!(
        engine.ring_resident_bytes(),
        6 * 1024,
        "its bytes are back in the budget"
    );
}

/// The stored page of the one record at `offset`, as the shard log seals it.
fn sealed_page(offset: u64) -> Bytes {
    let subkey = derive_subkey(&StreamKey([7; 32]), &[9; 16], "", 1);
    let lane = PageLane {
        key_version: 1,
        routing_key: "",
    };
    let page = PageCipher::new(&subkey, &[8; 16])
        .seal(&lane, offset, &stamped(0, &[b"record"]))
        .unwrap();
    Bytes::from(page.bytes)
}

/// A ring read inspects no batch that starts at its window's end: the
/// window [0, 2) is served from its own batch although the next batch, at
/// 2, holds a page that fails admission. The control: the window [0, 3),
/// which reaches that page, is refused, so the served window never
/// admitted it.
#[tokio::test(crate = "crate::test_rt")]
async fn a_ring_read_inspects_no_batch_from_its_window_end() {
    let engine = engine(1 << 20).await;
    let handle = engine.stream_handle([3; 16]).await.unwrap();
    let mut window = RingBatch::default();
    window.push_page(0, 0, sealed_page(0));
    window.push_page(1, 1, sealed_page(1));
    engine.ring_publish(&handle, &window);
    let mut beyond = RingBatch::default();
    beyond.push_page(2, 2, Bytes::from_static(b"broken"));
    engine.ring_publish(&handle, &beyond);
    handle.state.lock().unwrap().durable.next = 3;
    let scan = |to| RingScan {
        from: 0,
        to,
        max_bytes: usize::MAX,
    };
    let hit = engine.ring_read(&handle, scan(2), None).unwrap();
    let served: Vec<(u64, u64)> = hit.frames.iter().map(|s| (s.first(), s.last())).collect();
    assert_eq!(served, vec![(0, 0), (1, 1)]);
    assert_eq!(hit.last_offset, Some(1));
    assert!(engine.ring_read(&handle, scan(3), None).is_none());
}

/// A ring read skips every batch that ends at or before its window's
/// start without inspecting its pages: the window [2, 3) is served from the
/// batch at 2 although the batch before it, which ends at 2, holds an entry
/// that claims offset 2 and fails admission. The control: the window
/// [1, 3), which starts inside that batch, inspects the entry and is
/// refused.
#[tokio::test(crate = "crate::test_rt")]
async fn a_ring_read_inspects_no_batch_that_ends_at_its_window_start() {
    let engine = engine(1 << 20).await;
    let handle = engine.stream_handle([4; 16]).await.unwrap();
    let before = RingBatch {
        first: 0,
        next: 2,
        frames: vec![(2, Bytes::from_static(b"broken"))],
        bytes: 6,
    };
    engine.ring_publish(&handle, &before);
    let mut window = RingBatch::default();
    window.push_page(2, 2, sealed_page(2));
    engine.ring_publish(&handle, &window);
    handle.state.lock().unwrap().durable.next = 3;
    let scan = |from| RingScan {
        from,
        to: 3,
        max_bytes: usize::MAX,
    };
    let hit = engine.ring_read(&handle, scan(2), None).unwrap();
    let served: Vec<(u64, u64)> = hit.frames.iter().map(|s| (s.first(), s.last())).collect();
    assert_eq!(served, vec![(2, 2)]);
    assert_eq!(hit.last_offset, Some(2));
    assert!(engine.ring_read(&handle, scan(1), None).is_none());
}

/// Regression test for `W-5`: `forget_stream` on a purged stream must release
/// its tail-ring batches and FIFO pins (leaving other live streams intact) so
/// purged handles do not leak tail-ring memory on write-idle shards.
#[tokio::test(crate = "crate::test_rt")]
async fn forget_stream_releases_tail_ring_batches_without_touching_neighbors() {
    let engine = engine(16 * 1024).await;
    let purged = engine.stream_handle([0xA1; 16]).await.unwrap();
    let live = engine.stream_handle([0xA2; 16]).await.unwrap();
    engine.ring_publish(&purged, &frames(0, 1, 1024));
    engine.ring_publish(&purged, &frames(1, 1, 1024));
    engine.ring_publish(&live, &frames(0, 1, 1024));
    assert_eq!(engine.ring_resident_bytes(), 3 * 1024);

    engine.forget_stream(&purged.hash);

    assert_eq!(pins(&purged), 0, "purged handle must drop all FIFO pins");
    assert_eq!(ring_bytes(&purged), (0, 0), "purged ring must be drained");
    assert_eq!(
        engine.ring_resident_bytes(),
        1024,
        "only live neighbor's batch stays resident"
    );
    assert_eq!(pins(&live), 1);
    assert_eq!(batch_starts(&live), vec![0]);
}

fn run_gap_release_round(
    engine: &ShardEngine,
    hashes: &[[u8; 16]],
    start: &std::sync::Barrier,
    end: &std::sync::Barrier,
    r: usize,
) -> Result<(), String> {
    use std::sync::atomic::Ordering;
    for hash in hashes {
        let h = engine.streams.lock().unwrap().get(hash).cloned().unwrap();
        engine.ring_publish(&h, &frames(0, 1, 1024));
        h.last_touch_ms.store(0, Ordering::Relaxed);
    }
    let evicted_before = engine.ring_evicted.load(Ordering::Relaxed);
    start.wait();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while engine.ring_evicted.load(Ordering::Relaxed) == evicted_before
        && std::time::Instant::now() < deadline
    {
        std::hint::spin_loop();
    }
    let live: Vec<_> = {
        let map = engine.streams.lock().unwrap();
        hashes.iter().filter_map(|h| map.get(h).cloned()).collect()
    };
    for h in &live {
        engine.ring_publish(h, &frames(5, 1, 1024));
    }
    drop(live);
    end.wait();
    let mut failure = None;
    for hash in hashes {
        let h = engine.streams.lock().unwrap().get(hash).cloned().unwrap();
        let batches = h.ring.lock().unwrap().batches.len();
        let pin_count = usize::try_from(pins(&h)).unwrap();
        if batches != pin_count && failure.is_none() {
            failure = Some(format!(
                "round {r}: ring.batches.len() ({batches}) != ring_pins ({pin_count})"
            ));
        }
        drop(h);
        engine.forget_stream(hash);
    }
    failure.map_or(Ok(()), Err)
}

fn run_releaser(
    engine: &ShardEngine,
    start: &std::sync::Barrier,
    end: &std::sync::Barrier,
    stop: &std::sync::atomic::AtomicBool,
    rounds: u64,
) {
    use std::sync::atomic::Ordering;
    for _ in 0..rounds {
        start.wait();
        if stop.load(Ordering::Acquire) {
            return;
        }
        engine.ring_release_idle(std::time::Duration::from_nanos(1));
        end.wait();
    }
}

fn run_gap_rounds(
    engine: &ShardEngine,
    all_hashes: &[Vec<[u8; 16]>],
    barriers: (&std::sync::Barrier, &std::sync::Barrier),
    stop: &std::sync::atomic::AtomicBool,
) -> Option<String> {
    use std::sync::atomic::Ordering;
    let (start, end) = barriers;
    for (r, hashes) in all_hashes.iter().enumerate() {
        let Err(err) = run_gap_release_round(engine, hashes, start, end, r) else {
            continue;
        };
        if r + 1 < all_hashes.len() {
            stop.store(true, Ordering::Release);
            start.wait();
        }
        return Some(err);
    }
    None
}

/// Regression test for `W-7B`: concurrent gap-reset `ring_publish` and
/// `ring_release_idle` / `ring_release_one` must never desynchronize
/// `ring.batches.len()` from `ring_pins` or `ring_resident_bytes`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn concurrent_gap_reset_and_ring_release_preserve_batch_pin_invariant() {
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;
    let engine = engine(4 << 20).await;
    let rounds = 64u64;
    let batch_n = 64u64;
    let mut all_hashes = Vec::with_capacity(usize::try_from(rounds).unwrap());
    for r in 0..rounds {
        let mut hashes = Vec::with_capacity(usize::try_from(batch_n).unwrap());
        for i in 0..batch_n {
            let mut hash = [0u8; 16];
            hash[..8].copy_from_slice(&r.to_be_bytes());
            hash[8..].copy_from_slice(&i.to_be_bytes());
            let _ = engine.stream_handle(hash).await.unwrap();
            hashes.push(hash);
        }
        all_hashes.push(hashes);
    }
    let start = Barrier::new(2);
    let end = Barrier::new(2);
    let stop = AtomicBool::new(false);
    let failure = std::thread::scope(|scope| {
        scope.spawn(|| run_releaser(&engine, &start, &end, &stop, rounds));
        run_gap_rounds(&engine, &all_hashes, (&start, &end), &stop)
    });
    if let Some(err) = failure {
        panic!("{err}");
    }
}

/// Pins the re-verification boundaries inside `ring_release_idle_one` and
/// `RingFifo::pop_unheld_clone` when another reader or touch races the peek.
#[tokio::test(crate = "crate::test_rt")]
async fn ring_release_rechecks_touch_cutoff_and_strong_count_under_lock() {
    use std::sync::atomic::Ordering;
    let engine = engine(1 << 20).await;
    let h = engine.stream_handle([0xB2; 16]).await.unwrap();
    engine.ring_publish(&h, &frames(0, 1, 1024));
    engine.ring_publish(&h, &frames(1, 1, 1024));
    engine.ring_publish(&h, &frames(2, 1, 1024));
    h.last_touch_ms.store(100, Ordering::Relaxed);

    // Extra reader clone (`strong_count == 2 + pins + 1`): neither helper releases.
    let extra = Arc::clone(&h);
    engine.ring_release_idle_one(&h, 100);
    assert_eq!(pins(&h), 3, "held handle must not be idle-released");
    assert!(
        !engine.ring_fifo.lock().unwrap().pop_unheld_clone(&h),
        "held handle must not be popped"
    );
    drop(extra);

    // Touched after cutoff (`100 > 99`): idle helper skips.
    engine.ring_release_idle_one(&h, 99);
    assert_eq!(pins(&h), 3, "handle touched past cutoff must stay");

    // Exact cutoff (`100 == 100`) and unheld (`strong_count == 3 + 2`): drains all 3 batches.
    engine.ring_release_idle_one(&h, 100);
    assert_eq!(pins(&h), 0);
    assert_eq!(ring_bytes(&h), (0, 0));

    // Strictly before cutoff (`99 < 100`) and unheld (`n = 1`): also drains.
    engine.ring_publish(&h, &frames(3, 1, 1024));
    h.last_touch_ms.store(99, Ordering::Relaxed);
    engine.ring_release_idle_one(&h, 100);
    assert_eq!(pins(&h), 0);

    // Empty FIFO (`n == 0`): no-op and returns false on pop.
    engine.ring_release_idle_one(&h, 100);
    assert!(!engine.ring_fifo.lock().unwrap().pop_unheld_clone(&h));

    // Publish 1 batch (`pins = 1`, `2 + 1 != 2 * 1`) and verify `pop_unheld_clone` pops it.
    engine.ring_publish(&h, &frames(4, 1, 1024));
    assert!(engine.ring_fifo.lock().unwrap().pop_unheld_clone(&h));
    assert_eq!(pins(&h), 0);
}
