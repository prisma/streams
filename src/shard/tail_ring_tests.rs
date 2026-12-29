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
