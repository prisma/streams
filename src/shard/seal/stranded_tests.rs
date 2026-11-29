#![cfg(test)]
//! A page published across a seal's release (GATE-DECISION-s22-join-2026-11-20 Addendum 87). A
//! group holds its stream for the sealer while it stages, before its write, and its page reaches
//! the handle only at publication, after the write. A seal that took every earlier page of the
//! stream and releases it while that write is in flight finds no page and lets it go. What the
//! page must still be: held for the sealer, read back exactly, taken by the next seal and kept in
//! memory until then (its handle is not evicted with it), with the shard ledger back to zero after
//! that seal; and across a reopen, held, read and sealed the same way.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;

use super::Trigger;
use super::tests::{Rig, append, manual, read_back, reopen, rig};
use crate::shard::{Deliver, ShardEngine};

/// What the engine does with the stream's page, read in one place so a red prints all of it.
#[derive(Debug, PartialEq, Eq)]
struct Fate {
    /// In the unsealed set, as the sealer finds its work.
    held: bool,
    /// The stored pending row's pages, and whether the shard ledger counts exactly their bytes.
    stored: (usize, bool),
    /// Every record read back, both of them, exactly (`read_back`, durable visibility).
    read: Result<(), String>,
    /// Pages the next two seals took.
    sealed: u64,
    /// The shard ledger after those seals.
    ledger: u64,
    /// Whether those seals released the stream from the unsealed set once it held nothing
    /// (`LayoutState::release_sealed`): a handle kept there after its page is sealed is one the
    /// idle eviction never frees.
    released: bool,
}

async fn fate(
    engine: &std::sync::Arc<ShardEngine>,
    h: [u8; 16],
    oracle: &BTreeMap<u64, Bytes>,
) -> Fate {
    let held = engine
        .layout
        .unsealed()
        .iter()
        .any(|handle| handle.hash == h);
    let raw = engine
        .db
        .get(crate::spill::pending::pending_key(&h))
        .await
        .unwrap();
    let pages = raw.map_or_else(Vec::new, |r| {
        crate::spill::pending::parse_pages(&r).unwrap()
    });
    let bytes: u64 = pages.iter().map(|(_, p)| p.len() as u64).sum();
    let counted = engine.maintenance_snapshot().unabsorbed_frame_bytes == bytes;
    let stored = (pages.len(), counted);
    let read = read_back(engine, h, oracle, Deliver::Durable).await;
    let mut sealed = 0;
    for _ in 0..2 {
        sealed += engine.seal_once(Trigger::Requested).await.unwrap().pages;
    }
    let ledger = engine.maintenance_snapshot().unabsorbed_frame_bytes;
    let released = !engine
        .layout
        .unsealed()
        .iter()
        .any(|handle| handle.hash == h);
    Fate {
        held,
        stored,
        read,
        sealed,
        ledger,
        released,
    }
}

/// The race, on a fresh rig: offset 0 appended and sealed, offset 1's write held between its write
/// and its publication while the seal's release (`release_sealed`, its step 8) runs. Its oracle.
async fn stranded(label: &str, h: [u8; 16]) -> (Rig, BTreeMap<u64, Bytes>) {
    let rig = rig(label, manual(), Duration::from_millis(2)).await;
    let engine = &rig.engine;
    let records = [Bytes::from_static(b"zero"), Bytes::from_static(b"one")];
    assert_eq!(append(engine, h, vec![records[0].clone()]).await, 0);
    assert_eq!(engine.seal_once(Trigger::Requested).await.unwrap().pages, 1);
    let pause = engine.pause_completion(crate::shard::retirement_tests::CompletionPhase::Written);
    let release = async {
        pause.entered().await;
        engine.layout.release_sealed(&h);
        pause.release();
    };
    let (last, ()) = tokio::join!(append(engine, h, vec![records[1].clone()]), release);
    assert_eq!(last, 1);
    (
        rig,
        records
            .into_iter()
            .enumerate()
            .map(|(n, r)| (n as u64, r))
            .collect(),
    )
}

/// **A page published across a seal's release stays held, is read back, and is sealed**, before
/// and after its idle handle could be evicted, and across a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_page_published_across_a_seals_release_is_held_read_and_sealed() {
    let h = [0x87; 16];
    let want = |stored| Fate {
        held: true,
        stored,
        read: Ok(()),
        sealed: 1,
        ledger: 0,
        released: true,
    };
    let (rig, oracle) = stranded("stranded-live", h).await;
    let live = fate(&rig.engine, h, &oracle).await;
    rig.engine.begin_close();
    let (rig, oracle) = stranded("stranded-evicted", h).await;
    let evicted = rig.engine.evict_idle_handles(Duration::from_millis(1), 1);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let evicted = (
        evicted,
        rig.engine.evict_idle_handles(Duration::from_millis(1), 1),
    );
    let after_eviction = fate(&rig.engine, h, &oracle).await;
    rig.engine.begin_close();
    let (rig, oracle) = stranded("stranded-reopen", h).await;
    let rig = reopen(rig).await;
    let reopened = fate(&rig.engine, h, &oracle).await;
    rig.engine.begin_close();
    let page = (1, true);
    eprintln!(
        "A87_FATE live={live:?} evicted={evicted:?} after_eviction={after_eviction:?} reopened={reopened:?}"
    );
    assert_eq!(
        (&live, &after_eviction, &reopened),
        (&want(page), &want(page), &want(page)),
        "the stranded page's fate, live / after idle eviction ({evicted:?} handles evicted) / reopened"
    );
}

/// **A stream's last append racing a seal's release is sealed within the age** (Addendum 89). The
/// race as above, then the engine's own sealer on, sealing by age (300 ms): the page is sealed and
/// the ledger is zero within two seconds, and the engine's `no_progress_secs` never reaches 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_last_append_racing_a_release_is_sealed_within_the_age() {
    let h = [0x89; 16];
    let (rig, _) = stranded("stranded-age", h).await;
    let engine = &rig.engine;
    engine.configure_seal(|s| {
        s.auto = true;
        s.age_seal = Duration::from_millis(300);
        s.tick = Duration::from_millis(20);
    });
    let t0 = std::time::Instant::now();
    let mut stall = 0;
    while engine.maintenance_snapshot().unabsorbed_frame_bytes > 0 {
        stall = stall.max(
            engine
                .maintenance_snapshot()
                .no_progress_secs(crate::shard::now_ms()),
        );
        assert!(
            t0.elapsed() < Duration::from_secs(2) && stall < 2,
            "not sealed within the age: {} B unsealed after {:?}, no_progress_secs {stall}, held {}",
            engine.maintenance_snapshot().unabsorbed_frame_bytes,
            t0.elapsed(),
            engine
                .layout
                .unsealed()
                .iter()
                .any(|handle| handle.hash == h)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    engine.begin_close();
}
