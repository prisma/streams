#![cfg(test)]
//! A seal's budget (layout 6): one seal takes at most `max_object_bytes`
//! of pages and `max_streams` streams. A stream larger than what is left
//! seals a prefix within the budget; the streams a seal leaves wait for the
//! next one, which starts after the last stream taken (so none starves)
//! and follows at the loop's next evaluation whatever the triggers say.
//! Successors of the absorber's gather-budget scenarios (HIS-004, HIS-005,
//! HIS-006, HIS-012).

use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rand::{SeedableRng, rngs::StdRng};

use super::Trigger;
use super::tests::{
    Oracle, append_recorded, check_stream, directory_rows, hashes, manual, random_bytes, read_back,
    rig, settle,
};
use crate::shard::Deliver;

/// An oversized stream seals a prefix of its pages within the object
/// budget, seal after seal, until it is all sealed; every seal stays within
/// the budget, the directory and the pending row tile at every step, and
/// every record reads back once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_oversized_stream_seals_within_the_object_budget() {
    const BUDGET: u64 = 20 << 10;
    let mut settings = manual();
    settings.max_object_bytes = BUDGET;
    let rig = rig("budget-bytes", settings, Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xB0D6);
    let hash = hashes(&mut rng, 1)[0];
    let oracle = Mutex::new(Oracle::new());
    for _ in 0..15 {
        append_recorded(
            &rig.engine,
            &oracle,
            hash,
            vec![random_bytes(&mut rng, 4000)],
        )
        .await;
    }
    let mut seals = 0;
    loop {
        let report = rig.engine.seal_once(Trigger::Requested).await.unwrap();
        settle(&rig.engine).await;
        let c = check_stream(&rig, hash, &directory_rows(&rig).await).await;
        if report.pages == 0 {
            assert_eq!(c.absorbed, c.next, "nothing left");
            break;
        }
        seals += 1;
        assert!(
            report.page_bytes <= BUDGET,
            "seal {seals}: {} B over the {BUDGET} B budget",
            report.page_bytes
        );
        assert!(seals <= 15, "the stream never finished sealing");
    }
    assert!(
        seals >= 3,
        "about 60 KiB in 20 KiB seals takes at least three: {seals}"
    );
    let oracle = oracle.into_inner().unwrap();
    read_back(&rig.engine, hash, &oracle[&hash], Deliver::Durable)
        .await
        .unwrap();
    rig.engine.begin_close();
}

/// Eight streams under a budget of three streams per seal: each seal takes
/// three, starting after the last one the seal before took, so three seals
/// seal every stream once (3, 3, 2) and none is left behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn many_streams_seal_under_the_streams_budget_in_turn() {
    let mut settings = manual();
    settings.max_streams = 3;
    let rig = rig("budget-streams", settings, Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xB0D7);
    let streams = hashes(&mut rng, 8);
    let oracle = Mutex::new(Oracle::new());
    for hash in &streams {
        append_recorded(
            &rig.engine,
            &oracle,
            *hash,
            vec![random_bytes(&mut rng, 500)],
        )
        .await;
    }
    let mut taken = Vec::new();
    for _ in 0..3 {
        let report = rig.engine.seal_once(Trigger::Requested).await.unwrap();
        settle(&rig.engine).await;
        taken.push(report.streams);
    }
    assert_eq!(taken, vec![3, 3, 2], "three streams per seal, in turn");
    let rows = directory_rows(&rig).await;
    for hash in &streams {
        let c = check_stream(&rig, *hash, &rows).await;
        assert_eq!(c.absorbed, c.next, "every stream sealed once");
        assert_eq!(c.chunks, 1);
    }
    rig.engine.begin_close();
}

/// A seal its budget cut short leaves the rest to the next seal, which the
/// loop runs at its next evaluation with no trigger due: one requested seal
/// of five streams under a two-stream budget, and the sealer finishes the
/// other three by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_seal_its_budget_cut_short_completes_at_the_next_evaluation() {
    let mut settings = manual();
    settings.max_streams = 2;
    settings.tick = Duration::from_millis(20);
    let rig = rig("budget-deferred", settings, Duration::from_millis(2)).await;
    let mut rng = StdRng::seed_from_u64(0xB0D8);
    let streams = hashes(&mut rng, 5);
    let oracle = Mutex::new(Oracle::new());
    for hash in &streams {
        append_recorded(
            &rig.engine,
            &oracle,
            *hash,
            vec![random_bytes(&mut rng, 500)],
        )
        .await;
    }
    // Triggers that never fire (defaults: 6 MiB, 24 MiB, 48 WAL objects,
    // 45 s), the loop running.
    rig.engine.configure_seal(|s| s.auto = true);
    let report = rig.engine.seal_requested().await.unwrap();
    assert_eq!(report.streams, 2, "the budget cut the seal short");
    // Wait on the shard ledger alone: the exact checks read the stored rows
    // and the in-memory directory, which a running seal could move between.
    let t0 = Instant::now();
    let seals = || {
        rig.engine
            .layout
            .seal
            .counters
            .seals
            .load(Ordering::Relaxed)
    };
    while rig.engine.maintenance_snapshot().unabsorbed_frame_bytes > 0 || seals() < 3 {
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "the deferred streams were never sealed (seals {})",
            seals()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    rig.engine.configure_seal(|s| s.auto = false);
    settle(&rig.engine).await;
    let rows = directory_rows(&rig).await;
    for hash in &streams {
        let c = check_stream(&rig, *hash, &rows).await;
        assert_eq!(c.absorbed, c.next, "every stream sealed");
    }
    let oracle = oracle.into_inner().unwrap();
    for hash in &streams {
        read_back(&rig.engine, *hash, &oracle[hash], Deliver::Durable)
            .await
            .unwrap();
    }
    rig.engine.begin_close();
}

/// A page that fits what is left of the budget exactly is taken; a stream
/// the budget cuts short defers the rest to the next seal, which starts
/// after it, and leaves the shard's oldest unsealed page counted; a seal
/// that takes everything defers nothing and leaves no age behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_exact_fit_is_taken_and_a_cut_defers_the_rest() {
    let rig = rig("budget-exact", manual(), Duration::from_millis(2)).await;
    let sp = &rig.engine.layout.seal;
    let mut rng = StdRng::seed_from_u64(0xE8AC);
    let hash = hashes(&mut rng, 1)[0];
    for len in [300, 500, 700] {
        super::tests::append(&rig.engine, hash, vec![random_bytes(&mut rng, len)]).await;
    }
    settle(&rig.engine).await;
    let handle = rig.engine.stream_handle(hash).await.unwrap();
    let sizes: Vec<u64> = handle
        .state
        .lock()
        .unwrap()
        .pending
        .from(0)
        .map(|(_, _, raw)| raw.len() as u64)
        .collect();
    assert_eq!(sizes.len(), 3, "one page per append");
    rig.engine
        .configure_seal(|s| s.max_object_bytes = sizes[0] + sizes[1] - 1);
    let cut = rig.engine.seal_once(Trigger::Requested).await.unwrap();
    assert_eq!(cut.pages, 1, "the second page does not fit");
    assert!(
        sp.deferred.load(Ordering::Acquire),
        "the cut defers the rest"
    );
    assert_eq!(*sp.cursor.lock().unwrap(), Some(hash));
    assert!(
        rig.engine.seal_measure().oldest.is_some(),
        "the rest is still unsealed"
    );
    sp.deferred.store(false, Ordering::Release);
    rig.engine
        .configure_seal(|s| s.max_object_bytes = sizes[1] + sizes[2]);
    let exact = rig.engine.seal_once(Trigger::Requested).await.unwrap();
    assert_eq!(exact.pages, 2, "both pages fit the budget exactly");
    assert!(!sp.deferred.load(Ordering::Acquire), "nothing deferred");
    assert_eq!(*sp.cursor.lock().unwrap(), None);
    assert_eq!(rig.engine.seal_measure().oldest, None, "nothing unsealed");
    rig.engine.begin_close();
}

/// A seal's window holds a stream's pages from its boundary that tile up to
/// the durable frontier: never a page past it (applied, not yet durable),
/// never a page after a gap.
#[test]
fn a_window_takes_only_tiling_pages_below_the_durable_frontier() {
    let pending = |offsets: &[u64]| {
        let mut p = crate::spill::pending::PendingPages::default();
        for &o in offsets {
            p.push((o, o, bytes::Bytes::from_static(b"page")));
        }
        p
    };
    let window = |p: &crate::spill::pending::PendingPages, upto| {
        let (pages, due) = super::steps::durable_pages(p, 0, upto);
        (
            pages.iter().map(|(first, _, _)| *first).collect::<Vec<_>>(),
            due,
        )
    };
    let tiled = pending(&[0, 1, 2, 3, 4]);
    assert_eq!(
        window(&tiled, 3),
        (vec![0, 1, 2], 3),
        "the durable frontier"
    );
    assert_eq!(window(&tiled, 5), (vec![0, 1, 2, 3, 4], 5));
    let gap = pending(&[0, 1, 3, 4]);
    assert_eq!(window(&gap, 5), (vec![0, 1], 2), "no page after a gap");
}

async fn queue_send_two(engine: &crate::shard::ShardEngine, hash: [u8; 16]) {
    use crate::native_queue::{NqOp, SendMessage};
    let msg = |b: &'static [u8]| SendMessage {
        envelope: bytes::Bytes::from_static(b),
        deliver_at: None,
        dedup_tag: None,
    };
    engine
        .submit_native_queue(
            hash,
            NqOp::Send {
                messages: vec![msg(b"a"), msg(b"b")],
                subkey: [0x11; 32],
                key_version: 0,
            },
        )
        .await
        .unwrap();
}

async fn queue_claim_ack_one(
    engine: &crate::shard::ShardEngine,
    hash: [u8; 16],
    prepared: Vec<crate::native_queue::PreparedPage>,
) -> u64 {
    use crate::native_queue::{NqOp, NqOut, SettleItem, SettleKind};
    let NqOut::Claimed { deliveries, .. } = engine
        .submit_native_queue(
            hash,
            NqOp::Claim {
                settle: Vec::new(),
                max: 1,
                max_bytes: 1 << 20,
                lease_ms: Some(30_000),
                prepared,
            },
        )
        .await
        .unwrap()
    else {
        panic!("claim answers deliveries");
    };
    assert_eq!(deliveries.len(), 1);
    let d = &deliveries[0];
    engine
        .submit_native_queue(
            hash,
            NqOp::Settle {
                items: vec![SettleItem {
                    token: d.token(),
                    kind: SettleKind::Ack,
                    code: None,
                }],
            },
        )
        .await
        .unwrap();
    d.offset
}

/// On write-driven seals (`WalObjects`, `Unsealed`, `Deferred`, `Memtable`), a
/// native queue that has already moved its frontier past `absorbed` seals
/// `[absorbed, frontier)` and leaves its untaken tip `[frontier, next)`
/// unsealed so imminent claims serve it from memory without an S3 read.
/// An unread backlog (`frontier == absorbed`) and `Requested`/`Age` seals
/// still seal the whole window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_routine_seal_leaves_a_queues_untaken_tip_unsealed() {
    use crate::native_queue::{NqOp, QueueConfig};
    assert_eq!(super::SealSettings::default().max_streams, 4096);
    let rig = rig("budget-hot-tip", manual(), Duration::from_millis(2)).await;
    let hash = [0x42u8; 16];
    rig.engine
        .submit_native_queue(
            hash,
            NqOp::Create {
                cfg: QueueConfig::default(),
                project: crate::shard::project("p"),
            },
        )
        .await
        .unwrap();
    for trigger in [
        Trigger::WalObjects,
        Trigger::Unsealed,
        Trigger::Deferred,
        Trigger::Memtable,
    ] {
        queue_send_two(&rig.engine, hash).await;
        let first = queue_claim_ack_one(&rig.engine, hash, Vec::new()).await;
        let report = rig.engine.seal_once(trigger).await.unwrap();
        assert_eq!(report.pages, 1, "{trigger:?} seals behind frontier only");
        assert!(rig.engine.unsealed_page_for_tests(&hash, first).is_none());
        assert!(
            rig.engine
                .unsealed_page_for_tests(&hash, first + 1)
                .is_some()
        );
        let (prep, _) = rig
            .engine
            .prepare_queue_pages(hash, usize::MAX)
            .await
            .unwrap();
        assert!(prep.is_empty(), "claim at tip needs zero S3 reads");
        let tip = queue_claim_ack_one(&rig.engine, hash, Vec::new()).await;
        let drained = rig.engine.seal_once(Trigger::WalObjects).await.unwrap();
        assert_eq!(drained.pages, 1, "frontier == next seals remaining page");
        assert!(rig.engine.unsealed_page_for_tests(&hash, tip).is_none());
    }
    // Unread backlog (frontier == absorbed) still seals on a routine trigger.
    queue_send_two(&rig.engine, hash).await;
    let backlog = rig.engine.seal_once(Trigger::WalObjects).await.unwrap();
    assert_eq!(backlog.pages, 2, "unread backlog at frontier == absorbed");
    let (prep, _) = rig
        .engine
        .prepare_queue_pages(hash, usize::MAX)
        .await
        .unwrap();
    queue_claim_ack_one(&rig.engine, hash, prep.clone()).await;
    queue_claim_ack_one(&rig.engine, hash, prep).await;
    // Age and Requested still seal the whole window when from < frontier < upto.
    for trigger in [Trigger::Requested, Trigger::Age] {
        queue_send_two(&rig.engine, hash).await;
        let first = queue_claim_ack_one(&rig.engine, hash, Vec::new()).await;
        let full = rig.engine.seal_once(trigger).await.unwrap();
        assert_eq!(full.pages, 2, "{trigger:?} seals whole window");
        assert!(
            rig.engine
                .unsealed_page_for_tests(&hash, first + 1)
                .is_none()
        );
        let (prep, _) = rig
            .engine
            .prepare_queue_pages(hash, usize::MAX)
            .await
            .unwrap();
        queue_claim_ack_one(&rig.engine, hash, prep).await;
    }
    rig.engine.begin_close();
}

async fn seal_hint_rows(db: &slatedb::Db) -> Vec<(u64, [u8; 16], Vec<(u64, u64)>)> {
    let (from, to) = crate::native_queue::hints::key_range();
    let mut scan = db.scan(from..to).await.unwrap();
    let mut out = Vec::new();
    while let Some(kv) = scan.next().await.unwrap() {
        let (seq, hash) = crate::native_queue::hints::parse_key(&kv.key).unwrap();
        let ranges = crate::native_queue::hints::decode(&kv.value).unwrap();
        out.push((seq, hash, ranges));
    }
    out
}

/// A native queue whose prefix `[absorbed, frontier)` has already been acked
/// (no open delivery and no scheduled bit) retires those pages without
/// uploading a segment object to S3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_seal_skips_uploading_a_resolved_queue_prefix_to_object_storage() {
    use crate::native_queue::{NqOp, NqRefusal, QueueConfig};
    let rig = rig("budget-skip-resolved", manual(), Duration::from_millis(2)).await;
    let hash = [0x43u8; 16];
    rig.engine
        .submit_native_queue(
            hash,
            NqOp::Create {
                cfg: QueueConfig::default(),
                project: crate::shard::project("p"),
            },
        )
        .await
        .unwrap();
    queue_send_two(&rig.engine, hash).await;
    queue_claim_ack_one(&rig.engine, hash, Vec::new()).await;
    queue_claim_ack_one(&rig.engine, hash, Vec::new()).await;
    // Reset trim_seq to verify a 100% skip-sealed commit does not even seed it.
    rig.engine
        .layout
        .trim_seq
        .store(0, std::sync::atomic::Ordering::Relaxed);

    let report = rig.engine.seal_once(Trigger::Age).await.unwrap();
    assert_eq!(
        report.object, None,
        "resolved queue pages must upload no S3 object"
    );
    assert_eq!((report.streams, report.chunks, report.pages), (1, 0, 2));
    assert_eq!(report.skipped_pages, 2);
    assert!(report.page_bytes > 0 && report.skipped_bytes == report.page_bytes);
    let counters = &rig.engine.seal_state().counters;
    assert_eq!(
        (
            counters.seals.load(std::sync::atomic::Ordering::Relaxed),
            counters
                .empty_seals
                .load(std::sync::atomic::Ordering::Relaxed)
        ),
        (1, 0)
    );
    let empty = rig.engine.seal_once(Trigger::Age).await.unwrap();
    assert_eq!(empty.pages, 0);
    assert_eq!(
        (
            counters.seals.load(std::sync::atomic::Ordering::Relaxed),
            counters
                .empty_seals
                .load(std::sync::atomic::Ordering::Relaxed)
        ),
        (1, 1),
        "a seal with zero pages counts as empty_seals, not seals"
    );
    assert!(rig.engine.live_chunks(hash).await.unwrap().is_empty());
    assert!(
        seal_hint_rows(&rig.engine.db).await.is_empty(),
        "a 100% skip-sealed queue writes no trim hint row"
    );
    assert_eq!(
        rig.engine
            .layout
            .trim_seq
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "a 100% skip-sealed queue does not advance trim_seq"
    );
    assert!(rig.engine.unsealed_page_for_tests(&hash, 0).is_none());
    assert!(rig.engine.unsealed_page_for_tests(&hash, 1).is_none());
    let view = rig.engine.queue_snapshot(hash).await.unwrap();
    let msg = view.message(0).await.map(drop);
    assert_eq!(msg.unwrap_err(), NqRefusal::Reclaimed);
    rig.engine.begin_close();
}

/// `n` bytes no compression shortens.
fn noise(n: usize) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let bytes = std::iter::repeat_with(|| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.to_le_bytes()[3]
    });
    bytes.take(n).collect()
}

/// Partial resolved prefixes upload only `[sealed_from, upto)`: an open
/// lease, a scheduled message's row, or a deleting queue stops skip-seal
/// from retiring referenced pages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_seal_skips_only_resolved_prefixes_and_protects_live_references() {
    use crate::native_queue::{NqOp, NqOut, QueueConfig, SendMessage};
    let rig = rig("budget-skip-partial", manual(), Duration::from_millis(2)).await;
    let create = |hash| {
        rig.engine.submit_native_queue(
            hash,
            NqOp::Create {
                cfg: QueueConfig::default(),
                project: crate::shard::project("p"),
            },
        )
    };
    // Case 1: an open lease at offset 2 stops skip-seal at 2; [0, 2) skipped, [2, 4) uploaded.
    let h1 = [0x44u8; 16];
    create(h1).await.unwrap();
    queue_send_two(&rig.engine, h1).await;
    queue_send_two(&rig.engine, h1).await;
    queue_claim_ack_one(&rig.engine, h1, Vec::new()).await;
    queue_claim_ack_one(&rig.engine, h1, Vec::new()).await;
    let NqOut::Claimed { deliveries, .. } = rig
        .engine
        .submit_native_queue(
            h1,
            NqOp::Claim {
                settle: Vec::new(),
                max: 1,
                max_bytes: 1 << 20,
                lease_ms: Some(30_000),
                prepared: Vec::new(),
            },
        )
        .await
        .unwrap()
    else {
        panic!("claim answers deliveries");
    };
    assert_eq!(deliveries[0].offset, 2);
    // Reset trim_seq to verify partial skip-seal still seeds it before hinting.
    rig.engine
        .layout
        .trim_seq
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let r1 = rig.engine.seal_once(Trigger::Age).await.unwrap();
    assert!(r1.object.is_some());
    assert_eq!((r1.pages, r1.skipped_pages), (4, 2));
    assert!(r1.skipped_bytes > 0 && r1.skipped_bytes < r1.page_bytes);
    let spans: Vec<(u64, u64)> = rig
        .engine
        .live_chunks(h1)
        .await
        .unwrap()
        .into_iter()
        .map(|c| (c.first, c.last))
        .collect();
    assert_eq!(spans, [(2, 3)], "only [2, 4) uploaded; [0, 2) skipped");
    assert_eq!(
        seal_hint_rows(&rig.engine.db).await,
        vec![(1, h1, vec![(2, 4)])],
        "partial skip-seal hints only the uploaded [2, 4) range"
    );
    // Case 2: a scheduled message at offset 0 (too large for its entry) protects its page even
    // after the frontier moves to 2.
    let h2 = [0x45u8; 16];
    create(h2).await.unwrap();
    let send_sched = NqOp::Send {
        messages: vec![
            SendMessage {
                envelope: noise(4_096).into(),
                dedup_tag: None,
                deliver_at: Some(crate::shard::now_ms() + 60_000),
            },
            SendMessage {
                envelope: bytes::Bytes::from_static(b"now"),
                dedup_tag: None,
                deliver_at: None,
            },
        ],
        subkey: [0x11u8; 32],
        key_version: 0,
    };
    rig.engine
        .submit_native_queue(h2, send_sched)
        .await
        .unwrap();
    assert_eq!(queue_claim_ack_one(&rig.engine, h2, Vec::new()).await, 1);
    let r2 = rig.engine.seal_once(Trigger::Age).await.unwrap();
    assert!(r2.object.is_some() && (r2.pages, r2.skipped_pages) == (2, 0));
    assert_eq!(rig.engine.live_chunks(h2).await.unwrap()[0].first, 0);
    // Case 3: deleting queue does not skip-seal (left to purge).
    let h3 = [0x46u8; 16];
    create(h3).await.unwrap();
    queue_send_two(&rig.engine, h3).await;
    queue_claim_ack_one(&rig.engine, h3, Vec::new()).await;
    queue_claim_ack_one(&rig.engine, h3, Vec::new()).await;
    rig.engine
        .submit_native_queue(h3, NqOp::BeginDelete)
        .await
        .unwrap();
    let r3 = rig.engine.seal_once(Trigger::Age).await.unwrap();
    assert!(r3.object.is_some() && r3.skipped_pages == 0);
    rig.engine.begin_close();
}
