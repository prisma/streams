//! What an operator reads of a queue (`native_queue_submit::reads`): each
//! view from one durable snapshot of the shard log, whatever the committer
//! and the sealer do meanwhile, and the state row at the durable sequence.
#![cfg(test)]
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::{HASH, REPLY_WITHIN, claim, clocked, create, engine, failed, msg, op, send_op, settle};
use crate::dst::{FaultProfile, FaultStore, ObjClass, StoreOp};
use crate::native_queue::{
    DeliveryState, DeliveryView, NqOp, NqOut, NqRefusal, QueueConfig, SendMessage, SettleKind, keys,
};
use crate::shard::native_queue_submit::QueueSnapshot;
use crate::shard::{ShardConfig, ShardEngine};

use DeliveryState::{Failed, Leased, Pending, Retrying};

async fn snapshot(e: &ShardEngine) -> QueueSnapshot<'_> {
    tokio::time::timeout(REPLY_WITHIN, e.queue_snapshot(HASH))
        .await
        .expect("snapshot timed out")
        .unwrap()
}

fn shown(items: &[DeliveryView]) -> Vec<(u64, DeliveryState)> {
    items.iter().map(|v| (v.offset, v.state)).collect()
}

fn later(body: &str, at: i64) -> SendMessage {
    SendMessage {
        deliver_at: Some(at),
        ..msg(body)
    }
}

async fn seal(e: &Arc<ShardEngine>) {
    let requested = crate::shard::seal::Trigger::Requested;
    e.seal_once(requested).await.unwrap();
    assert!(e.unsealed_page_for_tests(&HASH, 0).is_none(), "sealed");
}

/// **A view is one moment of the queue.** A snapshot of a queue holding a
/// lease, a retry, a failure, a scheduled message and two untaken ones is
/// taken; then its pages are sealed, its messages acked, cancelled, redriven
/// and claimed, and another sent. The snapshot still lists the queue as it was,
/// each message with its own page, unsealed when it looked and sealed now; the
/// next snapshot lists what is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_view_shows_one_moment_whatever_the_queue_does_after_it() {
    let (e, _db, c) = clocked("nq-view-moment", QueueConfig::default()).await;
    let three = later(&super::reads::noise(4_096, 3), c + 60_000);
    let sent = vec![msg("0"), msg("1"), msg("2"), three];
    op(&e, send_op(sent)).await.unwrap();
    let d = claim(&e, 3).await;
    let retry = SettleKind::Retry {
        delay_ms: Some(90_000),
    };
    let first = settle(vec![
        (1, d[1].lease_gen, retry),
        (2, d[2].lease_gen, SettleKind::Fail),
    ]);
    op(&e, first).await.unwrap();
    op(&e, send_op(vec![msg("4"), msg("5")])).await.unwrap();
    let pages: Vec<_> = (0..6)
        .map(|offset| e.unsealed_page_for_tests(&HASH, offset).unwrap())
        .collect();

    let view = snapshot(&e).await;
    seal(&e).await;
    let sealed = snapshot(&e).await;
    op(&e, settle(vec![(0, d[0].lease_gen, SettleKind::Ack)]))
        .await
        .unwrap();
    let offsets = vec![1, 3, 5];
    op(&e, NqOp::Cancel { offsets }).await.unwrap();
    let redrive = NqOp::Redrive {
        offsets: vec![2],
        all: false,
        limit: 0,
    };
    op(&e, redrive).await.unwrap();
    op(&e, send_op(vec![msg("6")])).await.unwrap();

    let (items, next) = view.pending(None, 10).await.unwrap();
    let pending_was = [
        (0, Leased),
        (1, Retrying),
        (3, Pending),
        (4, Pending),
        (5, Pending),
    ];
    let all_was = [
        (0, Leased),
        (1, Retrying),
        (2, Failed),
        (3, Pending),
        (4, Pending),
        (5, Pending),
    ];
    assert_eq!((shown(&items), next), (pending_was.to_vec(), None));
    assert!(
        items[2].page.is_none(),
        "oversized scheduled page not inline"
    );
    assert_eq!(
        items[3].page.as_ref(),
        Some(&pages[4]),
        "untaken page carried"
    );
    for item in &items {
        let at = usize::try_from(item.offset).unwrap();
        let page = view.page_of(item).await.unwrap();
        assert_eq!(page.as_ref(), Some(&pages[at]), "the page of {at}");
        let one = view.message(item.offset).await.unwrap();
        assert_eq!((one.offset, one.state), all_was[at]);
        let bytes = u32::try_from(pages[at].len()).unwrap();
        assert_eq!((one.bytes, item.bytes), (bytes, bytes));
    }
    let (dead, _) = view.failed(None, 10).await.unwrap();
    assert_eq!(shown(&dead), [(2, Failed)]);
    assert_eq!(
        view.page_of(&dead[0]).await.unwrap().as_ref(),
        Some(&pages[2])
    );
    assert_eq!(view.message(2).await.unwrap().state, Failed);
    assert_eq!(view.message(6).await.map(drop), Err(NqRefusal::Reclaimed));
    assert_eq!(
        sealed.message(6).await.map(drop),
        Err(NqRefusal::Reclaimed),
        "post-seal snapshot does not read live unsealed offset at sealed boundary"
    );

    let now = snapshot(&e).await;
    let (items, next) = now.pending(None, 10).await.unwrap();
    let left = vec![(2, Retrying), (4, Pending), (6, Pending)];
    assert_eq!((shown(&items), next), (left, None));
    assert_eq!(
        now.message(4).await.unwrap().offset,
        4,
        "sealed page below boundary"
    );
    assert_eq!(
        now.message(6).await.unwrap().offset,
        6,
        "first unsealed page"
    );
    assert_eq!(now.message(5).await.map(drop), Err(NqRefusal::Reclaimed));
    assert!(failed(&e).await.is_empty());
}

/// Walk `view.pending(_, 100)` to completion and return `(seen, page_lens)`.
async fn walk_pending(view: &QueueSnapshot<'_>) -> (Vec<u64>, Vec<usize>) {
    let (mut seen, mut pages, mut after) = (Vec::new(), Vec::new(), None);
    loop {
        let (items, next) = view.pending(after, 100).await.unwrap();
        pages.push(items.len());
        seen.extend(items.iter().map(|v| v.offset));
        if next.is_none() {
            return (seen, pages);
        }
        assert!(pages.len() < 16, "pagination did not end: {pages:?}");
        assert_eq!(next, seen.last().copied(), "it continues after its last");
        after = next;
    }
}

/// A pending page reads at most 1 MiB of sealed pages and ends where that
/// read reached, however many it asked for; the unsealed messages after them
/// come only once the pages before are through, so following the cursors shows
/// every message once, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_pending_page_ends_where_its_sealed_read_reached() {
    let (e, _db, c) = clocked("nq-view-budget", QueueConfig::default()).await;
    for seed in 0..12 {
        let payload = super::reads::noise(120 * 1024, seed);
        // Schedule every offset from 1..12 so whichever offset hits the 1 MiB
        // sealed boundary already has a `SCHEDULED_AT` row in `items` (and its
        // oversized body is not stored inline).
        let item = if seed >= 1 {
            later(&payload, c + 60_000)
        } else {
            msg(&payload)
        };
        op(&e, send_op(vec![item])).await.unwrap();
    }
    seal(&e).await;

    let sealed_only = snapshot(&e).await;
    let (seen, pages) = walk_pending(&sealed_only).await;
    assert_eq!(seen, (0..12).collect::<Vec<_>>());
    assert_eq!(pages.len(), 2, "one budget is not enough: {pages:?}");

    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    let view = snapshot(&e).await;
    let (seen, pages) = walk_pending(&view).await;
    assert_eq!(seen, (0..14).collect::<Vec<_>>());
    assert_eq!(pages.len(), 2, "one budget is not enough: {pages:?}");
}

/// Walking untaken messages thousands of offsets on still skips the one
/// cancelled among them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_pending_page_skips_a_message_cancelled_far_into_the_lane() {
    let (e, _db, _c) = clocked("nq-view-span", QueueConfig::default()).await;
    for _ in 0..5 {
        let batch = (0..1_000).map(|_| msg("x")).collect();
        op(&e, send_op(batch)).await.unwrap();
    }
    op(
        &e,
        NqOp::Cancel {
            offsets: vec![4_096],
        },
    )
    .await
    .unwrap();
    let view = snapshot(&e).await;
    let (items, next) = view.pending(Some(4_094), 3).await.unwrap();
    let want = vec![(4_095, Pending), (4_097, Pending), (4_098, Pending)];
    assert_eq!((shown(&items), next), (want, Some(4_098)));
}

/// Cancelled and scheduled offsets do not count toward a page: one of three
/// messages, asked for at a queue whose lane starts with four cancelled ones,
/// finds the three after them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_pending_page_passes_the_messages_cancelled_before_it() {
    let (e, _db, _c) = clocked("nq-view-cancelled", QueueConfig::default()).await;
    let sent = (0..8).map(|n| msg(&format!("{n}"))).collect();
    op(&e, send_op(sent)).await.unwrap();
    let offsets = (0..4).collect();
    op(&e, NqOp::Cancel { offsets }).await.unwrap();
    let view = snapshot(&e).await;
    let (items, next) = view.pending(None, 3).await.unwrap();
    let three = vec![(4, Pending), (5, Pending), (6, Pending)];
    assert_eq!((shown(&items), next), (three, Some(6)));
    let (items, next) = view.pending(next, 3).await.unwrap();
    assert_eq!((shown(&items), next), (vec![(7, Pending)], None));
}

/// Both `untaken` and `rows` stop at their `limit` instead of scanning further.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_snapshot_stops_untaken_and_row_scans_at_their_limit() {
    let (e, _db, _c) = clocked("nq-view-limits", QueueConfig::default()).await;
    let sent = (0..5).map(|n| msg(&format!("{n}"))).collect();
    op(&e, send_op(sent)).await.unwrap();
    let view = snapshot(&e).await;
    let mut items = BTreeMap::new();
    let reached = view.untaken(0, 2, &mut items).await.unwrap();
    assert_eq!(reached, Some(2), "untaken stopped after 2 messages");
    assert_eq!(items.len(), 2);

    let d = claim(&e, 3).await;
    let fails = d
        .iter()
        .map(|v| (v.offset, v.lease_gen, SettleKind::Fail))
        .collect();
    op(&e, settle(fails)).await.unwrap();
    let view = snapshot(&e).await;
    let prefix = keys::family(&HASH, keys::FAILED);
    let rows = view.rows(keys::FAILED, prefix, 2).await.unwrap();
    assert_eq!(rows.len(), 2, "rows stopped at limit");
}

/// **No read shows what is not durable, and none is torn waiting for it**
/// (G1). While the store holds the WAL PUT of a send, the state row reads as
/// it was before the send, at once, and a view waits; once the PUT lands the
/// view shows the message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_unflushed_send_is_in_no_view_until_it_is_durable() {
    let name = "nq-view-durable";
    let memory = Arc::new(object_store::memory::InMemory::new());
    let store = FaultStore::new(memory, 2027, FaultProfile::clean());
    let settings = slatedb::config::Settings {
        flush_interval: Some(Duration::from_millis(5)),
        ..Default::default()
    };
    let db = crate::keyspace::db_builder(name, store.clone()).with_settings(settings);
    let db = Arc::new(db.build().await.unwrap());
    let config = ShardConfig::default();
    let log = store.clone();
    let e = ShardEngine::start(name.into(), db, log, config, None, Default::default());
    create(&e, QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();

    let held = store.hold_class(StoreOp::Put, ObjClass::Wal, 1);
    let mut sent = Box::pin(op(&e, send_op(vec![msg("b")])));
    let mut view = Box::pin(async {
        while held.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        e.queue_snapshot(HASH).await
    });
    let both = futures_util::future::select(&mut sent, &mut view);
    let early = tokio::time::timeout(Duration::from_millis(300), both).await;
    assert!(early.is_err(), "neither is answered before the PUT lands");
    let state = e.queue_state(HASH).await.unwrap();
    assert_eq!(state.queued_messages, 1, "the durable row");
    store.release_hold();
    let (sent, view) = tokio::time::timeout(REPLY_WITHIN, futures_util::future::join(sent, view))
        .await
        .expect("join timed out");
    sent.unwrap();
    let (items, _) = view.unwrap().pending(None, 10).await.unwrap();
    assert_eq!(shown(&items), [(0, Pending), (1, Pending)]);
    assert_eq!(e.queue_state(HASH).await.unwrap().queued_messages, 2);
}

/// Every read after a reply shows what the reply said, the state row too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_read_after_a_reply_shows_what_it_said() {
    let (e, _db) = engine("nq-view-replies").await;
    create(&e, QueueConfig::default()).await;
    for n in 0..20 {
        op(&e, send_op(vec![msg("m")])).await.unwrap();
        let state = e.queue_state(HASH).await.unwrap();
        assert_eq!((state.queued_messages, state.leased), (1, 0), "sent {n}");
        let d = claim(&e, 1).await;
        assert_eq!(e.queue_state(HASH).await.unwrap().leased, 1, "leased {n}");
        let view = snapshot(&e).await;
        assert_eq!(view.message(n).await.unwrap().state, Leased);
        op(&e, settle(vec![(n, d[0].lease_gen, SettleKind::Ack)]))
            .await
            .unwrap();
        assert_eq!(e.queue_state(HASH).await.unwrap().queued_messages, 0);
        let view = snapshot(&e).await;
        assert_eq!(view.message(n).await.map(drop), Err(NqRefusal::Reclaimed));
    }
}

/// A view does not wait on a flush nobody owes: with the pump flushing only
/// for commit groups and the log's own timer an hour away, a batch written
/// beside the committer is flushed for the view.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_view_asks_for_the_flush_nobody_else_will() {
    let name = "nq-view-flush";
    let store = Arc::new(object_store::memory::InMemory::new());
    let settings = slatedb::config::Settings {
        flush_interval: Some(Duration::from_secs(3_600)),
        ..Default::default()
    };
    let db = crate::keyspace::db_builder(name, store.clone()).with_settings(settings);
    let db = Arc::new(db.build().await.unwrap());
    let config = ShardConfig {
        wal_group_commit: true,
        ..ShardConfig::default()
    };
    let (log, none) = (db.clone(), Default::default());
    let e = ShardEngine::start(name.into(), log, store, config, None, none);
    create(&e, QueueConfig::default()).await;
    let beside = slatedb::config::WriteOptions::default();
    let mut batch = slatedb::WriteBatch::new();
    batch.put(crate::shard::tail_key(&[1; 16]), b"beside");
    db.write_with_options(batch, &beside).await.unwrap();
    let view = snapshot(&e).await;
    assert_eq!(shown(&view.pending(None, 10).await.unwrap().0), []);
}

/// A queue that is not there, one being deleted and a shard that closed: the
/// state row of a deleting queue is still read, since its stats resume its
/// cleanup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_view_of_a_missing_a_deleting_or_a_closed_queue_is_refused() {
    let (e, _db) = engine("nq-view-refused").await;
    let state = |s: Result<crate::native_queue::rows::StateRow, _>| s.map(|s| s.deleting);
    let refused = |e| async move {
        tokio::time::timeout(REPLY_WITHIN, ShardEngine::queue_snapshot(e, HASH))
            .await
            .expect("snapshot timed out")
            .err()
    };
    assert_eq!(state(e.queue_state(HASH).await), Err(NqRefusal::NotFound));
    assert_eq!(refused(&e).await, Some(NqRefusal::NotFound));
    create(&e, QueueConfig::default()).await;
    assert_eq!(refused(&e).await, None);
    op(&e, NqOp::BeginDelete).await.unwrap();
    assert_eq!(state(e.queue_state(HASH).await), Ok(true));
    assert_eq!(refused(&e).await, Some(NqRefusal::Deleting));
    let held = crate::shard::test_support::hold_native_state_reads("nq-view-refused");
    let parked = op(&e, NqOp::BeginDelete);
    let check = async {
        while held.in_flight() == 0 {
            tokio::task::yield_now().await;
        }
        e.begin_close();
        assert!(matches!(refused(&e).await, Some(NqRefusal::Internal(_))));
        held.release();
    };
    let (_, ()) = futures_util::future::join(parked, check).await;
}

/// Regression test for `Q-7A`: `pending()` must exclude `Failed` (dead-lettered)
/// deliveries and must not let low-offset `Failed` rows starve higher-offset
/// `Retrying` rows out of `limit`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn pending_excludes_failed_deliveries_and_does_not_starve_retrying() {
    let (e, _db, _c) = clocked("nq-view-q7a", QueueConfig::default()).await;
    op(
        &e,
        send_op(vec![
            msg("0"),
            msg("1"),
            msg("2"),
            msg("3"),
            msg("4"),
            msg("5"),
        ]),
    )
    .await
    .unwrap();
    let d = claim(&e, 5).await;
    let retry = SettleKind::Retry {
        delay_ms: Some(60_000),
    };
    op(
        &e,
        settle(vec![
            (0, d[0].lease_gen, SettleKind::Fail),
            (1, d[1].lease_gen, SettleKind::Fail),
            (2, d[2].lease_gen, SettleKind::Fail),
            (3, d[3].lease_gen, retry),
            (4, d[4].lease_gen, retry),
        ]),
    )
    .await
    .unwrap();
    let view = snapshot(&e).await;
    let (items, next) = view.pending(None, 3).await.unwrap();
    assert_eq!(
        (shown(&items), next),
        (vec![(3, Retrying), (4, Retrying), (5, Pending)], None),
        "Q-7A: failed deliveries must be omitted and never starve retrying ones"
    );
    let (one, one_next) = view.pending(None, 1).await.unwrap();
    assert_eq!((shown(&one), one_next), (vec![(3, Retrying)], Some(3)));
    let capped = view.retrying_from(0, 1).await.unwrap();
    assert_eq!(capped.len(), 1);
    assert_eq!(capped[0].0, 3);
    let (dead, _) = view.failed(None, 10).await.unwrap();
    assert_eq!(shown(&dead), [(0, Failed), (1, Failed), (2, Failed)]);
}

/// Regression test for `Q-7B`: when a sealed message captured in a snapshot is
/// concurrently ended, trimmed (`trim_pass`), and folded (`fold_once`) before
/// `page_of` or `pending`/`message` reads its sealed page, the snapshot must
/// treat the trimmed offset as reclaimed (`Ok(None)` / `NqRefusal::Reclaimed`)
/// rather than surfacing `RangeReadError::Corrupt(Missing)` or `ReadFailed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn concurrent_trim_and_fold_turns_stale_snapshot_reads_into_reclaimed() {
    async fn claim_one_sealed(e: &ShardEngine) -> u32 {
        let (prepared, _) = e.prepare_queue_pages(HASH, usize::MAX).await.unwrap();
        let NqOut::Claimed { deliveries, .. } = op(
            e,
            NqOp::Claim {
                settle: Vec::new(),
                max: 1,
                max_bytes: 1 << 20,
                lease_ms: Some(30_000),
                prepared,
            },
        )
        .await
        .unwrap() else {
            panic!("expected delivery");
        };
        deliveries[0].lease_gen
    }

    // Partial trim (`reclaimed == 1 < sealed_end == 2`): chunk [0, 0] is
    // trimmed and folded away while chunk [1, 1] stays live.
    let (e, _db, _c) = clocked("nq-view-q7b-partial", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("0")])).await.unwrap();
    seal(&e).await;
    op(&e, send_op(vec![msg("1")])).await.unwrap();
    seal(&e).await;
    let stale_partial = snapshot(&e).await;
    let g0 = claim_one_sealed(&e).await;
    op(&e, settle(vec![(0, g0, SettleKind::Ack)]))
        .await
        .unwrap();
    assert_eq!(e.trim_pass().await.unwrap().released, 1);
    e.fold_once().await.unwrap();
    assert_eq!(
        stale_partial.message(0).await.map(drop),
        Err(NqRefusal::Reclaimed)
    );
    let (partial_items, partial_next) = stale_partial.pending(None, 10).await.unwrap();
    assert_eq!(
        (shown(&partial_items), partial_next),
        (vec![(1, Pending)], None)
    );

    // Full trim (`reclaimed == 2 >= sealed_end` for both `sealed_end == 1` and
    // `sealed_end == 2`): chunks [0, 0] and [1, 1] are trimmed and folded away.
    let (e2, _db2, _c2) = clocked("nq-view-q7b-full", QueueConfig::default()).await;
    op(&e2, send_op(vec![msg("0")])).await.unwrap();
    seal(&e2).await;
    let stale_past = snapshot(&e2).await;
    op(&e2, send_op(vec![msg("1")])).await.unwrap();
    seal(&e2).await;
    let stale_full = snapshot(&e2).await;
    let g0 = claim_one_sealed(&e2).await;
    op(&e2, settle(vec![(0, g0, SettleKind::Ack)]))
        .await
        .unwrap();
    let g1 = claim_one_sealed(&e2).await;
    op(&e2, settle(vec![(1, g1, SettleKind::Ack)]))
        .await
        .unwrap();
    assert_eq!(e2.trim_pass().await.unwrap().released, 2);
    e2.fold_once().await.unwrap();
    assert_eq!(
        stale_full.message(0).await.map(drop),
        Err(NqRefusal::Reclaimed)
    );
    assert_eq!(
        stale_full.message(1).await.map(drop),
        Err(NqRefusal::Reclaimed)
    );
    let (full_items, full_next) = stale_full.pending(None, 10).await.unwrap();
    assert_eq!((shown(&full_items), full_next), (Vec::new(), None));
    let (past_items, past_next) = stale_past.pending(None, 10).await.unwrap();
    assert_eq!((shown(&past_items), past_next), (Vec::new(), None));

    // Genuine missing sealed page at `offset == 0 == reclaimed` (with a live
    // `'H'` row holding `reclaimed == 0`) must still surface `ReadFailed`,
    // never `Reclaimed` (kills `offset < r` -> `offset <= r`).
    let (e3, db3, _c3) = clocked("nq-view-q7b-corrupt", QueueConfig::default()).await;
    op(&e3, send_op(vec![msg("0")])).await.unwrap();
    seal(&e3).await;
    db3.put(
        crate::spill::gc::head_key(&HASH),
        crate::spill::gc::encode_head(&crate::spill::gc::Head::trimming(0, 0)),
    )
    .await
    .unwrap();
    let corrupt_view = snapshot(&e3).await;
    {
        let mut dir = e3.layout.seal.directory.write().unwrap();
        let entry = dir.from(&HASH, 0, 1)[0].clone();
        dir.remove(&HASH, entry.last, entry.object);
    }
    assert!(matches!(
        corrupt_view.message(0).await,
        Err(NqRefusal::ReadFailed(_))
    ));
    assert!(matches!(
        corrupt_view.pending(None, 10).await,
        Err(NqRefusal::ReadFailed(_))
    ));
}
