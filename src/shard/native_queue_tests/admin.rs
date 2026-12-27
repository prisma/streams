//! An operator's reads and actions on a queue (docs/QUEUES-DESIGN.md §6.7, §8.2) where they meet
//! the lane: peek and message read an untaken message from its page, a cancelled one is neither
//! listed nor read nor cancelled a second time, and a queue created again starts its frontier
//! past the earlier incarnation's offsets.
#![cfg(test)]
use super::{HASH, claim, clocked, create, engine, msg, op, send_op, settle, state, stored};
use crate::native_queue::{DeliveryState, NqOp, NqOut, NqRefusal, QueueConfig, SettleKind, keys};

/// Four messages sent at the queue's clock: 0 is leased, so the frontier is at 1; 2 is cancelled
/// untaken, then cancelled again. A peek lists 0 by its delivery and 1 and 3 from the lane, and a
/// message read answers 3 from its page and 2 as reclaimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_lanes_untaken_messages_are_peeked_and_read_and_a_cancelled_one_is_cancelled_once() {
    let (e, db, c) = clocked("nq-admin-lane", QueueConfig::default()).await;
    let sent = vec![msg("a"), msg("b"), msg("c"), msg("d")];
    op(&e, send_op(sent)).await.unwrap();
    let taken = claim(&e, 1).await;
    assert_eq!(taken.iter().map(|v| v.offset).collect::<Vec<_>>(), [0]);
    let cancel = || NqOp::Cancel { offsets: vec![2] };
    assert_eq!(op(&e, cancel()).await.unwrap().count(), 1);
    let again = op(&e, cancel()).await.unwrap().count();
    assert_eq!(again, 0, "a cancelled message is cancelled once");
    let s = state(&db).await;
    let counts = (s.frontier, s.queued_messages, s.counters.cancelled);
    assert_eq!(counts, (1, 3, 1));
    let peek = NqOp::Peek {
        after: None,
        limit: 10,
        prepared: Vec::new(),
    };
    let NqOut::Deliveries { items, next } = op(&e, peek).await.unwrap() else {
        panic!("a peek answers deliveries")
    };
    let listed: Vec<_> = items.iter().map(|v| (v.offset, v.state)).collect();
    let (leased, pending) = (DeliveryState::Leased, DeliveryState::Pending);
    assert_eq!(listed, [(0, leased), (1, pending), (3, pending)]);
    assert_eq!(next, None, "a page short of its limit has no cursor");
    let three = (3, stored(&e, 3), c);
    let last = &items[2];
    assert_eq!(
        (last.offset, u64::from(last.bytes), last.available_at),
        three
    );
    let by_id = |offset| NqOp::Message {
        offset,
        prepared: Vec::new(),
    };
    let NqOut::Message(v) = op(&e, by_id(3)).await.unwrap() else {
        panic!("an untaken message is read from its page")
    };
    let read = (v.offset, u64::from(v.bytes), v.available_at);
    assert_eq!((read, v.state), (three, DeliveryState::Pending));
    let cancelled = op(&e, by_id(2)).await;
    assert_eq!(cancelled.unwrap_err(), NqRefusal::Reclaimed);
}

/// A queue created again on the stream an earlier incarnation used starts its frontier at the
/// stream's next offset: the earlier incarnation's offsets are behind it, so a cancel naming one
/// cancels nothing and the new queue's one message stays queued and is the one claimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_queue_created_again_starts_its_frontier_past_the_earlier_incarnations_offsets() {
    let (e, db) = engine("nq-recreate").await;
    create(&e, QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b"), msg("c")]))
        .await
        .unwrap();
    op(&e, NqOp::BeginDelete).await.unwrap();
    let mut done = false;
    for _ in 0..100 {
        if let NqOut::DeleteStepped { remaining: false } =
            op(&e, NqOp::DeleteStep { max_rows: 7 }).await.unwrap()
        {
            done = true;
            break;
        }
    }
    assert!(done, "the delete never finished");
    create(&e, QueueConfig::default()).await;
    assert_eq!(
        state(&db).await.frontier,
        3,
        "the frontier starts at the stream's next offset"
    );
    op(&e, send_op(vec![msg("d")])).await.unwrap();
    let cancelled = op(&e, NqOp::Cancel { offsets: vec![1] }).await.unwrap();
    assert_eq!(
        cancelled.count(),
        0,
        "an earlier incarnation's offset cancels nothing"
    );
    let s = state(&db).await;
    assert_eq!(
        (s.queued_messages, s.counters.cancelled, s.frontier),
        (1, 0, 3)
    );
    let d = claim(&e, 5).await;
    assert_eq!(d.iter().map(|v| v.offset).collect::<Vec<_>>(), vec![3]);
}

/// `NqOp::Batch` executes `Send`, `Claim`, `Settle`, and `Get` sequentially on
/// one `NativeStage` within a single committer turn, returns first-op refusals
/// directly, and stops cleanly with an inline error after earlier steps commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn nq_batch_executes_mixed_ops_and_handles_refusals_truthfully() {
    let cfg = QueueConfig {
        max_queued_messages: Some(2),
        ..Default::default()
    };
    let (e, _db, _c) = clocked("nq-batch", cfg).await;

    // Single turn: send 2, claim 1, read stats.
    let batch = NqOp::Batch(vec![
        send_op(vec![msg("one"), msg("two")]),
        NqOp::Claim {
            max: 1,
            max_bytes: 1 << 20,
            lease_ms: Some(30_000),
            prepared: Vec::new(),
        },
        NqOp::Get,
    ]);
    let NqOut::Batch(results) = op(&e, batch).await.unwrap() else {
        panic!("expected NqOut::Batch");
    };
    assert_eq!(results.len(), 3);
    let first_delivery = match &results[1] {
        Ok(NqOut::Claimed { deliveries, .. }) => {
            assert_eq!(deliveries.len(), 1);
            deliveries[0].clone()
        }
        other => panic!("expected claimed delivery: {other:?}"),
    };
    assert!(matches!(
        &results[2],
        Ok(NqOut::Stats(s)) if s.queued_messages == 2 && s.leased == 1
    ));

    // First-op refusal returns Err directly.
    let first_err = op(&e, NqOp::Batch(vec![send_op(vec![msg("overflow")])])).await;
    assert_eq!(
        first_err.unwrap_err(),
        crate::native_queue::NqRefusal::QueueFull
    );

    // Mid-batch refusal after settle commits returns Ok(Batch([Ok(Settled), Err(QueueFull)])).
    // Settle acks offset 0 (leaving 1 queued), then sending 2 exceeds max_queued_messages=2.
    let partial = NqOp::Batch(vec![
        super::settle(vec![(
            first_delivery.offset,
            first_delivery.lease_gen,
            crate::native_queue::SettleKind::Ack,
        )]),
        send_op(vec![msg("a"), msg("b")]),
        NqOp::Get,
    ]);
    let NqOut::Batch(partial_res) = op(&e, partial).await.unwrap() else {
        panic!("expected NqOut::Batch");
    };
    assert_eq!(
        partial_res.len(),
        2,
        "later ops stop after mid-batch refusal"
    );
    assert!(matches!(&partial_res[0], Ok(NqOut::Settled(r)) if r.len() == 1));
    assert_eq!(
        partial_res[1].as_ref().unwrap_err(),
        &crate::native_queue::NqRefusal::QueueFull
    );

    // Unsupported sub-op returns Internal error.
    let bad = op(&e, NqOp::Batch(vec![NqOp::Pause { paused: true }])).await;
    assert!(matches!(
        bad,
        Err(crate::native_queue::NqRefusal::Internal(_))
    ));
}

/// A page of the failed view starts at its cursor however many failed
/// messages lie before it. Before: a page read 10,000 rows from the front to
/// find the message its cursor named, and one past those was not found, so
/// the page began at the front again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_failed_page_starts_at_a_cursor_past_ten_thousand_rows() {
    let (e, db, c) = clocked("nq-failed-deep", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    let d = claim(&e, 1).await;
    op(&e, settle(vec![(0, d[0].lease_gen, SettleKind::Fail)]))
        .await
        .unwrap();
    let raw = db.get(keys::by_offset(&HASH, keys::DELIVERY, 0)).await;
    let raw = raw.unwrap().unwrap();
    let mut batch = slatedb::WriteBatch::new();
    for offset in 1..10_050 {
        batch.put(keys::by_offset(&HASH, keys::DELIVERY, offset), &raw);
        batch.put(keys::by_time(&HASH, keys::FAILED, c, offset), []);
    }
    db.write(batch).await.unwrap();
    let list = NqOp::ListFailed {
        after: Some((c, 10_020)),
        limit: 3,
    };
    let NqOut::Failed { items, next } = op(&e, list).await.unwrap() else {
        panic!("a listing answered otherwise")
    };
    let offsets: Vec<u64> = items.iter().map(|v| v.offset).collect();
    let want = (vec![10_021, 10_022, 10_023], Some((c, 10_023)));
    assert_eq!((offsets, next), want);
}
