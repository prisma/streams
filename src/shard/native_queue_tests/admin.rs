//! An operator's reads and actions on a queue (docs/QUEUES-DESIGN.md §6.7, §8.2) where they meet
//! the lane: peek and message read an untaken message from its page, a cancelled one is neither
//! listed nor read nor cancelled a second time, and a queue created again starts its frontier
//! past the earlier incarnation's offsets.
#![cfg(test)]
use super::{
    HASH, claim, clocked, create, engine, msg, next_inline, op, send_op, settle, state, stored,
};
use crate::native_queue::{
    DeliveryState, DeliveryView, NqOp, NqOut, NqRefusal, QueueConfig, SettleItem, SettleKind,
    SettleOutcome, keys,
};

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
    let view = e.queue_snapshot(HASH).await.unwrap();
    let (items, next) = view.pending(None, 10).await.unwrap();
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
    let v = view.message(3).await.unwrap();
    let read = (v.offset, u64::from(v.bytes), v.available_at);
    assert_eq!((read, v.state), (three, DeliveryState::Pending));
    for gone in [2, 4] {
        let read = view.message(gone).await.map(drop);
        assert_eq!(read, Err(NqRefusal::Reclaimed), "{gone}");
    }
}

/// A queue created again on the stream an earlier incarnation used starts its frontier at the
/// stream's next offset: the earlier incarnation's offsets are behind it, so a cancel naming one
/// cancels nothing and the new queue's one message stays queued and is the one claimed. An id the
/// earlier one gave a small scheduled message is not given again either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_queue_created_again_starts_its_frontier_past_the_earlier_incarnations_offsets() {
    let (e, db) = engine("nq-recreate").await;
    create(&e, QueueConfig::default()).await;
    let mut sent = vec![msg("a"), msg("b"), msg("c"), msg("later")];
    sent[3].deliver_at = Some(state(&db).await.clock + 60_000);
    op(&e, send_op(sent)).await.unwrap();
    let earlier = next_inline(&db).await;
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
    let before = crate::shard::now_ms();
    while crate::shard::now_ms() <= before {
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    create(&e, QueueConfig::default()).await;
    assert_eq!(
        state(&db).await.frontier,
        3,
        "the frontier starts at the stream's next offset"
    );
    let again = next_inline(&db).await;
    assert!(again > earlier, "{again} follows {earlier}");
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
    let view = e.queue_snapshot(HASH).await.unwrap();
    let (items, next) = view.failed(Some((c, 10_020)), 3).await.unwrap();
    let offsets: Vec<u64> = items.iter().map(|v| v.offset).collect();
    let want = (vec![10_021, 10_022, 10_023], Some((c, 10_023)));
    assert_eq!((offsets, next), want);
}

/// **A claim that settles is one operation.** At `maxInFlight` 1, a claim that
/// acks the held lease takes the next message in the same commit group, one
/// write where a settle and a claim are two; a claim that settles and finds
/// nothing still writes its settle, and one with nothing to settle or to find
/// writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_claim_settles_and_leases_in_one_commit_group() {
    let mut cfg = QueueConfig::default();
    cfg.group.max_in_flight = 1;
    let (e, db, _c) = clocked("nq-claim-settles", cfg).await;
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    let groups = || e.timings.lock().unwrap().len();
    let ack = |lease: &DeliveryView| SettleItem {
        token: lease.token(),
        kind: SettleKind::Ack,
        code: None,
    };
    let settling = |settle| NqOp::Claim {
        settle,
        max: 1,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: Vec::new(),
    };
    let mut lease = claim(&e, 1).await.remove(0);
    for (left, taken) in [(1, Some(1)), (0, None)] {
        let before = groups();
        let answer = op(&e, settling(vec![ack(&lease), ack(&lease)])).await;
        let NqOut::Claimed {
            deliveries,
            settled,
            ..
        } = answer.unwrap()
        else {
            panic!("a claim answers deliveries")
        };
        let outcomes: Vec<_> = settled.iter().map(|r| r.outcome).collect();
        assert_eq!(outcomes, [SettleOutcome::Ok, SettleOutcome::Stale]);
        assert_eq!(deliveries.first().map(|d| d.offset), taken);
        assert_eq!(groups() - before, 1, "one group, one WAL write");
        let s = state(&db).await;
        assert_eq!((s.queued_messages, s.leased), (left, left));
        lease = deliveries.into_iter().next().unwrap_or(lease);
    }
    let before = groups();
    op(&e, settling(Vec::new())).await.unwrap();
    assert_eq!(groups(), before, "an empty claim writes nothing");
}
