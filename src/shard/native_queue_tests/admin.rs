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
        if let NqOut::DeleteStepped { remaining: false } = op(
            &e,
            NqOp::DeleteStep {
                max_rows: 7,
                seal_stream: false,
            },
        )
        .await
        .unwrap()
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

/// A `DeleteStep` that shares its commit group with a partial `Seal` (or a
/// `Send` on a ring-enabled shard) still deletes the stream's pending row and
/// clears staged ring pages, leaving zero unabsorbed bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_delete_step_in_a_seals_or_sends_commit_group_leaves_no_pending_row_or_ring_page() {
    use crate::shard::seal::{SealAdvance, SealBatch, SealCommit};
    use crate::shard::{CommitOp, decode_tail_for_tests, tail_key};
    use crate::spill::pending::pending_key;
    use tokio::sync::oneshot;

    let (e, db, _c) = clocked("nq-admin-delete-seal-group", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("0"), msg("1"), msg("2")]))
        .await
        .unwrap();
    let _ = claim(&e, 1).await;
    let b0 = stored(&e, 0);
    op(&e, NqOp::BeginDelete).await.unwrap();

    let (seal_tx, seal_rx) = oneshot::channel();
    let (del_tx, del_rx) = oneshot::channel();
    let seal = SealCommit::Seal(SealBatch {
        object: None,
        streams: vec![SealAdvance {
            hash: HASH,
            from: 0,
            sealed_from: 1,
            upto: 1,
            bytes: b0,
            snapshot_remainder: Vec::new(),
        }],
        resp: seal_tx,
    });
    e.commit_group(vec![
        CommitOp::Seal(Box::new(seal)),
        CommitOp::NativeQueue {
            hash: HASH,
            op: NqOp::DeleteStep {
                max_rows: 100,
                seal_stream: false,
            },
            resp: del_tx,
        },
    ])
    .await;
    assert!(seal_rx.await.is_err(), "accepted seal drops its reply");
    assert!(matches!(
        del_rx.await.unwrap(),
        Ok(NqOut::DeleteStepped { remaining: false })
    ));
    assert!(
        db.get(pending_key(&HASH)).await.unwrap().is_none(),
        "pending row deleted despite same-group partial seal"
    );
    assert!(
        db.get(crate::shard::open_index::unsealed_key(&HASH))
            .await
            .unwrap()
            .is_none(),
        "unsealed index cleared"
    );
    assert_eq!(e.maintenance_snapshot().unabsorbed_frame_bytes, 0);
    let raw_tail = db.get(tail_key(&HASH)).await.unwrap().unwrap();
    let tail = decode_tail_for_tests(&raw_tail).unwrap();
    assert_eq!((tail.absorbed, tail.next, tail.unabsorbed_bytes), (3, 3, 0));
}

/// A `DeleteStep` sharing a commit group with a `Send` on a ring-enabled shard
/// leaves no pending row, no ring bytes, and zero unabsorbed frame bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_delete_step_in_a_sends_commit_group_leaves_no_pending_row_or_ring_page() {
    use crate::shard::{CommitOp, ShardConfig, ShardEngine};
    use crate::spill::pending::pending_key;
    use tokio::sync::oneshot;

    let store = std::sync::Arc::new(object_store::memory::InMemory::new());
    let db2 = std::sync::Arc::new(
        crate::keyspace::db_builder("nq-admin-delete-send-ring", store.clone())
            .build()
            .await
            .unwrap(),
    );
    let cfg = ShardConfig {
        tail_ring_bytes: 1 << 20,
        ..ShardConfig::default()
    };
    let e2 = ShardEngine::start(
        "nq-admin-delete-send-ring".into(),
        db2.clone(),
        store,
        cfg,
        None,
        Default::default(),
    );
    create(&e2, QueueConfig::default()).await;
    let (s_tx, s_rx) = oneshot::channel();
    let (b_tx, b_rx) = oneshot::channel();
    let (d_tx, d_rx) = oneshot::channel();
    e2.commit_group(vec![
        CommitOp::NativeQueue {
            hash: HASH,
            op: send_op(vec![msg("a"), msg("b")]),
            resp: s_tx,
        },
        CommitOp::NativeQueue {
            hash: HASH,
            op: NqOp::BeginDelete,
            resp: b_tx,
        },
        CommitOp::NativeQueue {
            hash: HASH,
            op: NqOp::DeleteStep {
                max_rows: 100,
                seal_stream: false,
            },
            resp: d_tx,
        },
    ])
    .await;
    assert!(s_rx.await.unwrap().is_ok());
    assert!(b_rx.await.unwrap().is_ok());
    assert!(matches!(
        d_rx.await.unwrap(),
        Ok(NqOut::DeleteStepped { remaining: false })
    ));
    assert!(db2.get(pending_key(&HASH)).await.unwrap().is_none());
    let handle = e2.resident_handle(&HASH).unwrap();
    assert_eq!(handle.ring.lock().unwrap().bytes, 0);
    assert_eq!(e2.maintenance_snapshot().unabsorbed_frame_bytes, 0);
}

/// `Discard` and `Redrive` act only on `Failed` deliveries and leave a
/// `Retrying` delivery untouched (`nq_failed` state guard).
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn discard_and_redrive_ignore_retrying_deliveries() {
    let (e, db, _c) = clocked("nq-admin-retrying-guard", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("r")])).await.unwrap();
    let d = claim(&e, 1).await;
    let retry = SettleKind::Retry {
        delay_ms: Some(60_000),
    };
    op(&e, settle(vec![(d[0].offset, d[0].lease_gen, retry)]))
        .await
        .unwrap();
    let discarded = op(&e, NqOp::Discard { offsets: vec![0] }).await.unwrap();
    assert_eq!(discarded.count(), 0, "cannot discard a retrying delivery");
    let redriven = op(
        &e,
        NqOp::Redrive {
            offsets: vec![0],
            all: false,
            limit: 0,
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(redriven, NqOut::Redriven { redriven: 0, .. }),
        "cannot redrive a retrying delivery: {redriven:?}"
    );
    assert_eq!(state(&db).await.retrying, 1, "retrying delivery stays");
}

/// Regression test for `Q-1`: when `keys::STATE` (the last family in
/// `FAMILIES`) consumes the final slot of `max_rows`, `nq_delete_step` must
/// still retire pending pages, drop the roster row, zero shard queue gauges,
/// and answer `remaining: false` instead of returning early with `STATE` gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn delete_step_finishes_when_state_row_consumes_final_budget_slot() {
    use crate::native_queue::SendMessage;
    use crate::spill::pending::pending_key;

    let (e, db, _c) = clocked("nq-delete-step-exact-budget", QueueConfig::default()).await;
    let keyed = SendMessage {
        dedup_tag: Some([0xAB; 16]),
        ..msg("exact")
    };
    op(&e, send_op(vec![keyed])).await.unwrap();
    assert!(e.layout.queue_gauges.shard() > 0);
    assert!(super::roster(&db).await.is_some());
    assert!(db.get(pending_key(&HASH)).await.unwrap().is_some());

    // Queue holds exactly 2 rows across FAMILIES: 1 DEDUP row + 1 STATE row.
    op(&e, NqOp::BeginDelete).await.unwrap();
    let step = op(
        &e,
        NqOp::DeleteStep {
            max_rows: 2,
            seal_stream: false,
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(step, NqOut::DeleteStepped { remaining: false }),
        "deleting STATE on the final budget slot must finish cleanup, got {step:?}"
    );
    assert!(db.get(keys::state(&HASH)).await.unwrap().is_none());
    assert_eq!(super::roster(&db).await, None, "roster row must be removed");
    assert_eq!(
        e.layout.queue_gauges.shard(),
        0,
        "shard queue gauges must be decremented to zero"
    );
    assert!(
        db.get(pending_key(&HASH)).await.unwrap().is_none(),
        "unsealed pending row must be retired"
    );

    // Also verify a smaller budget (`max_rows: 1`) stops before STATE (`remaining: true`)
    // and completes on the second step (`remaining: false`).
    create(&e, QueueConfig::default()).await;
    let keyed2 = SendMessage {
        dedup_tag: Some([0xCD; 16]),
        ..msg("two-step")
    };
    op(&e, send_op(vec![keyed2])).await.unwrap();
    op(&e, NqOp::BeginDelete).await.unwrap();
    let first = op(
        &e,
        NqOp::DeleteStep {
            max_rows: 1,
            seal_stream: false,
        },
    )
    .await
    .unwrap();
    assert!(matches!(first, NqOut::DeleteStepped { remaining: true }));
    let second = op(
        &e,
        NqOp::DeleteStep {
            max_rows: 1,
            seal_stream: false,
        },
    )
    .await
    .unwrap();
    assert!(matches!(second, NqOut::DeleteStepped { remaining: false }));
    assert_eq!(super::roster(&db).await, None);
    assert_eq!(e.layout.queue_gauges.shard(), 0);
}

/// Regression test for `Q-8B` (claim + settle path): when `NqOp::Claim`
/// settles a lease first and then fails during the claim phase (e.g. a
/// corrupt prepared sealed page), no partial settle write or state change may
/// be committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn failed_claim_with_settle_commits_no_partial_settle() {
    let (e, db, _c) = clocked("nq-q8b-claim-rollback", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("0"), msg("1")])).await.unwrap();
    let d0 = claim(&e, 1).await;
    let g0 = d0[0].lease_gen;
    e.seal_once(crate::shard::seal::Trigger::Requested)
        .await
        .unwrap();

    let NqOp::Settle { items: settle_one } = settle(vec![(0, g0, SettleKind::Ack)]) else {
        unreachable!();
    };
    let res = op(
        &e,
        NqOp::Claim {
            settle: settle_one,
            max: 1,
            max_bytes: 1 << 20,
            lease_ms: Some(30_000),
            prepared: vec![(1, bytes::Bytes::from_static(b"corrupt-page"))],
        },
    )
    .await;
    assert!(
        matches!(res, Err(NqRefusal::Internal(_))),
        "corrupt prepared page must fail the claim, got {res:?}"
    );
    let s = state(&db).await;
    assert_eq!(
        (s.leased, s.counters.acked),
        (1, 0),
        "Q-8B: failed claim must roll back settled state"
    );
    let acked = op(&e, settle(vec![(0, g0, SettleKind::Ack)]))
        .await
        .unwrap();
    assert!(
        matches!(
            acked,
            NqOut::Settled { ref results, .. }
                if results.len() == 1 && results[0].outcome == SettleOutcome::Ok
        ),
        "Q-8B: lease 0 must still exist in the store after failed claim, got {acked:?}"
    );
}

/// Regression test for ASTRA-9: once `BeginDelete` fences a queue, standalone
/// `NqOp::Settle` must answer `Stale` (`ended_ops == 0`) without mutating
/// undeleted lease rows, while `NqOp::Claim` (even carrying settles) must still
/// answer `Err(NqRefusal::Deleting)`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn settling_open_leases_on_deleting_queue_answers_stale_while_claim_answers_deleting() {
    let (e, db, _c) = clocked("nq-astra9-deleting-settle", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    let d = claim(&e, 2).await;
    assert_eq!(d.len(), 2);
    op(&e, NqOp::BeginDelete).await.unwrap();

    let settled = op(
        &e,
        settle(vec![
            (d[0].offset, d[0].lease_gen, SettleKind::Ack),
            (d[1].offset, d[1].lease_gen, SettleKind::Fail),
        ]),
    )
    .await;
    match settled {
        Ok(NqOut::Settled { results, ended_ops }) => {
            let outcomes: Vec<_> = results
                .iter()
                .map(|r| (r.outcome, r.accepted_late))
                .collect();
            assert_eq!(
                (outcomes, ended_ops),
                (
                    vec![(SettleOutcome::Stale, false), (SettleOutcome::Stale, false)],
                    0
                ),
                "standalone settle on deleting queue must answer Stale with 0 ended_ops"
            );
        }
        other => panic!("expected Ok(Settled(Stale)), got {other:?}"),
    }
    let s = state(&db).await;
    assert_eq!(
        (s.leased, s.counters.acked, s.counters.failed),
        (2, 0, 0),
        "fenced settle must not mutate delivery rows or counters"
    );

    let NqOp::Settle { items } = settle(vec![(d[0].offset, d[0].lease_gen, SettleKind::Ack)])
    else {
        unreachable!();
    };
    let claim_res = op(
        &e,
        NqOp::Claim {
            settle: items,
            max: 1,
            max_bytes: 1 << 20,
            lease_ms: Some(30_000),
            prepared: vec![],
        },
    )
    .await;
    assert_eq!(
        claim_res.err(),
        Some(NqRefusal::Deleting),
        "claim on deleting queue must still answer Deleting"
    );
}

/// Regression test for ASTRA-2 & ASTRA-6 at the committer layer:
/// 1. `DeleteStep { seal_stream: true }` seals the stream tail both when a
///    queue existed and when `!st.exists`, so `Create` and `Send` answer
///    `Deleting`, `BeginDelete` answers `Deleting`, and `Settle` answers
///    `Stale` with `0` `ended_ops`.
/// 2. `NqOp::Update { patch }` merges disjoint patches atomically against the
///    stored config and refuses invalid patches with `InvalidConfig`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn sealed_delete_step_fences_recreate_and_atomic_patch_merges_fields() {
    let (e, db, _c) = clocked("nq-astra2-6-committer", QueueConfig::default()).await;
    let p1: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(r#"{"maxQueuedMessages":17}"#).unwrap();
    let p2: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(r#"{"group":{"leaseMs":45000}}"#).unwrap();
    let bad: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(r#"{"maxQueuedMessages":0}"#).unwrap();
    op(&e, NqOp::Update { patch: p1 }).await.unwrap();
    op(&e, NqOp::Update { patch: p2 }).await.unwrap();
    let s = state(&db).await;
    assert_eq!(
        (s.cfg.max_queued_messages, s.cfg.group.lease_ms),
        (Some(17), 45_000)
    );
    assert!(matches!(
        op(&e, NqOp::Update { patch: bad }).await,
        Err(NqRefusal::InvalidConfig(_))
    ));

    op(&e, NqOp::BeginDelete).await.unwrap();
    let done = op(
        &e,
        NqOp::DeleteStep {
            max_rows: 64,
            seal_stream: true,
        },
    )
    .await
    .unwrap();
    assert!(matches!(done, NqOut::DeleteStepped { remaining: false }));
    assert_eq!(
        op(
            &e,
            NqOp::Create {
                cfg: QueueConfig::default(),
                project: crate::tenant::ProjectId::new("proj-test").unwrap(),
            }
        )
        .await
        .err(),
        Some(NqRefusal::Deleting)
    );
    assert_eq!(
        op(&e, send_op(vec![msg("x")])).await.err(),
        Some(NqRefusal::Deleting)
    );
    assert!(matches!(
        op(&e, NqOp::BeginDelete).await,
        Ok(NqOut::Deleting)
    ));
    let settled = op(&e, settle(vec![(0, 1, SettleKind::Ack)])).await.unwrap();
    assert!(matches!(
        settled,
        NqOut::Settled { ref results, ended_ops: 0 }
            if results.len() == 1 && results[0].outcome == SettleOutcome::Stale
    ));

    // Also pin `!st.exists && !local.fields.closed` returning `NotFound` and
    // `!st.exists` + `DeleteStep { seal_stream: true }` sealing a stream whose
    // queue StateRow was never created.
    let other = [0x77u8; 16];
    assert_eq!(
        e.submit_native_queue(other, send_op(vec![msg("absent")]))
            .await
            .err(),
        Some(NqRefusal::NotFound)
    );
    let done_absent = e
        .submit_native_queue(
            other,
            NqOp::DeleteStep {
                max_rows: 64,
                seal_stream: true,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        done_absent,
        NqOut::DeleteStepped { remaining: false }
    ));
    let create_absent = e
        .submit_native_queue(
            other,
            NqOp::Create {
                cfg: QueueConfig::default(),
                project: crate::tenant::ProjectId::new("proj-test").unwrap(),
            },
        )
        .await;
    assert_eq!(create_absent.err(), Some(NqRefusal::Deleting));
}

/// Regression test for ASTRA-2 follow-up fences:
/// 1. `BeginDelete` on an absent queue (`!st.exists`) seals the stream tail so
///    a racing `NqOp::Create` answers `Err(NqRefusal::Deleting)`.
/// 2. A multi-step `DeleteStep` (`remaining: true`) invoked directly without
///    prior `BeginDelete` persists `StateRow.deleting = true` on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn begin_delete_on_absent_and_direct_delete_step_both_fence_queue() {
    let (e, db, _c) = clocked("nq-astra2-fences", QueueConfig::default()).await;
    let keyed = crate::native_queue::SendMessage {
        dedup_tag: Some([0xEE; 16]),
        ..msg("row")
    };
    op(&e, send_op(vec![keyed])).await.unwrap();
    let step = op(
        &e,
        NqOp::DeleteStep {
            max_rows: 1,
            seal_stream: true,
        },
    )
    .await
    .unwrap();
    assert!(matches!(step, NqOut::DeleteStepped { remaining: true }));
    assert!(
        state(&db).await.deleting,
        "direct DeleteStep with remaining=true must persist StateRow.deleting = true"
    );

    let absent = [0x88u8; 16];
    let begin = e
        .submit_native_queue(absent, NqOp::BeginDelete)
        .await
        .unwrap();
    assert!(matches!(begin, NqOut::Deleting));
    let raced_create = e
        .submit_native_queue(
            absent,
            NqOp::Create {
                cfg: QueueConfig::default(),
                project: crate::tenant::ProjectId::new("proj-test").unwrap(),
            },
        )
        .await;
    assert_eq!(
        raced_create.err(),
        Some(NqRefusal::Deleting),
        "BeginDelete on absent queue must seal tail against racing Create"
    );
}
