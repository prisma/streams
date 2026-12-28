//! A commit group's cold native queues read what their operations need
//! together before the group stages (`transaction::native_queue::warm`),
//! not one after another on the shard's one serial commit path: with every
//! read of a kind held open, a group's queues have as many of them in
//! flight at once as the group loads cold streams together. A cell of tiny
//! queues each touched once an hour is cold at every touch (tuning plan
//! 2026-11-03, item 4), so each read staged inline held the whole shard
//! for a store round trip.
#![cfg(test)]
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use super::{REPLY_WITHIN, engine, msg, send_op};
use crate::native_queue::rows::StateRow;
use crate::native_queue::{
    DeliveryView, NqOp, NqOut, NqResult, QueueConfig, SendMessage, SettleItem, SettleKind,
    SettleOutcome, Token, keys,
};
use crate::shard::test_support::{
    HeldReads, count_native_index_rows, hold_native_index_reads, hold_native_row_reads,
    hold_native_state_reads,
};
use crate::shard::{CommitOp, ShardEngine};

/// Queues in one group: more than the group loads together.
const QUEUES: u8 = 80;
/// Cold streams a group loads together (`prepare::COLD_LOADS`).
const TOGETHER: usize = 64;

/// Queue `n`'s storage hash.
fn hash(n: u8) -> [u8; 16] {
    [0x40 + n; 16]
}

async fn on(e: &ShardEngine, hash: [u8; 16], op: NqOp) -> NqOut {
    tokio::time::timeout(REPLY_WITHIN, e.submit_native_queue(hash, op))
        .await
        .expect("the committer never answered")
        .expect("the operation succeeded")
}

/// One operation on every queue, all submitted at once, so they share
/// commit groups (the setup costs a few group writes, not one per
/// operation): each queue's answer.
async fn on_each(e: &ShardEngine, op: impl Fn(u8) -> NqOp) -> Vec<NqOut> {
    futures_util::future::join_all((0..QUEUES).map(|n| on(e, hash(n), op(n)))).await
}

/// `QUEUES` queues, created.
async fn queues(e: &ShardEngine) {
    on_each(e, |_| NqOp::Create {
        cfg: QueueConfig::default(),
        project: super::owner(),
    })
    .await;
}

/// `QUEUES` queues, each holding one sent message.
async fn queues_with_a_message(e: &ShardEngine) {
    queues(e).await;
    on_each(e, |_| send_op(vec![msg("m")])).await;
}

/// Each queue's one claimed delivery, as a token.
async fn claim_each(e: &ShardEngine) -> Vec<Token> {
    on_each(e, |_| claim_one())
        .await
        .into_iter()
        .map(|out| {
            let NqOut::Claimed { deliveries, .. } = out else {
                panic!("a claim answers deliveries");
            };
            deliveries[0].token()
        })
        .collect()
}

fn claim_one() -> NqOp {
    NqOp::Claim {
        settle: Vec::new(),
        max: 1,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: Vec::new(),
    }
}

/// Run one operation per queue as one commit group while `held` holds its
/// reads open: the most of them in flight at once, and each queue's reply.
async fn held_group(
    e: &ShardEngine,
    held: &Arc<HeldReads>,
    ops: Vec<NqOp>,
) -> (usize, Vec<NqResult>) {
    let (ops, replies): (Vec<_>, Vec<_>) = ops
        .into_iter()
        .zip(0..QUEUES)
        .map(|(op, n)| {
            let (resp, reply) = oneshot::channel();
            (
                CommitOp::NativeQueue {
                    hash: hash(n),
                    op,
                    resp,
                },
                reply,
            )
        })
        .unzip();
    let group = e.commit_group(ops);
    let watch = async {
        let deadline = Instant::now() + Duration::from_secs(2);
        while held.in_flight() < TOGETHER && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Time for any read past these to reach the hold.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let together = held.most_in_flight();
        held.release();
        together
    };
    let ((), together) = futures_util::future::join(group, watch).await;
    let mut answers = Vec::new();
    for reply in replies {
        answers.push(reply.await.expect("the group answered"));
    }
    (together, answers)
}

/// The one delivery each queue's claim leased: its first attempt.
fn leased(answers: Vec<NqResult>) -> Vec<DeliveryView> {
    answers
        .into_iter()
        .map(|answer| match answer {
            Ok(NqOut::Claimed { mut deliveries, .. }) => {
                assert_eq!(deliveries.len(), 1, "one message leased");
                deliveries.remove(0)
            }
            other => panic!("claim answered {other:?}"),
        })
        .inspect(|d| assert_eq!((d.attempt, d.lease_gen), (1, 1)))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn cold_creates_read_their_missing_states_together_and_keep_the_committed_queue() {
    let (e, db) = engine("nq-cold-create").await;
    let held = hold_native_state_reads("nq-cold-create");
    let create = || NqOp::Create {
        cfg: QueueConfig::default(),
        project: super::owner(),
    };
    let ops = (0..QUEUES).map(|_| create()).collect();
    let (together, answers) = held_group(&e, &held, ops).await;
    assert_eq!(together, TOGETHER);
    assert_eq!(answers.len(), usize::from(QUEUES));
    for (n, answer) in (0..QUEUES).zip(answers) {
        assert!(matches!(answer, Ok(NqOut::Config { created: true, .. })));
        let raw = db.get(keys::state(&hash(n))).await.unwrap().unwrap();
        let state = StateRow::decode(&raw).unwrap();
        assert_eq!(state.project_id, Some(super::owner()));
        assert_eq!(state.queued_messages, 0);
    }
    // Once ahead of the group, and once more as each create stages.
    assert_eq!(held.total(), 2 * usize::from(QUEUES));
    for answer in on_each(&e, |_| create()).await {
        assert!(matches!(answer, NqOut::Config { created: false, .. }));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn cold_create_does_not_replace_a_state_row_that_failed_to_decode() {
    let (e, db) = engine("nq-cold-invalid").await;
    let h = hash(0);
    let key = keys::state(&h);
    db.put(key.clone(), b"bad".to_vec()).await.unwrap();
    let held = hold_native_state_reads("nq-cold-invalid");
    held.release();
    let result = e
        .submit_native_queue(
            h,
            NqOp::Create {
                cfg: QueueConfig::default(),
                project: super::owner(),
            },
        )
        .await;
    assert!(matches!(
        result,
        Err(crate::native_queue::NqRefusal::Internal(_))
    ));
    assert_eq!(held.total(), 2, "staging must retry the failed warm read");
    assert_eq!(db.get(key).await.unwrap().unwrap().as_ref(), b"bad");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_group_loads_its_cold_queues_state_rows_together() {
    let (e, _db) = engine("nq-cold-state").await;
    queues_with_a_message(&e).await;
    let held = hold_native_state_reads("nq-cold-state");
    let claims = (0..QUEUES).map(|_| claim_one()).collect();
    let (together, answers) = held_group(&e, &held, claims).await;
    assert_eq!(together, TOGETHER, "the queues' state rows load together");
    assert_eq!(leased(answers).len(), usize::from(QUEUES));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_group_walks_its_cold_queues_indexes_together() {
    let (e, _db) = engine("nq-cold-index").await;
    queues_with_a_message(&e).await;
    // Each queue's one message retried at once: the claims walk the retry
    // index (an untaken message's page is in memory, S3b part 2).
    let tokens = claim_each(&e).await;
    on_each(&e, |n| NqOp::Settle {
        items: vec![SettleItem {
            token: tokens[usize::from(n)],
            kind: SettleKind::Retry { delay_ms: Some(0) },
            code: None,
        }],
    })
    .await;
    let held = hold_native_index_reads("nq-cold-index");
    let claims = (0..QUEUES).map(|_| claim_one()).collect();
    let (together, answers) = held_group(&e, &held, claims).await;
    assert_eq!(
        together, TOGETHER,
        "the claims' retry-index walks run together"
    );
    for answer in answers {
        let Ok(NqOut::Claimed { deliveries, .. }) = answer else {
            panic!("a claim answers deliveries");
        };
        let d: Vec<_> = deliveries.iter().map(|d| (d.offset, d.attempt)).collect();
        assert_eq!(d, [(0, 2)], "the retried message, its second attempt");
    }
}

/// Each queue sent a second message, whose cancel marks it for the frontier.
async fn a_marked_message_each(e: &ShardEngine) {
    on_each(e, |_| send_op(vec![msg("cancelled"), msg("m3")])).await;
    on_each(e, |_| NqOp::Cancel { offsets: vec![1] }).await;
}

/// A group of claims of cold queues looks for no marker of a queue that has
/// none, and walks every other queue's markers together: the claims pass the
/// cancelled message and lease the ones around it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_group_walks_its_cold_claims_markers_together() {
    let (e, _db) = engine("nq-cold-marks").await;
    queues_with_a_message(&e).await;
    let held = hold_native_index_reads("nq-cold-marks");
    let claims = (0..QUEUES).map(|_| claim_one()).collect();
    let (together, answers) = held_group(&e, &held, claims).await;
    assert_eq!((together, held.total()), (0, 0), "no marker to look for");
    assert_eq!(leased(answers).len(), usize::from(QUEUES));

    a_marked_message_each(&e).await;
    let held = hold_native_index_reads("nq-cold-marks");
    let claims = (0..QUEUES).map(|_| claim_one()).collect();
    let (together, answers) = held_group(&e, &held, claims).await;
    assert_eq!(together, TOGETHER, "the claims' marker walks run together");
    let offsets: Vec<u64> = leased(answers).iter().map(|d| d.offset).collect();
    assert_eq!(
        offsets,
        vec![2; usize::from(QUEUES)],
        "past the cancelled 1"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_group_reads_its_cold_settles_rows_together() {
    let (e, db) = engine("nq-cold-rows").await;
    queues_with_a_message(&e).await;
    let tokens = claim_each(&e).await;
    let held = hold_native_row_reads("nq-cold-rows");
    let acks = tokens
        .into_iter()
        .map(|token| NqOp::Settle {
            items: vec![SettleItem {
                token,
                kind: SettleKind::Ack,
                code: None,
            }],
        })
        .collect();
    let (together, answers) = held_group(&e, &held, acks).await;
    // Each queue's one lease row, read ahead together, and read again from the
    // block that cached as each settle stages.
    assert_eq!(
        (together, held.total()),
        (TOGETHER, 2 * usize::from(QUEUES)),
        "the settles' rows load together"
    );
    for answer in answers {
        let Ok(NqOut::Settled { results, .. }) = answer else {
            panic!("a settle answers results");
        };
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].outcome, SettleOutcome::Ok);
    }
    for n in 0..QUEUES {
        let raw = db.get(keys::state(&hash(n))).await.unwrap().unwrap();
        let s = StateRow::decode(&raw).unwrap();
        assert_eq!(
            (s.queued_messages, s.leased, s.counters.acked),
            (0, 0, 1),
            "queue {n} acked its message"
        );
    }
}

/// A group of sweeps (the roster brings each queue with collection debt
/// back an hour after its touch, all of them cold) walks their indexes
/// together, and each sweep leaves its untaken message where it was: one
/// scheduled message a queue, the scheduled index's one entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_group_sweeps_its_cold_queues_together() {
    let (e, db) = engine("nq-cold-sweep").await;
    queues(&e).await;
    on_each(&e, |_| send_at(crate::shard::now_ms() + 60_000)).await;
    let held = hold_native_index_reads("nq-cold-sweep");
    let sweeps = (0..QUEUES)
        .map(|_| NqOp::Sweep {
            prepared: Vec::new(),
        })
        .collect();
    let (together, answers) = held_group(&e, &held, sweeps).await;
    assert_eq!(together, TOGETHER, "the sweeps' index walks run together");
    for answer in answers {
        assert!(
            matches!(answer, Ok(NqOut::Swept { wake: None, .. })),
            "{answer:?}"
        );
    }
    for n in 0..QUEUES {
        let raw = db.get(keys::state(&hash(n))).await.unwrap().unwrap();
        let s = StateRow::decode(&raw).unwrap();
        assert_eq!(
            (s.queued_messages, s.leased),
            (1, 0),
            "queue {n} keeps its message"
        );
    }
}

/// Rewrite every queue's stored state row, in one batch; each queue's
/// next group loads it.
async fn edit_states(db: &slatedb::Db, edit: impl Fn(&mut StateRow)) {
    let mut batch = slatedb::WriteBatch::new();
    for n in 0..QUEUES {
        let key = keys::state(&hash(n));
        let mut s = StateRow::decode(&db.get(&key).await.unwrap().unwrap()).unwrap();
        edit(&mut s);
        batch.put(&key, s.encode());
    }
    db.write(batch).await.unwrap();
}

/// A send of one message available at `at`.
fn send_at(at: i64) -> NqOp {
    send_op(vec![SendMessage {
        deliver_at: Some(at),
        ..msg("later")
    }])
}

/// What a group of sends reads ahead is their queues' state rows only: no
/// index is walked for a group with no claim and no sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_group_without_a_claim_or_a_sweep_walks_no_index() {
    let (e, db) = engine("nq-cold-sends").await;
    queues_with_a_message(&e).await;
    let held = hold_native_index_reads("nq-cold-sends");
    let sends = (0..QUEUES).map(|_| send_op(vec![msg("n")])).collect();
    let (together, answers) = held_group(&e, &held, sends).await;
    assert_eq!((together, held.total()), (0, 0), "no index walk read ahead");
    for answer in answers {
        assert!(
            matches!(&answer, Ok(NqOut::Sent(sent)) if sent.len() == 1 && sent[0].offset == 1),
            "{answer:?}"
        );
    }
    for n in 0..QUEUES {
        let raw = db.get(keys::state(&hash(n))).await.unwrap().unwrap();
        assert_eq!(StateRow::decode(&raw).unwrap().queued_messages, 2);
    }
}

/// A claim's read-ahead walks an index only once its floor says an entry
/// is due: a queue whose one message is available in a minute has its
/// scheduled index walked by neither the warm-up nor the claim (its lane's
/// page is in memory), and the claim leases nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_claim_reads_ahead_no_walk_of_an_index_first_due_later() {
    let (e, _db) = engine("nq-cold-later").await;
    let later = crate::shard::now_ms() + 60_000;
    queues(&e).await;
    on_each(&e, |_| send_at(later)).await;
    let rows = count_native_index_rows("nq-cold-later");
    let held = hold_native_index_reads("nq-cold-later");
    let claims = (0..QUEUES).map(|_| claim_one()).collect();
    let (together, answers) = held_group(&e, &held, claims).await;
    assert_eq!(
        (together, rows.total()),
        (0, 0),
        "nothing due, nothing walked"
    );
    for answer in answers {
        assert!(
            matches!(&answer, Ok(NqOut::Claimed { deliveries, .. }) if deliveries.is_empty()),
            "{answer:?}"
        );
    }
}

/// An entry due exactly at the queue's clock is due: the warm-up walks its
/// index for the claim, 64 queues at once, and each claim leases it. The
/// entry is a scheduled message's, due a millisecond after its send, with
/// the queue's clock then moved to it: one row a queue, the entry (the
/// lane's page is in memory).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_claim_reads_ahead_the_walk_of_an_index_due_at_its_clock_exactly() {
    let (e, db) = engine("nq-cold-exact").await;
    let clock = crate::shard::now_ms() + crate::native_queue::DAY_MS;
    queues(&e).await;
    edit_states(&db, |s| s.clock = clock).await;
    // Sent at the pinned clock for a millisecond later: the floor is there.
    on_each(&e, |_| send_at(clock + 1)).await;
    for n in 0..QUEUES {
        let raw = db.get(keys::state(&hash(n))).await.unwrap().unwrap();
        let s = StateRow::decode(&raw).unwrap();
        assert_eq!((s.clock, s.floors.avail), (clock, clock + 1));
    }
    edit_states(&db, |s| s.clock = clock + 1).await;
    let rows = count_native_index_rows("nq-cold-exact");
    let held = hold_native_index_reads("nq-cold-exact");
    let claims = (0..QUEUES).map(|_| claim_one()).collect();
    let (together, answers) = held_group(&e, &held, claims).await;
    assert_eq!(
        (together, rows.total()),
        (TOGETHER, usize::from(QUEUES)),
        "due at the clock: walked ahead together, the entry alone"
    );
    assert_eq!(leased(answers).len(), usize::from(QUEUES));
}

/// A sweep's read-ahead walks the retry index only once a retry's cycle
/// deadline came, as the sweep does: with the queues' one retrying
/// delivery the only indexed entry, a group of sweeps walks nothing while
/// the cycle deadline is ahead, and the retry index of every queue once it
/// is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_sweep_reads_ahead_the_retry_index_only_once_a_cycle_deadline_came() {
    let (e, db) = engine("nq-cold-retry").await;
    queues_with_a_message(&e).await;
    let tokens = claim_each(&e).await;
    on_each(&e, |n| NqOp::Settle {
        items: vec![SettleItem {
            token: tokens[usize::from(n)],
            kind: SettleKind::Retry {
                delay_ms: Some(60_000),
            },
            code: None,
        }],
    })
    .await;
    // The availability and lease indexes are empty after the retry.
    edit_states(&db, |s| {
        (s.floors.avail, s.floors.leases) = (i64::MAX, i64::MAX);
        assert!(s.floors.retry_cycle > crate::shard::now_ms() + 3_600_000);
    })
    .await;
    let held = hold_native_index_reads("nq-cold-retry");
    let sweeps = (0..QUEUES)
        .map(|_| NqOp::Sweep {
            prepared: Vec::new(),
        })
        .collect();
    let (together, answers) = held_group(&e, &held, sweeps).await;
    assert_eq!((together, held.total()), (0, 0), "no cycle deadline came");
    assert!(answers.iter().all(|a| matches!(a, Ok(NqOut::Swept { .. }))));
    edit_states(&db, |s| s.floors.retry_cycle = 0).await;
    let held = hold_native_index_reads("nq-cold-retry");
    let sweeps = (0..QUEUES)
        .map(|_| NqOp::Sweep {
            prepared: Vec::new(),
        })
        .collect();
    let (together, answers) = held_group(&e, &held, sweeps).await;
    assert_eq!(
        together, TOGETHER,
        "a cycle deadline came: walked ahead together"
    );
    assert!(answers.iter().all(|a| matches!(a, Ok(NqOut::Swept { .. }))));
}

/// A claim's read-ahead reads the rows its claim reads: every entry due,
/// through the first one past the clock, and no further. Three scheduled
/// messages due at the queue's clock and two in a minute: four rows of the
/// scheduled index a queue (the lane's pages are in memory, S3b part 2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_claims_read_ahead_stops_at_the_first_entry_past_its_clock() {
    let (e, db) = engine("nq-cold-stop").await;
    let clock = crate::shard::now_ms() + crate::native_queue::DAY_MS;
    queues(&e).await;
    edit_states(&db, |s| s.clock = clock).await;
    let at = |at: i64, body: &str| SendMessage {
        deliver_at: Some(at),
        ..msg(body)
    };
    on_each(&e, |_| {
        send_op(vec![
            at(clock + 1, "a"),
            at(clock + 1, "b"),
            at(clock + 1, "c"),
        ])
    })
    .await;
    on_each(&e, |_| send_at(clock + 60_000)).await;
    on_each(&e, |_| send_at(clock + 60_001)).await;
    edit_states(&db, |s| s.clock = clock + 1).await;
    let rows = count_native_index_rows("nq-cold-stop");
    let held = hold_native_state_reads("nq-cold-stop");
    let claims = (0..QUEUES).map(|_| claim_one()).collect();
    let (_, answers) = held_group(&e, &held, claims).await;
    assert_eq!(leased(answers).len(), usize::from(QUEUES));
    assert_eq!(
        rows.total(),
        4 * usize::from(QUEUES),
        "three due and the next; the lane's pages are in memory"
    );
}

/// A sweep's read-ahead walks the lane's markers only once the lane's expiry
/// is due, as the sweep does: a group of sweeps of queues with a cancelled and
/// an untaken message (expiring in days) walks nothing, and walks every lane's
/// markers together once its expiry is due (the pages themselves are in memory,
/// S3b part 2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_sweep_reads_ahead_the_lane_only_once_its_expiry_is_due() {
    let (e, db) = engine("nq-cold-lane").await;
    queues_with_a_message(&e).await;
    a_marked_message_each(&e).await;
    let sweeps = || {
        let sweep = |_| NqOp::Sweep {
            prepared: Vec::new(),
        };
        (0..QUEUES).map(sweep).collect()
    };
    let held = hold_native_index_reads("nq-cold-lane");
    let (together, answers) = held_group(&e, &held, sweeps()).await;
    assert_eq!(
        (together, held.total()),
        (0, 0),
        "the lane's expiry is ahead"
    );
    assert!(answers.iter().all(|a| matches!(a, Ok(NqOut::Swept { .. }))));
    edit_states(&db, |s| s.lane_expire_at = 1).await;
    let held = hold_native_index_reads("nq-cold-lane");
    let (together, answers) = held_group(&e, &held, sweeps()).await;
    assert_eq!(
        together, TOGETHER,
        "the lane's expiry came: its markers read ahead together"
    );
    assert!(answers.iter().all(|a| matches!(a, Ok(NqOut::Swept { .. }))));
}

/// What a group reads of the rows its operations name, once ahead of it and once
/// more as it stages: a lease at its token's deadline, one row; a lease that was
/// extended, three (its first place, the row that says where it went, and that
/// place); and for a cancel the delivery and the scheduled entry's row, and the
/// two markers only of a queue that has any.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_reads_ahead_what_its_settles_and_cancels_find() {
    const NAME: &str = "nq-cold-named";
    let (e, db) = engine(NAME).await;
    let h = hash(0);
    let (cfg, project) = (QueueConfig::default(), super::owner());
    on(&e, h, NqOp::Create { cfg, project }).await;
    on(&e, h, send_op(vec![msg("a"), msg("b"), msg("c")])).await;
    let NqOut::Claimed { deliveries, .. } = on(&e, h, claim_one()).await else {
        panic!("a claim answers deliveries");
    };
    let settled = |kind| NqOp::Settle {
        items: vec![SettleItem {
            token: deliveries[0].token(),
            kind,
            code: None,
        }],
    };
    let extend = SettleKind::Extend { lease_ms: 90_000 };
    let cancel = |offset| NqOp::Cancel {
        offsets: vec![offset],
    };
    let mut read = Vec::new();
    for op in [
        settled(extend),
        settled(SettleKind::Ack),
        cancel(1),
        cancel(2),
    ] {
        let held = hold_native_row_reads(NAME);
        held.release();
        on(&e, h, op).await;
        read.push(held.total());
    }
    assert_eq!(read, [2, 2 * 3, 2 * 2, 2 * 4]);
    let state = db.get(keys::state(&h)).await.unwrap().unwrap();
    assert_eq!(StateRow::decode(&state).unwrap().cleanup_markers, 2);
}

/// A queue's tail is its stream's, marked as a queue's (layout 11): a cold
/// load of either reads the one key, `hash ‖ 'S' ‖ 't'`, and knows a queue by
/// the mark. A row where layout 10 kept a queue's tail is not looked at.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_cold_queue_loads_from_its_streams_tail_alone() {
    let (e, db) = engine("nq-cold-one-tail").await;
    let tail = |next: u64, flags: u8| {
        let mut raw =
            crate::shard::test_support::encode_tail_for_tests(&crate::shard::TailFields {
                next,
                absorbed: next,
                ..Default::default()
            });
        raw[33] = flags;
        raw
    };
    for (n, flags) in [(0, 0b10), (1, 0)] {
        let h = hash(n);
        let mut before = crate::keyspace::queue_row(&h, 1);
        before.push(b't');
        db.put(before, tail(99, 0)).await.unwrap();
        db.put(crate::shard::tail_key(&h), tail(7, flags))
            .await
            .unwrap();
        let loaded = e.stream_handle(h).await.unwrap();
        let next = loaded.state.lock().unwrap().durable.next;
        let queue = loaded
            .native_queue
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!((next, queue), (7, flags != 0), "flags {flags:#04b}");
    }
    // A queue whose stream has no page yet has no tail to find it by: its
    // first operation says what it is.
    let h = hash(2);
    let (cfg, project) = (QueueConfig::default(), super::owner());
    on(&e, h, NqOp::Create { cfg, project }).await;
    assert_eq!(db.get(crate::shard::tail_key(&h)).await.unwrap(), None);
    let created = e.resident_handle(&h).expect("resident");
    assert!(
        created
            .native_queue
            .load(std::sync::atomic::Ordering::Relaxed)
    );
}

/// A resident queue keeps no copy of its rows: the next group reads what the
/// shard log holds, through the block cache every shard's budget counts. The
/// pause here is written past the committer, so only the log knows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_resident_queue_answers_from_the_shard_log_and_no_copy_of_its_rows() {
    let (e, db) = engine("nq-cold-no-copy").await;
    let h = hash(0);
    let (cfg, project) = (QueueConfig::default(), super::owner());
    on(&e, h, NqOp::Create { cfg, project }).await;
    on(&e, h, send_op(vec![msg("m")])).await;
    let mut state = StateRow::decode(&db.get(keys::state(&h)).await.unwrap().unwrap()).unwrap();
    state.paused = true;
    db.put(keys::state(&h), state.encode()).await.unwrap();
    let NqOut::Claimed {
        deliveries, paused, ..
    } = on(&e, h, claim_one()).await
    else {
        panic!("a claim answers deliveries");
    };
    assert_eq!((deliveries.len(), paused), (0, true));
}
