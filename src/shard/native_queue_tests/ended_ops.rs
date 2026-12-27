//! The queue operations the committer answers (docs/OBSERVABILITY-BILLING.md
//! §4.6, edge change #325): a send says what each new message's page counts,
//! and every operation what the messages it ended do, each one once, by its
//! stored size, wherever it ends.
#![cfg(test)]
use super::{
    CONTAINER, HASH, claim, claim_op, clocked, msg, op, send_op, set_clock, settle, state, stored,
};
use crate::native_queue::{
    DAY_MS, DeliveryView, NqOp, NqOut, QueueConfig, SendMessage, SettleKind, queue_ops_for_bytes,
};
use crate::shard::ShardEngine;

/// The retention of a queue made with the defaults.
const RETENTION: i64 = 4 * DAY_MS;

/// A message whose page no compression takes under 64 KiB: two operations.
fn large() -> SendMessage {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let noise = std::iter::repeat_with(|| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.to_le_bytes()
    });
    let bytes: Vec<u8> = noise.take(10_000).flatten().collect();
    SendMessage {
        envelope: bytes.into(),
        ..msg("")
    }
}

fn at(message: SendMessage, deliver_at: i64) -> SendMessage {
    SendMessage {
        deliver_at: Some(deliver_at),
        ..message
    }
}

async fn send(e: &ShardEngine, messages: Vec<SendMessage>) -> Vec<u64> {
    match op(e, send_op(messages)).await.unwrap() {
        NqOut::Sent(sent) => sent.iter().map(|r| r.ops).collect(),
        other => panic!("a send answered {other:?}"),
    }
}

/// The queue operations of the messages an operation ended.
async fn ended(e: &ShardEngine, operation: NqOp) -> u64 {
    match op(e, operation).await.unwrap() {
        NqOut::Claimed { ended_ops, .. }
        | NqOut::Settled { ended_ops, .. }
        | NqOut::Ended { ended_ops, .. } => ended_ops,
        NqOut::Swept {
            container,
            ended_ops,
            ..
        } => {
            assert_eq!(container, CONTAINER);
            ended_ops
        }
        other => panic!("it answered {other:?}"),
    }
}

fn of(d: &DeliveryView, kind: SettleKind) -> (u64, u32, SettleKind) {
    (d.offset, d.lease_gen, kind)
}

fn cancel(offset: u64) -> NqOp {
    NqOp::Cancel {
        offsets: vec![offset],
    }
}

fn sweep() -> NqOp {
    NqOp::Sweep {
        prepared: Vec::new(),
    }
}

#[test]
fn an_operation_is_64_kib_or_part_of_it() {
    let ops = [0, 1, 65_536, 65_537, 131_072, 131_073].map(queue_ops_for_bytes);
    assert_eq!(ops, [1, 1, 1, 2, 2, 3]);
}

/// A new message counts its page and a duplicate nothing; an ack and a discard
/// count the message they end, alone or in a claim; the settles that keep a
/// message count nothing, and neither does the claim after them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_send_counts_its_pages_and_a_settle_the_messages_it_ends() {
    let (e, _db, _) = clocked("nq-ops-settle", QueueConfig::default()).await;
    let keyed = || SendMessage {
        dedup_tag: Some([7; 16]),
        ..msg("a")
    };
    assert_eq!(send(&e, vec![keyed(), large(), large()]).await, [1, 2, 2]);
    assert_eq!(send(&e, vec![keyed(), msg("b")]).await, [0, 1]);
    assert_eq!(queue_ops_for_bytes(stored(&e, 1)), 2);
    let d = claim(&e, 10).await;
    assert_eq!(d.len(), 4);
    let lease_ms = 60_000;
    let kept = vec![
        of(&d[0], SettleKind::Extend { lease_ms }),
        of(&d[0], SettleKind::Release),
        of(&d[1], SettleKind::Fail),
        of(&d[2], SettleKind::Retry { delay_ms: Some(0) }),
        of(&d[2], SettleKind::Ack),
    ];
    assert_eq!(ended(&e, settle(kept)).await, 0, "the ack is stale");
    assert_eq!(ended(&e, settle(vec![of(&d[3], SettleKind::Ack)])).await, 1);
    let again = claim(&e, 10).await;
    assert_eq!(again.iter().map(|d| d.offset).collect::<Vec<_>>(), [2]);
    let NqOp::Settle { items } = settle(vec![of(&again[0], SettleKind::Discard)]) else {
        unreachable!("a settle");
    };
    let mut settling = claim_op(1);
    if let NqOp::Claim { settle, .. } = &mut settling {
        *settle = items;
    }
    assert_eq!(ended(&e, settling).await, 2);
    assert_eq!(ended(&e, claim_op(1)).await, 0, "each operation its own");
}

/// A cancel counts what it ends: a held, a failed and a scheduled message. One
/// nobody took yet counts when the frontier passes it, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_cancelled_message_counts_where_it_ends() {
    let (e, _db, c) = clocked("nq-ops-cancel", QueueConfig::default()).await;
    let later = at(large(), c + 60_000);
    let small = || msg("a");
    send(&e, vec![small(), large(), later, small(), large(), small()]).await;
    let d = claim(&e, 2).await;
    let fail = settle(vec![of(&d[1], SettleKind::Fail)]);
    assert_eq!(ended(&e, fail).await, 0);
    for (offset, ops, what) in [
        (0, 1, "held"),
        (1, 2, "failed"),
        (2, 2, "scheduled"),
        (3, 0, "untaken, small"),
        (4, 0, "untaken, large"),
        (4, 0, "cancelled already"),
    ] {
        assert_eq!(ended(&e, cancel(offset)).await, ops, "{what}");
    }
    let taking = op(&e, claim_op(1)).await.unwrap();
    let NqOut::Claimed {
        deliveries,
        ended_ops,
        ..
    } = &taking
    else {
        panic!("a claim answered {taking:?}");
    };
    assert_eq!((deliveries[0].offset, *ended_ops), (5, 1 + 2));
    let discarded = settle(vec![of(&deliveries[0], SettleKind::Fail)]);
    assert_eq!(ended(&e, discarded).await, 0);
    let discard = || NqOp::Discard { offsets: vec![5] };
    assert_eq!(ended(&e, discard()).await, 1);
    assert_eq!(ended(&e, discard()).await, 0);
}

/// A message past its retention counts where the queue lets go of it: in the
/// claim that passes it, or in the sweep, an untaken, a scheduled and a failed
/// one alike. An expired lease only goes back to retry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_expired_message_counts_in_the_claim_or_the_sweep_that_ends_it() {
    let (e, db, c) = clocked("nq-ops-expiry", QueueConfig::default()).await;
    let due = || at(large(), c + 1_000);
    send(&e, vec![msg("a"), due()]).await;
    set_clock(&e, &db, c + 1_000 + RETENTION).await;
    assert_eq!(ended(&e, claim_op(1)).await, 1 + 2, "passed by a claim");

    let c = c + 1_000 + RETENTION;
    let due = at(large(), c + 1_000);
    send(&e, vec![msg("f"), msg("l"), large(), msg("x"), due]).await;
    let d = claim(&e, 2).await;
    let fail = settle(vec![of(&d[0], SettleKind::Fail)]);
    assert_eq!(ended(&e, fail).await, 0);
    assert_eq!(ended(&e, cancel(5)).await, 0);
    set_clock(&e, &db, c + DAY_MS).await;
    assert_eq!(ended(&e, sweep()).await, 0, "a lease expired");
    set_clock(&e, &db, c + 1_000 + RETENTION).await;
    let lane_and_scheduled = 2 + 1 + 2;
    assert_eq!(ended(&e, sweep()).await, lane_and_scheduled);
    set_clock(&e, &db, c + 40 * DAY_MS).await;
    let failed = state(&db).await.failed;
    assert_eq!(ended(&e, sweep()).await, failed);
    assert!(failed >= 1);
    assert_eq!(ended(&e, sweep()).await, 0);
}

/// A sweep that had to read its lane's sealed pages counts both its turns: the
/// failed message the first one ended and the lane the second passed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_of_two_turns_counts_both() {
    let (e, db, c) = clocked("nq-ops-sealed", QueueConfig::default()).await;
    send(&e, vec![msg("f"), large(), msg("x")]).await;
    let d = claim(&e, 1).await;
    ended(&e, settle(vec![of(&d[0], SettleKind::Fail)])).await;
    let requested = crate::shard::seal::Trigger::Requested;
    assert_eq!(e.seal_once(requested).await.unwrap().pages, 3);
    set_clock(&e, &db, c + 40 * DAY_MS).await;
    let swept = e.sweep_queue(HASH).await.unwrap();
    let NqOut::Swept {
        container,
        ended_ops,
        lane_sealed,
        ..
    } = swept
    else {
        panic!("a sweep answered {swept:?}");
    };
    assert_eq!(
        (container, ended_ops, lane_sealed),
        (CONTAINER, 1 + 2 + 1, false)
    );
}
