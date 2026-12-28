//! Parked-claim wake boundaries through the real shard committer
//! (`shard::transaction::native_queue::{wakes, send, deliveries}`): due-time
//! transitions for sends and retries, and every cap that suppresses wakes.
#![cfg(test)]
use std::future::Future;
use std::sync::Arc;

use tokio::sync::Notify;

use super::{HASH, claim, clocked, edit_state, msg, op, send_op, settle};
use crate::native_queue::{NqOp, NqOut, QueueConfig, SendMessage, SettleKind};
use crate::shard::ShardEngine;

/// A shard's queue-state bound that one lease (224 bytes) is under, and one
/// failed message (296) or two leases are over.
const SMALL_BOUND: u64 = 250;

fn scheduled(body: &str, at: i64) -> SendMessage {
    SendMessage {
        deliver_at: Some(at),
        ..msg(body)
    }
}

/// Park `n` claims on `HASH`, run `action`, and return how many were woken.
async fn woken<F: Future<Output = ()>>(e: &ShardEngine, n: usize, action: F) -> usize {
    let parked: Vec<Arc<Notify>> = (0..n).map(|_| e.parked_claims(HASH)).collect();
    let mut waits: Vec<_> = parked.iter().map(|p| Box::pin(p.notified())).collect();
    for wait in &mut waits {
        assert!(!wait.as_mut().enable(), "stray wake before action");
    }
    action.await;
    waits
        .iter_mut()
        .map(|w| usize::from(w.as_mut().enable()))
        .sum()
}

async fn next_due(e: &ShardEngine) -> Option<i64> {
    let claim_op = NqOp::Claim {
        settle: Vec::new(),
        max: 1,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: Vec::new(),
    };
    match op(e, claim_op).await.unwrap() {
        NqOut::Claimed {
            deliveries,
            next_due_at,
            ..
        } => {
            assert!(deliveries.is_empty(), "expected empty claim");
            next_due_at
        }
        other => panic!("unexpected claim reply: {other:?}"),
    }
}

/// Immediate and past-due sends wake one claim per message, future scheduled
/// sends wake one only when moving `next_due_at` sooner, and immediate retries
/// wake a claim even when `room > 0`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_send_and_a_retry_wake_by_due_time() {
    let (e, _db, c) = clocked("nq-wakes-due", QueueConfig::default()).await;

    // Immediate (`available_at == c`) and past-due (`available_at < c`) both wake.
    let batch = vec![msg("now"), scheduled("past", c - 1_000)];
    let n = woken(&e, 3, async {
        op(&e, send_op(batch)).await.unwrap();
    })
    .await;
    assert_eq!(n, 2, "two due messages wake two claims");

    let d = claim(&e, 2).await;
    assert_eq!(d.len(), 2);

    // Future scheduled message (`at > c`): wakes one for `sooner`, reports `next_due_at`.
    let soon = c + 60_000;
    let n = woken(&e, 3, async {
        op(&e, send_op(vec![scheduled("s1", soon)])).await.unwrap();
    })
    .await;
    assert_eq!(n, 1, "first scheduled message wakes one");
    assert_eq!(next_due(&e).await, Some(soon), "future due is not now");

    // Later scheduled message (`at > soon`): wakes none. Advance `frontier`
    // past `s2` (`s.frontier == local.fields.next`) before testing retries so
    // `after.due` comes solely from `next_available_at() <= st.now`.
    let n = woken(&e, 3, async {
        op(&e, send_op(vec![scheduled("s2", c + 120_000)]))
            .await
            .unwrap();
    })
    .await;
    assert_eq!(n, 0, "later scheduled message wakes none");
    assert_eq!(next_due(&e).await, Some(soon), "frontier past s2");

    // Retry both deliveries with `delay_ms = 0` (`due == c`, `room > 0`):
    // wakes 2 (`count == 2`, whereas `if false` sets `after.due = false` and
    // wakes only 1 via `sooner`; `deliveries.rs` `<= -> >` wakes 0).
    let retry_now = SettleKind::Retry { delay_ms: Some(0) };
    let n = woken(&e, 3, async {
        op(
            &e,
            settle(vec![
                (d[0].offset, d[0].lease_gen, retry_now),
                (d[1].offset, d[1].lease_gen, retry_now),
            ]),
        )
        .await
        .unwrap();
    })
    .await;
    assert_eq!(n, 2, "two immediate retries wake two claims");

    // Claim both retried messages, ack the first, and retry the second later
    // than `soon`: wakes none.
    let again = claim(&e, 2).await;
    assert_eq!(again.len(), 2);
    op(
        &e,
        settle(vec![(again[0].offset, again[0].lease_gen, SettleKind::Ack)]),
    )
    .await
    .unwrap();
    let retry_later = SettleKind::Retry {
        delay_ms: Some(120_000),
    };
    let n = woken(&e, 3, async {
        op(
            &e,
            settle(vec![(again[1].offset, again[1].lease_gen, retry_later)]),
        )
        .await
        .unwrap();
    })
    .await;
    assert_eq!(n, 0, "later retry wakes none");
}

/// Every cap checked by `CommitTransaction::nq_claimable` suppresses wakes on
/// its own: `max_open_deliveries` (`leased + retrying`), `max_failed_messages`,
/// and the shard's queue-state bound, whether leases or failures reach it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_capped_queue_wakes_no_claim_for_every_cap() {
    let mut cfg = QueueConfig {
        max_open_deliveries: 1_000,
        max_failed_messages: 1_000,
        ..QueueConfig::default()
    };
    cfg.group.max_in_flight = 1_000;

    // 1. `max_open_deliveries` alone: `999 + 1 == 1_000` (kills `+ -> *`, `+ -> -`, `>= -> >`).
    let (e, db, _c) = clocked("nq-wakes-cap-open", cfg.clone()).await;
    edit_state(&db, |s| {
        s.leased = 999;
        s.retrying = 1;
    })
    .await;
    let n = woken(&e, 1, async {
        op(&e, send_op(vec![msg("open")])).await.unwrap();
    })
    .await;
    assert_eq!(n, 0, "max_open_deliveries suppresses wakes");

    // 2. `max_failed_messages` alone.
    let (e, db, _c) = clocked("nq-wakes-cap-failed", cfg).await;
    edit_state(&db, |s| s.failed = 1_000).await;
    let n = woken(&e, 1, async {
        op(&e, send_op(vec![msg("failed")])).await.unwrap();
    })
    .await;
    assert_eq!(n, 0, "max_failed_messages suppresses wakes");

    // 3. The shard's bound alone, by two leases.
    let (e, _db, _c) = clocked("nq-wakes-cap-active", QueueConfig::default()).await;
    e.layout.queue_gauges.set_bound_for_tests(SMALL_BOUND);
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    assert_eq!(claim(&e, 2).await.len(), 2);
    let n = woken(&e, 1, async {
        op(&e, send_op(vec![msg("c")])).await.unwrap();
    })
    .await;
    assert_eq!(n, 0, "leases at the bound suppress wakes");

    // 4. The shard's bound alone, by one failed message.
    let (e, _db, _c) = clocked("nq-wakes-cap-failed-gauge", QueueConfig::default()).await;
    e.layout.queue_gauges.set_bound_for_tests(SMALL_BOUND);
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    let d = claim(&e, 1).await;
    op(
        &e,
        settle(vec![(d[0].offset, d[0].lease_gen, SettleKind::Fail)]),
    )
    .await
    .unwrap();
    assert_eq!(e.layout.queue_gauges.shard(), 296, "no lease left");
    let n = woken(&e, 1, async {
        op(&e, send_op(vec![msg("b")])).await.unwrap();
    })
    .await;
    assert_eq!(n, 0, "a failure at the bound suppresses wakes");

    // 5. At the bound, a due retry still wakes a claim so it can drain, and
    //    clearing the bound with an untaken lane page wakes a claim for it.
    let (e, _db, _c) = clocked("nq-wakes-bound-drain", QueueConfig::default()).await;
    e.layout.queue_gauges.set_bound_for_tests(SMALL_BOUND);
    op(&e, send_op(vec![msg("a"), msg("b"), msg("c")]))
        .await
        .unwrap();
    let d = claim(&e, 2).await;
    assert!(e.layout.queue_gauges.shard() >= SMALL_BOUND);
    let retry_now = SettleKind::Retry { delay_ms: Some(0) };
    let n = woken(&e, 1, async {
        op(&e, settle(vec![(d[0].offset, d[0].lease_gen, retry_now)]))
            .await
            .unwrap();
    })
    .await;
    assert_eq!(n, 1, "due retry at the bound wakes a claim");
    let r = claim(&e, 1).await;
    assert_eq!(r[0].offset, d[0].offset);
    let n = woken(&e, 1, async {
        op(
            &e,
            settle(vec![
                (r[0].offset, r[0].lease_gen, SettleKind::Ack),
                (d[1].offset, d[1].lease_gen, SettleKind::Ack),
            ]),
        )
        .await
        .unwrap();
    })
    .await;
    assert_eq!(n, 1, "clearing the bound with lane work wakes a claim");
}
