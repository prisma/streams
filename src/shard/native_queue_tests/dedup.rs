//! Dedup (docs/QUEUES-DESIGN.md §8.4) on a queue whose clock the test sets:
//! a key blocks its duplicates for exactly the queue's window, costs one row
//! that no sweep deletes, and gives its place in the queue's budget back as
//! the window's sixteenths pass.
#![cfg(test)]
use super::{HASH, claim, clocked, msg, op, roster, send_op, set_clock, settle, state, swept};
use crate::native_queue::{DAY_MS, NqOut, NqRefusal, QueueConfig, SendMessage, SettleKind, keys};
use crate::shard::ShardEngine;
use crate::shard::layout::queue_gauges::W_DEDUP;

/// A sixteenth of the default window, a day.
const SIXTEENTH: i64 = DAY_MS / 16;

fn keyed(tag: u8) -> SendMessage {
    SendMessage {
        dedup_tag: Some([tag; 16]),
        ..msg("m")
    }
}

/// A budget of `max` keys.
fn budget(max: u64) -> QueueConfig {
    QueueConfig {
        max_dedup_entries: max,
        ..QueueConfig::default()
    }
}

/// Sends one message a tag: each offset, and whether it is a duplicate's.
async fn send(e: &ShardEngine, tags: &[u8]) -> Result<Vec<(u64, bool)>, NqRefusal> {
    let messages = tags.iter().map(|tag| keyed(*tag)).collect();
    match op(e, send_op(messages)).await? {
        NqOut::Sent(sent) => Ok(sent.iter().map(|s| (s.offset, s.duplicate)).collect()),
        other => panic!("a send answered {other:?}"),
    }
}

/// A duplicate is answered with the first message's offset and takes no room; a
/// message past the queue's own cap is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_duplicate_dedup_key_returns_the_original_and_the_budget_refuses_past_it() {
    let cfg = QueueConfig {
        max_queued_messages: Some(2),
        ..QueueConfig::default()
    };
    let (e, _db, _c) = clocked("nq-dedup", cfg).await;
    assert_eq!(send(&e, &[5]).await, Ok(vec![(0, false)]));
    assert_eq!(send(&e, &[5]).await, Ok(vec![(0, true)]));
    assert_eq!(send(&e, &[6]).await, Ok(vec![(1, false)]));
    assert_eq!(send(&e, &[7]).await, Err(NqRefusal::QueueFull));
}

/// The families of the queue's rows, in key order.
async fn families(db: &slatedb::Db) -> Vec<u8> {
    let prefix = crate::keyspace::queue_row(&HASH, 0);
    let mut rows = db.scan_prefix(&prefix[..], ..).await.unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        out.push(row.key[keys::FAMILY_AT]);
    }
    out
}

/// A key's one row says until when it blocks, and the store drops it then: no
/// second row indexes it, and the clock alone lets the key be sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_dedup_key_costs_one_row_and_blocks_duplicates_for_its_window_exactly() {
    let (e, db, c) = clocked("nq-dedup-row", QueueConfig::default()).await;
    assert_eq!(send(&e, &[1]).await, Ok(vec![(0, false)]));
    assert_eq!(families(&db).await, [keys::STATE, keys::DEDUP]);
    let row = db.get_key_value(keys::dedup(&HASH, &[1; 16])).await;
    let row = row.unwrap().expect("the key's row");
    assert_eq!(row.expire_ts, Some(c + DAY_MS), "the store's own deadline");
    set_clock(&db, c + DAY_MS - 1).await;
    assert_eq!(send(&e, &[1]).await, Ok(vec![(0, true)]));
    set_clock(&db, c + DAY_MS).await;
    assert_eq!(send(&e, &[1]).await, Ok(vec![(1, false)]));
}

/// A queue at its budget takes a fresh key again once a counted sixteenth has
/// left the window, with no sweep between: each key counts from its send until
/// the window's sixteenth it was sent in is sixteen behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_dedup_budget_comes_back_as_the_windows_sixteenths_pass() {
    let (e, db, c) = clocked("nq-dedup-ring", budget(3)).await;
    // The queue's clock at the start of a sixteenth.
    let c = (c / SIXTEENTH + 1) * SIXTEENTH;
    set_clock(&db, c).await;
    send(&e, &[1, 2]).await.unwrap();
    set_clock(&db, c + 15 * SIXTEENTH).await;
    send(&e, &[3]).await.unwrap();
    set_clock(&db, c + 16 * SIXTEENTH - 1).await;
    assert_eq!(send(&e, &[4]).await, Err(NqRefusal::DedupFull));
    assert_eq!(send(&e, &[1]).await, Ok(vec![(0, true)]), "a duplicate");
    set_clock(&db, c + 16 * SIXTEENTH).await;
    assert_eq!(send(&e, &[4, 5]).await, Ok(vec![(3, false), (4, false)]));
    assert_eq!(
        send(&e, &[6]).await,
        Err(NqRefusal::DedupFull),
        "three again"
    );
    set_clock(&db, c + 200 * SIXTEENTH).await;
    send(&e, &[7, 8, 9]).await.unwrap();
}

/// An idle queue's keys leave the shard's gauge with one sweep, when the
/// last of them has stopped counting; until then they keep the queue on the
/// roster, and a queue without keys is not on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_idle_queues_keys_leave_the_shards_gauge_in_one_sweep_at_their_windows_end() {
    let (e, db, c) = clocked("nq-dedup-idle", QueueConfig::default()).await;
    let c = (c / SIXTEENTH + 1) * SIXTEENTH;
    set_clock(&db, c + 5).await;
    send(&e, &[1, 2]).await.unwrap();
    let d = claim(&e, 2).await;
    let acks = d.iter().map(|d| (d.offset, d.lease_gen, SettleKind::Ack));
    op(&e, settle(acks.collect())).await.unwrap();
    assert_eq!(swept(&e).await.0, Some(c + DAY_MS));
    assert_eq!(roster(&db).await, Some(c + DAY_MS));
    let gauge = |e: &ShardEngine| e.layout.queue_gauges.shard();
    set_clock(&db, c + DAY_MS - 1).await;
    assert_eq!(swept(&e).await.0, Some(c + DAY_MS), "a millisecond early");
    assert_eq!(gauge(&e), 2 * W_DEDUP);
    set_clock(&db, c + DAY_MS).await;
    assert_eq!(swept(&e).await.0, None, "nothing pending");
    let s = state(&db).await;
    assert_eq!((s.dedup.live(), gauge(&e), s.clock), (0, 0, c + DAY_MS));
    assert_eq!(roster(&db).await, None);
}

/// A send that is refused still forgets the keys that are over, and the state
/// row says so with the gauges it moved: what the two hold never parts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_refused_send_that_forgets_keys_writes_the_count_its_gauges_follow() {
    let (e, db, c) = clocked("nq-dedup-refused", budget(1)).await;
    let c = (c / SIXTEENTH + 1) * SIXTEENTH;
    set_clock(&db, c).await;
    send(&e, &[1]).await.unwrap();
    set_clock(&db, c + DAY_MS).await;
    assert_eq!(send(&e, &[2, 3]).await, Err(NqRefusal::DedupFull));
    let s = state(&db).await;
    let gauge = e.layout.queue_gauges.shard();
    assert_eq!((s.dedup.live(), gauge), (0, 0));
}

/// Regression test for `Q-6`: duplicate `dedupKey`s within a single send batch
/// must enqueue only the first occurrence, return `duplicate: true` with that
/// first offset for later duplicates, and charge `DedupRing` and `'N'` gauges
/// once per unique key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn intra_batch_duplicate_dedup_keys_enqueue_once_and_charge_one_slot() {
    let cfg = QueueConfig {
        max_queued_messages: Some(2),
        max_dedup_entries: 2,
        ..QueueConfig::default()
    };
    let (e, db, _c) = clocked("nq-dedup-intrabatch", cfg).await;
    assert_eq!(
        send(&e, &[1, 1, 2, 1]).await,
        Ok(vec![(0, false), (0, true), (1, false), (0, true)]),
        "intra-batch duplicate keys must resolve to the first occurrence's offset"
    );
    let s = state(&db).await;
    assert_eq!(
        (
            s.queued_messages,
            s.dedup.live(),
            s.counters.duplicates,
            e.layout.queue_gauges.shard()
        ),
        (2, 2, 2, 2 * W_DEDUP)
    );
    assert_eq!(
        send(&e, &[1]).await,
        Ok(vec![(0, true)]),
        "subsequent batch must also deduplicate to the first offset"
    );
    assert_eq!(state(&db).await.counters.duplicates, 3);
}

/// Regression test for `Q-8B` (send path): (1) forgetting expired dedup keys
/// must flush `'N'` gauges before `nq_limited` checks the shard bound; and
/// (2) a refused mixed batch containing a stored duplicate must not durably
/// increment `counters.duplicates`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn refused_send_flushes_forgotten_dedup_before_bound_check_and_does_not_count_duplicates() {
    let (e, db, c) = clocked("nq-q8b-send", QueueConfig::default()).await;
    let c = (c / SIXTEENTH + 1) * SIXTEENTH;
    set_clock(&db, c).await;
    // Second queue in the same container holding 1 dedup key so Q1 stays at
    // or above its container share (`2 * W_DEDUP >= 4 * W_DEDUP / 2`) unless
    // forgetting Q1's expired key flushes `'N'` before `nq_limited`.
    let q2 = [0x99u8; 16];
    e.submit_native_queue(
        q2,
        crate::native_queue::NqOp::Create {
            cfg: QueueConfig::default(),
            project: crate::tenant::ProjectId::new("proj-test").unwrap(),
        },
    )
    .await
    .unwrap();
    e.submit_native_queue(q2, send_op(vec![keyed(99)]))
        .await
        .unwrap();
    // Q1: key 1 at `c`, keys 2 and 3 at `c + DAY_MS / 2` -> Q1 = 3 * W_DEDUP,
    // Q2 = 1 * W_DEDUP, shard = 4 * W_DEDUP == bound.
    assert_eq!(send(&e, &[1]).await, Ok(vec![(0, false)]));
    set_clock(&db, c + DAY_MS / 2).await;
    assert_eq!(send(&e, &[2, 3]).await, Ok(vec![(1, false), (2, false)]));
    e.layout.queue_gauges.set_bound_for_tests(4 * W_DEDUP);
    assert_eq!(e.layout.queue_gauges.shard(), 4 * W_DEDUP);

    // Key 1 has expired: forgetting it drops the shard gauge from 4 * W_DEDUP
    // to 3 * W_DEDUP (< bound) before `nq_limited`, so key 4 must succeed.
    set_clock(&db, c + DAY_MS).await;
    assert_eq!(
        send(&e, &[4]).await,
        Ok(vec![(3, false)]),
        "Q-8B: expired dedup keys must release gauge bytes before nq_limited"
    );

    // Mixed batch [stored dup(4), invalid deliverAt beyond retention]: refused
    // whole and must not increment counters.duplicates.
    let too_far = SendMessage {
        deliver_at: Some(c + DAY_MS + QueueConfig::default().retention_ms + 60_000),
        ..msg("far")
    };
    assert_eq!(
        op(&e, send_op(vec![keyed(4), too_far])).await.err(),
        Some(NqRefusal::DeliverAtBeyondRetention)
    );
    assert_eq!(
        state(&db).await.counters.duplicates,
        0,
        "Q-8B: refused batch must not persist counters.duplicates"
    );
}

/// Regression test for ASTRA-10: lowering `maxQueuedMessages` or
/// `maxQueuedBytes` below current occupancy via `Update` must not break
/// idempotent dedup replays (`duplicate: true`, `ops: 0`), while a batch
/// carrying any fresh message must still be refused `QueueFull`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn lowering_queue_capacity_still_answers_duplicate_for_dedup_replay() {
    let (e, _db, _c) = clocked("nq-astra10-dedup-cap", QueueConfig::default()).await;
    assert_eq!(send(&e, &[1, 2]).await, Ok(vec![(0, false), (1, false)]));

    let mut patch = serde_json::Map::new();
    patch.insert("maxQueuedBytes".into(), serde_json::Value::from(1u64));
    patch.insert("maxQueuedMessages".into(), serde_json::Value::from(1u64));
    op(&e, crate::native_queue::NqOp::Update { patch })
        .await
        .unwrap();

    assert_eq!(
        send(&e, &[1]).await,
        Ok(vec![(0, true)]),
        "ASTRA-10: duplicate-only replay must succeed even above lowered caps"
    );
    assert_eq!(
        send(&e, &[1, 3]).await,
        Err(NqRefusal::QueueFull),
        "mixed batch with a fresh message must still be refused QueueFull"
    );
}
