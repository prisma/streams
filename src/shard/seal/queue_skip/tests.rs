#![cfg(test)]
use std::sync::Arc;

use super::advance_reclaimed_over_skip_gaps;
use crate::native_queue::delivery::{Cause, DState, Delivery, encode_extended};
use crate::native_queue::intervals::{Interval, Released};
use crate::native_queue::keys;
use crate::native_queue::rows::{MessageFacts, StateRow};
use crate::native_queue::{NqOp, NqOut, QueueConfig, SendMessage, SettleItem, SettleKind};
use crate::shard::{ShardConfig, ShardEngine};
use crate::spill::directory::{DirEntry, KeySummary};
use crate::spill::object::ObjectId;

fn chunk(first: u64, last: u64) -> DirEntry {
    DirEntry {
        first,
        last,
        object: ObjectId {
            home: 0,
            epoch: 1,
            seq: 1,
        },
        chunk_off: 0,
        chunk_len: 64,
        page_count: 1,
        max_ts_ms: 1,
        anchors: Vec::new(),
        keys: KeySummary::Keys(Vec::new()),
    }
}

async fn engine_with_fault(
    name: &str,
) -> (
    Arc<ShardEngine>,
    Arc<slatedb::Db>,
    Arc<crate::dst::FaultStore>,
) {
    let store = crate::dst::FaultStore::uniform(
        Arc::new(object_store::memory::InMemory::new()),
        0x288,
        crate::dst::FaultPlan::CLEAN,
    );
    let db = Arc::new(
        crate::keyspace::db_builder(name, store.clone())
            .with_settings(slatedb::config::Settings {
                flush_interval: Some(std::time::Duration::from_secs(60)),
                ..Default::default()
            })
            .build()
            .await
            .unwrap(),
    );
    let cfg = ShardConfig {
        wal_group_commit: true,
        wal_flush_gap: std::time::Duration::from_millis(2),
        ..Default::default()
    };
    let engine = ShardEngine::start(
        name.to_owned(),
        db.clone(),
        store.clone(),
        cfg,
        None,
        Default::default(),
    );
    (engine, db, store)
}

async fn flush_wal(db: &slatedb::Db) {
    db.flush_with_options(slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::Wal,
    })
    .await
    .unwrap();
}

#[test]
fn advance_reclaimed_collapses_leading_interior_and_trailing_skip_gaps() {
    // Unsorted live input: [4, 4] listed before unreleased [3, 3].
    let live = [chunk(4, 4), chunk(3, 3)];
    let mut r = Released::new(0, &[Interval { first: 4, last: 4 }]);
    advance_reclaimed_over_skip_gaps(&live, &mut r);
    assert_eq!(r.reclaimed, 3);
    assert_eq!(r.intervals(), [Interval { first: 4, last: 4 }]);

    // Retiring [3, 3] now absorbs [4, 4] immediately.
    r.release(3, 3);
    advance_reclaimed_over_skip_gaps(&live, &mut r);
    assert_eq!(r.reclaimed, 5);
    assert!(r.intervals().is_empty());

    // Interior skip-sealed gap [1, 4) between [0, 0] and already-retired [4, 4].
    let live2 = [chunk(0, 0), chunk(4, 4)];
    let mut r2 = Released::new(0, &[Interval { first: 4, last: 4 }]);
    advance_reclaimed_over_skip_gaps(&live2, &mut r2);
    assert_eq!(r2.reclaimed, 0);
    r2.release(0, 0);
    advance_reclaimed_over_skip_gaps(&live2, &mut r2);
    assert_eq!(r2.reclaimed, 5);
    assert!(r2.intervals().is_empty());

    // Empty live set with no intervals is a no-op.
    let mut r3 = Released::new(0, &[]);
    advance_reclaimed_over_skip_gaps(&[], &mut r3);
    assert_eq!(r3.reclaimed, 0);
    assert!(r3.intervals().is_empty());
}

const H: [u8; 16] = [0x61; 16];
/// The deadline of the planted leases.
const DEADLINE: i64 = 1_000;

/// A live queue whose frontier stands at 10.
fn passed_ten() -> StateRow {
    let mut state = StateRow {
        cfg: QueueConfig::default(),
        project_id: Some(crate::shard::project("p")),
        frontier: 10,
        ..StateRow::default()
    };
    state.floors.leases = DEADLINE;
    state
}

fn delivery(state: DState) -> Delivery {
    let facts = MessageFacts {
        enqueued_at: 1,
        available_at: 1,
        bytes: 64,
    };
    Delivery {
        state,
        ..Delivery::first(&facts, &QueueConfig::default())
    }
}

type Rows = Vec<(Vec<u8>, Vec<u8>)>;

/// The rows a message in each state keeps, planted at `id`, and the queue's
/// count of them.
fn leased(id: u64) -> (Rows, fn(&mut StateRow)) {
    let lease = delivery(DState::Leased { extended: false }).encode();
    let key = keys::by_time(&H, keys::LEASES, DEADLINE, id);
    (vec![(key, lease)], |s| s.leased += 1)
}

fn extended(id: u64) -> (Rows, fn(&mut StateRow)) {
    let (mut rows, count) = leased(id);
    let key = keys::by_offset(&H, keys::DELIVERY, id);
    rows.push((key, encode_extended(1, DEADLINE)));
    (rows, count)
}

fn retrying(id: u64) -> (Rows, fn(&mut StateRow)) {
    let row = delivery(DState::Retrying { due_at: 5 }).encode();
    let key = keys::by_offset(&H, keys::DELIVERY, id);
    (vec![(key, row)], |s| s.retrying += 1)
}

fn failed(id: u64) -> (Rows, fn(&mut StateRow)) {
    let row = delivery(DState::Failed {
        failed_at: 5,
        expires_at: 6,
        cause: Cause::Explicit,
    });
    let key = keys::by_offset(&H, keys::DELIVERY, id);
    (vec![(key, row.encode())], |s| s.failed += 1)
}

fn scheduled(id: u64) -> (Rows, fn(&mut StateRow)) {
    let key = keys::by_offset(&H, keys::SCHEDULED_AT, id);
    (vec![(key, 5i64.to_le_bytes().to_vec())], |s| {
        s.scheduled += 1
    })
}

/// The prefixes `[from, upto)` resolves to with `rows` planted beside
/// `state`, durable.
async fn prefixes(
    name: &str,
    state: &StateRow,
    rows: &[(Vec<u8>, Vec<u8>)],
    spans: &[(u64, u64)],
) -> Vec<u64> {
    let (engine, db, _store) = engine_with_fault(name).await;
    let mut batch = slatedb::WriteBatch::new();
    batch.put(keys::state(&H), state.encode());
    for (key, value) in rows {
        batch.put(key, value);
    }
    db.write_with_options(batch, &Default::default())
        .await
        .unwrap();
    flush_wal(&db).await;
    let mut out = Vec::new();
    for (from, upto) in spans {
        out.push(
            engine
                .resolved_queue_prefix(&H, *from, *upto)
                .await
                .unwrap(),
        );
    }
    engine.begin_close();
    out
}

/// A message keeps its page while it is leased, by its first deadline or an
/// extended one, waits for a retry or has failed, and while a scheduled one
/// waits for its time: the resolved prefix ends at the first such offset, and
/// at the frontier when there is none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_resolved_prefix_ends_at_the_first_reference_of_any_kind() {
    let spans = [(0, 10), (0, 12), (5, 10), (6, 10), (0, 5), (0, 0), (10, 12)];
    let none = prefixes("queue-skip-none", &passed_ten(), &[], &spans).await;
    assert_eq!(none, [10, 10, 10, 10, 5, 0, 10]);
    for (kind, plant) in [
        ("leased", leased as fn(u64) -> (Rows, fn(&mut StateRow))),
        ("extended", extended),
        ("retrying", retrying),
        ("failed", failed),
        ("scheduled", scheduled),
    ] {
        let (rows, count) = plant(5);
        let mut state = passed_ten();
        count(&mut state);
        let name = format!("queue-skip-{kind}");
        let held = prefixes(&name, &state, &rows, &spans).await;
        assert_eq!(held, [5, 5, 5, 10, 5, 0, 10], "{kind}");
    }
    // One of each: the lowest counts, whichever it is.
    for (order, first) in [
        ([2, 4, 6], "lease"),
        ([4, 2, 6], "retry"),
        ([6, 4, 2], "scheduled"),
    ] {
        let mut state = passed_ten();
        let planted = [leased(order[0]), retrying(order[1]), scheduled(order[2])];
        planted.iter().for_each(|(_, count)| count(&mut state));
        let rows: Rows = planted.into_iter().flat_map(|(rows, _)| rows).collect();
        let name = format!("queue-skip-lowest-{first}");
        let held = prefixes(&name, &state, &rows, &[(0, 10)]).await;
        assert_eq!(held, [2], "{first}");
    }
}

/// The lease of a message the stream does not hold keeps no page of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_message_that_rides_in_its_queue_row_holds_no_offset() {
    let (rows, count) = leased(keys::INLINE_BIT + 5);
    let mut state = passed_ten();
    count(&mut state);
    let held = prefixes("queue-skip-inline", &state, &rows, &[(0, 10)]).await;
    assert_eq!(held, [10]);
}

/// A queue with no state row, one being deleted and one with a row that does
/// not decode skip nothing: their pages are uploaded as any stream's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_resolved_prefix_fails_closed() {
    let (engine, db, _store) = engine_with_fault("queue-skip-absent").await;
    assert_eq!(engine.resolved_queue_prefix(&H, 0, 2).await.unwrap(), 0);
    db.put(keys::state(&H), b"bad").await.unwrap();
    flush_wal(&db).await;
    assert_eq!(engine.resolved_queue_prefix(&H, 0, 2).await.unwrap(), 0);
    engine.begin_close();
    let deleting = StateRow {
        deleting: true,
        ..passed_ten()
    };
    assert_eq!(
        prefixes("queue-skip-deleting", &deleting, &[], &[(0, 9)]).await,
        [0]
    );
    let long = |mut key: Vec<u8>| {
        key.push(1);
        key
    };
    let lease = |id| keys::by_time(&H, keys::LEASES, DEADLINE, id);
    let id = |fam| keys::by_offset(&H, fam, 5);
    let mut counted = passed_ten();
    (counted.leased, counted.retrying, counted.scheduled) = (1, 1, 1);
    for (what, row) in [
        ("lease", (lease(5), b"bad".to_vec())),
        ("lease-key", (long(lease(5)), leased(5).0[0].1.clone())),
        (
            "delivery-key",
            (long(id(keys::DELIVERY)), retrying(5).0[0].1.clone()),
        ),
        ("scheduled-key", (long(id(keys::SCHEDULED_AT)), Vec::new())),
    ] {
        let name = format!("queue-skip-corrupt-{what}");
        let row = [row];
        assert_eq!(
            prefixes(&name, &counted, &row, &[(0, 9)]).await,
            [0],
            "{what}"
        );
        // Counted at zero, no row of the kind is read, whatever is there.
        let name = format!("queue-skip-uncounted-{what}");
        assert_eq!(
            prefixes(&name, &passed_ten(), &row, &[(0, 9)]).await,
            [9],
            "{what}"
        );
    }
}

/// The queue's frontier as memory holds it.
async fn frontier(db: &slatedb::Db) -> u64 {
    let raw = db.get(keys::state(&H)).await.unwrap().unwrap();
    StateRow::decode(&raw).unwrap().frontier
}

/// The frontier is the durable one: a move of it only memory holds lets
/// nothing go. A reference is as the log has it, in memory too, since what the
/// seal then commits comes after the batch that ended it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_resolved_prefix_waits_for_a_durable_frontier() {
    use crate::dst::{ObjClass, StoreOp};
    let (engine, db, store) = engine_with_fault("queue-skip-remote").await;
    let create = NqOp::Create {
        cfg: QueueConfig::default(),
        project: crate::shard::project("p"),
    };
    engine.submit_native_queue(H, create).await.unwrap();
    let message = |body| SendMessage {
        envelope: bytes::Bytes::from_static(body),
        dedup_tag: None,
        deliver_at: None,
    };
    let send = NqOp::Send {
        messages: vec![message(b"m0"), message(b"m1")],
        subkey: [0x22; 32],
        key_version: 0,
    };
    engine.submit_native_queue(H, send).await.unwrap();
    let claim = || NqOp::Claim {
        settle: Vec::new(),
        max: 1,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: Vec::new(),
    };
    let NqOut::Claimed { deliveries, .. } = engine.submit_native_queue(H, claim()).await.unwrap()
    else {
        panic!("claim returns delivery");
    };
    assert_eq!(engine.resolved_queue_prefix(&H, 0, 2).await.unwrap(), 0);
    let _hold = store.hold_class(StoreOp::Put, ObjClass::Wal, 16);
    let ack = NqOp::Settle {
        items: vec![SettleItem {
            token: deliveries[0].token(),
            kind: SettleKind::Ack,
            code: None,
        }],
    };
    let settled = engine.submit_native_queue(H, ack);
    let taken = engine.submit_native_queue(H, claim());
    let check = async {
        while frontier(&db).await < 2 {
            tokio::task::yield_now().await;
        }
        let prefix = engine.resolved_queue_prefix(&H, 0, 2).await.unwrap();
        assert_eq!(prefix, 1, "0 has ended; 1 was passed in memory only");
        store.release_hold();
    };
    let (settled, taken, ()) = futures_util::future::join3(settled, taken, check).await;
    settled.unwrap();
    taken.unwrap();
    assert_eq!(engine.resolved_queue_prefix(&H, 0, 2).await.unwrap(), 1);
    engine.begin_close();
}
