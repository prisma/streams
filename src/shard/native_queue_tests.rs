//! Native queue engine (docs/QUEUES-DESIGN.md §5-§8) through the real
//! committer over an in-memory store: every assertion reads the replies and
//! the stored rows the operations left.
#![cfg(test)]
use super::*;
use crate::native_queue::delivery::{Delivery, DeliveryRow};
use crate::native_queue::rows::StateRow;
use crate::native_queue::{
    NqOp, NqOut, NqRefusal, QueueConfig, SendMessage, SettleItem, SettleKind, SettleOutcome, Token,
    keys,
};

mod admin;
mod avail;
mod budgets;
mod caps;
mod cold;
mod compaction;
mod dedup;
mod ended_ops;
mod floors;
mod hints;
mod inline;
mod interleave;
mod reads;
mod roster;
mod sealed;
mod slices;
mod sweeps;
mod trim;
mod unlease;
mod views;
mod wakes;

const HASH: [u8; 16] = [9; 16];
/// The project the tests' queues belong to.
const PROJECT: &str = "proj-test";
/// How long a test waits for a committer reply: one that never comes fails
/// the test instead of hanging it.
const REPLY_WITHIN: std::time::Duration = std::time::Duration::from_secs(10);

fn owner() -> crate::tenant::ProjectId {
    project(PROJECT)
}

/// The engine and its database.
async fn engine(name: &str) -> (Arc<ShardEngine>, Arc<Db>) {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let db = Arc::new(
        crate::keyspace::db_builder(name, store.clone())
            .build()
            .await
            .unwrap(),
    );
    let engine = ShardEngine::start(
        name.to_owned(),
        db.clone(),
        store,
        ShardConfig::default(),
        None,
        Default::default(),
    );
    (engine, db)
}

/// Every open lease, by its message's id: its delivery as its row has it.
async fn leases(db: &Db) -> std::collections::BTreeMap<u64, Delivery> {
    let prefix = keys::family(&HASH, keys::LEASES);
    let mut rows = db.scan_prefix(&prefix[..], ..).await.unwrap();
    let mut out = std::collections::BTreeMap::new();
    while let Some(row) = rows.next().await.unwrap() {
        let (deadline, id) = keys::decode_time_key(prefix.len(), &row.key).unwrap();
        out.insert(id, Delivery::decode_lease(deadline, &row.value).unwrap());
    }
    out
}

/// The message's delivery as its row has it: a lease's, or the one nobody
/// holds.
async fn delivery(db: &Db, id: u64) -> Option<Delivery> {
    let lease = leases(db).await.remove(&id);
    let raw = db.get(keys::by_offset(&HASH, keys::DELIVERY, id)).await;
    match raw.unwrap().map(|raw| DeliveryRow::decode(&raw).unwrap()) {
        Some(DeliveryRow::Unleased(d)) => {
            assert_eq!(lease, None, "a delivery is leased or it is not");
            Some(d)
        }
        _ => lease,
    }
}

/// A client's token carries the deadline its lease was given. The tests name a
/// lease by its message and generation alone (`settle`); this finds the rest
/// where a lease that was never extended has it.
async fn tokens(e: &ShardEngine, items: &mut [SettleItem]) {
    let open = leases(&e.db).await;
    for token in items.iter_mut().map(|item| &mut item.token) {
        let lease = open
            .get(&token.offset)
            .filter(|_| token.initial_deadline == 0);
        if let Some(lease) = lease.filter(|lease| lease.lease_gen == token.lease_gen) {
            token.initial_deadline = lease.lease_deadline;
        }
    }
}

async fn op(e: &ShardEngine, mut op: NqOp) -> Result<NqOut, NqRefusal> {
    if let NqOp::Settle { items } | NqOp::Claim { settle: items, .. } = &mut op {
        tokens(e, items).await;
    }
    tokio::time::timeout(REPLY_WITHIN, e.submit_native_queue(HASH, op))
        .await
        .expect("the committer never answered")
}

/// A created queue whose clock is pinned a day ahead of the wall clock:
/// every later operation runs at exactly the clock the test sets, and the
/// roster-driven sweeper, which reads the wall clock, never finds it due.
/// Returns the engine, its database and the clock.
async fn clocked(name: &str, cfg: QueueConfig) -> (Arc<ShardEngine>, Arc<Db>, i64) {
    let (e, db) = engine(name).await;
    create(&e, cfg).await;
    let c = now_ms() + crate::native_queue::DAY_MS;
    set_clock(&db, c).await;
    (e, db, c)
}

/// Rewrite the stored state row; the next operation loads it.
async fn edit_state(db: &Db, edit: impl FnOnce(&mut StateRow)) {
    let mut s = state(db).await;
    edit(&mut s);
    db.put(keys::state(&HASH), s.encode()).await.unwrap();
}

async fn set_clock(db: &Db, at: i64) {
    edit_state(db, |s| s.clock = at).await;
}

/// The queue's roster deadline, if it is on the roster.
async fn roster(db: &Db) -> Option<i64> {
    keys::rostered(db, &HASH).await
}

/// A sweep's next deadline and wake-up.
async fn swept(e: &ShardEngine) -> (Option<i64>, Option<crate::native_queue::WakeRequest>) {
    match op(
        e,
        NqOp::Sweep {
            prepared: Vec::new(),
        },
    )
    .await
    .unwrap()
    {
        NqOut::Swept {
            next_deadline,
            wake,
            ..
        } => (next_deadline, wake),
        other => panic!("sweep answered {other:?}"),
    }
}

fn msg(body: &str) -> SendMessage {
    SendMessage {
        envelope: bytes::Bytes::from(body.to_owned()),
        deliver_at: None,
        dedup_tag: None,
    }
}

fn send_op(msgs: Vec<SendMessage>) -> NqOp {
    NqOp::Send {
        messages: msgs,
        subkey: [3; 32],
        key_version: 1,
    }
}

/// An operation that changes nothing: creating the queue that is there.
async fn touch(e: &ShardEngine, cfg: QueueConfig) {
    let project = owner();
    let out = op(e, NqOp::Create { cfg, project }).await.unwrap();
    assert!(matches!(out, NqOut::Config { created: false, .. }));
}

async fn create(e: &ShardEngine, cfg: QueueConfig) {
    let out = op(
        e,
        NqOp::Create {
            cfg,
            project: owner(),
        },
    )
    .await
    .unwrap();
    assert!(matches!(out, NqOut::Config { created: true, .. }));
}

/// The id the queue's next small scheduled message takes; each after it takes
/// the next one.
async fn next_inline(db: &Db) -> u64 {
    keys::INLINE_BIT + state(db).await.next_inline_id
}

/// The stored length of the page at `offset` in the queue's stream: what
/// the queued gauges and a claim's byte limit count (S3b-DESIGN §14.3).
fn stored(e: &ShardEngine, offset: u64) -> u64 {
    e.unsealed_page_for_tests(&HASH, offset)
        .expect("a page")
        .len() as u64
}

async fn state(db: &Db) -> StateRow {
    StateRow::decode(&db.get(keys::state(&HASH)).await.unwrap().unwrap()).unwrap()
}

fn claim_op(max: usize) -> NqOp {
    NqOp::Claim {
        settle: Vec::new(),
        max,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: Vec::new(),
    }
}

async fn claim(e: &ShardEngine, max: usize) -> Vec<crate::native_queue::DeliveryView> {
    match op(e, claim_op(max)).await.unwrap() {
        NqOut::Claimed { deliveries, .. } => deliveries,
        other => panic!("claim answered {other:?}"),
    }
}

/// The queue's failed deliveries, as its failed view lists the first ten.
async fn failed(e: &ShardEngine) -> Vec<crate::native_queue::DeliveryView> {
    let view = e.queue_snapshot(HASH).await.unwrap();
    view.failed(None, 10).await.unwrap().0
}

fn settle(items: Vec<(u64, u32, SettleKind)>) -> NqOp {
    NqOp::Settle {
        items: items
            .into_iter()
            .map(|(offset, lease_gen, kind)| SettleItem {
                token: Token {
                    offset,
                    lease_gen,
                    initial_deadline: 0,
                },
                kind,
                code: None,
            })
            .collect(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sent_message_is_claimed_acked_and_its_rows_and_page_are_deleted() {
    let (e, db) = engine("nq-ack").await;
    create(&e, QueueConfig::default()).await;
    let NqOut::Sent(sent) = op(&e, send_op(vec![msg("a"), msg("b"), msg("c")]))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        sent.iter().map(|s| s.offset).collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    let got = claim(&e, 2).await;
    assert_eq!(
        got.iter()
            .map(|d| (d.offset, d.attempt, d.lease_gen))
            .collect::<Vec<_>>(),
        vec![(0, 1, 1), (1, 1, 1)]
    );
    let NqOut::Settled { results: r, .. } = op(
        &e,
        settle(vec![
            (0, 1, SettleKind::Ack),
            (1, 1, SettleKind::Retry { delay_ms: Some(0) }),
        ]),
    )
    .await
    .unwrap() else {
        panic!()
    };
    assert!(r.iter().all(|r| r.outcome == SettleOutcome::Ok));
    // The acked message's rows are gone; every page stays in the queue's
    // stream until its chunk is retired (S3b-DESIGN §7.3).
    assert!(e.unsealed_page_for_tests(&HASH, 0).is_some());
    assert_eq!(delivery(&db, 0).await, None);
    assert!(e.unsealed_page_for_tests(&HASH, 2).is_some());
    // The retried message comes back with its second attempt, beside the third.
    let again = claim(&e, 10).await;
    let mut seen: Vec<_> = again.iter().map(|d| (d.offset, d.attempt)).collect();
    seen.sort_unstable();
    assert_eq!(seen, vec![(1, 2), (2, 1)]);
    // A replay of the first settle is stale and changes nothing.
    let NqOut::Settled { results: r, .. } = op(
        &e,
        settle(vec![(0, 1, SettleKind::Ack), (1, 1, SettleKind::Ack)]),
    )
    .await
    .unwrap() else {
        panic!()
    };
    assert!(r.iter().all(|r| r.outcome == SettleOutcome::Stale));
    let s = state(&db).await;
    assert_eq!(
        (
            s.queued_messages,
            s.leased,
            s.counters.acked,
            s.counters.stale
        ),
        (2, 2, 1, 2)
    );
}

/// The queue's stored tail and whether the unsealed index names it.
async fn tail_and_index(db: &Db) -> (crate::shard::TailFields, bool) {
    let raw = db.get(tail_key(&HASH)).await.unwrap();
    let tail = decode_tail_for_tests(&raw.expect("a queue's tail is its stream's")).unwrap();
    assert!(tail.is_queue, "marked as a queue's");
    let indexed = db
        .get(crate::shard::open_index::unsealed_key(&HASH))
        .await
        .unwrap()
        .is_some();
    (tail, indexed)
}

/// A queue's messages are its stream's pages (S3b part 2): its tail holds
/// them unsealed, its pending row stores them and the unsealed index names
/// it, exactly until a seal takes them; then they are the stream's sealed
/// chunks, with no billing row and no usage final for the queue (F12). A
/// delete takes the unsealed rest with the pending row. This replaces the
/// part 1 tripwire that every queue writer left the tail sealed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_queue_tail_holds_its_unsealed_pages_and_the_index_names_it_until_its_seal() {
    let (e, db) = engine("nq-tail").await;
    create(&e, QueueConfig::default()).await;
    assert!(
        db.get(crate::shard::open_index::unsealed_key(&HASH))
            .await
            .unwrap()
            .is_none(),
        "after the create"
    );
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    let bytes = stored(&e, 0) + stored(&e, 1);
    let (tail, indexed) = tail_and_index(&db).await;
    assert_eq!(
        (tail.next, tail.absorbed, tail.unabsorbed_bytes, indexed),
        (2, 0, bytes, true),
        "after a send: two unsealed pages"
    );
    assert!(
        e.layout.unsealed().iter().any(|h| h.hash == HASH),
        "held for the sealer"
    );
    e.seal_once(super::seal::Trigger::Requested).await.unwrap();
    let (tail, indexed) = tail_and_index(&db).await;
    assert_eq!(
        (tail.next, tail.absorbed, tail.unabsorbed_bytes, indexed),
        (2, 2, 0, false),
        "after the seal: every page in a chunk"
    );
    let pending = db.get(crate::spill::pending::pending_key(&HASH)).await;
    assert!(pending.unwrap().is_none(), "sealed away");
    op(&e, send_op(vec![msg("c")])).await.unwrap();
    assert!(tail_and_index(&db).await.1, "a send after the seal");
    op(&e, NqOp::BeginDelete).await.unwrap();
    let mut done = false;
    for _ in 0..100 {
        if matches!(
            op(&e, del_step(2)).await.unwrap(),
            NqOut::DeleteStepped { remaining: false }
        ) {
            done = true;
            break;
        }
    }
    assert!(done, "delete never finished");
    let (tail, indexed) = tail_and_index(&db).await;
    assert_eq!(
        (tail.next, tail.absorbed, tail.unabsorbed_bytes, indexed),
        (3, 3, 0, false),
        "after the delete's last step"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_empty_claim_writes_nothing() {
    let (e, db) = engine("nq-empty").await;
    create(&e, QueueConfig::default()).await;
    let before = db.get(keys::state(&HASH)).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    assert!(claim(&e, 10).await.is_empty());
    assert_eq!(db.get(keys::state(&HASH)).await.unwrap(), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn exhausted_attempts_fail_keylessly_and_redrive_starts_a_new_cycle() {
    let (e, db) = engine("nq-fail").await;
    let mut cfg = QueueConfig::default();
    cfg.group.max_attempts = 2;
    create(&e, cfg).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    for lg in [1u32, 3] {
        let d = claim(&e, 1).await;
        assert_eq!(d[0].lease_gen, lg);
        op(
            &e,
            settle(vec![(0, lg, SettleKind::Retry { delay_ms: Some(0) })]),
        )
        .await
        .unwrap();
    }
    let items = failed(&e).await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].failure.as_ref().unwrap().cause, "exhausted");
    assert_eq!(
        state(&db).await.queued_messages,
        0,
        "a failed message leaves the admission budget"
    );
    let NqOut::Redriven { redriven, .. } = op(
        &e,
        NqOp::Redrive {
            offsets: vec![0],
            all: false,
            limit: 0,
        },
    )
    .await
    .unwrap() else {
        panic!()
    };
    assert_eq!(redriven, 1);
    let d = claim(&e, 1).await;
    assert_eq!((d[0].offset, d[0].cycle, d[0].attempt), (0, 2, 1));
    op(&e, settle(vec![(0, d[0].lease_gen, SettleKind::Ack)]))
        .await
        .unwrap();
    let s = state(&db).await;
    assert_eq!(
        (s.failed, s.queued_messages, s.counters.redriven),
        (0, 0, 1)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_expired_lease_is_moved_by_the_sweep_and_a_late_extend_is_refused() {
    let (e, db) = engine("nq-lease").await;
    create(&e, QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    let d = match op(
        &e,
        NqOp::Claim {
            settle: Vec::new(),
            max: 1,
            max_bytes: 1 << 20,
            lease_ms: Some(1_000),
            prepared: Vec::new(),
        },
    )
    .await
    .unwrap()
    {
        NqOut::Claimed { deliveries, .. } => deliveries,
        _ => panic!(),
    };
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    let NqOut::Settled { results: r, .. } = op(
        &e,
        settle(vec![(
            0,
            d[0].lease_gen,
            SettleKind::Extend { lease_ms: 5_000 },
        )]),
    )
    .await
    .unwrap() else {
        panic!()
    };
    // Refused either way: `expired` while the lease still stands past its
    // deadline, `stale` once the roster-driven sweeper has moved it (it
    // runs on its own and wins under load, as on CI's runners).
    assert!(
        matches!(r[0].outcome, SettleOutcome::Expired | SettleOutcome::Stale),
        "a late extend is refused: {:?}",
        r[0].outcome
    );
    op(
        &e,
        NqOp::Sweep {
            prepared: Vec::new(),
        },
    )
    .await
    .unwrap();
    let s = state(&db).await;
    assert_eq!((s.leased, s.retrying), (0, 1));
    let NqOut::Settled { results: r, .. } =
        op(&e, settle(vec![(0, d[0].lease_gen, SettleKind::Ack)]))
            .await
            .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        r[0].outcome,
        SettleOutcome::Stale,
        "the swept lease's token no longer settles"
    );
}

fn del_step(max_rows: usize) -> NqOp {
    NqOp::DeleteStep {
        max_rows,
        seal_stream: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_deleted_queue_leaves_no_row_and_no_page() {
    let (e, db) = engine("nq-delete").await;
    create(&e, QueueConfig::default()).await;
    let msgs = (0..20).map(|i| msg(&format!("m{i}"))).collect();
    op(&e, send_op(msgs)).await.unwrap();
    claim(&e, 5).await;
    op(&e, NqOp::BeginDelete).await.unwrap();
    assert_eq!(
        op(&e, send_op(vec![msg("late")])).await.unwrap_err(),
        NqRefusal::Deleting
    );
    // 20 messages own about 100 rows: 7 a step finishes well inside 100
    // steps, and a step that never finishes fails instead of hanging.
    let mut done = false;
    for _ in 0..100 {
        match op(&e, del_step(7)).await.unwrap() {
            NqOut::DeleteStepped { remaining: true } => {}
            NqOut::DeleteStepped { remaining: false } => {
                done = true;
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(done, "the delete never finished");
    let prefix = crate::keyspace::queue_row(&HASH, 0);
    let mut rows = db.scan_prefix(&prefix[..], ..).await.unwrap();
    let left = rows.next().await.unwrap();
    assert!(left.is_none(), "a queue row remains: {left:?}");
    for off in 0..20u64 {
        assert!(
            e.unsealed_page_for_tests(&HASH, off).is_none(),
            "page {off}"
        );
    }
    assert!(
        db.get(crate::spill::pending::pending_key(&HASH))
            .await
            .unwrap()
            .is_none(),
        "and the stream's pending row"
    );
    assert!(keys::rostered(&db, &HASH).await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_roster_driven_sweeper_moves_an_expired_lease_without_any_request() {
    let (e, db) = engine("nq-sweeper").await;
    create(&e, QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    match op(
        &e,
        NqOp::Claim {
            settle: Vec::new(),
            max: 1,
            max_bytes: 1 << 20,
            lease_ms: Some(1_000),
            prepared: Vec::new(),
        },
    )
    .await
    .unwrap()
    {
        NqOut::Claimed { deliveries, .. } => assert_eq!(deliveries.len(), 1),
        other => panic!("{other:?}"),
    }
    assert!(
        keys::rostered(&db, &HASH).await.is_some(),
        "a queue with work is on the roster"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let s = state(&db).await;
        if s.leased == 0 && s.retrying == 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the sweeper never moved the expired lease: {s:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_subscribed_queue_with_due_work_wakes_its_receiver_with_backoff_until_a_useful_claim() {
    let (e, db) = engine("nq-wake").await;
    create(&e, QueueConfig::default()).await;
    let wake = |o: NqOut| match o {
        NqOut::Swept { wake, .. } => wake,
        other => panic!("{other:?}"),
    };
    op(
        &e,
        NqOp::SetWakeup {
            url: Some("https://example.com/w".into()),
            name: "q".into(),
        },
    )
    .await
    .unwrap();
    assert!(
        wake(
            op(
                &e,
                NqOp::Sweep {
                    prepared: Vec::new()
                }
            )
            .await
            .unwrap()
        )
        .is_none(),
        "nothing due, nothing sent"
    );
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    // The explicit sweep or the roster-driven sweeper, whichever runs
    // first, sends the first notification; then the backoff holds.
    let explicit = wake(
        op(
            &e,
            NqOp::Sweep {
                prepared: Vec::new(),
            },
        )
        .await
        .unwrap(),
    );
    let s = state(&db).await;
    assert!(s.last_notified_at > 0, "due work wakes the receiver: {s:?}");
    if let Some(first) = explicit {
        assert_eq!((first.name.as_str(), first.due, first.version), ("q", 2, 1));
    }
    assert!(
        wake(
            op(
                &e,
                NqOp::Sweep {
                    prepared: Vec::new()
                }
            )
            .await
            .unwrap()
        )
        .is_none(),
        "within the backoff, no second notification"
    );
    // A useful claim resets the backoff; the remaining due message wakes again after it.
    assert_eq!(claim(&e, 1).await.len(), 1);
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    // The explicit sweep or the roster-driven sweeper sends it: either way
    // the durable notification time passes the useful claim.
    op(
        &e,
        NqOp::Sweep {
            prepared: Vec::new(),
        },
    )
    .await
    .unwrap();
    let s = state(&db).await;
    assert!(
        s.last_notified_at > s.last_useful_claim_at,
        "a drained receiver with backlog is woken again: {s:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn cancel_deletes_untaken_and_held_messages_and_discard_deletes_only_failed_ones() {
    let (e, db) = engine("nq-cancel").await;
    let mut cfg = QueueConfig::default();
    cfg.group.max_attempts = 1;
    create(&e, cfg).await;
    op(&e, send_op(vec![msg("a"), msg("b"), msg("c")]))
        .await
        .unwrap();
    let held = claim(&e, 1).await;
    assert_eq!(
        op(
            &e,
            NqOp::Cancel {
                offsets: vec![0, 1, 99]
            }
        )
        .await
        .unwrap()
        .count(),
        2
    );
    let NqOut::Settled { results: r, .. } =
        op(&e, settle(vec![(0, held[0].lease_gen, SettleKind::Ack)]))
            .await
            .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        r[0].outcome,
        SettleOutcome::Stale,
        "a cancelled delivery's holder is stale"
    );
    let d = claim(&e, 5).await;
    assert_eq!(d.iter().map(|v| v.offset).collect::<Vec<_>>(), vec![2]);
    // Discard refuses a leased message and deletes a failed one.
    assert_eq!(
        op(&e, NqOp::Discard { offsets: vec![2] })
            .await
            .unwrap()
            .count(),
        0
    );
    op(&e, settle(vec![(2, d[0].lease_gen, SettleKind::Fail)]))
        .await
        .unwrap();
    assert_eq!(
        op(&e, NqOp::Discard { offsets: vec![2] })
            .await
            .unwrap()
            .count(),
        1
    );
    let s = state(&db).await;
    assert_eq!(
        (
            s.queued_messages,
            s.failed,
            s.leased,
            s.counters.cancelled,
            s.counters.discarded
        ),
        (0, 0, 0, 2, 1)
    );
    for off in 0..3u64 {
        assert_eq!(delivery(&db, off).await, None, "{off}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn release_gives_the_attempt_back_twice_then_counts_and_extend_moves_the_deadline() {
    let (e, db) = engine("nq-release").await;
    create(&e, QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    let mut attempts = Vec::new();
    for _ in 0..3 {
        // A release is due a second later.
        tokio::time::sleep(std::time::Duration::from_millis(1_050)).await;
        let d = claim(&e, 1).await;
        attempts.push(d[0].attempt);
        op(&e, settle(vec![(0, d[0].lease_gen, SettleKind::Release)]))
            .await
            .unwrap();
    }
    assert_eq!(
        attempts,
        vec![1, 1, 1],
        "the first two releases give the attempt back"
    );
    tokio::time::sleep(std::time::Duration::from_millis(1_050)).await;
    let s = state(&db).await;
    assert_eq!(
        (s.retrying, s.counters.retried),
        (1, 1),
        "the third release counts as a retry"
    );
    let mut d = Vec::new();
    for _ in 0..50 {
        d = claim(&e, 1).await;
        if !d.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    assert!(!d.is_empty(), "the retried message never came back");
    assert_eq!(d[0].attempt, 2);
    let before = d[0].lease_deadline;
    let NqOut::Settled { results: r, .. } = op(
        &e,
        settle(vec![(
            0,
            d[0].lease_gen,
            SettleKind::Extend { lease_ms: 120_000 },
        )]),
    )
    .await
    .unwrap() else {
        panic!()
    };
    assert_eq!(r[0].outcome, SettleOutcome::Ok);
    let v = e.queue_snapshot(HASH).await.unwrap();
    let v = v.message(0).await.unwrap();
    assert!(
        v.lease_deadline > before + 60_000,
        "the extend moved the deadline"
    );
    assert_eq!(v.lease_gen, d[0].lease_gen, "an extend keeps the lease");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_explicit_retry_past_retention_fails_and_a_scheduled_message_waits_for_its_time() {
    let (e, db) = engine("nq-retention").await;
    let cfg = QueueConfig {
        retention_ms: crate::native_queue::HOUR_MS,
        dedup_window_ms: 0,
        ..QueueConfig::default()
    };
    create(&e, cfg).await;
    let later = now_ms() + 1_500;
    let scheduled = SendMessage {
        deliver_at: Some(later),
        ..msg("later")
    };
    let later_id = next_inline(&db).await;
    op(&e, send_op(vec![msg("now"), scheduled])).await.unwrap();
    let d = claim(&e, 10).await;
    assert_eq!(
        d.iter().map(|v| v.offset).collect::<Vec<_>>(),
        vec![0],
        "the scheduled one is not due"
    );
    let two_hours = 2 * crate::native_queue::HOUR_MS;
    op(
        &e,
        settle(vec![(
            0,
            d[0].lease_gen,
            SettleKind::Retry {
                delay_ms: Some(two_hours),
            },
        )]),
    )
    .await
    .unwrap();
    let items = failed(&e).await;
    assert_eq!(
        items[0].failure.as_ref().unwrap().cause,
        "retention",
        "an explicit delay is never shortened"
    );
    tokio::time::sleep(std::time::Duration::from_millis(1_600)).await;
    let d = claim(&e, 10).await;
    assert_eq!(
        d.iter().map(|v| v.offset).collect::<Vec<_>>(),
        vec![later_id]
    );
    assert_eq!(state(&db).await.failed, 1);
    let far = SendMessage {
        deliver_at: Some(now_ms() + two_hours),
        ..msg("far")
    };
    assert_eq!(
        op(&e, send_op(vec![far])).await.unwrap_err(),
        NqRefusal::DeliverAtBeyondRetention
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_claim_respects_bytes_in_flight_and_pause() {
    let (e, db) = engine("nq-limits").await;
    let mut cfg = QueueConfig::default();
    cfg.group.max_in_flight = 3;
    create(&e, cfg).await;
    op(
        &e,
        send_op((0..6).map(|i| msg(&format!("{i:0>100}"))).collect()),
    )
    .await
    .unwrap();
    let small = match op(
        &e,
        NqOp::Claim {
            settle: Vec::new(),
            max: 10,
            max_bytes: 150,
            lease_ms: Some(30_000),
            prepared: Vec::new(),
        },
    )
    .await
    .unwrap()
    {
        NqOut::Claimed { deliveries, .. } => deliveries,
        _ => panic!(),
    };
    assert_eq!(
        small.len(),
        1,
        "a byte limit still admits one message, and no second past it"
    );
    assert_eq!(
        claim(&e, 10).await.len(),
        2,
        "maxInFlight 3 leaves room for two more"
    );
    assert!(claim(&e, 10).await.is_empty());
    op(&e, NqOp::Pause { paused: true }).await.unwrap();
    match op(
        &e,
        NqOp::Claim {
            settle: Vec::new(),
            max: 10,
            max_bytes: 1 << 20,
            lease_ms: Some(30_000),
            prepared: Vec::new(),
        },
    )
    .await
    .unwrap()
    {
        NqOut::Claimed {
            deliveries, paused, ..
        } => assert!(deliveries.is_empty() && paused),
        _ => panic!(),
    }
    assert!(state(&db).await.paused);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_with_nothing_due_parks_the_roster_at_the_next_deadline() {
    let (e, db) = engine("nq-roster").await;
    create(&e, QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    op(
        &e,
        NqOp::Sweep {
            prepared: Vec::new(),
        },
    )
    .await
    .unwrap();
    let at = keys::rostered(&db, &HASH)
        .await
        .expect("a queue with a message is on the roster");
    // The only deadline is the untaken message's retention end (4 days):
    // the sweeper must not look at this queue again every second.
    assert!(
        at > now_ms() + 3 * crate::native_queue::DAY_MS,
        "roster deadline {at} is not the retention end"
    );
}

/// A queue whose state row is of an earlier format (part 1 changed the
/// queue rows on layout 8 without a version bump, S3b-DESIGN §14.4) answers
/// `Format` on every operation, its row's version named: never misread,
/// never a retryable unavailability, and its cell is recreated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_queue_of_an_earlier_row_format_is_refused_as_such() {
    let (e, db) = engine("nq-format").await;
    create(&e, QueueConfig::default()).await;
    let mut raw = db.get(keys::state(&HASH)).await.unwrap().unwrap().to_vec();
    raw[..4].copy_from_slice(&4u32.to_le_bytes());
    db.put(keys::state(&HASH), &raw).await.unwrap();
    // A fresh engine on the same log: the stage loads the row from the store.
    drop(e);
    let e = ShardEngine::start(
        "nq-format".to_owned(),
        db.clone(),
        Arc::new(object_store::memory::InMemory::new()),
        ShardConfig::default(),
        None,
        Default::default(),
    );
    let claimed = op(&e, claim_op(1)).await.map(drop);
    let read = e.queue_snapshot(HASH).await.map(drop);
    for answer in [claimed, read] {
        match answer {
            Err(NqRefusal::Format(why)) => assert!(why.contains("version 4"), "{why}"),
            other => panic!("an earlier format answered {other:?}"),
        }
    }
}
