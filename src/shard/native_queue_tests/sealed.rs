//! A native queue's sealed lane (S3b-DESIGN §6.2-§6.3): once a seal takes
//! its pages the committer holds none of them, and every walk of the lane, a
//! claim's or the sweeper's, is served from the pages its caller read outside
//! the committer, never from a store read in it.
#![cfg(test)]
use std::sync::atomic::Ordering;

use tokio::sync::Notify;

use super::{HASH, clocked, msg, op, send_op, set_clock, state};
use crate::native_queue::{
    DAY_MS, NqOp, NqOut, PreparedPage, QueueConfig, SWEEP_STEP, SendMessage,
};
use crate::shard::ShardEngine;
use crate::shard::seal::Trigger;
use crate::shard::seal::test_hooks::Hold;

/// Seal the queue stream's pages: none stays in the committer's memory.
async fn seal(e: &std::sync::Arc<ShardEngine>) {
    e.seal_once(crate::shard::seal::Trigger::Requested)
        .await
        .unwrap();
    assert!(e.unsealed_page_for_tests(&HASH, 0).is_none(), "sealed");
}

fn offsets(pages: &[PreparedPage]) -> Vec<u64> {
    pages.iter().map(|p| p.0).collect()
}

/// A sealed backlog no consumer claims still expires: its sweep alone
/// answers `lane_sealed` and passes nothing unread, and the sweeper's
/// second sweep, with the pages it read, expires the lane to its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sealed_lane_expires_through_the_pages_its_sweeper_read() {
    let (e, db, c) = clocked("nq-sealed-sweep", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    seal(&e).await;
    let retention = state(&db).await.cfg.retention_ms;
    set_clock(&db, c + retention + 1).await;
    let alone = op(
        &e,
        NqOp::Sweep {
            prepared: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(
            alone,
            NqOut::Swept {
                lane_sealed: true,
                ..
            }
        ),
        "{alone:?}"
    );
    assert_eq!(state(&db).await.frontier, 0, "nothing passed unread");
    let swept = e.sweep_queue(HASH).await.unwrap();
    assert!(
        matches!(
            swept,
            NqOut::Swept {
                lane_sealed: false,
                ..
            }
        ),
        "{swept:?}"
    );
    let st = state(&db).await;
    assert_eq!(
        (
            st.frontier,
            st.queued_messages,
            st.queued_bytes,
            st.counters.expired,
            st.lane_expire_at
        ),
        (2, 0, 0, 2, 0)
    );
}

/// A claim's preparation reads the sealed lane from the queue's frontier on,
/// at least one page of it however small its budget; a window with a gap is
/// leased only up to the gap, so no claim steps over a message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_preparation_starts_at_the_frontier_and_a_gap_in_it_ends_the_claim() {
    let (e, _db, _c) = clocked("nq-sealed-gap", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b"), msg("c")]))
        .await
        .unwrap();
    seal(&e).await;
    let (pages, through) = e.prepare_queue_pages(HASH, usize::MAX).await.unwrap();
    assert_eq!((offsets(&pages), through), (vec![0, 1, 2], 3));
    let (one, _) = e.prepare_queue_pages(HASH, 1).await.unwrap();
    assert_eq!(offsets(&one), [0], "one page, however small the budget");
    let claim = |prepared| NqOp::Claim {
        settle: Vec::new(),
        max: 3,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared,
    };
    let gapped = vec![pages[0].clone(), pages[2].clone()];
    let NqOut::Claimed { deliveries, .. } = op(&e, claim(gapped)).await.unwrap() else {
        panic!("a claim answers deliveries");
    };
    let leased: Vec<u64> = deliveries.iter().map(|d| d.offset).collect();
    assert_eq!(leased, [0], "up to the gap: the frontier is at 1");
    let (rest, _) = e.prepare_queue_pages(HASH, usize::MAX).await.unwrap();
    assert_eq!(offsets(&rest), [1, 2]);
}

/// The families of the queue's rows, in key order.
async fn queue_rows(db: &slatedb::Db) -> Vec<u8> {
    let from = crate::keyspace::queue_row(&HASH, 0);
    let mut to = from.clone();
    *to.last_mut().unwrap() += 1;
    let mut scan = db.scan(from..to).await.unwrap();
    let mut out = Vec::new();
    while let Some(kv) = scan.next().await.unwrap() {
        out.push(kv.key[crate::native_queue::keys::FAMILY_AT]);
    }
    out
}

/// An untaken immediate message costs no queue row (S3b-DESIGN §3.4,
/// §15.2 step 1): after 1,000 sends the queue's one row is its state row,
/// its tail is its stream's (layout 11) and the messages' pages are in its
/// stream's pending row; after their seal the same and no pending row, every
/// page read back from the segments in offset order. A queue that never held
/// a page has no tail at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_thousand_untaken_immediate_messages_cost_no_queue_row() {
    let (e, db, _c) = clocked("nq-sealed-rows", QueueConfig::default()).await;
    let one = vec![crate::native_queue::keys::STATE];
    let tail = crate::shard::tail_key(&HASH);
    assert_eq!(queue_rows(&db).await, one);
    assert_eq!(db.get(&tail).await.unwrap(), None, "no page, no tail");
    for round in 0..10 {
        let batch = (0..100).map(|n| msg(&format!("m{round}-{n}"))).collect();
        op(&e, send_op(batch)).await.unwrap();
    }
    let pending = crate::spill::pending::pending_key(&HASH);
    assert_eq!(queue_rows(&db).await, one);
    assert!(db.get(&tail).await.unwrap().is_some(), "its stream's tail");
    assert!(db.get(&pending).await.unwrap().is_some(), "the pages");
    let st = state(&db).await;
    assert_eq!((st.queued_messages, st.frontier), (1_000, 0));
    seal(&e).await;
    assert_eq!(queue_rows(&db).await, one);
    assert_eq!(db.get(&pending).await.unwrap(), None, "all sealed");
    let (pages, through) = e.prepare_queue_pages(HASH, usize::MAX).await.unwrap();
    assert_eq!(
        (offsets(&pages), through),
        ((0..1_000).collect::<Vec<_>>(), 1_000)
    );
}

/// Waits, two seconds at most, until `ready` holds.
async fn until(what: &str, ready: impl Fn() -> bool) {
    for _ in 0..200 {
        if ready() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{what}: not within two seconds");
}

/// `n` immediate messages, sent a hundred at a time.
async fn send_many(e: &ShardEngine, n: usize) {
    let mut left = n;
    while left > 0 {
        let batch = left.min(100);
        op(
            e,
            send_op((0..batch).map(|i| msg(&format!("m{i}"))).collect()),
        )
        .await
        .unwrap();
        left -= batch;
    }
}

/// Whether a sweep answered `lane_sealed`: its sweeper is to read the
/// lane's sealed pages and sweep again.
fn swept_sealed(out: &NqOut) -> bool {
    match out {
        NqOut::Swept { lane_sealed, .. } => *lane_sealed,
        other => panic!("a sweep answers swept: {other:?}"),
    }
}

/// The lane's sealed pages from the frontier, as a sweeper reads them.
async fn prepared(e: &ShardEngine) -> Vec<PreparedPage> {
    let (pages, _) = e.prepare_queue_pages(HASH, usize::MAX).await.unwrap();
    pages
}

/// A claim in the commit group that seals the lane's pages leases none of
/// them: the committer still holds those pages until the group publishes,
/// but below the group's new sealed boundary a lane is served only from
/// the pages its caller prepared, and this claim prepared none. With the
/// commit gate held, the committer takes the seal's commit as a group's
/// first op and parks; the claim queues behind it and joins its group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_claim_in_its_seals_own_group_leases_no_page_the_seal_took() {
    let (e, _db, _c) = clocked("nq-sealed-seal-group", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    let hooks = &e.layout.seal.hooks;
    let parked = Hold::new();
    *hooks.before_commit.lock().unwrap() = Some(parked.clone());
    let go_claim = Notify::new();
    let claimer = async {
        go_claim.notified().await;
        let claim = NqOp::Claim {
            settle: Vec::new(),
            max: 2,
            max_bytes: 1 << 20,
            lease_ms: Some(30_000),
            prepared: Vec::new(),
        };
        op(&e, claim).await
    };
    let control = async {
        until("the seal waits at its commit", || {
            parked.entered.load(Ordering::Acquire) > 0
        })
        .await;
        let gate = e.test_hold_commit().await;
        let sent = hooks.commits_sent.load(Ordering::Acquire);
        parked.release();
        until("the committer took the seal's commit to its gate", || {
            hooks.commits_sent.load(Ordering::Acquire) > sent && e.queued_ops() == 0
        })
        .await;
        go_claim.notify_one();
        until("the claim waits behind it", || e.queued_ops() == 1).await;
        drop(gate);
    };
    let (sealed, claimed, ()) =
        futures_util::future::join3(e.seal_once(Trigger::Requested), claimer, control).await;
    assert_eq!(sealed.unwrap().pages, 2, "the seal took both pages");
    let NqOut::Claimed { deliveries, .. } = claimed.unwrap() else {
        panic!("a claim answers deliveries");
    };
    assert_eq!(deliveries.len(), 0, "{deliveries:?}");
}

/// A sweep's lane step counts the sealed pages its sweeper prepared toward
/// its step: two sealed and a step of unsealed expired messages, one sweep
/// passes exactly a step of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_step_counts_its_prepared_pages_toward_the_step() {
    let (e, db, c) = clocked("nq-sealed-step", QueueConfig::default()).await;
    send_many(&e, 2).await;
    seal(&e).await;
    send_many(&e, SWEEP_STEP).await;
    let retention = state(&db).await.cfg.retention_ms;
    set_clock(&db, c + retention + 1).await;
    let pages = prepared(&e).await;
    assert_eq!(offsets(&pages), [0, 1]);
    op(&e, NqOp::Sweep { prepared: pages }).await.unwrap();
    let step = u64::try_from(SWEEP_STEP).unwrap();
    assert_eq!(state(&db).await.frontier, step);
}

/// A sweep that carries the lane to the sealed boundary asks for no more
/// pages: the expired pages left are unsealed, and the committer walks
/// them itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_that_reaches_the_sealed_boundary_asks_for_no_pages() {
    let (e, db, c) = clocked("nq-sealed-boundary", QueueConfig::default()).await;
    send_many(&e, SWEEP_STEP).await;
    seal(&e).await;
    send_many(&e, 1).await;
    let retention = state(&db).await.cfg.retention_ms;
    set_clock(&db, c + retention + 1).await;
    let swept = op(
        &e,
        NqOp::Sweep {
            prepared: prepared(&e).await,
        },
    )
    .await
    .unwrap();
    let st = state(&db).await;
    let step = u64::try_from(SWEEP_STEP).unwrap();
    assert_eq!(
        (st.frontier, st.lane_expire_at <= c + retention + 1),
        (step, true)
    );
    assert!(!swept_sealed(&swept), "{swept:?}");
}

/// A sweep asks for a sealed lane's pages only once the lane's expiry is
/// due: inline scheduled messages set no lane expiry, and stream-backed
/// scheduled or immediate messages do not request sealed pages before their
/// retention expiry (`c + RETENTION`, `Q-5B`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_asks_for_sealed_pages_only_once_the_lanes_expiry_is_due() {
    let (e, db, c) = clocked("nq-sealed-due", QueueConfig::default()).await;
    let inline = SendMessage {
        deliver_at: Some(c + DAY_MS),
        ..msg("small")
    };
    op(&e, send_op(vec![inline])).await.unwrap();
    assert_eq!(state(&db).await.lane_expire_at, 0, "inline sets no expiry");
    let later = SendMessage {
        deliver_at: Some(c + DAY_MS),
        ..msg(&super::reads::noise(4_096, 1))
    };
    op(&e, send_op(vec![later])).await.unwrap();
    seal(&e).await;
    assert_eq!(
        state(&db).await.lane_expire_at,
        c + QueueConfig::default().retention_ms,
        "stream-backed scheduled page arms lane_expire_at for retention cleanup"
    );
    let sweep = || NqOp::Sweep {
        prepared: Vec::new(),
    };
    let alone = op(&e, sweep()).await.unwrap();
    assert!(!swept_sealed(&alone), "scheduled alone: {alone:?}");
    op(&e, send_op(vec![msg("now")])).await.unwrap();
    seal(&e).await;
    let early = op(&e, sweep()).await.unwrap();
    assert!(!swept_sealed(&early), "not yet due: {early:?}");
}

/// On a cold handle (`native_frontier() == None` after reopen),
/// `prepare_queue_pages` reads `frontier` from the queue's state row so it
/// fetches only offsets at or above `frontier`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn prepare_queue_pages_reads_a_cold_queues_frontier_from_its_state_row() {
    const NAME: &str = "nq-sealed-cold-frontier";
    let (e, db, _c) = clocked(NAME, QueueConfig::default()).await;
    op(&e, send_op(vec![msg("0"), msg("1"), msg("2")]))
        .await
        .unwrap();
    seal(&e).await;
    let (pages, _) = e.prepare_queue_pages(HASH, usize::MAX).await.unwrap();
    assert_eq!(offsets(&pages), [0, 1, 2]);
    let take = NqOp::Claim {
        settle: Vec::new(),
        max: 2,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: pages,
    };
    let NqOut::Claimed { deliveries, .. } = op(&e, take).await.unwrap() else {
        panic!("claim answered non-claimed");
    };
    assert_eq!(deliveries.len(), 2);
    assert_eq!(state(&db).await.frontier, 2);

    let store = e.data_store().clone();
    drop(e);
    let reopened = ShardEngine::start(
        NAME.to_owned(),
        db,
        store,
        crate::shard::ShardConfig::default(),
        None,
        Default::default(),
    );
    let (cold_pages, through) = reopened
        .prepare_queue_pages(HASH, usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        (offsets(&cold_pages), through),
        (vec![2], 3),
        "cold prepare starts at persisted frontier 2"
    );
}
