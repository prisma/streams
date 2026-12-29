//! The shard's queue-state bound (S3b-DESIGN §8.2-§8.4; edge change #246 as
//! amended): the committer keeps the shard's and each container's bytes of
//! queue rows from the queues' exact gauges and puts them as `'N'` rows in the
//! batch that moves them; at the bound a container over its share, and within
//! it a queue over its share, leases nothing new (the reply says `limited`)
//! and has its scheduled and fresh-keyed sends refused. Nothing else is
//! refused.
#![cfg(test)]
use super::{HASH, claim, clocked, msg, next_inline, op, owner, send_op, set_clock, settle, state};
use crate::native_queue::{NqOp, NqOut, NqRefusal, QueueConfig, SendMessage, SettleKind, keys};
use crate::shard::ShardEngine;
use crate::shard::layout::queue_gauges::{self, QueueGauges};

/// A second queue, of another project.
const OTHER: [u8; 16] = [4; 16];
const OTHER_PROJECT: &str = "proj-other";
const SMALL_BOUND: u64 = 1_000;

fn scheduled(body: &str, at: i64) -> SendMessage {
    SendMessage {
        deliver_at: Some(at),
        ..msg(body)
    }
}

fn keyed(body: &str, tag: u8) -> SendMessage {
    SendMessage {
        dedup_tag: Some([tag; 16]),
        ..msg(body)
    }
}

async fn op_on(e: &ShardEngine, hash: [u8; 16], op: NqOp) -> Result<NqOut, NqRefusal> {
    tokio::time::timeout(super::REPLY_WITHIN, e.submit_native_queue(hash, op))
        .await
        .expect("the committer never answered")
}

/// Queue `OTHER` of `OTHER_PROJECT` beside the test's own.
async fn other_queue(e: &ShardEngine) {
    let create = NqOp::Create {
        cfg: QueueConfig::default(),
        project: crate::shard::project(OTHER_PROJECT),
    };
    let out = op_on(e, OTHER, create).await.unwrap();
    assert!(matches!(out, NqOut::Config { created: true, .. }));
}

/// A claim's deliveries and its `limited` flag.
async fn claim_on(e: &ShardEngine, hash: [u8; 16], max: usize) -> (Vec<u64>, bool) {
    let claim = NqOp::Claim {
        settle: Vec::new(),
        max,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: Vec::new(),
    };
    match op_on(e, hash, claim).await.unwrap() {
        NqOut::Claimed {
            deliveries,
            limited,
            ..
        } => (deliveries.iter().map(|d| d.offset).collect(), limited),
        other => panic!("claim answered {other:?}"),
    }
}

/// The persisted `'N'` rows, read back as an engine's first queue
/// operation reads them.
async fn persisted(db: &slatedb::Db) -> QueueGauges {
    let (from, to) = queue_gauges::key_range();
    let mut it = db.scan(from..to).await.unwrap();
    let mut rows = Vec::new();
    while let Some(kv) = it.next().await.unwrap() {
        rows.push((kv.key.to_vec(), kv.value.to_vec()));
    }
    let g = QueueGauges::default();
    g.load(&rows);
    g
}

/// The stored bytes of the queue's marker rows, as the shard log holds them
/// (key, value and the 32 bytes of an entry).
async fn marker_rows(db: &slatedb::Db) -> u64 {
    let mut bytes = 0;
    for fam in [keys::CANCELLED, keys::SKIP_SCHEDULED] {
        let prefix = keys::family(&HASH, fam);
        let mut it = db.scan_prefix(&prefix[..], ..).await.unwrap();
        while let Some(kv) = it.next().await.unwrap() {
            bytes += (kv.key.len() + kv.value.len()) as u64 + 32;
        }
    }
    bytes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_gauge_counts_every_kind_of_row_exactly_and_rides_the_batch() {
    let (e, db, c) = clocked("nq-slices-count", QueueConfig::default()).await;
    let later = c + 60_000;
    let batch = vec![
        scheduled("s0", later),
        scheduled("s1", later),
        keyed("k0", 1),
        keyed("k1", 2),
        keyed("k2", 3),
        scheduled(&super::reads::noise(4_096, 1), later),
        msg("m"),
    ];
    op(&e, send_op(batch)).await.unwrap();
    let d = claim(&e, 2).await;
    assert_eq!((d[0].offset, d[1].offset), (0, 1), "the lane's first two");
    op(&e, settle(vec![(0, d[0].lease_gen, SettleKind::Fail)]))
        .await
        .unwrap();
    op(&e, NqOp::Cancel { offsets: vec![4] }).await.unwrap();
    let s = state(&db).await;
    assert_eq!(
        (s.leased, s.failed, s.scheduled, s.dedup.live()),
        (1, 1, 3, 3)
    );
    assert!(s.inline_bytes > 0, "two scheduled pages ride inline");
    let markers = marker_rows(&db).await;
    assert_eq!(markers, 2 * 58, "3 is scheduled and 4 cancelled");
    let delivered = queue_gauges::W_ACTIVE + queue_gauges::W_FAILED;
    let waiting = 3 * queue_gauges::W_DELAYED + s.inline_bytes;
    let want = delivered + waiting + 3 * queue_gauges::W_DEDUP + markers;
    assert_eq!(queue_gauges::queue_bytes(&s), want);
    assert_eq!(e.layout.queue_gauges.shard(), want, "the shard's sum");
    let read = persisted(&db).await;
    assert_eq!(read.shard(), want, "the 'N' rows carry them");
    // The ack and the discard take the lease's and the failure's out again.
    op(&e, settle(vec![(1, d[1].lease_gen, SettleKind::Ack)]))
        .await
        .unwrap();
    op(&e, NqOp::Discard { offsets: vec![0] }).await.unwrap();
    let after = e.layout.queue_gauges.shard();
    assert_eq!(after, want - delivered);
    assert_eq!(persisted(&db).await.shard(), after);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_claim_over_its_projects_share_at_the_bound_leases_nothing_and_says_limited() {
    let (e, db, _c) = clocked("nq-slices-active", QueueConfig::default()).await;
    e.layout.queue_gauges.set_bound_for_tests(400);
    other_queue(&e).await;
    let batch = (0..4).map(|n| msg(&format!("m{n}"))).collect();
    op(&e, send_op(batch)).await.unwrap();
    op_on(&e, OTHER, send_op(vec![msg("o0"), msg("o1")]))
        .await
        .unwrap();
    let d = claim(&e, 2).await;
    assert_eq!(e.layout.queue_gauges.shard(), 448, "two leases: over 400");
    let before = state(&db).await;
    assert_eq!(
        claim_on(&e, HASH, 2).await,
        (vec![], true),
        "448 of a 400 share"
    );
    assert_eq!(state(&db).await, before, "the limited claim stored nothing");
    // The other container holds nothing: its claim is served.
    assert_eq!(claim_on(&e, OTHER, 1).await, (vec![0], false));
    // Now 672 at the bound between two containers with state, a share of 200
    // each: the other at 224 is over it too, and so is this one.
    assert_eq!(claim_on(&e, OTHER, 1).await, (vec![], true));
    assert_eq!(claim_on(&e, HASH, 1).await, (vec![], true));
    // Its acks take the shard under the bound; both lease again.
    let acks = d.iter().map(|v| (v.offset, v.lease_gen, SettleKind::Ack));
    op(&e, settle(acks.collect())).await.unwrap();
    assert_eq!(e.layout.queue_gauges.shard(), 224, "the other's one");
    assert_eq!(claim_on(&e, HASH, 2).await, (vec![2, 3], false));
    assert_eq!(e.layout.queue_gauges.shard(), 672);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_claim_past_a_bound_that_failures_fill_says_limited_and_a_fail_is_taken() {
    let (e, db, _c) = clocked("nq-slices-failed", QueueConfig::default()).await;
    e.layout.queue_gauges.set_bound_for_tests(500);
    let batch = (0..3).map(|n| msg(&format!("m{n}"))).collect();
    op(&e, send_op(batch)).await.unwrap();
    let d = claim(&e, 2).await;
    op(&e, settle(vec![(0, d[0].lease_gen, SettleKind::Fail)]))
        .await
        .unwrap();
    // One lease and one failure.
    assert_eq!(e.layout.queue_gauges.shard(), 224 + 296);
    assert_eq!(claim_on(&e, HASH, 1).await, (vec![], true));
    // The open lease's fail is never refused by it.
    op(&e, settle(vec![(1, d[1].lease_gen, SettleKind::Fail)]))
        .await
        .unwrap();
    let s = state(&db).await;
    assert_eq!((s.leased, s.failed), (0, 2));
    op(
        &e,
        NqOp::Discard {
            offsets: vec![0, 1],
        },
    )
    .await
    .unwrap();
    assert_eq!(
        claim_on(&e, HASH, 1).await,
        (vec![2], false),
        "under the bound"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_scheduled_send_over_its_share_at_the_bound_is_refused_and_an_immediate_one_never() {
    let (e, db, c) = clocked("nq-slices-delayed", QueueConfig::default()).await;
    e.layout.queue_gauges.set_bound_for_tests(320);
    let later = c + 60_000;
    op(
        &e,
        send_op(vec![scheduled("s0", later), scheduled("s1", later)]),
    )
    .await
    .unwrap();
    assert!(e.layout.queue_gauges.shard() > 320, "two and their pages");
    let before = state(&db).await;
    let mixed = vec![msg("now"), scheduled("s2", later)];
    assert_eq!(
        op(&e, send_op(mixed)).await.unwrap_err(),
        NqRefusal::ShardQueueStateFull,
        "refused whole"
    );
    assert_eq!(state(&db).await, before, "nothing stored");
    let NqOut::Sent(sent) = op(&e, send_op(vec![msg("now")])).await.unwrap() else {
        panic!()
    };
    assert_eq!(
        sent[0].offset, 0,
        "an immediate send is never refused by it"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_fresh_keyed_send_over_its_share_at_the_bound_is_refused_and_a_duplicate_never() {
    let (e, db, _c) = clocked("nq-slices-dedup", QueueConfig::default()).await;
    e.layout.queue_gauges.set_bound_for_tests(336);
    other_queue(&e).await;
    op(&e, send_op(vec![keyed("a", 1), keyed("b", 2)]))
        .await
        .unwrap();
    assert_eq!(e.layout.queue_gauges.shard(), 336, "at the bound");
    let before = state(&db).await;
    assert_eq!(
        op(&e, send_op(vec![keyed("c", 3)])).await.unwrap_err(),
        NqRefusal::ShardQueueStateFull
    );
    assert_eq!(state(&db).await.dedup, before.dedup);
    let NqOut::Sent(dup) = op(&e, send_op(vec![keyed("a", 1), msg("plain")]))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        dup.iter()
            .map(|s| (s.offset, s.duplicate))
            .collect::<Vec<_>>(),
        vec![(0, true), (2, false)],
        "a duplicate and a send without a key are served"
    );
    // The other container holds no state: its fresh key is served.
    let other = op_on(&e, OTHER, send_op(vec![keyed("x", 9)])).await;
    assert!(matches!(other, Ok(NqOut::Sent(_))));
    assert_eq!(e.layout.queue_gauges.shard(), 504);
    // Two containers with state, a share of 168 each: this one at 336 is
    // over it, the other at 168 at it, both refused now.
    assert_eq!(
        op_on(&e, OTHER, send_op(vec![keyed("y", 8)]))
            .await
            .unwrap_err(),
        NqRefusal::ShardQueueStateFull
    );
    let s = state(&db).await;
    assert_eq!((s.project_id, s.dedup.live()), (Some(owner()), 2));
}

/// **The bound is of the shard's queue rows together, whatever they are**: two
/// dedup keys, 336 bytes, leave a third its room under a bound of 1,000 (a slice
/// of 200 for the keys alone refused it); six are 1,008, and from then on the
/// queue's fresh keys and scheduled messages are refused and its claims say
/// `limited`, while a duplicate and a plain send are served. One container's
/// state is three rows of the shard log: the shard's bytes, their generation,
/// and the container's bytes and queues.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_bound_is_of_every_kind_of_row_together_and_three_rows_carry_it() {
    let (e, db, c) = clocked("nq-slices-pooled", QueueConfig::default()).await;
    e.layout.queue_gauges.set_bound_for_tests(SMALL_BOUND);
    for tag in 1..=6 {
        let sent = op(&e, send_op(vec![keyed("k", tag)])).await;
        assert!(matches!(sent, Ok(NqOut::Sent(_))), "key {tag}: {sent:?}");
    }
    for refused in [keyed("k", 7), scheduled("s", c + 60_000)] {
        let why = op(&e, send_op(vec![refused])).await.unwrap_err();
        assert_eq!(why, NqRefusal::ShardQueueStateFull);
    }
    let served = op(&e, send_op(vec![keyed("k", 1), msg("plain")])).await;
    assert!(matches!(served, Ok(NqOut::Sent(_))), "{served:?}");
    assert_eq!(claim_on(&e, HASH, 1).await, (vec![], true));
    let (from, to) = queue_gauges::key_range();
    let mut rows = db.scan(from..to).await.unwrap();
    let mut keys = Vec::new();
    while let Some(kv) = rows.next().await.unwrap() {
        keys.push(crate::crypto::hex(&kv.key[16..]));
    }
    let container = crate::crypto::hex(&keys::container_key(super::PROJECT));
    let want = [
        "4e10".to_owned(),
        "4e15".to_owned(),
        format!("4e20{container}"),
    ];
    assert_eq!(keys, want);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_new_engine_reads_the_gauges_from_their_rows_at_its_first_queue_operation() {
    let (e, _db, _c) = clocked("nq-slices-reload", QueueConfig::default()).await;
    op(&e, send_op(vec![keyed("a", 1), keyed("b", 2)]))
        .await
        .unwrap();
    let gauges = &e.layout.queue_gauges;
    gauges.unload_for_tests();
    assert!(!gauges.loaded());
    assert!(claim(&e, 1).await.len() == 1);
    assert!(gauges.loaded(), "read by the next queue operation");
    assert_eq!(gauges.shard(), 336 + 224, "the persisted sum and the lease");
    op(&e, send_op(vec![keyed("c", 3)])).await.unwrap();
    assert_eq!(gauges.shard(), 504 + 224, "moved from it");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_whose_batch_was_not_written_leaves_the_sums_as_the_rows_hold_them() {
    let (e, db, _c) = clocked("nq-slices-unwritten", QueueConfig::default()).await;
    op(&e, send_op(vec![keyed("a", 1), keyed("b", 2)]))
        .await
        .unwrap();
    super::touch(&e, QueueConfig::default()).await;
    let gauges = &e.layout.queue_gauges;
    assert_eq!(
        gauges.staged_generation(),
        None,
        "the send's group settled as written"
    );
    // As a group that staged a move and was rejected: nothing written.
    let container = keys::container_key(super::PROJECT);
    assert!(gauges.stage(container, (0, 1_000)));
    assert_eq!(gauges.shard(), 1_336);
    super::touch(&e, QueueConfig::default()).await;
    assert_eq!(gauges.shard(), 336, "dropped: the shard log never held it");
    op(&e, send_op(vec![keyed("c", 3)])).await.unwrap();
    assert_eq!(gauges.shard(), 504);
    super::touch(&e, QueueConfig::default()).await;
    assert_eq!(persisted(&db).await.shard(), 504, "the rows agree");
}

/// A commit group's later queue operations keep the gauge moves its earlier ones staged, of the
/// same queue and of another: the shard's sums count every one, in memory and in the rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_groups_later_queue_operations_keep_its_earlier_gauge_moves() {
    let (e, db, _c) = clocked("nq-slices-group", QueueConfig::default()).await;
    other_queue(&e).await;
    let (mut ops, mut replies) = (Vec::new(), Vec::new());
    for (hash, m) in [
        (HASH, keyed("a", 1)),
        (HASH, keyed("b", 2)),
        (OTHER, keyed("x", 9)),
    ] {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let op = send_op(vec![m]);
        ops.push(crate::shard::CommitOp::NativeQueue { hash, op, resp: tx });
        replies.push(rx);
    }
    e.commit_group(ops).await;
    for rx in replies {
        let reply = tokio::time::timeout(super::REPLY_WITHIN, rx).await;
        let sent = reply.expect("the group answers").expect("a reply");
        assert!(matches!(sent, Ok(NqOut::Sent(_))), "{sent:?}");
    }
    let three = 3 * queue_gauges::W_DEDUP;
    let kept = e.layout.queue_gauges.shard();
    assert_eq!(kept, three, "every move of the group counts");
    let read = persisted(&db).await.shard();
    assert_eq!(read, three, "and its rows carry them");
}

/// **No livelock at the pooled bound (`#246` A1):** a queue whose scheduled and
/// retrying rows hold the shard at the bound still leases those due entries so
/// workers can ack and drain them, while holding back untaken lane messages
/// until the bound clears.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_queue_at_the_bound_still_claims_due_scheduled_and_retrying_messages_to_drain() {
    let (e, db, c) = clocked("nq-slices-drain-bound", QueueConfig::default()).await;
    e.layout.queue_gauges.set_bound_for_tests(500);
    let s0 = next_inline(&db).await;
    let s1 = s0 + 1;
    let sent = vec![
        msg("m0"),
        scheduled("s0", c + 1_000),
        scheduled("s1", c + 1_000),
        msg("m1"),
    ];
    op(&e, send_op(sent)).await.unwrap();
    let d0 = claim(&e, 1).await;
    assert_eq!(d0[0].offset, 0);
    let retry = SettleKind::Retry {
        delay_ms: Some(1_000),
    };
    op(&e, settle(vec![(0, d0[0].lease_gen, retry)]))
        .await
        .unwrap();
    assert!(e.layout.queue_gauges.shard() >= 500, "at the bound");
    assert_eq!(
        claim_on(&e, HASH, 10).await,
        (vec![], true),
        "lane m1 blocked while retry and scheduled are not yet due"
    );

    set_clock(&db, c + 1_000).await;
    let claim_op = NqOp::Claim {
        settle: Vec::new(),
        max: 10,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: Vec::new(),
    };
    let NqOut::Claimed {
        deliveries,
        limited,
        ..
    } = op(&e, claim_op).await.unwrap()
    else {
        panic!("claim answered non-claimed");
    };
    let got: Vec<u64> = deliveries.iter().map(|d| d.offset).collect();
    assert_eq!(
        (got, limited),
        (vec![0, s0, s1], false),
        "due retry and scheduled drain while untaken lane m1 stays held"
    );
    assert_eq!(
        claim_on(&e, HASH, 10).await,
        (vec![], true),
        "lane m1 still held while the three leases hold the bound"
    );
    let acks = deliveries
        .iter()
        .map(|d| (d.offset, d.lease_gen, SettleKind::Ack))
        .collect();
    op(&e, settle(acks)).await.unwrap();
    assert_eq!(e.layout.queue_gauges.shard(), 0, "bound cleared");
    assert_eq!(
        claim_on(&e, HASH, 10).await,
        (vec![1], false),
        "lane m1 drains once the bound clears"
    );
    let s = state(&db).await;
    assert_eq!(
        (
            s.queued_messages,
            s.scheduled,
            s.leased,
            s.retrying,
            s.frontier
        ),
        (1, 0, 1, 0, 2)
    );
}

/// Regression test for `Q-2` lazy rebuild: when a shard carries the
/// split/merge `'N'` rebuild marker and no `'N'` rows, `nq_load_gauges`
/// rebuilds the exact sums from its `'Q'` roster, deletes the marker, and
/// persists the rebuilt `'N'` rows on the first queue op.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn nq_load_gauges_rebuilds_and_persists_when_rebuild_marker_is_present() {
    let (e, db, _c) = clocked("nq-slices-rebuild", QueueConfig::default()).await;
    let keyed = |b: u8| SendMessage {
        dedup_tag: Some([b; 16]),
        ..msg("m")
    };
    op(&e, send_op(vec![keyed(1), keyed(2)])).await.unwrap();
    let want = 2 * queue_gauges::W_DEDUP;
    assert_eq!(e.layout.queue_gauges.shard(), want);

    // Simulate a split/merge child: drop all `'N'` rows, plant the rebuild marker.
    let (from, to) = queue_gauges::key_range();
    let mut it = db.scan(from..to).await.unwrap();
    let mut keys = Vec::new();
    while let Some(kv) = it.next().await.unwrap() {
        keys.push(kv.key.to_vec());
    }
    for k in keys {
        db.delete(k).await.unwrap();
    }
    db.put(queue_gauges::rebuild_key(), Vec::new())
        .await
        .unwrap();
    e.layout.queue_gauges.unload_for_tests();

    op(&e, NqOp::Pause { paused: false }).await.unwrap();
    assert_eq!(e.layout.queue_gauges.shard(), want);
    assert!(
        db.get(queue_gauges::rebuild_key()).await.unwrap().is_none(),
        "rebuild marker must be removed once rebuilt"
    );
    assert_eq!(persisted(&db).await.shard(), want);

    // Without the rebuild marker, `nq_load_gauges` trusts persisted `'N'` rows.
    db.put(queue_gauges::key_range().0, 999u64.to_le_bytes())
        .await
        .unwrap();
    e.layout.queue_gauges.unload_for_tests();
    op(&e, NqOp::Pause { paused: false }).await.unwrap();
    assert_eq!(e.layout.queue_gauges.shard(), 999);
}
