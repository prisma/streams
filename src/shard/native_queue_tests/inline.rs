//! What a delivery and a small scheduled message cost in rows (layout 11): a
//! lease is one row, which carries all the queue knows of the message until it
//! is settled, and a scheduled message small enough to ride in its entry never
//! touches the queue's stream, from its send to its end.
#![cfg(test)]
use super::{
    HASH, claim, clocked, delivery, leases, msg, next_inline, op, send_op, set_clock, settle,
    state, swept,
};
use crate::native_queue::delivery::{Cause, DState, DeliveryRow};
use crate::native_queue::{
    DeliveryState, DeliveryView, NqOp, NqOut, NqRefusal, QueueConfig, SendMessage, SettleItem,
    SettleKind, SettleOutcome, Token, keys,
};
use crate::shard::ShardEngine;
use crate::shard::native_queue_submit::QueueSnapshot;

/// The families of the queue's rows, in key order.
async fn families(db: &slatedb::Db) -> Vec<char> {
    let prefix = crate::keyspace::queue_row(&HASH, 0);
    let mut rows = db.scan_prefix(&prefix[..], ..).await.unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        out.push(char::from(row.key[keys::FAMILY_AT]));
    }
    out
}

fn scheduled(body: &str, at: i64) -> SendMessage {
    SendMessage {
        deliver_at: Some(at),
        ..msg(body)
    }
}

/// An untaken message has no row; its lease is one, and its ack deletes that
/// one: no delivery row is ever written for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_lease_is_one_row_and_its_ack_leaves_none() {
    let (e, db, _c) = clocked("nq-inline-lease", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    assert_eq!(families(&db).await, ['s']);
    let d = claim(&e, 1).await;
    assert_eq!(families(&db).await, ['l', 's'], "the lease and the state");
    op(
        &e,
        settle(vec![(d[0].offset, d[0].lease_gen, SettleKind::Ack)]),
    )
    .await
    .unwrap();
    assert_eq!(families(&db).await, ['s']);
}

/// A small scheduled message is its entry and the row that finds the entry by
/// the message's id. The stream takes no page of it, so the queue has no tail
/// and nothing to seal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_small_scheduled_message_is_written_once_and_never_in_the_stream() {
    let (e, db, c) = clocked("nq-inline-send", QueueConfig::default()).await;
    let NqOut::Sent(sent) = op(&e, send_op(vec![scheduled("later", c + 60_000)]))
        .await
        .unwrap()
    else {
        panic!("a send answers sent");
    };
    assert_eq!(sent.len(), 1);
    assert_eq!(families(&db).await, ['a', 'm', 's']);
    let tail = db.get(crate::shard::tail_key(&HASH)).await.unwrap();
    let pages = db.get(crate::spill::pending::pending_key(&HASH)).await;
    assert_eq!((tail, pages.unwrap()), (None, None), "no page, no tail");
    set_clock(&db, c + 60_000).await;
    let d = claim(&e, 1).await;
    assert_eq!(d[0].offset, sent[0].offset);
    assert_eq!(
        families(&db).await,
        ['l', 's'],
        "the entry became the lease"
    );
    let ended = op(
        &e,
        NqOp::Cancel {
            offsets: vec![sent[0].offset],
        },
    )
    .await;
    assert_eq!(ended.unwrap().count(), 1);
    assert_eq!(families(&db).await, ['s']);
    let s = state(&db).await;
    assert_eq!((s.scheduled, s.inline_bytes, s.queued_bytes), (0, 0, 0));
}

/// The queue's `'d'` row of the message `id`, if it has one.
async fn redirect(db: &slatedb::Db, id: u64) -> Option<DeliveryRow> {
    let raw = db.get(keys::by_offset(&HASH, keys::DELIVERY, id)).await;
    raw.unwrap().map(|raw| DeliveryRow::decode(&raw).unwrap())
}

/// One settle of the lease `token` names, on its own: its outcome.
async fn settle_one(e: &ShardEngine, token: Token, kind: SettleKind) -> SettleOutcome {
    let item = SettleItem {
        token,
        kind,
        code: None,
    };
    let items = vec![item];
    let answer = e.submit_native_queue(HASH, NqOp::Settle { items }).await;
    match answer.unwrap() {
        NqOut::Settled { results, .. } => results[0].outcome,
        other => panic!("a settle answered {other:?}"),
    }
}

/// A token names its lease for as long as the lease lasts, whatever extends
/// it: the lease's row moves to its new deadline and a row under the message's
/// id says where. The ack that ends it deletes both; nothing of another
/// generation, another deadline or an ended lease settles.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_token_settles_its_lease_wherever_extends_moved_it() {
    let (e, db, c) = clocked("nq-inline-extend", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    let token = claim(&e, 1).await[0].token();
    assert_eq!(token.initial_deadline, c + 30_000);
    let forged = [
        Token {
            lease_gen: token.lease_gen + 1,
            ..token
        },
        Token {
            initial_deadline: c + 60_000,
            ..token
        },
    ];
    for wrong in forged {
        let outcome = settle_one(&e, wrong, SettleKind::Ack).await;
        assert_eq!(outcome, SettleOutcome::Stale, "{wrong:?}");
    }
    for lease_ms in [60_000, 90_000, 30_000] {
        let extend = SettleKind::Extend { lease_ms };
        assert_eq!(settle_one(&e, token, extend).await, SettleOutcome::Ok);
        let held = leases(&db).await;
        assert_eq!(held.len(), 1, "one lease, moved");
        let deadline = c + lease_ms;
        assert_eq!(
            (held[&0].lease_deadline, held[&0].state),
            (deadline, DState::Leased { extended: true })
        );
        let lease_gen = token.lease_gen;
        let moved = DeliveryRow::Extended {
            lease_gen,
            deadline,
        };
        assert_eq!(redirect(&db, 0).await, Some(moved));
    }
    let outcome = settle_one(&e, forged[0], SettleKind::Ack).await;
    assert_eq!(outcome, SettleOutcome::Stale, "another generation");
    assert_eq!(
        settle_one(&e, token, SettleKind::Ack).await,
        SettleOutcome::Ok
    );
    assert_eq!(families(&db).await, ['s']);
    let again = settle_one(&e, token, SettleKind::Ack).await;
    assert_eq!(again, SettleOutcome::Stale, "it has ended");
    let s = state(&db).await;
    assert_eq!((s.leased, s.counters.stale, s.counters.acked), (0, 4, 1));
}

/// However an extended lease ends, the row that named it goes or becomes the
/// delivery's own: a retry, a failure, a cancel, and the sweep once the
/// extended deadline passed, not before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_extended_lease_leaves_its_redirect_to_whatever_ends_it() {
    let (e, db, c) = clocked("nq-inline-redirect", QueueConfig::default()).await;
    op(&e, send_op((0..4).map(|n| msg(&format!("{n}"))).collect()))
        .await
        .unwrap();
    let d = claim(&e, 4).await;
    let extend = SettleKind::Extend { lease_ms: 60_000 };
    let all = d.iter().map(|d| (d.offset, d.lease_gen, extend)).collect();
    op(&e, settle(all)).await.unwrap();
    let retry = SettleKind::Retry { delay_ms: Some(0) };
    assert_eq!(settle_one(&e, d[0].token(), retry).await, SettleOutcome::Ok);
    let fail = settle_one(&e, d[1].token(), SettleKind::Fail).await;
    assert_eq!(fail, SettleOutcome::Ok);
    let cancel = NqOp::Cancel {
        offsets: vec![2, 2],
    };
    assert_eq!(op(&e, cancel).await.unwrap().count(), 1, "once");
    for (id, state) in [
        (0, Some(DState::Retrying { due_at: c })),
        (
            1,
            Some(DState::Failed {
                failed_at: c,
                expires_at: c + QueueConfig::default().failure_retention_ms,
                cause: Cause::Explicit,
            }),
        ),
        (2, None),
        (3, Some(DState::Leased { extended: true })),
    ] {
        assert_eq!(delivery(&db, id).await.map(|d| d.state), state, "{id}");
    }
    assert_eq!(redirect(&db, 2).await, None);
    set_clock(&db, c + 59_999).await;
    swept(&e).await;
    assert_eq!(
        state(&db).await.leased,
        1,
        "the first deadline is not its own"
    );
    set_clock(&db, c + 60_000).await;
    swept(&e).await;
    let s = state(&db).await;
    assert_eq!((s.leased, s.retrying, s.failed), (0, 2, 1));
    let expired = delivery(&db, 3).await.unwrap();
    assert!(matches!(expired.state, DState::Retrying { .. }));
    assert_eq!(expired.code.as_deref(), Some("lease_expired"));
}

/// A small scheduled message carries its page from row to row, through a
/// lease, a retry and a failure, and every view of it answers the page from
/// there: no offset, no page of the stream, and the inline budget held until
/// it ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_message_the_stream_never_held_keeps_its_page_until_it_ends() {
    let (e, db, c) = clocked("nq-inline-carried", QueueConfig::default()).await;
    let id = next_inline(&db).await;
    let sent = vec![scheduled("later", c + 1_000), msg("now")];
    op(&e, send_op(sent)).await.unwrap();
    let page = |view: &DeliveryView| view.page.clone().expect("its page");
    let pending = shown(&e, id).await;
    assert_eq!(pending.state, DeliveryState::Pending);
    let first = page(&pending);
    let bytes = state(&db).await.inline_bytes;
    assert_eq!(bytes, first.len() as u64);
    set_clock(&db, c + 1_000).await;
    for (kind, then) in [
        (
            SettleKind::Extend { lease_ms: 60_000 },
            DeliveryState::Leased,
        ),
        (
            SettleKind::Retry { delay_ms: Some(0) },
            DeliveryState::Retrying,
        ),
        (SettleKind::Fail, DeliveryState::Failed),
    ] {
        let leased = claim(&e, 5).await;
        let ours = leased.iter().find(|d| d.offset == id).expect("it is due");
        assert_eq!(page(ours), first);
        assert_eq!(shown(&e, id).await.state, DeliveryState::Leased);
        assert_eq!(settle_one(&e, ours.token(), kind).await, SettleOutcome::Ok);
        let view = shown(&e, id).await;
        assert_eq!((view.state, page(&view)), (then, first.clone()));
        if then == DeliveryState::Leased {
            let retry = SettleKind::Retry { delay_ms: Some(0) };
            settle_one(&e, ours.token(), retry).await;
        }
    }
    let view = e.queue_snapshot(HASH).await.unwrap();
    let (dead, _) = view.failed(None, 5).await.unwrap();
    assert_eq!((dead.len(), page(&dead[0])), (1, first.clone()));
    let carried = view.carried_pages(&[id, id + 1]).await.unwrap();
    assert_eq!(carried.into_iter().collect::<Vec<_>>(), [(id, first)]);
    let s = state(&db).await;
    assert_eq!((s.scheduled, s.inline_bytes, s.frontier), (1, bytes, 1));
    let discard = NqOp::Discard { offsets: vec![id] };
    assert_eq!(op(&e, discard).await.unwrap().count(), 1);
    let s = state(&db).await;
    assert_eq!((s.scheduled, s.inline_bytes), (0, 0));
    let gone = e.queue_snapshot(HASH).await.unwrap().message(id).await;
    assert_eq!(gone.map(drop), Err(NqRefusal::Reclaimed));
}

async fn shown(e: &ShardEngine, id: u64) -> DeliveryView {
    let view = e.queue_snapshot(HASH).await.unwrap();
    view.message(id).await.unwrap()
}

/// The pending view lists the stream's messages by offset and then the ones
/// their rows carry, by id, each once whatever row it is in, and its pages meet
/// where the two kinds do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_pending_view_lists_both_kinds_of_message_once_across_its_pages() {
    let (e, db, c) = clocked("nq-inline-pending", QueueConfig::default()).await;
    let a = next_inline(&db).await;
    let sent = vec![
        scheduled("a", c + 1),
        msg("0"),
        scheduled("b", c + 1),
        msg("1"),
        scheduled("c", c + 60_000),
        msg("2"),
    ];
    op(&e, send_op(sent)).await.unwrap();
    set_clock(&db, c + 1).await;
    // 0, then a and b by their due time; a's lease is extended.
    let d = claim(&e, 3).await;
    let taken: Vec<u64> = d.iter().map(|d| d.offset).collect();
    assert_eq!(taken, [0, 1, 2], "sent at c, they were due first");
    let d = claim(&e, 5).await;
    assert_eq!(d.iter().map(|d| d.offset).collect::<Vec<_>>(), [a, a + 1]);
    let extend = SettleKind::Extend { lease_ms: 60_000 };
    settle_one(&e, d[0].token(), extend).await;
    let retry = SettleKind::Retry { delay_ms: Some(0) };
    settle_one(&e, d[1].token(), retry).await;
    op(&e, send_op(vec![msg("3")])).await.unwrap();
    use DeliveryState::{Leased, Pending, Retrying};
    let want = [
        (0, Leased),
        (1, Leased),
        (2, Leased),
        (3, Pending),
        (a, Leased),
        (a + 1, Retrying),
        (a + 2, Pending),
    ];
    let view = e.queue_snapshot(HASH).await.unwrap();
    for limit in 1..=8 {
        assert_eq!(walked(&view, limit).await, want, "pages of {limit}");
    }
}

/// Every pending message, by pages of `limit`.
async fn walked(view: &QueueSnapshot<'_>, limit: usize) -> Vec<(u64, DeliveryState)> {
    let (mut seen, mut pages, mut after) = (Vec::new(), 0usize, None);
    loop {
        let (items, next) = view.pending(after, limit).await.unwrap();
        pages += 1;
        assert!(items.len() <= limit);
        seen.extend(items.iter().map(|v| (v.offset, v.state)));
        if next.is_none() {
            return seen;
        }
        assert!(
            pages <= 16,
            "pending pagination did not end after {pages} pages: {seen:?}"
        );
        assert!(
            next > after,
            "pending cursor did not advance: {after:?} -> {next:?}"
        );
        after = next;
    }
}

async fn settle_result(e: &ShardEngine, token: Token, kind: SettleKind) -> (SettleOutcome, bool) {
    let item = SettleItem {
        token,
        kind,
        code: None,
    };
    let answer = e
        .submit_native_queue(HASH, NqOp::Settle { items: vec![item] })
        .await;
    match answer.unwrap() {
        NqOut::Settled { results, .. } => (results[0].outcome, results[0].accepted_late),
        other => panic!("a settle answered {other:?}"),
    }
}

/// At `t == lease_deadline` a lease is still on time (`Extend` succeeds and
/// `Ack` is not late); 1 ms later `Extend` returns `Expired` and `Ack` is
/// accepted late.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_settle_at_the_exact_deadline_is_on_time_and_one_ms_later_is_late() {
    let (e, db, c) = clocked("nq-settle-deadline-boundary", QueueConfig::default()).await;
    let sent = vec![msg("a"), msg("b"), msg("c"), msg("d")];
    op(&e, send_op(sent)).await.unwrap();
    let d = claim(&e, 4).await;
    let deadline = c + 30_000;
    assert_eq!(d[0].token().initial_deadline, deadline);

    set_clock(&db, deadline).await;
    let extend = SettleKind::Extend { lease_ms: 10_000 };
    assert_eq!(
        settle_result(&e, d[0].token(), extend).await,
        (SettleOutcome::Ok, false),
        "extend at exact deadline"
    );
    assert_eq!(
        settle_result(&e, d[1].token(), SettleKind::Ack).await,
        (SettleOutcome::Ok, false),
        "ack at exact deadline is on time"
    );

    set_clock(&db, deadline + 1).await;
    assert_eq!(
        settle_result(&e, d[2].token(), extend).await,
        (SettleOutcome::Expired, false),
        "extend 1 ms past deadline expires"
    );
    assert_eq!(
        settle_result(&e, d[3].token(), SettleKind::Ack).await,
        (SettleOutcome::Ok, true),
        "ack 1 ms past deadline is accepted late"
    );
}
