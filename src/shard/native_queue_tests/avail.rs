//! The lane and the scheduled index (S3b-DESIGN §4-§5): an untaken
//! immediate message has no row but its page, and a claim leases it from
//! the page at the frontier; a scheduled message (a future `deliverAt`)
//! has a scheduled entry carrying its facts and, when small, its page, which
//! the stream then never holds.
#![cfg(test)]
use super::{HASH, claim, clocked, delivery, msg, op, send_op, set_clock, state};
use crate::native_queue::delivery::DState;
use crate::native_queue::rows::{MessageFacts, decode_scheduled};
use crate::native_queue::{INLINE_PAGE_MAX, NqOp, NqOut, QueueConfig, SendMessage, keys};

/// The family byte of every row under the queue's prefix, in key order.
async fn families(db: &slatedb::Db) -> Vec<u8> {
    let from = crate::keyspace::queue_row(&HASH, 17);
    let mut to = from.clone();
    *to.last_mut().unwrap() += 1;
    let mut rows = db.scan(from..to).await.unwrap();
    let mut out = Vec::new();
    while let Some(kv) = rows.next().await.unwrap() {
        out.push(kv.key[keys::FAMILY_AT]);
    }
    out
}

/// The ids a send gave its messages.
async fn send(e: &crate::shard::ShardEngine, messages: Vec<SendMessage>) -> Vec<u64> {
    match op(e, send_op(messages)).await.unwrap() {
        NqOut::Sent(sent) => sent.iter().map(|s| s.offset).collect(),
        other => panic!("a send answered {other:?}"),
    }
}

fn scheduled(body: &str, at: i64) -> SendMessage {
    SendMessage {
        deliver_at: Some(at),
        ..msg(body)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_untaken_immediate_message_has_no_row_but_its_page() {
    let (e, db, _c) = clocked("nq-lane-norow", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b"), msg("c")]))
        .await
        .unwrap();
    assert_eq!(
        families(&db).await,
        [keys::STATE],
        "the state row: no page, metadata, availability or marker"
    );
    let s = state(&db).await;
    assert_eq!((s.frontier, s.queued_messages), (0, 3));
    // The pages are the queue stream's: its pending row holds all three,
    // unsealed, and the unsealed index names the queue (S3b part 2).
    let raw = db
        .get(crate::spill::pending::pending_key(&HASH))
        .await
        .unwrap()
        .expect("the queue stream's pending row");
    let pages = crate::spill::pending::PendingPages::tiled(&raw, 0, 3).expect("[0, 3) exactly");
    assert_eq!(
        pages.from(0).map(|p| (p.0, p.1)).collect::<Vec<_>>(),
        [(0, 0), (1, 1), (2, 2)]
    );
    assert!(
        db.get(crate::shard::open_index::unsealed_key(&HASH))
            .await
            .unwrap()
            .is_some(),
        "the unsealed index names the queue"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_claim_leases_the_lane_from_its_page_and_moves_the_frontier() {
    let (e, db, c) = clocked("nq-lane-claim", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    let page = e.unsealed_page_for_tests(&HASH, 0).unwrap();
    let d = claim(&e, 1).await;
    assert_eq!(d.len(), 1);
    assert_eq!(
        (d[0].offset, d[0].enqueued_at, d[0].available_at),
        (0, c, c)
    );
    assert_eq!(
        d[0].page.as_deref(),
        Some(&page[..]),
        "the claim returns it"
    );
    let lease = delivery(&db, 0).await.expect("its lease");
    let facts = MessageFacts {
        enqueued_at: c,
        available_at: c,
        bytes: u32::try_from(page.len()).unwrap(),
    };
    assert_eq!(
        (lease.state, lease.facts(), lease.scheduled, lease.attempts),
        (DState::Leased { extended: false }, facts, false, 1)
    );
    assert!(lease.page.is_empty(), "the stream holds its page");
    let s = state(&db).await;
    assert_eq!(s.frontier, 1, "past the leased message only");
    assert_eq!(s.lane_expire_at, c + s.cfg.retention_ms);
}

/// A small scheduled message's entry holds its page, sealed at the message's id
/// as every page is at its offset, and the lease that takes it carries on with
/// it. No offset of the stream is taken: the id is none, and the immediate
/// message sent after it takes the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_small_scheduled_message_rides_in_its_scheduled_entry() {
    let (e, db, c) = clocked("nq-sched-inline", QueueConfig::default()).await;
    let at = c + 60_000;
    let first = state(&db).await.next_inline_id;
    let ids = send(
        &e,
        vec![scheduled("hello", at), msg("now"), scheduled("b", at)],
    )
    .await;
    let id = keys::INLINE_BIT + first;
    assert_eq!(ids, [id, 0, id + 1]);
    let entry = db.get(keys::by_time(&HASH, keys::AVAIL, at, id)).await;
    let entry = entry.unwrap().expect("its entry");
    let (facts, page) = decode_scheduled(at, &entry).unwrap();
    let raw = bytes::Bytes::copy_from_slice(page);
    let sealed = crate::crypto_page::CheckedPage::admit(raw.clone(), id).unwrap();
    assert_eq!(
        (facts.enqueued_at, facts.bytes, sealed.ts_ms()),
        (c, u32::try_from(page.len()).unwrap(), c)
    );
    let by_id = db.get(keys::by_offset(&HASH, keys::SCHEDULED_AT, id)).await;
    assert_eq!(by_id.unwrap().as_deref(), Some(&at.to_le_bytes()[..]));
    let d = claim(&e, 5).await;
    assert_eq!(d.iter().map(|d| d.offset).collect::<Vec<_>>(), [0]);
    let s = state(&db).await;
    assert_eq!((s.frontier, s.scheduled, s.cleanup_markers), (1, 2, 0));
    set_clock(&db, at).await;
    let d = claim(&e, 1).await;
    assert_eq!((d[0].offset, &d[0].page), (id, &Some(raw.clone())));
    let lease = delivery(&db, id).await.unwrap();
    assert!(lease.scheduled);
    assert_eq!((lease.available_at, lease.page), (at, raw));
}

/// Incompressible text (pages are compressed before sealing).
fn noise(n: usize) -> String {
    let mut x = 0x9E37_79B9_u32;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            char::from(b'!' + u8::try_from(x % 90).unwrap())
        })
        .collect()
}

/// A scheduled message whose page the stream holds.
fn large(at: i64) -> SendMessage {
    scheduled(&noise(2 * INLINE_PAGE_MAX), at)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_page_rides_inline_up_to_the_limit_exactly_and_not_a_byte_past_it() {
    let (e, db, c) = clocked("nq-avail-limit", QueueConfig::default()).await;
    let at = c + 60_000;
    // One send of every body size around the limit; each is its own page.
    let text = noise(2 * INLINE_PAGE_MAX);
    let sizes = INLINE_PAGE_MAX * 3 / 4..INLINE_PAGE_MAX * 5 / 4;
    let ids = send(&e, sizes.map(|n| scheduled(&text[..n], at)).collect()).await;
    let (mut at_limit, mut past) = (false, 0);
    for id in ids {
        let entry = db.get(keys::by_time(&HASH, keys::AVAIL, at, id)).await;
        let entry = entry.unwrap().unwrap();
        let (facts, carried) = decode_scheduled(at, &entry).unwrap();
        let bytes = usize::try_from(facts.bytes).unwrap();
        if id >= keys::INLINE_BIT {
            assert_eq!(carried.len(), bytes);
            assert!(bytes <= INLINE_PAGE_MAX, "{bytes} bytes ride inline");
            at_limit |= bytes == INLINE_PAGE_MAX;
        } else {
            assert_eq!((carried.len(), id), (0, past), "the stream's next offset");
            let page = e.unsealed_page_for_tests(&HASH, id).unwrap();
            assert_eq!(page.len(), bytes);
            assert!(bytes > INLINE_PAGE_MAX, "{bytes} bytes are the stream's");
            past += 1;
        }
    }
    assert!(at_limit && past != 0, "both sides of the limit were sent");
    assert_eq!(state(&db).await.cleanup_markers, past, "one marker each");
}

/// A scheduled message too large for its entry is the stream's: a marker holds
/// its offset for the frontier, which passes it without leasing, and the claim
/// that takes it when due leaves the page to be read by its offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_large_scheduled_message_is_a_marked_page_of_the_stream() {
    let (e, db, c) = clocked("nq-avail-large", QueueConfig::default()).await;
    let at = c + 60_000;
    let ids = send(&e, vec![large(at), msg("now")]).await;
    assert_eq!(ids, [0, 1]);
    assert_eq!(
        families(&db).await,
        [
            keys::AVAIL,
            keys::SCHEDULED_AT,
            keys::SKIP_SCHEDULED,
            keys::STATE
        ]
    );
    let page = e.unsealed_page_for_tests(&HASH, 0).unwrap();
    assert!(page.len() > INLINE_PAGE_MAX);
    let d = claim(&e, 5).await;
    assert_eq!(d.iter().map(|d| d.offset).collect::<Vec<_>>(), [1]);
    let s = state(&db).await;
    assert_eq!((s.frontier, s.cleanup_markers), (2, 0), "passed, unmarked");
    set_clock(&db, at).await;
    let d = claim(&e, 1).await;
    assert_eq!((d[0].offset, d[0].page.is_none()), (0, true));
    let lease = delivery(&db, 0).await.unwrap();
    assert!(lease.scheduled && lease.page.is_empty());
    assert_eq!(state(&db).await.inline_bytes, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_claim_sets_the_lanes_expiry_from_its_next_untaken_message() {
    let (e, db, c) = clocked("nq-avail-lane-expiry", QueueConfig::default()).await;
    let retention = QueueConfig::default().retention_ms;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    set_clock(&db, c + 1_000).await;
    op(&e, send_op(vec![msg("b")])).await.unwrap();
    assert_eq!(state(&db).await.lane_expire_at, c + retention);
    let d = claim(&e, 1).await;
    assert_eq!(d.iter().map(|v| v.offset).collect::<Vec<_>>(), [0]);
    let s = state(&db).await;
    assert_eq!(
        (s.frontier, s.lane_expire_at),
        (1, c + 1_000 + retention),
        "the lane next expires with the message the frontier now stands at"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_claim_at_a_due_scheduled_messages_retention_end_takes_it_into_the_gap() {
    let (e, db, c) = clocked("nq-avail-claim-expired", QueueConfig::default()).await;
    let retention = QueueConfig::default().retention_ms;
    let at = c + 60_000;
    let id = send(&e, vec![scheduled("late", at)]).await[0];
    let s = state(&db).await;
    assert_eq!(s.inline_bytes, s.queued_bytes, "the page rides inline");
    set_clock(&db, at + retention).await;
    assert!(
        claim(&e, 1).await.is_empty(),
        "an expired message is not leased"
    );
    let s = state(&db).await;
    let counts = (s.gap_count, s.counters.expired, s.scheduled, s.inline_bytes);
    assert_eq!(counts, (1, 1, 0, 0));
    assert_eq!((s.queued_messages, s.queued_bytes), (0, 0));
    let entry = db.get(keys::by_time(&HASH, keys::AVAIL, at, id)).await;
    assert!(entry.unwrap().is_none(), "its scheduled entry is gone");
    let by_offset = db.get(keys::by_offset(&HASH, keys::SCHEDULED_AT, id)).await;
    assert!(by_offset.unwrap().is_none(), "its by-offset row is gone");
}

/// A cancelled scheduled message at the frontier holds the frontier until the next claim passes
/// it; its page stays in the queue's stream until its chunk is retired (S3b-DESIGN §7.3).
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_cancelled_scheduled_message_at_the_frontier_is_passed_by_the_next_claim() {
    let (e, db, c) = clocked("nq-avail-cancel-at-frontier", QueueConfig::default()).await;
    let sent = vec![large(c + 60_000), msg("m")];
    op(&e, send_op(sent)).await.unwrap();
    let cancel = op(&e, NqOp::Cancel { offsets: vec![0] }).await;
    assert_eq!(cancel.unwrap().count(), 1);
    assert!(
        e.unsealed_page_for_tests(&HASH, 0).is_some(),
        "page 0 stays"
    );
    assert_eq!(state(&db).await.frontier, 0);
    let d = claim(&e, 1).await;
    assert_eq!(d.iter().map(|v| v.offset).collect::<Vec<_>>(), [1]);
    assert_eq!(state(&db).await.frontier, 2);
    assert!(
        e.unsealed_page_for_tests(&HASH, 0).is_some(),
        "passed, it stays in the stream"
    );
}

/// An open delivery that ends with the frontier at its offset leaves the frontier there, and the
/// next claim passes it and leases the next message; the page stays in the queue's stream until
/// its chunk is retired (S3b-DESIGN §7.3).
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_delivery_ending_at_the_frontier_is_passed_by_the_next_claim() {
    let (e, db, c) = clocked("nq-avail-end-at-frontier", QueueConfig::default()).await;
    let mut sent: Vec<SendMessage> = (0..18).map(|i| msg(&format!("m{i}"))).collect();
    sent.push(large(c + 1));
    op(&e, send_op(sent)).await.unwrap();
    let cancel = NqOp::Cancel {
        offsets: (0..18).collect(),
    };
    assert_eq!(op(&e, cancel).await.unwrap().count(), 18);
    set_clock(&db, c + 1).await;
    let d = claim(&e, 1).await;
    assert_eq!(d.iter().map(|v| v.offset).collect::<Vec<_>>(), [18]);
    assert_eq!(
        state(&db).await.frontier,
        18,
        "the frontier stands at the leased message"
    );
    let ack = vec![(18, d[0].lease_gen, crate::native_queue::SettleKind::Ack)];
    op(&e, super::settle(ack)).await.unwrap();
    assert!(
        e.unsealed_page_for_tests(&HASH, 18).is_some(),
        "page 18 stays"
    );
    op(&e, send_op(vec![msg("next")])).await.unwrap();
    let d = claim(&e, 1).await;
    assert_eq!(d.iter().map(|v| v.offset).collect::<Vec<_>>(), [19]);
    assert!(
        e.unsealed_page_for_tests(&HASH, 18).is_some(),
        "passed, it stays in the stream"
    );
}

/// A claim of `max` carrying `prepared` pages, as a handler submits it.
fn claim_prepared(max: usize, prepared: Vec<(u64, bytes::Bytes)>) -> NqOp {
    NqOp::Claim {
        settle: Vec::new(),
        max,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared,
    }
}

/// The lane's sealed pages from `from`, as a claim's handler reads them
/// (`application::queues::delivery::prepare_lane`).
async fn sealed_pages(
    e: &crate::shard::ShardEngine,
    from: u64,
    to: u64,
) -> Vec<(u64, bytes::Bytes)> {
    let handle = e.stream_handle(HASH).await.unwrap();
    let window = crate::shard::RingScan {
        from,
        to,
        max_bytes: usize::MAX,
    };
    let read = e
        .read_stream_window(&handle, window, None, crate::shard::Deliver::Durable)
        .await
        .unwrap();
    read.frames
        .iter()
        .map(|s| (s.first(), s.page().raw().clone()))
        .collect()
}

/// Once a seal takes a backlog's pages, the committer holds none of them:
/// a claim with nothing prepared leases nothing from the lane and moves no
/// frontier, and one whose handler prepared the sealed pages leases them
/// from the frontier on, serving a prepared page only at its own offset
/// and dropping one the frontier has passed (S3b-DESIGN §6.2-§6.3).
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sealed_lane_is_leased_from_the_pages_its_handler_prepared() {
    let (e, db, _c) = clocked("nq-lane-sealed", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b"), msg("c")]))
        .await
        .unwrap();
    e.seal_once(crate::shard::seal::Trigger::Requested)
        .await
        .unwrap();
    assert!(e.unsealed_page_for_tests(&HASH, 0).is_none(), "sealed");
    let none = op(&e, claim_prepared(1, Vec::new())).await.unwrap();
    assert!(
        matches!(&none, NqOut::Claimed { deliveries, .. } if deliveries.is_empty()),
        "{none:?}"
    );
    assert_eq!(state(&db).await.frontier, 0, "nothing passed unread");
    let prepared = sealed_pages(&e, 0, 3).await;
    assert_eq!(prepared.iter().map(|p| p.0).collect::<Vec<_>>(), [0, 1, 2]);
    let NqOut::Claimed { deliveries, .. } =
        op(&e, claim_prepared(2, prepared.clone())).await.unwrap()
    else {
        panic!("a claim answers deliveries");
    };
    assert_eq!(
        deliveries.iter().map(|d| d.offset).collect::<Vec<_>>(),
        [0, 1]
    );
    assert_eq!(deliveries[0].page.as_deref(), Some(&prepared[0].1[..]));
    // The same prepared window again: 0 and 1 are behind the frontier and
    // dropped; 2 is served.
    let NqOut::Claimed { deliveries, .. } = op(&e, claim_prepared(2, prepared)).await.unwrap()
    else {
        panic!("a claim answers deliveries");
    };
    assert_eq!(deliveries.iter().map(|d| d.offset).collect::<Vec<_>>(), [2]);
    assert_eq!(state(&db).await.frontier, 3);
}
