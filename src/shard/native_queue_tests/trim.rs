//! A live queue's trim (S3b-DESIGN §4.3, §7.3, §7.4; part 2 step 3): the
//! gc retires a queue's sealed chunks from its first one on, each once it
//! lies behind the frontier and nothing references it, up to the first that
//! must stay; it decrements their objects and records the prefix it released
//! in the queue's Trimming row. Every row is asserted exactly: the refcounts,
//! `'H'`, the hints and the cursor.
#![cfg(test)]
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::{HASH, clocked, msg, op, send_op, set_clock, settle};
use crate::dst::{FaultStore, ObjClass, StoreOp};
use crate::native_queue::{
    DeliveryView, NqOp, NqOut, QueueConfig, SendMessage, SettleItem, SettleKind, hints, keys,
};
use crate::shard::ShardEngine;
use crate::shard::seal::test_hooks::Hold;
use crate::spill::gc::{self, Head, HeadState};

/// Seal what the queue holds unsealed: one more chunk.
async fn seal(e: &Arc<ShardEngine>) {
    e.seal_once(crate::shard::seal::Trigger::Requested)
        .await
        .unwrap();
}

/// A scheduled message too large for its entry: its page is the stream's.
fn large(at: i64) -> SendMessage {
    SendMessage {
        deliver_at: Some(at),
        ..msg(&super::reads::noise(4_096, 7))
    }
}

/// Send `body` and seal it alone: each message its own chunk.
async fn send_sealed(e: &Arc<ShardEngine>, m: SendMessage) {
    op(e, send_op(vec![m])).await.unwrap();
    seal(e).await;
}

/// What a claim of up to `max` of the queue `hash` leases, the lane's sealed
/// pages prepared.
async fn leased_of(e: &ShardEngine, hash: [u8; 16], max: usize) -> Vec<DeliveryView> {
    let (prepared, _) = e.prepare_queue_pages(hash, usize::MAX).await.unwrap();
    let claim = NqOp::Claim {
        settle: Vec::new(),
        max,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared,
    };
    let claimed = e.submit_native_queue(hash, claim).await.unwrap();
    let NqOut::Claimed { deliveries, .. } = claimed else {
        panic!("a claim answers deliveries");
    };
    deliveries
}

/// The offsets and generations a claim of up to `max` leases.
async fn claim(e: &ShardEngine, max: usize) -> Vec<(u64, u32)> {
    let leased = leased_of(e, HASH, max).await;
    leased.iter().map(|d| (d.offset, d.lease_gen)).collect()
}

async fn ack(e: &ShardEngine, leases: &[(u64, u32)]) {
    let items = leases
        .iter()
        .map(|&(o, g)| (o, g, SettleKind::Ack))
        .collect();
    op(e, settle(items)).await.unwrap();
}

/// The live chunks of the queue, by offset span, with their objects'
/// remaining chunk counts (0 when the `'R'` row is gone).
async fn chunks(e: &ShardEngine) -> Vec<((u64, u64), u64)> {
    let mut out = Vec::new();
    for c in e.live_chunks(HASH).await.unwrap() {
        let raw = e.db.get(gc::refcount_key(c.object)).await.unwrap();
        let live = raw
            .as_deref()
            .and_then(gc::decode_refcount)
            .map_or(0, |r| r.live_chunks);
        out.push(((c.first, c.last), live));
    }
    out
}

/// The spans of the queue's live chunks.
async fn spans(e: &ShardEngine) -> Vec<(u64, u64)> {
    chunks(e).await.iter().map(|c| c.0).collect()
}

async fn head(e: &ShardEngine) -> Option<Head> {
    e.head_row(&HASH).await.unwrap()
}

async fn hint_count(e: &ShardEngine) -> usize {
    let (from, to) = hints::key_range();
    let mut scan = e.db.scan(from..to).await.unwrap();
    let mut n = 0;
    while scan.next().await.unwrap().is_some() {
        n += 1;
    }
    n
}

/// Three sealed chunks, one message each. The claim leases 0 and 1; only
/// 0 is acked: the pass retires chunk 0 (behind the frontier, unreferenced)
/// and stops at chunk 1 (an open delivery), so it never looks at chunk 2
/// (ahead of the frontier). Its batch deletes the hints it read and writes the
/// cursor and a Trimming row whose prefix stands after chunk 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_pass_retires_exactly_the_unreferenced_chunks_behind_the_frontier() {
    let (e, _db, _c) = clocked("nq-trim-retire", QueueConfig::default()).await;
    for body in ["a", "b", "c"] {
        send_sealed(&e, msg(body)).await;
    }
    let leased = claim(&e, 2).await;
    assert_eq!(leased.iter().map(|l| l.0).collect::<Vec<_>>(), [0, 1]);
    ack(&e, &leased[..1]).await;
    assert!(hint_count(&e).await > 0, "the seals and the claim hinted");
    let report = e.trim_pass().await.unwrap();
    assert_eq!((report.examined, report.released), (2, 1));
    assert_eq!(
        chunks(&e).await,
        [((0, 0), 0), ((1, 1), 1), ((2, 2), 1)],
        "chunk 0's object reaches zero; 1 and 2 keep theirs"
    );
    assert_eq!(head(&e).await, Some(Head::trimming(2, 1)));
    assert_eq!(hint_count(&e).await, 0, "every hint consumed");
    assert!(e.db.get(hints::cursor_key()).await.unwrap().is_some());
    let again = e.trim_pass().await.unwrap();
    assert_eq!(again, Default::default(), "nothing hinted: nothing read");
}

/// The first chunk something still needs holds every chunk after it, acked or
/// not: the pass examines it alone, gives nothing back and writes no `'H'`
/// row. Once it resolves, its own hint walks the queue from the prefix, so the
/// chunks whose hints the earlier pass consumed go with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn held_prefix_blocks_later_acked_chunks_until_prefix_resolves() {
    let (e, _db, _c) = clocked("nq-trim-held", QueueConfig::default()).await;
    for body in ["a", "b", "c"] {
        send_sealed(&e, msg(body)).await;
    }
    let leased = claim(&e, 3).await;
    assert_eq!(leased.iter().map(|l| l.0).collect::<Vec<_>>(), [0, 1, 2]);
    ack(&e, &leased[1..]).await;
    let report = e.trim_pass().await.unwrap();
    assert_eq!((report.examined, report.released), (1, 0));
    assert_eq!((head(&e).await, hint_count(&e).await), (None, 0));
    assert_eq!(chunks(&e).await, [((0, 0), 1), ((1, 1), 1), ((2, 2), 1)]);
    ack(&e, &leased[..1]).await;
    let report = e.trim_pass().await.unwrap();
    assert_eq!((report.examined, report.released), (3, 3));
    assert_eq!(head(&e).await, Some(Head::trimming(3, 3)));
    assert_eq!(chunks(&e).await, [((0, 0), 0), ((1, 1), 0), ((2, 2), 0)]);
}

/// A chunk is given back whole or not at all: while the frontier stands at or
/// before its last message it stays, though nothing references it. One chunk
/// of three messages is examined and kept before any is taken, and with two
/// taken and acked; acked to its end it goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_chunk_the_frontier_has_not_passed_whole_is_kept() {
    let (e, _db, _c) = clocked("nq-trim-inside", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b"), msg("c")]))
        .await
        .unwrap();
    seal(&e).await;
    let report = e.trim_pass().await.unwrap();
    assert_eq!((report.examined, report.released), (1, 0), "all untaken");
    ack(&e, &claim(&e, 2).await).await;
    let report = e.trim_pass().await.unwrap();
    assert_eq!((report.examined, report.released), (1, 0), "2 is untaken");
    assert_eq!(
        (chunks(&e).await, head(&e).await),
        (vec![((0, 2), 1)], None)
    );
    ack(&e, &claim(&e, 1).await).await;
    let report = e.trim_pass().await.unwrap();
    assert_eq!((report.examined, report.released), (1, 1));
    assert_eq!(head(&e).await, Some(Head::trimming(3, 3)));
}

/// No purge acts on a Trimming row, though it owes chunks below its head
/// (an open delivery holds one there): purging it would delete the queue's
/// rows and decrement a chunk a lease still reads (control 3). A purge
/// request turns it into Requested with its prefix kept, so what the trim
/// decremented stays decremented (§5.9, §7.4).
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_purge_leaves_a_trimming_queue_alone_until_a_request_which_keeps_its_prefix() {
    let (e, _db, _c) = clocked("nq-trim-purge", QueueConfig::default()).await;
    for body in ["a", "b", "c"] {
        send_sealed(&e, msg(body)).await;
    }
    let leased = claim(&e, 2).await;
    ack(&e, &leased[..1]).await;
    e.trim_pass().await.unwrap();
    assert_eq!(head(&e).await, Some(Head::trimming(2, 1)), "it owes [1, 2)");
    assert_eq!(
        e.purge_due().await.unwrap(),
        0,
        "a Trimming row waits for no purge"
    );
    assert_eq!(
        chunks(&e).await,
        [((0, 0), 0), ((1, 1), 1), ((2, 2), 1)],
        "the leased chunk keeps its count"
    );
    e.request_purge(HASH, 0).await.unwrap();
    let requested = head(&e).await.unwrap();
    assert_eq!(
        (requested.state, requested.head, requested.reclaimed),
        (HeadState::Requested, 2, 1),
        "the prefix the trim reached is kept"
    );
}

/// A purge request keeps the prefix the trim reached, so the folds' view keeps
/// it too: after the request a fold still drops the entries of the released
/// chunks, in every `'H'` state, as a split's recount does (TLA-047's view,
/// control `nc_prefix_view_by_state`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_fold_after_a_purge_request_still_drops_what_the_trim_released() {
    let (e, _db, _c) = clocked("nq-trim-requested-fold", QueueConfig::default()).await;
    for body in ["a", "b", "c"] {
        send_sealed(&e, msg(body)).await;
    }
    let leased = claim(&e, 3).await;
    ack(&e, &leased[..2]).await;
    e.trim_pass().await.unwrap();
    assert_eq!(head(&e).await, Some(Head::trimming(3, 2)));
    e.request_purge(HASH, 0).await.unwrap();
    let requested = head(&e).await.unwrap();
    assert_eq!(
        (requested.state, requested.head, requested.reclaimed),
        (HeadState::Requested, 3, 2)
    );
    let released = e.reclaimed_heads([HASH]).await.unwrap();
    assert_eq!(released.get(&HASH), Some(&2));
    e.fold_once().await.unwrap();
    assert_eq!(spans(&e).await, [(2, 2)], "the leased chunk alone");
}

/// A fold drops the entries of the prefix a trim released and no other (F2,
/// `kept_entries`): of four chunks, 0 goes and 1 is held, so the index keeps
/// 1 and what follows it, the acked 2 too, whose chunk still counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_fold_drops_the_released_prefix_and_keeps_every_chunk_from_the_held_one_on() {
    let (e, _db, _c) = clocked("nq-trim-fold-prefix", QueueConfig::default()).await;
    for body in ["a", "b", "c", "d"] {
        send_sealed(&e, msg(body)).await;
    }
    let leased = claim(&e, 4).await;
    ack(&e, &[leased[0], leased[2]]).await;
    e.trim_pass().await.unwrap();
    assert_eq!(head(&e).await, Some(Head::trimming(4, 1)));
    e.fold_once().await.unwrap();
    assert_eq!(
        chunks(&e).await,
        [((1, 1), 1), ((2, 2), 1), ((3, 3), 1)],
        "each counted once"
    );
}

/// **The cleaner's read of a chunk's hold** (S3b-DESIGN §7.4; the cleaner
/// ruling of 2026-11-16, Q2, T1). Four seals: `a` alone; `b` with a
/// scheduled `s`; `d` with `e`; `g` alone. A claim of three leases `a`, `b`
/// and `d` (the frontier passes `s`, stops inside `[3, 4]`), then `a` is
/// acked. At the queue's clock `c`: `[0, 0]` is free; `[1, 2]` holds the
/// larger of `b`'s lease and the scheduled `s`, `c + 2r + f`; `[3, 4]`,
/// which the frontier is inside, and the backlog `[5, 5]` hold `c + r + f`.
/// A hash with no queue state row is an ordinary stream, and a deleting
/// queue is the purge's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_cleaners_read_gives_each_chunk_its_latest_hold() {
    use crate::shard::seal::gc::trim::{Hold, QueueView};
    const NEIGHBOUR: [u8; 16] = [7; 16];
    let (e, _db, c) = clocked("nq-trim-hold", QueueConfig::default()).await;
    let cfg = QueueConfig::default();
    let (r, f) = (cfg.retention_ms, cfg.failure_retention_ms);
    send_sealed(&e, msg("a")).await;
    op(&e, send_op(vec![msg("b"), large(c + 3_600_000)]))
        .await
        .unwrap();
    seal(&e).await;
    op(&e, send_op(vec![msg("d"), msg("e")])).await.unwrap();
    seal(&e).await;
    send_sealed(&e, msg("g")).await;
    let leased = claim(&e, 3).await;
    let offsets: Vec<u64> = leased.iter().map(|l| l.0).collect();
    assert_eq!(offsets, [0, 1, 3]);
    ack(&e, &leased[..1]).await;
    let QueueView::Live(q) = e.queue_view(&HASH).await.unwrap() else {
        panic!("a live queue");
    };
    let mut holds = Vec::new();
    for span in [(0, 0), (1, 2), (3, 4), (5, 5)] {
        holds.push(e.chunk_hold(&HASH, q, span, c).await.unwrap());
    }
    let (late, backlog) = (Hold::Until(c + 2 * r + f), Hold::Until(c + r + f));
    assert_eq!(holds, [Hold::Free, late, backlog, backlog]);
    assert_eq!(e.queue_view(&NEIGHBOUR).await.unwrap(), QueueView::NotQueue);
    let create = NqOp::Create {
        cfg,
        project: super::owner(),
    };
    e.submit_native_queue(NEIGHBOUR, create).await.unwrap();
    e.submit_native_queue(NEIGHBOUR, NqOp::BeginDelete)
        .await
        .unwrap();
    assert_eq!(e.queue_view(&NEIGHBOUR).await.unwrap(), QueueView::Deleting);
}

/// A chunk is held to the latest end of a cycle among its deliveries, whichever
/// row each is in. Four messages sent ten milliseconds apart, all leased, then
/// 1 failed and 3 due again: every further one of them holds the span longer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_chunk_is_held_to_the_latest_cycle_of_its_leases_and_deliveries() {
    let (e, db, c) = clocked("nq-trim-cycles", QueueConfig::default()).await;
    let sent: Vec<i64> = (0..4).map(|n| c + 10 * n).collect();
    for at in &sent {
        set_clock(&db, *at).await;
        op(&e, send_op(vec![msg("m")])).await.unwrap();
    }
    let leased = claim(&e, 4).await;
    assert_eq!(leased.len(), 4);
    let later = SettleKind::Retry {
        delay_ms: Some(1_000),
    };
    let ends = vec![(1, leased[1].1, SettleKind::Fail), (3, leased[3].1, later)];
    op(&e, settle(ends)).await.unwrap();
    let refs = e.queue_refs(&HASH).await.unwrap().expect("a live queue");
    let retention = QueueConfig::default().retention_ms;
    for (n, at) in sent.iter().enumerate() {
        let end = u64::try_from(n).unwrap() + 1;
        let last = refs.last_cycle_in(0, end).await.unwrap();
        assert_eq!(last, Some(at + retention), "[0, {end})");
    }
    assert_eq!(refs.last_cycle_in(4, 5).await.unwrap(), None);
}

/// Make every message of the queue sealed, leased and acked: `n` chunks,
/// one each, nothing holding them.
async fn n_acked_chunks(e: &Arc<ShardEngine>, n: usize) {
    for i in 0..n {
        send_sealed(e, msg(&format!("m{i}"))).await;
    }
    let leased = claim(e, n).await;
    assert_eq!(leased.len(), n);
    ack(e, &leased).await;
}

/// A pass examines at most `trim_chunks` chunks and hints the rest again
/// (§7.3): four retirable chunks with a cap of two take two passes, the
/// first leaving exactly one new hint, the second none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_pass_over_its_chunk_cap_hints_the_rest_again() {
    let (e, _db, _c) = clocked("nq-trim-cap", QueueConfig::default()).await;
    e.gc_state().configure(|s| s.trim_chunks = 2);
    n_acked_chunks(&e, 4).await;
    let first = e.trim_pass().await.unwrap();
    assert_eq!((first.examined, first.released), (2, 2));
    assert_eq!(hint_count(&e).await, 1, "the two left, hinted again");
    assert_eq!(head(&e).await, Some(Head::trimming(4, 2)));
    let second = e.trim_pass().await.unwrap();
    assert_eq!((second.hints, second.examined, second.released), (1, 2, 2));
    assert_eq!(
        (hint_count(&e).await, head(&e).await),
        (0, Some(Head::trimming(4, 4)))
    );
}

/// A pass whose batch fails after its reads writes nothing: the engine
/// closes, and a fresh engine on the same log redoes it from the same rows
/// to the same result, its objects counted down exactly once (§7.3: no
/// state of a pass lives outside its batch).
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_pass_whose_batch_fails_is_redone_from_its_rows_alone() {
    const NAME: &str = "nq-trim-crash";
    let (e, db, _c) = clocked(NAME, QueueConfig::default()).await;
    n_acked_chunks(&e, 2).await;
    let before = chunks(&e).await;
    let hints = hint_count(&e).await;
    let fold = &e.layout.seal.fold.hooks;
    fold.fail_next_batch
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(e.trim_pass().await.is_err(), "the batch fails");
    assert_eq!(
        (hint_count(&e).await, head(&e).await),
        (hints, None),
        "nothing written"
    );
    let store = e.data_store().clone();
    drop(e);
    let e = ShardEngine::start(
        NAME.to_owned(),
        db.clone(),
        store,
        crate::shard::ShardConfig::default(),
        None,
        Default::default(),
    );
    e.seal_ready().await.expect("the open's rebuild");
    assert_eq!(chunks(&e).await, before, "the counts as they were");
    let report = e.trim_pass().await.unwrap();
    assert_eq!(report.released, 2);
    assert_eq!(chunks(&e).await, [((0, 0), 0), ((1, 1), 0)]);
    assert_eq!(e.trim_pass().await.unwrap().released, 0, "once");
}

/// A seal in flight (its entries published, its commit not yet applied)
/// holds a chunk whose object counts nothing yet: a pass that names it,
/// even at the prefix, leaves it alone (else its decrement finds no `'R'`
/// row and the whole batch is refused as inexact); once the seal commits,
/// its own hint lets the next pass give it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_chunk_of_a_seal_in_flight_is_never_given_back() {
    let (e, _db, _c) = clocked("nq-trim-flight", QueueConfig::default()).await;
    n_acked_chunks(&e, 1).await;
    e.trim_pass().await.unwrap();
    assert_eq!(head(&e).await, Some(Head::trimming(1, 1)));
    op(&e, send_op(vec![msg("late")])).await.unwrap();
    let hold = crate::shard::seal::test_hooks::Hold::new();
    *e.layout.seal.hooks.after_publish.lock().unwrap() = Some(hold.clone());
    let pass = async {
        hold.wait_entered().await;
        // Claim and ack while the chunk's seal is still in flight (published
        // in the directory, not yet committed).
        let leased = claim(&e, 1).await;
        ack(&e, &leased).await;
        // A hint naming the in-flight chunk at the prefix (as a racing
        // batch could leave one), drawn from the shard's sequence.
        let row = hints::encode(&[(1, 2)]);
        let gseq = e.next_trim_seq();
        e.db.put(hints::key(gseq, &HASH), row).await.unwrap();
        e.db.flush().await.unwrap();
        let report = e.trim_pass().await.unwrap();
        *e.layout.seal.hooks.after_publish.lock().unwrap() = None;
        hold.release();
        report
    };
    let (sealed, report) = tokio::join!(seal(&e), pass);
    let () = sealed;
    assert_eq!(
        (report.examined, report.released),
        (0, 0),
        "nothing of it examined"
    );
    assert_eq!(head(&e).await, Some(Head::trimming(1, 1)));
    assert_eq!(
        e.trim_pass().await.unwrap().released,
        1,
        "the seal's own hint"
    );
    assert_eq!(head(&e).await, Some(Head::trimming(2, 2)));
}

/// The live chunks the `'R'` row of `object` counts (0 once it is gone).
async fn counted(e: &ShardEngine, object: crate::spill::object::ObjectId) -> u64 {
    let raw = e.db.get(gc::refcount_key(object)).await.unwrap();
    raw.as_deref()
        .and_then(gc::decode_refcount)
        .map_or(0, |r| r.live_chunks)
}

/// **A purge decrements no chunk the trim already released** (S3b-DESIGN
/// §5.9, F4; TLA-047 control 8). Two queues share an object: one seal takes
/// the queue's first message and the neighbour queue's one message. The
/// queue's first message is acked and its second stays leased, so the trim
/// releases the shared object's queue chunk and the object counts only the
/// neighbour's. The queue is then deleted and purged: the request keeps the
/// prefix and the purge decrements only the queue's other chunk, so the shared
/// object keeps the neighbour's count of 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_purge_decrements_no_chunk_the_trim_released() {
    const NEIGHBOUR: [u8; 16] = [7; 16];
    let (e, _db, _c) = clocked("nq-trim-purge-shared", QueueConfig::default()).await;
    let neighbour = |op| e.submit_native_queue(NEIGHBOUR, op);
    let create = NqOp::Create {
        cfg: QueueConfig::default(),
        project: super::owner(),
    };
    neighbour(create).await.unwrap();
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    neighbour(send_op(vec![msg("n")])).await.unwrap();
    seal(&e).await;
    send_sealed(&e, msg("b")).await;
    let shared = e.live_chunks(NEIGHBOUR).await.unwrap()[0].object;
    assert_eq!(
        counted(&e, shared).await,
        2,
        "the queue's chunk [0, 0] and the neighbour's"
    );
    let leased = claim(&e, 2).await;
    ack(&e, &leased[..1]).await;
    e.trim_pass().await.unwrap();
    assert_eq!(head(&e).await, Some(Head::trimming(2, 1)));
    assert_eq!(
        counted(&e, shared).await,
        1,
        "the trim released the queue's chunk"
    );
    op(&e, NqOp::BeginDelete).await.unwrap();
    let mut done = false;
    for _ in 0..100 {
        if matches!(
            op(
                &e,
                NqOp::DeleteStep {
                    max_rows: 64,
                    seal_stream: false,
                },
            )
            .await
            .unwrap(),
            NqOut::DeleteStepped { remaining: false }
        ) {
            done = true;
            break;
        }
    }
    assert!(done, "delete never finished");
    let kept = head(&e).await;
    assert_eq!(kept, Some(Head::trimming(2, 1)), "the delete leaves it");
    e.request_purge(HASH, 0).await.unwrap();
    let outcome = e.purge_stream_at(HASH, u64::MAX).await.unwrap();
    assert!(
        matches!(
            outcome,
            crate::shard::seal::gc::purge::PurgeOutcome::Reclaimed { chunks: 1 }
        ),
        "{outcome:?}"
    );
    assert_eq!(
        counted(&e, shared).await,
        1,
        "the neighbour's chunk still counts"
    );
    let done = head(&e).await.unwrap();
    assert_eq!((done.state, done.reclaimed), (HeadState::Purged, done.head));
}

/// Delete the queue `hash` to its end, then purge it at once: the purge's outcome.
async fn delete_and_purge(
    e: &Arc<ShardEngine>,
    hash: [u8; 16],
) -> crate::shard::seal::gc::purge::PurgeOutcome {
    let step = |op| e.submit_native_queue(hash, op);
    step(NqOp::BeginDelete).await.unwrap();
    let mut done = false;
    for _ in 0..100 {
        if matches!(
            step(NqOp::DeleteStep {
                max_rows: 64,
                seal_stream: false,
            })
            .await
            .unwrap(),
            NqOut::DeleteStepped { remaining: false }
        ) {
            done = true;
            break;
        }
    }
    assert!(done, "delete never finished");
    e.request_purge(hash, 0).await.unwrap();
    e.purge_stream_at(hash, u64::MAX).await.unwrap()
}

/// **A deleted queue's purge reclaims every chunk up to its stream's next
/// offset and deletes its tail** (S3b-DESIGN §5.9 step 4.2). A queue never
/// trimmed (no `'H'` row) holds three sealed chunks: one acked, one leased,
/// one untaken. Deleted and purged, its first step puts the head at the
/// stream's next offset, 3, and deletes the queue's tail; the second
/// decrements all three chunks, so each object reaches zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_deleted_queues_purge_reclaims_every_chunk_up_to_its_next_offset() {
    let (e, db, _c) = clocked("nq-trim-purge-next", QueueConfig::default()).await;
    for body in ["a", "b", "c"] {
        send_sealed(&e, msg(body)).await;
    }
    let objects: Vec<_> = e
        .live_chunks(HASH)
        .await
        .unwrap()
        .iter()
        .map(|c| c.object)
        .collect();
    assert_eq!(objects.len(), 3, "one chunk per seal");
    let leased = claim(&e, 2).await;
    ack(&e, &leased[..1]).await;
    let outcome = delete_and_purge(&e, HASH).await;
    assert!(
        matches!(
            outcome,
            crate::shard::seal::gc::purge::PurgeOutcome::Reclaimed { chunks: 3 }
        ),
        "{outcome:?}"
    );
    let done = head(&e).await.unwrap();
    assert_eq!(
        (done.state, done.head, done.reclaimed),
        (HeadState::Purged, 3, 3)
    );
    for id in &objects {
        assert_eq!(counted(&e, *id).await, 0, "{id:?}");
    }
    let tail = db.get(crate::shard::tail_key(&HASH)).await.unwrap();
    assert!(tail.is_none(), "the queue's tail is gone");
}

/// A purge request on a trimmed queue sets its instant once: the Trimming
/// row becomes Requested at the request's close instant plus the purge
/// delay, and a later request keeps the row as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_purge_request_sets_a_trimmed_queues_instant_once() {
    let (e, _db, _c) = clocked("nq-trim-purge-instant", QueueConfig::default()).await;
    for body in ["a", "b"] {
        send_sealed(&e, msg(body)).await;
    }
    ack(&e, &claim(&e, 1).await).await;
    e.trim_pass().await.unwrap();
    assert_eq!(head(&e).await.unwrap().state, HeadState::Trimming);
    let delay = u64::try_from(e.gc_state().settings().purge_delay.as_millis()).unwrap();
    e.request_purge(HASH, 5_000).await.unwrap();
    let first = head(&e).await.unwrap();
    assert_eq!(
        (first.state, first.not_before_ms),
        (HeadState::Requested, 5_000 + delay)
    );
    e.request_purge(HASH, 9_000).await.unwrap();
    assert_eq!(head(&e).await, Some(first), "a Requested row is kept");
}

/// A pass reads at most `trim_hints` hint rows: two seals' hints take two
/// passes, one each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_pass_reads_at_most_its_hint_budget() {
    let (e, _db, _c) = clocked("nq-trim-hint-budget", QueueConfig::default()).await;
    e.gc_state().configure(|s| s.trim_hints = 1);
    for body in ["a", "b"] {
        send_sealed(&e, msg(body)).await;
    }
    assert_eq!(hint_count(&e).await, 2);
    for left in [1, 0] {
        assert_eq!(e.trim_pass().await.unwrap().hints, 1);
        assert_eq!(hint_count(&e).await, left);
    }
}

/// A pass leaves a queue the purge owns alone: once a purge request turned
/// its Trimming row Requested, an ack's hint releases nothing and the row
/// stays Requested.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_pass_releases_nothing_of_a_queue_whose_purge_was_requested() {
    let (e, _db, _c) = clocked("nq-trim-requested", QueueConfig::default()).await;
    for body in ["a", "b", "c"] {
        send_sealed(&e, msg(body)).await;
    }
    let leased = claim(&e, 3).await;
    ack(&e, &leased[..1]).await;
    e.trim_pass().await.unwrap();
    e.request_purge(HASH, 0).await.unwrap();
    ack(&e, &leased[1..2]).await;
    let report = e.trim_pass().await.unwrap();
    assert_eq!((report.hints, report.released), (1, 0));
    assert_eq!(head(&e).await.unwrap().state, HeadState::Requested);
    assert_eq!(chunks(&e).await[1], ((1, 1), 1), "chunk 1 keeps its count");
}

/// A pass examines a queue's chunks from its prefix to the first one that
/// must stay, whatever its hints name: of four, chunk 0 alone while it is
/// untaken and while it is leased though 1 is acked; once 0 is acked, 0 and 1
/// go and the untaken 2 ends the walk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_pass_examines_no_chunk_past_the_first_that_must_stay() {
    let (e, _db, _c) = clocked("nq-trim-examined", QueueConfig::default()).await;
    for body in ["a", "b", "c", "d"] {
        send_sealed(&e, msg(body)).await;
    }
    let first = e.trim_pass().await.unwrap();
    assert_eq!((first.examined, first.released), (1, 0), "the seals' hints");
    let leased = claim(&e, 2).await;
    for (acked, want) in [(&leased[1..], (1, 0)), (&leased[..1], (3, 2))] {
        ack(&e, acked).await;
        let report = e.trim_pass().await.unwrap();
        assert_eq!((report.examined, report.released), want);
    }
    assert_eq!(head(&e).await, Some(Head::trimming(2, 2)));
}

/// `clocked` over a fault store whose WAL writes a test can hold, the gc's
/// own passes off: the engine, its database, the clock and the store.
async fn clocked_on_faults(
    name: &str,
) -> (Arc<ShardEngine>, Arc<slatedb::Db>, i64, Arc<FaultStore>) {
    let inner = Arc::new(object_store::memory::InMemory::new());
    let store = FaultStore::new(inner, 0x7A1, crate::dst::FaultProfile::clean());
    let db = crate::keyspace::db_builder(name, store.clone());
    let db = Arc::new(db.build().await.unwrap());
    let e = ShardEngine::start(
        name.to_owned(),
        db.clone(),
        store.clone(),
        crate::shard::ShardConfig::default(),
        None,
        Default::default(),
    );
    e.gc_state().configure(|s| s.auto = false);
    super::create(&e, QueueConfig::default()).await;
    let c = crate::shard::now_ms() + crate::native_queue::DAY_MS;
    super::set_clock(&db, c).await;
    (e, db, c, store)
}

/// Park every WAL write until `release_hold`: what is written from now on
/// is in memory, not durable.
fn hold_the_wal(store: &FaultStore) {
    store.hold_class(StoreOp::Put, ObjClass::Wal, 1_000);
}

/// Waits, two seconds at most, until `ready` answers true.
async fn until<F: Future<Output = bool>>(what: &str, mut ready: impl FnMut() -> F) {
    for _ in 0..200 {
        if ready().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what}: not within two seconds");
}

/// Whether memory holds exactly `n` hint rows.
async fn hints_now(e: &ShardEngine, n: usize) -> bool {
    hint_count(e).await == n
}

/// **A pass reads only durable hints** (S3b-DESIGN §7.4): an ack whose
/// WAL write has not landed puts a hint only memory holds; the pass reads
/// none, so it writes nothing and waits for no WAL write. Once the WAL
/// lands, the next pass releases the acked chunk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_pass_reads_no_hint_whose_wal_write_has_not_landed() {
    let (e, _db, _c, store) = clocked_on_faults("nq-trim-durable-hints").await;
    for body in ["a", "b"] {
        send_sealed(&e, msg(body)).await;
    }
    let leased = claim(&e, 2).await;
    e.trim_pass().await.unwrap();
    assert_eq!(hint_count(&e).await, 0);
    hold_the_wal(&store);
    let check = async {
        until("the ack's hint is in memory", || hints_now(&e, 1)).await;
        let pass = tokio::time::timeout(Duration::from_secs(2), e.trim_pass()).await;
        store.release_hold();
        pass.expect("the pass waited for a WAL write").unwrap()
    };
    let ((), report) = futures_util::future::join(ack(&e, &leased[..1]), check).await;
    assert_eq!(report, Default::default(), "nothing durable to read");
    assert_eq!(e.trim_pass().await.unwrap().released, 1, "the WAL landed");
}

/// Whether the message at `offset` waits for its time no more, as memory holds
/// the queue.
async fn unscheduled(e: &ShardEngine, offset: u64) -> bool {
    let key = keys::by_offset(&HASH, keys::SCHEDULED_AT, offset);
    e.db.get(key).await.unwrap().is_none()
}

/// Park the next index batches (the gc's and the fold's) before they reach
/// the shard log: once one parks, its writer has read all it reads.
fn hold_index_batches(e: &ShardEngine) -> Arc<Hold> {
    let hold = Hold::new();
    *e.layout.seal.fold.hooks.batch_hold.lock().unwrap() = Some(hold.clone());
    hold
}

async fn parked(held: &Hold, what: &str) {
    until(what, || async { held.entered.load(Ordering::Acquire) > 0 }).await;
}

/// Once `held`'s batch parked, let the WAL land and the batch go on.
async fn land(store: &FaultStore, held: &Hold, what: &str) {
    parked(held, what).await;
    store.release_hold();
    held.release();
}

/// Whether memory holds a Trimming row of the queue.
async fn trimmed(e: &ShardEngine) -> bool {
    head(e).await.is_some()
}

/// Whether the message at 1 is cancelled, and a chunk released, as the log
/// durably holds the queue.
async fn durable(e: &ShardEngine) -> (bool, bool) {
    let remote = slatedb::config::ReadOptions {
        durability_filter: slatedb::config::DurabilityLevel::Remote,
        ..Default::default()
    };
    let row = keys::by_offset(&HASH, keys::SCHEDULED_AT, 1);
    let row = e.db.get_with_options(row, &remote).await.unwrap();
    let head = e.db.get_with_options(gc::head_key(&HASH), &remote).await;
    (row.is_none(), head.unwrap().is_some())
}

/// **What a pass lets go is durable no sooner than what let it go**: a cancel
/// of the scheduled message that holds a chunk, whose WAL write has not
/// landed, is in the snapshot the pass reads, so the pass releases the chunk;
/// but its batch comes after the cancel in the log. While the WAL is held the
/// log durably has neither; once it lands it has both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_pass_that_releases_a_chunk_on_an_undurable_cancel_lands_after_it() {
    let (e, db, c, store) = clocked_on_faults("nq-trim-durable-cancel").await;
    let later = large(c + 3_600_000);
    op(&e, send_op(vec![msg("a"), later])).await.unwrap();
    seal(&e).await;
    let leased = claim(&e, 2).await;
    assert_eq!(leased.len(), 1, "0 leased, the scheduled 1 passed");
    ack(&e, &leased).await;
    assert_eq!(super::state(&db).await.frontier, 2);
    hold_the_wal(&store);
    let check = async {
        until("the cancel is in memory", || unscheduled(&e, 1)).await;
        let held = hold_index_batches(&e);
        let release = async {
            parked(&held, "the pass parked its batch").await;
            held.release();
            until("the pass's batch is in memory", || trimmed(&e)).await;
            let before = durable(&e).await;
            store.release_hold();
            before
        };
        futures_util::future::join(e.trim_pass(), release).await
    };
    let cancel = op(&e, NqOp::Cancel { offsets: vec![1] });
    let (cancelled, (report, before)) = futures_util::future::join(cancel, check).await;
    cancelled.unwrap();
    let report = report.unwrap();
    assert_eq!((report.examined, report.released), (1, 1));
    assert_eq!(before, (false, false), "(cancelled, released), durably");
    assert_eq!(durable(&e).await, (true, true));
}

/// **A fold drops only what the shard log durably holds as released**:
/// while a pass's grown prefix waits for its WAL write, a fold drops the
/// entry of the chunk released before and keeps the one that pass released
/// (a later fold drops it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_fold_drops_no_entry_of_a_prefix_whose_wal_write_has_not_landed() {
    let (e, _db, _c, store) = clocked_on_faults("nq-trim-durable-prefix").await;
    for body in ["a", "b", "c", "d"] {
        send_sealed(&e, msg(body)).await;
    }
    let leased = claim(&e, 4).await;
    ack(&e, &leased[..1]).await;
    e.trim_pass().await.unwrap();
    assert_eq!(head(&e).await, Some(Head::trimming(4, 1)));
    ack(&e, &leased[1..2]).await;
    hold_the_wal(&store);
    let grown = Some(Head::trimming(4, 2));
    let fold = async {
        until("the pass's prefix is in memory", || async {
            head(&e).await == grown
        })
        .await;
        let held = hold_index_batches(&e);
        let release = land(&store, &held, "the fold parked its batch");
        let (folded, ()) = futures_util::future::join(e.fold_once(), release).await;
        folded.unwrap();
    };
    let (report, ()) = futures_util::future::join(e.trim_pass(), fold).await;
    assert_eq!(report.unwrap().released, 1);
    assert_eq!(spans(&e).await, [(1, 1), (2, 2), (3, 3)], "[1, 1] kept");
}

/// **A fold reads every `'H'` row in one scan, and keeps only its own streams'**:
/// of three queues sealed together two were trimmed; a fold over the three
/// makes one read, not one a stream, and one stream's question is answered
/// with that stream alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_fold_reads_the_heads_in_one_scan_and_keeps_its_own_streams() {
    const TRIMMED: [u8; 16] = [7; 16];
    const UNTRIMMED: [u8; 16] = [5; 16];
    let (e, _db, _c) = clocked("nq-trim-heads-scan", QueueConfig::default()).await;
    for hash in [TRIMMED, UNTRIMMED] {
        let create = NqOp::Create {
            cfg: QueueConfig::default(),
            project: super::owner(),
        };
        e.submit_native_queue(hash, create).await.unwrap();
    }
    for body in ["a", "b"] {
        for hash in [HASH, TRIMMED, UNTRIMMED] {
            let sent = e.submit_native_queue(hash, send_op(vec![msg(body)])).await;
            sent.unwrap();
        }
        seal(&e).await;
    }
    for hash in [HASH, TRIMMED] {
        let first = SettleItem {
            token: leased_of(&e, hash, 2).await[0].token(),
            kind: SettleKind::Ack,
            code: None,
        };
        let ack = NqOp::Settle { items: vec![first] };
        e.submit_native_queue(hash, ack).await.unwrap();
    }
    assert_eq!(e.trim_pass().await.unwrap().released, 2);
    let reads = || e.gc_state().counters.head_reads.load(Ordering::Relaxed);
    let before = reads();
    let released = e.reclaimed_heads([HASH]).await.unwrap();
    assert_eq!(released, std::collections::BTreeMap::from([(HASH, 1)]));
    assert_eq!(reads(), before + 1);
    e.fold_once().await.unwrap();
    assert_eq!(reads(), before + 2, "one scan for the fold's three streams");
}

/// Skip-sealed resolved prefixes leave no chunks in the directory; when a later
/// chunk is retired, its pass moves the prefix past the skip-sealed offsets
/// before it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn trim_pass_collapses_skip_sealed_gaps_into_reclaimed() {
    let (e, _db, _c) = clocked("nq-trim-skip-gap", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b"), msg("c"), msg("d")]))
        .await
        .unwrap();
    let leased = claim(&e, 3).await;
    // Ack 0 and 1, keep 2 leased, leave 3 untaken: seal skips [0, 2) and uploads [2, 4).
    ack(&e, &leased[..2]).await;
    let report = e.seal_once(crate::shard::seal::Trigger::Age).await.unwrap();
    let obj = report.object.expect("chunks [2, 3] uploaded");
    assert_eq!(report.skipped_pages, 2);
    assert_eq!(chunks(&e).await, [((2, 3), 1)]);

    // Claim and ack 3; 2 is still leased so chunk [2, 3] cannot retire yet.
    let tail = claim(&e, 1).await;
    ack(&e, &tail).await;
    assert_eq!(e.trim_pass().await.unwrap().released, 0);
    assert_eq!(head(&e).await, None);

    // Ack 2: chunk [2, 3] retires and reclaimed jumps across [0, 2) to 4.
    ack(&e, &leased[2..3]).await;
    assert_eq!(e.trim_pass().await.unwrap().released, 1);
    assert_eq!(head(&e).await, Some(Head::trimming(4, 4)));
    assert_eq!(counted(&e, obj).await, 0);
}

/// `queue_refs` reads the queue's durable frontier (`DurabilityLevel::Remote`)
/// so an unflushed claim cannot advance the frontier visible to trim/GC.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn queue_refs_reads_the_durable_frontier_while_a_claim_waits_for_the_wal() {
    let (e, db, _c, store) = clocked_on_faults("nq-trim-refs-durable").await;
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    hold_the_wal(&store);
    let check = async {
        until("in-memory claim moves frontier to 1", || async {
            super::state(&db).await.frontier == 1
        })
        .await;
        let refs = e.queue_refs(&HASH).await.unwrap().expect("live queue");
        let frontier = refs.frontier;
        store.release_hold();
        frontier
    };
    let (leased, seen_frontier) = futures_util::future::join(claim(&e, 1), check).await;
    assert_eq!(leased.len(), 1);
    assert_eq!(seen_frontier, 0, "durable frontier before WAL flush");
    assert_eq!(
        e.queue_refs(&HASH).await.unwrap().unwrap().frontier,
        1,
        "durable frontier after WAL flush"
    );
}
