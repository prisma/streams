//! The roster and the maintenance sweep (docs/QUEUES-DESIGN.md §6.8, §8,
//! §9.2) on a queue whose clock the test sets: every deadline, roster value,
//! wake-up and expiry is asserted at its exact millisecond.
#![cfg(test)]
use super::{
    HASH, claim, clocked, edit_state, failed, msg, op, roster, send_op, set_clock, settle, state,
    swept,
};
use crate::native_queue::rows::StateRow;
use crate::native_queue::{DAY_MS, HOUR_MS, NqOp, QueueConfig, SendMessage, SettleKind, keys};

const RETENTION: i64 = 4 * DAY_MS;

/// One pending count, named, and how to set it alone.
type Pending = (&'static str, fn(&mut StateRow));

fn clear_counts(s: &mut StateRow) {
    s.queued_messages = 0;
    s.queued_bytes = 0;
    s.cleanup_markers = 0;
    s.leased = 0;
    s.retrying = 0;
    s.failed = 0;
    s.dedup = Default::default();
    s.deleting = false;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_roster_holds_a_queue_while_any_one_count_is_pending() {
    let (e, db, c) = clocked("nq-roster-counts", QueueConfig::default()).await;
    assert_eq!(
        roster(&db).await,
        None,
        "a new empty queue is off the roster"
    );
    let cases: [Pending; 7] = [
        ("queued", |s| s.queued_messages = 1),
        ("queued_bytes", |s| s.queued_bytes = 1),
        ("cleanup_markers", |s| s.cleanup_markers = 1),
        ("leased", |s| s.leased = 1),
        ("retrying", |s| s.retrying = 1),
        ("failed", |s| s.failed = 1),
        ("deleting", |s| s.deleting = true),
    ];
    for (what, set) in cases {
        edit_state(&db, set).await;
        // A state change looks again now; BeginDelete is what a deleting
        // queue still accepts.
        let change = if what == "deleting" {
            NqOp::BeginDelete
        } else {
            NqOp::Pause { paused: false }
        };
        op(&e, change).await.unwrap();
        // No deadline floor accounts for a count set by hand: the queue is
        // looked at within the hour.
        assert_eq!(
            roster(&db).await,
            Some(c + HOUR_MS),
            "{what} alone keeps the queue"
        );
        edit_state(&db, clear_counts).await;
        op(&e, NqOp::Pause { paused: false }).await.unwrap();
        assert_eq!(roster(&db).await, None, "nothing pending after {what}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_that_moves_nothing_leaves_the_state_row_untouched() {
    // On the wall clock: a sweep that moved something would advance the
    // queue clock to now.
    let (e, db) = super::engine("nq-idle-sweep").await;
    super::create(&e, QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    let before = db.get(keys::state(&HASH)).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    op(
        &e,
        NqOp::Sweep {
            prepared: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(db.get(keys::state(&HASH)).await.unwrap(), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_reports_the_exact_next_deadline_and_parks_the_roster_there() {
    let (e, db, c) = clocked("nq-next-deadline", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    assert_eq!(
        swept(&e).await.0,
        Some(c + RETENTION),
        "untaken: retention end"
    );
    assert_eq!(roster(&db).await, Some(c + RETENTION));
    super::touch(&e, QueueConfig::default()).await;
    assert_eq!(
        roster(&db).await,
        Some(c + RETENTION),
        "a read leaves the roster where the sweep parked it"
    );
    let d = claim(&e, 1).await;
    assert_eq!(
        swept(&e).await.0,
        Some(c + 30_000),
        "leased: lease deadline"
    );
    op(&e, settle(vec![(0, d[0].lease_gen, SettleKind::Ack)]))
        .await
        .unwrap();
    // The rows a done message leaves deleted are the compactor's: the ack
    // itself takes the queue off the roster, and no sweep comes back to it.
    assert_eq!(roster(&db).await, None, "nothing pending");
    assert_eq!(swept(&e).await.0, None);
    assert_eq!(roster(&db).await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_subscribed_queue_with_nothing_due_looks_again_in_a_minute() {
    let (e, db, c) = clocked("nq-next-notify", QueueConfig::default()).await;
    op(
        &e,
        NqOp::SetWakeup {
            url: Some("https://example.com/w".into()),
            name: "q".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(swept(&e).await.0, None, "no message, no notification time");
    let later = SendMessage {
        deliver_at: Some(c + HOUR_MS),
        ..msg("later")
    };
    op(&e, send_op(vec![later])).await.unwrap();
    let (next, wake) = swept(&e).await;
    assert!(wake.is_none(), "nothing due, nothing sent");
    // Never notified and never claimed: a notification may go from the
    // epoch's first second on, which is long past; with nothing claimable
    // it waits a minute.
    assert_eq!(next, Some(c + 60_000));
    assert_eq!(roster(&db).await, Some(c + 60_000));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_wake_up_fires_at_its_backoff_exactly_and_doubles_it_while_unanswered() {
    let (e, db, c) = clocked("nq-wake-backoff", QueueConfig::default()).await;
    let url = Some("https://example.com/w".to_owned());
    let subscribe = NqOp::SetWakeup {
        url,
        name: "q".into(),
    };
    op(&e, subscribe).await.unwrap();
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    set_clock(&db, c + 500).await;
    let (next, wake) = swept(&e).await;
    let w = wake.expect("due work wakes the receiver");
    assert_eq!(
        (w.name.as_str(), w.due, w.version, w.oldest_due_age_ms),
        ("q", 2, 1, 500)
    );
    assert_eq!(next, Some(c + 1_500), "the next notification may go 1 s on");
    let s = state(&db).await;
    assert_eq!((s.last_notified_at, s.notify_backoff_ms), (c + 500, 1_000));
    set_clock(&db, c + 1_499).await;
    assert!(swept(&e).await.1.is_none(), "a millisecond early: nothing");
    set_clock(&db, c + 1_500).await;
    let w = swept(&e).await.1.expect("at the backoff exactly, again");
    assert_eq!(w.oldest_due_age_ms, 1_500);
    let s = state(&db).await;
    assert_eq!(
        (s.last_notified_at, s.notify_backoff_ms),
        (c + 1_500, 2_000)
    );
    // A useful claim in the notification's millisecond answers it: the
    // next one waits the base second again.
    assert_eq!(claim(&e, 1).await.len(), 1);
    set_clock(&db, c + 2_500).await;
    assert!(swept(&e).await.1.is_some(), "the rest is due a second on");
    assert_eq!(state(&db).await.notify_backoff_ms, 1_000);
    op(&e, NqOp::Pause { paused: true }).await.unwrap();
    set_clock(&db, c + 10_000).await;
    assert!(swept(&e).await.1.is_none(), "a paused queue wakes nobody");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_untaken_message_enters_the_gap_at_its_retention_end_exactly() {
    let (e, db, c) = clocked("nq-untaken-expiry", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    set_clock(&db, c + RETENTION - 1).await;
    assert_eq!(swept(&e).await.0, Some(c + RETENTION));
    assert_eq!(state(&db).await.gap_count, 0, "a millisecond early: kept");
    set_clock(&db, c + RETENTION).await;
    assert_eq!(swept(&e).await.0, None, "nothing is left");
    let s = state(&db).await;
    assert_eq!(
        (s.gap_count, s.counters.expired, s.queued_messages),
        (1, 1, 0)
    );
    assert!(
        e.unsealed_page_for_tests(&HASH, 0).is_some(),
        "the expired message's page stays in the stream until its chunk is retired"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_failed_message_is_discarded_at_its_failure_expiry_exactly() {
    let (e, db, c) = clocked("nq-failure-expiry", QueueConfig::default()).await;
    let expiry = c + QueueConfig::default().failure_retention_ms;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    let d = claim(&e, 1).await;
    op(&e, settle(vec![(0, d[0].lease_gen, SettleKind::Fail)]))
        .await
        .unwrap();
    set_clock(&db, expiry - 1).await;
    assert_eq!(swept(&e).await.0, Some(expiry));
    assert_eq!(state(&db).await.failed, 1, "a millisecond early: kept");
    set_clock(&db, expiry).await;
    assert_eq!(swept(&e).await.0, None, "nothing is left");
    let s = state(&db).await;
    assert_eq!((s.failed, s.counters.discarded), (0, 1));
    let row = keys::by_offset(&HASH, keys::DELIVERY, 0);
    assert!(
        !has(&db, row).await,
        "the discarded message's delivery ends"
    );
    assert!(
        e.unsealed_page_for_tests(&HASH, 0).is_some(),
        "and its page stays in the stream until its chunk is retired"
    );
}

async fn has(db: &slatedb::Db, key: Vec<u8>) -> bool {
    db.get(key).await.unwrap().is_some()
}

/// Each failed message's offset and failure cause, in offset order.
async fn failures(e: &super::ShardEngine) -> Vec<(u64, &'static str)> {
    let items = failed(e).await;
    let cause = |v: &crate::native_queue::DeliveryView| v.failure.as_ref().map(|f| f.cause);
    items
        .iter()
        .map(|v| (v.offset, cause(v).unwrap_or("none")))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_retry_due_at_its_cycle_deadline_fails_in_a_sweep_at_that_millisecond() {
    let (e, db, c) = clocked("nq-retry-due-at-cycle", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    let d = claim(&e, 1).await;
    let at_deadline = SettleKind::Retry {
        delay_ms: Some(RETENTION),
    };
    op(&e, settle(vec![(0, d[0].lease_gen, at_deadline)]))
        .await
        .unwrap();
    let f = state(&db).await.floors;
    assert_eq!(
        (f.retries, f.retry_cycle),
        (c + RETENTION, c + RETENTION),
        "due exactly at its cycle deadline"
    );
    set_clock(&db, c + RETENTION).await;
    swept(&e).await;
    let s = state(&db).await;
    assert_eq!(
        (s.retrying, s.failed, s.floors.retry_cycle),
        (0, 1, i64::MAX)
    );
    assert_eq!(failures(&e).await, vec![(0, "retention")]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_that_runs_after_a_retrys_cycle_deadline_still_fails_it() {
    let (e, db, c) = clocked("nq-retry-late-sweep", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a")])).await.unwrap();
    let d = claim(&e, 1).await;
    let later = SettleKind::Retry {
        delay_ms: Some(HOUR_MS),
    };
    op(&e, settle(vec![(0, d[0].lease_gen, later)]))
        .await
        .unwrap();
    assert_eq!(state(&db).await.floors.retry_cycle, c + RETENTION);
    // The sweeper comes five seconds late (a restart, a busy shard).
    set_clock(&db, c + RETENTION + 5_000).await;
    swept(&e).await;
    let s = state(&db).await;
    assert_eq!(
        (s.retrying, s.failed, s.floors.retry_cycle),
        (0, 1, i64::MAX)
    );
    assert_eq!(failures(&e).await, vec![(0, "retention")]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_that_fills_its_step_looks_again_in_a_second() {
    let mut cfg = QueueConfig::default();
    cfg.group.max_batch = 1_000;
    let (e, db, c) = clocked("nq-sweep-step", cfg).await;
    let n = crate::native_queue::SWEEP_STEP;
    op(&e, send_op((0..n).map(|_| msg("m")).collect()))
        .await
        .unwrap();
    let d = claim(&e, n).await;
    assert_eq!(d.len(), n);
    let retry = SettleKind::Retry {
        delay_ms: Some(HOUR_MS),
    };
    op(
        &e,
        settle(d.iter().map(|v| (v.offset, v.lease_gen, retry)).collect()),
    )
    .await
    .unwrap();
    // Every retry is still waiting at its cycle deadline: one full step
    // fails them all, and more may be due.
    set_clock(&db, c + RETENTION).await;
    assert_eq!(swept(&e).await.0, Some(c + RETENTION + 1_000));
    let s = state(&db).await;
    assert_eq!((s.retrying, s.failed), (0, u64::try_from(n).unwrap()));
    let items = failed(&e).await;
    assert_eq!(items[0].failure.as_ref().unwrap().cause, "retention");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_retention_sweep_that_fills_its_step_looks_again_in_a_second() {
    let (e, db, c) = clocked("nq-sweep-steps", QueueConfig::default()).await;
    let n = crate::native_queue::SWEEP_STEP;
    let one_past_the_step = (0..=n).map(|_| msg("m"));
    op(&e, send_op(one_past_the_step.collect())).await.unwrap();
    set_clock(&db, c + RETENTION).await;
    let untaken = swept(&e).await.0;
    assert_eq!(untaken, Some(c + RETENTION + 1_000), "untaken step");
    assert_eq!(state(&db).await.gap_count, u64::try_from(n).unwrap());
    assert_eq!(swept(&e).await.0, None, "the last one; nothing pending");
}

/// A sweep before the lane's expiry leaves the lane as it stands; one after it walks the lane,
/// passing a scheduled message unresolved and expiring an untaken one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_walks_the_lane_only_once_its_expiry_is_due() {
    let (e, db, c) = clocked("nq-sweep-lane-due", QueueConfig::default()).await;
    let later = SendMessage {
        deliver_at: Some(c + 60_000),
        ..msg(&super::reads::noise(4_096, 1))
    };
    op(&e, send_op(vec![later, msg("now")])).await.unwrap();
    swept(&e).await;
    assert_eq!(state(&db).await.frontier, 0, "the lane is not due");
    set_clock(&db, c + RETENTION + 5_000).await;
    swept(&e).await;
    let s = state(&db).await;
    let walked = (
        s.frontier,
        s.gap_count,
        s.counters.expired,
        s.queued_messages,
    );
    assert_eq!(walked, (2, 1, 1, 1));
    assert!(
        e.unsealed_page_for_tests(&HASH, 1).is_some(),
        "the expired page stays in the queue's stream until its chunk is retired"
    );
}

/// A sweep whose untaken step expires a full step of scheduled messages (only scheduled ones were
/// sent, so the lane has no expiry and that step alone moves) gives back their inline bytes and
/// looks again in a second; the one that ends the last message leaves the roster.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_expiring_a_full_step_of_scheduled_messages_looks_again_in_a_second() {
    let (e, db, c) = clocked("nq-sweep-full-untaken", QueueConfig::default()).await;
    let at = c + 60_000;
    for batch in 0..4 {
        let due = |i| SendMessage {
            deliver_at: Some(at),
            ..msg(&format!("s{batch}-{i}"))
        };
        op(&e, send_op((0..64).map(due).collect())).await.unwrap();
    }
    let step = state(&db).await.inline_bytes;
    let last = SendMessage {
        deliver_at: Some(at),
        ..msg("last")
    };
    op(&e, send_op(vec![last])).await.unwrap();
    let sent = state(&db).await;
    assert_eq!((sent.lane_expire_at, sent.scheduled), (0, 257));
    assert!(sent.inline_bytes > 0, "their pages ride inline");
    let t = at + RETENTION;
    set_clock(&db, t).await;
    let (next, _) = swept(&e).await;
    assert_eq!(next, Some(t + 1_000), "a full step looks again in a second");
    let s = state(&db).await;
    let counts = (s.gap_count, s.counters.expired, s.scheduled, s.inline_bytes);
    let one = sent.inline_bytes - step;
    assert_eq!(counts, (256, 256, 1, one));
    assert_eq!((s.queued_messages, s.queued_bytes), (1, one));
    assert_eq!(swept(&e).await.0, None, "nothing pending");
    let s = state(&db).await;
    assert_eq!((s.scheduled, s.inline_bytes, s.queued_bytes), (0, 0, 0));
}

/// When a sweep expires the earliest lease while another lease remains live,
/// `nq_refresh_floors` raises `floors.leases` (and `roster_at`) to the next
/// live lease's deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_sweep_raises_each_families_floor_to_its_next_live_entry() {
    let (e, db, c) = clocked("nq-sweep-refresh-floors", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("a"), msg("b")])).await.unwrap();
    let claim_for = |lease_ms| NqOp::Claim {
        settle: Vec::new(),
        max: 1,
        max_bytes: 1 << 20,
        lease_ms: Some(lease_ms),
        prepared: Vec::new(),
    };
    op(&e, claim_for(10_000)).await.unwrap();
    op(&e, claim_for(60_000)).await.unwrap();
    assert_eq!(state(&db).await.floors.leases, c + 10_000);
    set_clock(&db, c + 10_000).await;
    swept(&e).await;
    let s = state(&db).await;
    assert_eq!(s.leased, 1, "second lease still live");
    assert_eq!(
        s.floors.leases,
        c + 60_000,
        "lease floor raised to the next live lease"
    );
}

/// Regression test for `Q-5A` and `Q-5B`:
/// - Cancelling an untaken immediate message leaves `queued_bytes > 0` and
///   `cleanup_markers > 0`; the queue must stay rostered so `nq_sweep_lane`
///   advances the frontier and reclaims `queued_bytes` and markers.
/// - Sending a large (`> 2 KiB`) non-inline scheduled message must arm
///   `lane_expire_at` so cancelling it still lets `nq_sweep_lane` clear its
///   `SKIP_SCHEDULED` marker and advance the frontier.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn cancelled_lane_and_large_scheduled_messages_stay_rostered_until_swept() {
    // Q-5A: untaken immediate message cancelled with no other live messages.
    let (e, db, c) = clocked("nq-q5a-cancel-roster", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("imm")])).await.unwrap();
    assert_eq!(
        op(&e, NqOp::Cancel { offsets: vec![0] })
            .await
            .unwrap()
            .count(),
        1
    );
    let s = state(&db).await;
    assert_eq!(s.queued_messages, 0);
    assert!(s.queued_bytes > 0 && s.cleanup_markers == 1);
    assert_eq!(
        roster(&db).await,
        Some(c + RETENTION),
        "Q-5A: cancelled untaken immediate message must keep queue rostered"
    );
    set_clock(&db, c + RETENTION).await;
    assert_eq!(swept(&e).await.0, None);
    let s = state(&db).await;
    assert_eq!((s.frontier, s.queued_bytes, s.cleanup_markers), (1, 0, 0));
    assert_eq!(roster(&db).await, None);

    // Q-5B: large (> 2 KiB) non-inline scheduled message cancelled before due.
    let (e2, db2, c2) = clocked("nq-q5b-large-sched", QueueConfig::default()).await;
    let large = SendMessage {
        deliver_at: Some(c2 + 60_000),
        ..msg(&super::reads::noise(4_096, 7))
    };
    op(&e2, send_op(vec![large])).await.unwrap();
    assert_eq!(
        state(&db2).await.lane_expire_at,
        c2 + RETENTION,
        "Q-5B: stream-backed scheduled message must arm lane_expire_at"
    );
    assert_eq!(
        op(&e2, NqOp::Cancel { offsets: vec![0] })
            .await
            .unwrap()
            .count(),
        1
    );
    assert_eq!(roster(&db2).await, Some(c2 + RETENTION));
    set_clock(&db2, c2 + RETENTION).await;
    assert_eq!(swept(&e2).await.0, None);
    let s2 = state(&db2).await;
    assert_eq!(
        (s2.frontier, s2.cleanup_markers, s2.lane_expire_at),
        (1, 0, 0)
    );
    assert_eq!(roster(&db2).await, None);
}

/// Regression test for `Q-8A`: 256 due non-expired retries at the head of
/// `keys::RETRIES` must not starve an expired retry behind them; sweep 1 must
/// reschedule in 1 s (`more_due`) and save a cursor so sweep 2 advances past
/// them, fails the expired retry with `Cause::Retention`, and updates
/// `floors.retry_cycle`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn retry_sweep_reaches_expired_retry_past_256_due_non_expired_retries() {
    let mut cfg = QueueConfig::default();
    cfg.group.max_batch = 1_000;
    let (e, db, c) = clocked("nq-q8a-retry-hol", cfg).await;
    // Offset 0: due later (`c + 60_000`) but expires first (`c + RETENTION`).
    op(&e, send_op(vec![msg("old")])).await.unwrap();
    let d0 = claim(&e, 1).await;
    op(
        &e,
        settle(vec![(
            0,
            d0[0].lease_gen,
            SettleKind::Retry {
                delay_ms: Some(60_000),
            },
        )]),
    )
    .await
    .unwrap();

    // Offsets 1..=256: due earlier (`c + 11_000`), expire later (`c + 10_000 + RETENTION`).
    set_clock(&db, c + 10_000).await;
    let n = crate::native_queue::SWEEP_STEP;
    op(&e, send_op((0..n).map(|_| msg("blocker")).collect()))
        .await
        .unwrap();
    let d = claim(&e, n).await;
    assert_eq!(d.len(), n);
    let head_retry = SettleKind::Retry {
        delay_ms: Some(1_000),
    };
    let settles = d
        .iter()
        .map(|v| (v.offset, v.lease_gen, head_retry))
        .collect();
    op(&e, settle(settles)).await.unwrap();

    let t = c + RETENTION;
    set_clock(&db, t).await;
    assert_eq!(
        swept(&e).await.0,
        Some(t + 1_000),
        "Q-8A: full due retry page must reschedule in 1 s rather than park 60 s"
    );
    let _ = swept(&e).await;
    let s = state(&db).await;
    assert_eq!(
        (s.retrying, s.failed, s.floors.retry_cycle),
        (n as u64, 1, c + 10_000 + RETENTION),
        "Q-8A: second sweep must advance past the 256 due head retries and fail offset 0"
    );
    assert_eq!(failures(&e).await, vec![(0, "retention")]);
}

/// Regression test for ASTRA-5: when a sweep rolls back after `nq_sweep_retries`
/// filled a 256-entry page (e.g. a later step returns `NqRefusal::Internal`),
/// it must neither leak a new `RetrySweepCursor` into `LayoutState` (which would
/// skip the first 256 expired retries and persist `floors.retry_cycle = i64::MAX`)
/// nor discard an existing cursor saved by an earlier committed sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn rejected_sweep_does_not_leak_or_drop_retry_sweep_cursor() {
    let mut cfg = QueueConfig::default();
    cfg.group.max_batch = 1_000;
    let (e, db, c) = clocked("nq-astra5-cursor-rollback", cfg).await;
    let n = crate::native_queue::SWEEP_STEP + 1;
    op(&e, send_op((0..n).map(|_| msg("r")).collect()))
        .await
        .unwrap();
    let d = claim(&e, n).await;
    assert_eq!(d.len(), n);
    let settles = d
        .iter()
        .map(|v| {
            (
                v.offset,
                v.lease_gen,
                SettleKind::Retry {
                    delay_ms: Some(1_000),
                },
            )
        })
        .collect();
    op(&e, settle(settles)).await.unwrap();

    // Keep one open lease so `nq_sweep_leases` scans `keys::LEASES` starting
    // at its deadline, then inject a corrupt lease row at that deadline so
    // `nq_sweep_retries` runs first (scanning 256 expired retries) and
    // `nq_sweep_leases` fails with Internal.
    op(&e, send_op(vec![msg("holder")])).await.unwrap();
    let holder = claim(&e, 1).await;
    let bad_lease = keys::by_time(&HASH, keys::LEASES, holder[0].lease_deadline, 999_999);
    db.put(&bad_lease, b"corrupt").await.unwrap();

    let t = c + RETENTION;
    set_clock(&db, t).await;
    let failed = op(&e, NqOp::Sweep { prepared: vec![] }).await;
    assert!(
        matches!(failed, Err(crate::native_queue::NqRefusal::Internal(_))),
        "corrupt LEASES row must reject sweep, got {failed:?}"
    );
    assert_eq!(
        e.layout.take_retry_sweep_cursor(&HASH),
        None,
        "ASTRA-5: rejected sweep must not leak retry cursor into LayoutState"
    );

    // Clear the fault, ack the holder lease, and verify all 257 expired retries fail.
    db.delete(&bad_lease).await.unwrap();
    op(
        &e,
        settle(vec![(
            holder[0].offset,
            holder[0].lease_gen,
            SettleKind::Ack,
        )]),
    )
    .await
    .unwrap();
    set_clock(&db, t + 1).await;
    for _ in 0..4 {
        let _ = swept(&e).await;
    }
    let s = state(&db).await;
    assert_eq!(
        (s.retrying, s.failed, s.floors.retry_cycle),
        (0, n as u64, i64::MAX),
        "all 257 expired retries must fail once the fault clears"
    );

    // Sibling: an existing cursor from a committed step must survive a failed
    // follow-up sweep rather than being dropped on rollback.
    let preserved = crate::shard::layout::RetrySweepCursor {
        after: (c + 1_000, 10),
        min_floor: c + RETENTION,
    };
    e.layout.set_retry_sweep_cursor(HASH, preserved);
    op(&e, send_op(vec![msg("again"), msg("holder2")]))
        .await
        .unwrap();
    let two = claim(&e, 2).await;
    op(
        &e,
        settle(vec![(
            two[0].offset,
            two[0].lease_gen,
            SettleKind::Retry {
                delay_ms: Some(1_000),
            },
        )]),
    )
    .await
    .unwrap();
    let bad_lease2 = keys::by_time(&HASH, keys::LEASES, two[1].lease_deadline, 999_999);
    db.put(&bad_lease2, b"corrupt").await.unwrap();
    set_clock(&db, t + RETENTION).await;
    assert!(matches!(
        op(&e, NqOp::Sweep { prepared: vec![] }).await,
        Err(crate::native_queue::NqRefusal::Internal(_))
    ));
    assert_eq!(
        e.layout.take_retry_sweep_cursor(&HASH),
        Some(preserved),
        "ASTRA-5: rejected sweep must preserve an existing retry sweep cursor"
    );
}

/// Regression test for ASTRA-5 follow-up: when `floors.retry_cycle > t`,
/// a committed sweep must clear any stale `RetrySweepCursor` left in
/// `LayoutState`, whereas a rejected sweep must roll back and preserve it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn sweep_past_retry_floor_clears_cursor_on_commit_and_preserves_on_rollback() {
    let (e, db, c) = clocked("nq-astra5-floor-clear", QueueConfig::default()).await;
    op(&e, send_op(vec![msg("holder")])).await.unwrap();
    let holder = claim(&e, 1).await;
    let stale = crate::shard::layout::RetrySweepCursor {
        after: (c, 1),
        min_floor: c + RETENTION,
    };

    // Rejected sweep when `floors.retry_cycle == i64::MAX > t` preserves cursor.
    let bad_lease = keys::by_time(&HASH, keys::LEASES, holder[0].lease_deadline, 999_999);
    db.put(&bad_lease, b"corrupt").await.unwrap();
    e.layout.set_retry_sweep_cursor(HASH, stale);
    set_clock(&db, holder[0].lease_deadline).await;
    assert!(matches!(
        op(&e, NqOp::Sweep { prepared: vec![] }).await,
        Err(crate::native_queue::NqRefusal::Internal(_))
    ));
    assert_eq!(
        e.layout.take_retry_sweep_cursor(&HASH),
        Some(stale),
        "rejected sweep with retry_cycle > t must preserve cursor"
    );

    // Committed sweep when `floors.retry_cycle == i64::MAX > t` clears stale cursor.
    db.delete(&bad_lease).await.unwrap();
    e.layout.set_retry_sweep_cursor(HASH, stale);
    let _ = swept(&e).await;
    assert_eq!(
        e.layout.take_retry_sweep_cursor(&HASH),
        None,
        "committed sweep with retry_cycle > t must clear stale cursor"
    );
}
