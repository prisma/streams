#![cfg(test)]
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::Instant;

use super::{HELD_AT_MOST, Paced, Release, Sent};
use crate::admission::{AdmissionController, AdmissionKnobs, SubscriptionCapacity};
use crate::shard::{CommitOp, SealFenceReq};

fn admission() -> AdmissionController {
    AdmissionController::new(AdmissionKnobs {
        max_inflight: 64,
        per_stream_cap: 0,
        rss_shed_mb: 0,
        project_memory_pressure_bytes: 0,
        project_memory_release_pct: 0,
        subscriptions: SubscriptionCapacity {
            effective: 0,
            configured: 0,
        },
        record_ceiling_bytes: 0,
    })
}

fn raw_op() -> CommitOp {
    let (resp, _) = tokio::sync::oneshot::channel();
    CommitOp::SealFence(SealFenceReq {
        hash: [0; 16],
        generation: 1,
        resp,
    })
}

fn op() -> Paced {
    Paced::Direct(raw_op(), None)
}

/// **A source's pace is read from its park and its release** (pr206's `note_parked` and
/// `note_retired` survivors): its children's pace runs until the release plus 2 s, and keeps the
/// park for the answers' ages; none until a held request named the admission controller.
#[tokio::test(start_paused = true)]
async fn a_sources_pace_runs_from_its_park_to_its_release_plus_2_s() {
    let release = Release::default();
    assert!(
        release.spec().is_none(),
        "no admission controller named yet"
    );
    release.note_admission(admission());
    let parked = Instant::now();
    release.note_parked();
    tokio::time::advance(Duration::from_millis(700)).await;
    let retired = Instant::now();
    release.note_retired();
    tokio::time::advance(Duration::from_millis(300)).await;
    let spec = release.spec().expect("a pace once the controller is named");
    assert_eq!(
        (spec.parked, spec.until),
        (parked, retired + HELD_AT_MOST),
        "parked at the park; until the release plus 2 s"
    );
}

/// **The pace ends only with its queue empty** (pr206's `end` survivor): with an operation still
/// queued it does not end and the front still takes operations; once drained it ends, and an
/// operation sent then goes to the committer directly.
#[test]
fn the_pace_ends_only_with_its_queue_empty() {
    let release = Release::default();
    let (front, mut rx) = mpsc::channel(4);
    assert!(release.begin(front), "the first begin begins");
    let (second, _) = mpsc::channel(4);
    assert!(!release.begin(second), "a second begin finds one begun");
    assert!(matches!(
        release.send(op()),
        Sent::Queued { behind_pile: false }
    ));
    assert!(!release.end(|| false), "something still queued: no end");
    assert!(
        matches!(release.send(op()), Sent::Queued { behind_pile: false }),
        "still paced"
    );
    let mut drained = 0;
    assert!(
        release.end(|| {
            while rx.try_recv().is_ok() {
                drained += 1;
            }
            true
        }),
        "drained: the pace ends"
    );
    assert_eq!(drained, 2);
    assert!(
        matches!(release.send(op()), Sent::NoPace(_)),
        "after the end, sent to the committer"
    );
}

#[test]
fn send_direct_paces_behind_pile_and_parked_waiters_and_clears_when_drained() {
    let release = Release::default();
    assert!(matches!(
        release.send_direct(raw_op(), false),
        Sent::NoPace(Paced::Direct(_, None))
    ));
    let (front, mut rx) = mpsc::channel(8);
    assert!(release.begin(front));

    // Steady-state direct write (no pile, not parked): un-paced Direct(_, None).
    assert!(matches!(
        release.send_direct(raw_op(), false),
        Sent::Queued { behind_pile: false }
    ));
    let first = rx.try_recv().unwrap();
    assert!(!first.is_paced());

    // Direct write behind a Held item gets behind_pile=true and carries its own
    // HeldItem, so even after the Held item pops, subsequent direct writes stay behind_pile.
    let held_op = Paced::Held(raw_op(), release.hold_item());
    assert!(held_op.is_paced());
    assert!(matches!(
        release.send(held_op),
        Sent::Queued { behind_pile: false }
    ));
    assert!(matches!(
        release.send_direct(raw_op(), false),
        Sent::Queued { behind_pile: true }
    ));
    drop(rx.try_recv().unwrap()); // pop Held item
    assert!(matches!(
        release.send_direct(raw_op(), false),
        Sent::Queued { behind_pile: true }
    ));
    let queued_direct = rx.try_recv().unwrap();
    assert!(queued_direct.is_paced());
    drop(queued_direct);
    drop(rx.try_recv().unwrap());

    // Empty pile + parked caller (e.g. OpenGate waiter): behind_pile=false, still paced
    // with a HeldItem so the next unparked direct write sees behind_pile=true.
    assert!(matches!(
        release.send_direct(raw_op(), true),
        Sent::Queued { behind_pile: false }
    ));
    assert!(matches!(
        release.send_direct(raw_op(), false),
        Sent::Queued { behind_pile: true }
    ));
    let parked_direct = rx.try_recv().unwrap();
    assert!(parked_direct.is_paced());
    drop(parked_direct);
    drop(rx.try_recv().unwrap());

    // Once every paced item has drained and dropped, direct writes are un-paced again.
    assert!(matches!(
        release.send_direct(raw_op(), false),
        Sent::Queued { behind_pile: false }
    ));
    assert!(!rx.try_recv().unwrap().is_paced());
}

#[tokio::test(start_paused = true)]
async fn adopt_window_keeps_earliest_parked_and_latest_until() {
    let release = Release::default();
    let cloned = release.clone();
    assert_eq!(release.window(), None);

    let t0 = Instant::now();
    let t1 = t0 + Duration::from_millis(500);
    let t2 = t0 + Duration::from_millis(900);
    let u0 = t0 + Duration::from_secs(2);
    let u1 = t0 + Duration::from_secs(3);
    let u2 = t0 + Duration::from_secs(4);

    release.adopt_window(t1, u1);
    assert_eq!(cloned.window(), Some((t1, u1)));

    // Earlier parked and later until widen both ends.
    cloned.adopt_window(t0, u2);
    assert_eq!(release.window(), Some((t0, u2)));

    // Later parked and earlier until do not narrow either end.
    release.adopt_window(t2, u0);
    assert_eq!(cloned.window(), Some((t0, u2)));
}
