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

fn op() -> Paced {
    let (resp, _) = tokio::sync::oneshot::channel();
    Paced::Direct(CommitOp::SealFence(SealFenceReq {
        hash: [0; 16],
        generation: 1,
        resp,
    }))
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
fn behind_pile_is_true_only_for_direct_writes_while_held_items_are_queued() {
    let release = Release::default();
    let (front, mut rx) = mpsc::channel(8);
    assert!(release.begin(front));
    assert!(matches!(
        release.send(op()),
        Sent::Queued { behind_pile: false }
    ));
    let (resp, _) = tokio::sync::oneshot::channel();
    let held_op = Paced::Held(
        CommitOp::SealFence(SealFenceReq {
            hash: [0; 16],
            generation: 1,
            resp,
        }),
        release.hold_item(),
    );
    assert!(matches!(
        release.send(held_op),
        Sent::Queued { behind_pile: false }
    ));
    assert!(matches!(
        release.send(op()),
        Sent::Queued { behind_pile: true }
    ));
    // Draining and dropping the Held item clears held_queued, so subsequent
    // direct writes during the idle window see behind_pile == false.
    while rx.try_recv().is_ok() {}
    assert!(matches!(
        release.send(op()),
        Sent::Queued { behind_pile: false }
    ));
}
