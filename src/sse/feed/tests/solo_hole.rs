//! Regression tests for LiveFeed solo-vs-shared retention contiguity (`S-1`):
//! `st.batches` must cover `[floor, head)` without holes.
#![cfg(test)]

use super::{feed_with, outcome_name};
use crate::sse::feed::{DriveOutcome, FeedMemoryBudget, Take};
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// A solo drive while a prior shared batch is still draining must retain
/// `[3, 5)` contiguously instead of returning `Solo` and leaving a hole
/// `[3, 5)` between retained `[0, 3)` and `head = 5`.
#[tokio::test(crate = "crate::test_rt")]
async fn solo_drive_with_draining_ring_retains_contiguously() {
    let budget = Arc::new(FeedMemoryBudget::new_for_test(1 << 20));
    let (feed, src) = feed_with(3, 8, 1 << 20, &budget);
    feed.subscribe_locked();
    feed.subscribe_locked();

    assert!(matches!(
        feed.drive_once().await,
        Some(DriveOutcome::Published)
    ));
    assert_eq!(feed.head(), 3);
    assert_eq!(feed.floor(), 0);

    // Drop down to 1 subscriber while `[0, 3)` is still in `st.batches`.
    assert_eq!(feed.leave_locked(), 1);
    src.frontier.store(5, Ordering::Relaxed);

    // Because `st.batches` is non-empty, `[3, 5)` must be retained rather
    // than delivered `Solo` with a hole between `3` and `head = 5`.
    match feed.drive_once().await {
        Some(DriveOutcome::Published) => {}
        other => panic!(
            "expected Published while draining, got {}",
            outcome_name(&other)
        ),
    }
    assert_eq!(feed.head(), 5);
    assert_eq!(feed.floor(), 0);

    // Any consumer at cursor 3 (a draining survivor or a late joiner) must
    // observe offsets `[3, 4]` rather than `Take::AtHead`.
    match feed.take_visible(3) {
        Take::Batch { batch, start_index } => {
            let offs: Vec<u64> = batch.records[start_index..]
                .iter()
                .map(|r| r.offset)
                .collect();
            assert_eq!(offs, vec![3, 4]);
            assert_eq!(batch.scan_to, 5);
        }
        Take::AtHead => panic!("cursor 3 hit Take::AtHead — [3, 5) was dropped"),
        Take::Lagged { floor } => panic!("unexpected Lagged at floor {floor}"),
    }

    // Once the sole subscriber passes 5, drain-release empties the ring
    // and the next drive takes the zero-retention Solo path again.
    assert!(matches!(feed.take_visible(5), Take::AtHead));
    assert_eq!(feed.retained(), 0);
    assert_eq!(budget.reserved(), 0);
    assert_eq!(feed.floor(), 5);

    src.frontier.store(7, Ordering::Relaxed);
    match feed.drive_once().await {
        Some(DriveOutcome::Solo { records, scan_to }) => {
            let offs: Vec<u64> = records.iter().map(|r| r.offset).collect();
            assert_eq!(offs, vec![5, 6]);
            assert_eq!(scan_to, 7);
        }
        other => panic!(
            "expected Solo once ring is empty, got {}",
            outcome_name(&other)
        ),
    }
    assert_eq!(feed.retained(), 0);
    assert_eq!(feed.floor(), 7);
    assert_eq!(feed.head(), 7);
}
