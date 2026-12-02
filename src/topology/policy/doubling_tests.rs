#![cfg(test)]
//! A doubling splits only this member's own leaves (the lead's ruling L1 on
//! GATE-DECISION-s22-join-2026-11-20, #261 amendment B6): its next step is its first own leaf of
//! `remaining`, deepest first; with none, the doubling ends and the ordinary path decides.

use super::tests::{READY, T0, cell, leaf, split, tick};
use super::{Decision, Hold, Policy, SplitKind};

/// A doubling's step on the 70% line.
fn doubling(prefix: &str) -> Decision {
    Decision::Split {
        prefix: prefix.to_owned(),
        kind: SplitKind::Normal,
        doubling: true,
        fleet_axis: 0,
    }
}

/// **A doubling's step is this member's first own leaf**: three leaves over the line start a
/// doubling whose order is `00`, `01`, `1`; `00` is `b`'s, so `a` splits `01`.
#[test]
fn a_doubling_steps_to_this_members_first_own_leaf() {
    let mut view = cell(vec![
        leaf("00", "b", 70),
        leaf("01", "a", 70),
        leaf("1", "a", 70),
    ]);
    let mut policy = Policy::default();
    assert_eq!(
        tick(&mut policy, &mut view, T0),
        Decision::Hold(Hold::Steady)
    );
    assert_eq!(tick(&mut policy, &mut view, READY), doubling("01"));
}

/// **With no own leaf left in it, a doubling ends and the ordinary path decides**: `a`'s doubling
/// still lists `00` and `1`, both `b`'s now. It ends at once, and does not hold `peer_acts` on
/// `00`; `a`'s own `01`, over the line since then, splits on its own sustain as an ordinary split.
#[test]
fn a_doubling_with_no_own_leaf_ends_and_the_ordinary_path_decides() {
    let mut view = cell(vec![
        leaf("00", "b", 10),
        leaf("01", "a", 70),
        leaf("1", "b", 10),
    ]);
    let mut policy = Policy::doubling(&["00", "1"]);
    assert_eq!(
        tick(&mut policy, &mut view, T0),
        Decision::Hold(Hold::Steady)
    );
    assert!(policy.doubling.is_none(), "the doubling ended");
    assert_eq!(
        tick(&mut policy, &mut view, READY),
        split("01", SplitKind::Normal)
    );
}

/// **A doubling still splits deepest first among this member's own leaves**: the order is `000`,
/// `001`, `01`, `1`; `000` is `b`'s, so `a` splits `001`, not the shallower `01` or `1`.
#[test]
fn a_doubling_splits_deepest_first_among_this_members_own_leaves() {
    let mut view = cell(vec![
        leaf("000", "b", 70),
        leaf("001", "a", 70),
        leaf("01", "a", 70),
        leaf("1", "a", 70),
    ]);
    let mut policy = Policy::default();
    tick(&mut policy, &mut view, T0);
    assert_eq!(tick(&mut policy, &mut view, READY), doubling("001"));
}

/// **A live intent still holds a second member's doubling step**: `a`'s own next leaf is `01`, but
/// another member's operation is live, so `a` holds `intent_live` and its doubling goes on.
#[test]
fn a_live_intent_still_holds_a_second_members_doubling_step() {
    let mut view = cell(vec![
        leaf("00", "b", 70),
        leaf("01", "a", 70),
        leaf("1", "a", 70),
    ]);
    view.intent_live = true;
    let mut policy = Policy::doubling(&["00", "01", "1"]);
    assert_eq!(
        tick(&mut policy, &mut view, T0),
        Decision::Hold(Hold::IntentLive)
    );
    assert!(policy.doubling.is_some(), "the doubling goes on");
}

/// **A doubling logs its queue when it starts, the leaves that leave it, and why it ends** (the
/// lead, after ruling L1: the next leg reads the queues instead of inferring them). `a` starts a
/// doubling of `00`, `01`, `1`, owning `01` and `1`; then every one of those leaves is gone (split
/// into children), and the doubling ends `done`. A second doubling, of `00` and `1` with both
/// `b`'s, ends `no_own_leaf`.
#[test]
fn a_doubling_logs_its_queue_at_its_start_what_leaves_it_and_why_it_ends() {
    let log = crate::sse::test_log::ErrorLog::capture_field("doubling");
    let mut view = cell(vec![
        leaf("00", "b", 70),
        leaf("01", "a", 70),
        leaf("1", "a", 70),
    ]);
    let mut policy = Policy::default();
    tick(&mut policy, &mut view, T0);
    assert_eq!(tick(&mut policy, &mut view, READY), doubling("01"));
    let mut split = cell(vec![
        leaf("000", "b", 10),
        leaf("001", "b", 10),
        leaf("010", "a", 10),
        leaf("011", "a", 10),
        leaf("10", "a", 10),
        leaf("11", "a", 10),
    ]);
    assert_eq!(
        tick(&mut policy, &mut split, READY + 1),
        Decision::Hold(Hold::Steady)
    );
    let mut theirs = cell(vec![leaf("00", "b", 10), leaf("1", "b", 10)]);
    let mut other = Policy::doubling(&["00", "1"]);
    tick(&mut other, &mut theirs, T0);
    assert_eq!(
        log.causes(),
        [
            r#"start remaining=["00", "01", "1"] own=["01", "1"]"#,
            r#"gone prefixes=["00", "01", "1"] remaining=[]"#,
            "end why=done remaining=[]",
            r#"end why=no_own_leaf remaining=["00", "1"]"#,
        ]
    );
}
