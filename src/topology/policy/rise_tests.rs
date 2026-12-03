#![cfg(test)]
//! A split in its scale-out's own rise (the lead's ruling L14 fix 2', S4 §10.1 rule 1 as amended):
//! when the topology's latest version is a split's publish and the fleet's split demand is above
//! 0, the gate does not hold a split for the fleet's settle or a young override; the split route
//! judges the rise in full (`fleet::rise::own_rise`) and answers `topology_busy {reason: "fleet"}`
//! for any other, which the loop holds as `fleet_settling`. The live intent and the topology
//! cooldown still hold it, and a merge is held as before.

use super::tests::{READY, T0, cell, leaf, merge, split, sustained, tick};
use super::{Decision, Hold, Policy, SplitKind, View};

/// `sustained()`'s cell, its `1` ready at `READY`, in a split's rise: the latest version a split's
/// publish, a split demand of one, the count published 5 s before `READY` and an override made 3 s
/// before it.
fn rising() -> (Policy, View) {
    let (policy, mut view) = sustained();
    view.published_split = Some(2);
    view.split_demand = 1;
    view.desired_computed_ms = Some(READY - 5_000);
    view.youngest_override_ms = Some(READY - 3_000);
    (policy, view)
}

/// **A split in its own rise is not held for the fleet's settle or the override** (L14 fix 2's
/// red): before it, `1` held `fleet_settling` for the count's 5 s age.
#[test]
fn a_split_in_its_own_rise_is_not_held_for_the_fleets_settle_or_the_override() {
    let (mut policy, mut view) = rising();
    assert_eq!(
        tick(&mut policy, &mut view, READY),
        split("1", SplitKind::Normal)
    );
}

/// **Without a split's publish, or without split demand, the settle and the override hold as
/// before.**
#[test]
fn without_a_splits_publish_or_demand_the_fleets_settle_and_the_override_hold() {
    let (mut policy, mut view) = rising();
    view.published_split = None;
    assert_eq!(
        tick(&mut policy, &mut view, READY),
        Decision::Hold(Hold::FleetSettling)
    );
    let (mut policy, mut view) = rising();
    view.split_demand = 0;
    assert_eq!(
        tick(&mut policy, &mut view, READY),
        Decision::Hold(Hold::FleetSettling)
    );
    let (mut policy, mut view) = rising();
    view.split_demand = 0;
    view.desired_computed_ms = Some(0);
    assert_eq!(
        tick(&mut policy, &mut view, READY),
        Decision::Hold(Hold::OverrideRecent)
    );
}

/// **The live intent and the topology cooldown still hold a split in its own rise.**
#[test]
fn the_intent_and_the_topology_cooldown_still_hold_a_split_in_its_own_rise() {
    let (mut policy, mut view) = rising();
    view.last_op_end_ms = Some(READY - 1_000);
    assert_eq!(
        tick(&mut policy, &mut view, READY),
        Decision::Hold(Hold::Cooldown)
    );
    let (mut policy, mut view) = rising();
    view.intent_live = true;
    assert_eq!(
        tick(&mut policy, &mut view, READY),
        Decision::Hold(Hold::IntentLive)
    );
}

/// **A merge is held for the fleet's settle in a rise as before**: two cold siblings past the
/// quiet sustain, the cell's latest version a split's publish and its split demand one.
#[test]
fn a_merge_is_still_held_for_the_fleets_settle_in_a_rise() {
    let quiet = T0 + 21_600_000;
    let mut view = cell(vec![leaf("0", "a", 10), leaf("1", "a", 10)]);
    let mut policy = Policy::default();
    tick(&mut policy, &mut view, T0);
    view.published_split = Some(2);
    view.split_demand = 1;
    view.desired_computed_ms = Some(quiet - 5_000);
    assert_eq!(
        tick(&mut policy, &mut view, quiet),
        Decision::Hold(Hold::FleetSettling)
    );
    view.desired_computed_ms = Some(0);
    assert_eq!(tick(&mut policy, &mut view, quiet + 1), merge(""));
}
