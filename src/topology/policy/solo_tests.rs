#![cfg(test)]
//! A cell with exactly one live member splits at the solo line, 50% (the owner's decision of
//! 2026-12-02, "Yes, 50%"): on confirm-35158fb8e the one-member cell's root peaked at 4,760
//! resident streams at 20k, under the 70% line (5,734), and 40k's create burst shed 20,433
//! appends on that member before a second one could take a leaf.

use super::tests::{READY, T0, cell, leaf, limits, tick};
use super::{Decision, Hold, Limits, Policy, View};

/// `00`, `01` under every line and `1` at 55% of its appends: one ready leaf of three, no doubling.
fn one_at_55() -> View {
    cell(vec![
        leaf("00", "a", 10),
        leaf("01", "a", 10),
        leaf("1", "a", 55),
    ])
}

/// **A one-member cell splits at the solo line**: `1` at 55%, over 50% and under 70%, for the full
/// sustain, on a cell whose only live member is `a`, asks for an instance at `READY` (the existing
/// path: no other member has room). Its trigger line names the 50% line it used.
#[test]
fn a_one_member_cell_splits_a_leaf_over_the_solo_line() {
    let log = crate::sse::test_log::ErrorLog::capture_field("trigger");
    let mut view = one_at_55();
    view.live = 1;
    view.instances.truncate(1);
    let mut policy = Policy::default();
    assert_eq!(
        tick(&mut policy, &mut view, T0),
        Decision::Hold(Hold::Steady)
    );
    assert_eq!(
        tick(&mut policy, &mut view, READY),
        Decision::AskInstance {
            resident: 3,
            max: 7
        }
    );
    assert_eq!(
        log.causes(),
        [format!(
            "prefix=1 kind=Normal fired=appends appends=55/100 split_line_pct=50 \
             emergency_line_pct=90 over_since_ms={T0} emergency_since_ms=none \
             split_sustain_ms=600000 emergency_sustain_ms=45000 live=1 split_demand=0 \
             fleet_axis=0 fleet_since_ms=none decision=instance_full shards_per_instance=3/7"
        )]
    );
}

/// **With two live members the same load holds under the split line**: the same cell with `a` and
/// `b` live holds steady through the full sustain; no split is a candidate, so no trigger line is
/// written.
#[test]
fn two_live_members_hold_the_same_load_under_the_split_line() {
    let log = crate::sse::test_log::ErrorLog::capture_field("trigger");
    let mut view = one_at_55();
    let mut policy = Policy::default();
    assert_eq!(
        tick(&mut policy, &mut view, T0),
        Decision::Hold(Hold::Steady)
    );
    assert_eq!(
        tick(&mut policy, &mut view, READY),
        Decision::Hold(Hold::Steady)
    );
    assert!(log.causes().is_empty(), "{:?}", log.causes());
}

/// **A one-member cell that cannot grow holds at the split line** (the lead's ruling of
/// 2026-12-02 on the owner's 50%: the solo line exists so that a one-member cell gets its second
/// member before a burst it cannot share; a cell capped at one member cannot add one, and there the
/// lower line would only add splits on the same instance). At `FLEET_MAX = 1`, `1` at 55% for the
/// full sustain on the cell's only live member holds steady, under the 70% line.
#[test]
fn a_one_member_cell_at_a_fleet_maximum_of_one_holds_under_the_split_line() {
    let log = crate::sse::test_log::ErrorLog::capture_field("trigger");
    let capped = Limits {
        fleet_max: 1,
        ..limits()
    };
    let mut view = one_at_55();
    view.live = 1;
    view.instances.truncate(1);
    let mut policy = Policy::default();
    for now_ms in [T0, READY] {
        view.now_ms = now_ms;
        for leaf in &mut view.leaves {
            leaf.beat_ms = Some(now_ms);
        }
        assert_eq!(
            policy.decide(&view, &capped),
            Decision::Hold(Hold::Steady),
            "at {now_ms}"
        );
    }
    assert!(log.causes().is_empty(), "{:?}", log.causes());
}
