#![cfg(test)]
//! A split waits out its leaf's arrival here (GATE-DECISION-s22-join-2026-11-20 Addendum 159 (b)):
//! the policy's judgement on `Leaf::arrived_ms`, at rev 4's table (a 60 s move cooldown).

use super::tests::{READY, T0, cell, leaf, limits, merge, split, sustained, tick};
use super::{Decision, Hold, Policy, SplitKind, View};

/// The move cooldown of `limits()`.
fn cooldown() -> i64 {
    limits().override_cooldown_ms
}

/// `view` with its leaf `prefix` arrived here at `at_ms`.
fn arrived(mut view: View, prefix: &str, at_ms: i64) -> View {
    let leaf = view.leaves.iter_mut().find(|leaf| leaf.prefix == prefix);
    leaf.expect("the leaf").arrived_ms = Some(at_ms);
    view
}

/// **A split waits a move cooldown from its leaf's arrival here**: `1`, ready at `READY`, arrived
/// 10 s before it. The policy holds `arrival_cooldown` until a millisecond short of the cooldown
/// and splits at it.
#[test]
fn a_split_waits_a_move_cooldown_from_its_leafs_arrival() {
    let (mut policy, view) = sustained();
    let at = READY - 10_000;
    let mut view = arrived(view, "1", at);
    let held = Decision::Hold(Hold::ArrivalCooldown);
    assert_eq!(tick(&mut policy, &mut view, READY), held);
    assert_eq!(tick(&mut policy, &mut view, at + cooldown() - 1), held);
    assert_eq!(
        tick(&mut policy, &mut view, at + cooldown()),
        split("1", SplitKind::Normal)
    );
}

/// **A leaf held here a move cooldown splits as today**: `1` arrived a whole cooldown before it is
/// ready splits at `READY`.
#[test]
fn a_leaf_held_here_a_move_cooldown_splits_as_today() {
    let (mut policy, view) = sustained();
    let mut view = arrived(view, "1", READY - cooldown());
    assert_eq!(
        tick(&mut policy, &mut view, READY),
        split("1", SplitKind::Normal)
    );
}

/// **The emergency split waits out an arrival too**: `1` at 95% is ready on the emergency line
/// 45 s on, but it arrived 5 s before that, so it splits a cooldown after its arrival.
#[test]
fn an_emergency_split_waits_out_an_arrival_too() {
    let hot = cell(vec![
        leaf("00", "a", 10),
        leaf("01", "a", 10),
        leaf("1", "a", 95),
    ]);
    let ready = T0 + 45_000;
    let at = ready - 5_000;
    let (mut policy, mut view) = (Policy::default(), arrived(hot, "1", at));
    assert_eq!(
        tick(&mut policy, &mut view, T0),
        Decision::Hold(Hold::Steady)
    );
    assert_eq!(
        tick(&mut policy, &mut view, ready),
        Decision::Hold(Hold::ArrivalCooldown)
    );
    assert_eq!(
        tick(&mut policy, &mut view, at + cooldown()),
        split("1", SplitKind::Emergency)
    );
}

/// **A merge after a co-location is not held**: the half `1` arrived on `a`, the actor, a second
/// before the pair's quiet sustain ends; the pair merges then.
#[test]
fn a_merge_after_a_colocation_is_not_held() {
    let quiet = T0 + limits().merge_sustain_ms;
    let pair = cell(vec![leaf("0", "a", 10), leaf("1", "a", 14)]);
    let (mut policy, mut view) = (Policy::default(), arrived(pair, "1", quiet - 1_000));
    tick(&mut policy, &mut view, T0);
    assert_eq!(tick(&mut policy, &mut view, quiet), merge(""));
}

/// **After a restart no split is decided before its leaf's sustain has run on this boot** (Fable's
/// note after Addendum 159: the boot pass's exemption from the arrival hold leans on it). The split
/// sustain is the policy's memory alone (`Policy::leaves`); `policy_loop::run` builds the policy
/// with `Policy::default()` at every start. `1`, ready at `READY` before the restart, holds steady
/// on the restarted policy until a full sustain after its first tick, and a leaf on the emergency
/// line likewise. Red if a sustain is ever carried across a restart.
#[test]
fn a_restarted_policy_decides_no_split_before_the_leafs_sustain_has_run_on_this_boot() {
    let steady = Decision::Hold(Hold::Steady);
    let (mut before, mut view) = sustained();
    assert_eq!(
        tick(&mut before, &mut view, READY),
        split("1", SplitKind::Normal)
    );
    let mut after = Policy::default();
    assert_eq!(
        tick(&mut after, &mut view, READY),
        steady,
        "no sustain carried"
    );
    let sustain = limits().split_sustain_ms;
    assert_eq!(tick(&mut after, &mut view, READY + sustain - 1), steady);
    assert_eq!(
        tick(&mut after, &mut view, READY + sustain),
        split("1", SplitKind::Normal)
    );
    let mut hot = cell(vec![
        leaf("00", "a", 10),
        leaf("01", "a", 10),
        leaf("1", "a", 95),
    ]);
    let emergency = limits().emergency_sustain_ms;
    let mut before = Policy::default();
    tick(&mut before, &mut hot, T0);
    assert_eq!(
        tick(&mut before, &mut hot, T0 + emergency),
        split("1", SplitKind::Emergency)
    );
    let mut after = Policy::default();
    let boot = T0 + emergency;
    assert_eq!(
        tick(&mut after, &mut hot, boot),
        steady,
        "no emergency sustain carried"
    );
    assert_eq!(tick(&mut after, &mut hot, boot + emergency - 1), steady);
    assert_eq!(
        tick(&mut after, &mut hot, boot + emergency),
        split("1", SplitKind::Emergency)
    );
}

/// **A split held for its arrival writes one `split held` line while the hold lasts** (Addendum
/// 159 (b): the policy holds it "with a reason on a line"): `1`, held two ticks, writes one line
/// naming it; split, then held again for a new arrival, it writes a second.
#[test]
fn a_split_held_for_its_arrival_writes_one_line_while_the_hold_lasts() {
    let log = crate::sse::test_log::ErrorLog::capture_field("prefix");
    let (mut policy, view) = sustained();
    let at = READY - 10_000;
    let mut view = arrived(view, "1", at);
    let held = Decision::Hold(Hold::ArrivalCooldown);
    assert_eq!(tick(&mut policy, &mut view, READY), held);
    assert_eq!(tick(&mut policy, &mut view, READY + 1), held);
    assert_eq!(log.causes(), ["1"], "one line while the hold lasts");
    let free = at + cooldown();
    assert_eq!(
        tick(&mut policy, &mut view, free),
        split("1", SplitKind::Normal)
    );
    let mut view = arrived(view, "1", free);
    assert_eq!(tick(&mut policy, &mut view, free + 1), held);
    assert_eq!(log.causes(), ["1", "1"], "a new hold, a new line");
}
