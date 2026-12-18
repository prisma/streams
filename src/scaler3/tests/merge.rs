//! The merge rule's inputs (A5): which streams an evaluation proposes for
//! a merge, and the heat a segment's owner reports for it
//! (`merge_probe`).
#![cfg(test)]

use std::sync::Arc;

use super::{chosen, sketch, test_desc};
use crate::scaler3::merge_probe::Heat;
use crate::scaler3::{ScalePolicy, Scaler, State, evaluate_state, merge_patience};

fn scaler() -> Scaler {
    Scaler::new(
        &ScalePolicy::default(),
        &crate::config::AdmissionConfig::default(),
        Arc::new(crate::runtime::ManualClock::at(1_000)),
    )
}

/// A split stream is proposed for a merge once every segment this instance
/// sketched is cold for the patience, though that be one: its sibling may
/// be on another instance, or idle past its sketch. An unsplit stream,
/// which has only its root, is never proposed.
///
/// Red while a merge needed two cold sketches on one instance:
/// `left: ([], []) right: ([], ["split"])`.
#[test]
fn one_cold_sketch_of_a_split_stream_proposes_a_merge_and_an_unsplit_stream_never() {
    let pol = ScalePolicy::default();
    let [split, whole, warm] = ["split", "whole", "warm"].map(|n| test_desc(n).sref());
    let mut state = State::default();
    let cold = |streak: u32| {
        let mut sk = sketch("epoch", 1_000, false, 1);
        sk.cold_streak = streak;
        sk
    };
    let patience = merge_patience(&pol);
    state.sketches.insert((split, 2), cold(patience));
    state.sketches.insert((whole, 0), cold(patience));
    // One evaluation short of the patience after this one's increment.
    state.sketches.insert((warm, 1), cold(patience - 2));
    let decisions = evaluate_state(&mut state, 1_000, &pol, crate::usage::limits());
    let (splits, merges) = chosen(&decisions);
    assert_eq!((splits, merges), (vec![], vec!["split".to_string()]));
}

/// A segment's heat at its owner: no sketch is cold and carries nothing; a
/// sketch is cold once its cold streak reaches the merge patience; its
/// load is its highest rate over the split line; another incarnation's
/// sketch is not this segment's.
#[test]
fn a_segments_heat_is_its_cold_streak_and_its_share_of_the_split_line() {
    let scaler = scaler();
    let name = test_desc("heat").sref();
    let idle = Heat {
        cold: true,
        load: 0.0,
    };
    assert_eq!(scaler.heat(&name, "epoch", 1), idle, "never sketched");
    let patience = merge_patience(&ScalePolicy::default());
    let put = |seg_id: u32, hot: bool, streak: u32| {
        let mut sk = sketch("epoch", 1_000, hot, 1);
        sk.cold_streak = streak;
        scaler
            .state
            .lock()
            .unwrap()
            .sketches
            .insert((name.clone(), seg_id), sk);
    };
    put(1, false, patience);
    put(2, false, patience - 1);
    put(3, true, 0);
    let quiet = scaler.heat(&name, "epoch", 1);
    assert!(
        quiet.cold && quiet.load > 0.0 && quiet.load < 0.01,
        "{quiet:?}"
    );
    let recent = scaler.heat(&name, "epoch", 2);
    assert!(
        !recent.cold,
        "one evaluation short of the patience: {recent:?}"
    );
    let hot = scaler.heat(&name, "epoch", 3);
    assert!(!hot.cold && hot.load > 1.0, "over the split line: {hot:?}");
    assert_eq!(scaler.heat(&name, "other-epoch", 3), idle);
}
