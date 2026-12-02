#![cfg(test)]
//! The split's trigger line (Fable, after GATE-DECISION-s22-join-2026-11-20 Addendum 159 (c)): two
//! legs at one stream count decided their first split 29 s and 150 s into the step, and no log
//! said why. The line names the axis that fired and every input the decision read.

use super::tests::{READY, T0, cell, leaf, split, sustained, tick};
use super::{Decision, Hold, Policy, SplitKind};

/// **A split the policy decides or holds writes one trigger line per change, naming the axis and
/// its inputs**: `1` at 70 of 100 appends, over its 70% line since `T0`, splits at `READY` with
/// one line; the same decision a tick later writes none; held by a live intent, it writes the
/// hold's line. Each line names the leaf, the kind, the axis that fired, the axis against its
/// capacity, both lines and sustains with the sustains' starts, the live instances, the fleet's
/// demand and what the plan took of it, and the decision.
#[test]
fn a_decided_or_held_split_writes_one_trigger_line_naming_the_axis_and_its_inputs() {
    let log = crate::sse::test_log::ErrorLog::capture_field("trigger");
    let (mut policy, mut view) = sustained();
    assert!(
        log.causes().is_empty(),
        "no split candidate before the sustain"
    );
    let decided = split("1", SplitKind::Normal);
    assert_eq!(tick(&mut policy, &mut view, READY), decided);
    assert_eq!(tick(&mut policy, &mut view, READY + 1), decided);
    view.intent_live = true;
    assert_eq!(
        tick(&mut policy, &mut view, READY + 2),
        Decision::Hold(Hold::IntentLive)
    );
    let inputs = format!(
        "prefix=1 kind=Normal fired=appends appends=70/100 split_line_pct=70 \
         emergency_line_pct=90 over_since_ms={T0} emergency_since_ms=none \
         split_sustain_ms=600000 emergency_sustain_ms=45000 live=2 split_demand=0 fleet_axis=0 \
         fleet_since_ms=none"
    );
    assert_eq!(
        log.causes(),
        [
            format!("{inputs} decision=split prefix=1 kind=normal doubling=false fleet_axis=0"),
            format!("{inputs} decision=hold=intent_live"),
        ]
    );
}

/// **A split the fleet axis made ready names the fleet as what fired**: a one-leaf cell at 10 of
/// 100 appends, under every line, with the fleet's demand 3 past the shards for the full sustain,
/// splits its root at `READY` as a doubling at fleet axis 3. Its line says `fired=fleet`, gives
/// the fleet's demand and the fleet sustain's start, and no leaf sustain's.
#[test]
fn a_split_the_fleet_axis_made_ready_names_the_fleet_as_what_fired() {
    let log = crate::sse::test_log::ErrorLog::capture_field("trigger");
    let mut view = cell(vec![leaf("", "a", 10)]);
    view.split_demand = 3;
    let mut policy = Policy::default();
    tick(&mut policy, &mut view, T0);
    let decided = Decision::Split {
        prefix: String::new(),
        kind: SplitKind::Normal,
        doubling: true,
        fleet_axis: 3,
    };
    assert_eq!(tick(&mut policy, &mut view, READY), decided);
    assert_eq!(
        log.causes(),
        [format!(
            "prefix=root kind=Normal fired=fleet appends=10/100 split_line_pct=70 \
             emergency_line_pct=90 over_since_ms=none emergency_since_ms=none \
             split_sustain_ms=600000 emergency_sustain_ms=45000 live=2 split_demand=3 \
             fleet_axis=3 fleet_since_ms={T0} decision=split prefix=root kind=normal \
             doubling=true fleet_axis=3"
        )]
    );
}
