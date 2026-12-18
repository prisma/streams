#![cfg(test)]
//! A leaf whose resident count saws across the split line (the lead's ruling L3, edge change
//! #277). The numbers are leaf 0's published `streams` axis on confirm-020827982 at 40k, from the
//! ramp's `settle-40000.jsonl` / `watch-40000.jsonl` rows' `topology.leaf_loads["0"]`
//! (`resident_streams` of 8,192, 15:56:40-15:58:21Z): the low ones are samples the sealer's idle
//! sweep had just emptied (64.3%, 55.4%, 50.2%, ...), the high ones samples before a sweep
//! (87.1%, 80.3%, 89.1%, ...). They are laid one per 10 s pass here, so they show what the leg's
//! samples can show, not the exact counts the owner's passes judged.

use super::tests::{T0, cell, limits};
use super::{Axis, Decision, Hold, Leaf, Limits, Policy, SplitKind, Usage, View};
use std::collections::BTreeMap;

/// The rig's split sustain (`SHARD_SPLIT_SUSTAIN_SECS=20`) on rev 4's table.
fn rig() -> Limits {
    Limits {
        split_sustain_ms: 20_000,
        ..limits()
    }
}

/// `0` on `a` with `pct` of its 8,192 handles resident, beside two quiet leaves on `b` (one ready
/// leaf of three: no doubling).
fn cell_at(pct: u64) -> View {
    let leaf = |prefix: &str, owner: &str, used: u64| Leaf {
        prefix: prefix.to_owned(),
        born_ms: 0,
        owner: owner.to_owned(),
        beat_ms: None,
        load: BTreeMap::from([(
            Axis::Streams,
            Usage {
                used,
                safe: 8_192,
                ..Usage::default()
            },
        )]),
        arrived_ms: None,
    };
    cell(vec![
        leaf("0", "a", 8_192 * pct / 1_000),
        leaf("10", "b", 2_000),
        leaf("11", "b", 2_000),
    ])
}

/// The decisions of passes 10 s apart over `per_mille` (of 8,192) for `0`, from `T0`.
fn passes(per_mille: &[u64]) -> Vec<Decision> {
    let mut policy = Policy::default();
    per_mille
        .iter()
        .enumerate()
        .map(|(n, pct)| {
            let now_ms = T0 + 10_000 * i64::try_from(n).unwrap();
            let mut view = cell_at(*pct);
            view.now_ms = now_ms;
            for leaf in &mut view.leaves {
                leaf.beat_ms = Some(now_ms);
            }
            policy.decide(&view, &rig())
        })
        .collect()
}

/// **A count that dips under the line once in three passes never completes the split sustain**:
/// the leg's samples with a sweep's dip every third pass (74.7, 73.0 then 55.4; 89.1, 75.0 then
/// 50.2; ...) hold steady on every pass.
#[test]
fn a_resident_count_dipping_once_in_three_passes_never_completes_the_sustain() {
    let sawtooth = [643, 747, 730, 554, 638, 891, 750, 502, 733, 757, 611, 841];
    let steady = Decision::Hold(Hold::Steady);
    assert!(
        passes(&sawtooth).iter().all(|d| *d == steady),
        "{:?}",
        passes(&sawtooth)
    );
}

/// **The same shard's peaks between beats complete it**: the most the shard held in each pass's
/// interval (69.3, then 87.1, 73.0, 80.3, all over 70%) keeps the sustain from the second pass,
/// and the fourth, 20 s on, splits `0`.
#[test]
fn the_peaks_between_beats_complete_the_sustain_and_split_the_leaf() {
    let peaks = [693, 871, 730, 803];
    let decisions = passes(&peaks);
    assert_eq!(
        decisions[..3].to_vec(),
        vec![Decision::Hold(Hold::Steady); 3]
    );
    assert_eq!(
        decisions[3],
        Decision::Split {
            prefix: "0".to_owned(),
            kind: SplitKind::Normal,
            doubling: false,
            fleet_axis: 0,
        }
    );
}

/// A 6-leaf cell with two depth-2 leaves (`10`, `11`) at `pct` per mille of 8,192 resident
/// handles while the four depth-3 leaves sit at 25% (`2,048`).
fn six_leaf_cell(pct: u64, live: u32) -> View {
    let leaf = |prefix: &str, used: u64| Leaf {
        prefix: prefix.to_owned(),
        born_ms: 0,
        owner: "a".to_owned(),
        beat_ms: None,
        load: BTreeMap::from([(
            Axis::Streams,
            Usage {
                used,
                safe: 8_192,
                ..Usage::default()
            },
        )]),
        arrived_ms: None,
    };
    let mut view = cell(vec![
        leaf("000", 2_048),
        leaf("001", 2_048),
        leaf("010", 2_048),
        leaf("011", 2_048),
        leaf("10", 8_192 * pct / 1_000),
        leaf("11", 8_192 * pct / 1_000),
    ]);
    view.live = live;
    if live == 1 {
        view.instances.truncate(1);
    }
    view
}

/// **A solo-sustained minority split completes after `streams-2` joins**: at `live == 1`, leaves
/// `10` and `11` (2 of 6, so no doubling) at 51% sustain past `SOLO_SPLIT_LINE_PCT` (50%) and
/// emit `AskInstance`. When `streams-2` boots (`live == 2`), `split_line` jumps to 70%, yet the
/// latched leaves hold `FleetSettling` while the new count settles and then split `10` and `11`
/// instead of wiping `sustain.over` and entering a permanent `1 <-> 2` sawtooth.
#[test]
fn solo_ask_instance_latches_sustained_minority_leaves_across_join() {
    let at = Limits {
        split_sustain_ms: 20_000,
        cooldown_ms: 60_000,
        override_cooldown_ms: 60_000,
        ..limits()
    };
    let mut policy = Policy::default();
    let step = |policy: &mut Policy, view: &mut View, now_ms: i64| {
        view.now_ms = now_ms;
        for leaf in &mut view.leaves {
            leaf.beat_ms = Some(now_ms);
        }
        policy.decide(view, &at)
    };
    let mut solo = six_leaf_cell(510, 1);
    assert_eq!(
        step(&mut policy, &mut solo, T0),
        Decision::Hold(Hold::Steady)
    );
    assert_eq!(
        step(&mut policy, &mut solo, T0 + 20_000),
        Decision::AskInstance {
            resident: 3,
            max: 7,
        }
    );
    // Second member joins: desired_computed_ms is fresh, live rises 1 -> 2.
    let mut joined = six_leaf_cell(510, 2);
    joined.desired_computed_ms = Some(T0 + 25_000);
    assert_eq!(
        step(&mut policy, &mut joined, T0 + 30_000),
        Decision::Hold(Hold::FleetSettling),
        "latched solo split must stay a split candidate during FleetSettling"
    );
    assert!(policy.decided_split());
    // FleetSettling clears at T0 + 85_000: leaf `10` splits first.
    assert_eq!(
        step(&mut policy, &mut joined, T0 + 85_000),
        Decision::Split {
            prefix: "10".to_owned(),
            kind: SplitKind::Normal,
            doubling: false,
            fleet_axis: 0,
        }
    );
    // `10` has now split into `100` and `101`; `11` remains latched across Cooldown and splits next.
    joined.leaves.retain(|leaf| leaf.prefix != "10");
    joined.leaves.push(Leaf {
        prefix: "100".to_owned(),
        born_ms: T0 + 90_000,
        owner: "a".to_owned(),
        beat_ms: None,
        load: BTreeMap::from([(
            Axis::Streams,
            Usage {
                used: 2_080,
                safe: 8_192,
                ..Usage::default()
            },
        )]),
        arrived_ms: None,
    });
    joined.leaves.push(Leaf {
        prefix: "101".to_owned(),
        born_ms: T0 + 90_000,
        owner: "b".to_owned(),
        beat_ms: None,
        load: BTreeMap::from([(
            Axis::Streams,
            Usage {
                used: 2_080,
                safe: 8_192,
                ..Usage::default()
            },
        )]),
        arrived_ms: None,
    });
    joined.last_op_end_ms = Some(T0 + 90_000);
    assert_eq!(
        step(&mut policy, &mut joined, T0 + 100_000),
        Decision::Hold(Hold::Cooldown)
    );
    assert_eq!(
        step(&mut policy, &mut joined, T0 + 150_000),
        Decision::Split {
            prefix: "11".to_owned(),
            kind: SplitKind::Normal,
            doubling: false,
            fleet_axis: 0,
        }
    );
}

/// **The solo latch is strictly bounded**: it clears when the leaf's load falls below the solo
/// line, when its beat goes stale, when `born_ms` changes, or once its TTL expires
/// (`split_sustain_ms.max(cooldown_ms * 3)`).
#[test]
fn solo_latch_clears_on_load_drop_recreation_or_ttl_expiry() {
    let at = Limits {
        split_sustain_ms: 20_000,
        cooldown_ms: 40_000,
        override_cooldown_ms: 50_000,
        ..limits()
    };
    let arm = |policy: &mut Policy, lim: &Limits| {
        let mut solo = six_leaf_cell(510, 1);
        solo.now_ms = T0;
        for l in &mut solo.leaves {
            l.beat_ms = Some(T0);
        }
        assert_eq!(policy.decide(&solo, lim), Decision::Hold(Hold::Steady));
        solo.now_ms = T0 + lim.split_sustain_ms;
        for l in &mut solo.leaves {
            l.beat_ms = Some(solo.now_ms);
        }
        assert!(matches!(
            policy.decide(&solo, lim),
            Decision::AskInstance { .. }
        ));
    };

    // 1. Load drops below 50%: latch clears immediately.
    let mut policy = Policy::default();
    arm(&mut policy, &at);
    let mut quiet = six_leaf_cell(490, 2);
    quiet.now_ms = T0 + 30_000;
    for l in &mut quiet.leaves {
        l.beat_ms = Some(quiet.now_ms);
    }
    assert_eq!(policy.decide(&quiet, &at), Decision::Hold(Hold::Steady));

    // 2. Stale beat on latched leaves (age 30_001 > beat_stale_ms 30_000): latch clears.
    let mut policy = Policy::default();
    arm(&mut policy, &at);
    let mut stale = six_leaf_cell(510, 2);
    stale.now_ms = T0 + 50_001;
    for l in &mut stale.leaves {
        l.beat_ms = Some(T0 + 20_000);
    }
    assert_eq!(policy.decide(&stale, &at), Decision::Hold(Hold::Steady));

    // 3. Leaf recreated with new born_ms: latch clears.
    let mut policy = Policy::default();
    arm(&mut policy, &at);
    let mut reborn = six_leaf_cell(510, 2);
    reborn.now_ms = T0 + 30_000;
    for l in &mut reborn.leaves {
        l.born_ms = T0 + 25_000;
        l.beat_ms = Some(reborn.now_ms);
    }
    assert_eq!(policy.decide(&reborn, &at), Decision::Hold(Hold::Steady));

    // 4. TTL boundary when 3 * cooldown_ms (120s) > split_sustain_ms (20s).
    for (offset, splits) in [(120_000, true), (120_001, false)] {
        let mut policy = Policy::default();
        arm(&mut policy, &at);
        let mut view = six_leaf_cell(510, 2);
        view.now_ms = T0 + 20_000 + offset;
        for l in &mut view.leaves {
            l.beat_ms = Some(view.now_ms);
        }
        assert_eq!(
            matches!(policy.decide(&view, &at), Decision::Split { .. }),
            splits,
            "offset {offset}"
        );
    }

    // 5. TTL boundary when split_sustain_ms (600s) > 3 * cooldown_ms (180s).
    let prod = limits();
    for (offset, splits) in [(600_000, true), (600_001, false)] {
        let mut policy = Policy::default();
        arm(&mut policy, &prod);
        let mut view = six_leaf_cell(510, 2);
        view.now_ms = T0 + prod.split_sustain_ms + offset;
        for l in &mut view.leaves {
            l.beat_ms = Some(view.now_ms);
        }
        assert_eq!(
            matches!(policy.decide(&view, &prod), Decision::Split { .. }),
            splits,
            "prod offset {offset}"
        );
    }
}

/// **Neither a non-`AskInstance` hold at `live == 1` nor an `AskInstance` at `live >= 2` arms the
/// solo latch**: only an actual `AskInstance` from a one-member cell latches minority leaves.
#[test]
fn solo_latch_arms_only_on_live_one_ask_instance() {
    let at = Limits {
        split_sustain_ms: 20_000,
        cooldown_ms: 60_000,
        override_cooldown_ms: 60_000,
        ..limits()
    };
    let tick_at = |policy: &mut Policy, view: &mut View, now_ms: i64| {
        view.now_ms = now_ms;
        for l in &mut view.leaves {
            l.beat_ms = Some(now_ms);
        }
        policy.decide(view, &at)
    };

    // 1. At live == 1, a sustained leaf held by Cooldown (not AskInstance) must not latch.
    let mut policy = Policy::default();
    let mut solo = six_leaf_cell(510, 1);
    assert_eq!(
        tick_at(&mut policy, &mut solo, T0),
        Decision::Hold(Hold::Steady)
    );
    solo.last_op_end_ms = Some(T0 + 10_000);
    assert_eq!(
        tick_at(&mut policy, &mut solo, T0 + 20_000),
        Decision::Hold(Hold::Cooldown)
    );
    let mut joined = six_leaf_cell(510, 2);
    assert_eq!(
        tick_at(&mut policy, &mut joined, T0 + 80_000),
        Decision::Hold(Hold::Steady),
        "Hold(Cooldown) at live == 1 must not arm solo latch"
    );

    // 2. At live == 2, AskInstance (all members full) at 75% must not latch when load drops to 55%.
    let mut policy = Policy::default();
    let mut full = six_leaf_cell(750, 2);
    for inst in &mut full.instances {
        inst.resident_shards = at.shards_per_instance_max;
    }
    assert_eq!(
        tick_at(&mut policy, &mut full, T0),
        Decision::Hold(Hold::Steady)
    );
    assert_eq!(
        tick_at(&mut policy, &mut full, T0 + 20_000),
        Decision::AskInstance {
            resident: at.shards_per_instance_max,
            max: at.shards_per_instance_max,
        }
    );
    let mut eased = six_leaf_cell(550, 2);
    assert_eq!(
        tick_at(&mut policy, &mut eased, T0 + 30_000),
        Decision::Hold(Hold::Steady),
        "AskInstance at live == 2 must not arm solo latch"
    );
}
