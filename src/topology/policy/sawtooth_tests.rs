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
                top_entity: 0,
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
