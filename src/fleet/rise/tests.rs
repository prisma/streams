#![cfg(test)]
//! The rise exemption's rules, each by its edge (the module's (a) to (e)).

use super::{own_rise, split_published};
use crate::fleet::{Desired, Member, OverrideEntry, Overrides};
use crate::topology::model::Topology;

const NOW: i64 = 1_000_000;
const COOLDOWN: i64 = 10_000;
/// The count's publish: 5 s ago, younger than any settle.
const ROSE: i64 = NOW - 5_000;

/// Two two-bit leaves, then `00` split: five leaves, the latest version a split's publish.
fn after_split() -> Topology {
    let cell = crate::config::validation::InitialShards::new(4)
        .unwrap()
        .topology(1 << 20);
    let (reserved, homes) = cell.reserve_homes().unwrap();
    reserved.split("00", homes, "op").unwrap()
}

fn desired(count: u64) -> Desired {
    Desired {
        count,
        reason: "t".into(),
        epoch: 2,
        computed_at_ms: ROSE,
        pending_events: Vec::new(),
    }
}

/// The overrides document listing `members`, with `entries` (prefix, to, ms).
fn overrides(members: &[&str], entries: &[(&str, &str, i64)]) -> Overrides {
    let member = |name: &&str| Member {
        name: (*name).to_string(),
        boot_id: None,
    };
    let entry = |(prefix, to, ms): &(&str, &str, i64)| {
        let to = (*to).to_string();
        ((*prefix).to_string(), OverrideEntry { to, ms: *ms })
    };
    Overrides {
        entries: entries.iter().map(entry).collect(),
        members: Some(members.iter().map(member).collect()),
        ..Default::default()
    }
}

const FIVE: [&str; 5] = [
    "streams-1",
    "streams-2",
    "streams-3",
    "streams-4",
    "streams-5",
];

/// The rise of a split that landed: five leaves, a count of five, five members listed, and the
/// joiner's landing move made after the count's publish.
fn landed() -> (Topology, Desired, Overrides) {
    let joined = overrides(&FIVE, &[("10", "streams-5", ROSE + 1_000)]);
    (after_split(), desired(5), joined)
}

fn exempt(topology: &Topology, demand: u64, desired: &Desired, overrides: &Overrides) -> bool {
    own_rise(
        &topology.shards,
        demand,
        Some(desired),
        overrides,
        (NOW, COOLDOWN),
    )
}

/// **A split's publish is two homes born at its version, each of one parent**: a cell's first
/// version is none, a split's is, and a merge's (one home of two parents) is not.
#[test]
fn a_split_publish_is_two_homes_of_one_parent_born_at_its_version() {
    let first = crate::config::validation::InitialShards::new(4)
        .unwrap()
        .topology(1 << 20);
    assert!(!split_published(&first.shards), "a cell's first version");
    let split = after_split();
    assert!(split_published(&split.shards), "a split's publish");
    let (reserved, home) = split.reserve_home().unwrap();
    let merged = reserved.merged("00", home, "op").unwrap();
    assert!(!split_published(&merged.shards), "a merge's publish");
}

/// **The landed rise of a split exempts it** (L14 fix 2'), and the rise's young count and the
/// joiner's young landing move are what it exempts.
#[test]
fn a_splits_landed_rise_is_its_own() {
    let (topology, desired, overrides) = landed();
    assert!(exempt(&topology, 1, &desired, &overrides));
}

/// **(b) and (c)**: no exemption without split demand, nor for a count that is not the leaf count
/// (a rise the split did not make room for), nor with no count published.
#[test]
fn no_rise_is_own_without_demand_or_at_another_count() {
    let (topology, desired, overrides) = landed();
    assert!(!exempt(&topology, 0, &desired, &overrides), "no demand");
    let four = overrides_of(4);
    assert!(
        !exempt(&topology, 1, &self::desired(4), &four),
        "a count below the leaves"
    );
    let none = own_rise(&topology.shards, 1, None, &overrides, (NOW, COOLDOWN));
    assert!(!none, "no count published");
}

/// The document of the first `count` ordinals listed, with no entry.
fn overrides_of(count: usize) -> Overrides {
    overrides(&FIVE[..count], &[])
}

/// **(a)**: after a merge's publish no rise is a split's own.
#[test]
fn no_rise_is_own_after_a_merge() {
    let (split, _, _) = landed();
    let (reserved, home) = split.reserve_home().unwrap();
    let merged = reserved.merged("00", home, "op").unwrap();
    assert!(!exempt(&merged, 1, &desired(4), &overrides_of(4)));
}

/// **(d), the pending join 02d5fb83c protects**: with the joiner unlisted (a leaf pinned for it),
/// or with a member beyond the count still listed (a leave), or with no listing, no rise is a
/// split's own.
#[test]
fn a_pending_join_or_leave_keeps_the_rise_held() {
    let topology = after_split();
    let desired = desired(5);
    let unlisted = overrides(&FIVE[..4], &[("01", "streams-1", 0)]);
    assert!(
        !exempt(&topology, 1, &desired, &unlisted),
        "the joiner unlisted"
    );
    let mut six = FIVE.to_vec();
    six.push("streams-6");
    let leaving = overrides(&six, &[]);
    assert!(!exempt(&topology, 1, &desired, &leaving), "a leave pending");
    let older = Overrides::default();
    assert!(!exempt(&topology, 1, &desired, &older), "no listing");
}

/// **(d) reads a pin as a join only while its joiner is unlisted** (the lead's ruling L17): with
/// every ordinal within the count listed and the joiner's landing move made, a pin a member still
/// keeps on another leaf (return-home holding its return) leaves the rise a split's own.
#[test]
fn a_pin_kept_after_its_joiner_is_listed_leaves_the_rise_its_own() {
    let topology = after_split();
    let kept = [("10", "streams-5", ROSE + 1_000), ("01", "streams-1", 0)];
    assert!(exempt(&topology, 1, &desired(5), &overrides(&FIVE, &kept)));
}

/// **(e)**: a young override that is not the joiner's landing, by its target or by being older
/// than the count's publish, keeps the rise held; an old one does not.
#[test]
fn only_the_joiners_landing_moves_are_exempt() {
    let topology = after_split();
    let desired = desired(5);
    let elsewhere = overrides(&FIVE, &[("10", "streams-2", ROSE + 1_000)]);
    assert!(
        !exempt(&topology, 1, &desired, &elsewhere),
        "another target"
    );
    let before = overrides(&FIVE, &[("10", "streams-5", ROSE - 1)]);
    assert!(!exempt(&topology, 1, &desired, &before), "before the rise");
    let old = overrides(&FIVE, &[("10", "streams-2", NOW - COOLDOWN)]);
    assert!(
        exempt(&topology, 1, &desired, &old),
        "past the move cooldown"
    );
}
