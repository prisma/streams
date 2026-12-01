#![cfg(test)]
//! The count balance's fair share over the members within the count (Addendum 41 B item 2).

use std::collections::HashMap;

use super::FleetRead;
use crate::fleet::{OverrideEntry, Overrides};

/// Six leaves owned three, one and two by `streams-1`, `streams-2` and `streams-3`. With a count of
/// two the share is three over the two members within it, so `streams-1` at three moves nothing,
/// and `streams-3`, beyond the count but still in the ring, has no rank: its leaves are its own
/// leave's to move. With a count of three the share is two and `streams-1` gives `streams-2` one.
#[test]
fn the_share_divides_by_the_members_within_the_count() {
    let active: Vec<String> = ["streams-1", "streams-2", "streams-3"]
        .map(String::from)
        .to_vec();
    let owners = [
        "streams-1",
        "streams-1",
        "streams-1",
        "streams-2",
        "streams-3",
        "streams-3",
    ];
    let prefixes: Vec<String> = (0..6).map(|k| format!("{k:03b}")).collect();
    let entry = |to: &str| OverrideEntry {
        to: to.to_string(),
        ms: 0,
    };
    let entries: HashMap<String, OverrideEntry> = prefixes
        .iter()
        .zip(owners)
        .map(|(prefix, owner)| (prefix.clone(), entry(owner)))
        .collect();
    let read = |count| FleetRead {
        active: active.clone(),
        count,
        lags: active.iter().map(|member| (member.clone(), 0)).collect(),
        reserved: HashMap::new(),
        sources: Vec::new(),
        overrides: Overrides {
            entries: entries.clone().into_iter().collect(),
            ..Overrides::default()
        },
        aged: crate::fleet::repository::bearer::Aged::before(1),
        join_pending: false,
        beats: Vec::new(),
    };
    let moves = [
        read(2).plan(&prefixes, "streams-1", |_| true),
        read(2).plan(&prefixes, "streams-3", |_| true),
        read(3).plan(&prefixes, "streams-1", |_| true),
    ];
    let three = Some(("000".to_string(), "streams-2".to_string()));
    assert_eq!(moves, [None, None, three]);
}

/// Why a pending join pauses count balance (GATE-DECISION-s22-join-2026-11-20 Addenda 94 §2, 95):
/// eight leaves over `streams-1` and `streams-2` with the count risen to three and `streams-3` not
/// yet listed. `streams-1` holds its four homes and `001` by an aged entry, one past the share of
/// four, and the move it would make gives `001` to `streams-2`, though `001`'s home over the
/// prospective ring is the joiner: the join would then move it again. The pass holds it instead
/// (`a_pending_join_holds_the_count_move_for_join_phase_and_one_cooldown` pins the pause).
#[test]
fn a_count_move_in_a_pending_join_would_move_a_leaf_the_join_moves_again() {
    let active: Vec<String> = ["streams-1", "streams-2"].map(String::from).to_vec();
    let prefixes: Vec<String> = (0..8).map(|k| format!("{k:03b}")).collect();
    let entry = OverrideEntry {
        to: "streams-1".to_string(),
        ms: 0,
    };
    let overrides = Overrides {
        entries: [("001".to_string(), entry)].into_iter().collect(),
        members: Some(
            active
                .iter()
                .map(|name| crate::fleet::Member {
                    name: name.clone(),
                    boot_id: None,
                })
                .collect(),
        ),
        ..Overrides::default()
    };
    let prospective = crate::fleet::pending::prospective(&active, &overrides, 3).unwrap();
    let home = |ring: &[String]| ring[crate::ownership::ring_pick("001", ring)].clone();
    assert_eq!(
        (home(&active), home(&prospective)),
        ("streams-2".into(), "streams-3".into())
    );
    let read = FleetRead {
        active: active.clone(),
        count: 3,
        lags: active.iter().map(|member| (member.clone(), 0)).collect(),
        reserved: HashMap::new(),
        sources: Vec::new(),
        overrides,
        aged: crate::fleet::repository::bearer::Aged::before(1),
        join_pending: true,
        beats: Vec::new(),
    };
    let moved = Some(("001".to_string(), "streams-2".to_string()));
    assert_eq!(read.plan(&prefixes, "streams-1", |_| true), moved);
}
