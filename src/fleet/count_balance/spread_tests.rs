#![cfg(test)]
//! Count balance's spread rule (`pick`; the lead's ruling L5 on GATE-DECISION-s22-join-2026-11-20,
//! edge change #236 amendment S1): while no member is past the share, a member owning a gap of two
//! more than a healthy member gives it one, and one move never reopens the gap it closed.

use super::pick;

fn members(n: usize) -> Vec<String> {
    (1..=n).map(|k| format!("streams-{k}")).collect()
}

/// `counts[i]` shards owned by `active[i]`, numbered in order.
fn owned(active: &[String], counts: &[usize]) -> Vec<(String, String)> {
    active
        .iter()
        .zip(counts)
        .flat_map(|(member, n)| std::iter::repeat_n(member.clone(), *n))
        .enumerate()
        .map(|(k, member)| (format!("{k:04b}"), member))
        .collect()
}

/// Each member's count over `owners`, in `active`'s order.
fn counts(owners: &[(String, String)], active: &[String]) -> Vec<usize> {
    let held = |m: &String| owners.iter().filter(|(_, o)| o == m).count();
    active.iter().map(held).collect()
}

/// Each member's pick over `owners`, in `active`'s order.
fn picks(owners: &[(String, String)], active: &[String]) -> Vec<Option<(String, String)>> {
    let pick = |me: &String| pick(owners, active, me, |_| true, |_| true);
    active.iter().map(pick).collect()
}

/// Apply `moves` (prefix, to) to `owners`.
fn apply(owners: &mut [(String, String)], moves: &[Option<(String, String)>]) {
    for (prefix, to) in moves.iter().flatten() {
        let entry = owners
            .iter_mut()
            .find(|(p, _)| p == prefix)
            .expect("a shard");
        entry.1.clone_from(to);
    }
}

/// **confirm-26dcd1f7b's 70k burst 2**: five leaves over four members at 2-2-1-0. Nobody is past
/// ceil(5/4) = 2, so before the spread rule nobody moved and `streams-4` idled at none while
/// `streams-1` and `streams-2` ran out of admission. Now the first of the two holding two (by name)
/// gives `streams-4` its first shard; the second has no receiver of its own rank, so the two never
/// take one receiver at the same tick; the members holding one or none owe nothing.
#[test]
fn a_member_two_past_a_healthy_member_gives_it_one_while_nobody_is_past_the_share() {
    let active = members(4);
    let owners = owned(&active, &[2, 2, 1, 0]);
    assert_eq!(
        picks(&owners, &active),
        [
            Some(("0000".to_string(), "streams-4".to_string())),
            None,
            None,
            None
        ]
    );
}

/// **A balanced layout moves nothing, and one move never reopens the gap it closed.** Every layout
/// whose largest and smallest counts differ by at most one gives no member a move. 2-2-1-0 after
/// its one move is 1-2-1-1, which gives none. 2-2-2-0-0 (six leaves over five, a share of two)
/// moves twice at one tick, the first two givers to different receivers, and the third waits:
/// 1-1-2-1-1, which gives none.
#[test]
fn a_balanced_layout_gives_no_move_and_a_move_never_reopens_its_gap() {
    for layout in [
        [1, 1, 1, 1],
        [2, 1, 1, 1],
        [2, 2, 1, 1],
        [2, 2, 2, 1],
        [0, 0, 0, 0],
    ] {
        let active = members(4);
        let owners = owned(&active, &layout);
        assert!(
            picks(&owners, &active).iter().all(Option::is_none),
            "{layout:?} is even"
        );
    }
    let cases: [(&[usize], &[usize]); 2] = [
        (&[2, 2, 1, 0], &[1, 2, 1, 1]),
        (&[2, 2, 2, 0, 0], &[1, 1, 2, 1, 1]),
    ];
    for (start, settled) in cases {
        let active = members(start.len());
        let mut owners = owned(&active, start);
        let moves = picks(&owners, &active);
        apply(&mut owners, &moves);
        assert_eq!(
            counts(&owners, &active),
            settled,
            "{start:?} after one tick"
        );
        assert!(
            picks(&owners, &active).iter().all(Option::is_none),
            "{start:?}: the next tick moves nothing"
        );
    }
}

/// **The spread rule stays out of the share's way.** While a member is past the share only it
/// moves: at 4-2-0-0 (six leaves over four, a share of two) `streams-2`, two past `streams-3`,
/// waits for `streams-1`. A receiver that may not receive measures nothing: at 2-2-1-0 with
/// `streams-4` lagging there is no move. A giver whose every shard has an override moves none.
#[test]
fn the_spread_rule_waits_for_the_share_and_never_gives_to_a_member_that_may_not_receive() {
    let active = members(4);
    let past = owned(&active, &[4, 2, 0, 0]);
    let moves = picks(&past, &active);
    assert_eq!(
        moves,
        [
            Some(("0000".to_string(), "streams-3".to_string())),
            None,
            None,
            None
        ],
        "only the member past the share moves"
    );
    let gapped = owned(&active, &[2, 2, 1, 0]);
    let healthy = |m: &str| m != "streams-4";
    assert_eq!(
        pick(&gapped, &active, "streams-1", healthy, |_| true),
        None,
        "streams-4 may not receive, and streams-3 is one short of the gap"
    );
    assert_eq!(
        pick(&gapped, &active, "streams-1", |_| true, |_| false),
        None,
        "no shard of streams-1 may move"
    );
}

/// **The spread converges.** From every layout of up to eight shards over four members, rounds of
/// both rules (each member moving against the owners the moves before it left) reach a spread of
/// at most one within eight rounds, then stop.
#[test]
fn rounds_of_both_rules_reach_a_spread_of_one_and_stop() {
    let active = members(4);
    for code in 0..9_usize.pow(4) {
        let layout: Vec<usize> = (0..4).map(|i| code / 9_usize.pow(i) % 9).collect();
        if layout.iter().sum::<usize>() > 8 {
            continue;
        }
        let mut owners = owned(&active, &layout);
        for _ in 0..8 {
            for me in &active {
                let moved = pick(&owners, &active, me, |_| true, |_| true);
                apply(&mut owners, &[moved]);
            }
        }
        let held = counts(&owners, &active);
        let spread = held.iter().max().unwrap() - held.iter().min().unwrap();
        assert!(spread <= 1, "{layout:?} settled at {held:?}");
        assert!(
            picks(&owners, &active).iter().all(Option::is_none),
            "{layout:?} still moving at {held:?}"
        );
    }
}
