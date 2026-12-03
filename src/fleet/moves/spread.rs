//! Return-home's spread hold (the lead's ruling L5 on GATE-DECISION-s22-join-2026-11-20, edge
//! change #236 amendment S1): a return does not land a leaf on its home while that leaves the home
//! a whole gap (two leaves) more than another member, the giver included once it has given.
//! Count balance closes the same gap (`count_balance::pick`), so the two never undo each other: a
//! count move to the member holding fewest is never returned while its return would reopen it.
//!
//! On confirm-26dcd1f7b two returns did open it. At 40k, `01` returned to `streams-1` (holding
//! `00`) and left its giver `streams-2` holding none: 2-0-2. At 70k, `streams-3` returned both of
//! split 10's children in one pass, to `streams-4` and `streams-2`, which already held a leaf each,
//! and kept none: 2-2-1-0, which no count move reaches while nobody is past the share.
//!
//! The tie rule (the lead's ruling L12 C): nor does a return land a leaf on its home while that
//! leaves the home more than the giver keeps, so a return moves a leaf only from a giver holding at
//! least two more than its home. A return that leaves the spread as it was only swaps which member
//! holds more: on record-72a4c7392 at 40k, with three leaves over two members, `streams-2` returned
//! `00` (2-1 to 1-2) and `streams-1` then returned `1` (back to 2-1), and the second move put three
//! quarters of the keyspace on one member. A giver beyond the count (a leaver) is not in the
//! holdings and is not held by it.

/// The gap the hold keeps a return from opening, as count balance's spread rule closes it.
const GAP: usize = 2;

/// One return-home candidate as the hold judges it: the home, what the home would hold once
/// this return and those before it in the home's order land (`home_after`), the giver, and how
/// many leaves the giver already returns this pass before this one (`giving`).
pub(super) struct Candidate<'a> {
    pub(super) home: &'a str,
    pub(super) home_after: usize,
    pub(super) giver: &'a str,
    pub(super) giving: usize,
}

/// Whether the return `candidate` is held: the home would hold more leaves than the giver keeps
/// (the tie rule, [`crate::fleet::tie_holds`]), or [`GAP`] or more leaves than a member within the count other than the home:
/// the giver, at what it holds less this return and the `giving` before it, or a healthy member at
/// its `holdings` (each member's leaves by the document, its reserved shards included). A member
/// that may not receive (`healthy`) is no measure of the spread: nothing could even it out.
pub(super) fn holds(
    candidate: &Candidate<'_>,
    holdings: &[(String, usize)],
    healthy: impl Fn(&str) -> bool,
) -> bool {
    let kept = |held: usize| held.saturating_sub(candidate.giving.saturating_add(1));
    let after = |(member, held): &(String, usize)| {
        if member == candidate.giver {
            Some(kept(*held))
        } else {
            healthy(member).then_some(*held)
        }
    };
    let tie = holdings
        .iter()
        .find(|(member, _)| member == candidate.giver)
        .is_some_and(|(_, held)| {
            crate::fleet::tie_holds(candidate.home_after, *held, candidate.giving)
        });
    tie || holdings
        .iter()
        .filter(|(member, _)| member != candidate.home)
        .filter_map(after)
        .min()
        .is_some_and(|fewest| candidate.home_after >= fewest.saturating_add(GAP))
}

#[cfg(test)]
mod tests {
    use super::{Candidate, holds};

    fn holdings(counts: &[(&str, usize)]) -> Vec<(String, usize)> {
        counts.iter().map(|(m, n)| ((*m).to_string(), *n)).collect()
    }

    /// **The 40k settle** (confirm-26dcd1f7b, 01:27:41): `streams-1` holds `00`, `streams-2` holds
    /// `01` by its entry, `streams-3` holds `10` and `11`. Returning `01` to its home `streams-1`
    /// would leave `streams-1` two and `streams-2` none: held. `streams-3` returning `11` to
    /// `streams-2` would leave 1-2-1, the same spread with `streams-2` now holding more than its
    /// giver: held by the tie rule (L12 C; L5 allowed it).
    #[test]
    fn the_40k_settle_keeps_both_of_leaf_0s_children_off_one_member() {
        let layout = holdings(&[("streams-1", 1), ("streams-2", 1), ("streams-3", 2)]);
        let returning_01 = Candidate {
            home: "streams-1",
            home_after: 2,
            giver: "streams-2",
            giving: 0,
        };
        assert!(
            holds(&returning_01, &layout, |_| true),
            "01 stays on streams-2"
        );
        let returning_11 = Candidate {
            home: "streams-2",
            home_after: 2,
            giver: "streams-3",
            giving: 0,
        };
        assert!(
            holds(&returning_11, &layout, |_| true),
            "11 stays: 1-2-1 only swaps which member holds two"
        );
    }

    /// **The 70k burst 2** (01:31:41): `streams-3` returns split 10's children in one pass. The first
    /// return (100 to `streams-4`, which holds `00`) would leave 1-1-1-2 with `streams-4` holding
    /// more than its giver: held by the tie rule (L12 C; L5 allowed it). The second, judged with
    /// the first already given (101 to `streams-2`, which holds `11`), would leave `streams-3` none
    /// and `streams-2` two: held. With a third leaf on `streams-3`, the first returns (2-2 kept) and
    /// the second is held only because the first counts as given.
    #[test]
    fn a_giver_returning_twice_in_one_pass_keeps_its_last_leaf_while_homes_hold_one() {
        let mut layout = holdings(&[
            ("streams-1", 1),
            ("streams-2", 1),
            ("streams-3", 2),
            ("streams-4", 1),
        ]);
        let first = Candidate {
            home: "streams-4",
            home_after: 2,
            giver: "streams-3",
            giving: 0,
        };
        assert!(holds(&first, &layout, |_| true), "100 stays: a tie");
        let second = Candidate {
            home: "streams-2",
            home_after: 2,
            giver: "streams-3",
            giving: 1,
        };
        assert!(holds(&second, &layout, |_| true), "101 stays on streams-3");
        layout[2].1 = 3;
        assert!(
            !holds(&first, &layout, |_| true),
            "100 returns: 3 against 1"
        );
        assert!(holds(&second, &layout, |_| true), "101 stays: 100 is given");
        let uncounted = Candidate {
            giving: 0,
            ..second
        };
        assert!(
            !holds(&uncounted, &layout, |_| true),
            "counted as kept, it would return"
        );
    }

    /// **The tie rule** (the lead's ruling L12 C; record-72a4c7392 at 40k): a return is held when
    /// the home would hold more than the giver keeps, so only a giver at least two above its home
    /// returns. 2-1 to 1-2 is held (the leg's ping-pong of three leaves over two members); 2-0 and
    /// 3-1 return; a giver absent from the holdings (beyond the count) is not held by it.
    #[test]
    fn a_return_is_held_unless_its_giver_keeps_as_many_as_its_home() {
        let return_from = |giver: usize, home: usize| {
            let layout = holdings(&[("home", home), ("giver", giver)]);
            let candidate = Candidate {
                home: "home",
                home_after: home + 1,
                giver: "giver",
                giving: 0,
            };
            !holds(&candidate, &layout, |_| true)
        };
        assert!(!return_from(2, 1), "2-1 would only become 1-2");
        assert!(!return_from(1, 0), "1-0 would only become 0-1");
        assert!(return_from(2, 0), "2-0 becomes 1-1");
        assert!(return_from(3, 1), "3-1 becomes 2-2");
        let leaver = Candidate {
            home: "home",
            home_after: 1,
            giver: "leaver",
            giving: 0,
        };
        let within = holdings(&[("home", 0), ("other", 1)]);
        assert!(
            !holds(&leaver, &within, |_| true),
            "a leaver's leaf goes home"
        );
    }

    /// **No thrash**: a count move from `a` (2 of 2-2-1-0) to `d` is not returned while its
    /// return would reopen the gap; a drained home takes its leaf back (the ladder-p3 case
    /// return-home exists for); a member that may not receive measures nothing, and nor does the
    /// home itself.
    #[test]
    fn a_return_never_reopens_the_gap_a_count_move_closed() {
        let moved = holdings(&[("a", 1), ("b", 2), ("c", 1), ("d", 1)]);
        let back = Candidate {
            home: "a",
            home_after: 2,
            giver: "d",
            giving: 0,
        };
        assert!(
            holds(&back, &moved, |_| true),
            "d keeps the count move's leaf"
        );
        let drained = holdings(&[("a", 0), ("b", 3), ("c", 2)]);
        let home = Candidate {
            home: "a",
            home_after: 1,
            giver: "b",
            giving: 0,
        };
        assert!(
            !holds(&home, &drained, |_| true),
            "a drained home takes its leaf back"
        );
        let lagging = holdings(&[("a", 1), ("b", 3), ("c", 2), ("d", 0)]);
        let to_a = Candidate {
            home: "a",
            home_after: 2,
            giver: "b",
            giving: 0,
        };
        assert!(holds(&to_a, &lagging, |_| true), "d at none holds it");
        assert!(
            !holds(&to_a, &lagging, |m| m != "d"),
            "unless d may not receive"
        );
        let only_home = holdings(&[("a", 0)]);
        let alone = Candidate {
            home: "a",
            home_after: 5,
            giver: "z",
            giving: 0,
        };
        assert!(
            !holds(&alone, &only_home, |_| true),
            "no other member: no spread"
        );
    }
}
