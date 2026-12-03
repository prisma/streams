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

/// Whether the return `candidate` is held: the home would hold [`GAP`] or more leaves than a
/// member within the count other than the home: the giver, at what it holds less this return
/// and the `giving` before it, or a healthy member at its `holdings` (each member's leaves by
/// the document, its reserved shards included). A member that may not receive (`healthy`) is no
/// measure of the spread: nothing could even it out.
pub(super) fn holds(
    candidate: &Candidate<'_>,
    holdings: &[(String, usize)],
    healthy: impl Fn(&str) -> bool,
) -> bool {
    let after = |(member, held): &(String, usize)| {
        if member == candidate.giver {
            Some(held.saturating_sub(candidate.giving.saturating_add(1)))
        } else {
            healthy(member).then_some(*held)
        }
    };
    holdings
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
    /// `streams-2` leaves 1-2-1: allowed.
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
            !holds(&returning_11, &layout, |_| true),
            "11 returns: 1-2-1"
        );
    }

    /// **The 70k burst 2** (01:31:41): `streams-3` returns split 10's children in one pass. The first
    /// return (100 to `streams-4`, which holds `00`) leaves 1-1-1-2: allowed. The second, judged
    /// with the first already given (101 to `streams-2`, which holds `11`), would leave
    /// `streams-3` none and `streams-2` two: held.
    #[test]
    fn a_giver_returning_twice_in_one_pass_keeps_its_last_leaf_while_homes_hold_one() {
        let layout = holdings(&[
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
        assert!(!holds(&first, &layout, |_| true), "100 returns");
        let second = Candidate {
            home: "streams-2",
            home_after: 2,
            giver: "streams-3",
            giving: 1,
        };
        assert!(holds(&second, &layout, |_| true), "101 stays on streams-3");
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
        let lagging = holdings(&[("a", 1), ("b", 2), ("c", 2), ("d", 0)]);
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
