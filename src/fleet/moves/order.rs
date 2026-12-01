//! The return order to one home (GATE-DECISION-s22-join-2026-11-20 Addenda 83 §1 and 157).
//!
//! Every giver of a home's leaves computes one order over the overrides document and the ring,
//! so the returns to that home stop at its fair share however many givers hold its leaves
//! (Addendum 83 §1). Its candidates are the entries that are **due** (Addendum 157 (a)): past
//! their window, read from the entry's stamp and the window, so every giver still computes the
//! same candidates and the same order. An entry inside its window is not in the order at all: it
//! cannot return for minutes, and a place in the share it held would keep every entry behind it
//! waiting. A candidate held this pass by something the document does not show (the home's lag,
//! a shield, a live intent's sources) keeps its place, so no later leaf jumps it.
//!
//! Two refinements, both towards yielding (Addendum 157 and the note after it):
//! - a giver counts **another giver's** entry due one skew allowance before its window, and its
//!   own at the window: near the edge it yields rather than races;
//! - the bearer's own early-due children (Addendum 154 (a)), which the document does not show as
//!   due, come after every entry due by the document: they take a place that is left, never one
//!   another giver's order has filled. Two bearers each with one for the same home can still both
//!   take its last place: one extra move, corrected by count balance (known and rare).

use crate::fleet::Overrides;
use crate::fleet::repository::bearer::{Aged, Due};

/// How long before its window a giver counts another giver's entry due: the clock skew between
/// two members' hosts the fleet allows (`fleet::join::SKEW_ALLOWANCE`, 2 s, the join ruling §4).
fn early_ms() -> i64 {
    i64::try_from(crate::fleet::join::SKEW_ALLOWANCE.as_millis()).unwrap_or(i64::MAX)
}

/// The return order to `home` as `aged`'s member reads `overrides` over the ring `active`: the
/// entries whose leaf the ring gives `home`, that name another holder (not void, not a C6(b)
/// no-op) and that are due; those due by the document by leaf, then this member's early-due
/// children by leaf.
pub(super) fn of<'a>(
    overrides: &'a Overrides,
    active: &[String],
    count: u64,
    aged: &Aged,
    home: &str,
) -> Vec<&'a String> {
    let (mut document, mut born) = (Vec::new(), Vec::new());
    for (leaf, entry) in &overrides.entries {
        let candidate = active[crate::ownership::ring_pick(leaf, active)] == home
            && entry.to != home
            && !super::void(overrides.members.as_deref(), active, &entry.to)
            && super::counted_home(active, overrides, count, leaf) != entry.to;
        match aged.due(leaf, entry, early_ms()).filter(|_| candidate) {
            Some(Due::Document) => document.push(leaf),
            Some(Due::Bearer) => born.push(leaf),
            None => {}
        }
    }
    document.sort();
    born.sort();
    document.extend(born);
    document
}

/// `prefix`'s place in `order`; past its end when it is not in it.
pub(super) fn rank(order: &[&String], prefix: &str) -> usize {
    order
        .iter()
        .position(|leaf| *leaf == prefix)
        .unwrap_or(order.len())
}

#[cfg(test)]
mod tests {
    use super::{of, rank};
    use crate::fleet::repository::bearer::Bearer;
    use crate::fleet::{Member, OverrideEntry, Overrides, return_home_allowed};

    const WINDOW_MS: i64 = 300_000;
    const MEMBERS: [&str; 4] = ["streams-1", "streams-2", "streams-3", "streams-4"];
    const HOME: &str = "streams-4";

    fn active() -> Vec<String> {
        MEMBERS.iter().map(|name| (*name).to_owned()).collect()
    }

    /// The first three leaves, in leaf order, that the ring gives [`HOME`].
    fn homed() -> [String; 3] {
        let active = active();
        let leaves: Vec<String> = (2..6)
            .flat_map(|len| (0..1_u32 << len).map(move |n| format!("{n:0len$b}")))
            .filter(|leaf| active[crate::ownership::ring_pick(leaf, &active)] == HOME)
            .take(3)
            .collect();
        <[String; 3]>::try_from(leaves).expect("three leaves the ring gives the home")
    }

    /// A document listing the four members with `entries` as (leaf, holder, stamp).
    fn document(entries: &[(&String, &str, i64)]) -> Overrides {
        let member = |name: &&str| Member {
            name: (*name).to_owned(),
            boot_id: None,
        };
        Overrides {
            entries: entries
                .iter()
                .map(|(leaf, to, ms)| {
                    let entry = OverrideEntry {
                        to: (*to).to_owned(),
                        ms: *ms,
                    };
                    ((*leaf).clone(), entry)
                })
                .collect(),
            members: Some(MEMBERS.iter().map(member).collect()),
            ..Overrides::default()
        }
    }

    /// The order `me` computes at `now_ms`, `bearer` its record of births.
    fn order_of(doc: &Overrides, bearer: &Bearer, me: &str, now_ms: i64) -> Vec<String> {
        let fleet = crate::config::FleetConfig {
            rebalance_move_cooldown_secs: 60,
            rebalance_return_secs: 300,
            ..Default::default()
        };
        let aged = bearer.aged(&fleet, me, now_ms);
        of(doc, &active(), 4, &aged, HOME)
            .into_iter()
            .cloned()
            .collect()
    }

    /// **An entry inside its window takes no place in the order** (Addendum 157 (a)). `a`, first
    /// by leaf, held by `streams-2` and 100 s old, is not ranked: `streams-1`'s due `b` is first.
    /// Once `a` is due it takes its place ahead of `b` again.
    #[test]
    fn an_entry_inside_its_window_takes_no_place() {
        let [a, b, _] = homed();
        let none = Bearer::default();
        let doc = document(&[(&a, "streams-2", 0), (&b, "streams-1", -WINDOW_MS)]);
        let young = order_of(&doc, &none, "streams-1", 100_000);
        assert_eq!(
            young,
            std::slice::from_ref(&b),
            "a young entry is not a candidate"
        );
        let late = order_of(&doc, &none, "streams-1", WINDOW_MS);
        assert_eq!(late, [a, b.clone()], "a due entry keeps its place by leaf");
        assert_eq!(rank(&late.iter().collect::<Vec<_>>(), &b), 1);
    }

    /// **Two givers computing the order from one document agree** (Addenda 83 §1, 157 (a)):
    /// `a` (`streams-2`'s) and `b` (`streams-1`'s) are due, `c` (`streams-3`'s) is 100 s old. Each
    /// of the three holders computes `[a, b]`.
    #[test]
    fn two_givers_computing_the_order_from_one_document_agree() {
        let [a, b, c] = homed();
        let none = Bearer::default();
        let doc = document(&[
            (&a, "streams-2", -WINDOW_MS),
            (&b, "streams-1", -WINDOW_MS),
            (&c, "streams-3", 0),
        ]);
        let orders =
            ["streams-1", "streams-2", "streams-3"].map(|me| order_of(&doc, &none, me, 100_000));
        assert_eq!(
            orders,
            [[a.clone(), b.clone()], [a.clone(), b.clone()], [a, b]]
        );
    }

    /// **The bearer's early-due child ranks after another giver's due entry and returns only if
    /// a place is left** (Addendum 157 (a)). `streams-1` bore `a` (first by leaf) at 0 s; at 70 s
    /// it is due to `streams-1` alone. `streams-2`'s `b` is due by the document. `streams-1` ranks
    /// `a` second; `streams-2` does not rank it at all. With four leaves over four members (share
    /// one) the home takes `b` and not `a`; with eight (share two) both.
    #[test]
    fn the_bearers_early_due_child_ranks_after_another_givers_due_entry() {
        let [a, b, _] = homed();
        let bearer = Bearer::default();
        bearer.bore(&document(&[(&a, "streams-1", 0)]), &[a.as_str()]);
        let doc = document(&[(&a, "streams-1", 0), (&b, "streams-2", -WINDOW_MS)]);
        let mine = order_of(&doc, &bearer, "streams-1", 70_000);
        assert_eq!(mine, [b.clone(), a.clone()]);
        let theirs = order_of(&doc, &Bearer::default(), "streams-2", 70_000);
        assert_eq!(theirs, [b], "another giver does not know the birth");
        let place = rank(&mine.iter().collect::<Vec<_>>(), &a);
        assert!(!return_home_allowed(0, place + 1, 4, 4), "no place left");
        assert!(return_home_allowed(0, place + 1, 8, 4), "a place left");
    }

    /// **Near the edge of another giver's window a giver yields** (the note after Addendum 157):
    /// `streams-2`'s `a` is 1 s short of its window, within the 2 s allowance. `streams-1`, which
    /// does not hold it, ranks it ahead of its own due `b`; `streams-2`, which holds it, does not
    /// count it due yet (nor does its return-home move it).
    #[test]
    fn a_giver_yields_to_another_givers_entry_within_the_allowance_of_its_window() {
        let [a, b, _] = homed();
        let none = Bearer::default();
        let doc = document(&[(&a, "streams-2", 1_000), (&b, "streams-1", -WINDOW_MS)]);
        let yields = order_of(&doc, &none, "streams-1", WINDOW_MS);
        assert_eq!(
            yields,
            [a, b.clone()],
            "ranked by a giver that does not hold it"
        );
        let holder = order_of(&doc, &none, "streams-2", WINDOW_MS);
        assert_eq!(holder, [b], "not yet due to the one that does");
        let early = order_of(&doc, &none, "streams-1", WINDOW_MS - 1_001);
        assert_eq!(early.len(), 1, "outside the allowance it is not ranked");
    }
}
