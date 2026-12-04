#![cfg(test)]
//! The order a split is granted in when several leaves are ready (the lead's ruling L14 fix 1,
//! #261 amendment B7): a leaf on a shedding member first, then the larger keyspace share (the
//! shorter prefix), then the readier. The ordinary path's first leaf is the
//! order's; a doubling's step is this member's first own leaf by it, and waits at most one grace
//! after the gates clear for a peer's leaf the order puts first.

use super::tests::{READY, T0, cell, leaf, limits, split, tick};
use super::{Decision, Hold, Instance, PEER_FIRST_GRACE_MS, Policy, SplitKind, View};

/// A doubling's step on the 70% line.
fn doubling(prefix: &str) -> Decision {
    Decision::Split {
        prefix: prefix.to_owned(),
        kind: SplitKind::Normal,
        doubling: true,
        fleet_axis: 0,
    }
}

fn member(id: &str, shedding: bool) -> Instance {
    Instance {
        id: id.to_owned(),
        resident_shards: 2,
        accepting: true,
        shedding,
        within_count: true,
    }
}

/// The 100k leg's shape (L13): a quarter `01` on `a`, which sheds, an eighth pair `000`/`001` on
/// `b`, the half `1` on `c`; every leaf at 70%, so a doubling starts. `me` runs the policy; the
/// last operation ended `ended_ago_ms` before the sustain's end.
fn shedding_quarter(me: &str, ended_ago_ms: i64) -> View {
    let mut view = cell(vec![
        leaf("000", "b", 70),
        leaf("001", "b", 70),
        leaf("01", "a", 70),
        leaf("1", "c", 70),
    ]);
    view.me = me.to_owned();
    view.instances = vec![member("a", true), member("b", false), member("c", false)];
    view.live = 3;
    view.last_op_end_ms = Some(READY - ended_ago_ms);
    view
}

/// The topology cooldown plus one second: the gates have just cleared.
fn just_cleared() -> i64 {
    limits().cooldown_ms + 1_000
}

/// The decision at the sustain's end for `view`'s member.
fn at_ready(mut view: View) -> Decision {
    let mut policy = Policy::default();
    tick(&mut policy, &mut view, T0);
    tick(&mut policy, &mut view, READY)
}

/// **A quarter on a shedding member splits before a peer's eighth** (L14 fix 1's red): the
/// doubling's order is `000`, `001`, `01`, `1`, deepest first, so before this order `b` split its
/// eighth `000` and `c` its half `1` as soon as the gates cleared, while `a`'s quarter, the one
/// shedding, waited its turn at the intent. Now `a` splits `01`, and `b` and `c` wait `peer_first`.
#[test]
fn a_quarter_on_a_shedding_member_splits_before_a_peers_eighth() {
    assert_eq!(
        at_ready(shedding_quarter("a", just_cleared())),
        doubling("01")
    );
    assert_eq!(
        at_ready(shedding_quarter("b", just_cleared())),
        Decision::Hold(Hold::PeerFirst),
        "the eighth's owner waits for the shedding member's quarter"
    );
    assert_eq!(
        at_ready(shedding_quarter("c", just_cleared())),
        Decision::Hold(Hold::PeerFirst),
        "a half on a member that does not shed waits for one that does"
    );
}

/// **The wait lasts one grace after the gates clear, never longer**: a member never waits on a
/// peer's leaf past it (B6's rule, bounded): with the gates clear for the grace, `b` splits its
/// own next leaf as before.
#[test]
fn a_peer_first_wait_lasts_one_grace_after_the_gates_clear() {
    let last_tick = limits().cooldown_ms + PEER_FIRST_GRACE_MS - 1;
    assert_eq!(
        at_ready(shedding_quarter("b", last_tick)),
        Decision::Hold(Hold::PeerFirst)
    );
    let past = limits().cooldown_ms + PEER_FIRST_GRACE_MS;
    assert_eq!(at_ready(shedding_quarter("b", past)), doubling("000"));
}

/// **The wait counts from the latest gate to clear, whichever it is**: the gates clear at the last
/// operation's end, the desired count's publish and the youngest override, each plus its own
/// cooldown. With the last operation long over, a count published (or an override written) a
/// cooldown and a second ago holds `b` for the shedding member's quarter, and a cooldown and a
/// grace ago no longer does: the wait is measured from that gate's clearing, not from its start.
#[test]
fn a_peer_first_wait_counts_from_a_count_publish_or_an_override_clearing() {
    let long_over = 10 * limits().cooldown_ms;
    let published = |ago: i64| {
        let mut view = shedding_quarter("b", long_over);
        view.desired_computed_ms = Some(READY - ago);
        view
    };
    let overridden = |ago: i64| {
        let mut view = shedding_quarter("b", long_over);
        view.youngest_override_ms = Some(READY - ago);
        view
    };
    let (count, entry) = (limits().cooldown_ms, limits().override_cooldown_ms);
    assert_eq!(
        (
            at_ready(published(count + 1_000)),
            at_ready(published(count + PEER_FIRST_GRACE_MS)),
            at_ready(overridden(entry + 1_000)),
            at_ready(overridden(entry + PEER_FIRST_GRACE_MS)),
        ),
        (
            Decision::Hold(Hold::PeerFirst),
            doubling("000"),
            Decision::Hold(Hold::PeerFirst),
            doubling("000"),
        ),
        "(a count published a cooldown and a second ago, and a grace; an override likewise)"
    );
}

/// **The gates hold first**: before the cooldown has run out a waiting member's hold is the
/// gate's, not `peer_first`.
#[test]
fn a_gate_still_holds_before_the_peer_first_wait() {
    let cooling = limits().cooldown_ms - 1_000;
    assert_eq!(
        at_ready(shedding_quarter("b", cooling)),
        Decision::Hold(Hold::Cooldown)
    );
}

/// **A doubling splits this member's largest own leaf first**: `a` holds `000`, `001` and `01`;
/// before this order it split `000`, deepest first. Now it splits the quarter `01`. No gate
/// cleared lately, so no wait for `b`'s half `1`.
#[test]
fn a_doubling_splits_this_members_largest_own_leaf_first() {
    let view = cell(vec![
        leaf("000", "a", 70),
        leaf("001", "a", 70),
        leaf("01", "a", 70),
        leaf("1", "b", 70),
    ]);
    assert_eq!(at_ready(view), doubling("01"));
}

/// Five leaves, two ready: the ordinary path, not a doubling. `hot` (85%) is `b`'s, `warm` (72%)
/// is `a`'s; `a` runs the policy.
fn two_ready(hot: &str, warm: &str, rest: [&str; 3]) -> View {
    let mut leaves = vec![leaf(hot, "b", 85), leaf(warm, "a", 72)];
    leaves.extend(rest.into_iter().map(|prefix| leaf(prefix, "b", 10)));
    cell(leaves)
}

/// **The ordinary path splits the larger share first**: `a`'s quarter at 72% goes before `b`'s
/// eighth at 85%; before this order the hotter eighth went first and `a` held `peer_acts`.
#[test]
fn the_ordinary_path_splits_the_larger_share_before_the_hotter_leaf() {
    let view = two_ready("000", "01", ["001", "10", "11"]);
    assert_eq!(at_ready(view), split("01", SplitKind::Normal));
}

/// **A shedding member's leaf goes before a larger share**: `a`'s eighth at 72%, `a` shedding,
/// before `b`'s quarter at 85%.
#[test]
fn the_ordinary_path_splits_a_shedding_members_leaf_first() {
    let mut view = two_ready("00", "010", ["011", "10", "11"]);
    view.instances[0].shedding = true;
    assert_eq!(at_ready(view), split("010", SplitKind::Normal));
}

/// **The larger share goes before an emergency**: the order has no emergency key, so `a`'s quarter
/// at 72% splits before `b`'s eighth at its emergency line; before this order the emergency went
/// first and `a` held `peer_acts`.
#[test]
fn the_larger_share_goes_before_an_emergency() {
    let mut view = two_ready("000", "01", ["001", "10", "11"]);
    view.leaves[0] = leaf("000", "b", 95);
    assert_eq!(at_ready(view), split("01", SplitKind::Normal));
}

/// The grace is one of the policy loop's periods: every member's pass falls once in it.
#[test]
fn the_grace_is_one_policy_period() {
    let period = crate::topology::policy_loop::PERIOD;
    assert_eq!(
        u128::try_from(PEER_FIRST_GRACE_MS).ok(),
        Some(period.as_millis())
    );
}
