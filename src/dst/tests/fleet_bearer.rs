#![cfg(test)]
//! A leaf a member bore is held on it one move cooldown, not the return window
//! (GATE-DECISION-s22-join-2026-11-20 Addendum 154 (a), edge change #265 as amended;
//! `fleet::repository::bearer`). `fleet_birth`'s two members at the product's proportions: the actor bears both
//! halves of the only leaf, whose ring home is the member that holds nothing.

use super::fleet_birth::{
    Pair, age_entries, intent_ended, split_with_a_held_append, three_born_leaves_spread,
};
use std::time::Duration;

/// Five fleet ticks: how long a planned return takes once its entry no longer holds its leaf.
const PASSES: Duration = Duration::from_secs(10);

/// T1's cell once its split ended, at the product's proportions (a 60 s move cooldown, a 300 s
/// return window): `streams-1`, which held the only leaf, bore both children; `streams-2`, which
/// holds nothing, is the ring's home of both.
async fn born_on_the_bearer() -> Pair {
    let pair = Pair::new().await;
    let (status, _) = split_with_a_held_append(&pair).await;
    assert_eq!(status, 204, "the held append");
    intent_ended(&pair.a.state).await;
    let fleet = &pair.a.state.config.fleet;
    let windows = (
        fleet.rebalance_move_cooldown_secs,
        fleet.rebalance_return_secs,
    );
    assert_eq!(windows, (60, 300), "the product's proportions");
    pair
}

/// The children's owners by `a`'s view, sorted, once one is `streams-2`'s or `within` has passed.
async fn children_within(a: &crate::http::AppState, within: Duration) -> [String; 2] {
    let owners = || {
        let mut owners = ["0", "1"].map(|p| a.ownership.effective_owner(p).unwrap_or_default());
        owners.sort();
        owners
    };
    let t0 = tokio::time::Instant::now();
    while owners()[1] != "streams-2" && t0.elapsed() < within {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    owners()
}

/// **A child leaves its bearer one move cooldown after its birth, not the return window**
/// (Addendum 154 (a), edge change #265 as amended). [`born_on_the_bearer`]'s cell. With the
/// children's entries stamped back 10 s short of a move cooldown, five passes on both are still on
/// their bearer: the first seconds stay protected. Stamped back 10 s past it, one returns to its
/// ring home `streams-2` within five passes. Red before the addendum (the return window held a
/// born child for 300 s on its bearer): both stay on `streams-1`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_child_leaves_its_bearer_a_move_cooldown_after_its_birth() {
    let pair = born_on_the_bearer().await;
    let a = &pair.a.state;
    age_entries(a, &["0", "1"], "streams-1", 50_000).await;
    assert_eq!(
        children_within(a, PASSES).await,
        ["streams-1"; 2].map(str::to_string),
        "10 s short of a move cooldown after their birth, five passes on, both children stay on their bearer"
    );
    age_entries(a, &["0", "1"], "streams-1", 20_000).await;
    assert_eq!(
        children_within(a, PASSES).await,
        ["streams-1", "streams-2"].map(str::to_string),
        "10 s past a move cooldown after their birth, within five passes one child has left its bearer"
    );
    pair.shutdown().await;
}

/// **After a restart of the bearer the stored window applies** (Addendum 154 (a)).
/// [`born_on_the_bearer`]'s cell, the bearer's record of its births dropped as a restart drops it
/// (`Bearer::forget`). With the children's entries stamped back 10 s past a move cooldown, five
/// passes on both are still on their bearer; stamped back past the return window, one returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_restarted_bearer_holds_its_children_the_return_window() {
    let pair = born_on_the_bearer().await;
    let a = &pair.a.state;
    a.fleet.bearer().forget();
    age_entries(a, &["0", "1"], "streams-1", 70_000).await;
    assert_eq!(
        children_within(a, PASSES).await,
        ["streams-1"; 2].map(str::to_string),
        "a bearer that no longer knows the birth holds both children past a move cooldown"
    );
    age_entries(a, &["0", "1"], "streams-1", 240_000).await;
    assert_eq!(
        children_within(a, PASSES).await,
        ["streams-1", "streams-2"].map(str::to_string),
        "past the return window one child returns"
    );
    pair.shutdown().await;
}

/// **A born override pins a child on its bearer one move cooldown** (Addendum 154 (a), the tighter
/// claim of `fleet_birth`'s T6). `fleet_birth::three_born_leaves_spread`'s three members: the actor
/// `streams-4` bears `0`, `10` and `11`, all three ringed to `streams-6`. `0`, whose birth the actor
/// forgot, is stamped back past the return window and return-home gives it to `streams-6`, which
/// ranks it first of the three. `10`'s and `11`'s entries, stamped back one move cooldown and 10 s
/// (the return window is five times that), lapse on their bearer, and count balance moves one to
/// `streams-5`. Red before the addendum (a born entry held its leaf the return window): the actor
/// holds two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_born_override_pins_a_child_on_its_bearer_one_move_cooldown() {
    three_born_leaves_spread(|move_ms, _| move_ms + 10_000, true).await;
}

/// **An entry inside its window does not hold the returns behind it** (Addendum 157 (c), its
/// pin). The same three members, the setup unaged: `0`, an earlier entry for `streams-6` whose
/// birth the actor forgot, stays inside its stored window; `10` and `11`, born behind it, are
/// stamped back one move cooldown and 10 s. `0` is not in the return order to `streams-6`, so
/// return-home gives `streams-6` a child and count balance moves the other to `streams-5`, within a
/// cooldown and one count-balance tick of the second split; `0` has not moved. Red before the
/// addendum (`0` first in the order, held by its window): `streams-6` empty, the children
/// `over_share`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_entry_inside_its_window_does_not_hold_the_returns_behind_it() {
    let holders = three_born_leaves_spread(|move_ms, _| move_ms + 10_000, false).await;
    assert_eq!(
        holders[0], "streams-4",
        "the entry inside its window has not moved"
    );
}
