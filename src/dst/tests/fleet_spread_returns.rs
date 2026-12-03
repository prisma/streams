//! Return-home's spread hold through the tick (the lead's ruling L5, edge change #236 amendment
//! S1, ratified by the lead on confirm-94c92b22c; the tie rule, ruling L12 C): the pass's own
//! returns count as given, a member's reserved shards count as held, and a return that would leave
//! its home more than the giver keeps is held. Each scenario is a cell seen from one member
//! (`spread_cell`); a ring of three homes 00 and 01 on `streams-1`, 10 on `streams-3` and 11 on
//! `streams-2`.
use super::{
    Cell, MOVE_BUDGET, PREFIXES, QUIET, entries, held_at_four, held_at_three, homes_over,
    spread_cell, stop,
};

/// [`held_at_three`] with no merge pair: its shield would hold its halves' returns.
fn unmerged_at_three(cli: &mut crate::config::CliArgs) {
    held_at_three(cli);
    unmerged(cli);
}

/// [`held_at_four`] with no merge pair.
fn unmerged_at_four(cli: &mut crate::config::CliArgs) {
    held_at_four(cli);
    unmerged(cli);
}

/// The count held at two with no merge pair.
fn unmerged_at_two(cli: &mut crate::config::CliArgs) {
    cli.fleet_max = 2;
    cli.scale_in_secs = 3_600;
    unmerged(cli);
}

fn unmerged(cli: &mut crate::config::CliArgs) {
    cli.shard_merge_line_pct = 0;
    cli.shard_merge_sustain_secs = 86_400;
}
use std::time::Duration;

const RING: [&str; 3] = ["streams-1", "streams-2", "streams-3"];
const RING_OF_FOUR: [&str; 4] = ["streams-1", "streams-2", "streams-3", "streams-4"];

/// Waits, bounded by [`MOVE_BUDGET`], until `prefix` has no entry in the overrides document.
async fn returned(rig: &super::HttpRig, prefix: &str) {
    let deadline = tokio::time::Instant::now() + MOVE_BUDGET;
    while entries(rig).await.contains_key(prefix) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// One look at a pair's return holds and the leaves with an entry.
type Look = (Option<&'static str>, Option<&'static str>, Vec<String>);

/// Waits, bounded by [`MOVE_BUDGET`], until either of `pair` has no entry, noting each change of
/// their return holds and of the leaves with an entry.
async fn holds_until_one_returns(rig: &super::HttpRig, pair: [&str; 2]) -> Vec<Look> {
    let deadline = tokio::time::Instant::now() + MOVE_BUDGET;
    let mut trail: Vec<Look> = Vec::new();
    loop {
        let stored = entries(rig).await;
        let held = |leaf| crate::fleet::return_held(&rig.state, leaf);
        let now = (
            held(pair[0]),
            held(pair[1]),
            stored.keys().cloned().collect(),
        );
        if trail.last() != Some(&now) {
            trail.push(now);
        }
        let both = pair.iter().all(|leaf| stored.contains_key(*leaf));
        if !both || tokio::time::Instant::now() >= deadline {
            return trail;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// **A giver's second return in one pass counts its first as given.** Over a ring of four the ring
/// homes 01 on `streams-1`, 11 on `streams-2`, and 00 and 10 on `streams-4`. `streams-3` (this
/// rig) holds 01 and 11 by entries past the return window; `streams-1` and `streams-2` hold none:
/// 0-0-2-2. The first of 01 and 11 a pass judges returns (its home ends at one, the giver keeps
/// one); returning the other in the same pass would leave the giver none against its home's one,
/// so it is held as `spread` by the tie rule (L12 C) and stays on `streams-3`. Counting the first
/// return as not given, the giver would keep one and both would return at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_givers_second_return_in_a_pass_counts_its_first_as_given() {
    assert_eq!(
        homes_over(&PREFIXES, &RING_OF_FOUR),
        ["streams-4", "streams-1", "streams-4", "streams-2"],
        "the ring's homes the scenario assumes"
    );
    let placed = [("01", "streams-3", 400_000), ("11", "streams-3", 400_000)];
    let rig = spread_cell(Cell {
        me: "streams-3",
        ring: &RING_OF_FOUR,
        prefixes: &PREFIXES,
        placed: &placed,
        reserved: &[],
        cli: unmerged_at_four,
    })
    .await;
    let trail = holds_until_one_returns(&rig, ["01", "11"]).await;
    tokio::time::sleep(QUIET).await;
    let stored = entries(&rig).await;
    let on_giver = |leaf: &&str| stored.get(*leaf).is_some_and(|(to, _)| to == "streams-3");
    let stayed: Vec<&str> = ["01", "11"].into_iter().filter(on_giver).collect();
    assert_eq!(
        stayed.len(),
        1,
        "exactly one of 01 and 11 returns: {stored:?}; holds of (01, 11) seen: {trail:?}"
    );
    assert_eq!(
        crate::fleet::return_held(&rig.state, stayed[0]),
        Some("spread"),
        "{} would leave its giver none against its home's one",
        stayed[0]
    );
    stop(rig).await;
}

/// **A member's reserved shards count as held.** `streams-2` (this rig) holds 00 by an entry past
/// the return window, 10 by a young entry and 11 by the ring; `streams-1` holds 01 by the ring and
/// `streams-3` holds none but reserves one shard for a split of its own. Returning 00 leaves
/// `streams-1` two, `streams-2` two and `streams-3` one reserved: no member two short of
/// `streams-1`, and the giver keeps as many as the home, so 00 returns. Were the reservation taken
/// off rather than added, `streams-3` would read as none and the return would be held as
/// `spread`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn return_home_counts_a_peers_reserved_shards_as_held() {
    assert_eq!(
        homes_over(&PREFIXES, &RING),
        ["streams-1", "streams-1", "streams-3", "streams-2"],
        "the ring's homes the scenario assumes"
    );
    let rig = spread_cell(Cell {
        me: "streams-2",
        ring: &RING,
        prefixes: &PREFIXES,
        placed: &[("00", "streams-2", 400_000), ("10", "streams-2", 30_000)],
        reserved: &[("streams-3", 1)],
        cli: unmerged_at_three,
    })
    .await;
    returned(&rig, "00").await;
    let stored = entries(&rig).await;
    assert!(
        !stored.contains_key("00"),
        "00 returns to streams-1 ({:?}): {stored:?}",
        crate::fleet::return_held(&rig.state, "00")
    );
    stop(rig).await;
}

/// **A return that would only swap which member holds more is held** (the tie rule, the lead's
/// ruling L12 C; record-72a4c7392 at 40k). Over `streams-1` and `streams-2` the ring homes 00 and
/// 01 on `streams-1` and 1 on `streams-2`. `streams-2` (this rig) holds 00 and 01 by entries past
/// the return window, and `streams-1` holds 1 by one: 1-2, within the share of two. Returning
/// either would leave 2-1, the same spread, and on the leg `streams-1` then returned 1, putting
/// three quarters of the keyspace on `streams-2`. Through four passes nothing moves: both are held
/// as `spread` (neither takes a place in the order to `streams-1`, so each is judged as its first
/// return).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_return_that_only_swaps_which_member_holds_more_is_held() {
    let ring = ["streams-1", "streams-2"];
    let leaves = ["00", "01", "1"];
    assert_eq!(
        homes_over(&leaves, &ring),
        ["streams-1", "streams-1", "streams-2"],
        "the ring's homes the scenario assumes"
    );
    let placed = [
        ("00", "streams-2", 400_000),
        ("01", "streams-2", 400_000),
        ("1", "streams-1", 400_000),
    ];
    let rig = spread_cell(Cell {
        me: "streams-2",
        ring: &ring,
        prefixes: &leaves,
        placed: &placed,
        reserved: &[],
        cli: unmerged_at_two,
    })
    .await;
    tokio::time::sleep(QUIET).await;
    let stored = entries(&rig).await;
    let targets: Vec<(&str, &str)> = stored
        .iter()
        .map(|(leaf, (to, _))| (leaf.as_str(), to.as_str()))
        .collect();
    let held = |leaf| crate::fleet::return_held(&rig.state, leaf);
    assert_eq!(
        (targets, held("00"), held("01")),
        (
            vec![("00", "streams-2"), ("01", "streams-2"), ("1", "streams-1")],
            Some("spread"),
            Some("spread")
        ),
        "(the entries, 00's hold, 01's hold)"
    );
    stop(rig).await;
}

/// **A return the tie rule holds keeps no place in the order to a joiner** (the lead's ruling L12,
/// the return order, Addendum 83 §1 as amended). Over a ring of four the ring homes 00 and 10 on
/// `streams-4`, 01 on `streams-1` and 11 on `streams-2`. `streams-1` holds 00, `streams-3` (this
/// rig) holds 01 and 10, all by entries past the return window, and `streams-2` holds 11: 1-1-2-0,
/// share one. Returning 00 would leave its giver none against the home's one, which the tie rule
/// holds, so the order to `streams-4` ranks 10 first and `streams-3` returns it; 01 stays, its
/// home already at its share. Ranked by leaf, 00 would keep the home's one place, 10 would be held
/// `over_share`, and the joiner would wait for count balance (`fleet_record`'s returns to a joiner
/// stalled so in 1 of 2 runs).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_return_the_tie_rule_holds_keeps_no_place_in_the_order_to_a_joiner() {
    assert_eq!(
        homes_over(&PREFIXES, &RING_OF_FOUR),
        ["streams-4", "streams-1", "streams-4", "streams-2"],
        "the ring's homes the scenario assumes"
    );
    let placed = [
        ("00", "streams-1", 400_000),
        ("01", "streams-3", 400_000),
        ("10", "streams-3", 400_000),
    ];
    let rig = spread_cell(Cell {
        me: "streams-3",
        ring: &RING_OF_FOUR,
        prefixes: &PREFIXES,
        placed: &placed,
        reserved: &[],
        cli: unmerged_at_four,
    })
    .await;
    returned(&rig, "10").await;
    tokio::time::sleep(QUIET).await;
    let stored = entries(&rig).await;
    let targets: Vec<(&str, &str)> = stored
        .iter()
        .map(|(leaf, (to, _))| (leaf.as_str(), to.as_str()))
        .collect();
    let held = |leaf| crate::fleet::return_held(&rig.state, leaf);
    assert_eq!(
        (targets, held("01"), held("10")),
        (
            vec![("00", "streams-1"), ("01", "streams-3")],
            Some("over_share"),
            None
        ),
        "(the entries, 01's hold, 10's hold)"
    );
    stop(rig).await;
}
