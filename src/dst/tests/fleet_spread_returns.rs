//! Return-home's spread hold through the tick (the lead's ruling L5, edge change #236 amendment
//! S1, ratified by the lead on confirm-94c92b22c): the pass's own returns count as given, and a
//! member's reserved shards count as held. Each scenario is a cell of three seen from
//! `streams-2` (`spread_cell`), whose ring homes 00 and 01 on `streams-1`, 10 on `streams-3`
//! and 11 on `streams-2`.
use super::{
    Cell, MOVE_BUDGET, PREFIXES, QUIET, entries, held_at_three, homes_over, spread_cell, stop,
};

/// [`held_at_three`] with no merge pair: its shield would hold its halves' returns.
fn unmerged_at_three(cli: &mut crate::config::CliArgs) {
    held_at_three(cli);
    cli.shard_merge_line_pct = 0;
    cli.shard_merge_sustain_secs = 86_400;
}
use std::time::Duration;

const RING: [&str; 3] = ["streams-1", "streams-2", "streams-3"];

/// Waits, bounded by [`MOVE_BUDGET`], until `prefix` has no entry in the overrides document.
async fn returned(rig: &super::HttpRig, prefix: &str) {
    let deadline = tokio::time::Instant::now() + MOVE_BUDGET;
    while entries(rig).await.contains_key(prefix) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// One look at 00's and 10's return holds and the leaves with an entry.
type Look = (Option<&'static str>, Option<&'static str>, Vec<String>);

/// Waits, bounded by [`MOVE_BUDGET`], until 00 or 10 has no entry, noting each change of their
/// return holds and of the leaves with an entry.
async fn holds_until_one_returns(rig: &super::HttpRig) -> Vec<Look> {
    let deadline = tokio::time::Instant::now() + MOVE_BUDGET;
    let mut trail: Vec<Look> = Vec::new();
    loop {
        let stored = entries(rig).await;
        let held = |leaf| crate::fleet::return_held(&rig.state, leaf);
        let now = (held("00"), held("10"), stored.keys().cloned().collect());
        if trail.last() != Some(&now) {
            trail.push(now);
        }
        let both = stored.contains_key("00") && stored.contains_key("10");
        if !both || tokio::time::Instant::now() >= deadline {
            return trail;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// **A giver's second return in one pass counts its first as given.** `streams-2` (this rig)
/// holds 00 and 10 by entries past the return window, `streams-1` holds 01 by the ring and
/// `streams-3` holds 11 by a young entry: 1-2-1. The first of 00 and 10 a pass judges (the
/// document's entries are a map, in no set order) returns, leaving 2-1-1 or 1-1-2; returning the
/// other in the same pass would leave its giver none against two, so it is held as `spread` and
/// stays on `streams-2`. Counting the first return as not given, both would return at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_givers_second_return_in_a_pass_counts_its_first_as_given() {
    assert_eq!(
        homes_over(&PREFIXES, &RING),
        ["streams-1", "streams-1", "streams-3", "streams-2"],
        "the ring's homes the scenario assumes"
    );
    let placed = [
        ("00", "streams-2", 400_000),
        ("10", "streams-2", 400_000),
        ("11", "streams-3", 30_000),
    ];
    let rig = spread_cell(Cell {
        me: "streams-2",
        ring: &RING,
        prefixes: &PREFIXES,
        placed: &placed,
        reserved: &[],
        cli: unmerged_at_three,
    })
    .await;
    let trail = holds_until_one_returns(&rig).await;
    tokio::time::sleep(QUIET).await;
    let stored = entries(&rig).await;
    let on_giver = |leaf: &&str| stored.get(*leaf).is_some_and(|(to, _)| to == "streams-2");
    let stayed: Vec<&str> = ["00", "10"].into_iter().filter(on_giver).collect();
    assert_eq!(
        stayed.len(),
        1,
        "exactly one of 00 and 10 returns: {stored:?}; holds of (00, 10) seen: {trail:?}"
    );
    assert_eq!(
        crate::fleet::return_held(&rig.state, stayed[0]),
        Some("spread"),
        "{} would leave its giver none against two",
        stayed[0]
    );
    stop(rig).await;
}

/// **A member's reserved shards count as held.** `streams-2` (this rig) holds 00 by an entry past
/// the return window and 11 by the ring; `streams-1` holds 01 and `streams-3` holds 10, both by
/// the ring, and `streams-3` reserves one more for a split of its own. Returning 00 leaves
/// `streams-1` two, `streams-2` one and `streams-3` one held and one reserved: no member two
/// short of `streams-1`, so 00 returns. Were the reservation taken off its leaf rather than added,
/// `streams-3` would read as none held and the return would be held as `spread`.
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
        placed: &[("00", "streams-2", 400_000)],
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
