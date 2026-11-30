#![cfg(test)]
//! A split's plan holds one stream's run-index entries at a time, not the run index
//! (GATE-DECISION-s22-join-2026-11-20 Addenda 116, 132 and 133): it streams the parent's run-index
//! objects by stream hash and counts each stream before it reads the next. a112-mem measured the
//! decoded run index held whole: about 33 MB at 18,500 streams of eight sealed records (three
//! copies, Addendum 116), and the de-clone's one copy still rose with sealed history (+35 MB at
//! 148k records, +56 at 300k).

use super::fixture_http::engine_shutdown;
use super::fixture_split::{Cell, append, cold_cell};

/// Rounds of history: each an append to both streams, the seals it needs, and a fold, so the
/// parent's log names one run-index object a round.
const ROUNDS: u32 = 4;

/// Seals `leaf` until a seal finds nothing left.
async fn sealed(leaf: &std::sync::Arc<crate::shard::ShardEngine>) {
    for _ in 0..16 {
        let report = leaf
            .seal_once(crate::shard::seal::Trigger::Requested)
            .await
            .map_err(|e| format!("{e:?}"))
            .expect("a requested seal");
        if report.object.is_none() {
            return;
        }
    }
}

/// **A split's plan holds one stream's run-index entries at a time.** Leaf `00` holds two streams
/// sealed and folded `ROUNDS` times, so its log names `ROUNDS` run-index objects, one entry a stream
/// in each. Its split's pause notes the run-index entries its plan read (`run_entries`) and the most
/// it held decoded at once (`entries_held`): at most one stream's, `ROUNDS`, of the `2 x ROUNDS` it
/// read. A plan holding the run index whole holds all it read (and Addendum 116's, three copies).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_splits_plan_holds_one_streams_run_index_entries_at_a_time() {
    let Cell {
        state,
        addr,
        low,
        high,
        parent,
    } = cold_cell().await;
    for round in 0..ROUNDS {
        for (name, n) in [(&low, round), (&high, round)] {
            assert_eq!(append(addr, name, n).await.0, 204, "append to {name}");
        }
        sealed(&parent).await;
        parent
            .fold_once()
            .await
            .map_err(|e| format!("{e:?}"))
            .expect("a fold");
    }
    let clock = state.runtime.clock.clone();
    let published =
        crate::topology::split::split(&state.shards, &parent, "op-runs", "inst-a", &*clock)
            .await
            .map_err(|refused| refused.to_string())
            .expect("the split publishes");
    let note = |label: &str| {
        published
            .notes
            .iter()
            .find(|(noted, _)| noted == label)
            .map(|(_, count)| *count)
            .unwrap_or_else(|| panic!("the split notes {label}: {:?}", published.notes))
    };
    let (read, held) = (note("run_entries"), note("entries_held"));
    assert!(
        read >= 2 * u64::from(ROUNDS),
        "the plan read both streams' run-index entries: {:?}",
        published.notes
    );
    assert!(
        held <= u64::from(ROUNDS),
        "the plan held {held} run-index entries at once of the {read} it read: more than one \
         stream's ({ROUNDS})"
    );
    engine_shutdown(&state).await;
}
