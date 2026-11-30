#![cfg(test)]
//! A split's plan holds the parent's run-index entries once (GATE-DECISION-s22-join-2026-11-20
//! Addendum 116): the pause's read takes Preparing's entries over instead of copying them, and
//! each child counts from them in place. a112-mem measured the copies: three of the parent's
//! decoded run index alive at the pause's plan, about 33 MB at 18,500 streams of eight sealed
//! records, held from Preparing to `'T'`.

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

/// **A split's plan holds one copy of the parent's run-index entries.** Leaf `00` holds two
/// streams sealed and folded `ROUNDS` times, so its log names `ROUNDS` run-index objects. Its
/// split's pause notes the run-index entries its plan read (`run_entries`) and how many it held at
/// once while it counted (`entries_held`): the same number. A plan that copies them (Preparing's
/// kept beside the pause's, and a flattened copy to count from) holds three times as many.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_splits_plan_holds_one_copy_of_the_run_index_entries() {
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
        read >= u64::from(ROUNDS),
        "the plan read the parent's run-index entries: {:?}",
        published.notes
    );
    assert_eq!(
        held,
        read,
        "the plan held {held} run-index entries at once against the {read} it read: {} copies",
        held / read
    );
    engine_shutdown(&state).await;
}
