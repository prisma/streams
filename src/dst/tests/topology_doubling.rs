#![cfg(test)]
//! A member's doubling splits only its own leaves (the lead's ruling L1 on
//! GATE-DECISION-s22-join-2026-11-20, #261 amendment B6). Each member's doubling order is its own
//! snapshot of the leaves from when it started, and its next step was the first of them whoever
//! held it, so a member could wait on another member's leaf for ever. Two real instances over one
//! cell, laid out by aged entries; a member's policy is driven pass by pass through the loop's own
//! `pass`, in the middle of a doubling, and the split entry records each ask and refuses it.
//! - On confirm-ba7f4a55a at 70k every member held `peer_acts` for seven minutes: each one's head
//!   was another member's leaf.
//! - At 20k `streams-2` doubled on `0` when the leaves were `0` and `1`, which left it `1`, a leaf
//!   of `streams-1` under its own line: `streams-2` held `peer_acts` for 84 passes and split none of
//!   its own leaves (package 6's reading).

use super::fixture_http::{HttpRig, engine_shutdown};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use super::topology_arrival::{asks, load, names_on};
use super::topology_colocation::colocating;
use super::topology_policy::{On, lines, policy_rig_on, seeded, store_topology};
use crate::topology::policy::{Limits, Policy};
use crate::topology::policy_loop::{Cell, Seen, limits, merge_entry, pass};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The passes each member is given when nothing waits on load.
const PASSES: usize = 5;
/// The passes, 500 ms apart, the doubler is given to split its own loaded leaf: its beats carry the
/// load and its sustain (a second here) runs within them.
const LOADED_PASSES: usize = 40;

/// A member of the cell `leaves` as `instance`, its own loop never splitting.
async fn member(
    (fleet, data): (&Arc<dyn ObjectStore>, &Arc<dyn ObjectStore>),
    (instance, runtime): (&'static str, RigRuntime),
    leaves: &[&str],
) -> HttpRig {
    let on = On {
        data: data.clone(),
        instance,
        runtime,
        split_sustain_ms: 1_000_000_000,
        fleet: colocating,
    };
    let leaves = leaves.iter().map(|leaf| (*leaf).to_string()).collect();
    policy_rig_on(fleet.clone(), on, lines, asks, leaves)
        .await
        .0
}

/// `rig`'s cell for passes driven by the test, its split entry recording into `asked`, its split
/// sustain `split_sustain_ms`.
fn cell(
    rig: &HttpRig,
    instance: &str,
    asked: &Arc<Mutex<Vec<String>>>,
    split_sustain_ms: i64,
) -> Cell {
    Cell {
        me: instance.into(),
        fleet: rig.state.fleet.clone(),
        shards: rig.state.shards.clone(),
        ownership: rig.state.ownership.clone(),
        store: rig.state.data_store.clone(),
        limits: Limits {
            split_sustain_ms,
            ..limits(&rig.state.config)
        },
        appends_ceiling: rig.state.config.cli.shard_appends_ceiling,
        rss_shed_mb: 0,
        split: asks(&rig.state, asked.clone()),
        merge: merge_entry(rig.state.shards.clone()),
    }
}

/// Both members over `leaves`, laid out as `layout` says by entries older than the move cooldown
/// and inside the return window, seen so by both, past the fleet's settle.
async fn laid_out(leaves: &[&str], layout: &[(&str, &str)]) -> [HttpRig; 2] {
    let (fleet, data) = (seeded().await, mem());
    let a = member((&fleet, &data), ("streams-1", RigRuntime::first()), leaves).await;
    store_topology(&a).await;
    let now = crate::shard::now_ms();
    let desired = format!(r#"{{"count":2,"epoch":2,"reason":"test","computed_at_ms":{now}}}"#);
    let path = Path::from("fleet/desired.json");
    fleet.put(&path, PutPayload::from(desired)).await.unwrap();
    let b = member(
        (&fleet, &data),
        ("streams-2", RigRuntime::incarnation(1)),
        leaves,
    )
    .await;
    for rig in [&a, &b] {
        for (name, peer) in [("streams-1", &a), ("streams-2", &b)] {
            rig.state
                .peer
                .set_peer(name, &format!("http://{}", peer.addr));
        }
    }
    let aged = crate::shard::now_ms() - 120_000;
    let entries: Vec<String> = layout
        .iter()
        .map(|(leaf, to)| format!(r#""{leaf}":{{"to":"{to}","ms":{aged}}}"#))
        .collect();
    let doc = format!(r#"{{"entries":{{{}}}}}"#, entries.join(","));
    let overrides = Path::from("fleet/overrides.json");
    fleet.put(&overrides, PutPayload::from(doc)).await.unwrap();
    let laid = |rig: &HttpRig| {
        layout
            .iter()
            .all(|(p, to)| rig.state.ownership.effective_owner(p).as_deref() == Some(*to))
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !(laid(&a) && laid(&b)) {
        assert!(tokio::time::Instant::now() < deadline, "the cell lays out");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Past the topology cooldown since the count was computed (`lines`: a second).
    tokio::time::sleep(Duration::from_secs(2)).await;
    [a, b]
}

/// The leaf of `asked`'s first ask.
fn first_ask(asked: &Mutex<Vec<String>>) -> Option<String> {
    let asked = asked.lock().unwrap();
    let ask = asked.first()?;
    ask.split('@').next().map(str::to_string)
}

async fn shut(rigs: [HttpRig; 2]) {
    for rig in &rigs {
        let report = rig.tasks.shutdown(Duration::from_secs(3)).await;
        assert!(report.aborted.is_empty(), "{report:?}");
    }
    for rig in &rigs {
        engine_shutdown(&rig.state).await;
    }
}

/// **Two members whose doubling heads are each other's leaves each split their own next leaf**
/// (the lead's ruling L1). The cell `00` + `01` + `1`: `00` and `01` on `streams-1`, `1` on
/// `streams-2`; `streams-1`'s doubling order is `1`, `00`, `streams-2`'s `00`, `1`. Within five
/// passes each, `streams-1` asks to split `00` and `streams-2` to split `1`. Red before the ruling:
/// every pass of both holds `hold=peer_acts`, and nothing is asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn members_whose_doubling_heads_are_each_others_leaves_each_split_their_own() {
    let layout = [("00", "streams-1"), ("01", "streams-1"), ("1", "streams-2")];
    let [a, b] = laid_out(&["00", "01", "1"], &layout).await;
    let asked = [Arc::default(), Arc::default()];
    let cells = [
        cell(&a, "streams-1", &asked[0], 1_000),
        cell(&b, "streams-2", &asked[1], 1_000),
    ];
    let mut policies = [
        Policy::doubling(&["1", "00"]),
        Policy::doubling(&["00", "1"]),
    ];
    let mut seen = [Seen::default(), Seen::default()];
    let mut decisions: Vec<String> = Vec::new();
    for _ in 0..PASSES {
        for n in 0..2 {
            let decision = pass(&cells[n], &mut policies[n], &mut seen[n]).await;
            decisions.push(format!("{}: {}", cells[n].me, decision.reason()));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let (ask_a, ask_b) = (first_ask(&asked[0]), first_ask(&asked[1]));
    assert!(
        ask_a.as_deref() == Some("00") && ask_b.as_deref() == Some("1"),
        "each member splits its own remaining leaf within {PASSES} passes: streams-1 asked \
         {ask_a:?}, streams-2 asked {ask_b:?}; decisions {decisions:?}"
    );
    shut([a, b]).await;
}

/// **A doubling whose queue holds only a peer's leaf under its own line does not starve the
/// doubler's own leaf** (package 6's 20k reading). The cell `0` + `1`: `0` on `streams-2`, `1` on
/// `streams-1`. `streams-2`'s doubling order is `1` alone, and `1` carries no load; `streams-2`'s
/// own `0` is loaded past the split line. Within forty passes, 500 ms apart, `streams-2` asks to
/// split `0`. Red before the ruling: every pass holds `hold=peer_acts`, and `0` is never asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_doubling_queue_of_a_peers_quiet_leaf_does_not_starve_the_doublers_own_leaf() {
    let [a, b] = laid_out(&["0", "1"], &[("0", "streams-2"), ("1", "streams-1")]).await;
    let asked = Arc::default();
    let doubler = cell(&b, "streams-2", &asked, 1_000);
    let names = names_on(&b, "0");
    let (mut policy, mut seen) = (Policy::doubling(&["1"]), Seen::default());
    let stop = AtomicBool::new(false);
    let passes = async {
        let mut decisions: Vec<String> = Vec::new();
        while decisions.len() < LOADED_PASSES && first_ask(&asked).is_none() {
            decisions.push(pass(&doubler, &mut policy, &mut seen).await.reason());
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        stop.store(true, Ordering::Relaxed);
        decisions
    };
    let ((), decisions) = tokio::join!(load(b.addr, &names, &stop), passes);
    let ask = first_ask(&asked);
    assert!(
        ask.as_deref() == Some("0"),
        "the doubler's own leaf splits within {LOADED_PASSES} passes: asked {ask:?}; decisions \
         {decisions:?}"
    );
    shut([a, b]).await;
}
