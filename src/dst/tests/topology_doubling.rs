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

use super::fixture_http::{HttpRig, engine_shutdown, two_bit};
use super::fixture_requests::hreq;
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
    first_ask_at(asked).map(|(leaf, _)| leaf)
}

/// The leaf of `asked`'s first ask and when it was made.
fn first_ask_at(asked: &Mutex<Vec<String>>) -> Option<(String, i64)> {
    let asked = asked.lock().unwrap();
    let (leaf, at) = asked.first()?.split_once('@')?;
    Some((leaf.to_string(), at.parse().ok()?))
}

/// The two-bit leaf of each append in [`skewed_load`]'s cycle, interleaved: 14 of every 24 under
/// `1` (seven to each of `10` and `11`) and 10 under `0` (five to each of `00` and `01`).
const SKEW: [&str; 24] = [
    "11", "10", "01", "00", "11", "10", "01", "00", "11", "10", "01", "11", //
    "10", "00", "11", "10", "01", "00", "11", "10", "01", "00", "11", "10",
];

/// The pace of [`skewed_load`]'s appends: about 20.4 a second.
const SKEW_PERIOD: Duration = Duration::from_millis(49);

/// The next fresh stream name, `tp-<n>` past `*n`, whose route falls under the two-bit leaf `leaf`
/// whatever the cell's leaves are now: the load that leaf carries once the cell has split to it.
fn fresh_under(state: &crate::http::AppState, leaf: &str, n: &mut u64) -> String {
    let leaves = two_bit();
    loop {
        *n += 1;
        let name = format!("tp-{n}");
        let sref = state.deployment.raw_adapter_sref(&name);
        let route = crate::crypto::RouteHash::for_stream(&sref).0;
        if crate::registry::shard_for_hash(&leaves, &route) == leaf {
            return name;
        }
    }
}

/// Appends to `rig`, each to a fresh stream ([`fresh_under`]: the cell's split double carries no
/// data to a child), on a fixed schedule of [`SKEW_PERIOD`] until `stop`, the leaves in [`SKEW`]'s
/// order. At about 20.4 a second `1` carries about 11.9 and `0` about 8.5, both over a 7-a-second
/// split line, and each two-bit leaf at most about 6, under it: once the root splits, `1` is the
/// readier half on every pass, and four leaves hold.
pub(super) fn skewed_load(
    rig: &HttpRig,
    stop: Arc<AtomicBool>,
) -> impl std::future::Future<Output = ()> + Send + 'static {
    let (state, addr) = (rig.state.clone(), rig.addr);
    async move {
        let json = [("content-type", "application/json")];
        let start = tokio::time::Instant::now();
        let mut n = 0_u64;
        for (k, leaf) in (1_u32..).zip(SKEW.iter().cycle()) {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            let path = format!("/v1/stream/{}", fresh_under(&state, leaf, &mut n));
            let (created, _, _) = hreq(addr, "PUT", &path, &json, b"").await;
            if created == 200 || created == 201 {
                hreq(addr, "POST", &path, &json, br#"{"n":1}"#).await;
            }
            tokio::time::sleep_until(start + SKEW_PERIOD * k).await;
        }
    }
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
/// `streams-2`; `streams-1`'s doubling order is `1`, `00`, `streams-2`'s `00`, `1`. `streams-2` asks
/// to split its half `1` at once; `streams-1`'s own `00` comes after that half in the split order
/// (#261 amendment B7), so it waits `peer_first` while the gates have been clear for less than the
/// grace, then asks to split `00`, within the grace and a margin, never later. Red before the
/// ruling: every pass of both holds `hold=peer_acts`, and nothing is asked.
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
    let grace = crate::topology::policy::PEER_FIRST_GRACE_MS;
    let bound = Duration::from_millis(u64::try_from(grace).unwrap()) + Duration::from_secs(3);
    let t0 = tokio::time::Instant::now();
    while (first_ask(&asked[0]).is_none() || first_ask(&asked[1]).is_none()) && t0.elapsed() < bound
    {
        for n in 0..2 {
            let decision = pass(&cells[n], &mut policies[n], &mut seen[n]).await;
            decisions.push(format!("{}: {}", cells[n].me, decision.reason()));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    decisions.dedup();
    let (ask_a, ask_b) = (first_ask_at(&asked[0]), first_ask_at(&asked[1]));
    let leaves = (ask_a.clone().map(|a| a.0), ask_b.clone().map(|b| b.0));
    let half_first = ask_a.zip(ask_b).is_some_and(|(a, b)| b.1 <= a.1);
    assert!(
        leaves == (Some("00".into()), Some("1".into())) && half_first,
        "each member splits its own remaining leaf within the grace and 3 s, streams-2's half \
         first: streams-1 asked {leaves:?}; half first {half_first}; decisions {decisions:?}"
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
