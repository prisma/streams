#![cfg(test)]
//! A split's own rise (the lead's ruling L14 fix 2', S4-DESIGN §10.1 rule 1 as amended): after a
//! split's publish, its grow and the move that lands its joiner, the next split is not held by the
//! fleet's settle or the override cooldown; while the join is pending it still is, as 02d5fb83c
//! requires (GATE-DECISION-s22-join-2026-11-20 Addendum 94 §2). The fleet loop does not run: the
//! cases write the fleet's documents and the split demand, and ask the split route and the
//! policy's split entry.

use super::billing_closure_debts::JSON;
use super::fixture_http::{HttpRig, HttpRigOptions, engine_shutdown, http_rig_build, two_bit};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use super::split_k::start_ops_on;
use object_store::ObjectStore;
use std::sync::Arc;
use std::time::Duration;

/// How long a split may take to publish and end.
const BOUND: Duration = Duration::from_secs(20);

/// A `POST` of a split of `prefix` to the split route: its status and its refusal's reason.
async fn post_split(rig: &HttpRig, prefix: &str) -> (u16, Option<String>) {
    let body = serde_json::json!({ "prefix": prefix }).to_string();
    let route = "/operator/topology/split";
    let (status, _, body) = hreq(rig.addr, "POST", route, &[JSON], body.as_bytes()).await;
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    (status, body["reason"].as_str().map(str::to_string))
}

/// Put fleet document `path` as `doc`.
async fn put(fleet: &Arc<dyn ObjectStore>, path: &str, doc: serde_json::Value) {
    let raw = serde_json::to_vec(&doc).unwrap();
    object_store::ObjectStoreExt::put(&**fleet, &path.into(), raw.into())
        .await
        .unwrap();
}

/// Wait until the cell's topology intent is terminal, within [`BOUND`].
async fn ended(rig: &HttpRig) {
    let store = rig.state.data_store.clone();
    let t0 = tokio::time::Instant::now();
    loop {
        let held = crate::topology::intent::read(&*store).await.unwrap();
        if held.is_none_or(|held| held.intent.is_terminal()) {
            return;
        }
        assert!(t0.elapsed() < BOUND, "the topology operation ends");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `streams-1` of a fleet cell of the four two-bit leaves, its topology stored, with a view of
/// itself alone (a fleet instance opens nothing before one), its split route started, after `00`'s split published on a
/// settled fleet: five leaves, the latest version a split's. The count then
/// rises to five, stamped 5 s ago (younger than any settle), and the split demand is one.
async fn after_split(fleet: &Arc<dyn ObjectStore>) -> (HttpRig, crate::tasks::TaskSupervisor, i64) {
    let options = HttpRigOptions {
        fleet_store: Some(fleet.clone()),
        instance: Some("streams-1".into()),
        prefixes: two_bit(),
        ..Default::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    let alone = vec!["streams-1".to_string()];
    let no_overrides = std::collections::HashMap::new();
    rig.state.ownership.set_view(alone, no_overrides);
    // The cell's stored topology, as boot leaves it: the rig's own.
    let topology = crate::topology::model::Topology {
        version: 1,
        shards: rig.state.shards.prefixes().shards.clone(),
        last_op: None,
        max_request_body_bytes: None,
    };
    let raw = serde_json::to_vec(&topology).unwrap();
    object_store::ObjectStoreExt::put(&*rig.state.data_store, &"topology.json".into(), raw.into())
        .await
        .unwrap();
    let tasks = start_ops_on(&rig.state, 7);
    let body = serde_json::json!({ "prefix": "00" }).to_string();
    let route = "/operator/topology/split";
    let (status, _, body) = hreq(rig.addr, "POST", route, &[JSON], body.as_bytes()).await;
    let body = String::from_utf8_lossy(&body);
    assert_eq!(status, 202, "the first split: {body}");
    ended(&rig).await;
    assert_eq!(rig.state.shards.prefixes().len(), 5, "00 split");
    let rose = crate::shard::now_ms() - 5_000;
    let desired =
        serde_json::json!({"count": 5, "reason": "t", "epoch": 2, "computed_at_ms": rose});
    put(fleet, "fleet/desired.json", desired).await;
    rig.state.fleet.standing().set_split_demand(1);
    (rig, tasks, rose)
}

/// The overrides document listing the first `listed` ordinals, with `entries`.
fn listing(listed: u64, entries: &serde_json::Value) -> serde_json::Value {
    let members: Vec<serde_json::Value> = (1..=listed)
        .map(|n| serde_json::json!({ "name": format!("streams-{n}") }))
        .collect();
    serde_json::json!({ "members": members, "entries": entries })
}

/// **A split after its own rise, with its join landed, proceeds without the fleet's tail** (L14
/// fix 2's red). The count rose to five 5 s ago and `streams-5` is listed, its landing move (`10`
/// to it) 1 s after the rise: the split of `01` starts (202). Before fix 2' the route answered 409
/// `topology_busy {reason: "fleet"}` until the count was the settle old and the move the move
/// cooldown old.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_after_its_own_rise_with_its_join_landed_proceeds_without_the_fleet_tail() {
    let fleet = mem();
    let (rig, tasks, rose) = after_split(&fleet).await;
    let landing = serde_json::json!({"10": {"to": "streams-5", "ms": rose + 1_000}});
    put(&fleet, "fleet/overrides.json", listing(5, &landing)).await;
    assert_eq!(post_split(&rig, "01").await, (202, None));
    ended(&rig).await;
    tasks.cancel();
    engine_shutdown(&rig.state).await;
}

/// **A split during a pending join is still held for the fleet's settle** (02d5fb83c's protection,
/// GATE-DECISION-s22-join-2026-11-20 Addendum 94 §2, kept by fix 2'). The count rose to five, but
/// `streams-5` is not listed and `streams-1` still pins `01` for it: the split route answers 409
/// `topology_busy {reason: "fleet"}`, and the policy's split entry `fleet_settling`, the hold its
/// pass publishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_during_a_pending_join_is_held_fleet_settling_as_02d5fb83c_requires() {
    let fleet = mem();
    let (rig, tasks, _) = after_split(&fleet).await;
    let pinned = serde_json::json!({"01": {"to": "streams-1", "ms": 0}});
    put(&fleet, "fleet/overrides.json", listing(4, &pinned)).await;
    assert_eq!(
        post_split(&rig, "01").await,
        (409, Some("fleet".into())),
        "the split route"
    );
    let entry = crate::topology::policy_loop::split_entry(rig.state.shards.clone());
    let refused = entry("01".into()).await.map_err(|refused| refused.0);
    assert_eq!(
        refused,
        Err(crate::topology::policy_loop::FLEET_SETTLING),
        "the policy's split entry"
    );
    tasks.cancel();
    engine_shutdown(&rig.state).await;
}

/// **A pin kept after its join landed does not hold the rise's split** (the lead's ruling L17).
/// The count rose to five, `streams-5` is listed and its landing move (`10` to it) is 1 s old, and
/// `streams-1` still keeps a pin on `11` (`ms` 0) whose return the fleet holds: on the record leg
/// on 1623ad564 such a pin stood across the joins and held `00`'s split `fleet_settling` at
/// 01:11:16. The policy's split entry starts the split of `01`; before L17, (d) read the kept pin
/// as a pending join.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_pin_kept_after_its_join_landed_does_not_hold_the_rises_split() {
    let fleet = mem();
    let (rig, tasks, rose) = after_split(&fleet).await;
    let kept = serde_json::json!({
        "10": {"to": "streams-5", "ms": rose + 1_000},
        "11": {"to": "streams-1", "ms": 0},
    });
    put(&fleet, "fleet/overrides.json", listing(5, &kept)).await;
    let entry = crate::topology::policy_loop::split_entry(rig.state.shards.clone());
    let started = entry("01".into()).await.map_err(|refused| refused.0);
    assert_eq!(started, Ok(()), "the policy's split entry");
    ended(&rig).await;
    assert_eq!(rig.state.shards.prefixes().len(), 6, "01 split");
    tasks.cancel();
    engine_shutdown(&rig.state).await;
}
