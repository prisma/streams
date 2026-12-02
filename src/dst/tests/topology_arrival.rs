#![cfg(test)]
//! A split does not start on a leaf that arrived on its member less than a move cooldown ago
//! (GATE-DECISION-s22-join-2026-11-20 Addendum 159 (b); edge #261 as amended): the split's side of
//! Addendum 148 §3. Two real instances over one cell `00` + `01` + `1` (one ready leaf of three is
//! no doubling, which would split the deepest leaf first), on `topology_policy`'s rigs with the
//! co-location DSTs' 20 s move cooldown. The receiver is `1`'s ring home; an aged entry keeps `1`
//! on the other member, and dropping it is the return that moves `1` to its home, leaving no
//! override for S4 §10.1 rule 1 to see. Appends then load `1` past the split line on the receiver,
//! whose policy loop (a second's sustain) splits through an entry that records each ask and refuses
//! it, so the topology never changes under the test.

use super::fixture_http::{HttpRig, engine_shutdown};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use super::topology_colocation::{MOVE_COOLDOWN_SECS, colocating};
use super::topology_policy::{On, document, lines, policy_rig_on, seeded, store_topology};
use crate::topology::policy_loop::{Refused, SplitFn};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The move cooldown, in milliseconds.
const COOLDOWN_MS: i64 = MOVE_COOLDOWN_SECS as i64 * 1_000;

/// The split entry's recorder: each ask as `prefix@wall-ms`, refused (`unavailable`, a steady
/// hold), so the topology does not change.
pub(super) fn asks(_: &Arc<crate::http::AppState>, asked: Arc<Mutex<Vec<String>>>) -> SplitFn {
    Arc::new(move |prefix: String| {
        let asked = asked.clone();
        Box::pin(async move {
            let at = crate::shard::now_ms();
            asked.lock().unwrap().push(format!("{prefix}@{at}"));
            Err(Refused("unavailable"))
        })
    })
}

/// The cell's two members.
const NAMES: [&str; 2] = ["streams-1", "streams-2"];

/// A rig of the cell `00` + `01` + `1` as `instance`, its loop splitting on a second's sustain.
async fn member(
    fleet: &Arc<dyn ObjectStore>,
    data: &Arc<dyn ObjectStore>,
    (instance, runtime): (&'static str, RigRuntime),
) -> (HttpRig, Arc<Mutex<Vec<String>>>) {
    let on = On {
        data: data.clone(),
        instance,
        runtime,
        split_sustain_ms: 1_000,
        fleet: colocating,
    };
    let leaves = ["00", "01", "1"].map(str::to_string).to_vec();
    policy_rig_on(fleet.clone(), on, lines, asks, leaves).await
}

/// Forty stream names the cell routes to the leaf `leaf`.
pub(super) fn names_on(rig: &HttpRig, leaf: &str) -> Vec<String> {
    let prefixes = rig.state.shards.prefixes();
    (0..2_000)
        .map(|n| format!("arr-{n}"))
        .filter(|name| {
            let sref = rig.state.deployment.raw_adapter_sref(name);
            let route = crate::crypto::RouteHash::for_stream(&sref).0;
            crate::registry::shard_for_hash(&prefixes, &route) == leaf
        })
        .take(40)
        .collect()
}

/// Appends through `rig_addr` to `names` in turn, about 20 a second, until `stop`: each stream is
/// created first (a refusal while another member holds its leaf is ignored).
pub(super) async fn load(rig_addr: std::net::SocketAddr, names: &[String], stop: &AtomicBool) {
    let json = [("content-type", "application/json")];
    for name in names.iter().cycle() {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        let path = format!("/v1/stream/{name}");
        hreq(rig_addr, "PUT", &path, &json, b"").await;
        hreq(rig_addr, "POST", &path, &json, br#"{"n":1}"#).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// What one scenario saw on the receiver: when its view first named it the owner of `1`, when the
/// load began, its first ask to split `1`, and every topology decision its beats published.
struct Seen {
    open_ms: i64,
    load_ms: i64,
    ask_ms: Option<i64>,
    decisions: Vec<String>,
}

/// The cell laid out: the fleet store, both rigs, the receiver's index (`1`'s ring home over the two
/// members) and its asks. `1` is held on the other member (the giver) by an entry older than the
/// move cooldown and inside the return window (no hold of its own, and return-home leaves it), seen
/// so by the receiver for several passes.
async fn laid_out() -> (
    Arc<dyn ObjectStore>,
    [HttpRig; 2],
    usize,
    Arc<Mutex<Vec<String>>>,
) {
    let (fleet, data) = (seeded().await, mem());
    let (a, asked_a) = member(&fleet, &data, (NAMES[0], RigRuntime::first())).await;
    store_topology(&a).await;
    let now = crate::shard::now_ms();
    let desired = format!(r#"{{"count":2,"epoch":2,"reason":"test","computed_at_ms":{now}}}"#);
    let path = Path::from("fleet/desired.json");
    fleet.put(&path, PutPayload::from(desired)).await.unwrap();
    let (b, asked_b) = member(&fleet, &data, (NAMES[1], RigRuntime::incarnation(1))).await;
    for rig in [&a, &b] {
        for (name, peer) in NAMES.iter().zip([&a, &b]) {
            rig.state
                .peer
                .set_peer(name, &format!("http://{}", peer.addr));
        }
    }
    let to = crate::ownership::ring_pick("1", &NAMES.map(str::to_string));
    let (giver, asked) = (NAMES[1 - to], [asked_a, asked_b][to].clone());
    let aged = crate::shard::now_ms() - 120_000;
    let entry = format!(r#"{{"entries":{{"1":{{"to":"{giver}","ms":{aged}}}}}}}"#);
    let overrides = Path::from("fleet/overrides.json");
    fleet
        .put(&overrides, PutPayload::from(entry))
        .await
        .unwrap();
    let rigs = [a, b];
    let owner = |prefix: &str| rigs[to].state.ownership.effective_owner(prefix);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while owner("1").as_deref() != Some(giver) {
        assert!(tokio::time::Instant::now() < deadline, "the cell lays out");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    (fleet, rigs, to, asked)
}

/// The receiver's first ask to split `1`, at its wall-clock instant.
fn first_ask(asked: &Mutex<Vec<String>>) -> Option<i64> {
    let asked = asked.lock().unwrap();
    let ask = asked.iter().find_map(|ask| ask.strip_prefix("1@"));
    ask.map(|ms| ms.parse::<i64>().unwrap())
}

/// The receiver `name`'s beats' topology decisions, each change once, until it asks to split `1`
/// or `within` passes; then `stop`.
async fn watch(
    (fleet, name): (&Arc<dyn ObjectStore>, &str),
    asked: &Mutex<Vec<String>>,
    within: Duration,
    stop: &AtomicBool,
) -> Vec<String> {
    let mut decisions: Vec<String> = Vec::new();
    let deadline = tokio::time::Instant::now() + within;
    while first_ask(asked).is_none() && tokio::time::Instant::now() < deadline {
        let decision = document(fleet, name).await["topology_decision"].clone();
        let decision = decision.as_str().unwrap_or_default().to_string();
        if decisions.last() != Some(&decision) {
            decisions.push(decision);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    stop.store(true, Ordering::Relaxed);
    decisions
}

/// The scenario: `1` moved by a return to its ring home, the receiver (its entry dropped, as
/// return-home drops it), its appends begun `load_after` later, until the receiver asks to split
/// `1` or `within` of the load passes.
async fn moved_then_loaded(load_after: Duration, within: Duration) -> Seen {
    let (fleet, [a, b], to, asked) = laid_out().await;
    let receiver = if to == 0 { &a } else { &b };
    let names = names_on(receiver, "1");
    let overrides = Path::from("fleet/overrides.json");
    fleet
        .put(&overrides, PutPayload::from(r#"{"entries":{}}"#))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while receiver.state.ownership.effective_owner("1").as_deref() != Some(NAMES[to]) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "`1` moves to its ring home"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let open_ms = crate::shard::now_ms();
    tokio::time::sleep(load_after).await;
    let stop = AtomicBool::new(false);
    let load_ms = crate::shard::now_ms();
    let ((), decisions) = tokio::join!(
        load(receiver.addr, &names, &stop),
        watch((&fleet, NAMES[to]), &asked, within, &stop)
    );
    for rig in [&a, &b] {
        let report = rig.tasks.shutdown(Duration::from_secs(3)).await;
        assert!(report.aborted.is_empty(), "{report:?}");
    }
    engine_shutdown(&a.state).await;
    engine_shutdown(&b.state).await;
    Seen {
        open_ms,
        load_ms,
        ask_ms: first_ask(&asked),
        decisions,
    }
}

/// **A leaf over the split line that arrived by a return splits a move cooldown after its arrival,
/// not at the next tick** (Addendum 159 (b)). `1` moves to its ring home and is loaded past the line
/// at once. Its home's beats publish `hold=arrival_cooldown`, and it asks to split `1` no sooner
/// than a move cooldown after its view named it the owner, and within 15 s of that. Red before the
/// rule: the ask follows the open by the sustain and a beat, a few seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_leaf_that_arrived_by_a_return_splits_a_move_cooldown_after_its_arrival() {
    let within = Duration::from_millis(u64::try_from(COOLDOWN_MS).unwrap() + 15_000);
    let seen = moved_then_loaded(Duration::ZERO, within).await;
    let after = seen.ask_ms.map(|ask| ask - seen.open_ms);
    assert!(
        after.is_some_and(|after| after >= COOLDOWN_MS - 1_000),
        "the split waits a move cooldown from the leaf's arrival: asked {after:?} ms after the \
         open; decisions {:?}",
        seen.decisions
    );
    assert!(
        seen.decisions.iter().any(|d| d == "hold=arrival_cooldown"),
        "the beat says why: {:?}",
        seen.decisions
    );
}

/// **A leaf held longer than a move cooldown splits as today**: `1` moves to its ring home and is
/// loaded past the line only a cooldown and 2 s later; its home asks to split it within 10 s of
/// the load (the sustain and a beat), and never holds it for its arrival.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_leaf_held_longer_than_a_move_cooldown_splits_as_today() {
    let after = Duration::from_millis(u64::try_from(COOLDOWN_MS).unwrap() + 2_000);
    let seen = moved_then_loaded(after, Duration::from_secs(10)).await;
    let ask = seen.ask_ms.map(|ask| ask - seen.load_ms);
    assert!(
        ask.is_some(),
        "split within 10 s of the load; decisions {:?}",
        seen.decisions
    );
    assert!(
        seen.decisions.iter().all(|d| d != "hold=arrival_cooldown"),
        "{:?}",
        seen.decisions
    );
    assert!(seen.open_ms <= seen.load_ms);
}
