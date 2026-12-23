//! The tombstone walk's shard custody across a page: a shard the walk
//! cold-opens for one segment is handed back before the walk moves on, so it
//! never holds a slot of the sweep's resident budget against the segments
//! after it on the page; a purge the walk or the closure-debt pass asks for
//! is stored before the shard is handed back; and one the shard refuses
//! stops the pass, which replays it. A cold shard whose purge is due is kept
//! until the collector ran it, since the dead stream's stored bytes bill
//! until then.

use super::billing_closure_debts::{
    JSON, ROW, debts, engine_of, expire, purge, purge_asked, raw_put, settled, single_debt, stored,
};
use super::fixture_billing::{drain_log, owned_bytes};
use super::fixture_failpoints::sweep_lock;
use super::fixture_http::{HttpRig, HttpRigOptions, http_rig_build};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use crate::application::creation::EXPIRY_TOMBSTONE_DELAY_MS;
use crate::billing::billing_now_ms;
use crate::billing::replaced::settle_replaced;
use object_store::ObjectStore;
use std::sync::Arc;
use std::time::Duration;

type State = Arc<crate::http::AppState>;
type Desc = crate::registry::StreamDesc;

const TTL: (&str, &str) = ("stream-ttl", "3600");

/// Sixteen shards (the 4-bit prefix code): twice the reach of one sweep's
/// discovery (`sweep_discovery_max`, 8), so the shards past it stay cold
/// for the walk to open itself.
fn prefixes() -> Vec<String> {
    (0..16).map(|i| format!("{i:04b}")).collect()
}

/// The shard `name`'s stream lives on.
fn shard_of(state: &State, name: &str) -> String {
    let sref = state.deployment.raw_adapter_sref(name);
    state
        .shards
        .prefix_for(&crate::crypto::RouteHash::for_stream(&sref).0)
}

/// One name per stem, each on its own shard past the first sweep's
/// discovery: a fresh rig's first sweep rotates from the first configured
/// prefix and opens `sweep_discovery_max` shards, so it never reaches these
/// and the walk opens them itself. None is the usage ledger's shard, which a
/// drain touches as a customer does.
fn names_past_discovery(state: &State, stems: [&str; 3]) -> [(String, String); 3] {
    let reach = state.config.billing.sweep_discovery_max;
    let all = state.shards.prefixes();
    assert!(all.len() > reach, "discovery must not reach every shard");
    let past = &all[reach..];
    let ledger = crate::tenant::system_project().stream_ref(crate::billing::USAGE_STREAM);
    let ledger = crate::crypto::RouteHash::for_stream(&ledger).0;
    let mut taken = vec![state.shards.prefix_for(&ledger)];
    stems.map(|stem| {
        let name = (0..4096)
            .map(|i| format!("{stem}{i:04}"))
            .find(|n| {
                let shard = shard_of(state, n);
                past.contains(&shard) && !taken.contains(&shard)
            })
            .expect("a name on a free shard past discovery");
        let shard = shard_of(state, &name);
        taken.push(shard.clone());
        (name, shard)
    })
}

/// Process incarnation `n` over `store`, with the sixteen shards.
async fn rig_over(store: &Arc<dyn ObjectStore>, n: u64) -> HttpRig {
    let opts = HttpRigOptions {
        prefixes: prefixes(),
        ..HttpRigOptions::default()
    };
    http_rig_build(store.clone(), RigRuntime::incarnation(n), opts).await
}

/// `name` put with a TTL and `body` on `rig`, then expired long enough ago
/// that the walk makes it a tombstone, with nothing observing it: its
/// descriptor, segment-0 identity and expiry.
async fn expired(rig: &HttpRig, name: &str, body: &[u8]) -> (Desc, [u8; 16], i64) {
    let sref = rig.state.deployment.raw_adapter_sref(name);
    raw_put(rig.addr, name, &[JSON, TTL], body).await;
    let desc = stored(&rig.state, &sref).await;
    let at = billing_now_ms() - EXPIRY_TOMBSTONE_DELAY_MS - 60_000;
    expire(&[&rig.state], &sref, at).await;
    let id = desc.dynamic_segment_identity(0);
    (desc, id, at)
}

/// `expired`, then recreated: the expired incarnation is replaced and its
/// closure debt recorded at its expiry.
async fn replaced(rig: &HttpRig, name: &str) -> (Desc, [u8; 16], i64) {
    let (dead, id, at) = expired(rig, name, ROW).await;
    raw_put(rig.addr, name, &[JSON], b"").await;
    let fresh = stored(&rig.state, &rig.state.deployment.raw_adapter_sref(name)).await;
    assert_ne!(fresh.stream_epoch, dead.stream_epoch, "a new incarnation");
    (dead, id, at)
}

/// The instant `desc`'s segment 0 was asked to purge from, on a fresh open of
/// its shard if the pass handed it back.
async fn asked(state: &State, desc: &Desc) -> Option<i64> {
    let route = desc.segment_route_by_id(0).expect("segment 0");
    state.shards.clear_holdoff(&state.shards.prefix_for(&route));
    let engine = engine_of(state, desc, 0).await;
    purge_asked(&engine, desc.dynamic_segment_identity(0)).await
}

/// **A shard the walk opened and found nothing to do on is handed back before
/// the next segment.** Two dead streams already purged, on two cold shards past
/// the sweep's discovery, come before a third that is not, and the resident
/// budget is two: a walk that kept the shards it opened would defer the third
/// on every sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_shard_the_walk_opened_is_handed_back_before_the_next_segment() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let setup = rig_over(&store, 0).await;
    let [(a, _), (b, _), (y, _)] =
        names_past_discovery(&setup.state, ["gone-a", "gone-b", "held-y"]);
    let mut gone = Vec::new();
    for name in [&a, &b] {
        gone.push(expired(&setup, name, b"").await);
    }
    crate::billing::tombstone_walk(&setup.state).await;
    for (desc, id, _) in &gone {
        purge(&engine_of(&setup.state, desc, 0).await, *id).await;
    }
    let (held, _, at) = expired(&setup, &y, ROW).await;
    setup.shutdown().await;
    // A new process: every shard cold, so the walk opens theirs itself.
    let rig = rig_over(&store, 1).await;
    let state = &rig.state;
    let budget = crate::billing::sweep_resident_budget(&state.config.billing);
    assert_eq!(
        budget,
        gone.len(),
        "the purged streams' shards would fill it"
    );
    crate::billing::tombstone_walk(state).await;
    assert_eq!(
        asked(state, &held).await,
        Some(at),
        "the walk kept the purged streams' shards and deferred the one behind them"
    );
    // Asked once: a later walk keeps the first instant.
    crate::billing::tombstone_walk(state).await;
    assert_eq!(asked(state, &held).await, Some(at));
    rig.shutdown().await;
}

/// **The closure-debt pass's purge is stored before the shard it opened is
/// handed back**, and the debt is forgotten only then: a reopened shard holds
/// the request at the debt's instant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_purge_the_debt_pass_asks_for_on_a_shard_it_opened_outlives_the_shard() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let setup = rig_over(&store, 0).await;
    let (old, _, at) = replaced(&setup, "lone-debt-z").await;
    let debt = single_debt(&setup.state, "after the recreation").await;
    assert_eq!((debt.debt.close_ms, settled(&debt)), (at, vec![]));
    setup.shutdown().await;
    let rig = rig_over(&store, 1).await;
    settle_replaced(&rig.state).await;
    assert!(debts(&rig.state).await.is_empty(), "settled");
    assert_eq!(asked(&rig.state, &old).await, Some(at));
    rig.shutdown().await;
}

/// **A purge the shard refuses stops the walk, and the next walk replays the
/// page.** A split holds `y`'s shard, so `y`'s request is refused: the walk
/// asks for nothing after it, and once the split is over the next walk asks
/// for both purges from their expiries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_purge_the_shard_refuses_stops_the_walk_and_the_next_walk_asks_again() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = rig_over(&mem(), 0).await;
    let state = &rig.state;
    let stems = ["refused-walk-a", "refused-walk-b", "refused-walk-c"];
    let [(y, _), (z, _), _] = names_past_discovery(state, stems);
    let (oy, _, expired_y) = expired(&rig, &y, ROW).await;
    let (oz, _, expired_z) = expired(&rig, &z, ROW).await;
    let held = engine_of(state, &oy, 0).await;
    let gate = &held.gc_state().gate;
    let hold = gate.exclusive(Duration::from_secs(10)).await.expect("free");
    crate::billing::tombstone_walk(state).await;
    assert_eq!(
        (asked(state, &oy).await, asked(state, &oz).await),
        (None, None),
        "the walk moved past a purge the shard refused"
    );
    drop(hold);
    crate::billing::tombstone_walk(state).await;
    assert_eq!(
        (asked(state, &oy).await, asked(state, &oz).await),
        (Some(expired_y), Some(expired_z)),
        "the next walk replayed the page"
    );
    drop(held);
    rig.shutdown().await;
}

/// The same refusal in the closure-debt pass: it stops at that debt instead
/// of going on to the next one, and both debts wait; the next pass resumes
/// there and settles both at their debts' instants.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_purge_the_shard_refuses_stops_the_debt_pass_and_the_next_pass_asks_again() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = rig_over(&mem(), 0).await;
    let state = &rig.state;
    let stems = ["refused-debt-a", "refused-debt-b", "refused-debt-c"];
    let [(a, _), (b, _), _] = names_past_discovery(state, stems);
    let (oa, _, expired_a) = replaced(&rig, &a).await;
    let (ob, _, expired_b) = replaced(&rig, &b).await;
    let waiting = debts(state).await;
    let first = waiting[0].debt.descriptor.stream_epoch.clone();
    let held = match first == oa.stream_epoch {
        true => engine_of(state, &oa, 0).await,
        false => engine_of(state, &ob, 0).await,
    };
    let gate = &held.gc_state().gate;
    let hold = gate.exclusive(Duration::from_secs(10)).await.expect("free");
    settle_replaced(state).await;
    let waiting: Vec<Vec<u32>> = debts(state).await.iter().map(settled).collect();
    assert_eq!(waiting, vec![Vec::<u32>::new(); 2], "both debts wait");
    assert_eq!(
        (asked(state, &oa).await, asked(state, &ob).await),
        (None, None)
    );
    drop(hold);
    settle_replaced(state).await;
    assert!(debts(state).await.is_empty(), "both debts settled");
    assert_eq!(
        (asked(state, &oa).await, asked(state, &ob).await),
        (Some(expired_a), Some(expired_b))
    );
    drop(held);
    rig.shutdown().await;
}

/// **A cold shard's due purge runs, and gives the dead stream's stored bytes
/// back.** Nothing but the sweep opens the shard after a restart; a sweep
/// that handed it back before its collector's tick would bill the dead stream
/// for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_cold_shard_whose_purge_is_due_is_kept_until_the_purge_ran() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let setup = rig_over(&store, 0).await;
    let name = names_past_discovery(&setup.state, ["due-a", "due-b", "due-c"])[0]
        .0
        .clone();
    let (desc, id, _) = expired(&setup, &name, ROW).await;
    crate::billing::tombstone_walk(&setup.state).await;
    assert!(asked(&setup.state, &desc).await.is_some());
    setup.shutdown().await;
    let rig = rig_over(&store, 1).await;
    let state = &rig.state;
    let prefix = shard_of(state, &name);
    assert!(!state.shards.is_open(&prefix), "a cold shard");
    // Sixteen shards at eight a sweep: the second reaches it.
    for _ in 0..4 {
        crate::billing::sweep_owned_outboxes(state).await;
        if let Some(engine) = state.shards.open(&prefix) {
            drain_log(state, &engine).await;
        }
    }
    crate::billing::sweep_owned_outboxes(state).await;
    let engine = state.shards.open(&prefix);
    let engine = engine.expect("the sweep handed back a shard whose purge is due");
    engine.gc_pass().await;
    let head = engine.head_row(&id).await.unwrap().expect("a head row");
    assert_eq!(head.state, crate::spill::gc::HeadState::Purged);
    assert_eq!(owned_bytes(state, "proj-test").await, 0, "given back");
    drain_log(state, &engine).await;
    crate::billing::sweep_owned_outboxes(state).await;
    drop(engine);
    assert!(!state.shards.is_open(&prefix), "handed back after it");
    rig.shutdown().await;
}
