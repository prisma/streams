//! Closure debts of replaced incarnations, end to end (NEXT-WORK §2).
//! Recreating a name over a dead incarnation records a debt before the write
//! that replaces its descriptor; every instance's billing sweep asks the
//! shards it owns to purge the segments from the debt's persisted instant,
//! and forgets the debt once every segment was asked for. The purge gives
//! the segment's stored bytes back to the project's counters. These
//! scenarios cover the raw surface, a crash at each handoff boundary, a
//! recreation that loses its CAS to a renewal, a split incarnation and fork
//! retention. Two instances are in `billing_closure_owners.rs`.

use super::fixture_billing::{billing_clock_past, owned_bytes};
use super::fixture_http::{HttpRigOptions, engine_shutdown, http_rig, http_rig_build};
use super::fixture_livefeed::{hub_append_lf, split_and_await};
use super::fixture_requests::{PRISMA_KEY, hreq, preq};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::{mem, skey};
use crate::application::creation::EXPIRY_TOMBSTONE_DELAY_MS;
use crate::billing::billing_now_ms;
use crate::billing::replaced::settle_replaced;
use crate::dst::{FaultProfile, FaultStore, ObjClass, StoreOp};
use crate::registry::replaced::DebtEntry;
use crate::shard::seal::gc::purge::PurgeOutcome;
use crate::spill::gc::HeadState;
use std::sync::Arc;
use std::time::Duration;

type State = Arc<crate::http::AppState>;
type Ref = crate::tenant::TenantStreamRef;
type Desc = crate::registry::StreamDesc;
type Engine = Arc<crate::shard::ShardEngine>;
type Addr = std::net::SocketAddr;

pub(super) const JSON: (&str, &str) = ("content-type", "application/json");
/// One 26-byte record.
pub(super) const ROW: &[u8] = br#"[{"n":1,"pad":"aaaaaaaaaa"}]"#;
/// The project the rigs' raw and product streams bill to.
const PROJECT: &str = "proj-test";

/// Creates, or recreates, `name` on the raw surface.
pub(super) async fn raw_put(addr: Addr, name: &str, headers: &[(&str, &str)], body: &[u8]) {
    let (st, _, b) = hreq(addr, "PUT", &format!("/v1/stream/{name}"), headers, body).await;
    assert_eq!(st, 201, "raw PUT {name}: {}", String::from_utf8_lossy(&b));
}

/// Creates, or recreates, `name` on the product surface.
pub(super) async fn product_put(addr: Addr, name: &str) {
    let (st, _, b) = preq(
        addr,
        "PUT",
        &format!("/v1/streams/{name}"),
        &[("prisma-encryption-key", PRISMA_KEY)],
        br#"{"format":{"kind":"json"}}"#,
    )
    .await;
    assert_eq!(
        st,
        201,
        "product PUT {name}: {}",
        String::from_utf8_lossy(&b)
    );
}

/// Appends one record under routing key `key` on the product surface.
pub(super) async fn keyed_append(addr: Addr, name: &str, key: &str) {
    let (st, _, b) = preq(
        addr,
        "POST",
        &format!("/v1/streams/{name}/records"),
        &[
            ("prisma-encryption-key", PRISMA_KEY),
            ("prisma-routing-key", key),
        ],
        br#"{"n":1,"pad":"aaaaaaaaaa"}"#,
    )
    .await;
    assert_eq!(st, 200, "append to {name}: {}", String::from_utf8_lossy(&b));
}

/// A product stream `name` with two records in segment 0, then split into a
/// sealed segment 0 and live children 1 and 2.
pub(super) async fn hub_split(addr: Addr, state: &State, name: &str) {
    product_put(addr, name).await;
    hub_append_lf(addr, name, r#"{"h":0}"#).await;
    hub_append_lf(addr, name, r#"{"h":1}"#).await;
    split_and_await(state, name, 0).await;
}

/// A routing key that segment `seg` of `desc` owns.
pub(super) fn key_for(desc: &Desc, seg: u32) -> String {
    (0..10_000)
        .map(|i| format!("k{i}"))
        .find(|key| desc.resolve_segment(key).seg_id == seg)
        .expect("a routing key for every live segment")
}

/// The stored descriptor, read past this instance's cache.
pub(super) async fn stored(state: &State, sref: &Ref) -> Desc {
    state.registry.invalidate(sref);
    state
        .registry
        .get(sref)
        .await
        .unwrap()
        .expect("a stored descriptor")
}

/// The engine this instance serves segment `seg` of `desc` from.
pub(super) async fn engine_of(state: &State, desc: &Desc, seg: u32) -> Engine {
    let route = desc.segment_route_by_id(seg).expect("a routed segment");
    let Ok(engine) = state.engine_for_quiet(&route).await else {
        panic!("this instance does not own segment {seg}'s shard");
    };
    engine
}

/// Expires `sref` at `at` with nothing observing it (an idle expiry), and
/// drops it from every instance's cache.
pub(super) async fn expire(states: &[&State], sref: &Ref, at: i64) {
    let lapsed = states[0]
        .registry
        .cas_update(sref, |d| {
            d.expires_at_ms = Some(at);
            true
        })
        .await
        .unwrap();
    assert!(lapsed, "{sref} did not expire");
    for state in states {
        state.registry.invalidate(sref);
    }
}

/// When segment `id`'s incarnation closed, as the purge `engine` was asked
/// for records it: the instant its delay counts from. `None` before one.
pub(super) async fn purge_asked(engine: &Engine, id: [u8; 16]) -> Option<i64> {
    let head = engine.head_row(&id).await.unwrap()?;
    assert_eq!(head.state, HeadState::Requested, "not purged yet");
    let delay = engine.gc_state().settings().purge_delay.as_millis();
    let closed = head.not_before_ms - u64::try_from(delay).unwrap();
    Some(i64::try_from(closed).unwrap())
}

/// Purges segment `id` once its delay has passed.
pub(super) async fn purge(engine: &Engine, id: [u8; 16]) {
    let due = engine.head_row(&id).await.unwrap().expect("asked for");
    let done = engine.purge_stream_at(id, due.not_before_ms).await;
    assert!(
        matches!(done, Ok(PurgeOutcome::Reclaimed { .. })),
        "{done:?}"
    );
}

pub(super) async fn debts(state: &State) -> Vec<DebtEntry> {
    state.registry.replaced_page(None, 64).await.unwrap()
}

/// The one closure debt the cell holds, at the step `when` names.
pub(super) async fn single_debt(state: &State, when: &str) -> DebtEntry {
    let mut all = debts(state).await;
    assert_eq!(all.len(), 1, "exactly one closure debt {when}");
    all.remove(0)
}

/// The segments a debt records as settled, in order.
pub(super) fn settled(entry: &DebtEntry) -> Vec<u32> {
    let mut segments = entry.debt.settled.clone();
    segments.sort_unstable();
    segments
}

/// Runs the production sweep until no closure debt is left.
async fn sweep_until_settled(state: &State) {
    for _ in 0..20 {
        crate::billing::sweep_owned_outboxes(state).await;
        if debts(state).await.is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    panic!("a closure debt never settled");
}

/// **A raw recreation over an idle-expired incarnation purges it from its
/// expiry, and gives back its stored bytes alone.** The replaced incarnation
/// (`CreationService::create` -> `claim::resolve` -> `Registry::recreate`)
/// leaves a debt naming it, and the PRODUCTION sweep (`sweep_owned_outboxes`:
/// walk, then the debt pass) asks for its purge exactly from the persisted
/// expiry, then forgets the debt. The new incarnation's bytes are not the
/// debt's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_raw_recreation_over_an_idle_expired_incarnation_is_purged_from_its_expiry() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let (state, addr) = http_rig(mem()).await;
    let sref = state.deployment.raw_adapter_sref("raw-idle");
    raw_put(addr, "raw-idle", &[JSON, ("stream-ttl", "3600")], ROW).await;
    let old = stored(&state, &sref).await;
    let engine = engine_of(&state, &old, 0).await;
    let replaced = owned_bytes(&state, PROJECT).await;
    assert!(replaced > 0, "nothing to give back");
    // Idle expiry: nothing observes it before the name is recreated.
    let expired_at = billing_now_ms();
    expire(&[&state], &sref, expired_at).await;
    // The recreation must judge the incarnation expired, not at its expiry.
    billing_clock_past(expired_at + 99).await;
    raw_put(addr, "raw-idle", &[JSON], b"").await;
    let fresh = stored(&state, &sref).await;
    assert_ne!(fresh.stream_epoch, old.stream_epoch, "a new incarnation");
    let debt = single_debt(&state, "after the raw recreation").await;
    assert_eq!(
        (
            debt.debt.descriptor.stream_epoch.as_str(),
            debt.debt.close_ms,
            settled(&debt)
        ),
        (old.stream_epoch.as_str(), expired_at, vec![]),
        "the raw recreation recorded the replaced incarnation at its expiry"
    );
    let row = br#"[{"n":2}]"#;
    let (st, _, _) = hreq(addr, "POST", "/v1/stream/raw-idle", &[JSON], row).await;
    assert_eq!(st, 204);
    let both = owned_bytes(&state, PROJECT).await;
    assert!(both > replaced, "the new incarnation's record is counted");

    sweep_until_settled(&state).await;
    let id = old.dynamic_segment_identity(0);
    assert_eq!(purge_asked(&engine, id).await, Some(expired_at));
    let fresh_id = fresh.dynamic_segment_identity(0);
    assert_eq!(engine.head_row(&fresh_id).await.unwrap(), None);
    purge(&engine, id).await;
    assert_eq!(
        owned_bytes(&state, PROJECT).await,
        both - replaced,
        "the purge gives back the replaced incarnation's bytes alone"
    );
    engine_shutdown(&state).await;
}

/// Owner requirement "crash between the debt write and the replacing
/// write": the debt is written (`record_replaced`, the first durable step of
/// `Registry::recreate`) and nothing replaces the incarnation. While it is
/// stored and dead the debt waits and the debt pass purges nothing; the
/// walk asks for its purge from its expiry; the debt still waits. A later
/// real recreation keeps the existing debt, and a new process (no in-memory
/// cursor) settles and deletes it without a second request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_debt_written_before_a_crashed_replacement_waits_for_the_walk_and_settles_later() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let options = HttpRigOptions::default();
    let rig = http_rig_build(store.clone(), RigRuntime::first(), options).await;
    let (state, addr) = (rig.state.clone(), rig.addr);
    let sref = state.deployment.raw_adapter_sref("crash4");
    raw_put(addr, "crash4", &[JSON], ROW).await;
    let old = stored(&state, &sref).await;
    let id = old.dynamic_segment_identity(0);
    let engine = engine_of(&state, &old, 0).await;
    let owned = owned_bytes(&state, PROJECT).await;
    let expired_at = billing_now_ms() - EXPIRY_TOMBSTONE_DELAY_MS - 60_000;
    expire(&[&state], &sref, expired_at).await;
    let dead = stored(&state, &sref).await;
    state.registry.record_replaced(&dead).await.unwrap();
    let written = single_debt(&state, "after the crashed recreation's first step").await;
    assert_eq!(
        (written.debt.close_ms, settled(&written)),
        (expired_at, vec![])
    );
    for _ in 0..5 {
        settle_replaced(&state).await;
    }
    let waiting = single_debt(&state, "while the incarnation is stored and dead").await;
    assert_eq!(
        (waiting.key.as_str(), settled(&waiting)),
        (written.key.as_str(), vec![]),
        "a debt of a stored, dead incarnation waits for the walk"
    );
    let asked = purge_asked(&engine, id).await;
    assert_eq!(asked, None, "the debt pass purged a stored incarnation");
    for _ in 0..4 {
        crate::billing::tombstone_walk(&state).await;
    }
    let asked = purge_asked(&engine, id).await;
    assert_eq!(asked, Some(expired_at), "the walk asks from the expiry");
    for _ in 0..3 {
        settle_replaced(&state).await;
    }
    let waiting = single_debt(&state, "after the walk asked for the purge").await;
    assert_eq!(waiting.key, written.key);
    raw_put(addr, "crash4", &[JSON], b"").await;
    let rerecorded = single_debt(&state, "after the real recreation").await;
    assert_eq!(
        (
            rerecorded.key.as_str(),
            rerecorded.debt.close_ms,
            settled(&rerecorded)
        ),
        (written.key.as_str(), expired_at, vec![]),
        "the real recreation keeps the existing debt"
    );
    drop(engine);
    rig.shutdown().await;
    let options = HttpRigOptions::default();
    let rig = http_rig_build(store, RigRuntime::incarnation(1), options).await;
    let state = rig.state.clone();
    sweep_until_settled(&state).await;
    let engine = engine_of(&state, &old, 0).await;
    let asked = purge_asked(&engine, id).await;
    assert_eq!(asked, Some(expired_at), "asked for once");
    assert_eq!(
        owned_bytes(&state, PROJECT).await,
        owned,
        "owned until then"
    );
    purge(&engine, id).await;
    assert_eq!(owned_bytes(&state, PROJECT).await, 0, "given back once");
    drop(engine);
    rig.shutdown().await;
}

/// Waits until the store has parked the held operation.
async fn parked_within(engaged: &std::sync::atomic::AtomicU64, bound: Duration) {
    let deadline = std::time::Instant::now() + bound;
    while engaged.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the held write never parked"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Owner requirement "CAS losers": a recreation whose predicate judged the
/// incarnation dead writes its debt, then parks at its replacing write; a
/// real append renews the TTL through its own CAS meanwhile. The recreation
/// loses, re-reads, finds the incarnation live and replaces nothing. Once
/// the debt's own descriptor reads expired but the stored one does not, the
/// pass drops the debt and leaves the live incarnation untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_recreation_that_loses_its_cas_to_a_ttl_renewal_leaves_a_debt_the_pass_drops() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = FaultStore::new(mem(), 505, FaultProfile::clean());
    let rig = http_rig_build(
        store.clone(),
        RigRuntime::first(),
        HttpRigOptions::default(),
    )
    .await;
    let (state, addr) = (rig.state.clone(), rig.addr);
    let sref = state.deployment.raw_adapter_sref("cas5");
    raw_put(addr, "cas5", &[JSON, ("stream-ttl", "120")], ROW).await;
    // Six seconds left of a two-minute window: the next append renews, and
    // the renewed incarnation stays live long past the lapse the pass waits
    // for, however slow the host.
    let lapse = crate::shard::now_ms() + 6000;
    expire(&[&state], &sref, lapse).await;
    let d0 = stored(&state, &sref).await;
    let id = d0.dynamic_segment_identity(0);
    let engine = engine_of(&state, &d0, 0).await;
    let hex = crate::crypto::hex;
    let path = format!(
        "registry/v5/containers/{}/streams/{}.json",
        hex(sref.project_id().as_bytes()),
        hex(sref.name().as_str().as_bytes())
    );
    let engaged = store.hold_class_under(StoreOp::Put, ObjClass::Other, &path, 1);
    let service = state.creation_service();
    let fresh = crate::application::creation::fresh_desc(
        &service,
        &sref,
        &skey(),
        "application/json".to_string(),
        None,
        None,
    );
    // A recreator whose instant is already past the expiry (a slow or skewed peer).
    let recreation = state.registry.recreate(&sref, fresh.0, |d| {
        crate::application::creation::recreatable(d, lapse + 1)
    });
    let renewal = async {
        parked_within(&engaged, Duration::from_secs(3)).await;
        let parked = single_debt(&state, "while the replacing write is parked").await;
        assert_eq!(
            parked.debt.close_ms, lapse,
            "the debt precedes the replacing write"
        );
        let (st, _, _) = hreq(addr, "POST", "/v1/stream/cas5", &[JSON], br#"[{"n":2}]"#).await;
        assert_eq!(st, 204);
        let renewed = stored(&state, &sref).await;
        store.release_hold();
        renewed
    };
    let (outcome, renewed) = futures_util::future::join(recreation, renewal).await;
    let (created, winner) = outcome.unwrap();
    assert!(!created, "a renewed incarnation was replaced");
    assert_eq!(winner.stream_epoch, d0.stream_epoch);
    assert!(
        renewed.expires_at_ms > Some(lapse + 1),
        "the append renewed the TTL"
    );
    billing_clock_past(lapse + 50).await;
    let lost = single_debt(&state, "after the lost recreation").await;
    assert_eq!(lost.debt.close_ms, lapse, "the debt outlives the lost CAS");
    for _ in 0..3 {
        settle_replaced(&state).await;
    }
    let asked = purge_asked(&engine, id).await;
    assert_eq!(asked, None, "the pass purged a live incarnation");
    assert!(
        debts(&state).await.is_empty(),
        "a renewed incarnation's debt stayed"
    );
    let now = stored(&state, &sref).await;
    assert_eq!(
        (now.stream_epoch.as_str(), now.expires_at_ms),
        (d0.stream_epoch.as_str(), renewed.expires_at_ms)
    );
    drop(engine);
    rig.shutdown().await;
}

/// Owner requirement "multi-segment incarnation": a split stream (sealed
/// segment 0 with data, live children 1 with data and 2 never written)
/// replaced through the product surface. One pass asks for every segment's
/// purge, from the same instant, and the last settlement deletes the debt;
/// the purges give back exactly what the incarnation owned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_incarnation_settles_every_segment_and_then_forgets_its_debt() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let (state, addr) = http_rig(mem()).await;
    hub_split(addr, &state, "ms6").await;
    let sref = state.deployment.raw_adapter_sref("ms6");
    let old = stored(&state, &sref).await;
    keyed_append(addr, "ms6", &key_for(&old, 1)).await;
    let mut segments = Vec::new();
    for sid in [0, 1, 2] {
        let id = old.dynamic_segment_identity(sid);
        segments.push((engine_of(&state, &old, sid).await, id));
    }
    let owned = owned_bytes(&state, PROJECT).await;
    assert!(owned > 0, "nothing to give back");
    let expired_at = billing_now_ms();
    expire(&[&state], &sref, expired_at).await;
    product_put(addr, "ms6").await;
    let debt = single_debt(&state, "after the product recreation").await;
    assert_eq!(
        (debt.debt.segments().unwrap(), settled(&debt)),
        (vec![0, 1, 2], vec![])
    );
    settle_replaced(&state).await;
    assert!(
        debts(&state).await.is_empty(),
        "the last settlement deletes the debt"
    );
    for (engine, id) in &segments {
        assert_eq!(purge_asked(engine, *id).await, Some(expired_at));
    }
    for (engine, id) in &segments {
        purge(engine, *id).await;
    }
    assert_eq!(
        owned_bytes(&state, PROJECT).await,
        0,
        "all of it given back"
    );
    engine_shutdown(&state).await;
}

/// A source `src` with one record and a fork `kid` reading through it;
/// `unforked` is the source as an instance that never saw the fork holds it.
/// The source's one-hour TTL gives it a persisted close instant even while
/// retained, so a debt written for it would be visible.
struct Forked {
    unforked: Desc,
    kid: &'static str,
    engine: Engine,
    /// The stored bytes the source owns.
    owned: i64,
}

async fn forked_source(state: &State, addr: Addr, src: &str, kid: &'static str) -> Forked {
    raw_put(addr, src, &[JSON, ("stream-ttl", "3600")], br#"[{"n":0}]"#).await;
    let unforked = stored(state, &state.deployment.raw_adapter_sref(src)).await;
    raw_put(addr, kid, &[JSON, ("stream-forked-from", src)], b"").await;
    let engine = engine_of(state, &unforked, 0).await;
    let owned = owned_bytes(state, PROJECT).await;
    assert!(owned > 0);
    Forked {
        unforked,
        kid,
        engine,
        owned,
    }
}

/// Neither surface replaces a source its fork still reads: no debt is
/// written, its incarnation and fork children are unchanged, and the fork
/// still reads through it.
async fn assert_never_replaced(state: &State, addr: Addr, forked: &Forked) {
    let sref = forked.unforked.sref();
    let name = sref.name().as_str().to_string();
    let retained = stored(state, &sref).await;
    assert_eq!(retained.fork_children.len(), 1, "the fork pins its source");
    // A snapshot from before the fork: the raw surface reaches the recreate CAS.
    let mut stale = forked.unforked.to_persisted();
    stale.expires_at_ms = Some(crate::shard::now_ms() - 1);
    state
        .registry
        .test_poison_cache(&sref, Desc::try_from(stale).unwrap());
    let (st, _, b) = hreq(addr, "PUT", &format!("/v1/stream/{name}"), &[JSON], b"").await;
    let body = String::from_utf8_lossy(&b).to_string();
    assert!(st == 409 && body.contains("gone"), "raw: {st} {body}");
    let key = [("prisma-encryption-key", PRISMA_KEY)];
    let spec = br#"{"format":{"kind":"json"}}"#;
    let (st, _, b) = preq(addr, "PUT", &format!("/v1/streams/{name}"), &key, spec).await;
    let body = String::from_utf8_lossy(&b).to_string();
    assert!(st == 409 && body.contains("gone"), "product: {st} {body}");
    assert!(
        debts(state).await.is_empty(),
        "a retained incarnation was given a debt"
    );
    let after = stored(state, &sref).await;
    assert_eq!(
        (&after.stream_epoch, &after.fork_children),
        (&retained.stream_epoch, &retained.fork_children)
    );
    let (st, _, b) = hreq(addr, "GET", &format!("/v1/stream/{}", forked.kid), &[], b"").await;
    assert_eq!(st, 200, "the fork lost its source");
    assert_eq!(
        serde_json::from_slice::<Vec<serde_json::Value>>(&b)
            .unwrap()
            .len(),
        1
    );
}

/// A source its fork still reads is never replaced, never purged, and its
/// project keeps owning its stored bytes, through the sweeps.
async fn assert_retained_and_billed(state: &State, addr: Addr, forked: &Forked) {
    assert_never_replaced(state, addr, forked).await;
    for _ in 0..3 {
        crate::billing::sweep_owned_outboxes(state).await;
        crate::billing::drain_once(state).await.expect("drain");
    }
    let id = forked.unforked.dynamic_segment_identity(0);
    assert_eq!(purge_asked(&forked.engine, id).await, None);
    assert_eq!(
        owned_bytes(state, PROJECT).await,
        forked.owned,
        "the storage its fork still reads stopped billing"
    );
}

/// Owner requirement "fork retention", soft-deleted source: deleting a
/// source its fork reads retains it; neither surface replaces it, no debt is
/// written, and its stored bytes stay the project's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_soft_deleted_source_is_never_replaced_and_keeps_billing() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let (state, addr) = http_rig(mem()).await;
    let forked = forked_source(&state, addr, "ret7", "ret7-kid").await;
    let (st, _, _) = hreq(addr, "DELETE", "/v1/stream/ret7", &[], b"").await;
    assert!(st == 204 || st == 200, "delete: {st}");
    let soft = stored(&state, &forked.unforked.sref()).await;
    assert!(soft.soft_deleted && !soft.deleted, "retained, not deleted");
    assert_retained_and_billed(&state, addr, &forked).await;
    engine_shutdown(&state).await;
}

/// Edge change #315, expired source: a source that expires while its fork
/// reads through it is retained for recreation
/// (`creation::retained_for_forks`), so neither surface replaces it, no debt
/// is written, and the fork still reads. Its storage is held, so it bills
/// like a soft-deleted source's (above) until the fork is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_expired_source_its_fork_reads_is_never_replaced_and_keeps_billing() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let (state, addr) = http_rig(mem()).await;
    let forked = forked_source(&state, addr, "exp7", "exp7-kid").await;
    let expired_at = billing_now_ms() - EXPIRY_TOMBSTONE_DELAY_MS - 60_000;
    expire(&[&state], &forked.unforked.sref(), expired_at).await;
    assert_retained_and_billed(&state, addr, &forked).await;
    engine_shutdown(&state).await;
}
