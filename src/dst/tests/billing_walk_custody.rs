//! The tombstone walk's shard custody across a page: a shard the walk
//! cold-opens for one segment is handed back before the walk moves on,
//! whatever it found there, so an open that had nothing to close never
//! holds a slot of the sweep's resident budget against the segments after
//! it on the page; a shard the walk or the closure-debt pass enqueued a
//! close or a retention flag on is kept until its committer applies it; and
//! a close the shard refuses unapplied stops the pass, which replays it.
//! The walk closes only an open gauge: a row it already closed stays as it
//! is when a later tombstone stamps a later close instant.

use super::billing_closure_debts::{
    JSON, ROW, assert_billed, closed, debts as closure_debts, engine_of, expected_close, expire,
    raw_put, settled, single_debt, stored,
};
use super::fixture_billing::{
    DRAINED_WITHIN, DrainWait, Rows, billing_clock_past, past_ack_window,
};
use super::fixture_failpoints::sweep_lock;
use super::fixture_http::{
    HttpRig, HttpRigOptions, engine_shutdown, http_rig_build, http_rig_opts,
};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use crate::billing::replaced::settle_replaced;
use crate::billing::{SegmentBillingMetaV1 as Meta, WALK_CLOSE_SUBMITS, billing_now_ms};
use crate::shard::ShardConfig;
use object_store::ObjectStore;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

type State = Arc<crate::http::AppState>;
type Ref = crate::tenant::TenantStreamRef;
type Desc = crate::registry::StreamDesc;
type Engine = Arc<crate::shard::ShardEngine>;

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
/// and the walk opens them itself.
fn names_past_discovery(state: &State, stems: [&str; 3]) -> [(String, String); 3] {
    let reach = state.config.billing.sweep_discovery_max;
    let all = state.shards.prefixes();
    assert!(all.len() > reach, "discovery must not reach every shard");
    let past = &all[reach..];
    let mut taken: Vec<String> = Vec::new();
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

/// What any open shard carries of (billing, maintenance) debt: what the
/// sweep keeps a resident for (dirty rows or month finals; unsealed
/// frames).
async fn debts(state: &State) -> (Rows, bool) {
    let maintenance = state
        .shards
        .engines()
        .iter()
        .any(|engine| engine.maintenance_snapshot().unabsorbed_frame_bytes > 0);
    (billing_debt(state).await, maintenance)
}

/// The open shards' billing debt: a row in any shard's drain dirty set is
/// work for the drain (as is a shard that cannot answer); a stored debt
/// index row on shards whose sets are all clear is an ack still landing.
async fn billing_debt(state: &State) -> Rows {
    let mut rows = Rows::Clean;
    for engine in state.shards.engines() {
        match engine.usage_dirty_scan().await {
            Ok(dirty) if dirty.is_empty() => {}
            _ => return Rows::Dirty,
        }
        match engine.has_billing_debt().await {
            Ok(false) => {}
            Ok(true) => {
                // Fast-fail if `has_billing_debt` reports true while both
                // the in-memory dirty set and stored debt index are empty
                // (re-checked to rule out a concurrent ack or write).
                let clean = engine.usage_debt_index().await.is_ok_and(|v| v.is_empty())
                    && engine.usage_dirty_scan().await.is_ok_and(|v| v.is_empty())
                    && matches!(engine.has_billing_debt().await, Ok(true))
                    && engine.usage_debt_index().await.is_ok_and(|v| v.is_empty())
                    && engine.usage_dirty_scan().await.is_ok_and(|v| v.is_empty());
                assert!(
                    !clean,
                    "has_billing_debt() returned true while usage_dirty_scan() and usage_debt_index() are both empty"
                );
                rows = Rows::Staged;
            }
            Err(_) => return Rows::Dirty,
        }
    }
    rows
}

/// Drains billing and waits for the sealer until no shard carries any debt,
/// so every residency in the sweeps under test is the walk's own. A round
/// visits at least one open shard and a shard twice at most before it reads
/// that shard's dirty index again (`DrainWait::still_dirty`), so billing debt
/// still standing after twice the open shards' rounds (plus two) is a drain
/// that re-emits without ever acknowledging, which fails here at once rather
/// than after the 200 polls (a healthy quiesce takes one round). Rounds run
/// only while a dirty set holds the debt; once acks have cleared them, the
/// wait is for their writes to delete the debt index rows (`past_ack_window`).
async fn quiesce(state: &State) {
    let mut wait = DrainWait::default();
    let (mut rounds, limit) = (0, 2 * state.shards.engines().len() + 2);
    let deadline = tokio::time::Instant::now() + DRAINED_WITHIN;
    for _ in 0..200 {
        match debts(state).await {
            (Rows::Clean, false) => return,
            (Rows::Staged, _) => {
                past_ack_window(deadline, "the billing debt index", || billing_debt(state)).await;
                continue;
            }
            (Rows::Dirty, _) => {
                wait.still_dirty(state, "billing debt");
                assert!(
                    rounds < limit,
                    "billing debt outlived {limit} drain rounds that each appended to `_usage`"
                );
                rounds += 1;
                wait.round(state).await;
            }
            (Rows::Clean, true) => {}
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the shards never quiesced");
}

/// Process incarnation `n` over `store`, with the sixteen shards and
/// `shard` as every engine's configuration.
async fn rig_over(store: &Arc<dyn ObjectStore>, n: u64, shard: ShardConfig) -> HttpRig {
    let opts = HttpRigOptions {
        prefixes: prefixes(),
        shard: shard.into(),
        ..HttpRigOptions::default()
    };
    http_rig_build(store.clone(), RigRuntime::incarnation(n), opts).await
}

/// The lever that fixes the losing order: a committer that takes even one
/// op gathers company for two seconds before it commits, so a close the
/// sweep enqueues is still unapplied when the sweep settles the shard, and
/// a group whose engine closed meanwhile is rejected whole.
fn gathering() -> ShardConfig {
    ShardConfig {
        pace_min_reqs: 1,
        gather_window: Duration::from_secs(2),
        ..ShardConfig::default()
    }
}

/// `id`'s row on `desc`'s segment-0 engine once no shard carries any debt:
/// clean (acked, so the drain never revisits it and only the walk or the
/// debt pass can close it).
async fn clean_row(state: &State, desc: &Desc, id: [u8; 16]) -> Meta {
    quiesce(state).await;
    let engine = engine_of(state, desc, 0).await;
    let row = engine.billing_meta(id).await.expect("a billed row");
    let dirty = engine.usage_dirty_scan().await.unwrap();
    assert!(
        dirty.iter().all(|(hash, _)| *hash != id),
        "the row is clean: only the walk or the debt pass can close it"
    );
    row
}

/// `clean_row`, open: a gauge to close.
async fn clean_open_row(state: &State, desc: &Desc, id: [u8; 16]) -> Meta {
    let row = clean_row(state, desc, id).await;
    assert!(row.owned_frame_bytes_current > 0, "no gauge to close");
    row
}

/// `id`'s row on `engine` as soon as `applied` holds for it within five
/// seconds (an enqueued op lands within one two-second gather, or two when
/// a group was already gathering), otherwise as it stands.
async fn row_once(engine: &Engine, id: [u8; 16], applied: fn(&Meta) -> bool) -> Meta {
    let mut row = engine.billing_meta(id).await.expect("the row");
    for _ in 0..250 {
        if applied(&row) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        row = engine.billing_meta(id).await.expect("the row");
    }
    row
}

/// A row whose storage gauge is closed.
fn gauge_closed(row: &Meta) -> bool {
    row.owned_frame_bytes_current == 0
}

/// Fable review: the walk returned early for a segment with no billing row
/// (or another incarnation's row) and skipped handing back the shard it had
/// cold-opened for it. Two such dead streams on two cold shards filled the
/// default resident budget (2), the gauged dead stream after them on the
/// page was deferred, and every later sweep replayed the page from the
/// start: phase 1 closed the debt-free leftovers, the walk re-opened them
/// for the same segments or stopped at their holdoff, and never reached it.
/// The production sweep must close that gauge at its persisted expiry, and
/// must not keep the empty streams' shards after the walk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_shard_the_walk_opened_for_nothing_to_close_is_handed_back_before_the_next_segment() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let (state, addr) =
        http_rig_opts(mem(), prefixes(), crate::shard::ShardConfig::default()).await;
    let [(xa, pa), (xb, pb), (y, py)] =
        names_past_discovery(&state, ["gone-a", "gone-b", "held-y"]);
    let sref = |name: &str| state.deployment.raw_adapter_sref(name);
    let (sa, sb, sy) = (sref(&xa), sref(&xb), sref(&y));
    // Created with a TTL and never appended to: no billing row.
    raw_put(addr, &xa, &[JSON, TTL], b"").await;
    raw_put(addr, &xb, &[JSON, TTL], b"").await;
    raw_put(addr, &y, &[JSON, TTL], ROW).await;
    for empty in [&sa, &sb] {
        let desc = stored(&state, empty).await;
        let engine = engine_of(&state, &desc, 0).await;
        let row = engine.billing_meta(desc.dynamic_segment_identity(0)).await;
        assert!(row.is_none(), "{empty} has no billing row");
    }
    let oy = stored(&state, &sy).await;
    let iy = oy.dynamic_segment_identity(0);
    quiesce(&state).await;
    let before = engine_of(&state, &oy, 0)
        .await
        .billing_meta(iy)
        .await
        .unwrap();
    assert!(before.owned_frame_bytes_current > 0, "no gauge to close");
    let expired_at = billing_now_ms();
    for dead in [&sa, &sb, &sy] {
        expire(&[&state], dead, expired_at).await;
    }
    // Every shard cold, as after a restart; the retirement holdoffs cleared.
    engine_shutdown(&state).await;
    let page = state.registry.reconciliation_page(None, 256).await.unwrap();
    let at = |s: &Ref| {
        let on_page = page.streams.iter().position(|d| &d.sref() == s);
        on_page.expect("every dead stream is on the walk's first page")
    };
    assert!(
        at(&sa) < at(&sy) && at(&sb) < at(&sy),
        "the walk meets both empty streams before the gauged one"
    );

    crate::billing::sweep_owned_outboxes(&state).await;
    let mut held = state.billing.sweep_custody_prefixes();
    held.retain(|p| *p == pa || *p == pb);
    crate::billing::sweep_owned_outboxes(&state).await;
    crate::billing::sweep_owned_outboxes(&state).await;
    state.shards.clear_holdoff(&py);
    let engine = engine_of(&state, &oy, 0).await;
    let row = match closed(&engine, iy).await {
        Some(row) => row,
        None => engine.billing_meta(iy).await.unwrap(),
    };
    assert_eq!(
        (
            held,
            (
                row.owned_frame_bytes_current,
                row.storage_accounted_through_ms
            )
        ),
        (Vec::<String>::new(), (0, expired_at)),
        "the walk kept the empty streams' shards after their segments and \
         deferred the gauged stream behind them on every sweep"
    );
    assert_billed(
        &row,
        &expected_close(&before, expired_at),
        "the gauged row closes exactly at its persisted expiry",
    );
    drop(engine);
    engine_shutdown(&state).await;
}

/// The lost close (NEXT-WORK, confirmed at 88015cc5): the walk enqueued the
/// close of a dead incarnation's open, clean row on a shard it cold-opened,
/// then settled that shard at once. The debt probe reads only the durable
/// dirty index, which a close still in the committer queue has not written,
/// so the walk retired the engine and its committer dropped the close: the
/// gauge stayed open, carried onto every later month, until a revisit a
/// whole catalog pass later, which could lose it the same way. A committer
/// that gathers for two seconds makes that order certain. The walk must keep
/// the shard until the close is applied, once, at the persisted expiry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_close_the_walk_submits_on_a_shard_it_opened_is_applied_before_the_shard_is_handed_back()
{
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let setup = rig_over(&store, 0, ShardConfig::default()).await;
    let y = "lone-close-y";
    let sy = setup.state.deployment.raw_adapter_sref(y);
    raw_put(setup.addr, y, &[JSON, TTL], ROW).await;
    let oy = stored(&setup.state, &sy).await;
    let iy = oy.dynamic_segment_identity(0);
    let before = clean_open_row(&setup.state, &oy, iy).await;
    let expired_at = billing_now_ms();
    expire(&[&setup.state], &sy, expired_at).await;
    // A new process: every shard cold, so the walk opens `y`'s itself.
    setup.shutdown().await;
    let rig = rig_over(&store, 1, gathering()).await;
    let state = &rig.state;

    let submits = WALK_CLOSE_SUBMITS.load(Relaxed);
    crate::billing::tombstone_walk(state).await;
    assert!(
        WALK_CLOSE_SUBMITS.load(Relaxed) > submits,
        "the walk enqueued the close"
    );
    let held = state.billing.sweep_custody_prefixes();
    let py = shard_of(state, y);
    state.shards.clear_holdoff(&py);
    let engine = engine_of(state, &oy, 0).await;
    let row = row_once(&engine, iy, gauge_closed).await;
    assert_billed(
        &row,
        &expected_close(&before, expired_at),
        "the walk handed back the shard it opened before its committer \
         applied the close it enqueued there",
    );
    let dirty = engine.usage_dirty_scan().await.unwrap();
    assert!(
        dirty.contains(&(iy, before.usage_version + 1)),
        "the terminal observation waits for the drain: {dirty:?}"
    );
    assert_eq!(held, vec![py], "the walk kept the shard it closed on");
    let d = stored(state, &sy).await;
    assert_eq!(
        (d.expires_at_ms, d.deleted, d.stream_epoch.as_str()),
        (Some(expired_at), false, oy.stream_epoch.as_str()),
        "the walk closes billing only; the descriptor is untouched"
    );
    drop(engine);
    rig.shutdown().await;
}

/// The same lost op for the fork-retention flag: the walk enqueued
/// `retained_by_forks` on the clean row of a soft-deleted source its fork
/// still reads, on a shard it cold-opened, and handed the shard back before
/// the committer applied it. The walk must keep the shard until the flag is
/// on the row, once, moving no billed figure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_retention_flag_the_walk_submits_on_a_shard_it_opened_is_applied_before_the_shard_is_handed_back()
 {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let setup = rig_over(&store, 0, ShardConfig::default()).await;
    let (src, kid) = ("lone-source-r", "lone-source-r-kid");
    let sr = setup.state.deployment.raw_adapter_sref(src);
    raw_put(setup.addr, src, &[JSON], ROW).await;
    raw_put(setup.addr, kid, &[JSON, ("stream-forked-from", src)], b"").await;
    let or = stored(&setup.state, &sr).await;
    let ir = or.dynamic_segment_identity(0);
    let before = clean_open_row(&setup.state, &or, ir).await;
    let path = format!("/v1/stream/{src}");
    let (st, _, _) = hreq(setup.addr, "DELETE", &path, &[], b"").await;
    assert!(st == 204 || st == 200, "delete: {st}");
    let soft = stored(&setup.state, &sr).await;
    assert!(soft.soft_deleted && !soft.deleted, "retained, not deleted");
    let unflagged = clean_open_row(&setup.state, &or, ir).await;
    assert_eq!(
        (unflagged.retained_by_forks, unflagged.usage_version),
        (false, before.usage_version),
        "nothing flagged the row yet: only the walk can"
    );
    setup.shutdown().await;
    let rig = rig_over(&store, 1, gathering()).await;
    let state = &rig.state;

    crate::billing::tombstone_walk(state).await;
    state.shards.clear_holdoff(&shard_of(state, src));
    let engine = engine_of(state, &or, 0).await;
    let row = row_once(&engine, ir, |row| row.retained_by_forks).await;
    assert_eq!(
        (row.retained_by_forks, row.usage_version),
        (true, before.usage_version + 1),
        "the walk handed back the shard it opened before its committer \
         applied the retention flag it enqueued there"
    );
    let mut flagged = before.clone();
    flagged.usage_version += 1;
    assert_billed(&row, &flagged, "the flag moves no billed figure");
    drop(engine);
    rig.shutdown().await;
}

/// The walk closes a dead incarnation's row only while its gauge is open.
/// An idle source the walk already closed at its expiry is tombstoned later
/// by its last fork's delete: the cascade stamps the tombstone at that later
/// instant and submits no close. The next walk finds the row closed at the
/// expiry, its persisted close instant now the later stamp, and must leave
/// it exactly as it is: no second close, so no clock moved past the expiry,
/// no version bump, no dirty row for the drain to emit and no submission
/// counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_row_the_walk_closed_at_its_expiry_is_not_closed_again_at_its_later_tombstone() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let (state, addr) = http_rig_opts(mem(), prefixes(), ShardConfig::default()).await;
    let (src, kid) = ("closed-source-s", "closed-source-s-kid");
    let ss = state.deployment.raw_adapter_sref(src);
    raw_put(addr, src, &[JSON, TTL], ROW).await;
    raw_put(addr, kid, &[JSON, ("stream-forked-from", src)], b"").await;
    let os = stored(&state, &ss).await;
    let is = os.dynamic_segment_identity(0);
    let open = clean_open_row(&state, &os, is).await;
    let expired_at = billing_now_ms();
    expire(&[&state], &ss, expired_at).await;
    crate::billing::tombstone_walk(&state).await;
    let at_expiry = clean_row(&state, &os, is).await;
    let closed_at_expiry = expected_close(&open, expired_at);
    assert_billed(&at_expiry, &closed_at_expiry, "the walk closed the expiry");
    // The tombstone must stamp an instant past the closed row's clock.
    billing_clock_past(expired_at).await;
    let (st, _, _) = hreq(addr, "DELETE", &format!("/v1/stream/{kid}"), &[], b"").await;
    assert!(st == 204 || st == 200, "delete: {st}");
    let dead = stored(&state, &ss).await;
    assert_eq!(
        (
            dead.deleted,
            dead.soft_deleted,
            dead.logical_close_ms
                .is_some_and(|stamp| stamp > at_expiry.storage_accounted_through_ms),
        ),
        (true, false, true),
        "the fork's delete tombstoned the source after its row's clock: {:?}",
        dead.logical_close_ms
    );
    let encoded = |row: &Meta| serde_json::to_string(row).unwrap();
    let before = clean_row(&state, &os, is).await;
    assert_eq!(
        encoded(&before),
        encoded(&at_expiry),
        "the cascade closes nothing"
    );

    let submits = WALK_CLOSE_SUBMITS.load(Relaxed);
    crate::billing::tombstone_walk(&state).await;
    let engine = engine_of(&state, &os, 0).await;
    let row = engine.billing_meta(is).await.expect("the row");
    let dirty = engine.usage_dirty_scan().await.unwrap();
    assert_eq!(
        (
            encoded(&row),
            dirty.iter().any(|(hash, _)| *hash == is),
            WALK_CLOSE_SUBMITS.load(Relaxed) - submits,
        ),
        (encoded(&before), false, 0),
        "the walk closed a closed row again at its tombstone's later stamp"
    );
    drop(engine);
    engine_shutdown(&state).await;
}

/// The same lost close in the closure-debt pass (`replaced.rs`): it enqueued
/// the close of a replaced incarnation's open, clean row on a shard it
/// cold-opened and settled that shard at once, so the committer dropped it.
/// The debt survives to retry it, and every retry met the same hand-back.
/// The pass must keep the shard until the close is applied at the debt's
/// instant; the next pass then settles the debt and forgets it without a
/// second close.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_close_the_debt_pass_submits_on_a_shard_it_opened_is_applied_before_the_shard_is_handed_back()
 {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let setup = rig_over(&store, 0, ShardConfig::default()).await;
    let z = "lone-debt-z";
    let sz = setup.state.deployment.raw_adapter_sref(z);
    raw_put(setup.addr, z, &[JSON, TTL], ROW).await;
    let old = stored(&setup.state, &sz).await;
    let id = old.dynamic_segment_identity(0);
    let before = clean_open_row(&setup.state, &old, id).await;
    let expired_at = billing_now_ms();
    expire(&[&setup.state], &sz, expired_at).await;
    // The recreation must judge the incarnation expired, not at its expiry.
    billing_clock_past(expired_at + 99).await;
    raw_put(setup.addr, z, &[JSON], b"").await;
    let fresh = stored(&setup.state, &sz).await;
    assert_ne!(fresh.stream_epoch, old.stream_epoch, "a new incarnation");
    let unsettled = clean_open_row(&setup.state, &old, id).await;
    assert_billed(&unsettled, &before, "nothing closed the replaced row yet");
    let debt = single_debt(&setup.state, "after the recreation").await;
    assert_eq!((debt.debt.close_ms, settled(&debt)), (expired_at, vec![]));
    setup.shutdown().await;
    let rig = rig_over(&store, 1, gathering()).await;
    let state = &rig.state;

    let submits = WALK_CLOSE_SUBMITS.load(Relaxed);
    settle_replaced(state).await;
    assert!(
        WALK_CLOSE_SUBMITS.load(Relaxed) > submits,
        "the debt pass enqueued the close"
    );
    state.shards.clear_holdoff(&shard_of(state, z));
    let engine = engine_of(state, &old, 0).await;
    let row = row_once(&engine, id, gauge_closed).await;
    assert_billed(
        &row,
        &expected_close(&before, expired_at),
        "the debt pass handed back the shard it opened before its committer \
         applied the close it enqueued there",
    );
    let waiting = single_debt(state, "after the pass that closed the row").await;
    assert_eq!(
        (waiting.key.as_str(), settled(&waiting)),
        (debt.key.as_str(), vec![]),
        "the debt waits for its owner to find the row closed"
    );
    settle_replaced(state).await;
    assert!(
        closure_debts(state).await.is_empty(),
        "the next pass forgot the debt"
    );
    let after = engine.billing_meta(id).await.unwrap();
    assert_billed(&after, &row, "settlement closed the row a second time");
    drop(engine);
    rig.shutdown().await;
}

/// `name` put with a TTL on `rig`, its row open and clean, then expired now
/// with nothing observing it: (descriptor, segment-0 identity, row, expiry).
async fn expired_open_row(rig: &HttpRig, name: &str) -> (Desc, [u8; 16], Meta, i64) {
    let sref = rig.state.deployment.raw_adapter_sref(name);
    raw_put(rig.addr, name, &[JSON, TTL], ROW).await;
    let desc = stored(&rig.state, &sref).await;
    let id = desc.dynamic_segment_identity(0);
    let row = clean_open_row(&rig.state, &desc, id).await;
    let at = billing_now_ms();
    expire(&[&rig.state], &sref, at).await;
    (desc, id, row, at)
}

/// `expired_open_row`, then recreated: the expired incarnation is replaced
/// and its closure debt recorded at its expiry.
async fn replaced_open_row(rig: &HttpRig, name: &str) -> (Desc, [u8; 16], Meta, i64) {
    let (dead, id, row, at) = expired_open_row(rig, name).await;
    // The recreation must judge the incarnation expired, not at its expiry.
    billing_clock_past(at + 99).await;
    raw_put(rig.addr, name, &[JSON], b"").await;
    let fresh = stored(&rig.state, &rig.state.deployment.raw_adapter_sref(name)).await;
    assert_ne!(fresh.stream_epoch, dead.stream_epoch, "a new incarnation");
    (dead, id, row, at)
}

/// Waits until exactly `n` ops wait in `engine`'s committer queue.
async fn queued(engine: &Engine, n: usize) {
    for _ in 0..500 {
        if engine.queued_ops() == n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the committer queue never held exactly {n} ops");
}

/// Runs `pass` while `engine`'s committer is parked at its commit gate
/// behind an earlier op. Once the pass's billing op waits in the queue, the
/// ring moves `prefix` to another instance (the engine retires) and the
/// committer resumes, so the group that takes the op is refused whole: the
/// shard drops the op unapplied.
async fn refused_under(
    state: &State,
    engine: &Engine,
    prefix: &str,
    pass: impl std::future::Future<Output = ()>,
) {
    let parked = engine.test_hold_commit().await;
    engine.submit_usage_ack([0; 16], 0, vec![]);
    queued(engine, 0).await;
    let retire = async {
        queued(engine, 1).await;
        state.shards.retire(
            prefix,
            crate::shard_directory::RetirementReason::OwnershipMoved,
            |_, _| true,
        );
        drop(parked);
    };
    let both = futures_util::future::join(pass, retire);
    tokio::time::timeout(Duration::from_secs(10), both)
        .await
        .expect("the pass ended");
}

/// The lost close's exact fix (NEXT-WORK section 2): a close the shard
/// drops unapplied (its engine retired before the committer applied it) is
/// answered as a refusal, and the walk stops its page there. Before, the
/// close was dropped silently and the walk went on as if it had landed: the
/// dead gauge billed until a whole catalog pass came back to it. The ring
/// moves `y`'s shard away while `y`'s close waits in the queue: the walk
/// applies nothing after it, both rows stay as they were, and the next walk
/// replays the page and closes both, once each, at their expiries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_close_the_shard_refuses_stops_the_walk_and_the_next_walk_applies_it() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let setup = rig_over(&store, 0, ShardConfig::default()).await;
    let stems = ["refused-walk-a", "refused-walk-b", "refused-walk-c"];
    let [(y, py), (z, _), _] = names_past_discovery(&setup.state, stems);
    let (oy, iy, before_y, expired_y) = expired_open_row(&setup, &y).await;
    let (oz, iz, before_z, expired_z) = expired_open_row(&setup, &z).await;
    setup.shutdown().await;
    let rig = rig_over(&store, 1, ShardConfig::default()).await;
    let state = &rig.state;

    let engine_y = engine_of(state, &oy, 0).await;
    let submits = WALK_CLOSE_SUBMITS.load(Relaxed);
    refused_under(state, &engine_y, &py, crate::billing::tombstone_walk(state)).await;
    drop(engine_y);
    assert_eq!(
        WALK_CLOSE_SUBMITS.load(Relaxed) - submits,
        0,
        "the walk moved past a close the shard refused"
    );
    state.shards.clear_holdoff(&py);
    let (ey, ez) = (
        engine_of(state, &oy, 0).await,
        engine_of(state, &oz, 0).await,
    );
    let row_y = ey.billing_meta(iy).await.expect("y's row");
    assert_billed(&row_y, &before_y, "the refused close changed nothing");
    let row_z = ez.billing_meta(iz).await.expect("z's row");
    assert_billed(&row_z, &before_z, "the walk stopped before z");

    crate::billing::tombstone_walk(state).await;
    assert_eq!(
        WALK_CLOSE_SUBMITS.load(Relaxed) - submits,
        2,
        "the next walk replayed the page"
    );
    let row_y = ey.billing_meta(iy).await.expect("y's row");
    assert_billed(&row_y, &expected_close(&before_y, expired_y), "y, once");
    let row_z = ez.billing_meta(iz).await.expect("z's row");
    assert_billed(&row_z, &expected_close(&before_z, expired_z), "z, once");
    drop((ey, ez));
    rig.shutdown().await;
}

/// The same refusal in the closure-debt pass: the ring moves the first
/// replaced incarnation's shard away while its close waits in the queue.
/// The pass stops at that debt instead of going on to the next one, both
/// rows and both debts stay as they were; the next pass resumes at the
/// refused debt and closes both rows at their debts' instants, and the pass
/// after forgets both debts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_close_the_shard_refuses_stops_the_debt_pass_and_the_next_pass_applies_it() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let setup = rig_over(&store, 0, ShardConfig::default()).await;
    let stems = ["refused-debt-a", "refused-debt-b", "refused-debt-c"];
    let [(a, pa), (b, _), _] = names_past_discovery(&setup.state, stems);
    let (oa, ia, before_a, expired_a) = replaced_open_row(&setup, &a).await;
    let (ob, ib, before_b, expired_b) = replaced_open_row(&setup, &b).await;
    assert_eq!(closure_debts(&setup.state).await.len(), 2, "two debts");
    setup.shutdown().await;
    let rig = rig_over(&store, 1, ShardConfig::default()).await;
    let state = &rig.state;

    let engine_a = engine_of(state, &oa, 0).await;
    let submits = WALK_CLOSE_SUBMITS.load(Relaxed);
    refused_under(state, &engine_a, &pa, settle_replaced(state)).await;
    drop(engine_a);
    assert_eq!(
        WALK_CLOSE_SUBMITS.load(Relaxed) - submits,
        0,
        "the debt pass moved past a close the shard refused"
    );
    state.shards.clear_holdoff(&pa);
    let (ea, eb) = (
        engine_of(state, &oa, 0).await,
        engine_of(state, &ob, 0).await,
    );
    let row_a = ea.billing_meta(ia).await.expect("a's row");
    assert_billed(&row_a, &before_a, "the refused close changed nothing");
    let row_b = eb.billing_meta(ib).await.expect("b's row");
    assert_billed(&row_b, &before_b, "the pass stopped before b's debt");
    let waiting: Vec<Vec<u32>> = closure_debts(state).await.iter().map(settled).collect();
    assert_eq!(waiting, vec![Vec::<u32>::new(); 2], "both debts wait");

    settle_replaced(state).await;
    assert_eq!(
        WALK_CLOSE_SUBMITS.load(Relaxed) - submits,
        2,
        "the next pass resumed at the refused debt"
    );
    let row_a = ea.billing_meta(ia).await.expect("a's row");
    assert_billed(&row_a, &expected_close(&before_a, expired_a), "a, once");
    let row_b = eb.billing_meta(ib).await.expect("b's row");
    assert_billed(&row_b, &expected_close(&before_b, expired_b), "b, once");
    settle_replaced(state).await;
    assert!(closure_debts(state).await.is_empty(), "both debts settled");
    drop((ea, eb));
    rig.shutdown().await;
}
