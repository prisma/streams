//! A closed month's final that reaches `_usage` twice bills once (H6's follow-up, 2026-11-28). The
//! drain is at-least-once into the ledger: it appends a round's envelopes, then queues the round's
//! acknowledgements on each engine's committer, so a round that runs before an acknowledgement
//! lands emits the same final again, with the same deterministic event id. The customer's bill is
//! the rollup's month row, which applies a segment snapshot as absolute state: two copies of one
//! final freeze the month exactly as one does.

use super::billing_closure_debts::{ClockReset, JSON, ROW, closed_months};
use super::fixture_billing::DrainWait;
use super::fixture_http::{HttpRigOptions, http_rig_build, install_rollup, two_bit};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use crate::billing::{UsageEnvelope, UsagePayload, month_start_ms};
use std::sync::Arc;
use std::time::Duration;

type State = Arc<crate::http::AppState>;
type Addr = std::net::SocketAddr;
const DAY: i64 = 24 * 3_600_000;

fn set_clock(ms: i64) {
    crate::billing::BILLING_CLOCK_OVERRIDE.store(ms, std::sync::atomic::Ordering::Relaxed);
}

/// A raw stream `d-<n>` whose shard is not `_usage`'s, so holding its committer never holds the
/// ledger's appends; its name and its shard.
async fn apart_from_the_ledger(state: &State, addr: Addr) -> (String, String) {
    let ledger = crate::tenant::system_project().stream_ref(crate::billing::USAGE_STREAM);
    let ledger_shard = state
        .shards
        .prefix_for(&crate::crypto::RouteHash::for_stream(&ledger).0);
    for n in 0..64 {
        let name = format!("d-{n}");
        let (status, _, _) = hreq(addr, "PUT", &format!("/v1/stream/{name}"), &[JSON], b"").await;
        assert_eq!(status, 201, "{name} is created");
        let sref = state.deployment.raw_adapter_sref(&name);
        let desc = super::billing_closure_debts::stored(state, &sref).await;
        let shard = state
            .shards
            .prefix_for(&desc.resolve_segment("").shard_route);
        if shard != ledger_shard {
            return (name, shard);
        }
    }
    panic!("no stream outside the ledger's shard in 64 names");
}

/// One record appended to `name`.
async fn appended(addr: Addr, name: &str) {
    let (status, _, body) = hreq(addr, "POST", &format!("/v1/stream/{name}"), &[JSON], ROW).await;
    assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
}

/// The September finals of `name` that `_usage` holds.
async fn september_finals(state: &State, name: &str) -> Vec<serde_json::Value> {
    let key = state.billing.usage_key().expect("the rig meters usage");
    let read = crate::billing::system_read(state, crate::billing::USAGE_STREAM, &key, None);
    let (body, _) = read.await.unwrap().expect("the ledger exists");
    let envelopes: Vec<UsageEnvelope> = serde_json::from_slice(&body).unwrap();
    let final_of = |e: &UsageEnvelope| match &e.payload {
        UsagePayload::SegmentSnapshot(s)
            if s.identity.stream_name == name && s.month == "2026-09" && s.month_final =>
        {
            Some(serde_json::to_value(s).unwrap())
        }
        _ => None,
    };
    envelopes.iter().filter_map(final_of).collect()
}

/// Drain rounds until `engine` holds no final and no dirty row, then the rollup to the ledger's end.
async fn settled(state: &State, engine: &crate::shard::ShardEngine) {
    let mut wait = DrainWait::default();
    let t0 = tokio::time::Instant::now();
    while !(engine.usage_month_finals().await.unwrap().is_empty()
        && engine.usage_dirty_scan().await.unwrap().is_empty())
    {
        wait.round(state).await;
        wait.still_dirty(state, "finals and dirty rows");
        assert!(t0.elapsed() < Duration::from_secs(30), "the drain settles");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for _ in 0..50 {
        if crate::billing::rollup_step(state).await.expect("rollup") == 0 {
            return;
        }
    }
    panic!("the rollup never reached the end of the ledger");
}

/// **A final emitted twice before its acknowledgement bills once.** A stream bills one record in
/// September and appends in October, so its engine stores September's final. With that engine's
/// committer held, two drain rounds each emit the final (the first round's acknowledgement waits
/// in the held queue): `_usage` holds it twice, identical. Released, drained and rolled up, the
/// closed month's frozen totals are the final's, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_final_emitted_twice_before_its_acknowledgement_bills_once() {
    let _clock = crate::billing::billing_clock_lock().write().await;
    let _reset = ClockReset;
    let sep = month_start_ms(2026, 9);
    let options = HttpRigOptions {
        prefixes: two_bit(),
        ..Default::default()
    };
    let (state, addr) = http_rig_build(mem(), RigRuntime::first(), options)
        .await
        .parts();
    let rollup = crate::rollup::UsageRollup::open(state.data_store.clone(), "", &state.config)
        .await
        .unwrap();
    install_rollup(&state, rollup).await;
    set_clock(sep + 14 * DAY);
    let (name, shard) = apart_from_the_ledger(&state, addr).await;
    appended(addr, &name).await;
    set_clock(sep + 39 * DAY);
    appended(addr, &name).await;
    let engine = state
        .shards
        .open(&shard)
        .expect("the stream's shard is open");
    let finals = engine.usage_month_finals().await.unwrap();
    let [(_, september)] = finals.as_slice() else {
        panic!("one final: {finals:?}");
    };
    let held = engine.test_hold_commit().await;
    let rounds = (
        crate::billing::drain_once(&state).await.expect("drain"),
        crate::billing::drain_once(&state).await.expect("drain"),
    );
    assert!(rounds.0 > 0 && rounds.1 > 0, "both rounds emit: {rounds:?}");
    let twice = september_finals(&state, &name).await;
    let once = serde_json::to_value(september).unwrap();
    assert_eq!(
        twice,
        vec![once.clone(), once],
        "`_usage` holds the final twice before its acknowledgement"
    );
    drop(held);
    settled(&state, &engine).await;
    let grace = state.config.billing.month_close_grace_ms;
    let closed = closed_months(&state, month_start_ms(2026, 10) + grace + DAY).await;
    assert!(
        closed.contains(&"2026-09".to_string()),
        "September closes: {closed:?}"
    );
    let rollup = state.rollup.get().expect("the rig's rollup");
    let row = rollup
        .month_row("2026-09", "proj-test", &september.identity.stream_id)
        .await
        .unwrap()
        .expect("September's row");
    let frozen = row.frozen.expect("a finalized month");
    assert_eq!(
        (
            frozen.ingest_records,
            frozen.ingest_bytes,
            frozen.storage_byte_ms.as_str()
        ),
        (
            september.ingest_records_month,
            september.ingest_payload_bytes_month,
            september.storage_byte_ms_month.as_str()
        ),
        "September bills the final once"
    );
    assert!(
        row.corrections.is_empty(),
        "no correction: {:?}",
        row.corrections
    );
}
