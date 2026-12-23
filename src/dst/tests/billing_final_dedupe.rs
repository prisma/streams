//! A closed month's final that reaches `_usage` twice bills once. The drain is at-least-once into
//! the ledger: what the ledger took of a log is kept in the instance's memory, so an instance that
//! starts sends each log's row, and the months it closed last, once more, with the same
//! deterministic event ids. The customer's bill is the rollup's month row, which applies a
//! snapshot as absolute state: two copies of one final freeze the month exactly as one does.

use super::billing_closure_debts::{JSON, ROW, engine_of, stored};
use super::fixture_billing::{ClockReset, closed_months, drain_log, roll_up, set_clock};
use super::fixture_http::{engine_shutdown, http_rig_at, install_rollup};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use crate::billing::{ShardProjectSnapshot, UsageEnvelope, UsagePayload, month_start_ms};
use std::sync::Arc;

const DAY: i64 = 24 * 3_600_000;

/// The September finals that `_usage` holds.
async fn september_finals(state: &Arc<crate::http::AppState>) -> Vec<ShardProjectSnapshot> {
    let key = state.billing.usage_key().expect("the rig meters usage");
    let read = crate::billing::system_read(state, crate::billing::USAGE_STREAM, &key, None);
    let (body, _) = read.await.unwrap().expect("the ledger exists");
    let envelopes: Vec<UsageEnvelope> = serde_json::from_slice(&body).unwrap();
    let finals = envelopes.into_iter().filter_map(|e| match e.payload {
        UsagePayload::ShardProject(s) if s.month == "2026-09" && s.month_final => Some(s),
        _ => None,
    });
    finals.collect()
}

/// **A final sent again by the next instance bills once.** A stream bills one record in September
/// and appends in October, so its row holds September's final, and the drain sends it. A fresh
/// process drains the log again: `_usage` holds the final twice, identical. Rolled up, the closed
/// month's frozen totals are the final's, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_final_emitted_twice_bills_once() {
    let _clock = crate::billing::billing_clock_lock().write().await;
    let _reset = ClockReset;
    let sep = month_start_ms(2026, 9);
    let store = mem();
    let (state, addr) = http_rig_at(store.clone(), RigRuntime::first()).await;
    let sref = state.deployment.raw_adapter_sref("twice");
    set_clock(sep + 14 * DAY);
    let path = "/v1/stream/twice";
    assert_eq!(hreq(addr, "PUT", path, &[JSON], ROW).await.0, 201);
    set_clock(sep + 39 * DAY);
    assert_eq!(hreq(addr, "POST", path, &[JSON], ROW).await.0, 204);
    let desc = stored(&state, &sref).await;
    drain_log(&state, &engine_of(&state, &desc, 0).await).await;
    engine_shutdown(&state).await;

    let (state, _) = http_rig_at(store, RigRuntime::incarnation(1)).await;
    drain_log(&state, &engine_of(&state, &desc, 0).await).await;
    let finals = september_finals(&state).await;
    let [september, again] = finals.as_slice() else {
        panic!("`_usage` holds the final twice: {finals:?}");
    };
    assert_eq!(again, september, "the same figures, the same version");
    let rollup = crate::rollup::UsageRollup::open(state.data_store.clone(), "", &state.config);
    install_rollup(&state, rollup.await.unwrap()).await;
    roll_up(&state).await;
    let grace = state.config.billing.month_close_grace_ms;
    let closed = closed_months(&state, month_start_ms(2026, 10) + grace + DAY).await;
    assert_eq!(closed, ["2026-09"]);
    let rollup = state.rollup.get().expect("the rig's rollup");
    let row = rollup.month_row("2026-09", "proj-test").await.unwrap();
    let row = row.expect("September's row");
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
    assert!(row.corrections.is_empty(), "{:?}", row.corrections);
    engine_shutdown(&state).await;
}
