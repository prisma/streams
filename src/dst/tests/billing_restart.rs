//! Layout 10: what the ledger took of a log's usage is kept in the instance's memory, never
//! written back to the log, so a fresh process sends each project's row once more. The rollup
//! keeps the greatest version it was sent, so the totals stay exact across a restart and the
//! writes after it.
#![cfg(test)]
use super::fixture_billing::{container_usage, project_row, roll_up, settle_usage};
use super::fixture_http::{engine_shutdown, http_rig_at, install_rollup};
use super::fixture_requests::{create_json_stream, post_record};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use std::sync::Arc;

const RECORD: &[u8] = br#"{"n":1,"pad":"aaaaaaaaaa"}"#; // 26 B

/// (payload bytes, records) of the project's answer.
async fn ingested(addr: std::net::SocketAddr) -> (u64, u64) {
    let answer = container_usage(addr, "proj-test").await;
    let of = |field: &str| answer[field].as_u64().unwrap();
    (of("ingestPayloadBytes"), of("ingestRecords"))
}

async fn with_rollup(state: &Arc<crate::http::AppState>) {
    let rollup = crate::rollup::UsageRollup::open(state.data_store.clone(), "", &state.config);
    install_rollup(state, rollup.await.unwrap()).await;
}

/// Two streams, drained and rolled up, then one more write the ledger never
/// sees before the process stops. A drain writes nothing to the log: its row
/// is as the append left it. A restart over the same store sends the logs'
/// rows again, which bills exactly the one write more, and a write after the
/// restart adds exactly its bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_restart_sends_each_row_again_and_the_rollup_bills_it_once() {
    let _xr = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let (state, addr) = http_rig_at(store.clone(), RigRuntime::first()).await;
    with_rollup(&state).await;
    for (name, appends) in [("rs-a", 2), ("rs-b", 1)] {
        create_json_stream(addr, name).await;
        for _ in 0..appends {
            post_record(addr, name, None, RECORD).await;
        }
    }
    let mut rows = Vec::new();
    for engine in state.shards.engines() {
        rows.push((engine.clone(), project_row(&engine, "proj-test").await));
    }
    settle_usage(&state).await;
    assert_eq!(ingested(addr).await, (3 * 26, 3));
    for (engine, row) in rows.drain(..) {
        assert_eq!(project_row(&engine, "proj-test").await, row, "written back");
    }
    assert_eq!(crate::billing::drain_once(&state).await.unwrap(), 0);
    post_record(addr, "rs-b", None, RECORD).await;
    engine_shutdown(&state).await;
    state.rollup.get().unwrap().db.close().await.unwrap();

    let (state, addr) = http_rig_at(store, RigRuntime::incarnation(1)).await;
    with_rollup(&state).await;
    assert_eq!(ingested(addr).await, (3 * 26, 3), "as the ledger had it");
    // Opens both logs.
    for name in ["rs-a", "rs-b"] {
        let sref = state.deployment.raw_adapter_sref(name);
        let desc = super::billing_closure_debts::stored(&state, &sref).await;
        super::billing_closure_debts::engine_of(&state, &desc, 0).await;
    }
    settle_usage(&state).await;
    assert_eq!(ingested(addr).await, (4 * 26, 4));
    post_record(addr, "rs-a", None, RECORD).await;
    settle_usage(&state).await;
    assert_eq!(ingested(addr).await, (5 * 26, 5));
    assert_eq!(roll_up(&state).await, 0);
    engine_shutdown(&state).await;
}
