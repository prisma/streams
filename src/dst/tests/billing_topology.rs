#![cfg(test)]
//! A container's usage across a split and a merge (layout 10, edge change #315): each source's
//! rows are closed at the operation's instant and handed to one child, and every child counts its
//! own streams from then. No byte is owned twice or by nobody, and no record is billed twice, over
//! the whole chain: parent, two children, merged leaf.

use super::billing_closure_debts::{engine_of, stored};
use super::fixture_billing::{
    ClockReset, container_usage, owned_bytes, project_row, set_clock, settle_usage, stream_owned,
};
use super::fixture_http::{engine_shutdown, install_rollup};
use super::fixture_split::append;
use super::merge_k::{Rig, halves_of_00, rig};
use crate::billing::{UsageEnvelope, UsagePayload};
use std::collections::BTreeMap;
use std::sync::Arc;

type State = Arc<crate::http::AppState>;
type Engine = Arc<crate::shard::ShardEngine>;

const PROJECT: &str = "proj-test";
const DAY: i64 = 86_400_000;

async fn with_rollup(state: &State) {
    let rollup = crate::rollup::UsageRollup::open(state.data_store.clone(), "", &state.config);
    install_rollup(state, rollup.await.unwrap()).await;
}

async fn split(state: &State, parent: &Engine) -> [Engine; 2] {
    let clock = state.runtime.clock.clone();
    let split = crate::topology::split::split(&state.shards, parent, "op-s", "inst-a", &*clock);
    split.await.expect("the split publishes");
    halves_of_00(state).await
}

async fn merge(state: &State, [low, high]: [&Engine; 2]) -> Engine {
    let clock = state.runtime.clock.clone();
    let sources = [low, high];
    let merge =
        crate::topology::merge::merge(&state.shards, sources, "op-m", "inst-a", &*clock).await;
    let (_, _, merged) = merge.expect("the merge publishes").merged;
    merged.expect("the merged leaf opened")
}

/// What `name`'s stream owns, by its tail.
async fn owned_by(state: &State, name: &str) -> i64 {
    let sref = state.deployment.raw_adapter_sref(name);
    i64::try_from(stream_owned(state, &sref).await).unwrap()
}

/// `engine`'s log holds its own row alone, which owns `owned`: nothing handed over is left, and
/// its streams are counted.
async fn assert_settled(engine: &Engine, owned: i64) {
    let rows = crate::shard::stored_usage(&engine.db).await;
    assert_eq!(rows.len(), 1, "{}: {rows:?}", engine.prefix);
    let row = project_row(engine, PROJECT).await.expect("its own row");
    assert_eq!(row.owned_bytes(), owned, "{}", engine.prefix);
}

/// **A split and a merge leave a container's stored bytes and its bill as they were.** The leaf
/// `00` holds a stream in each half, and the ledger has not seen its rows when it splits: the
/// children bill the parent's records once, each owns its own stream's bytes, and the two sum to
/// the parent's. Merged back, the leaf owns both, and one more record bills one more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_and_a_merge_leave_a_containers_stored_bytes_as_they_were() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = rig().await;
    let (state, addr) = (&rig.state, rig.addr);
    with_rollup(state).await;
    let owned = owned_bytes(state, PROJECT).await;
    let each = [
        owned_by(state, &rig.low).await,
        owned_by(state, &rig.high).await,
    ];
    assert_eq!(each[0] + each[1], owned, "the parent owns both streams'");

    let children = split(state, &rig.parent).await;
    settle_usage(state).await;
    for (child, owned) in children.iter().zip(each) {
        assert_settled(child, owned).await;
    }
    let billed = container_usage(addr, PROJECT).await;
    assert_eq!(billed["ingestRecords"], 4, "{billed}");
    assert_eq!(billed["ownedStoredBytesNow"], owned, "{billed}");
    let bytes = billed["ingestPayloadBytes"].as_u64().unwrap();

    let merged = merge(state, [&children[0], &children[1]]).await;
    settle_usage(state).await;
    assert_settled(&merged, owned).await;
    assert_eq!(append(addr, &rig.low, 5).await.0, 204);
    settle_usage(state).await;
    let billed = container_usage(addr, PROJECT).await;
    assert_eq!(billed["ingestRecords"], 5, "{billed}");
    assert_eq!(billed["ingestPayloadBytes"], bytes / 4 * 5, "{billed}");
    let grown = owned_bytes(state, PROJECT).await;
    assert!(grown > owned);
    assert_eq!(billed["ownedStoredBytesNow"], grown, "{billed}");
    engine_shutdown(state).await;
}

/// The storage byte-milliseconds `_usage` holds of each log's row, by its newest snapshot.
async fn storage_by_log(state: &State) -> BTreeMap<u32, i64> {
    let key = state.billing.usage_key().expect("the rig meters usage");
    let read = crate::billing::system_read(state, crate::billing::USAGE_STREAM, &key, None);
    let (body, _) = read.await.unwrap().expect("the ledger exists");
    let envelopes: Vec<UsageEnvelope> = serde_json::from_slice(&body).unwrap();
    let mut newest: BTreeMap<u32, (u64, i64)> = BTreeMap::new();
    for envelope in envelopes {
        let UsagePayload::ShardProject(s) = envelope.payload else {
            continue;
        };
        let storage = s.storage_byte_ms_month.parse().unwrap();
        let held = newest.entry(s.shard_home).or_default();
        *held = (*held).max((s.usage_version, storage));
    }
    newest.into_iter().map(|(home, s)| (home, s.1)).collect()
}

/// **Storage accrues once through a split, to the millisecond, however late its children are
/// counted.** The leaf's streams are written on June 2 and it splits on June 4, unseen by the
/// ledger; the children are counted on June 5, and each stream is written again on June 9: the
/// parent's row bills two days, the children's five, of the same bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn storage_accrues_once_through_a_split_whose_children_are_counted_late() {
    let _clock = crate::billing::billing_clock_lock().write().await;
    let _reset = ClockReset;
    let june = crate::billing::month_start_ms(2026, 6);
    set_clock(june + DAY);
    let rig: Rig = rig().await;
    let (state, addr) = (&rig.state, rig.addr);
    let owned = owned_bytes(state, PROJECT).await;
    let each = [
        owned_by(state, &rig.low).await,
        owned_by(state, &rig.high).await,
    ];
    let parent = rig.parent.home();
    set_clock(june + 3 * DAY);
    let children = split(state, &rig.parent).await;
    set_clock(june + 4 * DAY);
    settle_usage(state).await;
    set_clock(june + 8 * DAY);
    for name in [&rig.low, &rig.high] {
        assert_eq!(append(addr, name, 9).await.0, 204);
    }
    settle_usage(state).await;
    let want = BTreeMap::from([
        (parent, 2 * DAY * owned),
        (children[0].home(), 5 * DAY * each[0]),
        (children[1].home(), 5 * DAY * each[1]),
    ]);
    let mut got = storage_by_log(state).await;
    got.retain(|home, _| want.contains_key(home));
    assert_eq!(got, want);
    let sref = state.deployment.raw_adapter_sref(&rig.low);
    let desc = stored(state, &sref).await;
    assert_eq!(engine_of(state, &desc, 0).await.home(), children[0].home());
    engine_shutdown(state).await;
}

/// Merging two freshly split children before any drain counted them still
/// counts both sources before handover so no bytes or records are lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_merge_of_uncounted_split_children_counts_them_before_handover() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = rig().await;
    let (state, addr) = (&rig.state, rig.addr);
    with_rollup(state).await;
    let owned = owned_bytes(state, PROJECT).await;

    let children = split(state, &rig.parent).await;
    // Merge immediately without settling/counting `children` first: `merge`
    // must invoke `topology::usage::count` on each uncounted source.
    let merged = merge(state, [&children[0], &children[1]]).await;
    settle_usage(state).await;
    assert_settled(&merged, owned).await;
    let billed = container_usage(addr, PROJECT).await;
    assert_eq!(billed["ingestRecords"], 4, "{billed}");
    assert_eq!(billed["ownedStoredBytesNow"], owned, "{billed}");
    engine_shutdown(state).await;
}
