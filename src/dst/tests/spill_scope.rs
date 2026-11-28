//! The sealed-read caches' scope is the process's data store, not the engine
//! (GATE-DECISION-s22-join-2026-11-20 Addenda 79, 80): a split's children, a merge's product and a
//! shard reopened by the same instance read the objects the process already holds without a GET;
//! two members on one store keep apart; a rolled-back split's homes are never allocated again.
//! Every count is of `hseg/` GETs at the rig's own store (parallel tests share the caches'
//! process-wide counters), and each scenario first proves the parent warm (a second read on it
//! costs none) and ends with no cache fill having met different bytes.

use super::fixture_requests::hreq;
use super::fixture_split::{Cell, cell_over, records};
use super::fixture_storage::mem;
use crate::dst::StoreOp;
use crate::dst::trace_store::{TraceEventKind, TraceStore};
use std::sync::Arc;
use std::time::Duration;

/// The last event the trace holds: the mark a later count starts after.
fn mark(trace: &TraceStore) -> u64 {
    trace.events().last().map_or(0, |event| event.seq)
}

/// The `hseg/` GETs the rig's store took after `after`, and the distinct objects they read.
fn hseg_gets(trace: &TraceStore, after: u64) -> (usize, usize) {
    let gets: Vec<String> = trace
        .events()
        .into_iter()
        .filter(|e| e.seq > after && e.kind == TraceEventKind::Operation && e.op == StoreOp::Get)
        .filter(|e| e.path.contains("/hseg/"))
        .map(|e| e.path)
        .collect();
    let objects: std::collections::BTreeSet<&String> = gets.iter().collect();
    (gets.len(), objects.len())
}

/// No fill of either sealed-read cache met different bytes under a key it held (Addendum 80).
fn no_conflicts() {
    let conflicts = (
        crate::spill::cache::index_cache().conflicts(),
        crate::spill::cache::chunk_cache().conflicts(),
    );
    assert_eq!(
        conflicts,
        (0, 0),
        "a cache fill met different bytes: (index, chunk)"
    );
}

/// Both streams read from their start.
async fn read_both(cell: &Cell) {
    records(cell.addr, &cell.low).await;
    records(cell.addr, &cell.high).await;
}

/// A cell over a traced store whose two streams are sealed into `00`'s objects and read once, so
/// its parent is warm: a second read costs no `hseg/` GET (the control: else nothing is proved).
async fn warm_cell() -> (Cell, Arc<TraceStore>) {
    let trace = TraceStore::verbatim(mem());
    let cell = cell_over(trace.clone()).await;
    cell.parent.seal_requested().await.expect("seal");
    let first = mark(&trace);
    read_both(&cell).await;
    let (gets, objects) = hseg_gets(&trace, first);
    assert!(
        gets > 0,
        "the first reads read the sealed objects: {gets} GETs"
    );
    let second = mark(&trace);
    read_both(&cell).await;
    let (again, _) = hseg_gets(&trace, second);
    assert_eq!(
        again, 0,
        "the parent is warm: its second read of {objects} object(s)"
    );
    (cell, trace)
}

/// **A split's children read the objects their parent held without a GET** (the pin, Addendum 79
/// §2): the parent warm, then the split, then each stream read once through its child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_childs_first_reads_find_the_parents_cached_objects() {
    let (cell, trace) = warm_cell().await;
    let clock = cell.state.runtime.clock.clone();
    crate::topology::split::split(&cell.state.shards, &cell.parent, "op-w", "inst-a", &*clock)
        .await
        .expect("the split publishes");
    let after = mark(&trace);
    read_both(&cell).await;
    let (gets, objects) = hseg_gets(&trace, after);
    assert_eq!(
        gets, 0,
        "the children's first reads cost {gets} hseg/ GETs of {objects} object(s) the parent held"
    );
    no_conflicts();
}

/// **A merge's product reads its sources' objects without a GET** (Addendum 79 §2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_merges_product_reads_its_sources_objects_without_a_get() {
    let (cell, trace) = warm_cell().await;
    let clock = cell.state.runtime.clock.clone();
    crate::topology::split::split(&cell.state.shards, &cell.parent, "op-w", "inst-a", &*clock)
        .await
        .expect("the split publishes");
    let children = super::merge_k::halves_of_00(&cell.state).await;
    read_both(&cell).await;
    crate::topology::merge::merge(
        &cell.state.shards,
        [&children[0], &children[1]],
        "op-m",
        "inst-a",
        &*clock,
    )
    .await
    .expect("the merge publishes");
    let after = mark(&trace);
    read_both(&cell).await;
    let (gets, objects) = hseg_gets(&trace, after);
    assert_eq!(
        gets, 0,
        "the product's reads cost {gets} hseg/ GETs of {objects} object(s)"
    );
    no_conflicts();
}

/// **A shard reopened by the same instance reads its old objects without a GET** (Addendum 80 §3):
/// within one process a reopened engine trusts the cached sealed bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_shard_reopened_in_the_same_process_reads_its_objects_without_a_get() {
    let (cell, trace) = warm_cell().await;
    let reason = crate::shard_directory::RetirementReason::FleetEviction;
    let _ = cell.state.shards.retire("00", reason, |_, _| true);
    assert_eq!(
        cell.parent.await_terminated(Duration::from_secs(10)).await,
        Ok(())
    );
    let t0 = std::time::Instant::now();
    loop {
        let opened = cell
            .state
            .shards
            .open_or_wait("00", Duration::from_secs(5))
            .await;
        if matches!(opened, crate::sharddir::OpenOutcome::Ready(_)) {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(30), "00 reopens");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let after = mark(&trace);
    read_both(&cell).await;
    let (gets, objects) = hseg_gets(&trace, after);
    assert_eq!(
        gets, 0,
        "the reopened engine's reads cost {gets} hseg/ GETs of {objects} object(s)"
    );
    no_conflicts();
}

/// **A rolled-back split's homes are never allocated again** (the write-once obligation, Addendum
/// 80): the reservation is its own CAS and the rollback leaves it, so the next split's children are
/// born at fresh homes and no object path of the first's could be named twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_rolled_back_splits_homes_are_not_allocated_again() {
    let store = mem();
    let cell = cell_over(store.clone()).await;
    let home = cell.state.shards.prefixes().shards.next_home;
    let path = crate::topology::model::born_home_path("000", home);
    let junk = format!("{path}/manifest/00000000000000000001.manifest");
    object_store::ObjectStoreExt::put(&*store, &junk.as_str().into(), b"junk".to_vec().into())
        .await
        .unwrap();
    let clock = cell.state.runtime.clock.clone();
    let refused =
        crate::topology::split::split(&cell.state.shards, &cell.parent, "op-r", "inst-a", &*clock)
            .await;
    assert!(refused.is_err(), "the split rolls back");
    let (stored, _) = crate::topology::store::read(&*store).await.unwrap();
    assert_eq!(
        stored.shards.next_home,
        home + 2,
        "the rollback keeps the reservation"
    );
    let parent = super::merge_k::opened(&cell.state, "00").await;
    let published =
        crate::topology::split::split(&cell.state.shards, &parent, "op-s", "inst-a", &*clock)
            .await
            .expect("the next split publishes");
    let homes: Vec<u32> = published
        .children
        .iter()
        .map(|(_, home, _)| *home)
        .collect();
    assert_eq!(
        homes,
        [home + 2, home + 3],
        "fresh homes past the rolled-back ones"
    );
}

/// **Two members on one store keep apart** (Addendum 79 §1): the scope is a process's store, so a
/// member opening a shard another member had read reads its objects with a GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn two_members_on_one_store_do_not_share_a_scope() {
    use super::fixture_runtime::RigRuntime;
    use super::fleet_handoff_cases::{member, stop, stream_in_00};
    let trace = TraceStore::verbatim(mem());
    let (data, fleet): (Arc<dyn object_store::ObjectStore>, _) = (trace.clone(), mem());
    let rig = member(&data, fleet.clone(), "streams-1", RigRuntime::first(), true).await;
    let name = stream_in_00(&rig).await;
    let path = format!("/v1/stream/{name}");
    for n in 0..4u32 {
        let body = format!(r#"[{{"n":{n}}}]"#);
        let (status, _, _) = hreq(
            rig.addr,
            "POST",
            &path,
            &[super::billing_closure_debts::JSON],
            body.as_bytes(),
        )
        .await;
        assert_eq!(status, 204);
    }
    let giver = rig.state.shards.open("00").expect("00 is open");
    giver.seal_requested().await.expect("seal");
    let path = format!("/v1/stream/{name}");
    let read = |addr| {
        let path = path.clone();
        async move { hreq(addr, "GET", &path, &[], b"").await.0 }
    };
    assert_eq!(read(rig.addr).await, 200);
    let warm = mark(&trace);
    assert_eq!(read(rig.addr).await, 200);
    assert_eq!(hseg_gets(&trace, warm).0, 0, "streams-1 is warm");
    let moved = crate::fleet::handoff::hand_off(
        &rig.state.fleet,
        "00",
        crate::fleet::handoff::Change::To("streams-2".to_string()),
        false,
    )
    .await;
    assert_eq!(moved, crate::fleet::handoff::Outcome::Moved);
    drop(giver);
    stop(rig).await;
    let target = member(&data, fleet, "streams-2", RigRuntime::incarnation(1), false).await;
    target
        .state
        .ownership
        .set_view(vec!["streams-2".to_string()], Default::default());
    let opened = target
        .state
        .shards
        .open_or_wait("00", Duration::from_secs(5))
        .await;
    assert!(
        matches!(opened, crate::sharddir::OpenOutcome::Ready(_)),
        "streams-2 opens 00"
    );
    let after = mark(&trace);
    assert_eq!(read(target.addr).await, 200);
    let (gets, _) = hseg_gets(&trace, after);
    assert!(
        gets > 0,
        "streams-2's first read of streams-1's objects is a GET"
    );
    no_conflicts();
    stop(target).await;
}
