#![cfg(test)]
//! The merge's pause runs its two sources' flush-then-checkpoint at once
//! (GATE-DECISION-s22-join-2026-11-20 Addendum 115 (a)): the step returns only once neither source
//! has a checkpoint in flight, so no barrier resumes while one may still land; and a lone
//! checkpoint of either source is recovered alike. Its rig is `merge_k`'s.

use super::fixture_http::{engine_shutdown, http_rig_two_bit};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use super::merge_k::{append_to, halves_of_00, rig_over, split_00};
use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// How long the test waits for what it waits on: a merge that never parks, a hold never engaged.
const BOUND: Duration = Duration::from_secs(20);

/// The log at `path`'s checkpoints named `name`.
async fn checkpoints(store: &Arc<dyn object_store::ObjectStore>, path: &str, name: &str) -> usize {
    let admin = slatedb::admin::AdminBuilder::new(path, store.clone()).build();
    admin.list_checkpoints(Some(name)).await.unwrap().len()
}

/// **A failed checkpoint of one source does not return the pause while the other's is in
/// flight.** The merge of `000` and `001` stops at its park; there the test fences `001`'s log
/// (a new writer opens it, so its flush or checkpoint fails at once) and holds `000`'s checkpoint
/// CAS (its manifest PUT). Let go, the pause does not return, and `000`'s barrier does not resume
/// (its gate stays parked or, past the park's hold, splitting), until the CAS is released; then the
/// merge rolls back, with `000`'s checkpoint landed before it returned. A step that drops the other future on the
/// first error (`try_join`) returns at once, with the CAS still parked, and fails here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_failed_checkpoint_waits_for_the_other_sources_checkpoint_in_flight() {
    let inner = mem();
    let faults = FaultStore::uniform(inner, 0x0115, FaultPlan::CLEAN);
    let store: Arc<dyn object_store::ObjectStore> = faults.clone();
    let rigged = http_rig_two_bit(store.clone(), None, RigRuntime::first()).await;
    let rig = rig_over(store.clone(), rigged).await;
    split_00(&rig.state, &rig.parent).await;
    let halves = halves_of_00(&rig.state).await;
    let (left_log, right_log) = (halves[0].log_path(), halves[1].log_path());
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    halves[0]
        .gc_state()
        .gate
        .pause_at_park(crate::topology::gate::PausePoint { reached, go });
    let clock = rig.state.runtime.clock.clone();
    let mut merge = Box::pin(crate::topology::merge::merge(
        &rig.state.shards,
        [&halves[0], &halves[1]],
        "op-j",
        "inst-a",
        &*clock,
    ));
    let parked_at = tokio::time::timeout(BOUND, &mut merge);
    let parked_at = async {
        tokio::select! {
            done = parked_at => panic!("the merge ended before its park: {:?}", done.map(|r| r.err())),
            reached = reached_rx => reached.expect("the merge paused at its park"),
        }
    };
    parked_at.await;
    // `001` fenced: a new writer opens its log.
    let fencer = crate::keyspace::db_builder(right_log.as_str(), store.clone())
        .build()
        .await
        .expect("a second writer opens 001's log");
    let manifest = format!("{left_log}/manifest/");
    let held = faults.hold_class_under(StoreOp::Put, ObjClass::Manifest, &manifest, 1);
    assert!(go_tx.send(()).is_ok(), "the merge waits for go");
    let engaged = tokio::time::Instant::now();
    loop {
        tokio::select! {
            done = &mut merge => panic!(
                "the pause returned with 000's checkpoint not yet parked: {:?}",
                done.err()
            ),
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        if held.load(Ordering::SeqCst) > 0 {
            break;
        }
        assert!(engaged.elapsed() < BOUND, "000's checkpoint CAS is parked");
    }
    // 001's checkpoint has failed by now (fenced); 000's is parked. Two seconds: no return, and
    // 000's barrier not resumed: its park held, or (past the park's 2 s hold) its engine still
    // answering `shard_splitting`, which only the barrier's resume clears.
    assert!(
        tokio::time::timeout(Duration::from_secs(2), &mut merge)
            .await
            .is_err(),
        "the pause returned while 000's checkpoint was in flight"
    );
    let gate = &halves[0].gc_state().gate;
    assert!(
        gate.parked() || gate.splitting(),
        "000's barrier resumed while its checkpoint was in flight"
    );
    assert_eq!(
        checkpoints(&store, &left_log, "topo-op-j").await,
        0,
        "000's CAS is held"
    );
    faults.release_hold();
    let refused = tokio::time::timeout(BOUND, &mut merge)
        .await
        .expect("the merge ends once the CAS lands")
        .err()
        .expect("a fenced source rolls the merge back");
    assert!(
        matches!(refused, crate::topology::merge::Refused::RolledBack(_)),
        "{refused:?}"
    );
    assert_eq!(
        checkpoints(&store, &left_log, "topo-op-j").await,
        1,
        "000's checkpoint landed before the pause returned"
    );
    fencer.close().await.expect("the second writer closes");
    engine_shutdown(&rig.state).await;
}

/// What a lapsed merge whose actor stopped with only source `side` checkpointed ends as: the
/// intent's state and lease epoch, and each source's `topo-op-lone` checkpoints after.
async fn lone_checkpoint_recovered(
    side: usize,
) -> (crate::topology::intent::State, u64, [usize; 2]) {
    use crate::topology::intent::{self, Intent, State};
    let store = mem();
    let rigged = http_rig_two_bit(store.clone(), None, RigRuntime::first()).await;
    let rig = rig_over(store.clone(), rigged).await;
    let version = split_00(&rig.state, &rig.parent).await;
    let halves = halves_of_00(&rig.state).await;
    let snapshot = rig.state.shards.prefixes();
    let homes = [snapshot.shards.leaves["000"], snapshot.shards.leaves["001"]];
    let merged_home = snapshot.shards.next_home;
    let logs = [halves[0].log_path(), halves[1].log_path()];
    let options = slatedb::config::CheckpointOptions {
        lifetime: Some(Duration::from_secs(3600)),
        source: None,
        name: Some("topo-op-lone".to_string()),
    };
    halves[side]
        .db
        .create_checkpoint(slatedb::config::CheckpointScope::All, &options)
        .await
        .expect("the lone checkpoint");
    drop(halves);
    engine_shutdown(&rig.state).await;
    let merge = Intent {
        kind: "merge".to_string(),
        op_id: "op-lone".to_string(),
        sources: vec![("000".to_string(), homes[0]), ("001".to_string(), homes[1])],
        children: vec![merged_home],
        version_seen: version,
        state: State::Preparing,
        lease_owner: "inst-elsewhere".to_string(),
        lease_epoch: 1,
        lease_until_ms: 0,
        started_ms: 0,
        outcome: None,
    };
    intent::create(&*store, &merge).await.unwrap();
    let t0 = tokio::time::Instant::now();
    while append_to(rig.addr, &rig.low, 9).await.0 != 204 {
        assert!(
            t0.elapsed() < Duration::from_secs(40),
            "served once recovered"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let ended = intent::read(&*store).await.unwrap().unwrap().intent;
    let left = [
        checkpoints(&store, &logs[0], "topo-op-lone").await,
        checkpoints(&store, &logs[1], "topo-op-lone").await,
    ];
    engine_shutdown(&rig.state).await;
    (ended.state, ended.lease_epoch, left)
}

/// **A lone checkpoint is recovered alike on either source.** A merge's actor that stopped with
/// only `001` checkpointed (the joined pause makes that reachable) is rolled back by a source's
/// opener exactly as one with only `000` checkpointed: claimed (epoch 2), `RolledBack`, and the
/// lone checkpoint deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_lone_checkpoint_of_either_source_is_rolled_back_alike() {
    let left_only = lone_checkpoint_recovered(0).await;
    let right_only = lone_checkpoint_recovered(1).await;
    assert_eq!(
        left_only,
        (crate::topology::intent::State::RolledBack, 2, [0, 0]),
        "only 000 checkpointed"
    );
    assert_eq!(right_only, left_only, "only 001 checkpointed, as only 000");
}
