#![cfg(test)]
//! What a watched segment shows a consumer while its handle comes and goes.
use std::sync::Arc;
use std::time::Duration;

use super::{Look, View, Watched};
use crate::queue::{ConsumerConfig, ConsumerState, QueueOp};
use crate::shard::{ShardConfig, ShardEngine, ShardMaintenance};

const SEGMENT: [u8; 16] = [7; 16];

async fn engine() -> Arc<ShardEngine> {
    let store = Arc::new(object_store::memory::InMemory::new());
    let db = crate::keyspace::db_builder("pull-wait-tests", store.clone())
        .build()
        .await
        .unwrap();
    let (cfg, ledger) = (ShardConfig::default(), ShardMaintenance::default());
    let prefix = "pull-wait-tests".into();
    ShardEngine::start(prefix, Arc::new(db), store, cfg, None, ledger)
}

/// Evict the segment's handle, which nothing holds.
async fn evict(engine: &ShardEngine) {
    tokio::time::sleep(Duration::from_millis(3)).await;
    engine.evict_idle_handles(Duration::from_millis(1), 0);
    assert!(engine.resident_handle(&SEGMENT).is_none(), "evicted");
}

/// Watch the segment with consumer `c` loaded at cursor 5.
async fn watched(engine: &Arc<ShardEngine>) -> Watched {
    let handle = engine.stream_handle(SEGMENT).await.unwrap();
    let at_five = ConsumerState {
        cursor: 5,
        ..Default::default()
    };
    let mut state = handle.state.lock().unwrap();
    state.queue.loaded = true;
    state.queue.consumers.insert("c".into(), at_five);
    drop(state);
    Watched::of(engine.clone(), &handle, "c")
}

fn shown(watched: &Watched) -> Option<(bool, u64)> {
    watched.look("c").map(|look| (look.loaded, look.cursor))
}

/// **What a segment showed stands while nothing commits to it**: with its
/// handle evicted, and with the handle a reader loaded again, which holds no
/// queue state. What it showed is all a waiting group has to know it is
/// drained: without it, it would walk.
#[tokio::test(crate = "crate::test_rt")]
async fn what_an_evicted_segment_showed_stands() {
    let engine = engine().await;
    let watched = watched(&engine).await;
    assert_eq!(shown(&watched), Some((true, 5)));
    evict(&engine).await;
    assert_eq!(shown(&watched), Some((true, 5)), "evicted");
    drop(engine.stream_handle(SEGMENT).await.unwrap());
    assert_eq!(shown(&watched), Some((true, 5)), "loaded by a reader");
    engine.begin_close();
}

/// Commit a consumer record to the segment, and wait until its watch wakes.
async fn commit(engine: &ShardEngine, watched: &Watched, consumer: &str) {
    let woken = watched.waiter.durable.notified();
    let put = QueueOp::ConfigPut {
        consumer: consumer.into(),
        cfg: ConsumerConfig {
            visibility_timeout_ms: 30_000,
            max_attempts: 5,
            dead_letter_stream: None,
            dead_letter_epoch: None,
            max_batch_records: 10,
        },
    };
    engine.submit_queue(SEGMENT, put).await.unwrap();
    let woken = tokio::time::timeout(Duration::from_secs(10), woken);
    woken.await.expect("the commit wakes the watch");
}

/// A commit ends it: the segment shows what its handle holds now, and once
/// evicted after a commit it shows nothing, so a walk has to look.
#[tokio::test(crate = "crate::test_rt")]
async fn a_commit_ends_what_an_evicted_segment_showed() {
    let engine = engine().await;
    let watched = watched(&engine).await;
    evict(&engine).await;
    commit(&engine, &watched, "d").await;
    assert_eq!(shown(&watched), Some((true, 0)), "consumer c has no rows");
    commit(&engine, &watched, "e").await;
    evict(&engine).await;
    assert_eq!(shown(&watched), None);
    engine.begin_close();
}

/// A look stands until the waiter counts a group or the consumer's earliest
/// lease ends, at the millisecond it ends.
#[test]
fn a_look_stands_until_a_group_or_its_leases_end() {
    let look = Look {
        moves: 3,
        view: View {
            durable: 0,
            consumer: 0,
        },
        loaded: true,
        cursor: 0,
        mean: 0,
        lease: Some(100),
    };
    assert!(look.stands(3, 99));
    assert!(!look.stands(3, 100), "the lease ended");
    assert!(!look.stands(4, 99), "a group moved it");
    let unleased = Look {
        lease: None,
        ..look
    };
    assert!(unleased.stands(3, i64::MAX));
}
