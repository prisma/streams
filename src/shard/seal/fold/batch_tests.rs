#![cfg(test)]
//! An index batch's way to durability (`ShardEngine::write_index_batch`): with the group-commit
//! pump running it rides the pump's next WAL flush, beside the commits and the other index
//! batches waiting for one; without a pump, and on an engine that is closing, it flushes itself.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::{join, join_all, join3};
use slatedb::WriteBatch;
use slatedb::config::{DurabilityLevel, ReadOptions, Settings};

use super::FoldState;
use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
use crate::shard::seal::gc_tests::quiet;
use crate::shard::seal::tests::{append, manual};
use crate::shard::{ShardConfig, ShardEngine};

const HASH: [u8; 16] = [0x3C; 16];

struct Rig {
    engine: Arc<ShardEngine>,
    store: Arc<FaultStore>,
}

impl Rig {
    fn wal_puts(&self) -> u64 {
        self.store.count(StoreOp::Put, ObjClass::Wal)
    }
}

/// An engine with the pump, or without one, that nothing else writes or flushes for: SlateDB's
/// own flush timer is off, and so are the sealer's, the fold's and the collector's rounds.
async fn rig(prefix: &str, wal_group_commit: bool) -> Rig {
    let memory = Arc::new(object_store::memory::InMemory::new());
    let store = FaultStore::uniform(memory, 0xBA7C, FaultPlan::CLEAN);
    let db = crate::keyspace::db_builder(prefix, store.clone())
        .with_settings(Settings {
            flush_interval: None,
            compactor_options: None,
            ..Settings::default()
        })
        .build()
        .await
        .unwrap();
    let maintenance = crate::shard::load_or_rebuild_maintenance(&db)
        .await
        .unwrap();
    let config = ShardConfig {
        wal_group_commit,
        wal_flush_gap: Duration::from_millis(2),
        ..ShardConfig::default()
    };
    let (prefix, db) = (prefix.to_owned(), Arc::new(db));
    let engine = ShardEngine::start(prefix, db, store.clone(), config, None, maintenance);
    engine.layout.seal.configure(|s| *s = manual());
    quiet(&engine);
    engine.seal_ready().await.unwrap();
    Rig { engine, store }
}

/// A row no reader of the index knows, in no other batch of a test.
fn row(n: u8) -> Vec<u8> {
    let mut key = crate::keyspace::stream_row(&HASH, 2);
    key.extend([b'a', n]);
    key
}

/// Write batch `n`: durable when it returns.
async fn write(engine: &ShardEngine, n: u8) {
    let mut batch = WriteBatch::new();
    batch.put(row(n), [n]);
    engine.write_index_batch(batch).await.unwrap();
    let remote = ReadOptions::default().with_durability_filter(DurabilityLevel::Remote);
    let stored = engine.db.get_with_options(row(n), &remote).await.unwrap();
    assert_eq!(stored.as_deref(), Some(&[n][..]), "batch {n} is durable");
}

/// Wait until `done`, failing within ten seconds.
async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let polled = async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(10), polled).await;
    assert!(waited.is_ok(), "not within ten seconds: {what}");
}

/// Write batches 1 to 7 beside an append, each ten milliseconds after the one before, and release
/// the held WAL PUT once all are applied.
async fn seven_batches_and_an_append(rig: &Rig) {
    let engine = &rig.engine;
    let batches = join_all((1..8).map(|n| async move {
        tokio::time::sleep(Duration::from_millis(10) * u32::from(n)).await;
        write(engine, n).await;
    }));
    let applied = async || engine.db.get(row(7)).await.unwrap().is_some();
    let release = async {
        until("the seventh batch is applied", applied).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        rig.store.release_hold();
    };
    let append = append(engine, HASH, vec![Bytes::from_static(b"rides")]);
    join3(batches, append, release).await;
}

/// **Index batches and commits that wait together take one WAL object.** While the first batch's
/// WAL PUT is held, seven more batches and an append are applied; released, they are all durable
/// after one more PUT.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn index_batches_and_an_append_waiting_together_take_one_wal_object() {
    let rig = rig("batch-coalesce", true).await;
    let engine = &rig.engine;
    append(engine, HASH, vec![Bytes::from_static(b"warm")]).await;
    let before = rig.wal_puts();
    let parked = rig.store.hold_class(StoreOp::Put, ObjClass::Wal, 1);
    let held = async || parked.load(Ordering::SeqCst) == 1;
    let rest = async {
        until("the first batch's PUT parks", held).await;
        seven_batches_and_an_append(&rig).await;
    };
    join(write(engine, 0), rest).await;
    assert_eq!(
        rig.wal_puts() - before,
        2,
        "WAL PUTs of eight index batches and an append"
    );
    engine.begin_close();
}

/// **An idle shard's index batch wakes the pump.** Nothing else is committed and no timer runs:
/// the pump's one flush makes the batch durable at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_idle_shards_index_batch_is_flushed_by_the_pump_at_once() {
    let rig = rig("batch-idle", true).await;
    let engine = &rig.engine;
    let (before, flushes) = (rig.wal_puts(), engine.pump_flushes.load(Ordering::Relaxed));
    tokio::time::timeout(Duration::from_secs(10), write(engine, 0))
        .await
        .expect("the pump flushes it");
    let counted = async || engine.pump_flushes.load(Ordering::Relaxed) > flushes;
    until("the pump counts its flush", counted).await;
    assert_eq!(engine.pump_flushes.load(Ordering::Relaxed) - flushes, 1);
    assert_eq!(rig.wal_puts() - before, 1);
    engine.begin_close();
}

/// An engine with no pump (`WAL_GROUP_COMMIT=0`) flushes its own index batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_engine_without_a_pump_flushes_its_own_index_batch() {
    let rig = rig("batch-no-pump", false).await;
    let before = rig.wal_puts();
    tokio::time::timeout(Duration::from_secs(10), write(&rig.engine, 0))
        .await
        .expect("it flushes itself");
    assert_eq!(rig.engine.pump_flushes.load(Ordering::Relaxed), 0);
    assert_eq!(rig.wal_puts() - before, 1);
    rig.engine.begin_close();
}

/// **A close does not wait for an index batch the pump will not flush.** One of the engine's own
/// workers has applied a batch when the engine closes, and the pump exits with it: the worker
/// flushes the batch itself, so the engine terminates well inside its workers' five-second grace.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_closing_engines_index_batch_flushes_itself() {
    let rig = rig("batch-close", true).await;
    let hold = rig.engine.hold_next_written_batch();
    let engine = rig.engine.clone();
    rig.engine.spawn_required("index-batch", async move {
        write(&engine, 0).await;
    });
    hold.wait_entered().await;
    rig.engine.begin_close();
    // The pump has seen the close and gone before the batch asks for its flush.
    tokio::time::sleep(Duration::from_millis(50)).await;
    hold.release();
    assert_eq!(
        rig.engine.await_terminated(Duration::from_secs(4)).await,
        Ok(())
    );
}

/// The pump owes a flush for an index batch above the durable sequence, and for none at or below.
#[test]
fn an_index_batch_is_owed_until_its_sequence_is_durable() {
    let fold = FoldState::default();
    assert_eq!(fold.index_target(0), None, "no batch yet");
    fold.index_target_seq.store(7, Ordering::Release);
    assert_eq!(fold.index_target(6), Some(7));
    assert_eq!(fold.index_target(7), None);
    assert_eq!(fold.index_target(8), None);
}
