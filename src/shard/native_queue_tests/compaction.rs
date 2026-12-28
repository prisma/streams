//! A queue's deleted rows are freed by the shard log's own scheduler: queue
//! and stream rows share one tree, and nothing else compacts it (layout 11).
#![cfg(test)]
use std::sync::Arc;
use std::time::Duration;

use object_store::ObjectStore;
use slatedb::config::{
    CompactionWorkerOptions, CompactorOptions, FlushOptions, FlushType, Settings,
};

use super::HASH;
use crate::keyspace::{queue_row, stream_row};

/// Tables flushed, each with one row of each family.
const TABLES: u8 = 8;
const WITHIN: Duration = Duration::from_secs(30);

fn row(mut key: Vec<u8>, n: u8) -> Vec<u8> {
    key.push(n);
    key
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_shard_logs_scheduler_compacts_queue_rows_with_stream_rows() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let settings = Settings {
        l0_max_ssts: 32,
        l0_max_ssts_per_key: 32,
        flush_interval: Some(Duration::from_millis(10)),
        compactor_options: Some(CompactorOptions {
            poll_interval: Duration::from_millis(100),
            commit_compacted_interval: Duration::from_millis(100),
            worker: Some(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(100),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let log = crate::native_queue::compaction_guard::shard_log_builder("t/nq", store, settings);
    let db = log.build_without_identity().await.unwrap();
    for n in 0..TABLES {
        db.put(row(queue_row(&HASH, 1), n), b"v").await.unwrap();
        db.put(row(stream_row(&HASH, 1), n), b"v").await.unwrap();
        let flush_type = FlushType::MemTable;
        db.flush_with_options(FlushOptions { flush_type })
            .await
            .unwrap();
    }
    let compacted = async {
        while db.manifest().compacted().is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(WITHIN, compacted)
        .await
        .expect("the scheduler compacts the log's L0s");
    assert!(db.manifest().l0().len() < usize::from(TABLES), "L0s left");
    for n in 0..TABLES {
        for key in [row(queue_row(&HASH, 1), n), row(stream_row(&HASH, 1), n)] {
            assert_eq!(db.get(&key).await.unwrap().as_deref(), Some(&b"v"[..]));
        }
    }
    db.close().await.unwrap();
}
