//! A clone reads its source's tables from the shared block cache (GATE-DECISION-s22-join-2026-11-20
//! Addendum 117): every shard log reads under one scope, so a clone, which names its source's
//! tables by the same SST ids, finds the blocks its source read. Counted at the store.

use super::shard_log_builder;
use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
use crate::runtime::block_cache::BlockCache;
use std::sync::Arc;

/// The rows the source writes and flushes to one table.
const ROWS: u32 = 64;

/// A shard log at `path` over `store`, reading through `cache`.
async fn opened(
    path: &str,
    store: &Arc<dyn object_store::ObjectStore>,
    cache: &Arc<BlockCache>,
) -> slatedb::Db {
    shard_log_builder(path, store.clone(), slatedb::config::Settings::default())
        .with_db_cache(cache.clone())
        .build_without_identity()
        .await
        .expect("the shard log opens")
}

/// The source's checkpoint cloned to `path`.
async fn cloned(
    store: &Arc<dyn object_store::ObjectStore>,
    source: &str,
    checkpoint: &slatedb::CheckpointCreateResult,
    path: &str,
) {
    slatedb::admin::AdminBuilder::new(path, store.clone())
        .build()
        .create_clone_builder_from_source(slatedb::CloneSourceSpec::with_checkpoint(
            source.to_string(),
            checkpoint.id,
        ))
        .build()
        .await
        .expect("the clone");
}

/// The store's table GETs `read` makes.
async fn table_gets(faults: &FaultStore, read: impl std::future::Future<Output = ()>) -> u64 {
    let before = faults.count(StoreOp::Get, ObjClass::Sst);
    read.await;
    faults.count(StoreOp::Get, ObjClass::Sst) - before
}

/// **A shard log's clone reads its source's table from the shared cache.** A source log writes
/// `ROWS` rows and flushes them to a table, whose blocks the flush puts in the cache (cache on
/// write), and reads one. A clone of it opened on the same cache reads that row with no table GET:
/// one scope for every shard log.
/// The control, a second clone opened on a fresh cache, reads the same row from the table (at
/// least one GET), so the read is a table read and the first clone's zero is the cache's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_clone_reads_its_sources_table_from_the_shared_cache() {
    let inner: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let faults = FaultStore::uniform(inner, 0x0117, FaultPlan::CLEAN);
    let store: Arc<dyn object_store::ObjectStore> = faults.clone();
    let cache = Arc::new(BlockCache::with_capacity(16 << 20));
    let source_path = "streams/scope/source";
    let source = opened(source_path, &store, &cache).await;
    for n in 0..ROWS {
        source
            .put(
                format!("key-{n:03}").as_bytes(),
                format!("value-{n}").as_bytes(),
            )
            .await
            .expect("a row");
    }
    source
        .flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        })
        .await
        .expect("the rows flush to a table");
    let key = b"key-007".to_vec();
    let read = |db: &slatedb::Db| {
        let key = key.clone();
        let db = db.clone();
        async move {
            let value = db.get(&key).await.expect("a read").expect("the row");
            assert_eq!(&value[..], b"value-7");
        }
    };
    // The flush wrote the table through the cache (cache on write), so its blocks are in the
    // cache under the source's scope before any read.
    table_gets(&faults, read(&source)).await;
    let checkpoint = source
        .create_checkpoint(
            slatedb::config::CheckpointScope::All,
            &slatedb::config::CheckpointOptions::default(),
        )
        .await
        .expect("a checkpoint");
    let (shared_path, fresh_path) = ("streams/scope/clone-shared", "streams/scope/clone-fresh");
    cloned(&store, source_path, &checkpoint, shared_path).await;
    cloned(&store, source_path, &checkpoint, fresh_path).await;
    let shared = opened(shared_path, &store, &cache).await;
    let fresh = opened(
        fresh_path,
        &store,
        &Arc::new(BlockCache::with_capacity(16 << 20)),
    )
    .await;
    let control = table_gets(&faults, read(&fresh)).await;
    let clone = table_gets(&faults, read(&shared)).await;
    assert!(
        control >= 1,
        "a clone on a fresh cache reads the table: {control} GETs"
    );
    assert_eq!(
        clone, 0,
        "a clone on its source's cache read the source's table with {clone} GETs (control {control})"
    );
    for db in [source, shared, fresh] {
        db.close().await.expect("a log closes");
    }
}
