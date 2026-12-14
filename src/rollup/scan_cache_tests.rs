//! The telemetry databases' scans keep what they read: a scan that read a
//! table's blocks from the store reads them from the telemetry cache the
//! next time, and a drain round reads only the rows the ledger holds.
#![cfg(test)]

use crate::runtime::block_cache::BlockCache;
use async_trait::async_trait;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, memory::InMemory};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Counts the GETs of compacted tables (L0s and sorted runs), the reads a
/// cache miss costs; manifests and writes are not counted.
#[derive(Debug, Default)]
pub(crate) struct TableGets {
    inner: InMemory,
    gets: AtomicU64,
}

impl TableGets {
    pub(crate) fn count(&self) -> u64 {
        self.gets.load(Ordering::SeqCst)
    }
}

impl std::fmt::Display for TableGets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TableGets")
    }
}

#[async_trait]
impl ObjectStore for TableGets {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &ObjPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if location.as_ref().contains("compacted") {
            self.gets.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>> {
        self.inner.delete_stream(locations)
    }
    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A configuration whose telemetry databases flush and compact as the
/// deterministic server's do.
pub(crate) fn config() -> crate::config::ServerConfig {
    crate::config::ServerConfig::load(
        crate::config::CliArgs::deterministic(),
        &crate::config::MapEnvironment::empty(),
    )
}

/// A rollup outbox scan reads its tables' blocks from the store once, 256
/// KiB a GET: after the cache dropped them (the idle release, or a sorted
/// run whose blocks compaction never cached), the first scan reads them and
/// the second reads none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_second_outbox_scan_reads_no_table_from_the_store() {
    let store = Arc::new(TableGets::default());
    let cache = Arc::new(BlockCache::with_capacity(16 << 20));
    let rollup = super::UsageRollup::open_with_cache(store.clone(), "", &config(), cache.clone())
        .await
        .unwrap();
    for i in 0..400u32 {
        let key = format!("artifact-pending/2026-10/project/stream-{i:04}");
        rollup.db.put(key.as_bytes(), &[7u8; 200]).await.unwrap();
    }
    rollup.db.flush().await.unwrap();
    cache.release();
    let before = store.count();
    assert_eq!(rollup.pending_artifacts(1_000).await.unwrap().len(), 0);
    let first = store.count() - before;
    // The table's index and its ~80 KB of blocks in one 256 KiB read, not
    // one GET per 4 KiB block (about 21).
    assert!(
        (1..=3).contains(&first),
        "the first scan read {first} times from the store"
    );
    let before = store.count();
    rollup.pending_artifacts(1_000).await.unwrap();
    assert_eq!(
        store.count() - before,
        0,
        "the second scan reads from the cache"
    );
    rollup.db.close().await.unwrap();
}

/// The ops raw tier's sweep deletes exactly the points past retention, at
/// most `max_deletes` a call, and answers how many it deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn the_ops_raw_sweep_deletes_only_points_past_retention_and_counts_them() {
    let store = Arc::new(TableGets::default());
    let cache = Arc::new(BlockCache::with_capacity(16 << 20));
    let rollup = super::UsageRollup::open_with_cache(store, "", &config(), cache)
        .await
        .unwrap();
    let now = 10 * super::OPS_RAW_RETENTION_MS;
    let cutoff = now - super::OPS_RAW_RETENTION_MS;
    let old = cutoff - 1;
    for ts in [old - 2, old - 1, old, cutoff, now] {
        rollup
            .db
            .put(&super::k_ops_raw("i", ts), b"{}")
            .await
            .unwrap();
    }
    assert_eq!(rollup.sweep_ops_raw(now, 2).await.unwrap(), 2);
    assert_eq!(rollup.sweep_ops_raw(now, 10).await.unwrap(), 1);
    assert_eq!(rollup.sweep_ops_raw(now, 10).await.unwrap(), 0);
    let mut left = Vec::new();
    let mut rows = rollup.db.scan_prefix(&b"ops/raw/"[..], ..).await.unwrap();
    while let Some(kv) = rows.next().await.unwrap() {
        left.push(kv.key.to_vec());
    }
    assert_eq!(
        left,
        vec![super::k_ops_raw("i", cutoff), super::k_ops_raw("i", now)]
    );
    rollup.db.close().await.unwrap();
}

async fn open_fast_compacting_rollup(
    store: Arc<TableGets>,
    cache: Arc<BlockCache>,
) -> (slatedb::Db, Arc<crate::spill::metrics::ShardLogMetrics>) {
    let cfg = config();
    let mut settings =
        crate::billing::telemetry_settings(&cfg.billing, &cfg.engine.compactor_options());
    if let Some(co) = settings.compactor_options.as_mut() {
        co.poll_interval = std::time::Duration::from_millis(100);
    }
    let metrics = crate::spill::metrics::for_log(super::ROLLUP_PATH);
    let recorder = metrics.recorder();
    let db = slatedb::Db::builder(super::ROLLUP_PATH, store)
        .with_settings(settings)
        .with_block_cache_policy(super::rollup_cache_policy())
        .with_db_cache(
            cache,
            crate::runtime::block_cache::scope_of(super::ROLLUP_PATH),
        )
        .with_metrics_recorder(recorder)
        .build()
        .await
        .unwrap();
    (db, metrics)
}

/// Hot point-read rollup prefixes stay admitted to the shared telemetry cache
/// across compaction, while write-once `ops/raw/` blocks stay excluded so
/// 7-day archive compaction never evicts hot billing or spool blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn rollup_cache_policy_admits_compacted_hot_prefixes_and_excludes_ops_raw() {
    let store = Arc::new(TableGets::default());
    let cache = Arc::new(BlockCache::with_capacity(16 << 20));
    let (db, metrics) = open_fast_compacting_rollup(store.clone(), cache.clone()).await;
    let hot_keys: [&[u8]; 9] = [
        b"container/2026-10/p1",
        b"meta/usage-cursor",
        b"month/2026-10",
        b"name/2026-10/p1/s1",
        b"ops/m1/2026-10-01T00:00",
        b"segment/2026-10/h1",
        b"source/2026-10/src1",
        b"stored-seg/p1/h1",
        b"stored/p1",
    ];
    let flush = slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::MemTable,
    };
    // Write 4 flushed L0s so the embedded compactor merges them into a sorted run.
    // Pad `ops/raw/` across multiple 4 KiB SST data blocks so its middle block
    // never shares a key span with an adjacent hot prefix.
    for round in 0..4i64 {
        for key in hot_keys {
            db.put(key, format!("v{round}").as_bytes()).await.unwrap();
        }
        for i in 0..40i64 {
            let key = super::k_ops_raw("i", round * 100 + i);
            db.put(&key, &[b'r'; 512]).await.unwrap();
        }
        db.flush_with_options(flush.clone()).await.unwrap();
    }
    // Wait for the coordinator to commit the compacted sorted run to the manifest.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        if metrics.gauge("slatedb.compactor.last_compaction_timestamp_sec") > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "rollup compactor did not compact 4 L0s within 15s"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    // Reopen on the same shared cache so the reader immediately loads the
    // compacted manifest (telemetry_settings uses a 300 s manifest poll).
    db.close().await.unwrap();
    let reopened = super::UsageRollup::open_with_cache(store.clone(), "", &config(), cache.clone())
        .await
        .unwrap();
    assert_eq!(reopened.metrics.gauge("slatedb.db.l0_sst_count"), 0);
    assert!(reopened.metrics.gauge("slatedb.db.sorted_run_count") >= 1);
    // Reading every hot prefix from the compacted sorted run must hit the cache (0 GETs).
    let before = store.count();
    for key in hot_keys {
        assert_eq!(
            reopened.db.get(key).await.unwrap().as_deref(),
            Some(&b"v3"[..])
        );
    }
    assert_eq!(
        store.count() - before,
        0,
        "compacted hot rollup prefixes must be admitted to the block cache"
    );
    // Reading a middle `ops/raw/` key from the compacted run must miss (excluded).
    let before_raw = store.count();
    let mid_raw = super::k_ops_raw("i", 220);
    assert_eq!(
        reopened.db.get(&mid_raw).await.unwrap().map(|v| v.len()),
        Some(512)
    );
    assert!(
        store.count() - before_raw >= 1,
        "compacted ops/raw/ blocks must not be admitted to the block cache"
    );
    // Freshly flushed `ops/raw/` blocks must also stay excluded from flush_targets.
    for i in 0..40i64 {
        reopened
            .db
            .put(&super::k_ops_raw("j", 1_000 + i), &[b'q'; 512])
            .await
            .unwrap();
    }
    reopened.db.flush_with_options(flush).await.unwrap();
    let before_flush_raw = store.count();
    assert_eq!(
        reopened
            .db
            .get(&super::k_ops_raw("j", 1_020))
            .await
            .unwrap()
            .map(|v| v.len()),
        Some(512)
    );
    assert!(
        store.count() - before_flush_raw >= 1,
        "flushed ops/raw/ blocks must not be admitted to the block cache"
    );
    reopened.db.close().await.unwrap();
}
