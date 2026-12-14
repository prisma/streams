//! One SlateDB block cache that can let go of everything it holds.
//!
//! foyer evicts only to admit an insert: it has no idle sweep. After a load a
//! full cache stays full, and its entries pin allocator pages well beyond
//! their own size (Q0: 162 MiB of cached blocks held 206-265 MiB of mimalloc
//! pages at idle). A release swaps in an empty generation, so the old one's
//! entries and hash tables are freed together when its last reader lets go.
//! foyer's own `clear()` would not do: it keeps the tables' capacity and its
//! usage counter, so a cleared cache believes it is still full.
//!
//! Every entry is stored clamped: copied into an allocation of exactly its
//! size. A data block or index a read missed is a slice of the GET reply
//! (the shard databases have no compression codec): of hyper's connection
//! read buffer, 8 KiB up to 408 KiB, when the body arrived in one frame,
//! and of one reply shared by every block of a multi-block scan read. Held
//! in the cache, the slice would keep that whole buffer alive. A block a
//! write cached carries its builder's `Vec` slack. `insert` clamps as
//! slatedb's `SplitCache` does; clamping the loaded entry of a `fetch_*`
//! goes beyond slatedb's default (`SplitCache` passes loaders through and
//! `FoyerCache` clamps nothing). Filters and stats are already owned
//! copies, so their clamp is one more copy. Clamping an index re-verifies
//! its flatbuffer, which cannot fail for bytes already verified once.

use arc_swap::ArcSwap;
use async_trait::async_trait;
use slatedb::db_cache::foyer::{FoyerCache, FoyerCacheOptions};
use slatedb::db_cache::{CacheFetch, CacheLoader, CachedEntry, CachedKey, DbCache, SplitCache};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Share of each cache's capacity reserved exclusively for SST metadata
/// (indexes, Bloom filters and stats) so data-block churn cannot evict them.
const META_CAPACITY_DENOMINATOR: u64 = 4;

fn split_options(options: FoyerCacheOptions) -> (FoyerCacheOptions, FoyerCacheOptions) {
    let meta = (options.max_capacity / META_CAPACITY_DENOMINATOR).max(1);
    let data = options.max_capacity.saturating_sub(meta).max(1);
    (
        FoyerCacheOptions {
            max_capacity: data,
            ..options
        },
        FoyerCacheOptions {
            max_capacity: meta,
            ..options
        },
    )
}

/// `loader`, with the entry it loads clamped before the cache keeps it. A
/// load error passes through unchanged.
fn clamped(loader: CacheLoader) -> CacheLoader {
    Box::new(move || Box::pin(async move { loader().await.map(|e| e.clamp_allocated_size()) }))
}

/// A SlateDB block cache held as a replaceable generation of a foyer cache.
/// Every database that shares it shares the generation in force.
pub(crate) struct BlockCache {
    /// Captured once, so each generation is built alike and the host's CPU
    /// count (foyer's shard count) is read once.
    options: FoyerCacheOptions,
    current: ArcSwap<Generation>,
    releases: AtomicU64,
}

/// One generation: a `SplitCache` separating data blocks (75%) from SST
/// metadata (indexes, Bloom filters, stats; 25%) and the bytes inserted.
struct Generation {
    cache: SplitCache,
    inserted: AtomicU64,
}

impl Generation {
    fn new(options: FoyerCacheOptions) -> Self {
        let (data_opts, meta_opts) = split_options(options);
        let cache = SplitCache::new()
            .with_block_cache(Some(Arc::new(FoyerCache::new_with_opts(data_opts))))
            .with_meta_cache(Some(Arc::new(FoyerCache::new_with_opts(meta_opts))))
            .build();
        Self {
            cache,
            inserted: AtomicU64::new(0),
        }
    }
}

impl BlockCache {
    pub(crate) fn new(options: FoyerCacheOptions) -> Self {
        Self {
            options,
            current: ArcSwap::from_pointee(Generation::new(options)),
            releases: AtomicU64::new(0),
        }
    }

    /// A cache bounded at `bytes`, sharded by the host's CPU count (slatedb's
    /// default for its foyer cache).
    pub(crate) fn with_capacity(bytes: u64) -> Self {
        Self::new(FoyerCacheOptions {
            max_capacity: bytes,
            ..Default::default()
        })
    }

    /// Replaces the generation in force with an empty one of the full
    /// capacity and returns the bytes inserted into the generation it
    /// replaced. The old generation is freed when its last reader finishes:
    /// a fetch in flight holds its generation and completes on it. The next
    /// miss reads the store and fills the new generation.
    pub(crate) fn release(&self) -> u64 {
        let old = self.current.swap(Arc::new(Generation::new(self.options)));
        self.releases.fetch_add(1, Ordering::Relaxed);
        old.inserted.load(Ordering::Relaxed)
    }

    /// Bytes inserted into the generation in force, as foyer weighs them.
    /// Reads that miss fill a generation without inserting: this counts what
    /// writes (cache-on-write of flushed and compacted tables) put there.
    pub(crate) fn inserted_bytes(&self) -> u64 {
        self.current.load().inserted.load(Ordering::Relaxed)
    }

    /// How many times this cache has been released.
    pub(crate) fn releases(&self) -> u64 {
        self.releases.load(Ordering::Relaxed)
    }
}

/// The block cache scope named `path`: SlateDB keys a shared cache's entries
/// by scope. Every shard log reads under one (`compaction_guard`'s
/// `SHARD_LOG_SCOPE`, so a clone finds its source's blocks); every other
/// database names its own path, the same scope at every open in the process.
pub(crate) fn scope_of(path: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    path.hash(&mut hasher);
    hasher.finish()
}

/// Every call reads through the generation in force and holds it until the
/// call completes, across a fetch's load included.
#[async_trait]
impl DbCache for BlockCache {
    async fn get_block(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        self.current.load_full().cache.get_block(key).await
    }

    async fn get_index(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        self.current.load_full().cache.get_index(key).await
    }

    async fn get_filter(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        self.current.load_full().cache.get_filter(key).await
    }

    async fn get_stats(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        self.current.load_full().cache.get_stats(key).await
    }

    async fn insert(&self, key: CachedKey, value: CachedEntry) {
        let generation = self.current.load_full();
        // Clamping copies the bytes, so the entry's size is unchanged.
        let bytes = value.size() as u64;
        generation
            .cache
            .insert(key, value.clamp_allocated_size())
            .await;
        generation.inserted.fetch_add(bytes, Ordering::Relaxed);
    }

    async fn remove(&self, key: &CachedKey) {
        self.current.load_full().cache.remove(key).await;
    }

    /// foyer keeps no entry count (slatedb's `FoyerCache` reports zero), so
    /// no generation has one to report.
    fn entry_count(&self) -> u64 {
        0
    }

    async fn fetch_block(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.current
            .load_full()
            .cache
            .fetch_block(key, clamped(loader))
            .await
    }

    async fn fetch_index(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.current
            .load_full()
            .cache
            .fetch_index(key, clamped(loader))
            .await
    }

    async fn fetch_filter(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.current
            .load_full()
            .cache
            .fetch_filter(key, clamped(loader))
            .await
    }

    async fn fetch_stats(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.current
            .load_full()
            .cache
            .fetch_stats(key, clamped(loader))
            .await
    }
}

#[cfg(test)]
mod tests;
