//! The sealed-read caches (layout 6, DESIGN-6A §2.4, REVIEW-6A F15): one
//! process-wide byte budget each, least recently used out first.
//!
//! - **Index cache**: one stream's runs and posting blocks, by run-index
//!   object path and byte offset, `INDEX_CACHE_BYTES`. A footer, which has an
//!   entry for every stream of a shard, is never kept: only a fold and its
//!   merges read one.
//! - **Chunk cache**: whole sealed chunks (at `chunk_off`) and single-anchor
//!   slices (at `chunk_off + slice_start`, strictly inside the chunk) of at
//!   most `CHUNK_CACHE_MAX_ITEM` bytes, by segment object path and byte
//!   offset, `CHUNK_CACHE_BYTES`.
//!
//! Both are budget lines under the 500 MB shed line (`spill::budget`). An
//! entry is charged what it holds: its value's bytes, its key twice and
//! `ENTRY_OVERHEAD`. A value over its cache's largest item is not kept, so
//! one large item never empties a cache: `CHUNK_CACHE_MAX_ITEM` of the chunk
//! cache's budget, half of the index cache's, where a long stream's run is
//! read by every page of it. Every value is immutable (objects are written once,
//! `PutMode::Create`), so a cached value is never stale.
//!
//! The scope is the process's data store, not the engine
//! (GATE-DECISION-s22-join-2026-11-20 Addenda 79, 80): every engine one shard
//! directory opens reads under its directory's scope, so a split's children, a
//! merge's product and a shard reopened or moved back within one process find
//! what the process already holds; within one process a reopened engine trusts
//! cached sealed bytes, and a restart reads everything again. A delete of an
//! object evicts its keys from both caches (`evict_object`), and a fill that
//! meets different bytes under a key already held is logged at ERROR, counted
//! (`conflicts`) and replaced: an object path is written at most once per store.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use bytes::Bytes;

/// The index cache's budget, beside the lane cache's
/// (`shard::ShardEngine::LANE_CACHE_BYTES`) in the budget lines' sum
/// (`budget::INDEX_AND_READ_BYTES`).
pub(crate) const INDEX_CACHE_BYTES: u64 = 8 << 20;
/// The largest value the index cache keeps: a run of some 20,000 chunks.
pub(crate) const INDEX_CACHE_MAX_ITEM: u64 = INDEX_CACHE_BYTES / 2;
/// The chunk cache's budget: a history of this size is walked again with no
/// GET. It is counted once, for the process, in the 1 GiB sheet
/// (`config::tests`); the resident bytes the allocator holds for it are more.
pub(crate) const CHUNK_CACHE_BYTES: u64 = 32 << 20;
/// What an entry holds beyond its value and key strings: its slots in the map
/// and the order index, charged with the strings (the key is held twice).
pub(crate) const ENTRY_OVERHEAD: u64 = 128;
/// The largest chunk the chunk cache keeps.
pub(crate) const CHUNK_CACHE_MAX_ITEM: u64 = 1 << 20;

struct Slot<V> {
    value: V,
    size: u64,
    tick: u64,
}

struct Inner<V> {
    // mt-lint: allow(name-keyed-map): keys are a store's cache scope and an immutable object's store path with a byte offset, never stream or tenant names.
    map: BTreeMap<(String, u64), Slot<V>>,
    order: BTreeMap<u64, (String, u64)>,
    tick: u64,
    bytes: u64,
}

/// A byte-budgeted LRU of immutable values keyed by (object path, offset).
pub(crate) struct ByteLru<V> {
    inner: Mutex<Inner<V>>,
    budget: u64,
    max_item: u64,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    conflicts: AtomicU64,
}

impl<V: Clone + PartialEq> ByteLru<V> {
    /// A cache whose largest item is an eighth of its budget.
    #[cfg(test)]
    pub(crate) fn new(budget: u64) -> Self {
        Self::with_max_item(budget, budget / 8)
    }

    pub(crate) fn with_max_item(budget: u64, max_item: u64) -> Self {
        Self {
            inner: Mutex::new(Inner {
                map: BTreeMap::new(),
                order: BTreeMap::new(),
                tick: 0,
                bytes: 0,
            }),
            budget,
            max_item,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            conflicts: AtomicU64::new(0),
        }
    }

    // A poisoned cache holds whole entries only (each insert or touch
    // finishes its map and order updates before it can panic), so its
    // state is usable as it stands.
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner<V>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn get(&self, path: &str, offset: u64) -> Option<V> {
        let mut g = self.lock();
        let inner = &mut *g;
        inner.tick += 1;
        let tick = inner.tick;
        let Some(slot) = inner.map.get_mut(&(path.to_string(), offset)) else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        inner.order.remove(&slot.tick);
        slot.tick = tick;
        inner.order.insert(tick, (path.to_string(), offset));
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(slot.value.clone())
    }

    /// Keep `value` (of `size` bytes) unless it is over the largest item;
    /// evict the least recently used until the cache fits.
    pub(crate) fn insert(&self, path: &str, offset: u64, value: V, size: u64) {
        if size > self.max_item {
            return;
        }
        let size = size + 2 * path.len() as u64 + ENTRY_OVERHEAD;
        let mut g = self.lock();
        let inner = &mut *g;
        inner.tick += 1;
        let tick = inner.tick;
        let key = (path.to_string(), offset);
        let fresh = value.clone();
        if let Some(old) = inner.map.insert(key.clone(), Slot { value, size, tick }) {
            inner.order.remove(&old.tick);
            inner.bytes -= old.size;
            if old.value != fresh {
                self.conflicts.fetch_add(1, Ordering::Relaxed);
                tracing::error!(%path, offset, "sealed-read cache: a fill met different bytes under a key it held; the fresh bytes replace them");
            }
        }
        inner.order.insert(tick, key);
        inner.bytes += size;
        while inner.bytes > self.budget {
            let Some((_, oldest)) = inner.order.pop_first() else {
                break;
            };
            if let Some(gone) = inner.map.remove(&oldest) {
                inner.bytes -= gone.size;
                self.evictions.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.lock().bytes
    }

    /// Drop every entry of the object at `path` (each of its offsets): its object was deleted.
    pub(crate) fn evict_object(&self, path: &str) {
        let mut g = self.lock();
        let inner = &mut *g;
        let range = (path.to_string(), 0)..=(path.to_string(), u64::MAX);
        let gone: Vec<(String, u64)> = inner.map.range(range).map(|(k, _)| k.clone()).collect();
        for key in gone {
            if let Some(slot) = inner.map.remove(&key) {
                inner.order.remove(&slot.tick);
                inner.bytes -= slot.size;
            }
        }
    }

    /// Fills that met different bytes under a key already held: zero while every object path is
    /// written at most once per store (`json`'s `conflicts` reports it).
    #[cfg(test)]
    pub(crate) fn conflicts(&self) -> u64 {
        self.conflicts.load(Ordering::Relaxed)
    }

    /// The largest value this cache keeps.
    #[cfg(test)]
    pub(crate) fn max_item(&self) -> u64 {
        self.max_item
    }

    /// What the entry at (`path`, `offset`) is charged.
    #[cfg(test)]
    pub(crate) fn charged(&self, path: &str, offset: u64) -> Option<u64> {
        let key = (path.to_string(), offset);
        self.lock().map.get(&key).map(|slot| slot.size)
    }

    pub(crate) fn json(&self) -> serde_json::Value {
        let n = |c: &AtomicU64| c.load(Ordering::Relaxed);
        serde_json::json!({
            "bytes": self.bytes(),
            "budget": self.budget,
            "hits": n(&self.hits),
            "misses": n(&self.misses),
            "evictions": n(&self.evictions),
            "conflicts": n(&self.conflicts),
        })
    }
}

/// One data store's share of the process caches: its keys carry this scope, so
/// readers of two stores never meet each other's entries for one object path
/// (tests open many in-memory stores under the same shard paths). A shard
/// directory mints one and every engine it opens adopts it (`EngineScope`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Scope(u64);

impl Default for Scope {
    fn default() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

impl Scope {
    /// The cache key of `path` within this scope.
    pub(crate) fn key(self, path: &str) -> String {
        format!("{}:{path}", self.0)
    }
}

/// An engine's scope: one of its own from construction until its directory's opener gives it the
/// store's (`adopt`), before the engine is published. A read made before the adoption (none
/// should, but an open's own reads could) fills under the first scope and is not found again.
#[derive(Debug)]
pub(crate) struct EngineScope(AtomicU64);

impl Default for EngineScope {
    fn default() -> Self {
        Self(AtomicU64::new(Scope::default().0))
    }
}

impl EngineScope {
    /// The cache key of `path` within the engine's scope now.
    pub(crate) fn key(&self, path: &str) -> String {
        Scope(self.0.load(Ordering::Relaxed)).key(path)
    }

    /// Take `scope`, the store's, for every later read.
    pub(crate) fn adopt(&self, scope: Scope) {
        self.0.store(scope.0, Ordering::Relaxed);
    }
}

/// The object at `path` was deleted: its keys under `scope` leave both caches.
pub(crate) fn evict_object(scope: &EngineScope, path: &str) {
    let key = scope.key(path);
    index_cache().evict_object(&key);
    chunk_cache().evict_object(&key);
}

/// A cached run (decoded) or posting range of a run-index object.
#[derive(Clone, PartialEq)]
pub(crate) enum IndexValue {
    Postings(Bytes),
    Run(std::sync::Arc<Vec<super::directory::DirEntry>>),
}

/// The process's index cache.
pub(crate) fn index_cache() -> &'static ByteLru<IndexValue> {
    static CACHE: std::sync::LazyLock<ByteLru<IndexValue>> = std::sync::LazyLock::new(|| {
        ByteLru::with_max_item(INDEX_CACHE_BYTES, INDEX_CACHE_MAX_ITEM)
    });
    &CACHE
}

/// The process's chunk cache.
pub(crate) fn chunk_cache() -> &'static ByteLru<Bytes> {
    static CACHE: std::sync::LazyLock<ByteLru<Bytes>> = std::sync::LazyLock::new(|| {
        ByteLru::with_max_item(CHUNK_CACHE_BYTES, CHUNK_CACHE_MAX_ITEM)
    });
    &CACHE
}

/// Both caches' gauges (`GET /v1/debug/timings`).
pub(crate) fn json() -> serde_json::Value {
    serde_json::json!({
        "index_cache": index_cache().json(),
        "chunk_cache": chunk_cache().json(),
    })
}
