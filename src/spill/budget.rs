//! Layout 6's memory budget lines for the index and read structures
//! (REVIEW-6A F15: every new structure has a line under the 500 MB shed
//! line). Each is a process-wide bound:
//!
//! | Structure | Bound | Enforced by |
//! |---|---:|---|
//! | Seal directories (all shards) | `PROCESS_DIRECTORY_BYTES` | a fold of the largest directory once the sum passes it, and of any shard past `DIRECTORY_FOLD_BYTES` |
//! | Index cache (a stream's runs and posting blocks) | `cache::INDEX_CACHE_BYTES` | LRU eviction |
//! | Chunk cache (whole sealed chunks) | `cache::CHUNK_CACHE_BYTES` | LRU eviction |
//! | Lane cache (durable and sealed-predecessor dedupe lanes) | `ShardEngine::LANE_CACHE_BYTES` | LRU eviction |
//! | Merges (input objects and output) and the cleaner's copies | `MERGE_BUFFER_BYTES` | one merge or cleaning pass at a time per process, a merge's inputs within half of it, a pass within a quarter (`seal::gc::clean`) |
//!
//! Their sum, `INDEX_AND_READ_BYTES`, is 140 MiB; with the fixed caches and
//! the boot check's 100 MiB of headroom it stays under the shed line
//! (`config::tests`).

/// A shard folds once its directory holds this much, whatever the period.
pub(crate) const DIRECTORY_FOLD_BYTES: u64 = 4 << 20;
/// The process's directories together: past it, the largest folds.
pub(crate) const PROCESS_DIRECTORY_BYTES: u64 = 32 << 20;
/// One merge's memory: its input objects (at most half) and its output; or one
/// cleaning pass's chunks.
pub(crate) const MERGE_BUFFER_BYTES: u64 = 32 << 20;

/// Every budget line above, summed.
#[cfg(test)]
pub(crate) const INDEX_AND_READ_BYTES: u64 = PROCESS_DIRECTORY_BYTES
    + super::cache::INDEX_CACHE_BYTES
    + crate::shard::ShardEngine::LANE_CACHE_BYTES
    + super::cache::CHUNK_CACHE_BYTES
    + MERGE_BUFFER_BYTES;

/// One footer fetch at a time in the process: a footer has one entry per
/// stream in its object (5.3 MB at 100,000 streams).
pub(crate) fn footer_permit() -> &'static tokio::sync::Semaphore {
    static ONE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
    &ONE
}

/// One merge or cleaning pass at a time in the process.
pub(crate) fn merge_permit() -> &'static tokio::sync::Semaphore {
    static ONE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
    &ONE
}
