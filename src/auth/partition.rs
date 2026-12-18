//! Local NVMe-backed 256-partition auth snapshot storage with a hard-bounded
//! 12 MiB RAM LRU cache (`6 MiB` policies + `6 MiB` grants).
//!
//! Every `AuthService` serves policies and credential grants from one permanent
//! production representation: `PartitionedPolicySnapshot` and
//! `PartitionedGrantSnapshot`. Empty partitions occupy zero NVMe files and zero
//! LRU slots; non-empty partitions are stored content-addressed by post-ceiling
//! `served_sha256` (`<hex>.bin`) and verified by SHA-256 on every NVMe miss.
//! Garbage collection runs in `Drop` via per-hash refcounts so an active
//! `arc_swap::Guard` can never observe a deleted partition file.

use std::collections::{BTreeMap, HashMap};
#[cfg(test)]
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use sha2::Digest;

use crate::auth_feed::binary::{
    PARTITION_COUNT, empty_grant_sha, empty_policy_sha, merkle_root, partition_of,
};
use crate::auth_feed::binary_index::{IndexedGrantPartition, IndexedPolicyPartition};
use crate::project_policy::{CredentialGrant, ProjectPolicy};
use crate::tenant::ProjectId;

/// Hard RAM ceiling for cached decoded policy partitions (6 MiB).
pub(crate) const AUTH_POLICY_CACHE_BYTES: u64 = 6 << 20;
/// Hard RAM ceiling for cached decoded credential-grant partitions (6 MiB).
pub(crate) const AUTH_GRANT_CACHE_BYTES: u64 = 6 << 20;
/// Total RAM budget line counted in the 1 GiB instance memory check (12 MiB).
#[cfg(test)]
pub(crate) const AUTH_PAGE_CACHE_BYTES: u64 = AUTH_POLICY_CACHE_BYTES + AUTH_GRANT_CACHE_BYTES;

const ENTRY_OVERHEAD: u64 = 128;

/// Error returned when a local NVMe partition file is missing, unreadable,
/// corrupted, or fails SHA-256 verification. Callers MUST fail closed as
/// retryable `503 PolicyStale` / `GrantsStale` (never `421` / `401`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NvmeReadError;

struct LruSlot<V> {
    value: V,
    size: u64,
    tick: u64,
}

struct LruInner<V> {
    map: BTreeMap<[u8; 32], LruSlot<V>>,
    order: BTreeMap<u64, [u8; 32]>,
    tick: u64,
    bytes: u64,
}

/// Byte-budgeted LRU keyed by immutable 32-byte `served_sha256`.
struct AuthByteLru<V> {
    inner: Mutex<LruInner<V>>,
    budget: u64,
    max_item: u64,
}

impl<V: Clone> AuthByteLru<V> {
    fn new(budget: u64) -> Self {
        Self {
            inner: Mutex::new(LruInner {
                map: BTreeMap::new(),
                order: BTreeMap::new(),
                tick: 0,
                bytes: 0,
            }),
            budget,
            max_item: budget / 2,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, LruInner<V>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn get(&self, key: &[u8; 32]) -> Option<V> {
        let mut g = self.lock();
        g.tick = g.tick.wrapping_add(1);
        let tick = g.tick;
        let old_tick = g.map.get(key)?.tick;
        g.order.remove(&old_tick);
        let slot = g.map.get_mut(key)?;
        slot.tick = tick;
        let val = slot.value.clone();
        g.order.insert(tick, *key);
        Some(val)
    }

    fn insert(&self, key: [u8; 32], value: V, raw_size: u64) {
        let size = raw_size.saturating_add(ENTRY_OVERHEAD);
        if size > self.max_item || size > self.budget {
            return;
        }
        let mut g = self.lock();
        if let Some(prev) = g.map.remove(&key) {
            g.order.remove(&prev.tick);
            g.bytes = g.bytes.saturating_sub(prev.size);
        }
        while g.bytes.saturating_add(size) > self.budget {
            let Some((&oldest_tick, &oldest_key)) = g.order.first_key_value() else {
                break;
            };
            g.order.remove(&oldest_tick);
            if let Some(removed) = g.map.remove(&oldest_key) {
                g.bytes = g.bytes.saturating_sub(removed.size);
            }
        }
        g.tick = g.tick.wrapping_add(1);
        let tick = g.tick;
        g.map.insert(key, LruSlot { value, size, tick });
        g.order.insert(tick, key);
        g.bytes = g.bytes.saturating_add(size);
    }

    fn remove(&self, key: &[u8; 32]) {
        let mut g = self.lock();
        if let Some(prev) = g.map.remove(key) {
            g.order.remove(&prev.tick);
            g.bytes = g.bytes.saturating_sub(prev.size);
        }
    }

    #[cfg(test)]
    fn bytes(&self) -> u64 {
        self.lock().bytes
    }
}

fn hex32(sha: [u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(64);
    for b in sha {
        s.push(char::from(HEX[usize::from(b >> 4)]));
        s.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    s
}

/// Local NVMe content-addressed cache directory + bounded 12 MiB RAM LRU.
pub(crate) struct NvmeCacheStore {
    dir: PathBuf,
    owned_temp: bool,
    refcounts: Mutex<HashMap<[u8; 32], u32>>,
    policy_lru: AuthByteLru<Arc<IndexedPolicyPartition>>,
    grant_lru: AuthByteLru<Arc<IndexedGrantPartition>>,
    tmp_seq: AtomicU64,
    nvme_read_errors: AtomicU64,
}

fn sweep_dir_files(dir: &PathBuf) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file() && std::fs::remove_file(&path).is_err() {
            tracing::debug!(path = %path.display(), "skipping unremovable cache entry");
        }
    }
}

fn remove_file_quiet(path: &PathBuf, label: &str) {
    if std::fs::remove_file(path).is_err() {
        tracing::debug!(path = %path.display(), "{label}");
    }
}

impl NvmeCacheStore {
    /// Open (creating if absent) a configured cache directory on local NVMe,
    /// sweeping any stale `.tmp` or orphaned `.bin` files from prior crashes.
    pub(crate) fn open(dir: PathBuf) -> anyhow::Result<Arc<Self>> {
        Self::open_inner(dir, false)
    }

    /// Create a process-unique temporary cache directory cleaned up on `Drop`.
    pub(crate) fn new_ephemeral() -> anyhow::Result<Arc<Self>> {
        let mut h = sha2::Sha256::new();
        h.update(std::process::id().to_le_bytes());
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0u128, |d| d.as_nanos());
        h.update(nanos.to_le_bytes());
        let marker = Box::new(0u8);
        let addr = std::ptr::from_ref(marker.as_ref()) as usize;
        h.update(addr.to_le_bytes());
        let tag = hex32(h.finalize().into());
        let dir = std::env::temp_dir().join(format!("streams-auth-{}", &tag[..16]));
        Self::open_inner(dir, true)
    }

    fn open_inner(dir: PathBuf, owned_temp: bool) -> anyhow::Result<Arc<Self>> {
        std::fs::create_dir_all(&dir)?;
        sweep_dir_files(&dir);
        Ok(Arc::new(Self {
            dir,
            owned_temp,
            refcounts: Mutex::new(HashMap::new()),
            policy_lru: AuthByteLru::new(AUTH_POLICY_CACHE_BYTES),
            grant_lru: AuthByteLru::new(AUTH_GRANT_CACHE_BYTES),
            tmp_seq: AtomicU64::new(0),
            nvme_read_errors: AtomicU64::new(0),
        }))
    }

    pub(crate) fn path_for(&self, sha: [u8; 32]) -> PathBuf {
        self.dir.join(format!("{}.bin", hex32(sha)))
    }

    #[cfg(test)]
    pub(crate) fn cache_dir(&self) -> &Path {
        &self.dir
    }

    pub(crate) fn nvme_read_errors(&self) -> u64 {
        self.nvme_read_errors.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn lru_bytes(&self) -> (u64, u64) {
        (self.policy_lru.bytes(), self.grant_lru.bytes())
    }

    #[cfg(test)]
    pub(crate) fn clear_lru_for_test(&self) {
        let mut p = self
            .policy_lru
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        p.map.clear();
        p.order.clear();
        p.bytes = 0;
        let mut g = self
            .grant_lru
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        g.map.clear();
        g.order.clear();
        g.bytes = 0;
    }

    /// Atomically persist `bytes` under `<sha>.bin` and increment its refcount
    /// under the refcount lock so concurrent snapshot `Drop` cannot unlink it.
    pub(crate) fn put_and_retain(&self, sha: [u8; 32], bytes: &[u8]) -> anyhow::Result<()> {
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp_path = self.dir.join(format!(".{}.{seq}.tmp", hex32(sha)));
        std::fs::write(&tmp_path, bytes)?;
        let dst = self.path_for(sha);
        let mut refs = self
            .refcounts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Err(err) = std::fs::rename(&tmp_path, &dst) {
            remove_file_quiet(&tmp_path, "cleanup of temp partition failed");
            return Err(err.into());
        }
        let count = refs.entry(sha).or_insert(0);
        *count = count.saturating_add(1);
        Ok(())
    }

    /// Increment refcount on an already-retained partition hash carried forward
    /// from the live published snapshot.
    pub(crate) fn retain_existing(&self, sha: [u8; 32]) {
        let mut refs = self
            .refcounts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let count = refs.entry(sha).or_insert(0);
        *count = count.saturating_add(1);
    }

    /// Decrement refcount for every non-empty partition in a dropped snapshot,
    /// unlinking `<sha>.bin` and evicting LRU entries once refcount reaches 0.
    pub(crate) fn release_all(&self, partitions: &[Option<[u8; 32]>]) {
        let mut unlinked = Vec::new();
        let mut refs = self
            .refcounts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for sha in partitions.iter().flatten() {
            let Some(count) = refs.get_mut(sha) else {
                continue;
            };
            if *count > 1 {
                *count -= 1;
                continue;
            }
            refs.remove(sha);
            remove_file_quiet(&self.path_for(*sha), "unlinking retired NVMe partition");
            unlinked.push(*sha);
        }
        drop(refs);
        for sha in unlinked {
            self.policy_lru.remove(&sha);
            self.grant_lru.remove(&sha);
        }
    }

    /// Cache a decoded policy partition directly after staging it to NVMe.
    pub(crate) fn cache_policy_partition(&self, sha: [u8; 32], part: Arc<IndexedPolicyPartition>) {
        let size = part.approx_bytes();
        self.policy_lru.insert(sha, part, size);
    }

    /// Cache a decoded grant partition directly after staging it to NVMe.
    pub(crate) fn cache_grant_partition(&self, sha: [u8; 32], part: Arc<IndexedGrantPartition>) {
        let size = part.approx_bytes();
        self.grant_lru.insert(sha, part, size);
    }

    /// Read and SHA-256-verify a policy partition from the RAM LRU or local NVMe.
    pub(crate) fn load_policy_partition(
        &self,
        partition: u8,
        sha: [u8; 32],
    ) -> Result<Arc<IndexedPolicyPartition>, NvmeReadError> {
        if let Some(hit) = self.policy_lru.get(&sha) {
            return Ok(hit);
        }
        let raw = self.read_verified(sha)?;
        let decoded = match IndexedPolicyPartition::decode(partition, raw) {
            Ok(d) => Arc::new(d),
            Err(error) => {
                self.nvme_read_errors.fetch_add(1, Ordering::Relaxed);
                tracing::error!(partition, %error, "corrupt NVMe policy partition");
                return Err(NvmeReadError);
            }
        };
        let size = decoded.approx_bytes();
        self.policy_lru.insert(sha, Arc::clone(&decoded), size);
        Ok(decoded)
    }

    /// Read and SHA-256-verify a grant partition from the RAM LRU or local NVMe.
    pub(crate) fn load_grant_partition(
        &self,
        partition: u8,
        sha: [u8; 32],
    ) -> Result<Arc<IndexedGrantPartition>, NvmeReadError> {
        if let Some(hit) = self.grant_lru.get(&sha) {
            return Ok(hit);
        }
        let raw = self.read_verified(sha)?;
        let decoded = match IndexedGrantPartition::decode(partition, raw) {
            Ok(d) => Arc::new(d),
            Err(error) => {
                self.nvme_read_errors.fetch_add(1, Ordering::Relaxed);
                tracing::error!(partition, %error, "corrupt NVMe grant partition");
                return Err(NvmeReadError);
            }
        };
        let size = decoded.approx_bytes();
        self.grant_lru.insert(sha, Arc::clone(&decoded), size);
        Ok(decoded)
    }

    fn read_verified(&self, expected_sha: [u8; 32]) -> Result<Bytes, NvmeReadError> {
        let path = self.path_for(expected_sha);
        let raw = match std::fs::read(&path) {
            Ok(b) => b,
            Err(error) => {
                self.nvme_read_errors.fetch_add(1, Ordering::Relaxed);
                tracing::error!(path = %path.display(), %error, "failed to read NVMe auth partition");
                return Err(NvmeReadError);
            }
        };
        let actual: [u8; 32] = sha2::Sha256::digest(&raw).into();
        if actual != expected_sha {
            self.nvme_read_errors.fetch_add(1, Ordering::Relaxed);
            tracing::error!(path = %path.display(), "NVMe auth partition SHA-256 mismatch");
            return Err(NvmeReadError);
        }
        Ok(Bytes::from(raw))
    }
}

impl Drop for NvmeCacheStore {
    fn drop(&mut self) {
        if self.owned_temp && std::fs::remove_dir_all(&self.dir).is_err() {
            tracing::debug!(path = %self.dir.display(), "ephemeral auth cache cleanup failed");
        }
    }
}

/// Published 256-partition policy snapshot held in `AuthService`'s `FeedSlot`.
pub(crate) struct PartitionedPolicySnapshot {
    store: Arc<NvmeCacheStore>,
    /// `None` for canonical empty partition (zero NVMe/LRU I/O); `Some(served_sha)` otherwise.
    pub(crate) partitions: [Option<[u8; 32]>; PARTITION_COUNT],
    /// Pre-ceiling source/wire SHA-256 per partition (empty partition SHA when empty).
    pub(crate) source_shas: [[u8; 32]; PARTITION_COUNT],
    /// Served container count per partition.
    pub(crate) counts: [u32; PARTITION_COUNT],
    /// Reserved container IDs dropped by `CellCeiling` per partition.
    pub(crate) reserved_dropped: [u32; PARTITION_COUNT],
    pub(crate) total_count: usize,
    pub(crate) total_reserved_dropped: u64,
    pub(crate) served_merkle_root: [u8; 32],
    pub(crate) fetched_at_unix: i64,
    pub(crate) feed_version: u64,
}

impl PartitionedPolicySnapshot {
    pub(crate) fn empty(store: Arc<NvmeCacheStore>) -> Self {
        let empty_shas: [[u8; 32]; PARTITION_COUNT] =
            std::array::from_fn(|p| empty_policy_sha(u8::try_from(p).unwrap_or(0)));
        let served_merkle_root = merkle_root(&empty_shas);
        Self {
            store,
            partitions: [None; PARTITION_COUNT],
            source_shas: empty_shas,
            counts: [0; PARTITION_COUNT],
            reserved_dropped: [0; PARTITION_COUNT],
            total_count: 0,
            total_reserved_dropped: 0,
            served_merkle_root,
            fetched_at_unix: 0,
            feed_version: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.total_count
    }

    pub(crate) fn load_partition(
        &self,
        partition: u8,
    ) -> Result<Option<Arc<IndexedPolicyPartition>>, NvmeReadError> {
        let Some(sha) = self.partitions[usize::from(partition)] else {
            return Ok(None);
        };
        self.store.load_policy_partition(partition, sha).map(Some)
    }

    pub(crate) fn get(
        &self,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectPolicy>, NvmeReadError> {
        let p = partition_of(project_id.as_str());
        let Some(part) = self.load_partition(p)? else {
            return Ok(None);
        };
        Ok(part.get(project_id.as_str()))
    }

    pub(crate) fn contains_key(&self, project_id: &ProjectId) -> Result<bool, NvmeReadError> {
        let p = partition_of(project_id.as_str());
        let Some(part) = self.load_partition(p)? else {
            return Ok(false);
        };
        Ok(part.contains(project_id.as_str()))
    }

    #[cfg(test)]
    pub(crate) fn to_in_memory_snapshot(&self) -> crate::project_policy::PolicySnapshot {
        let mut projects = HashMap::with_capacity(self.total_count);
        for p in 0u8..=u8::MAX {
            let Ok(Some(part)) = self.load_partition(p) else {
                continue;
            };
            for policy in part.iter() {
                projects.insert(policy.project_id.clone(), policy);
            }
        }
        crate::project_policy::PolicySnapshot {
            projects,
            fetched_at_unix: self.fetched_at_unix,
            feed_version: self.feed_version,
        }
    }
}

impl Drop for PartitionedPolicySnapshot {
    fn drop(&mut self) {
        self.store.release_all(&self.partitions);
    }
}

/// Published 256-partition credential-grant snapshot held in `AuthService`'s `FeedSlot`.
pub(crate) struct PartitionedGrantSnapshot {
    store: Arc<NvmeCacheStore>,
    /// `None` for canonical empty partition; `Some(served_sha)` otherwise.
    pub(crate) partitions: [Option<[u8; 32]>; PARTITION_COUNT],
    pub(crate) source_shas: [[u8; 32]; PARTITION_COUNT],
    pub(crate) counts: [u32; PARTITION_COUNT],
    pub(crate) total_count: usize,
    pub(crate) served_merkle_root: [u8; 32],
    pub(crate) fetched_at_unix: i64,
    pub(crate) feed_version: u64,
}

impl PartitionedGrantSnapshot {
    pub(crate) fn empty(store: Arc<NvmeCacheStore>) -> Self {
        let empty_shas: [[u8; 32]; PARTITION_COUNT] =
            std::array::from_fn(|p| empty_grant_sha(u8::try_from(p).unwrap_or(0)));
        let served_merkle_root = merkle_root(&empty_shas);
        Self {
            store,
            partitions: [None; PARTITION_COUNT],
            source_shas: empty_shas,
            counts: [0; PARTITION_COUNT],
            total_count: 0,
            served_merkle_root,
            fetched_at_unix: 0,
            feed_version: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.total_count
    }

    pub(crate) fn load_partition(
        &self,
        partition: u8,
    ) -> Result<Option<Arc<IndexedGrantPartition>>, NvmeReadError> {
        let Some(sha) = self.partitions[usize::from(partition)] else {
            return Ok(None);
        };
        self.store.load_grant_partition(partition, sha).map(Some)
    }

    pub(crate) fn get(
        &self,
        credential_id: &str,
    ) -> Result<Option<CredentialGrant>, NvmeReadError> {
        let p = partition_of(credential_id);
        let Some(part) = self.load_partition(p)? else {
            return Ok(None);
        };
        Ok(part.get(credential_id))
    }

    #[cfg(test)]
    pub(crate) fn to_in_memory_snapshot(&self) -> crate::project_policy::GrantSnapshot {
        // mt-lint: allow(name-keyed-map): test helper materializing GrantSnapshot
        let mut credentials = HashMap::with_capacity(self.total_count);
        for p in 0u8..=u8::MAX {
            let Ok(Some(part)) = self.load_partition(p) else {
                continue;
            };
            for grant in part.iter() {
                credentials.insert(grant.credential_id.clone(), grant);
            }
        }
        crate::project_policy::GrantSnapshot {
            credentials,
            fetched_at_unix: self.fetched_at_unix,
            feed_version: self.feed_version,
        }
    }
}

impl Drop for PartitionedGrantSnapshot {
    fn drop(&mut self) {
        self.store.release_all(&self.partitions);
    }
}

pub(crate) struct PolicySnapshotParts {
    pub(crate) partitions: [Option<[u8; 32]>; PARTITION_COUNT],
    pub(crate) source_shas: [[u8; 32]; PARTITION_COUNT],
    pub(crate) counts: [u32; PARTITION_COUNT],
    pub(crate) reserved_dropped: [u32; PARTITION_COUNT],
    pub(crate) served_merkle_root: [u8; 32],
    pub(crate) fetched_at_unix: i64,
    pub(crate) feed_version: u64,
}

/// Construct a `PartitionedPolicySnapshot` after its non-empty `partitions`
/// have already had their refcounts incremented in `store`.
pub(crate) fn build_policy_snapshot(
    store: Arc<NvmeCacheStore>,
    parts: &PolicySnapshotParts,
) -> PartitionedPolicySnapshot {
    let total_count: usize = parts.counts.iter().map(|&c| c as usize).sum();
    let total_reserved_dropped: u64 = parts.reserved_dropped.iter().map(|&d| u64::from(d)).sum();
    PartitionedPolicySnapshot {
        store,
        partitions: parts.partitions,
        source_shas: parts.source_shas,
        counts: parts.counts,
        reserved_dropped: parts.reserved_dropped,
        total_count,
        total_reserved_dropped,
        served_merkle_root: parts.served_merkle_root,
        fetched_at_unix: parts.fetched_at_unix,
        feed_version: parts.feed_version,
    }
}

pub(crate) struct GrantSnapshotParts {
    pub(crate) partitions: [Option<[u8; 32]>; PARTITION_COUNT],
    pub(crate) source_shas: [[u8; 32]; PARTITION_COUNT],
    pub(crate) counts: [u32; PARTITION_COUNT],
    pub(crate) served_merkle_root: [u8; 32],
    pub(crate) fetched_at_unix: i64,
    pub(crate) feed_version: u64,
}

/// Construct a `PartitionedGrantSnapshot` after its non-empty `partitions`
/// have already had their refcounts incremented in `store`.
pub(crate) fn build_grant_snapshot(
    store: Arc<NvmeCacheStore>,
    parts: &GrantSnapshotParts,
) -> PartitionedGrantSnapshot {
    let total_count: usize = parts.counts.iter().map(|&c| c as usize).sum();
    PartitionedGrantSnapshot {
        store,
        partitions: parts.partitions,
        source_shas: parts.source_shas,
        counts: parts.counts,
        total_count,
        served_merkle_root: parts.served_merkle_root,
        fetched_at_unix: parts.fetched_at_unix,
        feed_version: parts.feed_version,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::Ordering;

    use super::{AUTH_PAGE_CACHE_BYTES, NvmeCacheStore};
    use crate::auth::tests::{NOW, claims, service, sign};
    use crate::auth::{AuthError, LeaseInvalidReason};
    use crate::auth_feed::binary::partition_of;
    use crate::project_policy::{PolicySnapshot, ProjectStatus};
    use crate::tenant::ProjectId;

    #[test]
    fn open_sweeps_orphan_files_and_lru_stays_within_12_mib_budget() {
        assert_eq!(AUTH_PAGE_CACHE_BYTES, 12 << 20);
        let dir = std::env::temp_dir().join(format!("streams-auth-open-{}", std::process::id()));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).unwrap();
        }
        std::fs::create_dir_all(&dir).unwrap();
        let stale = dir.join("orphan.bin");
        std::fs::write(&stale, b"stale").unwrap();

        let store = NvmeCacheStore::open(dir.clone()).unwrap();
        assert_eq!(store.cache_dir(), dir.as_path());
        assert!(!stale.exists(), "open must sweep orphaned cache files");
        assert_eq!(store.lru_bytes(), (0, 0));
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn nvme_corruption_fails_closed_as_stale_and_knows_project_stays_true() {
        let svc = service();
        let lease = svc.verify_customer(&sign(&claims()), NOW).unwrap().lease();
        let p_idx = usize::from(partition_of("proj_456"));
        let p_sha = svc.projects.load().partitions[p_idx].unwrap();
        let p_path = svc.cache.path_for(p_sha);
        assert!(p_path.exists());

        // Evict from RAM LRU and corrupt the NVMe partition file on disk.
        svc.cache.policy_lru.remove(&p_sha);
        std::fs::write(&p_path, b"corrupted").unwrap();

        let clears_before = svc.etag_clear_seq.load(Ordering::Acquire);
        assert_eq!(
            svc.verify_customer(&sign(&claims()), NOW).unwrap_err(),
            AuthError::PolicyStale
        );
        assert!(svc.etag_clear_seq.load(Ordering::Acquire) > clears_before);
        assert_eq!(
            svc.status_and_quotas(&ProjectId::new("proj_456").unwrap(), NOW)
                .unwrap_err(),
            AuthError::PolicyStale
        );
        assert_eq!(
            svc.lease_check(&lease, NOW),
            Err(LeaseInvalidReason::PolicyStale)
        );
        assert!(
            svc.knows_project(&ProjectId::new("proj_456").unwrap()),
            "knows_project must return true on NVMe error to avoid false unowned-meter alerts"
        );
        assert!(svc.cache.nvme_read_errors() >= 4);

        // Trap 2: publishing a new snapshot touching the corrupted old partition
        // MUST abort rather than skipping transition/omission checks.
        let mut next = PolicySnapshot::empty();
        next.fetched_at_unix = NOW;
        next.feed_version = 41;
        assert_eq!(
            svc.publish_policies(next),
            Err("failed to read previous NVMe policy partition")
        );
    }

    #[test]
    fn grant_nvme_missing_file_fails_closed_as_grants_stale() {
        let svc = service();
        let lease = svc.verify_customer(&sign(&claims()), NOW).unwrap().lease();
        let g_idx = usize::from(partition_of("strcred_123"));
        let g_sha = svc.credentials.load().partitions[g_idx].unwrap();
        let g_path = svc.cache.path_for(g_sha);

        svc.cache.grant_lru.remove(&g_sha);
        std::fs::remove_file(&g_path).unwrap();

        assert_eq!(
            svc.verify_customer(&sign(&claims()), NOW).unwrap_err(),
            AuthError::GrantsStale
        );
        assert_eq!(
            svc.lease_check(&lease, NOW),
            Err(LeaseInvalidReason::GrantsStale)
        );
        assert_eq!(svc.lease_deadline(&lease), 0);
    }

    #[test]
    fn retired_nvme_partition_is_unlinked_only_after_last_snapshot_guard_drops() {
        let svc = service();
        let p_idx = usize::from(partition_of("proj_456"));
        let old_snap = svc.projects.load_full();
        let old_sha = old_snap.partitions[p_idx].unwrap();
        let old_path = svc.cache.path_for(old_sha);
        assert!(old_path.exists());

        // Publish a new policy version changing the partition SHA.
        let mut next = old_snap.to_in_memory_snapshot();
        let pol = next
            .projects
            .get_mut(&ProjectId::new("proj_456").unwrap())
            .unwrap();
        pol.status = ProjectStatus::Suspended;
        pol.project_policy_version += 1;
        next.feed_version += 1;
        svc.publish_policies(next).unwrap();

        let new_sha = svc.projects.load().partitions[p_idx].unwrap();
        assert_ne!(new_sha, old_sha);
        assert!(
            old_path.exists(),
            "old NVMe file must stay on disk while an active Arc/Guard holds the previous snapshot"
        );

        // Once the last reader drops old_snap, Drop unlinks the retired file.
        drop(old_snap);
        assert!(
            !old_path.exists(),
            "retired NVMe file must be unlinked once refcount reaches 0"
        );
        assert!(svc.cache.path_for(new_sha).exists());
        assert_eq!(svc.projects.load().len(), 1);
        assert!(svc.cache.lru_bytes().0 <= AUTH_PAGE_CACHE_BYTES);
        // Refusing a snapshot leaves no orphan files behind.
        let bad = PolicySnapshot {
            projects: HashMap::new(),
            fetched_at_unix: NOW,
            feed_version: 1,
        };
        assert!(svc.publish_policies(bad).is_err());
    }
}
