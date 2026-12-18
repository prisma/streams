//! Partitioned policy and credential-grant publication over `NvmeCacheStore`.
//!
//! Full in-memory snapshots (`publish_policies` / `publish_grants`, file feeds,
//! and DST rigs) and incremental 256-partition Tigris updates share this one
//! commit path:
//! - apply `CellCeiling` per policy partition before encoding/persisting;
//! - persist changed non-empty partitions to NVMe under post-ceiling
//!   `served_sha256` with automatic rollback on refusal;
//! - validate monotonic transitions and `HighWater` tombstones against the live
//!   published snapshot under `high_water.lock()`, aborting if an old NVMe
//!   partition is missing/corrupt;
//! - enforce `SR3-3` via the 8-level RFC 6962 SHA-256 Merkle root over all 256
//!   post-ceiling served partitions.

use std::sync::Arc;

use bytes::Bytes;
use sha2::Digest;

use super::{HighWater, check_credentials_transition, check_projects_transition};
use crate::auth::AuthService;
use crate::auth::partition::{
    GrantSnapshotParts, NvmeCacheStore, PartitionedGrantSnapshot, PartitionedPolicySnapshot,
    PolicySnapshotParts, build_grant_snapshot, build_policy_snapshot,
};
use crate::auth_feed::binary::{
    PARTITION_COUNT, empty_grant_sha, empty_policy_sha, encode_grant_partition_into,
    encode_policy_partition_into, merkle_root, partition_of,
};
use crate::auth_feed::binary_index::{IndexedGrantPartition, IndexedPolicyPartition};
use crate::project_policy::{CredentialGrant, GrantSnapshot, PolicySnapshot, ProjectPolicy};

/// RAII guard that releases newly staged NVMe refcounts if publication fails
/// before transferring ownership into a `Partitioned*Snapshot`.
struct StagedRefGuard<'a> {
    store: &'a NvmeCacheStore,
    retained: Vec<Option<[u8; 32]>>,
}

impl<'a> StagedRefGuard<'a> {
    fn new(store: &'a NvmeCacheStore) -> Self {
        Self {
            store,
            retained: Vec::new(),
        }
    }

    fn track(&mut self, sha: [u8; 32]) {
        self.retained.push(Some(sha));
    }

    fn defuse(mut self) {
        self.retained.clear();
    }
}

impl Drop for StagedRefGuard<'_> {
    fn drop(&mut self) {
        if !self.retained.is_empty() {
            self.store.release_all(&self.retained);
        }
    }
}

/// Commit metadata shared across full-snapshot and incremental Tigris commits.
#[derive(Clone, Copy)]
pub(crate) struct CommitMeta {
    pub(crate) fetched_at_unix: i64,
    pub(crate) feed_version: u64,
    pub(crate) expected_pub_seq: Option<u64>,
    pub(crate) expected_raw_count: Option<u64>,
}

/// One pre-staged policy partition ready to commit into `AuthService`.
pub(crate) struct StagedPolicyPartition {
    pub(crate) partition: u8,
    pub(crate) source_sha: [u8; 32],
    pub(crate) served_sha: Option<[u8; 32]>,
    pub(crate) indexed: Option<Arc<IndexedPolicyPartition>>,
    pub(crate) count: u32,
    pub(crate) reserved_dropped: u32,
}

/// One pre-staged credential-grant partition ready to commit into `AuthService`.
pub(crate) struct StagedGrantPartition {
    pub(crate) partition: u8,
    pub(crate) source_sha: [u8; 32],
    pub(crate) served_sha: Option<[u8; 32]>,
    pub(crate) indexed: Option<Arc<IndexedGrantPartition>>,
    pub(crate) count: u32,
}

fn validate_policy_partition(
    hw: &HighWater,
    old_part: Option<&IndexedPolicyPartition>,
    new_part: Option<&IndexedPolicyPartition>,
) -> Result<(), &'static str> {
    let Some(new_part) = new_part else {
        return Ok(());
    };
    for np in new_part.iter() {
        if let Some(entry) = hw.projects.get(&np.project_id) {
            entry.check(&np)?;
        }
        if let Some(op) = old_part.and_then(|o| o.get(np.project_id.as_str())) {
            check_projects_transition(&op, &np)?;
        }
    }
    Ok(())
}

fn apply_policy_hw_partition(
    hw: &mut HighWater,
    old_part: Option<&IndexedPolicyPartition>,
    new_part: Option<&IndexedPolicyPartition>,
) {
    if !hw.projects.is_empty()
        && let Some(new_part) = new_part
    {
        for np in new_part.iter() {
            hw.projects.remove(&np.project_id);
        }
    }
    if let Some(old_part) = old_part {
        for op in old_part.iter() {
            let still_present = new_part.is_some_and(|n| n.contains(op.project_id.as_str()));
            if !still_present {
                hw.tombstone_project(&op.project_id, &op);
            }
        }
    }
}

fn validate_grant_partition(
    hw: &HighWater,
    old_part: Option<&IndexedGrantPartition>,
    new_part: Option<&IndexedGrantPartition>,
) -> Result<(), &'static str> {
    let Some(new_part) = new_part else {
        return Ok(());
    };
    for nc in new_part.iter() {
        if let Some(entry) = hw.credentials.get(&nc.credential_id) {
            entry.check(&nc)?;
        }
        if let Some(oc) = old_part.and_then(|o| o.get(nc.credential_id.as_ref())) {
            check_credentials_transition(&oc, &nc)?;
        }
    }
    Ok(())
}

fn apply_grant_hw_partition(
    hw: &mut HighWater,
    old_part: Option<&IndexedGrantPartition>,
    new_part: Option<&IndexedGrantPartition>,
) {
    if !hw.credentials.is_empty()
        && let Some(new_part) = new_part
    {
        for nc in new_part.iter() {
            hw.credentials.remove(&nc.credential_id);
        }
    }
    if let Some(old_part) = old_part {
        for oc in old_part.iter() {
            let still_present =
                new_part.is_some_and(|n| n.get(oc.credential_id.as_ref()).is_some());
            if !still_present {
                hw.tombstone_credential(&oc.credential_id, &oc);
            }
        }
    }
}

impl AuthService {
    /// Stage one raw (pre-ceiling) policy list into a served NVMe partition.
    fn stage_policy_bucket(
        &self,
        partition: u8,
        policies: Vec<ProjectPolicy>,
        guard: &mut StagedRefGuard<'_>,
        scratch: &mut Vec<u8>,
    ) -> Result<StagedPolicyPartition, &'static str> {
        let ceiling = self.cell_ceiling();
        let mut kept: Vec<ProjectPolicy> = Vec::with_capacity(policies.len());
        let mut dropped: u32 = 0;
        for policy in policies {
            match ceiling.apply_policy(policy) {
                Some(served) => kept.push(served),
                None => dropped = dropped.saturating_add(1),
            }
        }
        if kept.is_empty() {
            return Ok(StagedPolicyPartition {
                partition,
                source_sha: empty_policy_sha(partition),
                served_sha: None,
                indexed: None,
                count: 0,
                reserved_dropped: dropped,
            });
        }
        let refs: Vec<&ProjectPolicy> = kept.iter().collect();
        encode_policy_partition_into(partition, &refs, scratch)
            .map_err(|_| "failed to encode PSPP policy partition")?;
        let sha: [u8; 32] = sha2::Sha256::digest(scratch.as_slice()).into();
        let count = u32::try_from(kept.len()).map_err(|_| "policy partition count overflow")?;
        let indexed = Arc::new(
            IndexedPolicyPartition::decode(partition, Bytes::copy_from_slice(scratch))
                .map_err(|_| "encoded PSPP partition failed self-check")?,
        );
        self.cache
            .put_and_retain(sha, scratch)
            .map_err(|_| "failed to write NVMe policy partition")?;
        guard.track(sha);
        self.cache.cache_policy_partition(sha, Arc::clone(&indexed));
        Ok(StagedPolicyPartition {
            partition,
            source_sha: sha,
            served_sha: Some(sha),
            indexed: Some(indexed),
            count,
            reserved_dropped: dropped,
        })
    }

    /// Stage one grant list into an NVMe partition.
    fn stage_grant_bucket(
        &self,
        partition: u8,
        grants: &[CredentialGrant],
        guard: &mut StagedRefGuard<'_>,
        scratch: &mut Vec<u8>,
    ) -> Result<StagedGrantPartition, &'static str> {
        if grants.is_empty() {
            return Ok(StagedGrantPartition {
                partition,
                source_sha: empty_grant_sha(partition),
                served_sha: None,
                indexed: None,
                count: 0,
            });
        }
        let refs: Vec<&CredentialGrant> = grants.iter().collect();
        encode_grant_partition_into(partition, &refs, scratch)
            .map_err(|_| "failed to encode PSGP grant partition")?;
        let sha: [u8; 32] = sha2::Sha256::digest(scratch.as_slice()).into();
        let count = u32::try_from(grants.len()).map_err(|_| "grant partition count overflow")?;
        let indexed = Arc::new(
            IndexedGrantPartition::decode(partition, Bytes::copy_from_slice(scratch))
                .map_err(|_| "encoded PSGP partition failed self-check")?,
        );
        self.cache
            .put_and_retain(sha, scratch)
            .map_err(|_| "failed to write NVMe grant partition")?;
        guard.track(sha);
        self.cache.cache_grant_partition(sha, Arc::clone(&indexed));
        Ok(StagedGrantPartition {
            partition,
            source_sha: sha,
            served_sha: Some(sha),
            indexed: Some(indexed),
            count,
        })
    }

    /// Compile an in-memory `PolicySnapshot` into canonical `PSPP` v1 NVMe
    /// partitions and commit through the single partitioned publication path.
    pub(super) fn publish_policies_partitioned(
        &self,
        snapshot: PolicySnapshot,
    ) -> Result<(), &'static str> {
        let mut buckets: [Vec<ProjectPolicy>; PARTITION_COUNT] =
            std::array::from_fn(|_| Vec::new());
        for (_, policy) in snapshot.projects {
            buckets[usize::from(partition_of(policy.project_id.as_str()))].push(policy);
        }
        let mut guard = StagedRefGuard::new(&self.cache);
        let mut scratch = Vec::new();
        let mut staged = Vec::with_capacity(PARTITION_COUNT);
        for p in 0u8..=u8::MAX {
            let bucket = std::mem::take(&mut buckets[usize::from(p)]);
            staged.push(self.stage_policy_bucket(p, bucket, &mut guard, &mut scratch)?);
        }
        self.commit_staged_policies(
            &staged,
            CommitMeta {
                fetched_at_unix: snapshot.fetched_at_unix,
                feed_version: snapshot.feed_version,
                expected_pub_seq: None,
                expected_raw_count: None,
            },
            guard,
        )
    }

    /// Compile an in-memory `GrantSnapshot` into canonical `PSGP` v1 NVMe
    /// partitions and commit through the single partitioned publication path.
    pub(super) fn publish_grants_partitioned(
        &self,
        snapshot: GrantSnapshot,
    ) -> Result<(), &'static str> {
        let mut buckets: [Vec<CredentialGrant>; PARTITION_COUNT] =
            std::array::from_fn(|_| Vec::new());
        for (_, grant) in snapshot.credentials {
            buckets[usize::from(partition_of(grant.credential_id.as_ref()))].push(grant);
        }
        let mut guard = StagedRefGuard::new(&self.cache);
        let mut scratch = Vec::new();
        let mut staged = Vec::with_capacity(PARTITION_COUNT);
        for p in 0u8..=u8::MAX {
            let bucket = &buckets[usize::from(p)];
            staged.push(self.stage_grant_bucket(p, bucket, &mut guard, &mut scratch)?);
        }
        self.commit_staged_grants(
            &staged,
            CommitMeta {
                fetched_at_unix: snapshot.fetched_at_unix,
                feed_version: snapshot.feed_version,
                expected_pub_seq: None,
                expected_raw_count: None,
            },
            guard,
        )
    }

    /// Decode, apply `CellCeiling`, stage onto NVMe, and atomically commit
    /// changed `PSPP` v1 partitions fetched from Tigris.
    pub(crate) fn stage_and_commit_tigris_policies(
        &self,
        changed: Vec<(u8, [u8; 32], Option<Bytes>)>,
        meta: CommitMeta,
    ) -> Result<(), &'static str> {
        let mut guard = StagedRefGuard::new(&self.cache);
        let mut scratch = Vec::new();
        let mut staged = Vec::with_capacity(changed.len());
        for (p, source_sha, raw_opt) in changed {
            let mut part = match raw_opt {
                None => StagedPolicyPartition {
                    partition: p,
                    source_sha,
                    served_sha: None,
                    indexed: None,
                    count: 0,
                    reserved_dropped: 0,
                },
                Some(raw) => {
                    let decoded = IndexedPolicyPartition::decode(p, raw)
                        .map_err(|_| "invalid PSPP policy partition from Tigris")?;
                    let policies: Vec<ProjectPolicy> = decoded.iter().collect();
                    self.stage_policy_bucket(p, policies, &mut guard, &mut scratch)?
                }
            };
            // Always record the wire pre-ceiling SHA so steady-state polls
            // recognize unchanged partitions even when CellCeiling modified them.
            part.source_sha = source_sha;
            staged.push(part);
        }
        self.commit_staged_policies(&staged, meta, guard)
    }

    /// Decode, stage onto NVMe, and atomically commit changed `PSGP` v1
    /// partitions fetched from Tigris.
    pub(crate) fn stage_and_commit_tigris_grants(
        &self,
        changed: Vec<(u8, [u8; 32], Option<Bytes>)>,
        meta: CommitMeta,
    ) -> Result<(), &'static str> {
        let mut guard = StagedRefGuard::new(&self.cache);
        let mut staged = Vec::with_capacity(changed.len());
        for (p, source_sha, raw_opt) in changed {
            let part = match raw_opt {
                None => StagedGrantPartition {
                    partition: p,
                    source_sha,
                    served_sha: None,
                    indexed: None,
                    count: 0,
                },
                Some(raw) => {
                    let decoded = IndexedGrantPartition::decode(p, raw.clone())
                        .map_err(|_| "invalid PSGP grant partition from Tigris")?;
                    let count = u32::try_from(decoded.row_count())
                        .map_err(|_| "grant partition count overflow")?;
                    let indexed = Arc::new(decoded);
                    self.cache
                        .put_and_retain(source_sha, &raw)
                        .map_err(|_| "failed to write NVMe grant partition")?;
                    guard.track(source_sha);
                    self.cache
                        .cache_grant_partition(source_sha, Arc::clone(&indexed));
                    StagedGrantPartition {
                        partition: p,
                        source_sha,
                        served_sha: Some(source_sha),
                        indexed: Some(indexed),
                        count,
                    }
                }
            };
            staged.push(part);
        }
        self.commit_staged_grants(&staged, meta, guard)
    }

    fn commit_staged_policies(
        &self,
        staged: &[StagedPolicyPartition],
        meta: CommitMeta,
        guard: StagedRefGuard<'_>,
    ) -> Result<(), &'static str> {
        self.check_high_water_unpoisoned();
        let Ok(mut hw) = self.high_water.lock() else {
            return Err("high-water lock poisoned");
        };
        if let Some(want_seq) = meta.expected_pub_seq
            && self.projects.pub_seq() != want_seq
        {
            return Err("concurrent policy publication");
        }
        let cur = self.projects.load();
        if meta.feed_version < cur.feed_version {
            return Err("policy feed_version regressed");
        }
        let mut next_parts = cur.partitions;
        let mut next_source = cur.source_shas;
        let mut next_counts = cur.counts;
        let mut next_dropped = cur.reserved_dropped;
        let mut by_part: [Option<&StagedPolicyPartition>; PARTITION_COUNT] =
            [None; PARTITION_COUNT];
        for s in staged {
            let i = usize::from(s.partition);
            next_parts[i] = s.served_sha;
            next_source[i] = s.source_sha;
            next_counts[i] = s.count;
            next_dropped[i] = s.reserved_dropped;
            by_part[i] = Some(s);
        }
        if let Some(want_count) = meta.expected_raw_count {
            let got: u64 = next_counts
                .iter()
                .zip(next_dropped.iter())
                .map(|(&c, &d)| u64::from(c) + u64::from(d))
                .sum();
            if got != want_count {
                return Err("policy manifest count mismatch");
            }
        }
        let leaves: [[u8; 32]; PARTITION_COUNT] = std::array::from_fn(|i| {
            next_parts[i].unwrap_or_else(|| empty_policy_sha(u8::try_from(i).unwrap_or(0)))
        });
        let digest = merkle_root(&leaves);
        if let Some((g, d)) = hw.policy_gen
            && meta.feed_version == g
            && digest != d
        {
            return Err("same policy generation with different content");
        }
        let mut loaded_old: Vec<(u8, Option<Arc<IndexedPolicyPartition>>)> = Vec::new();
        for p in 0u8..=u8::MAX {
            let i = usize::from(p);
            if next_parts[i] == cur.partitions[i] {
                continue;
            }
            let old_part = cur
                .load_partition(p)
                .map_err(|_| "failed to read previous NVMe policy partition")?;
            let new_part = by_part[i].and_then(|s| s.indexed.as_deref());
            validate_policy_partition(&hw, old_part.as_deref(), new_part)?;
            loaded_old.push((p, old_part));
        }
        for (p, old_part) in &loaded_old {
            let new_part = by_part[usize::from(*p)].and_then(|s| s.indexed.as_deref());
            apply_policy_hw_partition(&mut hw, old_part.as_deref(), new_part);
        }
        for p in 0u8..=u8::MAX {
            let i = usize::from(p);
            if by_part[i].is_none()
                && let Some(sha) = next_parts[i]
            {
                self.cache.retain_existing(sha);
            }
        }
        let next: PartitionedPolicySnapshot = build_policy_snapshot(
            Arc::clone(&self.cache),
            &PolicySnapshotParts {
                partitions: next_parts,
                source_shas: next_source,
                counts: next_counts,
                reserved_dropped: next_dropped,
                served_merkle_root: digest,
                fetched_at_unix: meta.fetched_at_unix,
                feed_version: meta.feed_version,
            },
        );
        let dropped_total = next.total_reserved_dropped;
        let committed_root = next.served_merkle_root;
        guard.defuse();
        hw.policy_gen = Some((meta.feed_version, committed_root));
        self.projects.store(Arc::new(next));
        self.cell_ceiling().published(dropped_total);
        self.published();
        drop(hw);
        Ok(())
    }

    fn commit_staged_grants(
        &self,
        staged: &[StagedGrantPartition],
        meta: CommitMeta,
        guard: StagedRefGuard<'_>,
    ) -> Result<(), &'static str> {
        self.check_high_water_unpoisoned();
        let Ok(mut hw) = self.high_water.lock() else {
            return Err("high-water lock poisoned");
        };
        if let Some(want_seq) = meta.expected_pub_seq
            && self.credentials.pub_seq() != want_seq
        {
            return Err("concurrent grant publication");
        }
        let cur = self.credentials.load();
        if meta.feed_version < cur.feed_version {
            return Err("grant feed_version regressed");
        }
        let mut next_parts = cur.partitions;
        let mut next_source = cur.source_shas;
        let mut next_counts = cur.counts;
        let mut by_part: [Option<&StagedGrantPartition>; PARTITION_COUNT] = [None; PARTITION_COUNT];
        for s in staged {
            let i = usize::from(s.partition);
            next_parts[i] = s.served_sha;
            next_source[i] = s.source_sha;
            next_counts[i] = s.count;
            by_part[i] = Some(s);
        }
        if let Some(want_count) = meta.expected_raw_count {
            let got: u64 = next_counts.iter().map(|&c| u64::from(c)).sum();
            if got != want_count {
                return Err("grant manifest count mismatch");
            }
        }
        let leaves: [[u8; 32]; PARTITION_COUNT] = std::array::from_fn(|i| {
            next_parts[i].unwrap_or_else(|| empty_grant_sha(u8::try_from(i).unwrap_or(0)))
        });
        let digest = merkle_root(&leaves);
        if let Some((g, d)) = hw.grant_gen
            && meta.feed_version == g
            && digest != d
        {
            return Err("same grant generation with different content");
        }
        let mut loaded_old: Vec<(u8, Option<Arc<IndexedGrantPartition>>)> = Vec::new();
        for p in 0u8..=u8::MAX {
            let i = usize::from(p);
            if next_parts[i] == cur.partitions[i] {
                continue;
            }
            let old_part = cur
                .load_partition(p)
                .map_err(|_| "failed to read previous NVMe grant partition")?;
            let new_part = by_part[i].and_then(|s| s.indexed.as_deref());
            validate_grant_partition(&hw, old_part.as_deref(), new_part)?;
            loaded_old.push((p, old_part));
        }
        for (p, old_part) in &loaded_old {
            let new_part = by_part[usize::from(*p)].and_then(|s| s.indexed.as_deref());
            apply_grant_hw_partition(&mut hw, old_part.as_deref(), new_part);
        }
        for p in 0u8..=u8::MAX {
            let i = usize::from(p);
            if by_part[i].is_none()
                && let Some(sha) = next_parts[i]
            {
                self.cache.retain_existing(sha);
            }
        }
        let next: PartitionedGrantSnapshot = build_grant_snapshot(
            Arc::clone(&self.cache),
            &GrantSnapshotParts {
                partitions: next_parts,
                source_shas: next_source,
                counts: next_counts,
                served_merkle_root: digest,
                fetched_at_unix: meta.fetched_at_unix,
                feed_version: meta.feed_version,
            },
        );
        let committed_root = next.served_merkle_root;
        guard.defuse();
        hw.grant_gen = Some((meta.feed_version, committed_root));
        self.credentials.store(Arc::new(next));
        self.published();
        drop(hw);
        Ok(())
    }
}
