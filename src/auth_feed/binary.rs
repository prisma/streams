//! Canonical 256-way partitioned binary codec (`PSPP` / `PSGP` v1) and RFC 6962
//! SHA-256 Merkle root for auth policy and credential-grant snapshots.
//!
//! Single layout version (`FORMAT_VERSION = 1`), little-endian, strictly sorted
//! by primary ID bytes so Rust (`streams-slate`) and TypeScript (`cell-admin`)
//! emit byte-for-byte identical partition blobs and Merkle roots.

use std::collections::HashMap;

use sha2::Digest;

use crate::project_policy::{
    ContainerKind, CredentialGrant, CredentialStatus, ProjectPolicy, ProjectQuotas, ProjectStatus,
};
#[cfg(test)]
use crate::project_policy::{GrantSnapshot, PolicySnapshot};
use crate::tenant::{ScopeSet, StreamGrant};

pub(crate) const PARTITION_COUNT: usize = 256;
pub(crate) const FORMAT_VERSION: u8 = 1;
pub(crate) const POLICY_MAGIC: [u8; 4] = *b"PSPP";
pub(crate) const GRANT_MAGIC: [u8; 4] = *b"PSGP";
pub(crate) const KNOWN_SCOPE_MASK: u16 = 0x1fff;

const LEAF_PREFIX: u8 = 0x00;
const NODE_PREFIX: u8 = 0x01;

/// Deterministic 256-way partition assignment matching `cell-admin`: first byte
/// of `SHA-256(id.as_bytes())`.
pub(crate) fn partition_of(id: &str) -> u8 {
    sha2::Sha256::digest(id.as_bytes())[0]
}

/// Canonical empty `PSPP` v1 blob for `partition` (16 bytes).
pub(crate) const fn empty_policy_partition(partition: u8) -> [u8; 16] {
    [
        POLICY_MAGIC[0],
        POLICY_MAGIC[1],
        POLICY_MAGIC[2],
        POLICY_MAGIC[3],
        FORMAT_VERSION,
        partition,
        0,
        0, // reserved
        0,
        0,
        0,
        0, // count = 0
        0,
        0, // cell_count = 0
        0,
        0, // quota_count = 0
    ]
}

/// Canonical empty `PSGP` v1 blob for `partition` (12 bytes).
pub(crate) const fn empty_grant_partition(partition: u8) -> [u8; 12] {
    [
        GRANT_MAGIC[0],
        GRANT_MAGIC[1],
        GRANT_MAGIC[2],
        GRANT_MAGIC[3],
        FORMAT_VERSION,
        partition,
        0,
        0, // reserved
        0,
        0,
        0,
        0, // count = 0
    ]
}

/// SHA-256 of the canonical empty `PSPP` v1 blob for `partition`.
pub(crate) fn empty_policy_sha(partition: u8) -> [u8; 32] {
    sha2::Sha256::digest(empty_policy_partition(partition)).into()
}

/// SHA-256 of the canonical empty `PSGP` v1 blob for `partition`.
pub(crate) fn empty_grant_sha(partition: u8) -> [u8; 32] {
    sha2::Sha256::digest(empty_grant_partition(partition)).into()
}

/// RFC 6962 domain-separated 8-level binary SHA-256 Merkle root over 256
/// partition SHA-256 digests:
/// - leaf `p`: `SHA-256(0x00 || p_u8 || leaf_sha[p])`
/// - internal: `SHA-256(0x01 || left_32 || right_32)`
pub(crate) fn merkle_root(leaves: &[[u8; 32]; PARTITION_COUNT]) -> [u8; 32] {
    let mut level = [[0u8; 32]; PARTITION_COUNT];
    for p in 0u8..=u8::MAX {
        let mut h = sha2::Sha256::new();
        h.update([LEAF_PREFIX, p]);
        h.update(leaves[usize::from(p)]);
        level[usize::from(p)] = h.finalize().into();
    }
    let mut width = PARTITION_COUNT;
    while width > 1 {
        let next = width / 2;
        for i in 0..next {
            let mut h = sha2::Sha256::new();
            h.update([NODE_PREFIX]);
            h.update(level[i * 2]);
            h.update(level[i * 2 + 1]);
            level[i] = h.finalize().into();
        }
        width = next;
    }
    level[0]
}

pub(crate) fn quota_fields(q: &ProjectQuotas) -> [u64; 11] {
    let ProjectQuotas {
        requests_per_sec,
        append_bytes_per_sec,
        append_records_per_sec,
        read_bytes_per_sec,
        max_inflight_requests,
        max_live_subscriptions,
        max_streams,
        queued_append_bytes,
        max_stored_bytes,
        request_weight,
        byte_weight,
    } = *q;
    [
        requests_per_sec,
        append_bytes_per_sec,
        append_records_per_sec,
        read_bytes_per_sec,
        max_inflight_requests,
        max_live_subscriptions,
        max_streams,
        queued_append_bytes,
        max_stored_bytes,
        request_weight,
        byte_weight,
    ]
}

pub(crate) fn scope_set_to_u16(scopes: ScopeSet) -> u16 {
    scopes.iter().fold(0u16, |bits, s| bits | (s as u16))
}

fn push_str(out: &mut Vec<u8>, s: &str) -> anyhow::Result<()> {
    let len = u16::try_from(s.len()).map_err(|_| anyhow::anyhow!("string exceeds u16 length"))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn encode_quotas(out: &mut Vec<u8>, q: &ProjectQuotas) {
    let fields = quota_fields(q);
    let mut bitmap = 0u16;
    for (idx, &val) in fields.iter().enumerate() {
        if val != 0 {
            bitmap |= 1u16 << idx;
        }
    }
    out.extend_from_slice(&bitmap.to_le_bytes());
    for val in fields {
        if val != 0 {
            out.extend_from_slice(&val.to_le_bytes());
        }
    }
}

fn intern_table<T: Eq + std::hash::Hash + Copy>(
    items: &mut Vec<T>,
    index: &mut HashMap<T, u16>,
    value: T,
    label: &str,
) -> anyhow::Result<u16> {
    if let Some(&idx) = index.get(&value) {
        return Ok(idx);
    }
    let idx = u16::try_from(items.len())
        .map_err(|_| anyhow::anyhow!("{label} table exceeded u16 capacity"))?;
    items.push(value);
    index.insert(value, idx);
    Ok(idx)
}

/// Encode `policies` belonging to `partition` into canonical `PSPP` v1 bytes,
/// clearing and reusing `out`.
pub(crate) fn encode_policy_partition_into(
    partition: u8,
    policies: &[&ProjectPolicy],
    out: &mut Vec<u8>,
) -> anyhow::Result<()> {
    out.clear();
    if policies.is_empty() {
        out.extend_from_slice(&empty_policy_partition(partition));
        return Ok(());
    }
    let mut sorted: Vec<&ProjectPolicy> = policies.to_vec();
    sorted.sort_by(|a, b| a.project_id.as_str().cmp(b.project_id.as_str()));
    let count =
        u32::try_from(sorted.len()).map_err(|_| anyhow::anyhow!("policy partition overflow"))?;

    let mut cells: Vec<&str> = Vec::new();
    // mt-lint: allow(name-keyed-map): local cell_id intern table while encoding one PSPP partition
    let mut cell_idx_map: HashMap<&str, u16> = HashMap::new();
    let mut quotas: Vec<&ProjectQuotas> = Vec::new();
    let mut quota_idx_map: HashMap<[u64; 11], u16> = HashMap::new();
    let mut row_indices: Vec<(u16, u16)> = Vec::with_capacity(sorted.len());

    let mut prev: Option<&[u8]> = None;
    for p in &sorted {
        let id_bytes = p.project_id.as_str().as_bytes();
        anyhow::ensure!(
            partition_of(p.project_id.as_str()) == partition,
            "policy {:?} does not belong to partition {partition}",
            p.project_id
        );
        if let Some(last) = prev {
            anyhow::ensure!(
                id_bytes > last,
                "duplicate or unsorted policy {:?}",
                p.project_id
            );
        }
        prev = Some(id_bytes);
        let c_idx = intern_table(&mut cells, &mut cell_idx_map, p.cell_id.as_ref(), "cell")?;
        let q_key = quota_fields(&p.quotas);
        let q_idx = if let Some(&idx) = quota_idx_map.get(&q_key) {
            idx
        } else {
            let idx = u16::try_from(quotas.len())
                .map_err(|_| anyhow::anyhow!("quota table exceeded u16 capacity"))?;
            quotas.push(&p.quotas);
            quota_idx_map.insert(q_key, idx);
            idx
        };
        row_indices.push((c_idx, q_idx));
    }

    let cell_count =
        u16::try_from(cells.len()).map_err(|_| anyhow::anyhow!("cell table exceeded u16"))?;
    let quota_count =
        u16::try_from(quotas.len()).map_err(|_| anyhow::anyhow!("quota table exceeded u16"))?;
    out.extend_from_slice(&POLICY_MAGIC);
    out.push(FORMAT_VERSION);
    out.push(partition);
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&cell_count.to_le_bytes());
    for cell in &cells {
        push_str(out, cell)?;
    }
    out.extend_from_slice(&quota_count.to_le_bytes());
    for q in &quotas {
        encode_quotas(out, q);
    }
    for (p, (c_idx, q_idx)) in sorted.iter().zip(row_indices) {
        push_str(out, p.project_id.as_str())?;
        out.extend_from_slice(&c_idx.to_le_bytes());
        out.extend_from_slice(&q_idx.to_le_bytes());
        let kind_bits: u8 = match p.kind {
            ContainerKind::Streams => 0,
            ContainerKind::Queues => 1,
        };
        let status_bits: u8 = match p.status {
            ProjectStatus::Active => 0,
            ProjectStatus::Suspended => 1,
            ProjectStatus::Deleting => 2,
            ProjectStatus::Deleted => 3,
        };
        out.push(kind_bits | (status_bits << 2));
        out.extend_from_slice(&p.project_policy_version.to_le_bytes());
        out.extend_from_slice(&p.ownership_version.to_le_bytes());
    }
    Ok(())
}

/// Encode `grants` belonging to `partition` into canonical `PSGP` v1 bytes,
/// clearing and reusing `out`.
pub(crate) fn encode_grant_partition_into(
    partition: u8,
    grants: &[&CredentialGrant],
    out: &mut Vec<u8>,
) -> anyhow::Result<()> {
    out.clear();
    if grants.is_empty() {
        out.extend_from_slice(&empty_grant_partition(partition));
        return Ok(());
    }
    let mut sorted: Vec<&CredentialGrant> = grants.to_vec();
    sorted.sort_by(|a, b| a.credential_id.as_ref().cmp(b.credential_id.as_ref()));
    let count =
        u32::try_from(sorted.len()).map_err(|_| anyhow::anyhow!("grant partition overflow"))?;

    out.extend_from_slice(&GRANT_MAGIC);
    out.push(FORMAT_VERSION);
    out.push(partition);
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());

    let mut prev: Option<&[u8]> = None;
    for g in &sorted {
        let cred_bytes = g.credential_id.as_bytes();
        anyhow::ensure!(!cred_bytes.is_empty(), "credential with empty id");
        anyhow::ensure!(
            partition_of(g.credential_id.as_ref()) == partition,
            "credential {:?} does not belong to partition {partition}",
            g.credential_id
        );
        if let Some(last) = prev {
            anyhow::ensure!(
                cred_bytes > last,
                "duplicate or unsorted credential {:?}",
                g.credential_id
            );
        }
        prev = Some(cred_bytes);
        push_str(out, g.credential_id.as_ref())?;
        push_str(out, g.project_id.as_str())?;
        out.extend_from_slice(&g.grant_version.to_le_bytes());
        let status_bits: u8 = match g.status {
            CredentialStatus::Active => 0,
            CredentialStatus::Disabled => 1,
            CredentialStatus::Revoked => 2,
            CredentialStatus::Expired => 3,
        };
        let has_exp = u8::from(g.expires_at.is_some()) << 2;
        let has_prefixes = u8::from(matches!(g.grant, StreamGrant::Prefixes(_))) << 3;
        out.push(status_bits | has_exp | has_prefixes);
        let scope_bits = scope_set_to_u16(g.scopes);
        anyhow::ensure!(
            scope_bits & !KNOWN_SCOPE_MASK == 0,
            "unknown scope bits {scope_bits:#x}"
        );
        out.extend_from_slice(&scope_bits.to_le_bytes());
        if let Some(exp) = g.expires_at {
            out.extend_from_slice(&exp.to_le_bytes());
        }
        if let StreamGrant::Prefixes(prefixes) = &g.grant {
            let raw_refs: Vec<&str> = prefixes
                .iter()
                .map(crate::tenant::CanonicalPrefix::as_str)
                .collect();
            let canonical = crate::tenant::normalize_prefix_set(&raw_refs).map_err(|e| {
                anyhow::anyhow!("credential {:?}: invalid prefixes: {e:?}", g.credential_id)
            })?;
            let prefix_count = u16::try_from(canonical.len())
                .map_err(|_| anyhow::anyhow!("prefix count overflow"))?;
            anyhow::ensure!(
                (1..=64).contains(&prefix_count),
                "credential {:?}: prefix count {prefix_count} out of 1..=64",
                g.credential_id,
            );
            out.extend_from_slice(&prefix_count.to_le_bytes());
            for prefix in &canonical {
                push_str(out, prefix.as_str())?;
            }
        }
    }
    Ok(())
}

/// Partition an in-memory `PolicySnapshot` and return its canonical RFC 6962
/// SHA-256 Merkle root across all 256 `PSPP` v1 partitions.
#[cfg(test)]
pub(crate) fn policy_snapshot_merkle_root(snapshot: &PolicySnapshot) -> [u8; 32] {
    let mut buckets: [Vec<&ProjectPolicy>; PARTITION_COUNT] = std::array::from_fn(|_| Vec::new());
    for p in snapshot.projects.values() {
        buckets[usize::from(partition_of(p.project_id.as_str()))].push(p);
    }
    let mut leaves = [[0u8; 32]; PARTITION_COUNT];
    let mut scratch = Vec::new();
    for p in 0u8..=u8::MAX {
        let bucket = &buckets[usize::from(p)];
        if bucket.is_empty() {
            leaves[usize::from(p)] = empty_policy_sha(p);
            continue;
        }
        if encode_policy_partition_into(p, bucket, &mut scratch).is_ok() {
            leaves[usize::from(p)] = sha2::Sha256::digest(&scratch).into();
        }
    }
    merkle_root(&leaves)
}

/// Partition an in-memory `GrantSnapshot` and return its canonical RFC 6962
/// SHA-256 Merkle root across all 256 `PSGP` v1 partitions.
#[cfg(test)]
pub(crate) fn grant_snapshot_merkle_root(snapshot: &GrantSnapshot) -> [u8; 32] {
    let mut buckets: [Vec<&CredentialGrant>; PARTITION_COUNT] = std::array::from_fn(|_| Vec::new());
    for g in snapshot.credentials.values() {
        buckets[usize::from(partition_of(g.credential_id.as_ref()))].push(g);
    }
    let mut leaves = [[0u8; 32]; PARTITION_COUNT];
    let mut scratch = Vec::new();
    for p in 0u8..=u8::MAX {
        let bucket = &buckets[usize::from(p)];
        if bucket.is_empty() {
            leaves[usize::from(p)] = empty_grant_sha(p);
            continue;
        }
        if encode_grant_partition_into(p, bucket, &mut scratch).is_ok() {
            leaves[usize::from(p)] = sha2::Sha256::digest(&scratch).into();
        }
    }
    merkle_root(&leaves)
}

/// Decode a validated 13-bit scope mask back into `ScopeSet` without touching
/// the by-path frozen `src/tenant.rs`.
#[cfg(test)]
pub(crate) fn scope_set_from_u16(bits: u16) -> anyhow::Result<ScopeSet> {
    anyhow::ensure!(
        bits & !KNOWN_SCOPE_MASK == 0,
        "unknown scope bits {:#x}",
        bits & !KNOWN_SCOPE_MASK
    );
    let mut joined = String::new();
    for scope in crate::tenant::Scope::ALL {
        if bits & (scope as u16) != 0 {
            if !joined.is_empty() {
                joined.push(' ');
            }
            joined.push_str(scope.as_str());
        }
    }
    let (set, unknown) = ScopeSet::parse(&joined);
    anyhow::ensure!(unknown == 0, "unexpected unknown scope in mask");
    Ok(set)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use sha2::Digest;

    use super::{
        PARTITION_COUNT, empty_grant_partition, empty_grant_sha, empty_policy_partition,
        empty_policy_sha, encode_grant_partition_into, encode_policy_partition_into,
        grant_snapshot_merkle_root, merkle_root, partition_of, policy_snapshot_merkle_root,
        scope_set_from_u16, scope_set_to_u16,
    };
    use crate::project_policy::{
        ContainerKind, CredentialGrant, CredentialStatus, GrantSnapshot, PolicySnapshot,
        ProjectPolicy, ProjectQuotas, ProjectStatus,
    };
    use crate::tenant::{CanonicalPrefix, ProjectId, Scope, ScopeSet, StreamGrant};

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn empty_partitions_and_merkle_roots_are_deterministic_and_distinct() {
        assert_eq!(empty_policy_partition(0).len(), 16);
        assert_eq!(empty_grant_partition(0).len(), 12);
        assert_ne!(empty_policy_sha(0), empty_policy_sha(1));
        assert_ne!(empty_grant_sha(0), empty_grant_sha(1));
        assert_ne!(empty_policy_sha(0), empty_grant_sha(0));

        let empty_p_root = policy_snapshot_merkle_root(&PolicySnapshot::empty());
        let empty_g_root = grant_snapshot_merkle_root(&GrantSnapshot::empty());
        assert_ne!(empty_p_root, empty_g_root);

        let p_leaves: [[u8; 32]; PARTITION_COUNT] =
            std::array::from_fn(|p| empty_policy_sha(u8::try_from(p).unwrap()));
        assert_eq!(empty_p_root, merkle_root(&p_leaves));
    }

    #[test]
    fn golden_vectors_for_cross_language_parity() {
        // Pinned vectors verified against TypeScript `deploy/cell-admin` encoder.
        assert_eq!(partition_of("proj_456"), 0x56);
        assert_eq!(partition_of("strcred_123"), 0x6d);

        let p = ProjectPolicy {
            project_id: ProjectId::new("proj_456").unwrap(),
            cell_id: Arc::from("fra-cell-07"),
            project_policy_version: 40,
            ownership_version: 12,
            kind: ContainerKind::Streams,
            status: ProjectStatus::Active,
            quotas: ProjectQuotas {
                requests_per_sec: 176,
                max_inflight_requests: 512,
                ..ProjectQuotas::default()
            },
        };
        let mut p_buf = Vec::new();
        encode_policy_partition_into(partition_of("proj_456"), &[&p], &mut p_buf).unwrap();
        // Header (12) + cell_count(2) + cell(2+11) + quota_count(2) + quota(2+16)
        // + record(2+8 + 2 + 2 + 1 + 8 + 8) = 78 bytes.
        assert_eq!(p_buf.len(), 78);
        assert_eq!(&p_buf[0..4], b"PSPP");
        let p_sha: [u8; 32] = sha2::Sha256::digest(&p_buf).into();
        assert_eq!(
            hex(&p_sha),
            "98c9958e7df57460915eb3e150ebf348452176e27d5263bafaebd8c9bedff092"
        );

        let g = CredentialGrant {
            credential_id: Arc::from("strcred_123"),
            project_id: ProjectId::new("proj_456").unwrap(),
            grant_version: 7,
            status: CredentialStatus::Active,
            scopes: ScopeSet::parse("streams.records.read streams.records.append").0,
            grant: StreamGrant::Prefixes(Arc::from([
                CanonicalPrefix::normalize("customers/acme").unwrap()
            ])),
            expires_at: Some(1_800_000_000),
        };
        let mut g_buf = Vec::new();
        encode_grant_partition_into(partition_of("strcred_123"), &[&g], &mut g_buf).unwrap();
        // Header (12) + cred(2+11) + proj(2+8) + ver(8) + flags(1) + scopes(2)
        // + expires(8) + prefix_count(2) + prefix(2+14) = 72 bytes.
        assert_eq!(g_buf.len(), 72);
        assert_eq!(&g_buf[0..4], b"PSGP");
        let g_sha: [u8; 32] = sha2::Sha256::digest(&g_buf).into();
        assert_eq!(
            hex(&g_sha),
            "937079eaab763977f9ae042cda9d6222f4411c399edc8a7783f5a1011d6efd7c"
        );

        // Scope round-trip covers all 13 scopes and rejects unknown bits.
        for scope in Scope::ALL {
            let bits = scope as u16;
            let decoded = scope_set_from_u16(bits).unwrap();
            assert_eq!(scope_set_to_u16(decoded), bits);
        }
        assert!(scope_set_from_u16(0x2000).is_err());

        // Single-partition update matches full Merkle root computation and TS golden hash.
        let mut leaves: [[u8; 32]; PARTITION_COUNT] =
            std::array::from_fn(|idx| empty_policy_sha(u8::try_from(idx).unwrap()));
        leaves[partition_of("proj_456") as usize] = p_sha;
        let mut snap = PolicySnapshot::empty();
        snap.projects.insert(p.project_id.clone(), p);
        let root = merkle_root(&leaves);
        assert_eq!(policy_snapshot_merkle_root(&snap), root);
        assert_eq!(
            hex(&root),
            "f014c9eae89cf865bdc493db69401a07745b15611818e5b400e589c2bc486e89"
        );
        assert_eq!(
            hex(&empty_policy_partition(0)),
            "50535050010000000000000000000000"
        );
        assert_eq!(hex(&empty_grant_partition(0)), "505347500100000000000000");
    }

    #[test]
    fn encoder_rejects_wrong_partition_and_duplicates() {
        let p = ProjectPolicy {
            project_id: ProjectId::new("proj_456").unwrap(),
            cell_id: Arc::from("cell"),
            project_policy_version: 1,
            ownership_version: 1,
            kind: ContainerKind::Streams,
            status: ProjectStatus::Active,
            quotas: ProjectQuotas::default(),
        };
        let mut buf = Vec::new();
        let wrong_part = partition_of("proj_456").wrapping_add(1);
        assert!(encode_policy_partition_into(wrong_part, &[&p], &mut buf).is_err());
        assert!(
            encode_policy_partition_into(partition_of("proj_456"), &[&p, &p], &mut buf).is_err()
        );
    }
}
