//! Zero-copy flat-buffer decoders and binary-search indexes for canonical
//! `PSPP` v1 (policy) and `PSGP` v1 (credential grant) partitions.
//!
//! Each cached partition holds one `bytes::Bytes` buffer plus a flat `u32`
//! record-offset table (`Box<[u32]>`), validated strictly once on load. Lookups
//! binary-search directly over `&raw[..]` without allocating per-row structs
//! and materialize a `ProjectPolicy` or `CredentialGrant` only for the matched
//! record.

use std::sync::Arc;

use bytes::Bytes;

use super::binary::{
    FORMAT_VERSION, GRANT_MAGIC, KNOWN_SCOPE_MASK, POLICY_MAGIC, partition_of, scope_set_to_u16,
};
use crate::project_policy::{
    ContainerKind, CredentialGrant, CredentialStatus, ProjectPolicy, ProjectQuotas, ProjectStatus,
};
use crate::tenant::{
    ProjectId, Scope, ScopeSet, StreamGrant, normalize_prefix_set, validate_cell_id,
};

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, len: usize) -> anyhow::Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| anyhow::anyhow!("binary partition cursor overflow"))?;
        anyhow::ensure!(end <= self.bytes.len(), "truncated binary partition");
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> anyhow::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn read_u16(&mut self) -> anyhow::Result<u16> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn read_u32(&mut self) -> anyhow::Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_u64(&mut self) -> anyhow::Result<u64> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_i64(&mut self) -> anyhow::Result<i64> {
        let b = self.take(8)?;
        Ok(i64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_str(&mut self) -> anyhow::Result<&'a str> {
        let len = usize::from(self.read_u16()?);
        let raw = self.take(len)?;
        std::str::from_utf8(raw).map_err(|e| anyhow::anyhow!("invalid utf-8 in partition: {e}"))
    }

    fn ensure_eof(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.pos == self.bytes.len(),
            "trailing {} byte(s) in binary partition",
            self.bytes.len() - self.pos
        );
        Ok(())
    }
}

fn decode_quotas(c: &mut Cursor<'_>) -> anyhow::Result<ProjectQuotas> {
    let bitmap = c.read_u16()?;
    anyhow::ensure!(
        bitmap & !0x07ff == 0,
        "unknown quota bitmap bits {:#x}",
        bitmap & !0x07ff
    );
    let mut vals = [0u64; 11];
    for (idx, dst) in vals.iter_mut().enumerate() {
        if bitmap & (1u16 << idx) != 0 {
            let v = c.read_u64()?;
            anyhow::ensure!(v != 0, "non-canonical zero quota value for set bit {idx}");
            *dst = v;
        }
    }
    Ok(ProjectQuotas {
        requests_per_sec: vals[0],
        append_bytes_per_sec: vals[1],
        append_records_per_sec: vals[2],
        read_bytes_per_sec: vals[3],
        max_inflight_requests: vals[4],
        max_live_subscriptions: vals[5],
        max_streams: vals[6],
        queued_append_bytes: vals[7],
        max_stored_bytes: vals[8],
        request_weight: vals[9],
        byte_weight: vals[10],
    })
}

fn decode_kind(bits: u8) -> anyhow::Result<ContainerKind> {
    match bits {
        0 => Ok(ContainerKind::Streams),
        1 => Ok(ContainerKind::Queues),
        other => anyhow::bail!("invalid ContainerKind tag {other}"),
    }
}

fn decode_project_status(bits: u8) -> ProjectStatus {
    match bits {
        0 => ProjectStatus::Active,
        1 => ProjectStatus::Suspended,
        2 => ProjectStatus::Deleting,
        _ => ProjectStatus::Deleted,
    }
}

fn decode_cred_status(bits: u8) -> CredentialStatus {
    match bits {
        0 => CredentialStatus::Active,
        1 => CredentialStatus::Disabled,
        2 => CredentialStatus::Revoked,
        _ => CredentialStatus::Expired,
    }
}

pub(crate) fn scope_set_from_u16(bits: u16) -> anyhow::Result<ScopeSet> {
    anyhow::ensure!(
        bits & !KNOWN_SCOPE_MASK == 0,
        "unknown scope bits {:#x}",
        bits & !KNOWN_SCOPE_MASK
    );
    let mut joined = String::new();
    for scope in Scope::ALL {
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

fn record_id_slice(raw: &[u8], off: u32) -> &[u8] {
    let start = off as usize;
    let len = usize::from(u16::from_le_bytes([raw[start], raw[start + 1]]));
    &raw[start + 2..start + 2 + len]
}

/// Validated flat-buffer policy partition (`PSPP` v1).
#[derive(Clone, Debug)]
pub(crate) struct IndexedPolicyPartition {
    raw: Bytes,
    cells: Box<[Arc<str>]>,
    quotas: Box<[ProjectQuotas]>,
    offsets: Box<[u32]>,
}

impl IndexedPolicyPartition {
    pub(crate) fn decode(expected_partition: u8, raw: Bytes) -> anyhow::Result<Self> {
        let mut c = Cursor::new(&raw);
        anyhow::ensure!(c.take(4)? == POLICY_MAGIC, "bad PSPP magic");
        anyhow::ensure!(c.read_u8()? == FORMAT_VERSION, "unsupported PSPP version");
        let partition = c.read_u8()?;
        anyhow::ensure!(
            partition == expected_partition,
            "PSPP partition mismatch: expected {expected_partition}, got {partition}"
        );
        anyhow::ensure!(c.read_u16()? == 0, "non-zero PSPP reserved field");
        let count = usize::try_from(c.read_u32()?)
            .map_err(|_| anyhow::anyhow!("PSPP record count overflow"))?;

        let cell_count = usize::from(c.read_u16()?);
        let mut cells = Vec::with_capacity(cell_count);
        for _ in 0..cell_count {
            let cell = c.read_str()?;
            validate_cell_id(cell).map_err(|e| anyhow::anyhow!("bad cell_id {cell:?}: {e}"))?;
            cells.push(Arc::<str>::from(cell));
        }

        let quota_count = usize::from(c.read_u16()?);
        let mut quotas = Vec::with_capacity(quota_count);
        for _ in 0..quota_count {
            quotas.push(decode_quotas(&mut c)?);
        }
        if count == 0 {
            anyhow::ensure!(
                cell_count == 0 && quota_count == 0,
                "empty PSPP partition must have empty cell and quota tables"
            );
            c.ensure_eof()?;
            return Ok(Self {
                raw,
                cells: cells.into_boxed_slice(),
                quotas: quotas.into_boxed_slice(),
                offsets: Box::new([]),
            });
        }

        let mut offsets = Vec::with_capacity(count);
        let mut prev: Option<&[u8]> = None;
        for _ in 0..count {
            let rec_off = u32::try_from(c.pos)
                .map_err(|_| anyhow::anyhow!("PSPP partition exceeds 4 GiB"))?;
            let id = c.read_str()?;
            ProjectId::new(id)
                .map_err(|e| anyhow::anyhow!("invalid container_id {id:?} in PSPP: {e}"))?;
            anyhow::ensure!(
                partition_of(id) == expected_partition,
                "policy {id:?} hashed to {} instead of {expected_partition}",
                partition_of(id)
            );
            if let Some(last) = prev {
                anyhow::ensure!(id.as_bytes() > last, "unsorted or duplicate policy {id:?}");
            }
            prev = Some(id.as_bytes());
            let cell_idx = usize::from(c.read_u16()?);
            anyhow::ensure!(
                cell_idx < cells.len(),
                "PSPP cell_idx {cell_idx} out of range"
            );
            let quota_idx = usize::from(c.read_u16()?);
            anyhow::ensure!(
                quota_idx < quotas.len(),
                "PSPP quota_idx {quota_idx} out of range"
            );
            let flags = c.read_u8()?;
            anyhow::ensure!(flags & 0xf0 == 0, "unknown PSPP flags {flags:#x}");
            decode_kind(flags & 0x03)?;
            let _ppv = c.read_u64()?;
            let _ov = c.read_u64()?;
            offsets.push(rec_off);
        }
        c.ensure_eof()?;
        Ok(Self {
            raw,
            cells: cells.into_boxed_slice(),
            quotas: quotas.into_boxed_slice(),
            offsets: offsets.into_boxed_slice(),
        })
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.offsets.len()
    }

    pub(crate) fn approx_bytes(&self) -> u64 {
        (self.raw.len()
            + self.offsets.len() * std::mem::size_of::<u32>()
            + self.cells.len() * 32
            + self.quotas.len() * std::mem::size_of::<ProjectQuotas>()
            + 128) as u64
    }

    fn find_index(&self, project_id: &str) -> Option<usize> {
        let needle = project_id.as_bytes();
        self.offsets
            .binary_search_by(|&off| record_id_slice(&self.raw, off).cmp(needle))
            .ok()
    }

    pub(crate) fn contains(&self, project_id: &str) -> bool {
        self.find_index(project_id).is_some()
    }

    pub(crate) fn get(&self, project_id: &str) -> Option<ProjectPolicy> {
        let idx = self.find_index(project_id)?;
        self.materialize_at(idx).ok()
    }

    fn materialize_at(&self, idx: usize) -> anyhow::Result<ProjectPolicy> {
        let start = self.offsets[idx] as usize;
        let mut c = Cursor::new(&self.raw[start..]);
        let id = c.read_str()?;
        let cell_idx = usize::from(c.read_u16()?);
        let quota_idx = usize::from(c.read_u16()?);
        let flags = c.read_u8()?;
        let project_policy_version = c.read_u64()?;
        let ownership_version = c.read_u64()?;
        Ok(ProjectPolicy {
            project_id: ProjectId::new(id)
                .map_err(|e| anyhow::anyhow!("validated PSPP id failed: {e}"))?,
            cell_id: Arc::clone(&self.cells[cell_idx]),
            project_policy_version,
            ownership_version,
            kind: decode_kind(flags & 0x03)?,
            status: decode_project_status((flags >> 2) & 0x03),
            quotas: self.quotas[quota_idx].clone(),
        })
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = ProjectPolicy> + '_ {
        (0..self.offsets.len()).filter_map(|i| self.materialize_at(i).ok())
    }
}

fn validate_psgp_prefixes<'a>(
    c: &mut Cursor<'a>,
    cred_id: &str,
    prefix_scratch: &mut Vec<&'a str>,
) -> anyhow::Result<()> {
    let p_count = usize::from(c.read_u16()?);
    anyhow::ensure!(
        (1..=64).contains(&p_count),
        "credential {cred_id:?}: PSGP prefix count {p_count} out of 1..=64"
    );
    prefix_scratch.clear();
    for _ in 0..p_count {
        prefix_scratch.push(c.read_str()?);
    }
    let normalized = normalize_prefix_set(prefix_scratch)
        .map_err(|e| anyhow::anyhow!("credential {cred_id:?}: bad PSGP prefixes: {e:?}"))?;
    anyhow::ensure!(
        normalized.len() == prefix_scratch.len()
            && normalized
                .iter()
                .zip(prefix_scratch.iter())
                .all(|(n, r)| n.as_str() == *r),
        "credential {cred_id:?}: non-canonical PSGP prefix list"
    );
    Ok(())
}

/// Validated flat-buffer credential-grant partition (`PSGP` v1).
#[derive(Clone, Debug)]
pub(crate) struct IndexedGrantPartition {
    raw: Bytes,
    offsets: Box<[u32]>,
}

impl IndexedGrantPartition {
    pub(crate) fn decode(expected_partition: u8, raw: Bytes) -> anyhow::Result<Self> {
        let mut c = Cursor::new(&raw);
        anyhow::ensure!(c.take(4)? == GRANT_MAGIC, "bad PSGP magic");
        anyhow::ensure!(c.read_u8()? == FORMAT_VERSION, "unsupported PSGP version");
        let partition = c.read_u8()?;
        anyhow::ensure!(
            partition == expected_partition,
            "PSGP partition mismatch: expected {expected_partition}, got {partition}"
        );
        anyhow::ensure!(c.read_u16()? == 0, "non-zero PSGP reserved field");
        let count = usize::try_from(c.read_u32()?)
            .map_err(|_| anyhow::anyhow!("PSGP record count overflow"))?;

        let mut offsets = Vec::with_capacity(count);
        let mut prev: Option<&[u8]> = None;
        let mut prefix_scratch: Vec<&str> = Vec::new();
        for _ in 0..count {
            let rec_off = u32::try_from(c.pos)
                .map_err(|_| anyhow::anyhow!("PSGP partition exceeds 4 GiB"))?;
            let cred_id = c.read_str()?;
            anyhow::ensure!(!cred_id.is_empty(), "empty credential_id in PSGP");
            anyhow::ensure!(
                partition_of(cred_id) == expected_partition,
                "credential {cred_id:?} hashed to {} instead of {expected_partition}",
                partition_of(cred_id)
            );
            if let Some(last) = prev {
                anyhow::ensure!(
                    cred_id.as_bytes() > last,
                    "unsorted or duplicate credential {cred_id:?}"
                );
            }
            prev = Some(cred_id.as_bytes());
            let proj_id = c.read_str()?;
            ProjectId::new(proj_id)
                .map_err(|e| anyhow::anyhow!("invalid container_id {proj_id:?} in PSGP: {e}"))?;
            let _grant_version = c.read_u64()?;
            let flags = c.read_u8()?;
            anyhow::ensure!(flags & 0xf0 == 0, "unknown PSGP flags {flags:#x}");
            let scope_bits = c.read_u16()?;
            anyhow::ensure!(
                scope_bits & !KNOWN_SCOPE_MASK == 0,
                "unknown scope bits {scope_bits:#x} in PSGP"
            );
            if flags & 0x04 != 0 {
                let _exp = c.read_i64()?;
            }
            if flags & 0x08 != 0 {
                validate_psgp_prefixes(&mut c, cred_id, &mut prefix_scratch)?;
            }
            offsets.push(rec_off);
        }
        c.ensure_eof()?;
        Ok(Self {
            raw,
            offsets: offsets.into_boxed_slice(),
        })
    }

    pub(crate) fn row_count(&self) -> usize {
        self.offsets.len()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.offsets.len()
    }

    pub(crate) fn approx_bytes(&self) -> u64 {
        (self.raw.len() + self.offsets.len() * std::mem::size_of::<u32>() + 128) as u64
    }

    fn find_index(&self, credential_id: &str) -> Option<usize> {
        let needle = credential_id.as_bytes();
        self.offsets
            .binary_search_by(|&off| record_id_slice(&self.raw, off).cmp(needle))
            .ok()
    }

    pub(crate) fn get(&self, credential_id: &str) -> Option<CredentialGrant> {
        let idx = self.find_index(credential_id)?;
        self.materialize_at(idx).ok()
    }

    fn materialize_at(&self, idx: usize) -> anyhow::Result<CredentialGrant> {
        let start = self.offsets[idx] as usize;
        let mut c = Cursor::new(&self.raw[start..]);
        let cred_id = c.read_str()?;
        let proj_id = c.read_str()?;
        let grant_version = c.read_u64()?;
        let flags = c.read_u8()?;
        let scope_bits = c.read_u16()?;
        let expires_at = if flags & 0x04 != 0 {
            Some(c.read_i64()?)
        } else {
            None
        };
        let grant = if flags & 0x08 != 0 {
            let p_count = usize::from(c.read_u16()?);
            let mut raw_prefixes = Vec::with_capacity(p_count);
            for _ in 0..p_count {
                raw_prefixes.push(c.read_str()?);
            }
            let set = normalize_prefix_set(&raw_prefixes)
                .map_err(|e| anyhow::anyhow!("validated PSGP prefix failed: {e:?}"))?;
            StreamGrant::Prefixes(set.into())
        } else {
            StreamGrant::All
        };
        let scopes = scope_set_from_u16(scope_bits)?;
        debug_assert_eq!(scope_set_to_u16(scopes), scope_bits);
        Ok(CredentialGrant {
            credential_id: Arc::from(cred_id),
            project_id: ProjectId::new(proj_id)
                .map_err(|e| anyhow::anyhow!("validated PSGP project_id failed: {e}"))?,
            grant_version,
            status: decode_cred_status(flags & 0x03),
            scopes,
            grant,
            expires_at,
        })
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = CredentialGrant> + '_ {
        (0..self.offsets.len()).filter_map(|i| self.materialize_at(i).ok())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;

    use super::{IndexedGrantPartition, IndexedPolicyPartition};
    use crate::auth_feed::binary::{
        empty_grant_partition, empty_policy_partition, encode_grant_partition_into,
        encode_policy_partition_into, partition_of,
    };
    use crate::project_policy::{
        ContainerKind, CredentialGrant, CredentialStatus, ProjectPolicy, ProjectQuotas,
        ProjectStatus,
    };
    use crate::tenant::{ProjectId, ScopeSet, StreamGrant, normalize_prefix_set};

    #[test]
    fn policy_and_grant_partitions_roundtrip_and_reject_corruption() {
        let p_id = ProjectId::new("proj_456").unwrap();
        let part_p = partition_of(p_id.as_str());
        let policy = ProjectPolicy {
            project_id: p_id.clone(),
            cell_id: Arc::from("fra-cell-07"),
            project_policy_version: 40,
            ownership_version: 12,
            kind: ContainerKind::Queues,
            status: ProjectStatus::Suspended,
            quotas: ProjectQuotas {
                requests_per_sec: 176,
                max_stored_bytes: 1_000_000,
                byte_weight: 3,
                ..ProjectQuotas::default()
            },
        };
        let mut p_buf = Vec::new();
        encode_policy_partition_into(part_p, &[&policy], &mut p_buf).unwrap();
        let idx_p = IndexedPolicyPartition::decode(part_p, Bytes::from(p_buf.clone())).unwrap();
        assert_eq!(idx_p.len(), 1);
        assert!(idx_p.contains("proj_456"));
        assert!(!idx_p.contains("proj_missing"));
        assert_eq!(idx_p.get("proj_456").unwrap(), policy);
        assert_eq!(idx_p.iter().collect::<Vec<_>>(), vec![policy]);

        // Reject trailing byte, wrong partition, bad magic, truncated buffer.
        let mut trailing = p_buf.clone();
        trailing.push(0);
        assert!(IndexedPolicyPartition::decode(part_p, Bytes::from(trailing)).is_err());
        assert!(
            IndexedPolicyPartition::decode(part_p.wrapping_add(1), Bytes::from(p_buf.clone()))
                .is_err()
        );
        let mut bad_magic = p_buf.clone();
        bad_magic[0] = b'X';
        assert!(IndexedPolicyPartition::decode(part_p, Bytes::from(bad_magic)).is_err());
        assert!(
            IndexedPolicyPartition::decode(part_p, Bytes::from(p_buf[..p_buf.len() - 1].to_vec()))
                .is_err()
        );

        // Empty partitions decode to 0 rows.
        let empty_p =
            IndexedPolicyPartition::decode(0, Bytes::copy_from_slice(&empty_policy_partition(0)))
                .unwrap();
        assert_eq!(empty_p.len(), 0);
        let empty_g =
            IndexedGrantPartition::decode(0, Bytes::copy_from_slice(&empty_grant_partition(0)))
                .unwrap();
        assert_eq!(empty_g.len(), 0);

        // Grant round-trip with prefixes and expiry.
        let g_part = partition_of("strcred_123");
        let grant = CredentialGrant {
            credential_id: Arc::from("strcred_123"),
            project_id: p_id,
            grant_version: 9,
            status: CredentialStatus::Revoked,
            scopes: ScopeSet::parse("streams.records.read streams.records.append").0,
            grant: StreamGrant::Prefixes(normalize_prefix_set(&["a/b", "z"]).unwrap().into()),
            expires_at: Some(1_800_000_000),
        };
        let mut g_buf = Vec::new();
        encode_grant_partition_into(g_part, &[&grant], &mut g_buf).unwrap();
        let idx_g = IndexedGrantPartition::decode(g_part, Bytes::from(g_buf.clone())).unwrap();
        assert_eq!(idx_g.len(), 1);
        let got = idx_g.get("strcred_123").unwrap();
        assert_eq!(got.credential_id, grant.credential_id);
        assert_eq!(got.project_id, grant.project_id);
        assert_eq!(got.grant_version, grant.grant_version);
        assert_eq!(got.status, grant.status);
        assert_eq!(got.scopes, grant.scopes);
        match (&got.grant, &grant.grant) {
            (StreamGrant::Prefixes(a), StreamGrant::Prefixes(b)) => assert_eq!(a, b),
            _ => panic!("expected matching prefix grants"),
        }
        assert_eq!(got.expires_at, grant.expires_at);
        assert!(idx_g.get("strcred_other").is_none());

        // Reject unknown scope bits in PSGP.
        let mut bad_scope = g_buf;
        let scope_pos = 12 + 2 + 11 + 2 + 8 + 8 + 1;
        bad_scope[scope_pos + 1] |= 0x80;
        assert!(IndexedGrantPartition::decode(g_part, Bytes::from(bad_scope)).is_err());
    }
}
