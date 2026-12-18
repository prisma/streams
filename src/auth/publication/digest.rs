//! Commutative, $O(1)$-updatable multiset digest for auth policy and grant
//! snapshots.
//!
//! Each entry hashes its canonical binary fields with domain separation via
//! SHA-256 into four `u64` lanes, and the snapshot accumulates the multiset
//! sum modulo $2^{64}$ per lane alongside the entry count. Finalization hashes
//! `(count, lanes)` with SHA-256 so the resulting 32-byte digest is:
//! - order-independent without allocating or sorting an $O(N)$ index buffer,
//! - non-cancelling on duplicate elements (unlike XOR), and
//! - incrementally updatable in $O(1)$ per added/removed entry or partition.

use sha2::Digest;

use crate::project_policy::{
    ContainerKind, CredentialGrant, CredentialStatus, ProjectPolicy, ProjectQuotas, ProjectStatus,
};
use crate::tenant::{ScopeSet, StreamGrant};

const POLICY_DOMAIN: &[u8] = b"streams-auth-policy-v1\0";
const GRANT_DOMAIN: &[u8] = b"streams-auth-grant-v1\0";
const MULTISET_DOMAIN: &[u8] = b"streams-auth-multiset-v1\0";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct MultisetDigest {
    count: u64,
    lanes: [u64; 4],
}

impl MultisetDigest {
    pub(crate) const fn empty() -> Self {
        Self {
            count: 0,
            lanes: [0; 4],
        }
    }

    pub(crate) fn add_entry(&mut self, entry: [u64; 4]) {
        self.count = self.count.wrapping_add(1);
        for (acc, lane) in self.lanes.iter_mut().zip(entry) {
            *acc = acc.wrapping_add(lane);
        }
    }

    #[cfg(test)]
    pub(crate) fn remove_entry(&mut self, entry: [u64; 4]) {
        self.count = self.count.wrapping_sub(1);
        for (acc, lane) in self.lanes.iter_mut().zip(entry) {
            *acc = acc.wrapping_sub(lane);
        }
    }

    pub(crate) fn add_policy(&mut self, policy: &ProjectPolicy) {
        self.add_entry(policy_entry_hash(policy));
    }

    #[cfg(test)]
    pub(crate) fn remove_policy(&mut self, policy: &ProjectPolicy) {
        self.remove_entry(policy_entry_hash(policy));
    }

    pub(crate) fn add_grant(&mut self, grant: &CredentialGrant) {
        self.add_entry(grant_entry_hash(grant));
    }

    #[cfg(test)]
    pub(crate) fn remove_grant(&mut self, grant: &CredentialGrant) {
        self.remove_entry(grant_entry_hash(grant));
    }

    #[cfg(test)]
    pub(crate) fn combine(&mut self, other: Self) {
        self.count = self.count.wrapping_add(other.count);
        for (acc, lane) in self.lanes.iter_mut().zip(other.lanes) {
            *acc = acc.wrapping_add(lane);
        }
    }

    #[cfg(test)]
    pub(crate) fn subtract(&mut self, other: Self) {
        self.count = self.count.wrapping_sub(other.count);
        for (acc, lane) in self.lanes.iter_mut().zip(other.lanes) {
            *acc = acc.wrapping_sub(lane);
        }
    }

    pub(crate) fn finalize(&self) -> [u8; 32] {
        let mut h = sha2::Sha256::new();
        h.update(MULTISET_DOMAIN);
        h.update(self.count.to_le_bytes());
        for lane in self.lanes {
            h.update(lane.to_le_bytes());
        }
        h.finalize().into()
    }
}

fn digest_to_lanes(bytes: [u8; 32]) -> [u64; 4] {
    [
        u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]),
        u64::from_le_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]),
        u64::from_le_bytes([
            bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22], bytes[23],
        ]),
        u64::from_le_bytes([
            bytes[24], bytes[25], bytes[26], bytes[27], bytes[28], bytes[29], bytes[30], bytes[31],
        ]),
    ]
}

fn hash_str(h: &mut sha2::Sha256, s: &str) {
    h.update((s.len() as u64).to_le_bytes());
    h.update(s.as_bytes());
}

fn hash_quotas(h: &mut sha2::Sha256, q: &ProjectQuotas) {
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
    for v in [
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
    ] {
        h.update(v.to_le_bytes());
    }
}

pub(crate) fn policy_entry_hash(policy: &ProjectPolicy) -> [u64; 4] {
    let ProjectPolicy {
        project_id,
        cell_id,
        project_policy_version,
        ownership_version,
        kind,
        status,
        quotas,
    } = policy;
    let mut h = sha2::Sha256::new();
    h.update(POLICY_DOMAIN);
    hash_str(&mut h, project_id.as_str());
    hash_str(&mut h, cell_id);
    h.update(project_policy_version.to_le_bytes());
    h.update(ownership_version.to_le_bytes());
    let kind_tag: u8 = match kind {
        ContainerKind::Streams => 0,
        ContainerKind::Queues => 1,
    };
    let status_tag: u8 = match status {
        ProjectStatus::Active => 0,
        ProjectStatus::Suspended => 1,
        ProjectStatus::Deleting => 2,
        ProjectStatus::Deleted => 3,
    };
    h.update([kind_tag, status_tag]);
    hash_quotas(&mut h, quotas);
    digest_to_lanes(h.finalize().into())
}

pub(crate) fn grant_entry_hash(grant: &CredentialGrant) -> [u64; 4] {
    let CredentialGrant {
        credential_id,
        project_id,
        grant_version,
        status,
        scopes,
        grant: stream_grant,
        expires_at,
    } = grant;
    let mut h = sha2::Sha256::new();
    h.update(GRANT_DOMAIN);
    hash_str(&mut h, credential_id);
    hash_str(&mut h, project_id.as_str());
    h.update(grant_version.to_le_bytes());
    let status_tag: u8 = match status {
        CredentialStatus::Active => 0,
        CredentialStatus::Disabled => 1,
        CredentialStatus::Revoked => 2,
        CredentialStatus::Expired => 3,
    };
    h.update([status_tag]);
    let scope_bits = scope_set_bits(*scopes);
    h.update(scope_bits.to_le_bytes());
    match stream_grant {
        StreamGrant::All => h.update([0u8]),
        StreamGrant::Prefixes(prefixes) => {
            h.update([1u8]);
            h.update((prefixes.len() as u64).to_le_bytes());
            for prefix in prefixes.iter() {
                hash_str(&mut h, prefix.as_str());
            }
        }
    }
    match expires_at {
        None => h.update([0u8]),
        Some(ts) => {
            h.update([1u8]);
            h.update(ts.to_le_bytes());
        }
    }
    digest_to_lanes(h.finalize().into())
}

fn scope_set_bits(scopes: ScopeSet) -> u64 {
    scopes.iter().fold(0u64, |bits, s| bits | (s as u64))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::MultisetDigest;
    use crate::project_policy::{
        ContainerKind, CredentialGrant, CredentialStatus, ProjectPolicy, ProjectQuotas,
        ProjectStatus,
    };
    use crate::tenant::{ProjectId, ScopeSet, StreamGrant};

    fn sample_policy(id: &str, version: u64) -> ProjectPolicy {
        ProjectPolicy {
            project_id: ProjectId::new(id).unwrap(),
            cell_id: Arc::from("cell-a"),
            project_policy_version: version,
            ownership_version: version,
            kind: ContainerKind::Streams,
            status: ProjectStatus::Active,
            quotas: ProjectQuotas::default(),
        }
    }

    fn sample_grant(id: &str, project: &str, version: u64) -> CredentialGrant {
        CredentialGrant {
            credential_id: Arc::from(id),
            project_id: ProjectId::new(project).unwrap(),
            grant_version: version,
            status: CredentialStatus::Active,
            scopes: ScopeSet::parse("streams.records.read").0,
            grant: StreamGrant::All,
            expires_at: None,
        }
    }

    #[test]
    fn permutation_invariance_and_incremental_path_independence() {
        let a = sample_policy("proj-a", 1);
        let b = sample_policy("proj-b", 2);
        let c = sample_policy("proj-c", 3);
        let mut b_v3 = b.clone();
        b_v3.project_policy_version = 3;
        b_v3.status = ProjectStatus::Suspended;

        let mut forward = MultisetDigest::empty();
        forward.add_policy(&a);
        forward.add_policy(&b);
        forward.add_policy(&c);

        let mut reverse = MultisetDigest::empty();
        reverse.add_policy(&c);
        reverse.add_policy(&a);
        reverse.add_policy(&b);
        assert_eq!(forward, reverse);
        assert_eq!(forward.finalize(), reverse.finalize());

        // Incremental update (replace b -> b_v3, remove c) matches fresh full build.
        let mut incremental = forward;
        incremental.remove_policy(&b);
        incremental.add_policy(&b_v3);
        incremental.remove_policy(&c);

        let mut fresh = MultisetDigest::empty();
        fresh.add_policy(&a);
        fresh.add_policy(&b_v3);
        assert_eq!(incremental, fresh);
        assert_eq!(incremental.finalize(), fresh.finalize());
    }

    #[test]
    fn multiset_addition_does_not_cancel_duplicates_and_partitions_compose() {
        let g1 = sample_grant("cred-1", "proj-a", 1);
        let g2 = sample_grant("cred-2", "proj-b", 1);
        let g2_new = sample_grant("cred-2", "proj-b", 2);

        let mut dup = MultisetDigest::empty();
        dup.add_grant(&g1);
        dup.add_grant(&g1);
        assert_ne!(dup, MultisetDigest::empty());
        assert_ne!(dup.finalize(), MultisetDigest::empty().finalize());
        dup.remove_grant(&g1);
        dup.remove_grant(&g1);
        assert_eq!(dup, MultisetDigest::empty());

        let mut part0 = MultisetDigest::empty();
        part0.add_grant(&g1);
        let mut part1_old = MultisetDigest::empty();
        part1_old.add_grant(&g2);
        let mut part1_new = MultisetDigest::empty();
        part1_new.add_grant(&g2_new);

        let mut whole = MultisetDigest::empty();
        whole.combine(part0);
        whole.combine(part1_old);
        whole.subtract(part1_old);
        whole.combine(part1_new);

        let mut expected = MultisetDigest::empty();
        expected.add_grant(&g1);
        expected.add_grant(&g2_new);
        assert_eq!(whole, expected);
        assert_eq!(whole.finalize(), expected.finalize());
    }
}
