//! Monotonic authentication feed publication.
//!
//! Retained version history, full snapshots and subscriber generations commit
//! under one lock. Every check runs before the first mutation; rejected feeds
//! cannot change authorization, refresh its age, or announce a generation.
//!
//! Monotonic publication (review item 2, authorization P0): a stale or
//! out-of-order feed must never restore an earlier authorization state — an
//! earlier generation, a revoked credential, a removed scope, a retired
//! signing key. Each publish REFUSES a snapshot that would move any version
//! backward; the refused snapshot is dropped, the current one keeps aging
//! toward the §7.1 staleness refusal, and the refresher logs the refusal.
//! Entries ABSENT from the new snapshot are removals (fail-closed); versions
//! are only comparable while an entry is present on both sides, so the FEED
//! must not resurrect removed entries at lower versions — recorded as the
//! feed contract.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::ceiling::CellCeiling;
use super::{AuthService, JwksKey, JwksSnapshot};
use crate::project_policy::{
    CredentialGrant, CredentialStatus, GrantSnapshot, PolicySnapshot, ProjectPolicy,
};

const HIGH_WATER_MAX: usize = 65_536;

/// Per-project omission tombstone (SR-4 + SR2 finding 2). Live projects stay in
/// `AuthService.projects`, which already holds their monotonic high-water
/// versions, `kind`, and full content; this table stores only entries omitted
/// from a full snapshot so reintroduction requires a strictly newer version and
/// the same `ContainerKind`.
#[derive(Clone, Debug)]
struct ProjHw {
    /// `(ownership_version, policy_version)` at omission.
    o_hw: u64,
    p_hw: u64,
    kind: crate::project_policy::ContainerKind,
}

/// Per-credential omission tombstone (SR-4 + SR2 finding 2). Live credentials
/// stay in `AuthService.credentials`; this table stores only entries omitted
/// from a full snapshot.
#[derive(Clone, Debug)]
struct CredHw {
    /// `grant_version` at omission.
    v_hw: u64,
    /// `grant_version` if the omitted credential was non-Active (revoked/disabled/expired).
    dead: Option<u64>,
}

#[derive(Debug)]
struct FeedReadGate(Arc<tokio::sync::Semaphore>);

impl Default for FeedReadGate {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::Semaphore::new(1)))
    }
}

/// PROCESS-LOCAL, BOUNDED (`HIGH_WATER_MAX` FIFO). The durable
/// security guarantee is the Control-Plane feed contract (versions
/// only move forward; full snapshots); this table is defense in depth
/// against a MISBEHAVING PUBLISHER within one process lifetime — a
/// restart or FIFO eviction resets it, deliberately and documented.
#[derive(Default, Debug)]
pub(super) struct HighWater {
    projects: std::collections::HashMap<crate::tenant::ProjectId, ProjHw>,
    p_order: std::collections::VecDeque<crate::tenant::ProjectId>,
    // mt-lint: allow(name-keyed-map): credential id (feed high-water table)
    credentials: std::collections::HashMap<Arc<str>, CredHw>,
    c_order: std::collections::VecDeque<Arc<str>>,
    /// SR3-3: every kid EVER seen, with its material fingerprint and
    /// whether it has been retired (omitted from a full snapshot). A
    /// retired kid never returns, at ANY generation; a known kid never
    /// changes material.
    // mt-lint: allow(name-keyed-map): JWKS key id (kid), not stream identity
    kids: std::collections::HashMap<String, KidHw>,
    k_order: std::collections::VecDeque<String>,
    /// SR3-3: per-feed (generation, canonical digest) of the LAST
    /// accepted snapshot — the same generation must always carry the
    /// same digest (catches an entry ADDED under a published
    /// generation, which per-ID checks cannot see).
    jwks_gen: Option<(u64, [u8; 32])>,
    policy_gen: Option<(u64, [u8; 32])>,
    grant_gen: Option<(u64, [u8; 32])>,
    /// File SHA-256 paired with the slot's publication sequence when the
    /// currently published snapshot came directly from a file feed.
    policy_file_sha: Option<([u8; 32], u64)>,
    grant_file_sha: Option<([u8; 32], u64)>,
    /// Serializes blocking feed file parses so a timed-out parse cannot
    /// overlap in memory with a subsequent pass or sibling feed.
    feed_read_gate: FeedReadGate,
}

#[derive(Clone, Debug)]
struct KidHw {
    fp: [u8; 32],
    alg_dbg: String,
    retired: bool,
}

/// Streams `std::fmt::Write` directly into a `Sha256` hasher without
/// materializing intermediate `String` buffers.
#[cfg(test)]
struct ShaWriter<'a>(&'a mut sha2::Sha256);

#[cfg(test)]
impl std::fmt::Write for ShaWriter<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        use sha2::Digest;
        self.0.update(s.as_bytes());
        Ok(())
    }
}

/// Canonical semantic fingerprint for test history comparison.
#[cfg(test)]
fn feed_fp(debug: impl std::fmt::Debug) -> [u8; 32] {
    use sha2::Digest;
    use std::fmt::Write;
    let mut h = sha2::Sha256::new();
    if let Err(error) = write!(ShaWriter(&mut h), "{debug:?}") {
        tracing::error!(?error, "sha256 debug format failed");
    }
    h.finalize().into()
}

fn hash_str(h: &mut sha2::Sha256, s: &str) {
    use sha2::Digest;
    h.update((s.len() as u64).to_le_bytes());
    h.update(s.as_bytes());
}

fn hash_quotas(h: &mut sha2::Sha256, q: &crate::project_policy::ProjectQuotas) {
    use sha2::Digest;
    let crate::project_policy::ProjectQuotas {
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

fn hash_policy(h: &mut sha2::Sha256, policy: &ProjectPolicy) {
    use crate::project_policy::{ContainerKind, ProjectStatus};
    use sha2::Digest;
    let ProjectPolicy {
        project_id,
        cell_id,
        project_policy_version,
        ownership_version,
        kind,
        status,
        quotas,
    } = policy;
    hash_str(h, project_id.as_str());
    hash_str(h, cell_id);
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
    hash_quotas(h, quotas);
}

fn hash_grant(h: &mut sha2::Sha256, grant: &CredentialGrant) {
    use crate::project_policy::CredentialStatus;
    use crate::tenant::StreamGrant;
    use sha2::Digest;
    let CredentialGrant {
        credential_id,
        project_id,
        grant_version,
        status,
        scopes,
        grant: stream_grant,
        expires_at,
    } = grant;
    hash_str(h, credential_id);
    hash_str(h, project_id.as_str());
    h.update(grant_version.to_le_bytes());
    let status_tag: u8 = match status {
        CredentialStatus::Active => 0,
        CredentialStatus::Disabled => 1,
        CredentialStatus::Revoked => 2,
        CredentialStatus::Expired => 3,
    };
    h.update([status_tag]);
    let scope_bits = scopes.iter().fold(0u64, |bits, s| bits | (s as u64));
    h.update(scope_bits.to_le_bytes());
    match stream_grant {
        StreamGrant::All => h.update([0u8]),
        StreamGrant::Prefixes(prefixes) => {
            h.update([1u8]);
            h.update((prefixes.len() as u64).to_le_bytes());
            for prefix in prefixes.iter() {
                hash_str(h, prefix.as_str());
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
}

/// Canonical digest over a map's entries sorted by key, hashed directly as
/// length-prefixed binary fields without `core::fmt::Debug` formatting.
fn sorted_entries_digest<K: Ord, V>(
    entries: impl Iterator<Item = (K, V)>,
    mut hash_value: impl FnMut(&mut sha2::Sha256, V),
) -> [u8; 32] {
    use sha2::Digest;
    let mut rows: Vec<(K, V)> = entries.collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    let mut h = sha2::Sha256::new();
    h.update((rows.len() as u64).to_le_bytes());
    for (_, value) in rows {
        hash_value(&mut h, value);
    }
    h.finalize().into()
}

impl PolicySnapshot {
    fn content_digest(&self) -> [u8; 32] {
        sorted_entries_digest(
            self.projects.iter().map(|(k, v)| (k.as_str(), v)),
            hash_policy,
        )
    }
}

impl GrantSnapshot {
    fn content_digest(&self) -> [u8; 32] {
        sorted_entries_digest(
            self.credentials.iter().map(|(k, v)| (k.as_ref(), v)),
            hash_grant,
        )
    }
}

impl ProjHw {
    fn check(&self, np: &ProjectPolicy) -> Result<(), &'static str> {
        if np.ownership_version < self.o_hw {
            return Err("generation below high-water");
        }
        if np.project_policy_version < self.p_hw {
            return Err("policy_version below high-water");
        }
        if np.kind != self.kind {
            return Err("kind changed");
        }
        if np.ownership_version <= self.o_hw && np.project_policy_version <= self.p_hw {
            return Err("omitted project reintroduced without a newer version (SR2 tombstone)");
        }
        Ok(())
    }
}

fn check_projects_transition(op: &ProjectPolicy, np: &ProjectPolicy) -> Result<(), &'static str> {
    if np.ownership_version < op.ownership_version {
        return Err("generation regressed");
    }
    if np.project_policy_version < op.project_policy_version {
        return Err("policy_version regressed");
    }
    if np.kind != op.kind {
        return Err("kind changed");
    }
    if (np.ownership_version, np.project_policy_version)
        == (op.ownership_version, op.project_policy_version)
        && np != op
    {
        return Err("same project version with different content");
    }
    Ok(())
}

impl CredHw {
    fn check(&self, nc: &CredentialGrant) -> Result<(), &'static str> {
        if nc.grant_version < self.v_hw {
            return Err("grant_version below high-water");
        }
        if nc.status == CredentialStatus::Active && self.dead.is_some_and(|d| nc.grant_version <= d)
        {
            return Err("revoked credential reactivated without a newer grant_version");
        }
        if nc.grant_version <= self.v_hw {
            return Err(
                "omitted credential reintroduced without a newer grant_version (SR2 tombstone)",
            );
        }
        Ok(())
    }
}

fn same_stream_grant(a: &crate::tenant::StreamGrant, b: &crate::tenant::StreamGrant) -> bool {
    match (a, b) {
        (crate::tenant::StreamGrant::All, crate::tenant::StreamGrant::All) => true,
        (crate::tenant::StreamGrant::Prefixes(x), crate::tenant::StreamGrant::Prefixes(y)) => {
            x == y
        }
        (crate::tenant::StreamGrant::All, crate::tenant::StreamGrant::Prefixes(_))
        | (crate::tenant::StreamGrant::Prefixes(_), crate::tenant::StreamGrant::All) => false,
    }
}

fn same_credential_grant(a: &CredentialGrant, b: &CredentialGrant) -> bool {
    a.credential_id == b.credential_id
        && a.project_id == b.project_id
        && a.grant_version == b.grant_version
        && a.status == b.status
        && a.scopes == b.scopes
        && same_stream_grant(&a.grant, &b.grant)
        && a.expires_at == b.expires_at
}

fn check_credentials_transition(
    oc: &CredentialGrant,
    nc: &CredentialGrant,
) -> Result<(), &'static str> {
    if nc.grant_version < oc.grant_version {
        return Err("grant_version regressed");
    }
    if !matches!(oc.status, CredentialStatus::Active)
        && nc.status == CredentialStatus::Active
        && nc.grant_version <= oc.grant_version
    {
        // Un-revocation is an explicit act, never a replay:
        // it must arrive under a STRICTLY newer version.
        return Err("revoked credential reactivated without a newer grant_version");
    }
    if nc.grant_version == oc.grant_version && !same_credential_grant(oc, nc) {
        return Err("same grant_version with different content");
    }
    Ok(())
}

impl KidHw {
    fn check(&self, key: &JwksKey) -> Result<(), &'static str> {
        if self.retired {
            return Err("retired kid reintroduced (SR3 tombstone)");
        }
        if self.fp != key.fp || self.alg_dbg != format!("{:?}", key.alg) {
            return Err("kid rebound to different key material or audience");
        }
        Ok(())
    }
}

fn jwks_digest(snapshot: &JwksSnapshot) -> [u8; 32] {
    use sha2::Digest;
    let mut kids: Vec<_> = snapshot
        .keys
        .iter()
        .map(|(k, v)| (k.clone(), format!("{:?}", v.alg), v.fp))
        .collect();
    kids.sort();
    let mut h = sha2::Sha256::new();
    for (k, a, fp) in &kids {
        h.update(k.as_bytes());
        h.update([0u8]);
        h.update(a.as_bytes());
        h.update([0u8]);
        h.update(fp);
    }
    let out: [u8; 32] = h.finalize().into();
    out
}

impl HighWater {
    fn tombstone_project(&mut self, pid: &crate::tenant::ProjectId, op: &ProjectPolicy) {
        if let Some(entry) = self.projects.get_mut(pid) {
            entry.o_hw = entry.o_hw.max(op.ownership_version);
            entry.p_hw = entry.p_hw.max(op.project_policy_version);
            return;
        }
        while self.projects.len() >= HIGH_WATER_MAX {
            let Some(old) = self.p_order.pop_front() else {
                break;
            };
            self.projects.remove(&old);
        }
        self.projects.insert(
            pid.clone(),
            ProjHw {
                o_hw: op.ownership_version,
                p_hw: op.project_policy_version,
                kind: op.kind,
            },
        );
        self.p_order.push_back(pid.clone());
    }

    fn tombstone_credential(&mut self, id: &Arc<str>, oc: &CredentialGrant) {
        let dead = (!matches!(oc.status, CredentialStatus::Active)).then_some(oc.grant_version);
        if let Some(entry) = self.credentials.get_mut(id) {
            entry.v_hw = entry.v_hw.max(oc.grant_version);
            if let Some(d) = dead {
                entry.dead = Some(entry.dead.map_or(d, |prev| prev.max(d)));
            }
            return;
        }
        while self.credentials.len() >= HIGH_WATER_MAX {
            let Some(old) = self.c_order.pop_front() else {
                break;
            };
            self.credentials.remove(&old);
        }
        self.credentials.insert(
            id.clone(),
            CredHw {
                v_hw: oc.grant_version,
                dead,
            },
        );
        self.c_order.push_back(id.clone());
    }

    fn update_policies(&mut self, cur: &PolicySnapshot, next: &PolicySnapshot) {
        for pid in next.projects.keys() {
            self.projects.remove(pid);
        }
        for (pid, op) in &cur.projects {
            if !next.projects.contains_key(pid) {
                self.tombstone_project(pid, op);
            }
        }
    }

    fn update_grants(&mut self, cur: &GrantSnapshot, next: &GrantSnapshot) {
        for id in next.credentials.keys() {
            self.credentials.remove(id);
        }
        for (id, oc) in &cur.credentials {
            if !next.credentials.contains_key(id) {
                self.tombstone_credential(id, oc);
            }
        }
    }
}

impl AuthService {
    /// Publish a full key set. One key material signs for one audience
    /// whatever kid names it (isolation review F2): a set that names one
    /// public key under both audiences is refused before the monotonic
    /// checks, and the published set stays.
    pub(crate) fn publish_jwks(&self, snapshot: JwksSnapshot) -> Result<(), &'static str> {
        if super::audience_shared(&snapshot.keys).is_some() {
            return Err("one key material published under two audiences");
        }
        self.commit_jwks(snapshot)
    }

    #[expect(
        clippy::unwrap_used,
        reason = "AuthService publication; poisoned history may be partially changed; recovering could restore revoked authority"
    )]
    fn commit_jwks(&self, snapshot: JwksSnapshot) -> Result<(), &'static str> {
        let mut hw = self.high_water.lock().unwrap();
        let cur = self.jwks.load();
        if snapshot.feed_version < cur.feed_version {
            return Err("jwks feed_version regressed");
        }
        // SR3-3 (round-3 finding 3): signing-key lifecycle rules —
        //   * a kid names ONE algorithm, ONE public key, ONE audience forever;
        //   * once omitted from a full snapshot, a kid is RETIRED and
        //     never returns, at ANY later generation;
        //   * the same generation always carries the same canonical
        //     digest (identical replay ok; content drift refused).
        // ALL checks run before ANY mutation.
        let digest = jwks_digest(&snapshot);
        if let Some((g, d)) = hw.jwks_gen
            && snapshot.feed_version == g
            && digest != d
        {
            return Err("same jwks generation with a different key set");
        }
        for (kid, key) in &snapshot.keys {
            if let Some(k) = hw.kids.get(kid.as_str()) {
                k.check(key)?;
            }
        }
        for (kid, key) in &snapshot.keys {
            if hw.kids.contains_key(kid.as_str()) {
                continue;
            }
            if hw.kids.len() >= HIGH_WATER_MAX
                && let Some(old) = hw.k_order.pop_front()
            {
                hw.kids.remove(&old);
            }
            hw.kids.insert(
                kid.clone(),
                KidHw {
                    fp: key.fp,
                    alg_dbg: format!("{:?}", key.alg),
                    retired: false,
                },
            );
            hw.k_order.push_back(kid.clone());
        }
        // Retire every kid the FULL snapshot dropped.
        for kid in cur.keys.keys() {
            if !snapshot.keys.contains_key(kid)
                && let Some(k) = hw.kids.get_mut(kid.as_str())
            {
                k.retired = true;
            }
        }
        hw.jwks_gen = Some((snapshot.feed_version, digest));
        self.jwks.store(Arc::new(snapshot));
        self.unknown_kid_seen.store(0, Ordering::Relaxed);
        self.published();
        drop(hw);
        Ok(())
    }

    /// Install the cell's ceiling (boot, from `CellCeiling::of_config`; the
    /// test rigs, from their own bounds). Refused once a policy snapshot
    /// was published, so no snapshot escapes the ceiling.
    pub(crate) fn install_cell_ceiling(&self, ceiling: CellCeiling) -> Result<(), CellCeiling> {
        self.cell_ceiling.set(ceiling)
    }

    /// The ceiling every policy snapshot is published through.
    pub(super) fn cell_ceiling(&self) -> &CellCeiling {
        self.cell_ceiling.get_or_init(CellCeiling::dedicated)
    }

    /// Publish a full policy snapshot as this cell serves it: no project
    /// that takes a reserved identity (shared-cells L2), every other one at
    /// its effective quotas (H1), then the monotonic checks.
    pub(crate) fn publish_policies(&self, snapshot: PolicySnapshot) -> Result<(), &'static str> {
        let ceiling = self.cell_ceiling();
        let (served, dropped) = ceiling.apply(snapshot);
        self.commit_policies(served)?;
        ceiling.published(dropped);
        Ok(())
    }

    #[expect(
        clippy::unwrap_used,
        reason = "AuthService publication; poisoned history may be partially changed; recovering could restore revoked authority"
    )]
    fn commit_policies(&self, snapshot: PolicySnapshot) -> Result<(), &'static str> {
        let mut hw = self.high_water.lock().unwrap();
        let cur = self.projects.load();
        if snapshot.feed_version < cur.feed_version {
            return Err("policy feed_version regressed");
        }
        // SR-4 + SR2 finding 2: versions are compared against the
        // retained HIGH-WATER marks; an OMISSION from a full snapshot
        // tombstones the entry at its last version pair (strictly
        // newer to reintroduce); an EQUAL version pair must carry
        // IDENTICAL content. ALL checks run before ANY mutation — a
        // refused snapshot leaves no trace.
        // SR3-3: the same policy generation must carry the same
        // canonical digest — a NEW project slipped under an
        // already-published generation is invisible to per-ID checks.
        let digest = snapshot.content_digest();
        if let Some((g, d)) = hw.policy_gen
            && snapshot.feed_version == g
            && digest != d
        {
            return Err("same policy generation with different content");
        }
        for (pid, np) in &snapshot.projects {
            if let Some(entry) = hw.projects.get(pid) {
                entry.check(np)?;
            }
            if let Some(op) = cur.projects.get(pid) {
                check_projects_transition(op, np)?;
            }
        }
        hw.update_policies(&cur, &snapshot);
        hw.policy_gen = Some((snapshot.feed_version, digest));
        self.projects.store(Arc::new(snapshot));
        self.published();
        drop(hw);
        Ok(())
    }

    /// Share `ProjectId` `Arc<str>` allocations with the currently published
    /// policy snapshot and publish the grant snapshot.
    fn store_grants(&self, mut snapshot: GrantSnapshot) {
        let cur_policies = self.projects.load();
        for grant in snapshot.credentials.values_mut() {
            if let Some((shared, _)) = cur_policies.projects.get_key_value(&grant.project_id) {
                grant.project_id = shared.clone();
            }
        }
        self.credentials.store(Arc::new(snapshot));
    }

    #[expect(
        clippy::unwrap_used,
        reason = "AuthService publication; poisoned history may be partially changed; recovering could restore revoked authority"
    )]
    pub(crate) fn publish_grants(&self, snapshot: GrantSnapshot) -> Result<(), &'static str> {
        let mut hw = self.high_water.lock().unwrap();
        let cur = self.credentials.load();
        if snapshot.feed_version < cur.feed_version {
            return Err("grant feed_version regressed");
        }
        // SR-4: high-water checks survive snapshot omission — a revoked
        // credential removed from the feed and later reintroduced
        // Active at an old (or the same) version is refused; only a
        // STRICTLY newer grant_version than any version it was ever
        // seen dead at can reactivate it.
        // SR3-3: generation digest, as for policies.
        let digest = snapshot.content_digest();
        if let Some((g, d)) = hw.grant_gen
            && snapshot.feed_version == g
            && digest != d
        {
            return Err("same grant generation with different content");
        }
        for (id, nc) in &snapshot.credentials {
            if let Some(entry) = hw.credentials.get(id) {
                entry.check(nc)?;
            }
            if let Some(oc) = cur.credentials.get(id) {
                check_credentials_transition(oc, nc)?;
            }
        }
        hw.update_grants(&cur, &snapshot);
        hw.grant_gen = Some((snapshot.feed_version, digest));
        self.store_grants(snapshot);
        self.published();
        drop(hw);
        Ok(())
    }

    /// Keep the cheap atomic generation and the retained watch value together,
    /// including publications while there are no receivers.
    fn published(&self) {
        let generation = self.generation.fetch_add(1, Ordering::Release) + 1;
        self.gen_tx.send_replace(generation);
    }

    /// Single-permit semaphore serializing blocking feed file reads for this
    /// service so an abandoned slow parse cannot overlap with the next pass
    /// or the sibling feed.
    pub(crate) fn feed_read_gate(&self) -> Arc<tokio::sync::Semaphore> {
        self.high_water
            .lock()
            .map(|hw| Arc::clone(&hw.feed_read_gate.0))
            .unwrap_or_else(|_| Arc::new(tokio::sync::Semaphore::new(1)))
    }

    /// SHA-256 of the file currently backing the published policy snapshot,
    /// if no non-file publication has superseded it.
    pub(crate) fn policies_file_digest(&self) -> Option<[u8; 32]> {
        let hw = self.high_water.lock().ok()?;
        let (sha, seq) = hw.policy_file_sha?;
        (seq == self.projects.pub_seq() && self.projects.fetched_at() != 0).then_some(sha)
    }

    /// SHA-256 of the file currently backing the published grant snapshot,
    /// if no non-file publication has superseded it.
    pub(crate) fn grants_file_digest(&self) -> Option<[u8; 32]> {
        let hw = self.high_water.lock().ok()?;
        let (sha, seq) = hw.grant_file_sha?;
        (seq == self.credentials.pub_seq() && self.credentials.fetched_at() != 0).then_some(sha)
    }

    /// Publish a policy snapshot parsed from a file with SHA-256 `digest`,
    /// recording the digest only if monotonic publication accepted it.
    pub(crate) fn publish_policies_with_digest(
        &self,
        digest: [u8; 32],
        snapshot: PolicySnapshot,
    ) -> Result<(), &'static str> {
        self.publish_policies(snapshot)?;
        let mut hw = self
            .high_water
            .lock()
            .map_err(|_| "high-water lock poisoned")?;
        hw.policy_file_sha = Some((digest, self.projects.pub_seq()));
        Ok(())
    }

    /// Publish a grant snapshot parsed from a file with SHA-256 `digest`,
    /// recording the digest only if monotonic publication accepted it.
    pub(crate) fn publish_grants_with_digest(
        &self,
        digest: [u8; 32],
        snapshot: GrantSnapshot,
    ) -> Result<(), &'static str> {
        self.publish_grants(snapshot)?;
        let mut hw = self
            .high_water
            .lock()
            .map_err(|_| "high-water lock poisoned")?;
        hw.grant_file_sha = Some((digest, self.credentials.pub_seq()));
        Ok(())
    }

    /// Stamp a fresh `fetched_at_unix` on the currently published policy
    /// snapshot after verifying its backing file's bytes are unchanged.
    pub(crate) fn refresh_policies_freshness(
        &self,
        expected_digest: [u8; 32],
        fetched_at_unix: i64,
    ) -> Result<(), &'static str> {
        let hw = self
            .high_water
            .lock()
            .map_err(|_| "high-water lock poisoned")?;
        if hw.policy_file_sha != Some((expected_digest, self.projects.pub_seq()))
            || self.projects.fetched_at() == 0
        {
            return Err("published policies changed before unchanged refresh");
        }
        self.projects.refresh_fetched_at(fetched_at_unix);
        self.published();
        Ok(())
    }

    /// Stamp a fresh `fetched_at_unix` on the currently published grant
    /// snapshot after verifying its backing file's bytes are unchanged.
    pub(crate) fn refresh_grants_freshness(
        &self,
        expected_digest: [u8; 32],
        fetched_at_unix: i64,
    ) -> Result<(), &'static str> {
        let hw = self
            .high_water
            .lock()
            .map_err(|_| "high-water lock poisoned")?;
        if hw.grant_file_sha != Some((expected_digest, self.credentials.pub_seq()))
            || self.credentials.fetched_at() == 0
        {
            return Err("published grants changed before unchanged refresh");
        }
        self.credentials.refresh_fetched_at(fetched_at_unix);
        self.published();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
