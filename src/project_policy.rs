//! Project policy and credential-grant caches (docs/MULTITENANCY.md
//! §11, Stage 2b/5).
//!
//! The data plane authorizes every request from LOCAL memory: the
//! request path reads lock-free `arc_swap` snapshots that background
//! refreshers (Stage 5) publish. No request performs a synchronous
//! Control Plane lookup, and a snapshot older than the accepted
//! staleness window fails CLOSED (§7.1) — availability of stale-but-
//! bounded policy beats silent authorization against dead data.
//!
//! Retrieval is behind injectable traits (`PolicySource`,
//! `GrantSource`) so Stage 2b tests run against in-memory fixtures and
//! Stage 5 wires the real snapshot/delta feed without touching the
//! verification logic.

use std::collections::HashMap;
use std::sync::Arc;

use crate::tenant::{ProjectId, ScopeSet, StreamGrant};

/// Edge #253: what a container holds, fixed at its creation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ContainerKind {
    Streams,
    Queues,
}

/// §11. Every status except `Active` fails closed at authorization.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ProjectStatus {
    Active,
    Suspended,
    Deleting,
    Deleted,
}

/// §17 quota fields. Stage 2b carries them through the policy feed;
/// Stage 6 enforces them. `0` means "no limit configured" at this
/// level (cell safety limits still apply); a cell shared k ways publishes
/// each bounded field at most at its ceiling, a 0 included
/// (`auth::ceiling`). An unknown key refuses the whole feed (shared-cells
/// R3): a misspelled field must not leave the real one at 0.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectQuotas {
    #[serde(default)]
    pub requests_per_sec: u64,
    #[serde(default)]
    pub append_bytes_per_sec: u64,
    #[serde(default)]
    pub append_records_per_sec: u64,
    #[serde(default)]
    pub read_bytes_per_sec: u64,
    #[serde(default)]
    pub max_inflight_requests: u64,
    #[serde(default)]
    pub max_live_subscriptions: u64,
    #[serde(default)]
    pub max_streams: u64,
    /// SR2-4: ceiling on this project's bytes sitting in committer
    /// queues awaiting a decision (charged before enqueue, released
    /// when the append is decided). 0 = not configured.
    #[serde(default)]
    pub queued_append_bytes: u64,
    /// The stored bytes the project may own: its live segments' stored
    /// page bytes after compression, page headers included (edge change
    /// #125's unit, the gauge behind a stream's `ownedStoredBytesNow`). 0
    /// means "not configured", and the cell gives such a project its
    /// `CONTAINER_STORED_BYTES_DEFAULT` (`auth::ceiling`), at any k.
    #[serde(default)]
    pub max_stored_bytes: u64,
    /// The project's request weight on a cell shared k ways (layout 6A
    /// package 1): its ceilings on the request axes are `bound x weight /
    /// k` (`auth::ceiling`). 0 means "not configured", weight 1, today's
    /// equal share; the cell holds it to 1..=k-1.
    #[serde(default)]
    pub request_weight: u64,
    /// The project's byte weight: its ceilings on the byte-rate axes
    /// (appended and read bytes a second) are `bound x weight / k`. 0 is
    /// weight 1; the cell holds it to 1..=k-1.
    #[serde(default)]
    pub byte_weight: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ProjectPolicy {
    pub project_id: ProjectId,
    pub cell_id: Arc<str>,
    pub project_policy_version: u64,
    pub ownership_version: u64,
    pub kind: ContainerKind,
    pub status: ProjectStatus,
    pub quotas: ProjectQuotas,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CredentialStatus {
    Active,
    Disabled,
    Revoked,
    Expired,
}

/// §11: the credential-grant cache entry. The data plane never infers
/// workspace ownership from credential metadata — ownership comes from
/// the current `ProjectPolicy` only.
#[derive(Clone, Debug)]
pub(crate) struct CredentialGrant {
    pub credential_id: Arc<str>,
    pub project_id: ProjectId,
    pub grant_version: u64,
    pub status: CredentialStatus,
    pub scopes: ScopeSet,
    pub grant: StreamGrant,
    pub expires_at: Option<i64>,
}

/// One published generation of project policies. `fetched_at_unix`
/// drives the fail-closed staleness window; `feed_version` is the
/// producer's `project_policy_version` high-water mark, for
/// observability and delta ordering.
#[derive(Clone, Debug)]
pub(crate) struct PolicySnapshot {
    pub projects: HashMap<ProjectId, ProjectPolicy>,
    pub fetched_at_unix: i64,
    pub feed_version: u64,
}

impl PolicySnapshot {
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self {
            projects: HashMap::new(),
            fetched_at_unix: 0,
            feed_version: 0,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct GrantSnapshot {
    // mt-lint: allow(name-keyed-map): credential id -> grant (the feed snapshot itself)
    pub credentials: HashMap<Arc<str>, CredentialGrant>,
    pub fetched_at_unix: i64,
    pub feed_version: u64,
}

impl GrantSnapshot {
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self {
            credentials: HashMap::new(),
            fetched_at_unix: 0,
            feed_version: 0,
        }
    }
}

/// One fetch answer from a snapshot source: a full snapshot, a file-backed
/// snapshot paired with the SHA-256 of the bytes parsed, or confirmation that
/// the file on disk still holds the previously published digest.
pub(crate) enum Fetched<T> {
    Snapshot(T),
    WithDigest([u8; 32], T),
    Unchanged,
}

/// Injectable snapshot producers (review round: retrieval behind
/// traits). Stage 5 implements these against the Control Plane
/// snapshot/delta feed; tests implement them in memory. The refresher
/// task — not the request path — calls `fetch`, then publishes the
/// result into the `AuthService`'s arc-swap slots.
#[async_trait::async_trait]
pub(crate) trait PolicySource: Send + Sync {
    async fn fetch(&self) -> anyhow::Result<PolicySnapshot>;

    async fn fetch_if_changed(
        &self,
        _last_digest: Option<[u8; 32]>,
    ) -> anyhow::Result<Fetched<PolicySnapshot>> {
        self.fetch().await.map(Fetched::Snapshot)
    }

    async fn fetch_if_changed_guarded(
        &self,
        last_digest: Option<[u8; 32]>,
        _gate: Arc<tokio::sync::Semaphore>,
    ) -> anyhow::Result<Fetched<PolicySnapshot>> {
        self.fetch_if_changed(last_digest).await
    }
}

#[async_trait::async_trait]
pub(crate) trait GrantSource: Send + Sync {
    async fn fetch(&self) -> anyhow::Result<GrantSnapshot>;

    async fn fetch_if_changed(
        &self,
        _last_digest: Option<[u8; 32]>,
    ) -> anyhow::Result<Fetched<GrantSnapshot>> {
        self.fetch().await.map(Fetched::Snapshot)
    }

    async fn fetch_if_changed_guarded(
        &self,
        last_digest: Option<[u8; 32]>,
        _gate: Arc<tokio::sync::Semaphore>,
    ) -> anyhow::Result<Fetched<GrantSnapshot>> {
        self.fetch_if_changed(last_digest).await
    }
}
