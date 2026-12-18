//! §7.1 freshness refusals, and the refresh each one asks for
//! (shared-cells R2).
//!
//! Every request-path and lease-path read of a feed snapshot refuses here
//! when the snapshot is past its window, and the refusal wakes the
//! refresher. Freshness is measured on the wall clock, but the refresher's
//! cadence is a monotonic tokio interval. A cell that slept while its wall
//! clock moved on therefore wakes with stale feeds and no tick due, and it
//! used to answer `503` until that tick. Now its first refusal starts the
//! pass that ends the refusals. The wake is `request_kid_refresh`'s nudge:
//! at most one per 30 s, shared with the unknown-kid sighting, so a storm
//! of refusals costs one out-of-cadence pass.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use arc_swap::{ArcSwap, Guard};

use super::partition::{PartitionedGrantSnapshot, PartitionedPolicySnapshot};
use super::{AuthError, AuthService, JWKS_STALENESS_MAX_SECS, JwksSnapshot, feed_stale};

/// Extracts the initial freshness timestamp carried by a published snapshot.
pub(super) trait SnapshotStamp {
    fn fetched_at_unix(&self) -> i64;
}

impl SnapshotStamp for JwksSnapshot {
    fn fetched_at_unix(&self) -> i64 {
        self.fetched_at_unix
    }
}

impl SnapshotStamp for PartitionedPolicySnapshot {
    fn fetched_at_unix(&self) -> i64 {
        self.fetched_at_unix
    }
}

impl SnapshotStamp for PartitionedGrantSnapshot {
    fn fetched_at_unix(&self) -> i64 {
        self.fetched_at_unix
    }
}

/// Lock-free published snapshot slot whose freshness timestamp can be stamped
/// in place when an unchanged file feed is re-verified, without cloning or
/// reallocating the snapshot's maps.
pub(super) struct FeedSlot<T> {
    snapshot: ArcSwap<T>,
    fetched_at: AtomicI64,
    pub_seq: AtomicU64,
}

impl<T: SnapshotStamp> FeedSlot<T> {
    pub(super) fn new(initial: T) -> Self {
        let fetched_at = initial.fetched_at_unix();
        Self {
            snapshot: ArcSwap::from_pointee(initial),
            fetched_at: AtomicI64::new(fetched_at),
            pub_seq: AtomicU64::new(0),
        }
    }

    pub(super) fn load(&self) -> Guard<Arc<T>> {
        self.snapshot.load()
    }

    pub(super) fn load_full(&self) -> Arc<T> {
        self.snapshot.load_full()
    }

    pub(super) fn fetched_at(&self) -> i64 {
        self.fetched_at.load(Ordering::Acquire)
    }

    pub(super) fn pub_seq(&self) -> u64 {
        self.pub_seq.load(Ordering::Acquire)
    }

    pub(super) fn store(&self, snap: Arc<T>) {
        let fetched_at = snap.fetched_at_unix();
        self.snapshot.store(snap);
        self.fetched_at.store(fetched_at, Ordering::Release);
        self.pub_seq.fetch_add(1, Ordering::Release);
    }

    pub(super) fn refresh_fetched_at(&self, fetched_at: i64) {
        self.fetched_at.store(fetched_at, Ordering::Release);
    }
}

impl AuthService {
    /// The published key set, unless it is past its window.
    pub(super) fn fresh_jwks(&self, now: i64) -> Result<Guard<Arc<JwksSnapshot>>, AuthError> {
        let snap = self.jwks.load();
        let window = JWKS_STALENESS_MAX_SECS;
        self.refuse_stale(self.jwks.fetched_at(), window, now, AuthError::KeysStale)?;
        Ok(snap)
    }

    /// The published policy snapshot, unless it is past its window.
    pub(super) fn fresh_policies(
        &self,
        now: i64,
    ) -> Result<Guard<Arc<PartitionedPolicySnapshot>>, AuthError> {
        let snap = self.projects.load();
        let window = self.staleness_max_secs();
        self.refuse_stale(
            self.projects.fetched_at(),
            window,
            now,
            AuthError::PolicyStale,
        )?;
        Ok(snap)
    }

    /// The published grant snapshot, unless it is past its window.
    pub(super) fn fresh_grants(
        &self,
        now: i64,
    ) -> Result<Guard<Arc<PartitionedGrantSnapshot>>, AuthError> {
        let snap = self.credentials.load();
        let window = self.staleness_max_secs();
        self.refuse_stale(
            self.credentials.fetched_at(),
            window,
            now,
            AuthError::GrantsStale,
        )?;
        Ok(snap)
    }

    /// Refuse with `stale` when a snapshot stamped `fetched_at_unix` is
    /// past `window_secs` at `now`, and wake the refresher when refusing.
    pub(super) fn refuse_stale<E>(
        &self,
        fetched_at_unix: i64,
        window_secs: i64,
        now: i64,
        stale: E,
    ) -> Result<(), E> {
        if feed_stale(fetched_at_unix, window_secs, now) {
            self.request_kid_refresh();
            return Err(stale);
        }
        Ok(())
    }

    /// The feeds that have not published a first snapshot, in the order `/readyz` names them
    /// (review item 6). No clock is involved: a feed stays unpublished until a snapshot
    /// stamps `fetched_at_unix`.
    pub(crate) fn unpublished_feeds(&self) -> Vec<&'static str> {
        [
            ("jwks", self.jwks.fetched_at()),
            ("policies", self.projects.fetched_at()),
            ("grants", self.credentials.fetched_at()),
        ]
        .into_iter()
        .filter(|(_, fetched_at_unix)| *fetched_at_unix == 0)
        .map(|(feed, _)| feed)
        .collect()
    }

    /// Stamp freshness in place for JWKS when an authoritative remote check
    /// confirms the keys object is unchanged. Returns `false` if JWKS has not
    /// been published yet.
    pub(crate) fn touch_jwks_freshness(&self, fetched_at_unix: i64) -> bool {
        if self.jwks.fetched_at() == 0 {
            return false;
        }
        self.jwks.refresh_fetched_at(fetched_at_unix);
        true
    }

    /// Stamp freshness in place for policies when unchanged on remote.
    pub(crate) fn touch_policies_freshness(&self, fetched_at_unix: i64) -> bool {
        if self.projects.fetched_at() == 0 {
            return false;
        }
        self.projects.refresh_fetched_at(fetched_at_unix);
        true
    }

    /// Stamp freshness in place for grants when unchanged on remote.
    pub(crate) fn touch_grants_freshness(&self, fetched_at_unix: i64) -> bool {
        if self.credentials.fetched_at() == 0 {
            return false;
        }
        self.credentials.refresh_fetched_at(fetched_at_unix);
        true
    }

    /// Stamp freshness in place for all three feeds on a `304 Not Modified`
    /// response on `head.json`. Returns `false` if any feed is unpublished.
    pub(crate) fn touch_all_feeds_freshness(&self, fetched_at_unix: i64) -> bool {
        if self.jwks.fetched_at() == 0
            || self.projects.fetched_at() == 0
            || self.credentials.fetched_at() == 0
        {
            return false;
        }
        self.jwks.refresh_fetched_at(fetched_at_unix);
        self.projects.refresh_fetched_at(fetched_at_unix);
        self.credentials.refresh_fetched_at(fetched_at_unix);
        true
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use futures_util::FutureExt;

    use super::super::tests::{NOW, service};
    use super::super::{AuthError, AuthLease, AuthService, LeaseInvalidReason};
    use super::super::{JWKS_STALENESS_MAX_SECS, JwksSnapshot, POLICY_STALENESS_MAX_SECS};
    use crate::tenant::ProjectId;

    /// Whether the refresher was woken since the last look: the nudge
    /// stores one permit, and this takes it.
    fn woken(svc: &AuthService) -> bool {
        svc.kid_wakeup.notified().now_or_never().is_some()
    }

    /// The fixture service with one feed (keys, policies or grants)
    /// republished one second past its window at `NOW`.
    fn stale(feed: &str) -> AuthService {
        let svc = service();
        let policy_window = NOW - POLICY_STALENESS_MAX_SECS - 1;
        match feed {
            "keys" => svc.publish_jwks(JwksSnapshot {
                keys: HashMap::new(),
                fetched_at_unix: NOW - JWKS_STALENESS_MAX_SECS - 1,
                feed_version: 2,
            }),
            "policies" => {
                let mut snap = svc.projects.load().to_in_memory_snapshot();
                snap.fetched_at_unix = policy_window;
                svc.publish_policies(snap)
            }
            _ => {
                let mut snap = svc.credentials.load().to_in_memory_snapshot();
                snap.fetched_at_unix = policy_window;
                svc.publish_grants(snap)
            }
        }
        .unwrap();
        svc
    }

    /// The fixture credential's lease, as verification would grant it.
    fn lease() -> AuthLease {
        AuthLease {
            project_id: ProjectId::new("proj_456").unwrap(),
            credential_id: Arc::from("strcred_123"),
            ownership_version: 12,
            grant_version: 7,
            expires_at: NOW + 600,
        }
    }

    /// Shared-cells R2: a fresh read never wakes the refresher.
    #[test]
    fn a_fresh_read_does_not_wake_the_refresher() {
        let svc = service();
        let pid = ProjectId::new("proj_456").unwrap();
        let reads = (
            svc.fresh_jwks(NOW).is_ok(),
            svc.fresh_policies(NOW).is_ok(),
            svc.fresh_grants(NOW).is_ok(),
            svc.status_and_quotas(&pid, NOW).is_ok(),
            svc.lease_check(&lease(), NOW),
        );
        assert_eq!(reads, (true, true, true, true, Ok(())));
        assert!(!woken(&svc), "a fresh read must not wake the refresher");
    }

    /// Shared-cells R2: every path that refuses on a stale feed wakes the
    /// refresher (verification's three feeds, a capability's status and a
    /// live lease's two feeds), and a second refusal inside the nudge's
    /// 30 s does not wake it again.
    #[test]
    fn every_stale_refusal_wakes_the_refresher_once() {
        let pid = ProjectId::new("proj_456").unwrap();
        let (keys, policies, grants) = (stale("keys"), stale("policies"), stale("grants"));
        let capability = stale("policies");
        let requests = [
            (keys.fresh_jwks(NOW).err(), woken(&keys)),
            (policies.fresh_policies(NOW).err(), woken(&policies)),
            (grants.fresh_grants(NOW).err(), woken(&grants)),
            (
                capability.status_and_quotas(&pid, NOW).err(),
                woken(&capability),
            ),
            (policies.fresh_policies(NOW).err(), woken(&policies)),
        ];
        let refused = |e: AuthError, woke: bool| (Some(e), woke);
        assert_eq!(
            requests,
            [
                refused(AuthError::KeysStale, true),
                refused(AuthError::PolicyStale, true),
                refused(AuthError::GrantsStale, true),
                refused(AuthError::PolicyStale, true),
                refused(AuthError::PolicyStale, false),
            ]
        );
        let (policies, grants) = (stale("policies"), stale("grants"));
        let leases = [
            (policies.lease_check(&lease(), NOW), woken(&policies)),
            (grants.lease_check(&lease(), NOW), woken(&grants)),
        ];
        assert_eq!(
            leases,
            [
                (Err(LeaseInvalidReason::PolicyStale), true),
                (Err(LeaseInvalidReason::GrantsStale), true),
            ]
        );
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn unchanged_file_feeds_refresh_freshness_without_replacing_the_snapshots() {
        let dir = std::env::temp_dir().join(format!("mt-feed-unchanged-{}", std::process::id()));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).unwrap();
        }
        std::fs::create_dir_all(&dir).unwrap();
        let (kp, pp, gp) = (
            dir.join("keys.json"),
            dir.join("policies.json"),
            dir.join("grants.json"),
        );
        std::fs::write(&kp, "{ not json").unwrap();
        std::fs::write(
            &pp,
            "{\"feed_version\":1,\"containers\":[{\"container_id\":\"proj_a\",\"cell_id\":\"cell\",\"policy_version\":1,\"generation\":1,\"kind\":\"streams\",\"status\":\"active\",\"quotas\":{}}]}\n  ",
        )
        .unwrap();
        std::fs::write(
            &gp,
            "{\"feed_version\":1,\"credentials\":[{\"credential_id\":\"cred_a\",\"container_id\":\"proj_a\",\"grant_version\":1,\"status\":\"active\",\"scopes\":\"streams.records.read\"}]}\n  ",
        )
        .unwrap();
        let svc =
            AuthService::new(super::super::AuthMode::Shadow, "issuer".into(), "cell").unwrap();
        let (ks, ps, gs) = (
            crate::auth_feed::FileKeySource(kp),
            crate::auth_feed::FilePolicySource(pp.clone()),
            crate::auth_feed::FileGrantSource(gp.clone()),
        );
        let first = crate::auth_feed::refresh_once(&svc, &ks, &ps, &gs).await;
        assert_eq!(
            [first.policies, first.grants],
            [crate::auth_feed::RefreshOutcome::Published; 2]
        );
        let p_arc = svc.projects.load_full();
        let g_arc = svc.credentials.load_full();
        let gen_before = svc.auth_generation();
        svc.projects.refresh_fetched_at(1);
        svc.credentials.refresh_fetched_at(1);

        let second = crate::auth_feed::refresh_once(&svc, &ks, &ps, &gs).await;
        assert_eq!(
            [second.policies, second.grants],
            [crate::auth_feed::RefreshOutcome::Published; 2]
        );
        assert!(
            Arc::ptr_eq(&p_arc, &svc.projects.load_full()),
            "unchanged policy file replaced the published snapshot"
        );
        assert!(
            Arc::ptr_eq(&g_arc, &svc.credentials.load_full()),
            "unchanged grant file replaced the published snapshot"
        );
        assert!(svc.projects.fetched_at() > 1, "policy freshness refreshed");
        assert!(
            svc.credentials.fetched_at() > 1,
            "grant freshness refreshed"
        );
        assert!(svc.auth_generation() > gen_before);

        // Changing a file triggers a real reparse and publishes the new snapshot.
        std::fs::write(
            &pp,
            r#"{"feed_version":2,"containers":[{"container_id":"proj_a","cell_id":"cell","policy_version":2,"generation":1,"kind":"streams","status":"active","quotas":{}}]}"#,
        )
        .unwrap();
        std::fs::write(
            &gp,
            r#"{"feed_version":2,"credentials":[{"credential_id":"cred_a","container_id":"proj_a","grant_version":2,"status":"active","scopes":"streams.records.read"}]}"#,
        )
        .unwrap();
        let third = crate::auth_feed::refresh_once(&svc, &ks, &ps, &gs).await;
        assert_eq!(
            [third.policies, third.grants],
            [crate::auth_feed::RefreshOutcome::Published; 2]
        );
        assert!(!Arc::ptr_eq(&p_arc, &svc.projects.load_full()));
        assert!(!Arc::ptr_eq(&g_arc, &svc.credentials.load_full()));
        assert_eq!(svc.projects.load().feed_version, 2);
        assert_eq!(svc.credentials.load().feed_version, 2);

        // Deleting a file fails closed (Unavailable) and never treats it as unchanged.
        std::fs::remove_file(&pp).unwrap();
        std::fs::remove_file(&gp).unwrap();
        let missing = crate::auth_feed::refresh_once(&svc, &ks, &ps, &gs).await;
        assert_eq!(
            [missing.policies, missing.grants],
            [crate::auth_feed::RefreshOutcome::Unavailable; 2]
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
