//! The live-subscription lease (review V4, round 3 F1): the facts a
//! long-lived subscription keeps re-proving, why it stops being valid, and
//! the next instant it must re-prove. It is a child of `auth` because it
//! reads the same snapshots request verification reads.

use std::sync::Arc;

use super::{AuthService, feed_fresh_until};
use crate::tenant::ProjectId;

/// Review V4: compact authorization lease for LONG-LIVED
/// subscriptions. A live SSE connection re-checks this whenever the
/// auth snapshot generation changes (bounded by the heartbeat
/// cadence) and terminates no later than token expiry — an old owner
/// must not keep receiving records through a connection opened
/// before a transfer, suspension, revocation, or expiry.
#[derive(Clone, Debug)]
pub(crate) struct AuthLease {
    pub project_id: ProjectId,
    pub credential_id: Arc<str>,
    pub ownership_version: u64,
    pub grant_version: u64,
    pub expires_at: i64,
}

/// Review round 3 F1: the reasons a live subscription's lease stops
/// being valid. Exported as termination counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LeaseInvalidReason {
    TokenExpired,
    PolicyStale,
    GrantsStale,
    ProjectMissing,
    ProjectNotActive,
    OwnershipChanged,
    CredentialMissing,
    CredentialInactive,
    GrantChanged,
    CredentialExpired,
}

// Every reason sits in `ALL` at its own discriminant, so `index` is a
// slot in any array sized by `ALL`: an omission, a reorder or a reason
// inserted mid-enum fails to compile here.
const _: () = {
    let mut slot = 0;
    while slot < LeaseInvalidReason::ALL.len() {
        assert!(LeaseInvalidReason::ALL[slot] as usize == slot);
        slot += 1;
    }
};

impl LeaseInvalidReason {
    /// Its length is spelled from the last reason, so a reason appended
    /// after `CredentialExpired` must move it (and then the check above
    /// demands its slot).
    pub(crate) const ALL: [LeaseInvalidReason; Self::CredentialExpired as usize + 1] = [
        Self::TokenExpired,
        Self::PolicyStale,
        Self::GrantsStale,
        Self::ProjectMissing,
        Self::ProjectNotActive,
        Self::OwnershipChanged,
        Self::CredentialMissing,
        Self::CredentialInactive,
        Self::GrantChanged,
        Self::CredentialExpired,
    ];
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::TokenExpired => "token_expired",
            Self::PolicyStale => "policy_stale",
            Self::GrantsStale => "grants_stale",
            Self::ProjectMissing => "container_missing",
            Self::ProjectNotActive => "container_not_active",
            Self::OwnershipChanged => "ownership_changed",
            Self::CredentialMissing => "credential_missing",
            Self::CredentialInactive => "credential_inactive",
            Self::GrantChanged => "grant_changed",
            Self::CredentialExpired => "credential_expired",
        }
    }
    /// The reason's slot in `sse::auth::LEASE_TERMINATIONS`: its
    /// discriminant, which is its position in `ALL`, so no search can
    /// miss and count one reason as another.
    pub(crate) fn index(self) -> usize {
        self as usize
    }
}

impl AuthService {
    /// Review round 3 F1: why a lease stopped being valid — exported
    /// as a termination counter and used to pick the next deadline.
    pub(crate) fn lease_check(
        &self,
        l: &AuthLease,
        now_unix: i64,
    ) -> Result<(), LeaseInvalidReason> {
        use LeaseInvalidReason as R;
        if now_unix >= l.expires_at {
            return Err(R::TokenExpired);
        }
        let w = self.staleness_max_secs();
        let pols = self.projects.load();
        // Fail closed at the SAME window new requests use: an
        // established subscription must never outlive the feed truth.
        self.refuse_stale(self.projects.fetched_at(), w, now_unix, R::PolicyStale)?;
        // §8.1: absent from this cell's snapshot, or placed on another cell.
        // NVMe read/integrity errors fail closed as PolicyStale (503) + wakeup.
        let p = match self.served_policy(&pols, &l.project_id) {
            Ok(Some(p)) => p,
            Ok(None) => return Err(R::ProjectMissing),
            Err(_) => return Err(R::PolicyStale),
        };
        if p.status != crate::project_policy::ProjectStatus::Active {
            return Err(R::ProjectNotActive);
        }
        if p.ownership_version != l.ownership_version {
            return Err(R::OwnershipChanged);
        }
        let creds = self.credentials.load();
        self.refuse_stale(self.credentials.fetched_at(), w, now_unix, R::GrantsStale)?;
        let c = match creds.get(&l.credential_id) {
            Ok(Some(c)) => c,
            Ok(None) => return Err(R::CredentialMissing),
            Err(_) => {
                self.on_nvme_read_error();
                return Err(R::GrantsStale);
            }
        };
        if c.status != crate::project_policy::CredentialStatus::Active {
            return Err(R::CredentialInactive);
        }
        if c.grant_version != l.grant_version || c.project_id != l.project_id {
            return Err(R::GrantChanged);
        }
        if let Some(e) = c.expires_at
            && now_unix >= e
        {
            return Err(R::CredentialExpired);
        }
        Ok(())
    }

    /// Review round 3 F1: the next instant at which this lease MUST be
    /// re-proved even if no feed publishes — the earliest of token
    /// expiry, credential expiry, and each feed's staleness boundary.
    /// A clean refresh (even an identical replay) moves it forward.
    pub(crate) fn lease_deadline(&self, l: &AuthLease) -> i64 {
        let w = self.staleness_max_secs();
        let mut d = l.expires_at;
        d = d.min(feed_fresh_until(self.projects.fetched_at(), w));
        let creds = self.credentials.load();
        d = d.min(feed_fresh_until(self.credentials.fetched_at(), w));
        match creds.get(&l.credential_id) {
            Ok(Some(c)) => {
                if let Some(e) = c.expires_at {
                    d = d.min(e);
                }
            }
            Ok(None) => {}
            Err(_) => {
                self.on_nvme_read_error();
                return 0;
            }
        }
        d
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{NOW, place_on, service};
    use crate::tenant::ProjectId;

    /// Item 65 (C7): a watch capability asks the placement question
    /// request verification and the lease ask, so a policy republished for
    /// another cell stops authorizing it too: the project is not served
    /// here.
    #[test]
    fn a_capability_is_not_served_for_a_project_placed_on_another_cell() {
        let svc = service();
        let pid = ProjectId::new("proj_456").unwrap();
        assert_eq!(
            svc.status_and_quotas(&pid, NOW).map(|s| s.is_some()),
            Ok(true)
        );
        place_on(&svc, "sin-cell-01");
        assert_eq!(
            svc.status_and_quotas(&pid, NOW).map(|s| s.is_some()),
            Ok(false),
            "a capability must not outlive its project's placement on this cell"
        );
    }
}
