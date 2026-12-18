#![cfg(test)]

use std::collections::HashMap;
use std::sync::Arc;

use jsonwebtoken::Algorithm;

use super::tests::{
    CELL, FLEET_KID, ISS, KID, NOW, PUB, claims, place_on, service, sign, sign_with,
};
use super::{
    AUD_INTERNAL, AuthError, AuthMode, AuthService, JWKS_STALENESS_MAX_SECS, JwksKey, JwksSnapshot,
    KeyAudience, LeaseInvalidReason, intersect_grants,
};
use crate::project_policy::{
    ContainerKind, CredentialGrant, CredentialStatus, GrantSnapshot, PolicySnapshot, ProjectPolicy,
    ProjectQuotas, ProjectStatus,
};
use crate::tenant::{CanonicalPrefix, ProjectId, Scope, ScopeSet, StreamGrant};

#[test]
fn internal_audience_is_a_separate_boundary() {
    let svc = service();
    // A CUSTOMER token never verifies as internal, and vice versa.
    assert_eq!(
        svc.verify_internal(&sign(&claims()), NOW).unwrap_err(),
        AuthError::WrongAudience
    );
    #[derive(serde::Serialize)]
    struct IC {
        iss: String,
        aud: String,
        sub: String,
        cell_id: String,
        operations: Vec<String>,
        exp: i64,
    }
    let ic = IC {
        iss: ISS.into(),
        aud: AUD_INTERNAL.into(),
        sub: "slot-3".into(),
        cell_id: CELL.into(),
        operations: vec!["segment-read".into()],
        exp: NOW + 300,
    };
    let signed = |kid: &str| sign_with(&ic, kid, Algorithm::RS256);
    let p = svc.verify_internal(&signed(FLEET_KID), NOW).unwrap();
    assert_eq!(p.operations, vec!["segment-read"]);
    assert_eq!(
        svc.verify_customer(&signed(FLEET_KID), NOW).unwrap_err(),
        AuthError::WrongAudience
    );
    // Shared-cells H6: the customer issuer's key cannot mint one.
    assert_eq!(
        svc.verify_internal(&signed(KID), NOW).unwrap_err(),
        AuthError::WrongAudience
    );
}

#[test]
fn grant_intersection_is_sound() {
    let px = |s: &str| CanonicalPrefix::normalize(s).unwrap();
    let a = StreamGrant::Prefixes(vec![px("customers/acme"), px("internal")].into());
    let b = StreamGrant::Prefixes(vec![px("customers")].into());
    let i = intersect_grants(&a, &b);
    assert!(i.permits("customers/acme/orders"));
    assert!(!i.permits("internal/x"), "b never permitted internal");
    assert!(
        !i.permits("customers/zeta"),
        "a never permitted customers/zeta"
    );
    let i2 = intersect_grants(&StreamGrant::All, &b);
    assert!(i2.permits("customers/x") && !i2.permits("other"));
    let disjoint = intersect_grants(
        &StreamGrant::Prefixes(vec![px("a")].into()),
        &StreamGrant::Prefixes(vec![px("b")].into()),
    );
    assert!(!disjoint.permits("a/x") && !disjoint.permits("b/x"));
}

#[test]
fn enforce_mode_refuses_pre_layout_4() {
    assert!(AuthMode::from_env(Some("off")).is_ok());
    assert!(AuthMode::from_env(Some("shadow")).is_ok());
    let enforce = AuthMode::from_env(Some("enforce"));
    if crate::registry::LAYOUT_VERSION < 4 {
        assert!(enforce.is_err(), "enforce must refuse pre-layout-4 boot");
    } else {
        assert!(enforce.is_ok());
    }
}

/// Review item 2 red tests: a STALE snapshot must never restore an
/// earlier authorization state.
#[test]
fn stale_snapshot_cannot_unrevoke_a_credential() {
    let svc = service();
    // The stale snapshot: the credential still Active at grant v7.
    let stale = {
        let mut credentials = HashMap::new();
        credentials.insert(
            Arc::from("strcred_123"),
            CredentialGrant {
                credential_id: Arc::from("strcred_123"),
                project_id: ProjectId::new("proj_456").unwrap(),
                grant_version: 7,
                status: CredentialStatus::Active,
                scopes: ScopeSet::parse("streams.records.read").0,
                grant: StreamGrant::All,
                expires_at: None,
            },
        );
        GrantSnapshot {
            credentials,
            fetched_at_unix: NOW,
            feed_version: 8,
        }
    };
    // REVOKE at grant v8, feed v9.
    let mut credentials = HashMap::new();
    credentials.insert(
        Arc::from("strcred_123"),
        CredentialGrant {
            credential_id: Arc::from("strcred_123"),
            project_id: ProjectId::new("proj_456").unwrap(),
            grant_version: 8,
            status: CredentialStatus::Revoked,
            scopes: ScopeSet::parse("streams.records.read").0,
            grant: StreamGrant::All,
            expires_at: None,
        },
    );
    svc.publish_grants(GrantSnapshot {
        credentials,
        fetched_at_unix: NOW,
        feed_version: 9,
    })
    .unwrap();
    // The stale replay is REFUSED on feed_version alone...
    assert!(svc.publish_grants(stale.clone()).is_err());
    // ...and even a same-feed-version forgery that re-activates at
    // the same grant_version is refused by the un-revocation rule.
    let mut forged = stale;
    forged.feed_version = 9;
    forged.credentials.insert(
        Arc::from("strcred_123"),
        CredentialGrant {
            credential_id: Arc::from("strcred_123"),
            project_id: ProjectId::new("proj_456").unwrap(),
            grant_version: 8,
            status: CredentialStatus::Active,
            scopes: ScopeSet::parse("streams.records.read").0,
            grant: StreamGrant::All,
            expires_at: None,
        },
    );
    assert!(svc.publish_grants(forged).is_err());
    // The credential stays revoked.
    let mut c = claims();
    c.grant_version = 8;
    assert_eq!(
        svc.verify_customer(&sign(&c), NOW).unwrap_err(),
        AuthError::CredentialNotActive(CredentialStatus::Revoked)
    );
}

#[test]
fn stale_snapshot_cannot_restore_a_previous_owner() {
    let svc = service();
    // Transfer: ownership_version 12 -> 13, new workspace.
    let pid = ProjectId::new("proj_456").unwrap();
    let mut projects = HashMap::new();
    projects.insert(
        pid.clone(),
        ProjectPolicy {
            project_id: pid.clone(),
            cell_id: Arc::from(CELL),
            project_policy_version: 41,
            ownership_version: 13,
            kind: ContainerKind::Streams,
            status: ProjectStatus::Active,
            quotas: ProjectQuotas::default(),
        },
    );
    svc.publish_policies(PolicySnapshot {
        projects,
        fetched_at_unix: NOW,
        feed_version: 41,
    })
    .unwrap();
    // A stale snapshot carrying the PREVIOUS owner (ownership 12,
    // ws_789) at a newer feed_version — the per-project rule
    // refuses it even when the feed counter says "newer".
    let mut old_projects = HashMap::new();
    old_projects.insert(
        pid.clone(),
        ProjectPolicy {
            project_id: pid,
            cell_id: Arc::from(CELL),
            project_policy_version: 40,
            ownership_version: 12,
            kind: ContainerKind::Streams,
            status: ProjectStatus::Active,
            quotas: ProjectQuotas::default(),
        },
    );
    assert!(
        svc.publish_policies(PolicySnapshot {
            projects: old_projects,
            fetched_at_unix: NOW,
            feed_version: 42,
        })
        .is_err()
    );
    // Tokens minted under the OLD ownership stay dead.
    let c = claims(); // ownership_version 12
    assert_eq!(
        svc.verify_customer(&sign(&c), NOW).unwrap_err(),
        AuthError::OwnershipVersionMismatch
    );
}

#[test]
fn stale_snapshot_cannot_restore_removed_scopes() {
    let svc = service();
    // Narrow the credential: records.read only, grant v8.
    let mut credentials = HashMap::new();
    credentials.insert(
        Arc::from("strcred_123"),
        CredentialGrant {
            credential_id: Arc::from("strcred_123"),
            project_id: ProjectId::new("proj_456").unwrap(),
            grant_version: 8,
            status: CredentialStatus::Active,
            scopes: ScopeSet::parse("streams.records.read").0,
            grant: StreamGrant::All,
            expires_at: None,
        },
    );
    svc.publish_grants(GrantSnapshot {
        credentials,
        fetched_at_unix: NOW,
        feed_version: 8,
    })
    .unwrap();
    // The stale wide-scope snapshot (grant v7) is refused.
    let mut wide = HashMap::new();
    wide.insert(
        Arc::from("strcred_123"),
        CredentialGrant {
            credential_id: Arc::from("strcred_123"),
            project_id: ProjectId::new("proj_456").unwrap(),
            grant_version: 7,
            status: CredentialStatus::Active,
            scopes: ScopeSet::parse("streams.records.read streams.records.append streams.create").0,
            grant: StreamGrant::All,
            expires_at: None,
        },
    );
    assert!(
        svc.publish_grants(GrantSnapshot {
            credentials: wide,
            fetched_at_unix: NOW,
            feed_version: 9,
        })
        .is_err()
    );
    // A v8 token authorizes with ONLY the narrowed scope.
    let mut c = claims();
    c.grant_version = 8;
    c.scope = "streams.records.read streams.records.append".into();
    let p = svc.verify_customer(&sign(&c), NOW).unwrap();
    assert!(p.scopes.has(Scope::RecordsRead));
    assert!(
        !p.scopes.has(Scope::RecordsAppend),
        "removed scope stays gone"
    );
}

#[test]
fn stale_jwks_cannot_resurrect_a_retired_key() {
    let svc = service(); // publishes feed_version 1 keys
    let fresh = JwksSnapshot {
        keys: HashMap::new(), // rotation: the old kid is GONE
        fetched_at_unix: NOW,
        feed_version: 2,
    };
    svc.publish_jwks(fresh).unwrap();
    // The stale set (feed 1, containing the retired key) is refused.
    let keys = HashMap::from([(KID.to_string(), JwksKey::rs256(PUB, KeyAudience::Customer))]);
    assert!(
        svc.publish_jwks(JwksSnapshot {
            keys,
            fetched_at_unix: NOW,
            feed_version: 1,
        })
        .is_err()
    );
    // Tokens under the retired kid stay dead.
    assert_eq!(
        svc.verify_customer(&sign(&claims()), NOW).unwrap_err(),
        AuthError::KidUnknown
    );
}

/// Review item 6: the header's alg must equal the KEY's pinned
/// alg — a valid RS256 signature under a key the feed declared
/// EdDSA must refuse.
#[test]
fn header_alg_must_match_the_keys_pinned_alg() {
    let svc = AuthService::new(
        AuthMode::Enforce,
        "https://auth.prisma.io".into(),
        "test-cell",
    )
    .unwrap();
    let rsa = jsonwebtoken::DecodingKey::from_rsa_pem(PUB.as_bytes()).unwrap();
    let pinned_differently =
        JwksKey::new(Algorithm::EdDSA, rsa, PUB.as_bytes(), KeyAudience::Customer);
    let keys = HashMap::from([(KID.to_string(), pinned_differently)]);
    svc.publish_jwks(JwksSnapshot {
        keys,
        fetched_at_unix: NOW,
        feed_version: 1,
    })
    .unwrap();
    assert_eq!(
        svc.verify_customer(&sign(&claims()), NOW).unwrap_err(),
        AuthError::AlgNotAllowed
    );
}

/// Review item 6: a key set older than the JWKS staleness bound
/// fails CLOSED — a revoked signing key must not verify forever on
/// a wedged feed.
#[test]
fn stale_key_set_fails_closed() {
    let svc = service();
    assert!(svc.verify_customer(&sign(&claims()), NOW).is_ok());
    assert_eq!(
        svc.verify_customer(&sign(&claims()), NOW + JWKS_STALENESS_MAX_SECS + 1)
            .unwrap_err(),
        AuthError::KeysStale
    );
}

/// Review item 6: extreme untrusted timestamps fail closed instead
/// of overflowing, and an over-cap prefix claim is refused.
#[test]
fn hostile_claims_fail_closed() {
    let svc = service();
    let mut c = claims();
    c.exp = i64::MAX;
    assert!(svc.verify_customer(&sign(&c), NOW).is_err());
    let mut c = claims();
    c.iat = i64::MIN;
    c.exp = i64::MAX;
    assert!(svc.verify_customer(&sign(&c), NOW).is_err());
    let mut c = claims();
    c.stream_prefixes = Some((0..65).map(|i| format!("p{i}")).collect());
    assert_eq!(
        svc.verify_customer(&sign(&c), NOW).unwrap_err(),
        AuthError::ClaimInvalid("stream_prefixes")
    );
}

#[test]
fn shadow_observe_counts_without_rejecting() {
    let svc = service();
    svc.shadow_observe(None, NOW);
    svc.shadow_observe(Some(&sign(&claims())), NOW);
    svc.shadow_observe(Some("garbage"), NOW);
    let mut c = claims();
    c.cell_id = "sin-cell-01".into();
    svc.shadow_observe(Some(&sign(&c)), NOW);
    let j = svc.shadow_json();
    assert_eq!(j["missing"], 1);
    assert_eq!(j["ok"], 1);
    assert_eq!(j["failed"], 1);
    assert_eq!(j["wrong_cell"], 1);
}

/// Round-4 finding 5: generation publication must retain the
/// latest value even when NO response body currently holds a
/// receiver.
#[test]
fn generation_watch_retains_the_latest_generation_without_receivers() {
    let svc = service();
    assert_eq!(svc.auth_generation(), 3);
    let rx = svc.generation_watch();
    assert_eq!(
        *rx.borrow(),
        3,
        "a NEW receiver must observe the CURRENT generation; \
         a dropped publication left it stale"
    );
}

/// Item 65: verification, the lease, its deadline, capability status
/// and the operator surface agree on the instant a feed goes stale,
/// including under a window a rig shortened.
#[test]
fn every_freshness_reader_shares_one_boundary() {
    let svc = service();
    svc.set_staleness_max_secs(3);
    let lease = svc.verify_customer(&sign(&claims()), NOW).unwrap().lease();
    let edge = NOW + 3; // age == window: fresh everywhere
    assert!(svc.verify_customer(&sign(&claims()), edge).is_ok());
    assert_eq!(svc.lease_check(&lease, edge), Ok(()));
    assert_eq!(svc.lease_deadline(&lease), edge);
    assert!(svc.status_and_quotas(&lease.project_id, edge).is_ok());
    assert_eq!(svc.feed_json(edge)["policies"]["stale"], false);
    let past = edge + 1; // one second later: stale everywhere
    let refused = svc.verify_customer(&sign(&claims()), past).unwrap_err();
    assert_eq!(refused, AuthError::PolicyStale);
    assert_eq!(
        svc.lease_check(&lease, past),
        Err(LeaseInvalidReason::PolicyStale)
    );
    let surface = svc.feed_json(past);
    assert_eq!(
        surface["policies"]["stale"], true,
        "the operator surface must call a refusing feed stale"
    );
    assert_eq!(surface["grants"]["stale"], true);
}

/// Item 65: a live lease re-proves its project's placement on this
/// cell, as request verification does, so a policy republished for
/// another cell ends it.
#[test]
fn a_lease_ends_when_its_project_is_placed_on_another_cell() {
    let svc = service();
    let lease = svc.verify_customer(&sign(&claims()), NOW).unwrap().lease();
    assert_eq!(svc.lease_check(&lease, NOW), Ok(()));
    place_on(&svc, "sin-cell-01");
    let refused = svc.verify_customer(&sign(&claims()), NOW).unwrap_err();
    assert_eq!(refused, AuthError::WrongCell);
    assert_eq!(
        svc.lease_check(&lease, NOW),
        Err(LeaseInvalidReason::ProjectMissing),
        "a lease must not outlive its project's placement on this cell"
    );
}
