use std::collections::HashMap;
use std::sync::{Arc, Barrier};

use super::{AuthService, HighWater, JwksKey, JwksSnapshot, feed_fp};
use crate::auth::AuthMode;
use crate::auth::ceiling::{CellCeiling, SharedBounds};
use crate::project_policy::{
    ContainerKind, CredentialGrant, CredentialStatus, GrantSnapshot, PolicySnapshot, ProjectPolicy,
    ProjectQuotas, ProjectStatus,
};
use crate::tenant::{ProjectId, ScopeSet, StreamGrant};

const WORKERS: u64 = 8;
const ROUNDS: u64 = 128;

#[derive(Clone, Copy, Debug)]
enum Feed {
    Keys,
    Policies,
    Grants,
}

impl Feed {
    fn publish(self, service: &AuthService, version: u64) -> Result<(), &'static str> {
        match self {
            Self::Keys => service.publish_jwks(JwksSnapshot {
                feed_version: version,
                ..JwksSnapshot::empty()
            }),
            Self::Policies => service.publish_policies(PolicySnapshot {
                feed_version: version,
                ..PolicySnapshot::empty()
            }),
            Self::Grants => service.publish_grants(GrantSnapshot {
                feed_version: version,
                ..GrantSnapshot::empty()
            }),
        }
    }

    fn version(self, service: &AuthService) -> u64 {
        match self {
            Self::Keys => service.jwks.load().feed_version,
            Self::Policies => service.projects.load().feed_version,
            Self::Grants => service.credentials.load().feed_version,
        }
    }
}

fn service() -> AuthService {
    AuthService::new(
        AuthMode::Enforce,
        "https://auth.prisma.io".into(),
        "test-cell",
    )
    .unwrap()
}

/// Scoped threads always join before returning, including a worker assertion
/// failure. The barrier starts real simultaneous callers of the production API.
fn contend(feed: Feed) {
    let service = service();
    let start = Barrier::new(usize::try_from(WORKERS).unwrap());
    std::thread::scope(|scope| {
        for worker in 0..WORKERS {
            let service = &service;
            let start = &start;
            scope.spawn(move || publish_rounds(feed, service, start, worker));
        }
    });
    assert_eq!(feed.version(&service), WORKERS * ROUNDS);
    assert_eq!(
        *service.generation_watch().borrow(),
        service.auth_generation()
    );
}

fn publish_rounds(feed: Feed, service: &AuthService, start: &Barrier, worker: u64) {
    start.wait();
    for round in 0..ROUNDS {
        let version = round * WORKERS + worker + 1;
        if feed.publish(service, version).is_ok() {
            assert!(feed.version(service) >= version, "{feed:?} moved backward");
        }
    }
}

#[test]
fn concurrent_jwks_publications_preserve_snapshot_order() {
    contend(Feed::Keys);
}

#[test]
fn concurrent_policy_publications_preserve_snapshot_order() {
    contend(Feed::Policies);
}

#[test]
fn concurrent_grant_publications_preserve_snapshot_order() {
    contend(Feed::Grants);
}

fn policy(version: u64) -> ProjectPolicy {
    ProjectPolicy {
        project_id: ProjectId::new("proj-publish").unwrap(),
        cell_id: Arc::from("test-cell"),
        project_policy_version: version,
        ownership_version: version,
        kind: crate::project_policy::ContainerKind::Streams,
        status: ProjectStatus::Active,
        quotas: ProjectQuotas::default(),
    }
}

fn grant(version: u64) -> CredentialGrant {
    CredentialGrant {
        credential_id: Arc::from("cred-publish"),
        project_id: ProjectId::new("proj-publish").unwrap(),
        grant_version: version,
        status: CredentialStatus::Active,
        scopes: ScopeSet::parse("streams.records.read").0,
        grant: StreamGrant::All,
        expires_at: None,
    }
}

fn keys(version: u64, fingerprint: u8) -> JwksSnapshot {
    let public = include_bytes!("../../dst/fixtures/mt-test-rsa.pub.pem");
    JwksSnapshot {
        keys: HashMap::from([(
            "key-publish".into(),
            JwksKey {
                alg: jsonwebtoken::Algorithm::RS256,
                key: jsonwebtoken::DecodingKey::from_rsa_pem(public).unwrap(),
                aud: crate::auth::KeyAudience::Customer,
                fp: [fingerprint; 32],
                material: [0; 32],
            },
        )]),
        fetched_at_unix: 100,
        feed_version: version,
    }
}

fn history(service: &AuthService) -> [u8; 32] {
    feed_fp(&*service.high_water.lock().unwrap())
}

#[test]
fn refused_policy_changes_neither_snapshot_history_nor_generation() {
    let service = service();
    let original = policy(7);
    service
        .publish_policies(PolicySnapshot {
            projects: HashMap::from([(original.project_id.clone(), original.clone())]),
            fetched_at_unix: 100,
            feed_version: 10,
        })
        .unwrap();
    let before = service.projects.load_full();
    let history_before = history(&service);
    let generation = service.auth_generation();
    let mut changed = original;
    changed.status = ProjectStatus::Suspended;
    assert_eq!(
        service.publish_policies(PolicySnapshot {
            projects: HashMap::from([(changed.project_id.clone(), changed)]),
            fetched_at_unix: 200,
            feed_version: 11,
        }),
        Err("same project version with different content")
    );
    assert!(Arc::ptr_eq(&before, &service.projects.load_full()));
    assert_eq!(history(&service), history_before);
    assert_eq!(service.auth_generation(), generation);
    assert_eq!(*service.generation_watch().borrow(), generation);
}

/// Edge #253: a container's kind is fixed at its creation. A policy that
/// changes it, even at a newer version, is refused and changes nothing.
#[test]
fn a_policy_that_changes_its_containers_kind_is_refused() {
    let service = service();
    let snapshot = |p: ProjectPolicy, feed_version| PolicySnapshot {
        projects: HashMap::from([(p.project_id.clone(), p)]),
        fetched_at_unix: 100,
        feed_version,
    };
    service.publish_policies(snapshot(policy(7), 10)).unwrap();
    let before = service.projects.load_full();
    let mut changed = policy(8);
    changed.kind = ContainerKind::Queues;
    assert_eq!(
        service.publish_policies(snapshot(changed, 11)),
        Err("kind changed")
    );
    assert!(Arc::ptr_eq(&before, &service.projects.load_full()));
    service.publish_policies(snapshot(policy(8), 11)).unwrap();
}

/// Shared-cells H1: a policy publishes at its effective quotas, and the
/// cell's ceiling is fixed at the first publication: an install after it
/// is refused, and that cell keeps publishing the feed's quotas.
#[test]
fn policies_publish_through_the_ceiling_fixed_at_the_first_publication() {
    let bounds = SharedBounds {
        inflight: 64,
        ..SharedBounds::default()
    };
    let (shared, late) = (service(), service());
    shared
        .install_cell_ceiling(CellCeiling::shared(8, bounds))
        .unwrap();
    let pid = policy(1).project_id;
    for service in [&shared, &late] {
        service
            .publish_policies(PolicySnapshot {
                projects: HashMap::from([(pid.clone(), policy(1))]),
                fetched_at_unix: 100,
                feed_version: 1,
            })
            .unwrap();
    }
    let refused = late.install_cell_ceiling(CellCeiling::shared(8, bounds));
    assert!(refused.is_err(), "an install after the first publication");
    let inflight = |s: &AuthService| {
        s.projects
            .load()
            .get(&pid)
            .unwrap()
            .unwrap()
            .quotas
            .max_inflight_requests
    };
    assert_eq!((inflight(&shared), inflight(&late)), (64 / 8, 0));
}

#[test]
fn refused_grant_changes_neither_snapshot_history_nor_generation() {
    let service = service();
    let original = grant(7);
    service
        .publish_grants(GrantSnapshot {
            credentials: HashMap::from([(original.credential_id.clone(), original.clone())]),
            fetched_at_unix: 100,
            feed_version: 10,
        })
        .unwrap();
    let before = service.credentials.load_full();
    let history_before = history(&service);
    let generation = service.auth_generation();
    let mut changed = original;
    changed.status = CredentialStatus::Revoked;
    assert_eq!(
        service.publish_grants(GrantSnapshot {
            credentials: HashMap::from([(changed.credential_id.clone(), changed)]),
            fetched_at_unix: 200,
            feed_version: 11,
        }),
        Err("same grant_version with different content")
    );
    assert!(Arc::ptr_eq(&before, &service.credentials.load_full()));
    assert_eq!(history(&service), history_before);
    assert_eq!(service.auth_generation(), generation);
    assert_eq!(*service.generation_watch().borrow(), generation);
}

#[test]
fn refused_key_rebinding_changes_neither_snapshot_history_nor_generation() {
    let service = service();
    service.publish_jwks(keys(10, 1)).unwrap();
    let before = service.jwks.load_full();
    let history_before = history(&service);
    let generation = service.auth_generation();
    assert_eq!(
        service.publish_jwks(keys(11, 2)),
        Err("kid rebound to different key material or audience")
    );
    assert!(Arc::ptr_eq(&before, &service.jwks.load_full()));
    assert_eq!(history(&service), history_before);
    assert_eq!(service.auth_generation(), generation);
    assert_eq!(*service.generation_watch().borrow(), generation);
}

#[test]
fn partial_history_poison_refuses_every_feed_publisher() {
    let service = service();
    let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut history = service.high_water.lock().unwrap();
        history.policy_gen = Some((10, [1; 32]));
        panic!("simulated interruption between history and snapshot publication");
    }));
    assert!(poisoned.is_err());
    for feed in [Feed::Keys, Feed::Policies, Feed::Grants] {
        let attempt =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| feed.publish(&service, 11)));
        assert!(
            attempt.is_err(),
            "{feed:?} must not recover partial history"
        );
        assert_eq!(feed.version(&service), 0);
    }
    assert_eq!(service.auth_generation(), 0);
    assert_eq!(*service.generation_watch().borrow(), 0);
}

#[test]
fn omitted_records_require_new_versions_and_keep_one_fifo_entry_per_identity() {
    let mut history = HighWater::default();
    let original = policy(10);
    let credential = grant(10);
    history.tombstone_project(&original.project_id, &original);
    history.tombstone_project(&original.project_id, &original);
    history.tombstone_credential(&credential.credential_id, &credential);
    history.tombstone_credential(&credential.credential_id, &credential);
    assert!(
        history.projects[&original.project_id]
            .check(&original)
            .is_err()
    );
    assert!(
        history.credentials[&credential.credential_id]
            .check(&credential)
            .is_err()
    );
    let next_project = policy(11);
    let next_credential = grant(11);
    history.projects[&original.project_id]
        .check(&next_project)
        .unwrap();
    history.credentials[&credential.credential_id]
        .check(&next_credential)
        .unwrap();
    assert_eq!(history.p_order.len(), 1);
    assert_eq!(history.c_order.len(), 1);
}

fn policy_snap(items: Vec<ProjectPolicy>, feed_version: u64) -> PolicySnapshot {
    PolicySnapshot {
        projects: items
            .into_iter()
            .map(|p| (p.project_id.clone(), p))
            .collect(),
        fetched_at_unix: 100,
        feed_version,
    }
}

fn grant_snap(items: Vec<CredentialGrant>, feed_version: u64) -> GrantSnapshot {
    GrantSnapshot {
        credentials: items
            .into_iter()
            .map(|g| (g.credential_id.clone(), g))
            .collect(),
        fetched_at_unix: 100,
        feed_version,
    }
}

#[test]
fn live_entries_do_not_duplicate_into_high_water_and_grants_share_policy_project_ids() {
    let service = service();
    let p_a = policy(10);
    let mut p_b = policy(10);
    p_b.project_id = ProjectId::new("proj-publish-b").unwrap();
    service
        .publish_policies(policy_snap(vec![p_a.clone(), p_b.clone()], 1))
        .unwrap();
    let g_a = grant(10);
    let mut g_b = grant(10);
    g_b.credential_id = Arc::from("cred-publish-b");
    g_b.project_id = ProjectId::new("proj-publish-b").unwrap();
    service
        .publish_grants(grant_snap(vec![g_a.clone(), g_b.clone()], 1))
        .unwrap();
    {
        let hw = service.high_water.lock().unwrap();
        assert_eq!((hw.projects.len(), hw.p_order.len()), (0, 0));
        assert_eq!((hw.credentials.len(), hw.c_order.len()), (0, 0));
    }
    let (pols, creds) = (service.projects.load(), service.credentials.load());
    assert_eq!(pols.len(), 2);
    assert_eq!(creds.len(), 2);
    assert_eq!(
        creds
            .get(g_a.credential_id.as_ref())
            .unwrap()
            .unwrap()
            .project_id,
        pols.get(&p_a.project_id).unwrap().unwrap().project_id,
    );

    // Omitting proj-a and cred-a tombstones only the omitted entries.
    service
        .publish_policies(policy_snap(vec![p_b.clone()], 2))
        .unwrap();
    service
        .publish_grants(grant_snap(vec![g_b.clone()], 2))
        .unwrap();
    {
        let hw = service.high_water.lock().unwrap();
        assert_eq!((hw.projects.len(), hw.credentials.len()), (1, 1));
    }

    // Reintroducing omitted proj-a at the same version or with a changed kind fails.
    assert!(
        service
            .publish_policies(policy_snap(vec![p_a, p_b.clone()], 3))
            .is_err()
    );
    let mut wrong_kind = policy(11);
    wrong_kind.kind = ContainerKind::Queues;
    assert_eq!(
        service.publish_policies(policy_snap(vec![wrong_kind, p_b.clone()], 3)),
        Err("kind changed")
    );

    // Reintroducing at a strictly newer version succeeds and clears the tombstone.
    service
        .publish_policies(policy_snap(vec![policy(11), p_b], 3))
        .unwrap();
    service
        .publish_grants(grant_snap(vec![grant(11), g_b], 3))
        .unwrap();
    let hw = service.high_water.lock().unwrap();
    assert_eq!((hw.projects.len(), hw.credentials.len()), (0, 0));
}

#[test]
fn snapshot_content_digest_uses_binary_encoding_and_covers_every_field() {
    let p_base = policy(1);
    let snap_base = policy_snap(vec![p_base.clone()], 1);
    let d_base = snap_base.content_digest();
    // Order-independent and distinct from the old Debug-formatted digest.
    let mut old_debug = sha2::Sha256::new();
    use sha2::Digest;
    old_debug.update(1u64.to_le_bytes());
    old_debug.update(format!("{p_base:?}").as_bytes());
    old_debug.update([0u8]);
    let old_bytes: [u8; 32] = old_debug.finalize().into();
    assert_ne!(
        d_base, old_bytes,
        "content_digest must hash binary fields directly rather than Debug strings"
    );

    let mut variants = Vec::new();
    let mut p = p_base.clone();
    p.cell_id = Arc::from("other-cell");
    variants.push(p);
    let mut p = p_base.clone();
    p.project_policy_version += 1;
    variants.push(p);
    let mut p = p_base.clone();
    p.ownership_version += 1;
    variants.push(p);
    let mut p = p_base.clone();
    p.kind = ContainerKind::Queues;
    variants.push(p);
    let mut p = p_base.clone();
    p.status = ProjectStatus::Suspended;
    variants.push(p);
    let mut p = p_base.clone();
    p.quotas.requests_per_sec = 42;
    variants.push(p);
    let mut p = p_base;
    p.quotas.byte_weight = 3;
    variants.push(p);
    for changed in variants {
        assert_ne!(
            policy_snap(vec![changed], 1).content_digest(),
            d_base,
            "every ProjectPolicy / ProjectQuotas field must affect content_digest"
        );
    }

    let g_base = grant(1);
    let g_digest = grant_snap(vec![g_base.clone()], 1).content_digest();
    let mut g_variants = Vec::new();
    let mut g = g_base.clone();
    g.grant_version += 1;
    g_variants.push(g);
    let mut g = g_base.clone();
    g.status = CredentialStatus::Revoked;
    g_variants.push(g);
    let mut g = g_base.clone();
    g.scopes = ScopeSet::parse("streams.records.read streams.records.append").0;
    g_variants.push(g);
    let mut g = g_base.clone();
    let pref = crate::tenant::CanonicalPrefix::normalize("logs").unwrap();
    g.grant = StreamGrant::Prefixes(Arc::from([pref]));
    g_variants.push(g);
    let mut g = g_base;
    g.expires_at = Some(12345);
    g_variants.push(g);
    for changed in g_variants {
        assert_ne!(
            grant_snap(vec![changed], 1).content_digest(),
            g_digest,
            "every CredentialGrant field must affect content_digest"
        );
    }
}

#[test]
fn content_digest_uses_bounded_single_partition_scratch() {
    let items: Vec<ProjectPolicy> = (0..4_096u64)
        .map(|i| {
            let mut p = policy(i + 1);
            p.project_id = ProjectId::new(&format!("proj-{i:06}")).unwrap();
            p
        })
        .collect();
    let snap = policy_snap(items, 1);
    let (digest_a, peak) = crate::test_alloc::peak_bytes(|| snap.content_digest());
    let digest_b = snap.content_digest();
    assert_eq!(digest_a, digest_b);
    assert!(
        peak <= 256 << 10,
        "merkle content_digest must stay bounded to bucket + single-partition scratch (peaked at {peak} bytes)"
    );
}
