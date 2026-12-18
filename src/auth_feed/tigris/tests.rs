#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
};
use sha2::Digest;

use super::{TigrisAuthFeed, format_hex32, objects_prefix, parse_head_manifest};
use crate::auth::{AuthError, AuthMode, AuthService};
use crate::auth_feed::RefreshOutcome;
use crate::auth_feed::binary::{
    empty_grant_sha, empty_policy_sha, encode_grant_partition_into, encode_policy_partition_into,
    merkle_root, partition_of,
};
use crate::project_policy::{
    ContainerKind, CredentialGrant, CredentialStatus, ProjectPolicy, ProjectQuotas, ProjectStatus,
};
use crate::tenant::{ProjectId, ScopeSet, StreamGrant};

#[derive(Debug)]
struct CountingStore {
    inner: Arc<InMemory>,
    gets: AtomicUsize,
}

impl CountingStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemory::new()),
            gets: AtomicUsize::new(0),
        })
    }

    fn take_gets(&self) -> usize {
        self.gets.swap(0, Ordering::AcqRel)
    }
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CountingStore")
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OsResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> OsResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> OsResult<GetResult> {
        self.gets.fetch_add(1, Ordering::AcqRel);
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, OsResult<ObjectPath>>,
    ) -> BoxStream<'static, OsResult<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjectPath>) -> OsResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> OsResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[derive(serde::Serialize)]
struct TestKeyItem<'a> {
    kid: &'a str,
    alg: &'a str,
    aud: &'a str,
    pem: &'a str,
}

#[derive(serde::Serialize)]
struct TestKeysDoc<'a> {
    feed_version: u64,
    keys: [TestKeyItem<'a>; 1],
}

#[derive(serde::Serialize)]
struct TestFeedHead {
    feed_version: u64,
    count: usize,
    merkle_root: String,
    partitions: Vec<String>,
}

#[derive(serde::Serialize)]
struct TestHeadManifest {
    format_version: u32,
    cell_id: String,
    feed_version: u64,
    keys_sha256: String,
    policies: TestFeedHead,
    grants: TestFeedHead,
}

fn test_keys_json() -> Bytes {
    const PUB: &str = include_str!("../../dst/fixtures/mt-test-rsa.pub.pem");
    let doc = TestKeysDoc {
        feed_version: 1,
        keys: [TestKeyItem {
            kid: "k1",
            alg: "RS256",
            aud: "prisma-streams-data",
            pem: PUB,
        }],
    };
    Bytes::from(serde_json::to_vec(&doc).unwrap())
}

fn mk_policy(id: &str, ver: u64) -> ProjectPolicy {
    ProjectPolicy {
        project_id: ProjectId::new(id).unwrap(),
        cell_id: Arc::from("cell-1"),
        project_policy_version: ver,
        ownership_version: 1,
        kind: ContainerKind::Streams,
        status: ProjectStatus::Active,
        quotas: ProjectQuotas {
            requests_per_sec: 100,
            ..ProjectQuotas::default()
        },
    }
}

fn mk_grant(cred: &str, proj: &str, ver: u64) -> CredentialGrant {
    CredentialGrant {
        credential_id: Arc::from(cred),
        project_id: ProjectId::new(proj).unwrap(),
        grant_version: ver,
        status: CredentialStatus::Active,
        scopes: ScopeSet::parse("streams.records.read").0,
        grant: StreamGrant::All,
        expires_at: None,
    }
}

const HEAD_KEY: &str = "cells/cell-1/feeds-bundle.json";

async fn publish_to_store(
    store: &CountingStore,
    keys_bytes: &Bytes,
    feed_version: u64,
    policies: &[ProjectPolicy],
    grants: &[CredentialGrant],
) -> [u8; 32] {
    let head_key = HEAD_KEY;
    let obj_dir = objects_prefix(head_key);
    let keys_sha: [u8; 32] = sha2::Sha256::digest(keys_bytes).into();
    let keys_path = ObjectPath::parse(format!("{obj_dir}/{}", format_hex32(keys_sha))).unwrap();
    store
        .put(&keys_path, keys_bytes.clone().into())
        .await
        .unwrap();

    let mut p_buckets: BTreeMap<u8, Vec<&ProjectPolicy>> = BTreeMap::new();
    for p in policies {
        p_buckets
            .entry(partition_of(p.project_id.as_str()))
            .or_default()
            .push(p);
    }
    let mut p_shas = std::array::from_fn(|i| empty_policy_sha(u8::try_from(i).unwrap()));
    let mut buf = Vec::new();
    for (part, list) in p_buckets {
        encode_policy_partition_into(part, &list, &mut buf).unwrap();
        let sha: [u8; 32] = sha2::Sha256::digest(&buf).into();
        p_shas[usize::from(part)] = sha;
        let path = ObjectPath::parse(format!("{obj_dir}/{}", format_hex32(sha))).unwrap();
        store
            .put(&path, Bytes::copy_from_slice(&buf).into())
            .await
            .unwrap();
    }

    let mut g_buckets: BTreeMap<u8, Vec<&CredentialGrant>> = BTreeMap::new();
    for g in grants {
        g_buckets
            .entry(partition_of(g.credential_id.as_ref()))
            .or_default()
            .push(g);
    }
    let mut g_shas = std::array::from_fn(|i| empty_grant_sha(u8::try_from(i).unwrap()));
    for (part, list) in g_buckets {
        encode_grant_partition_into(part, &list, &mut buf).unwrap();
        let sha: [u8; 32] = sha2::Sha256::digest(&buf).into();
        g_shas[usize::from(part)] = sha;
        let path = ObjectPath::parse(format!("{obj_dir}/{}", format_hex32(sha))).unwrap();
        store
            .put(&path, Bytes::copy_from_slice(&buf).into())
            .await
            .unwrap();
    }

    let manifest = TestHeadManifest {
        format_version: 1,
        cell_id: "cell-1".into(),
        feed_version,
        keys_sha256: format_hex32(keys_sha),
        policies: TestFeedHead {
            feed_version,
            count: policies.len(),
            merkle_root: format_hex32(merkle_root(&p_shas)),
            partitions: p_shas.iter().map(|s| format_hex32(*s)).collect(),
        },
        grants: TestFeedHead {
            feed_version,
            count: grants.len(),
            merkle_root: format_hex32(merkle_root(&g_shas)),
            partitions: g_shas.iter().map(|s| format_hex32(*s)).collect(),
        },
    };
    let head_path = ObjectPath::parse(head_key).unwrap();
    store
        .put(
            &head_path,
            Bytes::from(serde_json::to_vec(&manifest).unwrap()).into(),
        )
        .await
        .unwrap();
    p_shas[usize::from(partition_of("proj_alpha"))]
}

#[test]
fn manifest_rejects_wrong_cell_version_or_merkle_before_any_fetch() {
    let p_shas = std::array::from_fn(|i| empty_policy_sha(u8::try_from(i).unwrap()));
    let g_shas = std::array::from_fn(|i| empty_grant_sha(u8::try_from(i).unwrap()));
    let base = |cell: &str, ver: u32, bad_merkle: bool| {
        let mut root = merkle_root(&p_shas);
        if bad_merkle {
            root[0] ^= 0xff;
        }
        let doc = TestHeadManifest {
            format_version: ver,
            cell_id: cell.into(),
            feed_version: 1,
            keys_sha256: format_hex32([0x11; 32]),
            policies: TestFeedHead {
                feed_version: 1,
                count: 0,
                merkle_root: format_hex32(root),
                partitions: p_shas.iter().map(|s| format_hex32(*s)).collect(),
            },
            grants: TestFeedHead {
                feed_version: 1,
                count: 0,
                merkle_root: format_hex32(merkle_root(&g_shas)),
                partitions: g_shas.iter().map(|s| format_hex32(*s)).collect(),
            },
        };
        serde_json::to_vec(&doc).unwrap()
    };
    assert!(parse_head_manifest(&base("cell-1", 1, false), "cell-1").is_ok());
    assert!(parse_head_manifest(&base("cell-2", 1, false), "cell-1").is_err());
    assert!(parse_head_manifest(&base("cell-1", 2, false), "cell-1").is_err());
    assert!(parse_head_manifest(&base("cell-1", 1, true), "cell-1").is_err());
    assert_eq!(
        objects_prefix("cells/c1/feeds-bundle.json"),
        "cells/c1/objects"
    );
    assert_eq!(objects_prefix("feeds-bundle.json"), "objects");
}

#[tokio::test(crate = "crate::test_rt")]
async fn tigris_poller_boot_304_and_incremental_diff() {
    let store = CountingStore::new();
    let keys = test_keys_json();
    let auth = Arc::new(
        AuthService::new(AuthMode::Enforce, "https://auth.prisma.io".into(), "cell-1").unwrap(),
    );
    publish_to_store(
        &store,
        &keys,
        1,
        &[mk_policy("proj_alpha", 1)],
        &[mk_grant("strcred_alpha", "proj_alpha", 1)],
    )
    .await;

    let mut poller = TigrisAuthFeed::new(store.clone(), HEAD_KEY, Arc::clone(&auth)).unwrap();
    // 1. Cold boot: 1 head + 1 keys + 1 policy part + 1 grant part = 4 GETs.
    let r1 = poller.poll_once().await;
    assert!(!r1.not_modified);
    assert_eq!(
        [r1.keys, r1.policies, r1.grants],
        [RefreshOutcome::Published; 3]
    );
    assert_eq!(store.take_gets(), 4);
    let fj = auth.feed_json(crate::auth_feed::unix_now());
    assert_eq!(fj["jwks"]["keys"], 1);
    assert_eq!(fj["policies"]["projects"], 1);
    assert_eq!(fj["grants"]["credentials"], 1);

    // 2. Unchanged manifest -> 304 Not Modified in 1 GET, refreshing ALL 3 feeds.
    let r2 = poller.poll_once().await;
    assert!(r2.not_modified);
    assert_eq!(store.take_gets(), 1);
    let future = crate::auth_feed::unix_now() + 10;
    let fj2 = auth.feed_json(future);
    assert!(fj2["jwks"]["ageSecs"].as_i64().is_some());
    assert!(fj2["policies"]["ageSecs"].as_i64().is_some());
    assert!(fj2["grants"]["ageSecs"].as_i64().is_some());

    // 3. Incremental update: change only proj_alpha -> 1 head + 1 policy part = 2 GETs.
    publish_to_store(
        &store,
        &keys,
        2,
        &[mk_policy("proj_alpha", 2)],
        &[mk_grant("strcred_alpha", "proj_alpha", 1)],
    )
    .await;
    let r3 = poller.poll_once().await;
    assert!(!r3.not_modified);
    assert_eq!(
        [r3.keys, r3.policies, r3.grants],
        [RefreshOutcome::Published; 3]
    );
    assert_eq!(store.take_gets(), 2);
    assert_eq!(
        auth.feed_json(crate::auth_feed::unix_now())["policies"]["feedVersion"],
        2
    );
}

#[tokio::test(crate = "crate::test_rt")]
async fn tigris_poller_partial_failure_clears_etag_and_nvme_error_repairs() {
    let store = CountingStore::new();
    let keys = test_keys_json();
    let auth = Arc::new(
        AuthService::new(AuthMode::Enforce, "https://auth.prisma.io".into(), "cell-1").unwrap(),
    );
    let p1 = mk_policy("proj_alpha", 1);
    let g1 = mk_grant("strcred_alpha", "proj_alpha", 1);
    let p_sha = publish_to_store(&store, &keys, 1, &[p1], &[g1]).await;

    let mut poller = TigrisAuthFeed::new(store.clone(), HEAD_KEY, Arc::clone(&auth)).unwrap();
    let r1 = poller.poll_once().await;
    assert_eq!(
        [r1.keys, r1.policies, r1.grants],
        [RefreshOutcome::Published; 3]
    );
    assert!(poller.last_etag.is_some());

    // Partial failure: delete new grant object -> policies succeed, grants fail -> last_etag cleared.
    let g2 = mk_grant("strcred_alpha", "proj_alpha", 2);
    let p_sha_v2 = publish_to_store(
        &store,
        &keys,
        2,
        &[mk_policy("proj_alpha", 2)],
        std::slice::from_ref(&g2),
    )
    .await;
    let mut g_buf = Vec::new();
    encode_grant_partition_into(partition_of("strcred_alpha"), &[&g2], &mut g_buf).unwrap();
    let g_sha: [u8; 32] = sha2::Sha256::digest(&g_buf).into();
    let g_obj_path =
        ObjectPath::parse(format!("cells/cell-1/objects/{}", format_hex32(g_sha))).unwrap();
    store.delete(&g_obj_path).await.unwrap();

    let r2 = poller.poll_once().await;
    assert_eq!(r2.policies, RefreshOutcome::Published);
    assert_eq!(r2.grants, RefreshOutcome::Unavailable);
    assert!(poller.last_etag.is_none());

    // Restore grant object -> recovers cleanly on next poll.
    store
        .put(&g_obj_path, Bytes::from(g_buf).into())
        .await
        .unwrap();
    let r3 = poller.poll_once().await;
    assert_eq!(
        [r3.keys, r3.policies, r3.grants],
        [RefreshOutcome::Published; 3]
    );
    assert!(poller.last_etag.is_some());
    assert_ne!(p_sha, p_sha_v2);

    // NVMe error repair (Trap 1): deleting NVMe file bumps etag_clear_seq so next poll heals it.
    let pid = ProjectId::new("proj_alpha").unwrap();
    let served_sha = auth
        .policy_served_sha_for_test(partition_of("proj_alpha"))
        .expect("non-empty policy partition");
    auth.evict_partition_caches_for_test();
    std::fs::remove_file(auth.nvme_partition_path_for_test(served_sha)).unwrap();
    assert_eq!(
        auth.status_and_quotas(&pid, crate::auth_feed::unix_now()),
        Err(AuthError::PolicyStale)
    );
    let r4 = poller.poll_once().await;
    assert!(!r4.not_modified);
    assert_eq!(
        [r4.keys, r4.policies, r4.grants],
        [RefreshOutcome::Published; 3]
    );
    assert!(
        auth.status_and_quotas(&pid, crate::auth_feed::unix_now())
            .is_ok()
    );
}

#[tokio::test(crate = "crate::test_rt")]
async fn tigris_poller_retries_nvme_repair_after_transient_s3_failure() {
    let store = CountingStore::new();
    let keys = test_keys_json();
    let auth = Arc::new(
        AuthService::new(AuthMode::Enforce, "https://auth.prisma.io".into(), "cell-1").unwrap(),
    );
    let p1 = mk_policy("proj_alpha", 1);
    let g1 = mk_grant("strcred_alpha", "proj_alpha", 1);
    let _p_sha = publish_to_store(&store, &keys, 1, &[p1], &[g1]).await;

    let mut poller = TigrisAuthFeed::new(store.clone(), HEAD_KEY, Arc::clone(&auth)).unwrap();
    let r1 = poller.poll_once().await;
    assert_eq!(
        [r1.keys, r1.policies, r1.grants],
        [RefreshOutcome::Published; 3]
    );
    assert!(poller.last_etag.is_some());

    // Delete the served NVMe partition file and trigger PolicyStale (bumps etag_clear_seq).
    let pid = ProjectId::new("proj_alpha").unwrap();
    let served_sha = auth
        .policy_served_sha_for_test(partition_of("proj_alpha"))
        .expect("non-empty policy partition");
    auth.evict_partition_caches_for_test();
    std::fs::remove_file(auth.nvme_partition_path_for_test(served_sha)).unwrap();
    assert_eq!(
        auth.status_and_quotas(&pid, crate::auth_feed::unix_now()),
        Err(AuthError::PolicyStale)
    );

    // Transient S3 failure during the first repair poll (head manifest temporarily absent).
    let head_path = ObjectPath::parse(HEAD_KEY).unwrap();
    let saved_head = store.get(&head_path).await.unwrap().bytes().await.unwrap();
    store.delete(&head_path).await.unwrap();
    let r2 = poller.poll_once().await;
    assert_eq!(
        [r2.keys, r2.policies, r2.grants],
        [RefreshOutcome::Unavailable; 3]
    );

    // Restore head manifest and poll again with NO intervening request: repair MUST still run!
    store.put(&head_path, saved_head.into()).await.unwrap();
    let r3 = poller.poll_once().await;
    assert!(!r3.not_modified);
    assert_eq!(
        [r3.keys, r3.policies, r3.grants],
        [RefreshOutcome::Published; 3]
    );
    assert!(
        auth.status_and_quotas(&pid, crate::auth_feed::unix_now())
            .is_ok(),
        "NVMe partition must be repaired on retry after transient S3 failure"
    );
}
