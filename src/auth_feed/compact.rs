//! The policy and grant feeds parsed straight into their snapshots (tuning
//! item 3c, step 1): as a file is read, with no whole-file copy and no
//! list of parsed documents beside the map, and with one shared copy of
//! each distinct cell id and (in the grants) container id. The
//! strict rules are `parse_policies`' and `parse_grants`': an item that
//! breaks one refuses the whole feed.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;

use serde::de::{Deserialize, Deserializer, Error as _, SeqAccess, Visitor};
use sha2::Digest;

use super::{
    FileGrantSource, FilePolicySource, GrantDoc, PolicyDoc, RefreshOutcome, read_grant_file,
    read_policy_file, refresh_source, run_blocking,
};
use crate::auth::AuthService;
use crate::project_policy::{
    CredentialGrant, Fetched, GrantSnapshot, GrantSource, PolicySnapshot, PolicySource,
    ProjectPolicy,
};
use crate::tenant::{ProjectId, ScopeSet, StreamGrant};

struct ShaSink<'a>(&'a mut sha2::Sha256);

impl Write for ShaSink<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct HashingReader<R> {
    inner: R,
    hasher: sha2::Sha256,
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }
}

fn read_file_if_changed<T>(
    path: &Path,
    last_digest: Option<[u8; 32]>,
    parse: fn(&mut HashingReader<BufReader<std::fs::File>>) -> anyhow::Result<T>,
) -> anyhow::Result<Fetched<T>> {
    let mut file = std::fs::File::open(path)?;
    if let Some(expected) = last_digest {
        let mut hasher = sha2::Sha256::new();
        std::io::copy(&mut file, &mut ShaSink(&mut hasher))?;
        let digest: [u8; 32] = hasher.finalize().into();
        if digest == expected {
            return Ok(Fetched::Unchanged);
        }
        file.seek(SeekFrom::Start(0))?;
    }
    let mut reader = HashingReader {
        inner: BufReader::new(file),
        hasher: sha2::Sha256::new(),
    };
    let snapshot = parse(&mut reader)?;
    std::io::copy(&mut reader, &mut std::io::sink())?;
    let digest: [u8; 32] = reader.hasher.finalize().into();
    Ok(Fetched::WithDigest(digest, snapshot))
}

pub(super) fn read_policy_file_if_changed(
    path: &Path,
    last_digest: Option<[u8; 32]>,
) -> anyhow::Result<Fetched<PolicySnapshot>> {
    read_file_if_changed(path, last_digest, |r| read_policies(r))
}

pub(super) fn read_grant_file_if_changed(
    path: &Path,
    last_digest: Option<[u8; 32]>,
) -> anyhow::Result<Fetched<GrantSnapshot>> {
    read_file_if_changed(path, last_digest, |r| read_grants(r))
}

#[async_trait::async_trait]
impl PolicySource for FilePolicySource {
    async fn fetch(&self) -> anyhow::Result<PolicySnapshot> {
        let path = self.0.clone();
        run_blocking(move || read_policy_file(&path)).await
    }

    async fn fetch_if_changed(
        &self,
        last_digest: Option<[u8; 32]>,
    ) -> anyhow::Result<Fetched<PolicySnapshot>> {
        let path = self.0.clone();
        run_blocking(move || read_policy_file_if_changed(&path, last_digest)).await
    }
}

#[async_trait::async_trait]
impl GrantSource for FileGrantSource {
    async fn fetch(&self) -> anyhow::Result<GrantSnapshot> {
        let path = self.0.clone();
        run_blocking(move || read_grant_file(&path)).await
    }

    async fn fetch_if_changed(
        &self,
        last_digest: Option<[u8; 32]>,
    ) -> anyhow::Result<Fetched<GrantSnapshot>> {
        let path = self.0.clone();
        run_blocking(move || read_grant_file_if_changed(&path, last_digest)).await
    }
}

/// Refreshes policies and grants sequentially so a large tenant cell does not
/// build two full replacement maps in memory at the same time, and skips
/// reparsing when a file source confirms its bytes on disk are unchanged.
pub(super) async fn refresh_policies_and_grants(
    auth: &AuthService,
    policies: &dyn PolicySource,
    grants: &dyn GrantSource,
) -> (RefreshOutcome, RefreshOutcome) {
    let p_sha = auth.policies_file_digest();
    let p = refresh_source(
        "policies",
        policies.fetch_if_changed(p_sha),
        |fetched, fetched_at_unix| match fetched {
            Fetched::Snapshot(s) => auth
                .publish_policies(PolicySnapshot {
                    fetched_at_unix,
                    ..s
                })
                .map_err(str::to_owned),
            Fetched::WithDigest(sha, s) => auth
                .publish_policies_with_digest(
                    sha,
                    PolicySnapshot {
                        fetched_at_unix,
                        ..s
                    },
                )
                .map_err(str::to_owned),
            Fetched::Unchanged => p_sha
                .ok_or_else(|| "unchanged policy feed without prior digest".to_owned())
                .and_then(|sha| {
                    auth.refresh_policies_freshness(sha, fetched_at_unix)
                        .map_err(str::to_owned)
                }),
        },
    )
    .await;
    let g_sha = auth.grants_file_digest();
    let g = refresh_source(
        "grants",
        grants.fetch_if_changed(g_sha),
        |fetched, fetched_at_unix| match fetched {
            Fetched::Snapshot(s) => auth
                .publish_grants(GrantSnapshot {
                    fetched_at_unix,
                    ..s
                })
                .map_err(str::to_owned),
            Fetched::WithDigest(sha, s) => auth
                .publish_grants_with_digest(
                    sha,
                    GrantSnapshot {
                        fetched_at_unix,
                        ..s
                    },
                )
                .map_err(str::to_owned),
            Fetched::Unchanged => g_sha
                .ok_or_else(|| "unchanged grant feed without prior digest".to_owned())
                .and_then(|sha| {
                    auth.refresh_grants_freshness(sha, fetched_at_unix)
                        .map_err(str::to_owned)
                }),
        },
    )
    .await;
    (p, g)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyFeed {
    feed_version: u64,
    #[serde(rename = "containers")]
    projects: Policies,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct GrantFeed {
    feed_version: u64,
    credentials: Grants,
}

/// The `containers` list, as the map it becomes.
struct Policies(HashMap<ProjectId, ProjectPolicy>);

/// The `credentials` list, as the map it becomes.
// mt-lint: allow(name-keyed-map): credential id -> grant (the feed snapshot itself)
struct Grants(HashMap<Arc<str>, CredentialGrant>);

/// The policy snapshot `reader` holds, parsed as it is read, unstamped.
pub(super) fn read_policies(reader: impl std::io::Read) -> anyhow::Result<PolicySnapshot> {
    let feed: PolicyFeed = serde_json::from_reader(reader)?;
    Ok(PolicySnapshot {
        projects: feed.projects.0,
        fetched_at_unix: 0,
        feed_version: feed.feed_version,
    })
}

/// The grant snapshot `reader` holds, parsed as it is read, unstamped.
pub(super) fn read_grants(reader: impl std::io::Read) -> anyhow::Result<GrantSnapshot> {
    let feed: GrantFeed = serde_json::from_reader(reader)?;
    Ok(GrantSnapshot {
        credentials: feed.credentials.0,
        fetched_at_unix: 0,
        feed_version: feed.feed_version,
    })
}

/// One shared copy of each distinct value.
struct Interned<T>(HashSet<T>);

impl<T: Clone + Eq + std::hash::Hash> Interned<T> {
    fn new() -> Self {
        Self(HashSet::new())
    }

    fn share(&mut self, value: T) -> T {
        if let Some(shared) = self.0.get(&value) {
            return shared.clone();
        }
        self.0.insert(value.clone());
        value
    }
}

impl<'de> Deserialize<'de> for Policies {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(PoliciesVisitor)
    }
}

struct PoliciesVisitor;

impl<'de> Visitor<'de> for PoliciesVisitor {
    type Value = Policies;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a list of container policies")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Policies, A::Error> {
        let mut projects = HashMap::with_capacity(items.size_hint().unwrap_or(0));
        let mut cells = Interned::new();
        while let Some(doc) = items.next_element::<PolicyDoc>()? {
            crate::tenant::validate_cell_id(&doc.cell_id).map_err(|e| {
                A::Error::custom(format!("project {:?}: bad cell_id: {e}", doc.project_id))
            })?;
            let policy = ProjectPolicy {
                project_id: doc.project_id.clone(),
                cell_id: cells.share(Arc::<str>::from(doc.cell_id)),
                project_policy_version: doc.project_policy_version,
                ownership_version: doc.ownership_version,
                kind: doc.kind,
                status: doc.status,
                quotas: doc.quotas,
            };
            if projects.insert(doc.project_id.clone(), policy).is_some() {
                let duplicate = format!("duplicate project {:?}", doc.project_id);
                return Err(A::Error::custom(duplicate));
            }
        }
        Ok(Policies(projects))
    }
}

impl<'de> Deserialize<'de> for Grants {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(GrantsVisitor)
    }
}

struct GrantsVisitor;

impl<'de> Visitor<'de> for GrantsVisitor {
    type Value = Grants;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a list of credential grants")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Grants, A::Error> {
        let mut credentials = HashMap::with_capacity(items.size_hint().unwrap_or(0));
        let mut projects = Interned::new();
        while let Some(doc) = items.next_element::<GrantDoc>()? {
            let mut grant = grant(doc).map_err(|e| A::Error::custom(format!("{e:#}")))?;
            grant.project_id = projects.share(grant.project_id);
            let id = grant.credential_id.clone();
            if credentials.insert(id.clone(), grant).is_some() {
                return Err(A::Error::custom(format!("duplicate credential {id:?}")));
            }
        }
        Ok(Grants(credentials))
    }
}

/// One credential's grant, refused as `parse_grants` refuses it: an empty
/// id, an unknown scope, an empty or malformed `stream_prefixes`.
fn grant(g: GrantDoc) -> anyhow::Result<CredentialGrant> {
    anyhow::ensure!(!g.credential_id.is_empty(), "credential with empty id");
    let (scopes, unknown) = ScopeSet::parse(&g.scopes);
    anyhow::ensure!(
        unknown == 0,
        "credential {:?}: {unknown} unknown scope(s) in {:?} — a typo \
         here silently narrows authority, refuse it at load",
        g.credential_id,
        g.scopes
    );
    let grant = match g.stream_prefixes {
        None => StreamGrant::All,
        Some(v) if v.is_empty() => anyhow::bail!(
            "credential {:?}: stream_prefixes is an EMPTY array (grants \
             nothing); omit the field for all-streams or list prefixes",
            g.credential_id
        ),
        Some(v) => {
            // Review item 6: the same SET normalizer as tokens —
            // per-prefix grammar, the 64-prefix cap, and redundancy
            // pruning.
            let refs: Vec<&str> = v.iter().map(|s| s.as_str()).collect();
            let set = crate::tenant::normalize_prefix_set(&refs).map_err(|e| {
                anyhow::anyhow!("credential {:?}: stream_prefixes: {e:?}", g.credential_id)
            })?;
            StreamGrant::Prefixes(set.into())
        }
    };
    Ok(CredentialGrant {
        credential_id: Arc::from(g.credential_id.as_str()),
        project_id: g.project_id,
        grant_version: g.grant_version,
        status: g.status,
        scopes,
        grant,
        expires_at: g.expires_at,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        AuthService, Fetched, FileGrantSource, FilePolicySource, GrantSnapshot, GrantSource,
        PolicySnapshot, PolicySource, RefreshOutcome, refresh_policies_and_grants,
    };
    use crate::auth::AuthMode;

    struct AlwaysUnchanged;

    #[async_trait::async_trait]
    impl PolicySource for AlwaysUnchanged {
        async fn fetch(&self) -> anyhow::Result<PolicySnapshot> {
            Ok(PolicySnapshot::empty())
        }

        async fn fetch_if_changed(
            &self,
            _last_digest: Option<[u8; 32]>,
        ) -> anyhow::Result<Fetched<PolicySnapshot>> {
            Ok(Fetched::Unchanged)
        }
    }

    #[async_trait::async_trait]
    impl GrantSource for AlwaysUnchanged {
        async fn fetch(&self) -> anyhow::Result<GrantSnapshot> {
            Ok(GrantSnapshot::empty())
        }

        async fn fetch_if_changed(
            &self,
            _last_digest: Option<[u8; 32]>,
        ) -> anyhow::Result<Fetched<GrantSnapshot>> {
            Ok(Fetched::Unchanged)
        }
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn unchanged_without_prior_digest_is_refused() {
        let svc = AuthService::new(AuthMode::Shadow, "issuer".into(), "cell").unwrap();
        let (p, g) = refresh_policies_and_grants(&svc, &AlwaysUnchanged, &AlwaysUnchanged).await;
        assert_eq!([p, g], [RefreshOutcome::Refused; 2]);
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn direct_file_fetch_and_external_publish_invalidation() {
        let dir = std::env::temp_dir().join(format!("mt-compact-file-{}", std::process::id()));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).unwrap();
        }
        std::fs::create_dir_all(&dir).unwrap();
        let (pp, gp) = (dir.join("policies.json"), dir.join("grants.json"));
        std::fs::write(
            &pp,
            r#"{"feed_version":1,"containers":[{"container_id":"proj_a","cell_id":"cell","policy_version":1,"generation":1,"kind":"streams","status":"active","quotas":{}}]}"#,
        )
        .unwrap();
        std::fs::write(
            &gp,
            r#"{"feed_version":1,"credentials":[{"credential_id":"cred_a","container_id":"proj_a","grant_version":1,"status":"active","scopes":"streams.records.read"}]}"#,
        )
        .unwrap();
        let (ps, gs) = (FilePolicySource(pp), FileGrantSource(gp));
        let p_snap = ps.fetch().await.unwrap();
        let g_snap = gs.fetch().await.unwrap();
        assert_eq!(p_snap.projects.len(), 1);
        assert_eq!(g_snap.credentials.len(), 1);

        let svc = AuthService::new(AuthMode::Shadow, "issuer".into(), "cell").unwrap();
        assert_eq!(
            refresh_policies_and_grants(&svc, &ps, &gs).await,
            (RefreshOutcome::Published, RefreshOutcome::Published)
        );
        // External publish at feed_version 2 invalidates the file digest so a
        // subsequent read of the v1 file is refused rather than skipped.
        svc.publish_policies(PolicySnapshot {
            fetched_at_unix: 100,
            feed_version: 2,
            ..PolicySnapshot::empty()
        })
        .unwrap();
        svc.publish_grants(GrantSnapshot {
            fetched_at_unix: 100,
            feed_version: 2,
            ..GrantSnapshot::empty()
        })
        .unwrap();
        assert_eq!(
            refresh_policies_and_grants(&svc, &ps, &gs).await,
            (RefreshOutcome::Refused, RefreshOutcome::Refused)
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
