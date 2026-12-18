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
    #[cfg(test)]
    updates: usize,
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(&buf[..n]);
        #[cfg(test)]
        {
            self.updates += 1;
        }
        Ok(n)
    }
}

fn buffered_hashing_reader<R: Read>(inner: R) -> BufReader<HashingReader<R>> {
    BufReader::new(HashingReader {
        inner,
        hasher: sha2::Sha256::new(),
        #[cfg(test)]
        updates: 0,
    })
}

fn read_file_if_changed<T>(
    path: &Path,
    last_digest: Option<[u8; 32]>,
    parse: fn(&mut BufReader<HashingReader<std::fs::File>>) -> anyhow::Result<T>,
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
    let mut reader = buffered_hashing_reader(file);
    let snapshot = parse(&mut reader)?;
    std::io::copy(&mut reader, &mut std::io::sink())?;
    let digest: [u8; 32] = reader.into_inner().hasher.finalize().into();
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

/// Keeps the gate permit alive until `value` is dropped (Rust drops struct
/// fields in declaration order), so an abandoned slow snapshot is fully freed
/// before a subsequent parse can start.
struct GuardedValue<T> {
    value: T,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

async fn run_guarded_blocking<T: Send + 'static>(
    gate: Arc<tokio::sync::Semaphore>,
    read: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    let permit = gate
        .try_acquire_owned()
        .map_err(|_| anyhow::anyhow!("auth feed read already in flight"))?;
    let guarded = run_blocking(move || {
        read().map(|value| GuardedValue {
            value,
            _permit: permit,
        })
    })
    .await?;
    Ok(guarded.value)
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

    async fn fetch_if_changed_guarded(
        &self,
        last_digest: Option<[u8; 32]>,
        gate: Arc<tokio::sync::Semaphore>,
    ) -> anyhow::Result<Fetched<PolicySnapshot>> {
        let path = self.0.clone();
        run_guarded_blocking(gate, move || {
            read_policy_file_if_changed(&path, last_digest)
        })
        .await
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

    async fn fetch_if_changed_guarded(
        &self,
        last_digest: Option<[u8; 32]>,
        gate: Arc<tokio::sync::Semaphore>,
    ) -> anyhow::Result<Fetched<GrantSnapshot>> {
        let path = self.0.clone();
        run_guarded_blocking(gate, move || read_grant_file_if_changed(&path, last_digest)).await
    }
}

async fn refresh_policies_feed(
    auth: &AuthService,
    policies: &dyn PolicySource,
    gate: Arc<tokio::sync::Semaphore>,
) -> RefreshOutcome {
    let p_sha = auth.policies_file_digest();
    refresh_source(
        "policies",
        policies.fetch_if_changed_guarded(p_sha, gate),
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
    .await
}

async fn refresh_grants_feed(
    auth: &AuthService,
    grants: &dyn GrantSource,
    gate: Arc<tokio::sync::Semaphore>,
) -> RefreshOutcome {
    let g_sha = auth.grants_file_digest();
    refresh_source(
        "grants",
        grants.fetch_if_changed_guarded(g_sha, gate),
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
    .await
}

/// Refreshes policies and grants sequentially so a large tenant cell does not
/// build two full replacement maps in memory at the same time, skips reparsing
/// when a file source confirms its bytes on disk are unchanged, and yields
/// first-turn priority to the sibling feed after a timeout so one slow feed
/// cannot starve the other across ticks.
pub(super) async fn refresh_policies_and_grants(
    auth: &AuthService,
    policies: &dyn PolicySource,
    grants: &dyn GrantSource,
) -> (RefreshOutcome, RefreshOutcome) {
    let gate = auth.feed_read_gate();
    if gate.semaphore().available_permits() == 0 {
        return (RefreshOutcome::Unavailable, RefreshOutcome::Unavailable);
    }
    let grants_first = gate.grants_first();
    let (p, g) = if grants_first {
        let g = refresh_grants_feed(auth, grants, gate.semaphore()).await;
        let p = refresh_policies_feed(auth, policies, gate.semaphore()).await;
        (p, g)
    } else {
        let p = refresh_policies_feed(auth, policies, gate.semaphore()).await;
        let g = refresh_grants_feed(auth, grants, gate.semaphore()).await;
        (p, g)
    };
    let first = if grants_first { g } else { p };
    if first == RefreshOutcome::TimedOut {
        gate.set_grants_first(!grants_first);
    }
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

    #[tokio::test(crate = "crate::test_rt")]
    async fn abandoned_blocking_read_blocks_overlapping_read_until_finished() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let entered = Arc::new(tokio::sync::Notify::new());
        let exited = Arc::new(tokio::sync::Notify::new());
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let started = Arc::new(AtomicUsize::new(0));

        let entered1 = Arc::clone(&entered);
        let exited1 = Arc::clone(&exited);
        let started1 = Arc::clone(&started);
        let first = super::run_guarded_blocking(Arc::clone(&gate), move || {
            started1.fetch_add(1, Ordering::SeqCst);
            entered1.notify_one();
            rx.recv().expect("test release channel");
            exited1.notify_one();
            Ok(42usize)
        });
        let timed_out = tokio::time::timeout(std::time::Duration::from_millis(20), first).await;
        assert!(timed_out.is_err(), "first blocking read should time out");
        // Ensure the blocking thread actually entered before probing the gate.
        tokio::time::timeout(std::time::Duration::from_secs(1), entered.notified())
            .await
            .expect("abandoned blocking thread must enter closure");

        let started2 = Arc::clone(&started);
        let second = super::run_guarded_blocking(Arc::clone(&gate), move || {
            started2.fetch_add(1, Ordering::SeqCst);
            Ok(99usize)
        })
        .await;
        let err = second.expect_err("overlapping read must be refused while abandoned read runs");
        assert!(
            err.to_string().contains("already in flight"),
            "unexpected error: {err:#}"
        );
        assert_eq!(started.load(Ordering::SeqCst), 1);

        tx.send(()).expect("release abandoned blocking thread");
        tokio::time::timeout(std::time::Duration::from_secs(1), exited.notified())
            .await
            .expect("abandoned blocking thread must exit after release");
        // Wait briefly for the closure to drop `_permit` after `exited.notify_one()`.
        let permit = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            gate.clone().acquire_owned(),
        )
        .await
        .expect("gate permit must be released once abandoned blocking thread returns")
        .unwrap();
        drop(permit);

        let third = super::run_guarded_blocking(gate, move || Ok(7usize))
            .await
            .expect("read after abandoned thread finishes must succeed");
        assert_eq!(third, 7);
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn refresh_policies_and_grants_refuses_when_feed_read_gate_is_held() {
        let dir = std::env::temp_dir().join(format!("mt-compact-gate-{}", std::process::id()));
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
        let svc = AuthService::new(AuthMode::Shadow, "issuer".into(), "cell").unwrap();

        let held = svc
            .feed_read_gate()
            .semaphore()
            .try_acquire_owned()
            .unwrap();
        assert_eq!(
            refresh_policies_and_grants(&svc, &ps, &gs).await,
            (RefreshOutcome::Unavailable, RefreshOutcome::Unavailable)
        );
        drop(held);

        assert_eq!(
            refresh_policies_and_grants(&svc, &ps, &gs).await,
            (RefreshOutcome::Published, RefreshOutcome::Published)
        );
        // Second pass hits the unchanged-digest fast path through the guarded methods.
        assert_eq!(
            refresh_policies_and_grants(&svc, &ps, &gs).await,
            (RefreshOutcome::Published, RefreshOutcome::Published)
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    struct BlockedDrop {
        dropping: std::sync::Arc<tokio::sync::Notify>,
        release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl Drop for BlockedDrop {
        fn drop(&mut self) {
            self.dropping.notify_one();
            if let Some(rx) = self.release.lock().unwrap().take() {
                rx.recv().expect("release blocked destructor");
            }
        }
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn permit_stays_held_until_abandoned_result_destructor_finishes() {
        use std::sync::{Arc, Mutex};

        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let dropping = Arc::new(tokio::sync::Notify::new());
        let (read_tx, read_rx) = std::sync::mpsc::channel::<()>();
        let (drop_tx, drop_rx) = std::sync::mpsc::channel::<()>();

        let dropping1 = Arc::clone(&dropping);
        let first = super::run_guarded_blocking(Arc::clone(&gate), move || {
            read_rx.recv().expect("unblock read");
            Ok(BlockedDrop {
                dropping: dropping1,
                release: Mutex::new(Some(drop_rx)),
            })
        });
        let timed_out = tokio::time::timeout(std::time::Duration::from_millis(20), first).await;
        assert!(timed_out.is_err(), "first call should time out");

        // Let `read()` return `Ok(BlockedDrop)` so Tokio drops the abandoned value.
        read_tx.send(()).expect("let abandoned read finish");
        tokio::time::timeout(std::time::Duration::from_secs(1), dropping.notified())
            .await
            .expect("abandoned result destructor must run");

        // While the abandoned snapshot's destructor is still running, the gate
        // permit must remain held so a sibling parse cannot overlap in memory.
        let overlapped = gate.try_acquire();
        drop_tx.send(()).expect("finish blocked destructor");
        assert!(
            overlapped.is_err(),
            "permit was released before abandoned result destructor finished"
        );
        let permit = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            gate.clone().acquire_owned(),
        )
        .await
        .expect("permit must release once destructor finishes")
        .unwrap();
        drop(permit);
    }

    struct ToggleSource {
        hang: std::sync::atomic::AtomicBool,
        calls: std::sync::atomic::AtomicUsize,
        held: std::sync::Mutex<Option<tokio::sync::OwnedSemaphorePermit>>,
    }

    #[async_trait::async_trait]
    impl PolicySource for ToggleSource {
        async fn fetch(&self) -> anyhow::Result<PolicySnapshot> {
            Ok(PolicySnapshot {
                feed_version: 1,
                ..PolicySnapshot::empty()
            })
        }

        async fn fetch_if_changed_guarded(
            &self,
            _last_digest: Option<[u8; 32]>,
            gate: std::sync::Arc<tokio::sync::Semaphore>,
        ) -> anyhow::Result<Fetched<PolicySnapshot>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let permit = gate
                .try_acquire_owned()
                .map_err(|_| anyhow::anyhow!("auth feed read already in flight"))?;
            if self.hang.load(std::sync::atomic::Ordering::SeqCst) {
                *self.held.lock().unwrap() = Some(permit);
                return std::future::pending().await;
            }
            drop(permit);
            Ok(Fetched::Snapshot(PolicySnapshot {
                feed_version: 1,
                ..PolicySnapshot::empty()
            }))
        }
    }

    #[async_trait::async_trait]
    impl GrantSource for ToggleSource {
        async fn fetch(&self) -> anyhow::Result<GrantSnapshot> {
            Ok(GrantSnapshot {
                feed_version: 1,
                ..GrantSnapshot::empty()
            })
        }

        async fn fetch_if_changed_guarded(
            &self,
            _last_digest: Option<[u8; 32]>,
            gate: std::sync::Arc<tokio::sync::Semaphore>,
        ) -> anyhow::Result<Fetched<GrantSnapshot>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let permit = gate
                .try_acquire_owned()
                .map_err(|_| anyhow::anyhow!("auth feed read already in flight"))?;
            if self.hang.load(std::sync::atomic::Ordering::SeqCst) {
                *self.held.lock().unwrap() = Some(permit);
                return std::future::pending().await;
            }
            drop(permit);
            Ok(Fetched::Snapshot(GrantSnapshot {
                feed_version: 1,
                ..GrantSnapshot::empty()
            }))
        }
    }

    #[tokio::test(start_paused = true, crate = "crate::test_rt")]
    async fn repeated_timeout_on_one_feed_does_not_starve_sibling_feed() {
        use std::sync::{
            Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        };

        let svc = AuthService::new(AuthMode::Shadow, "issuer".into(), "cell").unwrap();
        let policies = ToggleSource {
            hang: AtomicBool::new(true),
            calls: AtomicUsize::new(0),
            held: Mutex::new(None),
        };
        let grants = ToggleSource {
            hang: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            held: Mutex::new(None),
        };

        // Pass 1: policies runs first, times out while holding the permit; grants sees Unavailable.
        assert_eq!(
            refresh_policies_and_grants(&svc, &policies, &grants).await,
            (RefreshOutcome::TimedOut, RefreshOutcome::Unavailable)
        );
        assert_eq!(policies.calls.load(Ordering::SeqCst), 1);

        // Pass 2 while abandoned policy read STILL holds the permit: must return
        // (Unavailable, Unavailable) immediately without invoking the slow sibling
        // again (so it cannot overtake the prioritized grants feed if the permit
        // releases mid-pass).
        assert_eq!(
            refresh_policies_and_grants(&svc, &policies, &grants).await,
            (RefreshOutcome::Unavailable, RefreshOutcome::Unavailable)
        );
        assert_eq!(
            policies.calls.load(Ordering::SeqCst),
            1,
            "slow sibling must not be invoked while gate is still busy"
        );

        // Simulate abandoned policy parse finishing before the next refresh tick.
        drop(policies.held.lock().unwrap().take());

        // Pass 3: grants must now run first and publish instead of being starved.
        assert_eq!(
            refresh_policies_and_grants(&svc, &policies, &grants).await,
            (RefreshOutcome::TimedOut, RefreshOutcome::Published)
        );
        drop(policies.held.lock().unwrap().take());

        // Symmetry: flip which feed hangs; once grants times out first, pass 5
        // must give policies priority so policies is not starved either.
        policies.hang.store(false, Ordering::SeqCst);
        grants.hang.store(true, Ordering::SeqCst);
        assert_eq!(
            refresh_policies_and_grants(&svc, &policies, &grants).await,
            (RefreshOutcome::Unavailable, RefreshOutcome::TimedOut)
        );
        drop(grants.held.lock().unwrap().take());
        assert_eq!(
            refresh_policies_and_grants(&svc, &policies, &grants).await,
            (RefreshOutcome::Published, RefreshOutcome::TimedOut)
        );
        drop(grants.held.lock().unwrap().take());
    }

    #[test]
    fn hashing_reader_hashes_in_buffered_chunks_not_byte_by_byte() {
        use sha2::Digest;

        let items: Vec<String> = (0..32)
            .map(|i| {
                format!(
                    r#"{{"container_id":"proj_{i:04}","cell_id":"cell","policy_version":1,"generation":1,"kind":"streams","status":"active","quotas":{{}}}}"#
                )
            })
            .collect();
        let body = format!(r#"{{"feed_version":1,"containers":[{}]}}"#, items.join(",")) + "   \n";
        assert!(body.len() > 2_048);

        let mut reader = super::buffered_hashing_reader(std::io::Cursor::new(body.as_bytes()));
        let snap = super::read_policies(&mut reader).unwrap();
        std::io::copy(&mut reader, &mut std::io::sink()).unwrap();
        let inner = reader.into_inner();
        let digest: [u8; 32] = inner.hasher.finalize().into();
        let expected: [u8; 32] = sha2::Sha256::digest(body.as_bytes()).into();
        assert_eq!(snap.projects.len(), 32);
        assert_eq!(digest, expected);
        assert!(
            (1..=4).contains(&inner.updates),
            "SHA-256 hashing must run per buffer refill, not byte-by-byte (got {} updates for {} bytes)",
            inner.updates,
            body.len()
        );
    }
}
