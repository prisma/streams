//! Direct Tigris/S3 partitioned auth-feed poller (`FEEDS_S3_*`).
//!
//! Polls one conditional manifest object (`FEEDS_S3_KEY`, `head.json`) using
//! `If-None-Match` (`304 Not Modified`), verifies the manifest's `cell_id`,
//! `format_version`, and RFC 6962 SHA-256 Merkle roots BEFORE downloading any
//! partition object, fetches only changed non-empty `objects/<sha256>` blobs,
//! verifies each blob's SHA-256, and commits atomically into `AuthService`'s
//! NVMe-backed 256-partition engine.
//!
//! Safety invariants enforced here:
//! - `304 Not Modified` refreshes freshness on ALL three feeds (`jwks`,
//!   `policies`, `grants`) so the 6-hour JWKS window cannot fail closed while
//!   the manifest is unchanged.
//! - ETag caching is strictly all-or-nothing: `last_etag` is saved only when
//!   `keys`, `policies`, and `grants` all succeed.
//! - Any NVMe read/hash error on the request path bumps `auth.etag_clear_seq()`,
//!   clearing `last_etag` and triggering a full repair re-fetch of non-empty
//!   partitions on the next pass.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::{ClientOptions, GetOptions, ObjectStore, ObjectStoreExt};
use serde::Deserialize;
use sha2::Digest;

use super::binary::{PARTITION_COUNT, empty_grant_sha, empty_policy_sha, merkle_root};
use super::{
    FileGrantSource, FileKeySource, FilePolicySource, RefreshOutcome, parse_keys, run_blocking,
    spawn_refresher, unix_now,
};
use crate::auth::{AuthMode, AuthService, CommitMeta, JwksSnapshot};
use crate::config::auth_feed_source::{
    AuthFeedSource, TigrisFeedConfig, validate_auth_feed_source,
};
use crate::config::{ServerConfig, StorageConfig};
use crate::tasks::TaskSupervisor;

const MAX_MANIFEST_BYTES: usize = 512 * 1024;
const MAX_OBJECT_BYTES: usize = 32 * 1024 * 1024;
const FETCH_CONCURRENCY: usize = 8;
const OBJECT_GET_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawHeadManifest {
    format_version: u32,
    cell_id: String,
    feed_version: u64,
    keys_sha256: String,
    policies: RawFeedHead,
    grants: RawFeedHead,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFeedHead {
    feed_version: u64,
    count: u64,
    merkle_root: String,
    partitions: Vec<String>,
}

/// Validated `head.json` manifest ready to drive incremental object fetches.
pub(crate) struct ParsedHeadManifest {
    pub(crate) keys_sha: [u8; 32],
    pub(crate) policy_version: u64,
    pub(crate) policy_count: u64,
    pub(crate) policy_shas: [[u8; 32]; PARTITION_COUNT],
    pub(crate) grant_version: u64,
    pub(crate) grant_count: u64,
    pub(crate) grant_shas: [[u8; 32]; PARTITION_COUNT],
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

fn parse_hex32(s: &str, field: &str) -> anyhow::Result<[u8; 32]> {
    let bytes = s.as_bytes();
    anyhow::ensure!(
        bytes.len() == 64,
        "{field}: expected 64 lowercase hex chars, got {}",
        bytes.len()
    );
    let mut out = [0u8; 32];
    for (i, slot) in out.iter_mut().enumerate() {
        let hi = hex_nibble(bytes[i * 2])
            .ok_or_else(|| anyhow::anyhow!("{field}: non-lowercase-hex char"))?;
        let lo = hex_nibble(bytes[i * 2 + 1])
            .ok_or_else(|| anyhow::anyhow!("{field}: non-lowercase-hex char"))?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

fn format_hex32(sha: [u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for b in sha {
        out.push(HEX[usize::from(b >> 4)] as char);
        out.push(HEX[usize::from(b & 0x0f)] as char);
    }
    out
}

fn parse_partition_shas(
    raw: &[String],
    expected_root_hex: &str,
    label: &str,
) -> anyhow::Result<[[u8; 32]; PARTITION_COUNT]> {
    anyhow::ensure!(
        raw.len() == PARTITION_COUNT,
        "{label}: expected {PARTITION_COUNT} partitions, got {}",
        raw.len()
    );
    let mut shas = [[0u8; 32]; PARTITION_COUNT];
    for (i, hex) in raw.iter().enumerate() {
        shas[i] = parse_hex32(hex, label)?;
    }
    let expected_root = parse_hex32(expected_root_hex, label)?;
    let computed = merkle_root(&shas);
    anyhow::ensure!(
        computed == expected_root,
        "{label}: merkle_root mismatch (manifest {}, computed {})",
        expected_root_hex,
        format_hex32(computed)
    );
    Ok(shas)
}

/// Strictly parse and verify `head.json` BEFORE any partition object fetch.
pub(crate) fn parse_head_manifest(
    bytes: &[u8],
    expected_cell_id: &str,
) -> anyhow::Result<ParsedHeadManifest> {
    anyhow::ensure!(
        bytes.len() <= MAX_MANIFEST_BYTES,
        "head manifest exceeds {MAX_MANIFEST_BYTES} bytes"
    );
    let raw: RawHeadManifest =
        serde_json::from_slice(bytes).context("parse partitioned auth head manifest")?;
    anyhow::ensure!(
        raw.format_version == 1,
        "unsupported auth head manifest format_version {}",
        raw.format_version
    );
    anyhow::ensure!(
        raw.cell_id == expected_cell_id,
        "auth head manifest cell_id {:?} does not match configured cell {:?}",
        raw.cell_id,
        expected_cell_id
    );
    anyhow::ensure!(
        raw.feed_version >= raw.policies.feed_version
            && raw.feed_version >= raw.grants.feed_version,
        "auth head manifest feed_version {} precedes per-feed version ({}, {})",
        raw.feed_version,
        raw.policies.feed_version,
        raw.grants.feed_version
    );
    let keys_sha = parse_hex32(&raw.keys_sha256, "keys_sha256")?;
    let policy_shas = parse_partition_shas(
        &raw.policies.partitions,
        &raw.policies.merkle_root,
        "policies",
    )?;
    let grant_shas =
        parse_partition_shas(&raw.grants.partitions, &raw.grants.merkle_root, "grants")?;
    Ok(ParsedHeadManifest {
        keys_sha,
        policy_version: raw.policies.feed_version,
        policy_count: raw.policies.count,
        policy_shas,
        grant_version: raw.grants.feed_version,
        grant_count: raw.grants.count,
        grant_shas,
    })
}

/// Derive the content-addressed `objects` prefix adjacent to `FEEDS_S3_KEY`.
pub(crate) fn objects_prefix(head_key: &str) -> String {
    let trimmed = head_key.trim_matches('/');
    match trimmed.rsplit_once('/') {
        Some((dir, _)) if !dir.is_empty() => format!("{dir}/objects"),
        _ => "objects".to_owned(),
    }
}

/// Outcome of one Tigris poll pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TigrisPollReport {
    pub(crate) not_modified: bool,
    pub(crate) keys: RefreshOutcome,
    pub(crate) policies: RefreshOutcome,
    pub(crate) grants: RefreshOutcome,
}

/// Stateful Tigris/S3 conditional-GET auth-feed poller.
pub(crate) struct TigrisAuthFeed {
    store: Arc<dyn ObjectStore>,
    head_path: ObjectPath,
    objects_dir: String,
    auth: Arc<AuthService>,
    last_etag: Option<String>,
    last_etag_clear_seq: u64,
    last_keys_sha: Option<[u8; 32]>,
}

impl TigrisAuthFeed {
    pub(crate) fn new(
        store: Arc<dyn ObjectStore>,
        head_key: &str,
        auth: Arc<AuthService>,
    ) -> anyhow::Result<Self> {
        let head_path = ObjectPath::parse(head_key.trim_start_matches('/'))
            .with_context(|| format!("invalid FEEDS_S3_KEY {head_key:?}"))?;
        let objects_dir = objects_prefix(head_key);
        let last_etag_clear_seq = auth.etag_clear_seq();
        Ok(Self {
            store,
            head_path,
            objects_dir,
            auth,
            last_etag: None,
            last_etag_clear_seq,
            last_keys_sha: None,
        })
    }

    async fn fetch_verified_object(&self, sha: [u8; 32]) -> anyhow::Result<Bytes> {
        let key = format!("{}/{}", self.objects_dir, format_hex32(sha));
        let path = ObjectPath::parse(&key)?;
        let res = tokio::time::timeout(OBJECT_GET_TIMEOUT, self.store.get(&path))
            .await
            .map_err(|_| anyhow::anyhow!("timed out fetching auth object {key}"))??;
        let bytes = tokio::time::timeout(OBJECT_GET_TIMEOUT, res.bytes())
            .await
            .map_err(|_| anyhow::anyhow!("timed out reading auth object body {key}"))??;
        anyhow::ensure!(
            bytes.len() <= MAX_OBJECT_BYTES,
            "auth object {key} exceeds {MAX_OBJECT_BYTES} bytes"
        );
        let actual: [u8; 32] = sha2::Sha256::digest(&bytes).into();
        anyhow::ensure!(
            actual == sha,
            "auth object {key} SHA-256 mismatch (got {})",
            format_hex32(actual)
        );
        Ok(bytes)
    }

    async fn fetch_head(&self, if_none_match: Option<String>) -> anyhow::Result<HeadFetch> {
        let opts = GetOptions {
            if_none_match,
            ..Default::default()
        };
        match tokio::time::timeout(
            OBJECT_GET_TIMEOUT,
            self.store.get_opts(&self.head_path, opts),
        )
        .await
        {
            Err(_) => anyhow::bail!("timed out fetching head manifest"),
            Ok(Err(object_store::Error::NotModified { .. })) => Ok(HeadFetch::NotModified),
            Ok(Err(e)) => Err(e.into()),
            Ok(Ok(res)) => {
                let etag = res.meta.e_tag.clone();
                let bytes = tokio::time::timeout(OBJECT_GET_TIMEOUT, res.bytes())
                    .await
                    .map_err(|_| anyhow::anyhow!("timed out reading head manifest body"))??;
                let parsed = Box::new(parse_head_manifest(&bytes, self.auth.cell_id())?);
                Ok(HeadFetch::Loaded { etag, parsed })
            }
        }
    }

    async fn sync_keys(&mut self, keys_sha: [u8; 32], now: i64) -> RefreshOutcome {
        if self.last_keys_sha == Some(keys_sha) && self.auth.touch_jwks_freshness(now) {
            return RefreshOutcome::Published;
        }
        let bytes = match self.fetch_verified_object(keys_sha).await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(error = %e, "tigris auth keys fetch failed");
                return RefreshOutcome::Unavailable;
            }
        };
        let text = match std::str::from_utf8(&bytes) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "tigris auth keys not valid UTF-8");
                return RefreshOutcome::Unavailable;
            }
        };
        let parsed = match parse_keys(text) {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(error = %e, "tigris auth keys parse failed");
                return RefreshOutcome::Unavailable;
            }
        };
        match self.auth.publish_jwks(JwksSnapshot {
            fetched_at_unix: now,
            ..parsed
        }) {
            Ok(()) => {
                self.last_keys_sha = Some(keys_sha);
                RefreshOutcome::Published
            }
            Err(reason) => {
                tracing::error!(reason, "tigris auth keys refused");
                RefreshOutcome::Refused
            }
        }
    }

    async fn sync_policies(
        &self,
        head: &ParsedHeadManifest,
        repair: bool,
        now: i64,
    ) -> RefreshOutcome {
        let (pub_seq, cur_version, cur_shas) = self.auth.current_policy_state();
        let changed_indices: Vec<u8> = (0u8..=u8::MAX)
            .filter(|&p| {
                let want = head.policy_shas[usize::from(p)];
                let cur = cur_shas[usize::from(p)];
                if pub_seq == 0 {
                    want != empty_policy_sha(p)
                } else if repair && want != empty_policy_sha(p) {
                    true
                } else {
                    want != cur
                }
            })
            .collect();

        if changed_indices.is_empty()
            && pub_seq > 0
            && !repair
            && head.policy_version == cur_version
            && self.auth.touch_policies_freshness(now)
        {
            return RefreshOutcome::Published;
        }

        let fetched = self
            .fetch_changed_partitions(&changed_indices, &head.policy_shas, empty_policy_sha)
            .await;
        let changed = match fetched {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(error = %e, "tigris policy partition fetch failed");
                return RefreshOutcome::Unavailable;
            }
        };

        let auth = Arc::clone(&self.auth);
        let meta = CommitMeta {
            fetched_at_unix: now,
            feed_version: head.policy_version,
            expected_pub_seq: Some(pub_seq),
            expected_raw_count: Some(head.policy_count),
        };
        match run_blocking(move || {
            auth.stage_and_commit_tigris_policies(changed, meta)
                .map_err(|r| anyhow::anyhow!("{r}"))
        })
        .await
        {
            Ok(()) => RefreshOutcome::Published,
            Err(e) => {
                tracing::error!(error = %e, "tigris policy commit failed");
                RefreshOutcome::Refused
            }
        }
    }

    async fn sync_grants(
        &self,
        head: &ParsedHeadManifest,
        repair: bool,
        now: i64,
    ) -> RefreshOutcome {
        let (pub_seq, cur_version, cur_shas) = self.auth.current_grant_state();
        let changed_indices: Vec<u8> = (0u8..=u8::MAX)
            .filter(|&p| {
                let want = head.grant_shas[usize::from(p)];
                let cur = cur_shas[usize::from(p)];
                if pub_seq == 0 {
                    want != empty_grant_sha(p)
                } else if repair && want != empty_grant_sha(p) {
                    true
                } else {
                    want != cur
                }
            })
            .collect();

        if changed_indices.is_empty()
            && pub_seq > 0
            && !repair
            && head.grant_version == cur_version
            && self.auth.touch_grants_freshness(now)
        {
            return RefreshOutcome::Published;
        }

        let fetched = self
            .fetch_changed_partitions(&changed_indices, &head.grant_shas, empty_grant_sha)
            .await;
        let changed = match fetched {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(error = %e, "tigris grant partition fetch failed");
                return RefreshOutcome::Unavailable;
            }
        };

        let auth = Arc::clone(&self.auth);
        let meta = CommitMeta {
            fetched_at_unix: now,
            feed_version: head.grant_version,
            expected_pub_seq: Some(pub_seq),
            expected_raw_count: Some(head.grant_count),
        };
        match run_blocking(move || {
            auth.stage_and_commit_tigris_grants(changed, meta)
                .map_err(|r| anyhow::anyhow!("{r}"))
        })
        .await
        {
            Ok(()) => RefreshOutcome::Published,
            Err(e) => {
                tracing::error!(error = %e, "tigris grant commit failed");
                RefreshOutcome::Refused
            }
        }
    }

    async fn fetch_changed_partitions(
        &self,
        indices: &[u8],
        want_shas: &[[u8; 32]; PARTITION_COUNT],
        empty_fn: fn(u8) -> [u8; 32],
    ) -> anyhow::Result<Vec<(u8, [u8; 32], Option<Bytes>)>> {
        let mut results = Vec::with_capacity(indices.len());
        let mut to_fetch = Vec::new();
        for &p in indices {
            let sha = want_shas[usize::from(p)];
            if sha == empty_fn(p) {
                results.push((p, sha, None));
            } else {
                to_fetch.push((p, sha));
            }
        }
        type FetchedPartition = (u8, [u8; 32], Bytes);
        let fetched: Vec<anyhow::Result<FetchedPartition>> = stream::iter(to_fetch)
            .map(|(p, sha)| async move {
                let bytes = self.fetch_verified_object(sha).await?;
                Ok((p, sha, bytes))
            })
            .buffer_unordered(FETCH_CONCURRENCY)
            .collect()
            .await;
        for item in fetched {
            let (p, sha, bytes) = item?;
            results.push((p, sha, Some(bytes)));
        }
        Ok(results)
    }

    /// Run one poll pass against Tigris (`If-None-Match` -> incremental diff).
    pub(crate) async fn poll_once(&mut self) -> TigrisPollReport {
        let clear_seq = self.auth.etag_clear_seq();
        let repair = clear_seq != self.last_etag_clear_seq;
        if repair {
            self.last_etag = None;
        }

        // Capture timestamp BEFORE the S3 round-trip so slow responses cannot
        // stretch staleness beyond the true observation time (item 93).
        let asked_at = unix_now();
        let etag_opt = self.last_etag.clone();
        let loaded = match self.fetch_head(etag_opt).await {
            Ok(HeadFetch::NotModified) => {
                if self.auth.touch_all_feeds_freshness(asked_at) {
                    return TigrisPollReport {
                        not_modified: true,
                        keys: RefreshOutcome::Published,
                        policies: RefreshOutcome::Published,
                        grants: RefreshOutcome::Published,
                    };
                }
                self.last_etag = None;
                return TigrisPollReport {
                    not_modified: false,
                    keys: RefreshOutcome::Unavailable,
                    policies: RefreshOutcome::Unavailable,
                    grants: RefreshOutcome::Unavailable,
                };
            }
            Ok(HeadFetch::Loaded { etag, parsed }) => (etag, parsed),
            Err(e) => {
                tracing::warn!(error = %e, "tigris auth head manifest fetch failed");
                self.last_etag = None;
                return TigrisPollReport {
                    not_modified: false,
                    keys: RefreshOutcome::Unavailable,
                    policies: RefreshOutcome::Unavailable,
                    grants: RefreshOutcome::Unavailable,
                };
            }
        };

        let (etag, head) = loaded;
        let keys = self.sync_keys(head.keys_sha, asked_at).await;
        let policies = self.sync_policies(&head, repair, asked_at).await;
        let grants = self.sync_grants(&head, repair, asked_at).await;

        if keys == RefreshOutcome::Published
            && policies == RefreshOutcome::Published
            && grants == RefreshOutcome::Published
        {
            self.last_etag_clear_seq = clear_seq;
            if self.auth.etag_clear_seq() == clear_seq {
                self.last_etag = etag;
            } else {
                self.last_etag = None;
            }
        } else {
            self.last_etag = None;
        }

        TigrisPollReport {
            not_modified: false,
            keys,
            policies,
            grants,
        }
    }
}

enum HeadFetch {
    NotModified,
    Loaded {
        etag: Option<String>,
        parsed: Box<ParsedHeadManifest>,
    },
}

fn build_feeds_store(
    cfg: &TigrisFeedConfig,
    storage: &StorageConfig,
) -> anyhow::Result<Arc<dyn ObjectStore>> {
    let options = ClientOptions::new()
        .with_allow_http(true)
        .with_pool_idle_timeout(Duration::from_secs(storage.pool_idle_secs));
    let options = if storage.http2_only {
        options.with_http2_only()
    } else {
        options
    };
    let store = AmazonS3Builder::new()
        .with_endpoint(&cfg.endpoint)
        .with_bucket_name(&cfg.bucket)
        .with_region(&cfg.region)
        .with_access_key_id(&cfg.access_key_id)
        .with_secret_access_key(&cfg.secret_access_key)
        .with_allow_http(true)
        .with_client_options(options)
        .build()
        .context("build Tigris auth-feeds object store")?;
    Ok(Arc::new(store))
}

/// Construct `AuthService` with the NVMe cache directory implied by `config`.
pub(crate) fn new_auth_service(
    config: &ServerConfig,
    auth_mode: AuthMode,
) -> anyhow::Result<Arc<AuthService>> {
    let cache_dir = if auth_mode == AuthMode::Off {
        config.cli.streams_auth_cache_dir.clone()
    } else {
        match validate_auth_feed_source(&config.cli) {
            Ok(AuthFeedSource::Tigris(cfg)) => Some(cfg.cache_dir),
            Ok(AuthFeedSource::Files { cache_dir, .. }) => cache_dir,
            Err(_) => config.cli.streams_auth_cache_dir.clone(),
        }
    };
    Ok(Arc::new(AuthService::new_with_cache_dir(
        auth_mode,
        config.cli.streams_auth_issuer.clone(),
        &config.cli.cell_id,
        cache_dir,
    )?))
}

/// Spawn the validated auth-feed refresher (local files OR Tigris S3 poller).
pub(crate) fn spawn_configured(
    config: &ServerConfig,
    auth_mode: AuthMode,
    auth: Arc<AuthService>,
    tasks: &TaskSupervisor,
) -> anyhow::Result<()> {
    if auth_mode == AuthMode::Off {
        return Ok(());
    }
    let every = Duration::from_secs(config.cli.streams_auth_refresh_secs.max(1));
    match validate_auth_feed_source(&config.cli).map_err(|e| anyhow::anyhow!("{e}"))? {
        AuthFeedSource::Files {
            keys,
            policy,
            grants,
            ..
        } => {
            spawn_refresher(
                auth,
                Box::new(FileKeySource(keys)),
                Box::new(FilePolicySource(policy)),
                Box::new(FileGrantSource(grants)),
                every,
                tasks,
            );
            Ok(())
        }
        AuthFeedSource::Tigris(cfg) => {
            let store = build_feeds_store(&cfg, &config.storage)?;
            let mut poller = TigrisAuthFeed::new(store, &cfg.key, Arc::clone(&auth))?;
            if tasks
                .spawn(
                    "auth-refresher",
                    crate::tasks::Policy::Critical,
                    move |cancel| async move {
                        let mut tick = tokio::time::interval(every);
                        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => return crate::tasks::TaskResult::Done,
                                _ = tick.tick() => {}
                                _ = auth.kid_wakeup.notified() => {}
                            }
                            tokio::select! {
                                _ = cancel.cancelled() => return crate::tasks::TaskResult::Done,
                                report = poller.poll_once() => {
                                    tracing::debug!(
                                        not_modified = report.not_modified,
                                        keys = ?report.keys,
                                        policies = ?report.policies,
                                        grants = ?report.grants,
                                        "tigris authentication feed pass completed"
                                    );
                                }
                            }
                        }
                    },
                )
                .is_err()
            {
                tracing::debug!("supervisor stopping; tigris auth refresher not spawned");
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests;
