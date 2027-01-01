//! Native queue workflows (docs/QUEUES-DESIGN.md §4, §6, §7, §11). A queue
//! is one stream of the queue kind (`native_queue::QUEUE_CONTENT_TYPE`),
//! created through the product creation path, whose queue rows and
//! one-message pages the shard committer owns (`NqOp`). These workflows
//! resolve the queue's stream and engine, check the stream key, seal and
//! open message envelopes, and drive the committer's operations; the
//! product adapter (`product::queues`) only parses and renders.
mod admin;
mod deletion;
mod delivery;
mod envelope;
mod wire;

pub(crate) use admin::{PageAt, QueueStatsView, View};
pub(crate) use deletion::QueueDeletion;
pub(crate) use envelope::Message;
pub(crate) use wire::{
    ClaimInput, IdsInput, RedriveInput, SendBatchInput, SendInput, SettleInput, SettleVerb,
    WakeupInput,
};

use std::sync::Arc;

use crate::crypto::StreamKey;
use crate::native_queue::{NqOp, NqOut, NqRefusal, QueueConfig, is_queue_kind};
use crate::registry::StreamDesc;
use crate::tenant::TenantStreamRef;

/// Maximum time a single committer queue operation may wait before timing out
/// (matching `application::append::APPEND_TIMEOUT`).
const QUEUE_OP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// The capabilities queue workflows use. Built per request by the
/// composition (`AppState::queue_service`).
#[derive(Clone)]
pub(crate) struct QueueService {
    pub(crate) registry: Arc<crate::registry::Registry>,
    pub(crate) shards: crate::shard_directory::ShardDirectory,
    pub(crate) creation: Arc<super::creation::CreationService>,
    pub(crate) work: Arc<super::request_work::RequestWork>,
    pub(crate) admission: crate::admission::AdmissionController,
    pub(crate) quotas: crate::quota::QuotaRegistry,
    pub(crate) admission_config: crate::config::AdmissionConfig,
    /// The root of wake-up secrets (`native_queue::wakeup`), when the
    /// deployment holds one.
    pub(crate) wake_root: Option<[u8; 32]>,
    /// Who pays for what the queues' requests move (edge change #325).
    pub(crate) meter: crate::billing::queue_ops::QueueMeter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureClass {
    Invalid,
    Denied,
    Missing,
    Conflict,
    TooLarge,
    Exhausted,
    Unavailable,
    Internal,
}

/// A refused queue request: its class (the adapter's status), its stable
/// code, and whether a retry can succeed.
#[derive(Debug)]
pub(crate) struct QueueFailure {
    pub(crate) class: FailureClass,
    pub(crate) code: &'static str,
    pub(crate) message: String,
    pub(crate) retryable: bool,
    /// The owning instance when another one owns the queue's shard.
    pub(crate) owner: Option<String>,
    /// The seconds a client waits before its retry (`Retry-After`), when
    /// the refusal states one.
    pub(crate) retry_after: Option<u64>,
}

pub(crate) fn fail(
    class: FailureClass,
    code: &'static str,
    message: impl Into<String>,
) -> QueueFailure {
    QueueFailure {
        class,
        code,
        message: message.into(),
        retryable: matches!(
            class,
            FailureClass::Exhausted | FailureClass::Unavailable | FailureClass::Internal
        ),
        owner: None,
        retry_after: None,
    }
}

impl From<NqRefusal> for QueueFailure {
    fn from(refusal: NqRefusal) -> Self {
        use FailureClass as C;
        match refusal {
            NqRefusal::NotFound => not_found(),
            NqRefusal::Deleting => {
                fail(C::Conflict, "queue_deleting", "the queue is being deleted")
            }
            NqRefusal::ConfigConflict => fail(
                C::Conflict,
                "queue_config_conflict",
                "the queue exists with different fixed configuration",
            ),
            NqRefusal::InvalidConfig(m) => fail(C::Invalid, "invalid_config", m),
            NqRefusal::QueueFull => fail(
                C::Exhausted,
                "queue_full",
                "the queue holds its maxQueuedBytes or maxQueuedMessages; retry",
            ),
            NqRefusal::DedupFull => fail(
                C::Exhausted,
                "dedup_full",
                "the queue holds maxDedupEntries dedup keys; retry",
            ),
            NqRefusal::ScheduledFull => QueueFailure {
                retry_after: Some(5),
                ..fail(
                    C::Exhausted,
                    "scheduled_full",
                    "the queue holds maxScheduledMessages scheduled messages; retry",
                )
            },
            NqRefusal::ShardQueueStateFull => QueueFailure {
                retry_after: Some(5),
                ..fail(
                    C::Exhausted,
                    "shard_queue_state_full",
                    "the shard's queue state is at its line and this project over its share; retry",
                )
            },
            NqRefusal::DeliverAtBeyondRetention => fail(
                C::Invalid,
                "deliver_at_beyond_retention",
                "deliverAt is later than the queue's retention from now",
            ),
            NqRefusal::Reclaimed => fail(C::Missing, "reclaimed", "the message was reclaimed"),
            NqRefusal::Busy => QueueFailure {
                retry_after: Some(1),
                ..fail(
                    C::Unavailable,
                    "shard_busy",
                    "the queue's shard is at its committer capacity; nothing was written; retry",
                )
            },
            NqRefusal::ReadFailed(m) => fail(C::Unavailable, "read_failed", m),
            NqRefusal::Format(m) => QueueFailure {
                retryable: false,
                ..fail(C::Internal, "queue_format", m)
            },
            NqRefusal::Internal(m) => fail(C::Unavailable, "queue_unavailable", m),
        }
    }
}

pub(crate) fn not_found() -> QueueFailure {
    fail(FailureClass::Missing, "queue_not_found", "queue not found")
}

pub(crate) fn message_not_found() -> QueueFailure {
    fail(
        FailureClass::Missing,
        "message_not_found",
        "no such message in this queue",
    )
}

fn unexpected(out: &NqOut) -> QueueFailure {
    fail(
        FailureClass::Internal,
        "internal",
        format!("unexpected queue reply {out:?}"),
    )
}

/// A creation refused by the product creation path: a queue failure, or
/// the project quota refusal the adapter renders as it renders a stream's.
pub(crate) enum CreateFailure {
    Queue(QueueFailure),
    Quota(crate::quota::QuotaRefusal),
}

impl From<QueueFailure> for CreateFailure {
    fn from(f: QueueFailure) -> Self {
        Self::Queue(f)
    }
}

/// One live queue: its descriptor, its storage hash (the engine identity
/// its rows and pages live under) and the engine that owns it.
pub(crate) struct QueueTarget {
    pub(crate) desc: Arc<StreamDesc>,
    pub(crate) hash: [u8; 16],
    engine: Arc<crate::shard::ShardEngine>,
}

impl QueueTarget {
    pub(crate) fn id(&self, offset: u64) -> String {
        crate::native_queue::keys::message_id(&self.hash, offset)
    }
    /// The offsets of `ids` that name messages of this incarnation;
    /// anything else names no message here.
    pub(crate) fn offsets(&self, ids: &[String]) -> Vec<u64> {
        ids.iter()
            .filter_map(|id| crate::native_queue::keys::parse_message_id(&self.hash, id))
            .collect()
    }
}

/// The stream key of one request, checked against the queue's descriptor,
/// and the page subkey its messages are sealed under (routing key "",
/// key version 0, as every product append).
pub(crate) struct QueueKey {
    key: StreamKey,
    epoch: [u8; 16],
    subkey: [u8; 32],
}

/// The request's stream key, decoded: `missing_key` or `invalid_key` (400).
pub(crate) fn decode_key(raw: Option<&str>) -> Result<StreamKey, QueueFailure> {
    let Some(raw) = raw else {
        return Err(fail(
            FailureClass::Invalid,
            "missing_key",
            "Streams-Encryption-Key required",
        ));
    };
    StreamKey::from_b64(raw).map_err(|m| fail(FailureClass::Invalid, "invalid_key", m))
}

impl QueueService {
    /// The live queue `sref` names: 404 `queue_not_found` for a missing,
    /// deleted or non-queue stream.
    pub(crate) async fn target(&self, sref: &TenantStreamRef) -> Result<QueueTarget, QueueFailure> {
        let desc = match self.registry.get_arc(sref).await {
            Ok(Some(d)) if super::creation::desc_alive(&d) && is_queue_kind(&d.content_type) => d,
            Ok(_) => return Err(not_found()),
            Err(e) => return Err(registry_failure(&e, "registry_unavailable")),
        };
        if desc.init.is_some() {
            return Err(fail(
                FailureClass::Unavailable,
                "creating",
                "queue is still being created; retry",
            ));
        }
        let seg = desc.resolve_segment("");
        let engine = self
            .shards
            .resolve_routed(&seg.shard_route, crate::shard_directory::Adoption::External)
            .await
            .map_err(ownership)?;
        let (desc, hash) = if self.registry.is_fresh_match(&desc) {
            (desc, seg.identity)
        } else {
            let fresh = match self.registry.get_revalidated_all(sref).await {
                Ok(Some(d))
                    if super::creation::desc_alive(&d) && is_queue_kind(&d.content_type) =>
                {
                    d
                }
                Ok(_) => return Err(not_found()),
                Err(e) => return Err(registry_failure(&e, "registry_unavailable")),
            };
            if fresh.init.is_some() {
                return Err(fail(
                    FailureClass::Unavailable,
                    "creating",
                    "queue is still being created; retry",
                ));
            }
            let fresh_seg = fresh.resolve_segment("");
            if fresh_seg.shard_route != seg.shard_route {
                return Err(fail(
                    FailureClass::Unavailable,
                    "temporarily_unavailable",
                    "queue route changed; retry",
                ));
            }
            (Arc::new(fresh), fresh_seg.identity)
        };
        Ok(QueueTarget { hash, desc, engine })
    }

    /// Bind the queue stream's pressure attribution to its container and
    /// enforce maintenance and wedge backpressure before a send enters the
    /// committer (matching `application::append::submit`; drains stay
    /// admitted).
    async fn admit_send(&self, t: &QueueTarget) -> Result<(), QueueFailure> {
        let bound = t
            .engine
            .resident_handle(&t.hash)
            .is_some_and(|h| h.has_pressure());
        if !bound
            && let Some(adm) = self.quotas.pressure_handle(&t.desc.project_id)
            && let Ok(h) = t.engine.stream_handle(t.hash).await
        {
            h.bind_pressure(adm);
        }
        let limits = crate::backpressure::Limits::from_config(&self.admission_config);
        if let Some(cause) = self.admission.admit_maintenance(&t.engine, &limits) {
            self.admission.note_maintenance_shed();
            return Err(QueueFailure {
                retry_after: Some(5),
                ..fail(
                    FailureClass::Unavailable,
                    "maintenance_backpressure",
                    format!("{}; retry after maintenance catches up", cause.as_str()),
                )
            });
        }
        if t.engine.wedge_ms() > 5_000 {
            self.admission.note_wedge_shed();
            return Err(QueueFailure {
                retry_after: Some(2),
                ..fail(
                    FailureClass::Exhausted,
                    "engine_backpressure",
                    "commit pipeline blocked (compaction lag); retry",
                )
            });
        }
        Ok(())
    }

    /// Bill the queue's project `ops` queue operations of a request, as soon as
    /// what they counted is durable or in its answer.
    fn meter(&self, t: &QueueTarget, ops: u64) {
        self.meter.meter(&t.desc, ops);
    }

    /// Run a request's operation in the queue's committer: refused at once
    /// (`NqRefusal::Busy`) when the committer's queue is full, and bounded
    /// by `QUEUE_OP_TIMEOUT` (10 s).
    pub(crate) async fn op(&self, t: &QueueTarget, op: NqOp) -> Result<NqOut, QueueFailure> {
        if t.desc.sealed {
            return match op {
                NqOp::Settle { items } => Ok(NqOut::Settled {
                    results: vec![
                        crate::native_queue::SettleResult {
                            outcome: crate::native_queue::SettleOutcome::Stale,
                            accepted_late: false,
                        };
                        items.len()
                    ],
                    ended_ops: 0,
                }),
                _ => Err(NqRefusal::Deleting.into()),
            };
        }
        if matches!(op, NqOp::Send { .. }) {
            self.admit_send(t).await?;
        }
        match tokio::time::timeout(
            QUEUE_OP_TIMEOUT,
            t.engine.try_submit_native_queue(t.hash, op),
        )
        .await
        {
            Ok(res) => Ok(res?),
            Err(_) => Err(fail(
                FailureClass::Unavailable,
                "queue_timeout",
                "queue operation timed out; outcome unknown",
            )),
        }
    }

    /// The request's key for `t`: 403 `wrong_key` unless it is the stream's.
    pub(crate) fn key(t: &QueueTarget, raw: Option<&str>) -> Result<QueueKey, QueueFailure> {
        let key = decode_key(raw)?;
        let epoch = t.desc.epoch();
        if !super::read_keys::fingerprint_matches(&key, &epoch, &t.desc.key_fingerprint) {
            return Err(fail(
                FailureClass::Denied,
                "wrong_key",
                "encryption key mismatch",
            ));
        }
        let subkey = super::read_keys::cached_subkey(&key, &epoch, "", 0);
        Ok(QueueKey { key, epoch, subkey })
    }

    /// Read the queue beside its committer, bounded as an operation in it
    /// is.
    async fn read<T>(
        &self,
        read: impl Future<Output = Result<T, NqRefusal>>,
    ) -> Result<T, QueueFailure> {
        match tokio::time::timeout(QUEUE_OP_TIMEOUT, read).await {
            Ok(answer) => Ok(answer?),
            Err(_elapsed) => Err(fail(
                FailureClass::Unavailable,
                "queue_timeout",
                "the queue was not read in time; retry",
            )),
        }
    }

    /// Read for a target whose descriptor may already be sealed for deletion:
    /// a sealed queue answers `queue_deleting` immediately without taking a
    /// snapshot, and any post-drain `NotFound` maps to `queue_deleting`.
    async fn read_for<T>(
        &self,
        t: &QueueTarget,
        read: impl Future<Output = Result<T, NqRefusal>>,
    ) -> Result<T, QueueFailure> {
        if t.desc.sealed {
            return Err(NqRefusal::Deleting.into());
        }
        self.read(read).await
    }

    /// The queue's state row: configuration, counts and counters.
    pub(crate) async fn state(
        &self,
        t: &QueueTarget,
    ) -> Result<crate::native_queue::rows::StateRow, QueueFailure> {
        match self.read(t.engine.queue_state(t.hash)).await {
            Ok(mut s) => {
                if t.desc.sealed {
                    s.deleting = true;
                }
                Ok(s)
            }
            Err(f) if f.code == "queue_not_found" && t.desc.sealed => {
                Ok(crate::native_queue::rows::StateRow {
                    deleting: true,
                    ..crate::native_queue::rows::StateRow::default()
                })
            }
            Err(f) => Err(f),
        }
    }

    /// Create the queue's stream (the product creation path, the queue
    /// kind) and then the queue. Idempotent: an existing queue with the
    /// same fixed fields answers its stored configuration, `created` false.
    pub(crate) async fn create(
        &self,
        sref: &TenantStreamRef,
        key: StreamKey,
        cfg: QueueConfig,
        principal: Option<&crate::auth::RequestPrincipal>,
    ) -> Result<(bool, QueueConfig), CreateFailure> {
        cfg.validate()
            .map_err(|m| fail(FailureClass::Invalid, "invalid_config", m))?;
        let stream = super::creation::ProductCreateConfig {
            content_type: crate::native_queue::QUEUE_CONTENT_TYPE.to_string(),
            ttl_secs: None,
            expires_at_ms: None,
        };
        let created_desc = match self
            .creation
            .create_queue_stream(sref.clone(), key, stream, principal)
            .await
        {
            Ok((_, desc)) => desc,
            Err(super::creation::ProductCreateError::Quota(r)) => {
                return Err(CreateFailure::Quota(r));
            }
            Err(super::creation::ProductCreateError::Creation(e)) => {
                if e.code == "queue_deleting"
                    && let Ok(t) = self.target(sref).await
                {
                    self.resume_cleanup(&t);
                }
                return Err(creation_failure(e).into());
            }
        };
        let t = self.target(sref).await?;
        if t.desc.stream_epoch != created_desc.stream_epoch || t.desc.sealed {
            if t.desc.sealed {
                self.resume_cleanup(&t);
            }
            return Err(QueueFailure::from(NqRefusal::Deleting).into());
        }
        let project = t.desc.project_id.clone();
        match self.op(&t, NqOp::Create { cfg, project }).await? {
            NqOut::Config { cfg, created } => Ok((created, cfg)),
            other => Err(unexpected(&other).into()),
        }
    }

    /// One page of the project's queue names, from after `after`: walks at
    /// most eight catalog pages, so `next` continues a long catalog.
    pub(crate) async fn list(
        &self,
        project: &crate::tenant::ProjectId,
        after: Option<String>,
    ) -> Result<(Vec<String>, Option<String>), QueueFailure> {
        let mut names = Vec::new();
        let mut after = after;
        for _ in 0..8 {
            let page = self
                .registry
                .list_page(project, after.as_deref(), 512)
                .await
                .map_err(|e| registry_failure(&e, "catalog_unavailable"))?;
            names.extend(
                page.streams
                    .iter()
                    .filter(|d| super::creation::desc_alive(d) && is_queue_kind(&d.content_type))
                    .map(|d| d.name.clone()),
            );
            if page.exhausted || page.next_after.is_none() {
                return Ok((names, None));
            }
            after = page.next_after;
        }
        Ok((names, after))
    }
}

impl QueueService {
    /// The refusal of a create of `sref` whose shard the ring gives another
    /// instance (`CreationService::foreign_create`), answered before the
    /// project is admitted: `None` when this instance may create it.
    pub(crate) fn foreign_create(&self, sref: &TenantStreamRef) -> Option<QueueFailure> {
        self.creation.foreign_create(sref).map(creation_failure)
    }
}

/// A creation failure as a queue refusal: a stream of another kind under
/// the name is the queue's configuration conflict.
fn creation_failure(e: super::creation::CreationError) -> QueueFailure {
    use super::creation::CreationFailure as F;
    use FailureClass as C;
    let class = match e.kind {
        F::Invalid => C::Invalid,
        F::Conflict | F::Gone => C::Conflict,
        F::Missing => C::Missing,
        F::WrongKey => C::Denied,
        F::Storage => C::Internal,
        F::TooLarge => C::TooLarge,
        F::Overloaded => C::Exhausted,
        F::Ambiguous | F::Opening | F::Unavailable => C::Unavailable,
    };
    let (code, is_foreign) = match e.code {
        "config_mismatch" => ("queue_config_conflict", false),
        "not_ring_owner" => ("not_stream_owner", true),
        other if e.kind == F::Opening && other != "catalog_unavailable" => {
            ("temporarily_unavailable", false)
        }
        code => (code, false),
    };
    let mut f = fail(class, code, e.message);
    if is_foreign {
        f.retryable = true;
    }
    f.owner = e.owner;
    if matches!(e.kind, F::Unavailable | F::Opening) {
        f.retry_after = e.retry_after;
    }
    f
}

/// Edge change #329: a corrupt, oversized or non-canonical descriptor fails
/// closed (`500 internal`, `retryable: false`); any transient store or deadline
/// failure answers `503` under `code` (`catalog_unavailable` or
/// `registry_unavailable`).
fn registry_failure(error: &object_store::Error, code: &'static str) -> QueueFailure {
    if crate::registry::cache::is_corrupt_descriptor(error) {
        let mut f = fail(FailureClass::Internal, "internal", error.to_string());
        f.retryable = false;
        f
    } else {
        fail(FailureClass::Unavailable, code, error.to_string())
    }
}

/// Edge change #329: a corrupt stored descriptor during queue mutation
/// (`MutationError::InvalidData`) fails closed (`500 internal`,
/// `retryable: false`); transient mutation failures answer `503
/// registry_unavailable` (with `Retry-After: 1` via `retry_unavailable`).
pub(super) fn mutation_failure(error: &crate::registry::MutationError) -> QueueFailure {
    match error {
        crate::registry::MutationError::InvalidData(e) => {
            let mut f = fail(FailureClass::Internal, "internal", e.to_string());
            f.retryable = false;
            f
        }
        other => fail(
            FailureClass::Unavailable,
            "registry_unavailable",
            other.to_string(),
        ),
    }
}

fn ownership(error: crate::shard_directory::ResolveError) -> QueueFailure {
    use crate::shard_directory::ResolveError;
    match error {
        ResolveError::NotOwner { owner, .. } => {
            let mut f = fail(
                FailureClass::Conflict,
                "not_stream_owner",
                "another instance owns the queue's shard; retry through the router",
            );
            f.retryable = true;
            f.owner = Some(owner);
            f
        }
        ResolveError::Opening {
            retry_after_secs, ..
        } => {
            let mut f = fail(
                FailureClass::Unavailable,
                "temporarily_unavailable",
                "shard not currently serving here; retry",
            );
            f.retry_after = Some(retry_after_secs);
            f
        }
        ResolveError::OpenFailed { prefix, error } => fail(
            FailureClass::Unavailable,
            "temporarily_unavailable",
            format!("open shard {prefix}: {error}"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::super::creation::{CreationError, CreationFailure};
    use super::{FailureClass, creation_failure, mutation_failure, ownership, registry_failure};

    /// Edge change #293: `PUT /v1/queues/{name}` for a foreign shard translates
    /// `not_ring_owner` into retryable `409 not_stream_owner` preserving the owner,
    /// while `config_mismatch` stays non-retryable `queue_config_conflict`.
    #[test]
    fn foreign_queue_create_translates_not_ring_owner_to_retryable_not_stream_owner() {
        let foreign = creation_failure(CreationError {
            kind: CreationFailure::Conflict,
            code: "not_ring_owner",
            message: "shard 0 belongs to streams-2".into(),
            owner: Some("streams-2".into()),
            retry_after: None,
        });
        assert_eq!(foreign.class, FailureClass::Conflict);
        assert_eq!(foreign.code, "not_stream_owner");
        assert!(foreign.retryable);
        assert_eq!(foreign.owner.as_deref(), Some("streams-2"));

        let mismatch = creation_failure(CreationError {
            kind: CreationFailure::Conflict,
            code: "config_mismatch",
            message: "mismatch".into(),
            owner: None,
            retry_after: None,
        });
        assert_eq!(mismatch.class, FailureClass::Conflict);
        assert_eq!(mismatch.code, "queue_config_conflict");
        assert!(!mismatch.retryable);
    }

    /// Edge change #329: queue registry/catalog failures separate transient
    /// `503` from fail-closed corrupt `500` (`retryable: false`), and
    /// `OpenFailed` maps to retryable `503 temporarily_unavailable`.
    #[test]
    fn registry_and_open_failures_distinguish_transient_from_corrupt() {
        let transient = object_store::Error::Generic {
            store: "registry",
            source: "s3 timeout".into(),
        };
        let f = registry_failure(&transient, "catalog_unavailable");
        assert_eq!(
            (f.class, f.code, f.retryable),
            (FailureClass::Unavailable, "catalog_unavailable", true)
        );
        let corrupt = object_store::Error::Generic {
            store: "registry",
            source: Box::new(crate::registry::cache::CorruptDescriptor("bad".into())),
        };
        let f = registry_failure(&corrupt, "catalog_unavailable");
        assert_eq!(
            (f.class, f.code, f.retryable),
            (FailureClass::Internal, "internal", false)
        );
        let open = ownership(crate::shard_directory::ResolveError::OpenFailed {
            prefix: "0".into(),
            error: "store down".into(),
        });
        assert_eq!(
            (open.class, open.code, open.retryable),
            (FailureClass::Unavailable, "temporarily_unavailable", true)
        );
        let invalid = mutation_failure(&crate::registry::MutationError::InvalidData(
            object_store::Error::Generic {
                store: "registry",
                source: "bad json".into(),
            },
        ));
        assert_eq!(
            (invalid.class, invalid.code, invalid.retryable),
            (FailureClass::Internal, "internal", false)
        );
        let unavail = mutation_failure(&crate::registry::MutationError::ReadUnavailable(
            object_store::Error::Generic {
                store: "registry",
                source: "s3 down".into(),
            },
        ));
        assert_eq!(
            (unavail.class, unavail.code, unavail.retryable),
            (FailureClass::Unavailable, "registry_unavailable", true)
        );
    }
}
