//! Native queues (docs/QUEUES-DESIGN.md): the shared vocabulary of the
//! committer's queue operations. A queue is a stream of kind `queue` whose
//! one-message pages and queue rows live in the shard log under
//! `hash ‖ 'Q' ‖ family` (§5); the committer applies every operation in the
//! group's single WriteBatch, durable on the group's watermark (G1).
//!
//! This module owns the operations, their replies, the configuration and
//! the row codecs; `shard::transaction::native_queue` applies them.
pub(crate) mod compaction_guard;
pub(crate) mod dedup_ring;
pub(crate) mod delivery;
pub(crate) mod frontier;
pub(crate) mod hints;
pub(crate) mod keys;
pub(crate) mod rows;
#[cfg(test)]
mod tests;
pub(crate) mod wakeup;

use serde::{Deserialize, Serialize};

use crate::tenant::ProjectId;

/// The persisted queue kind (§4, D17): a queue's stream descriptor carries
/// this content type, the format of the envelopes its records hold. A
/// stream of this kind is reached only through `/v1/queues`.
pub(crate) const QUEUE_CONTENT_TYPE: &str = "application/vnd.prisma.queue+json";

/// Whether a descriptor's content type names the queue kind.
pub(crate) fn is_queue_kind(content_type: &str) -> bool {
    crate::registry::media_type(content_type) == QUEUE_CONTENT_TYPE
}

/// Hours, days and the clamps of the first release (§11).
pub(crate) const HOUR_MS: i64 = 3_600_000;
pub(crate) const DAY_MS: i64 = 24 * HOUR_MS;
pub(crate) const MAX_RETENTION_MS: i64 = 14 * DAY_MS;
pub(crate) const MAX_FAILURE_RETENTION_MS: i64 = 30 * DAY_MS;
pub(crate) const MAX_DEDUP_WINDOW_MS: i64 = 7 * DAY_MS;
pub(crate) const MIN_LEASE_MS: i64 = 1_000;
pub(crate) const MAX_LEASE_MS: i64 = 12 * HOUR_MS;
pub(crate) const MAX_BATCH: usize = 1_000;
pub(crate) const MAX_IN_FLIGHT: u32 = 10_000;
pub(crate) const MAX_ATTEMPTS: u32 = 100;
/// A release of a never-started message gives the attempt back this many
/// times in a row; the next counts as a retry (§6.2).
pub(crate) const FREE_RELEASES: u8 = 2;
/// Transient give-backs a delivery may take (a refused read hold, a reply
/// that could not be sent): the next fails it as `unreadable`, so no
/// message holds a queue's claims forever (S3b-DESIGN §6.5).
pub(crate) const INTERNAL_UNLEASES: u8 = 8;
/// Entries the sweep moves in one step (§6.8).
pub(crate) const SWEEP_STEP: usize = 256;
/// A scheduled message whose sealed page is at most this long rides in its
/// queue row alone, from its send to its end (`keys::INLINE_BIT`); a longer
/// one's page is the queue stream's, as an immediate message's is (§5.2).
pub(crate) const INLINE_PAGE_MAX: usize = 2_048;
/// The page bytes a queue's rows carry at most, scheduled, leased, retrying
/// and failed messages' together (16 MiB for 1-shard shared-cell compaction
/// safety, edge change #283); past it a scheduled page goes to the stream.
pub(crate) const SCHEDULED_INLINE_BUDGET_BYTES: u64 = 16 << 20;
/// The three per-queue caps' default and clamp (S3b-DESIGN §8.1, Q12).
pub(crate) const CAP_DEFAULT: u64 = 1_000_000;
pub(crate) const CAP_MIN: u64 = 1_000;
pub(crate) const CAP_MAX: u64 = 10_000_000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Backoff {
    pub initial_ms: i64,
    pub max_ms: i64,
    pub multiplier: u32,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            initial_ms: 1_000,
            max_ms: 12 * HOUR_MS,
            multiplier: 2,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub(crate) struct GroupConfig {
    pub max_attempts: u32,
    pub backoff: Backoff,
    pub lease_ms: i64,
    pub max_in_flight: u32,
    pub max_batch: u32,
}

impl Default for GroupConfig {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            backoff: Backoff::default(),
            lease_ms: 30_000,
            max_in_flight: 1_000,
            max_batch: 100,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub(crate) struct QueueConfig {
    pub retention_ms: i64,
    pub failure_retention_ms: i64,
    /// Optional guards: absent means none (Q12, R-S).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_queued_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_queued_messages: Option<u64>,
    pub dedup_window_ms: i64,
    pub max_dedup_entries: u64,
    /// Leased plus retrying deliveries: at the cap a claim leases nothing
    /// new.
    pub max_open_deliveries: u64,
    /// Failed deliveries (the queue's dead letters): at the cap a claim
    /// leases nothing new, since any new lease could fail.
    pub max_failed_messages: u64,
    /// Unresolved scheduled messages: a send past it is `scheduled_full`.
    pub max_scheduled_messages: u64,
    pub group: GroupConfig,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            retention_ms: 4 * DAY_MS,
            failure_retention_ms: 14 * DAY_MS,
            max_queued_bytes: None,
            max_queued_messages: None,
            dedup_window_ms: DAY_MS,
            max_dedup_entries: 1_000_000,
            max_open_deliveries: CAP_DEFAULT,
            max_failed_messages: CAP_DEFAULT,
            max_scheduled_messages: CAP_DEFAULT,
            group: GroupConfig::default(),
        }
    }
}

impl QueueConfig {
    /// The configuration's clamps (§11), or what is out of range.
    pub(crate) fn validate(&self) -> Result<(), String> {
        let g = &self.group;
        let cap = |n: u64| (CAP_MIN..=CAP_MAX).contains(&n);
        let checks: [(bool, &str); 13] = [
            (
                (HOUR_MS..=MAX_RETENTION_MS).contains(&self.retention_ms),
                "retentionMs must be 1 h to 14 d",
            ),
            (
                (HOUR_MS..=MAX_FAILURE_RETENTION_MS).contains(&self.failure_retention_ms),
                "failureRetentionMs must be 1 h to 30 d",
            ),
            (
                self.dedup_window_ms >= 0
                    && self.dedup_window_ms <= MAX_DEDUP_WINDOW_MS
                    && self.dedup_window_ms <= self.retention_ms,
                "dedupWindowMs must be 0 to 7 d and at most retentionMs",
            ),
            (
                self.max_queued_bytes != Some(0),
                "maxQueuedBytes must be positive",
            ),
            (
                self.max_queued_messages != Some(0),
                "maxQueuedMessages must be positive",
            ),
            (
                cap(self.max_open_deliveries),
                "maxOpenDeliveries must be 1,000 to 10,000,000",
            ),
            (
                cap(self.max_failed_messages),
                "maxFailedMessages must be 1,000 to 10,000,000",
            ),
            (
                cap(self.max_scheduled_messages),
                "maxScheduledMessages must be 1,000 to 10,000,000",
            ),
            (
                (1..=MAX_ATTEMPTS).contains(&g.max_attempts),
                "group.maxAttempts must be 1 to 100",
            ),
            (
                (MIN_LEASE_MS..=MAX_LEASE_MS).contains(&g.lease_ms),
                "group.leaseMs must be 1 s to 12 h",
            ),
            (
                (1..=MAX_IN_FLIGHT).contains(&g.max_in_flight),
                "group.maxInFlight must be 1 to 10000",
            ),
            (
                g.max_batch >= 1 && g.max_batch as usize <= MAX_BATCH,
                "group.maxBatch must be 1 to 1000",
            ),
            (
                g.backoff.initial_ms >= 0
                    && g.backoff.max_ms >= g.backoff.initial_ms
                    && g.backoff.max_ms <= MAX_LEASE_MS
                    && (1..=16).contains(&g.backoff.multiplier),
                "group.backoff must have 0 <= initialMs <= maxMs <= 12 h and multiplier 1 to 16",
            ),
        ];
        match checks.iter().find(|(ok, _)| !ok) {
            Some((_, message)) => Err((*message).to_owned()),
            None => Ok(()),
        }
    }
    /// The fields fixed at creation (§8.1): a second create must match them.
    pub(crate) fn fixed_fields_match(&self, other: &Self) -> bool {
        self.retention_ms == other.retention_ms
            && self.failure_retention_ms == other.failure_retention_ms
    }

    /// Merge `patch` into a JSON copy of `self` and deserialize into
    /// `QueueConfig`, checking allowed mutable top-level fields and types
    /// without running cross-field validation.
    fn merge_patch(
        &self,
        patch: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self, (&'static str, String)> {
        let mut doc = serde_json::to_value(self).map_err(|e| ("internal", e.to_string()))?;
        for (field, value) in patch {
            if !matches!(
                field.as_str(),
                "group" | "maxQueuedBytes" | "maxQueuedMessages"
            ) {
                return Err((
                    "immutable_field",
                    format!("{field} is fixed at creation or unknown"),
                ));
            }
            merge_json(&mut doc[field.as_str()], value.clone());
        }
        serde_json::from_value(doc).map_err(|e| ("invalid_config", format!("configuration: {e}")))
    }

    /// Pre-check a `PATCH` object's field names and JSON shape before
    /// submitting to the committer (does not enforce cross-field bounds against
    /// defaults, which must be checked against the stored configuration).
    pub(crate) fn check_patch_shape(
        patch: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), (&'static str, String)> {
        let _ = Self::default().merge_patch(patch)?;
        Ok(())
    }

    /// Apply a `PATCH` object atomically onto `self` and validate the result.
    pub(crate) fn apply_patch(
        &self,
        patch: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self, (&'static str, String)> {
        let cfg = self.merge_patch(patch)?;
        cfg.validate().map_err(|m| ("invalid_config", m))?;
        Ok(cfg)
    }
}

/// Merge `patch` into `target`: objects field by field, anything else replaced.
fn merge_json(target: &mut serde_json::Value, patch: serde_json::Value) {
    match (target, patch) {
        (serde_json::Value::Object(t), serde_json::Value::Object(p)) => {
            for (k, v) in p {
                merge_json(t.entry(k).or_insert(serde_json::Value::Null), v);
            }
        }
        (t, p) => *t = p,
    }
}

/// One message of a send: the sealed envelope plaintext and its plaintext
/// metadata (§5.1). The HTTP layer builds the envelope and the MAC'd tags.
#[derive(Debug, Clone)]
pub(crate) struct SendMessage {
    pub envelope: bytes::Bytes,
    pub deliver_at: Option<i64>,
    pub dedup_tag: Option<[u8; 16]>,
}

/// Lease tokens name a delivery by its message's id, its lease generation and
/// the deadline the lease was given, which an extend does not change (§6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Token {
    pub offset: u64,
    pub lease_gen: u32,
    pub initial_deadline: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SettleKind {
    Ack,
    Retry {
        delay_ms: Option<i64>,
    },
    Extend {
        lease_ms: i64,
    },
    Fail,
    Discard,
    Release,
    /// The server gives the lease back after a transient failure of its own
    /// (internal; no client sends it): its attempt back, its releases
    /// untouched, at most `INTERNAL_UNLEASES` times.
    Unlease,
    /// The message's envelope will not open (internal): it fails alone.
    Unreadable,
}

#[derive(Debug, Clone)]
pub(crate) struct SettleItem {
    pub token: Token,
    pub kind: SettleKind,
    pub code: Option<String>,
}

/// A sealed page read outside the committer for an operation: its offset
/// and the page (S3b-DESIGN §6.2).
pub(crate) type PreparedPage = (u64, bytes::Bytes);

/// Operations the committer applies to one queue.
#[derive(Debug)]
pub(crate) enum NqOp {
    Create {
        cfg: QueueConfig,
        /// The project the queue is billed to.
        project: ProjectId,
    },
    Update {
        patch: serde_json::Map<String, serde_json::Value>,
    },
    BeginDelete,
    DeleteStep {
        max_rows: usize,
        /// Seal the underlying stream tail on the final step so no stale
        /// in-flight create can write a fresh `StateRow` onto the deleting
        /// incarnation before the registry descriptor is tombstoned.
        seal_stream: bool,
    },
    Send {
        messages: Vec<SendMessage>,
        subkey: [u8; 32],
        key_version: u32,
    },
    /// Settle `settle`, then lease due work into the room that made, in one
    /// commit group.
    Claim {
        settle: Vec<SettleItem>,
        max: usize,
        max_bytes: u64,
        lease_ms: Option<i64>,
        /// The lane's sealed pages the claim's handler read before it
        /// submitted (S3b-DESIGN §6.2): `(offset, page)`, from the frontier
        /// it read on. The committer serves those at or past its own staged
        /// frontier and drops the rest.
        prepared: Vec<(u64, bytes::Bytes)>,
    },
    Settle {
        items: Vec<SettleItem>,
    },
    Pause {
        paused: bool,
    },
    Cancel {
        offsets: Vec<u64>,
    },
    Redrive {
        offsets: Vec<u64>,
        all: bool,
        limit: usize,
    },
    Discard {
        offsets: Vec<u64>,
    },
    Sweep {
        /// The lane's sealed pages from the frontier, when an earlier
        /// sweep answered `lane_sealed` (as `Claim`'s).
        prepared: Vec<(u64, bytes::Bytes)>,
    },
    SetWakeup {
        url: Option<String>,
        name: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum DeliveryState {
    Pending,
    Leased,
    Retrying,
    Failed,
}

/// A delivery as replies describe it.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeliveryView {
    pub offset: u64,
    pub state: DeliveryState,
    pub lease_gen: u32,
    pub attempt: u32,
    pub cycle: u32,
    pub enqueued_at: i64,
    pub available_at: i64,
    pub lease_deadline: i64,
    pub failure: Option<FailureView>,
    /// The message's page, when whoever made the view held it; `None`: read
    /// it from the queue's stream.
    #[serde(skip)]
    pub page: Option<bytes::Bytes>,
    /// The message's bytes (its metadata row's), what a claim reserves
    /// before it reads and renders the message.
    #[serde(skip)]
    pub bytes: u32,
}

impl DeliveryView {
    /// The message `id` nobody took yet.
    pub(crate) fn pending(id: u64, facts: &rows::MessageFacts, page: Option<bytes::Bytes>) -> Self {
        Self {
            offset: id,
            state: DeliveryState::Pending,
            lease_gen: 0,
            attempt: 0,
            cycle: 1,
            enqueued_at: facts.enqueued_at,
            available_at: facts.available_at,
            lease_deadline: 0,
            failure: None,
            page,
            bytes: facts.bytes,
        }
    }

    /// The message `id` as its delivery has it, with its page when the
    /// delivery carries it.
    pub(crate) fn of(id: u64, d: &delivery::Delivery) -> Self {
        let page = (!d.page.is_empty()).then(|| d.page.clone());
        let (state, failure) = match d.state {
            delivery::DState::Leased { .. } => (DeliveryState::Leased, None),
            delivery::DState::Retrying { .. } => (DeliveryState::Retrying, None),
            delivery::DState::Failed {
                failed_at,
                expires_at,
                cause,
            } => {
                let failure = FailureView {
                    cause: cause.name(),
                    code: d.code.clone(),
                    attempts: d.attempts,
                    failed_at,
                    failure_expires_at: expires_at,
                };
                (DeliveryState::Failed, Some(failure))
            }
        };
        Self {
            state,
            lease_gen: d.lease_gen,
            attempt: d.attempts,
            cycle: d.cycle,
            lease_deadline: d.lease_deadline,
            failure,
            ..Self::pending(id, &d.facts(), page)
        }
    }

    /// The token of the lease a claim just took.
    pub(crate) fn token(&self) -> Token {
        Token {
            offset: self.offset,
            lease_gen: self.lease_gen,
            initial_deadline: self.lease_deadline,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FailureView {
    pub cause: &'static str,
    pub code: Option<String>,
    pub attempts: u32,
    pub failed_at: i64,
    pub failure_expires_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum SettleOutcome {
    Ok,
    Stale,
    Expired,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SettleResult {
    pub outcome: SettleOutcome,
    pub accepted_late: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SendResult {
    pub offset: u64,
    pub enqueued_at: i64,
    pub available_at: i64,
    pub duplicate: bool,
    /// The queue operations the write counts: none for a duplicate.
    #[serde(skip)]
    pub ops: u64,
}

/// Refusals a client sees as a specific code (§11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NqRefusal {
    NotFound,
    Deleting,
    ConfigConflict,
    InvalidConfig(String),
    QueueFull,
    DedupFull,
    /// The queue holds `maxScheduledMessages` scheduled messages.
    ScheduledFull,
    /// The shard's queue state is at its bound and the queue's container over
    /// its share (edge change #246).
    ShardQueueStateFull,
    DeliverAtBeyondRetention,
    Reclaimed,
    /// The shard committer's queue was full: the operation was not
    /// submitted, so nothing was written (layout 6A package 1).
    Busy,
    /// A page of the queue's stream could not be read for a view.
    ReadFailed(String),
    /// The queue's rows are of an earlier format, which this binary does
    /// not read (S3b-DESIGN §14.4): its cell is recreated.
    Format(String),
    Internal(String),
}

#[derive(Debug, Clone)]
pub(crate) enum NqOut {
    Config {
        cfg: QueueConfig,
        created: bool,
    },
    Deleting,
    DeleteStepped {
        remaining: bool,
    },
    Sent(Vec<SendResult>),
    Claimed {
        deliveries: Vec<DeliveryView>,
        paused: bool,
        /// The queue's container is over its share at the shard's queue-state
        /// bound (edge change #246): nothing new is leased.
        limited: bool,
        /// For a claim that leased nothing: when one may find something
        /// without being woken, by the queue's clock (a time already passed:
        /// now). `None`: only an operation that wakes parked claims can leave
        /// it something.
        next_due_at: Option<i64>,
        /// The claim's own settles, in their order.
        settled: Vec<SettleResult>,
        /// The queue operations of the messages it ended: those its settles
        /// did, and the cancelled and expired ones it passed.
        ended_ops: u64,
    },
    Settled {
        results: Vec<SettleResult>,
        /// The queue operations of the messages they ended.
        ended_ops: u64,
    },
    Paused(bool),
    /// A cancel's or a discard's messages, and the queue operations of those
    /// that ended: a cancelled one whose size only the frontier will know
    /// counts when it passes.
    Ended {
        messages: u64,
        ended_ops: u64,
    },
    Redriven {
        redriven: u64,
        remaining: u64,
        capacity: bool,
    },
    Swept {
        next_deadline: Option<i64>,
        wake: Option<WakeRequest>,
        /// The lane's expiry is due at a frontier below the stream's sealed
        /// boundary, whose pages the committer does not hold: a sweep with
        /// them prepared walks it (S3b-DESIGN §6.2).
        lane_sealed: bool,
        /// The queue's project, and the queue operations of the messages the
        /// sweep ended for it.
        project: Option<ProjectId>,
        ended_ops: u64,
    },
    Wakeup {
        url: Option<String>,
        version: u32,
    },
}

pub(crate) type NqResult = Result<NqOut, NqRefusal>;

#[cfg(test)]
impl NqOut {
    /// The count a counting reply carries.
    pub(crate) fn count(&self) -> u64 {
        match self {
            NqOut::Ended { messages, .. } => *messages,
            other => panic!("not a count: {other:?}"),
        }
    }
}

/// A notification the sweep decided to send (§9.2); the sweeper posts it.
#[derive(Debug, Clone)]
pub(crate) struct WakeRequest {
    pub url: String,
    pub name: String,
    pub version: u32,
    pub due: u64,
    pub oldest_due_age_ms: i64,
}

/// Block fetches a queue scan keeps in flight ahead of where it reads.
pub(crate) const SCAN_FETCHES: usize = 16;

/// Queue scans cache the blocks they read (pricing benchmark, 2026-10-24):
/// a claim and a sweep scan the same small index families again and again,
/// and SlateDB's default scan reads every sorted run's block from the
/// bucket each time (1M extra GETs in a 90-minute 1x run, $180 a month).
///
/// They also keep [`SCAN_FETCHES`] one-block fetches in flight ahead of
/// where they read (pricing benchmark section 11, 2026-10-25). The
/// committer runs a shard's queue operations one at a time, and with one
/// fetch a claim walking a backlog that has left the memtable read each
/// 4 KiB block of the availability index in its own round trip, holding
/// every operation of the shard for it: one queue drained at about 210
/// messages a second. The block cache joins concurrent loads of a block,
/// so the claims that follow find the blocks their predecessors' walks
/// started, read or in flight, and a sweep walking settled-lease
/// tombstones waits for one round trip per sixteen blocks.
pub(crate) fn scan_options() -> slatedb::config::ScanOptions {
    slatedb::config::ScanOptions {
        cache_blocks: true,
        max_fetch_tasks: SCAN_FETCHES,
        ..slatedb::config::ScanOptions::default()
    }
}

/// The queue operations a message stored as `bytes` counts for its project each
/// time it is written, returned or ended (docs/OBSERVABILITY-BILLING.md §4.6):
/// one for every 64 KiB or part of it.
pub(crate) const fn queue_ops_for_bytes(bytes: u64) -> u64 {
    let chunks = bytes.div_ceil(65_536);
    if chunks == 0 { 1 } else { chunks }
}

/// Jitter denominator: `rand` is a fraction in millionths.
pub(crate) const JITTER_SCALE: u64 = 1_000_000;

/// Backoff for the attempt that just failed (`attempts` ≥ 1), with full
/// jitter: `rand` is a fraction of the capped delay in millionths (§6.3).
pub(crate) fn backoff_ms(b: &Backoff, attempts: u32, rand: u64) -> i64 {
    let mut base = b.initial_ms.max(0);
    for _ in 1..attempts.min(64) {
        base = base.saturating_mul(i64::from(b.multiplier));
        if base >= b.max_ms {
            break;
        }
    }
    let capped = u128::try_from(base.min(b.max_ms).max(0)).unwrap_or(0);
    let scaled = capped * u128::from(rand.min(JITTER_SCALE)) / u128::from(JITTER_SCALE);
    i64::try_from(scaled).unwrap_or(i64::MAX)
}
