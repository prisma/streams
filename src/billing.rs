//! Billing, usage, and telemetry core (docs/OBSERVABILITY-BILLING.md).
//!
//! Four planes, each with a single job:
//!   1. data-plane billing state  — exact ingest/storage counters, one
//!      row a project in each shard log, updated in the SAME WriteBatch
//!      as the records they describe (`shard::project_usage`);
//!   2. the `_usage` ledger       — an internal total-order stream of idempotent usage observations;
//!   3. the usage rollup          — one SlateDB materialization (dashboard point reads);
//!   4. operational telemetry     — `_ops_events` (typed, durable,
//!      deterministic IDs) and `_ops_metrics` (mergeable series).
//!
//! This module owns the shared vocabulary: identities, month math,
//! reserved names, schema types, and the source/boot identity. The
//! moving parts live next to what they meter (committer hooks in
//! shard.rs, the read meter at the public response coordinator, the
//! rollup in rollup.rs).
//!
//! Usage is billed to a project; no figure names a stream.

use crate::http::AppState;
use serde::{Deserialize, Serialize};

mod read_accumulator;
mod read_handoff;
mod read_records;
pub(crate) use read_accumulator::{
    READ_FLUSH_INTERVAL_MS, READ_SEALED_MAX_BATCHES, ReadUsageAccumulator, RowDelta,
};

mod read_spool;
pub(crate) use read_spool::ReadSpool;

mod system_append;
pub(crate) use system_append::{LocalFailure, append_local, system_append};
mod sweep_custody;
pub(crate) use sweep_custody::SweepCustody;
pub(crate) mod telemetry_loop;
pub(crate) use telemetry_loop::spawn_telemetry;
pub(crate) mod project_usage;
pub(crate) mod queue_ops;
pub(crate) mod replaced;
pub(crate) mod tail_usage;
mod walk;

// ---------------------------------------------------------------------
// Reserved system streams
// ---------------------------------------------------------------------

pub(crate) const USAGE_STREAM: &str = "_usage";
pub(crate) const OPS_METRICS_STREAM: &str = "_ops_metrics";
pub(crate) const OPS_EVENTS_STREAM: &str = "_ops_events";
pub(crate) const AUDIT_EVENTS_STREAM: &str = "_audit_events";

/// The reserved internal namespaces. Reserved streams are invisible to
/// the customer catalog, refused on every public surface (raw and
/// product), excluded from customer usage and limits, and reachable
/// only through the fleet-internal telemetry path. Reserving the whole
/// `_`-prefix (not just the three current names) keeps the namespace
/// available for future system streams without a migration.
// mt-lint: allow(name-param-shared-core): name-SHAPE predicate (reserved prefix), no identity derived
pub(crate) fn is_reserved_stream(name: &str) -> bool {
    name.starts_with('_')
}

// ---------------------------------------------------------------------
// Identity
// ---------------------------------------------------------------------

/// Who gets the invoice line.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) struct BillingIdentity {
    pub container_id: String,
}

/// Which process observed it. `boot` changes on every process start, so
/// (source, seq) batches from a restarted process can never collide
/// with — or re-bill — batches from the previous life.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MeterSource {
    pub cell: String,
    pub instance: String,
    pub boot: String,
}

/// TRUSTED billing time (round-21 blocker 1). Month selection, storage
/// integration, lifecycle closure and usage event time use ONLY this —
/// never `Stream-Timestamp`, which is customer-controlled record
/// METADATA. A client shifting its record clock can relabel frames; it
/// can no longer move ingest between invoice months or park the
/// storage clock in the future to dodge accrual. Tests inject months
/// here instead of abusing the public header.
pub(crate) fn billing_now_ms() -> i64 {
    #[cfg(test)]
    {
        let v = BILLING_CLOCK_OVERRIDE.load(std::sync::atomic::Ordering::Relaxed);
        if v != 0 {
            return v;
        }
    }
    crate::shard::now_ms()
}

#[cfg(test)]
mod test_clock;
#[cfg(test)]
pub(crate) use test_clock::{BILLING_CLOCK_OVERRIDE, billing_clock_lock};

// UTC month math (no chrono dependency; Hinnant civil-date algorithm)

/// (year, month 1..=12) of a UTC millisecond timestamp.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "utc_year_month; the civil-date algorithm yields a month in 1..=12 and a year far inside i32 for every i64 millisecond count; checked conversions would add failure paths no input reaches"
)]
pub(crate) fn utc_year_month(ms: i64) -> (i32, u32) {
    let days = ms.div_euclid(86_400_000);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y as i32, m as u32)
}

/// First instant of (year, month), UTC, in ms.
pub(crate) fn month_start_ms(year: i32, month: u32) -> i64 {
    let y = i64::from(if month <= 2 { year - 1 } else { year });
    let m = i64::from(month);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    (era * 146_097 + doe - 719_468) * 86_400_000
}

pub(crate) fn next_month(year: i32, month: u32) -> (i32, u32) {
    if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    }
}

/// Display/key form: "2026-08".
pub(crate) fn month_str(year: i32, month: u32) -> String {
    format!("{year:04}-{month:02}")
}

/// Parse "YYYY-MM". Strict: digits only (`parse` takes a sign), month 1..=12.
pub(crate) fn parse_month(s: &str) -> Option<(i32, u32)> {
    let (y, m) = s.split_once('-')?;
    if y.len() != 4 || m.len() != 2 || !y.bytes().chain(m.bytes()).all(|b| b.is_ascii_digit()) {
        return None;
    }
    let year: i32 = y.parse().ok()?;
    let month: u32 = m.parse().ok()?;
    (1..=12).contains(&month).then_some((year, month))
}

// ---------------------------------------------------------------------
// `_usage` ledger schema (JSON records)
// ---------------------------------------------------------------------

/// Envelope common to every `_usage` record. `event_id` is
/// deterministic for snapshots (replays deduplicate downstream); read batches identify by (source, seq).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct UsageEnvelope {
    pub v: u16,
    pub event_id: String,
    pub event_time_ms: i64,
    pub emitted_ms: i64,
    pub cell: String,
    #[serde(flatten)]
    pub payload: UsagePayload,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum UsagePayload {
    ShardProject(ShardProjectSnapshot),
    ReadBatch(ReadBatch),
    UsageCorrection(UsageCorrection),
}

/// A project's durable ingest and storage in one shard log: the month it is
/// in (`month_final: false`) or a closed month's final figures.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ShardProjectSnapshot {
    #[serde(flatten)]
    pub identity: BillingIdentity,
    /// The log's home in the cell's topology: no two logs of a cell share one.
    pub shard_home: u32,
    /// The log's change the figures are of; the rollup keeps the greatest.
    pub usage_version: u64,
    pub month: String,
    pub month_final: bool,
    pub ingest_payload_bytes_month: u64,
    pub ingest_records_month: u64,
    pub owned_frame_bytes_current: u64,
    /// u128 as string.
    pub storage_byte_ms_month: String,
    pub storage_accounted_through_ms: i64,
}

impl ShardProjectSnapshot {
    /// Deterministic id: same (project, log, month, version) → same id, so a
    /// re-emitted snapshot deduplicates.
    pub(crate) fn deterministic_event_id(&self) -> String {
        format!(
            "snap/{}/{}/{}/{}{}",
            self.identity.container_id,
            self.shard_home,
            self.month,
            self.usage_version,
            if self.month_final { "/final" } else { "" }
        )
    }
}

/// Externally delivered read usage, as deltas over [from_ms, to_ms).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ReadBatch {
    pub source: MeterSource,
    pub seq: u64,
    pub from_ms: i64,
    pub to_ms: i64,
    pub rows: Vec<ReadRow>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ReadRow {
    #[serde(flatten)]
    pub identity: BillingIdentity,
    #[serde(default)]
    pub read_payload_bytes: u64,
    #[serde(default)]
    pub read_records: u64,
    #[serde(default)]
    pub read_operations: u64,
    #[serde(default)]
    pub queue_operations: u64,
    #[serde(default)]
    pub append_requests: u64,
}

/// Explicit post-close correction — finalized months are never silently
/// rewritten.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct UsageCorrection {
    #[serde(flatten)]
    pub identity: BillingIdentity,
    pub month: String,
    pub reason: String,
    /// Round-22 item 8: corrections are auditable financial records —
    /// deterministic id (dedupe key + artifact name), schema version,
    /// the source event that produced the delta, and when it applied.
    #[serde(default)]
    pub correction_id: String,
    #[serde(default)]
    pub correction_version: u32,
    #[serde(default)]
    pub source_event_id: String,
    #[serde(default)]
    pub created_at_ms: i64,
    #[serde(default)]
    pub ingest_payload_bytes_delta: i64,
    #[serde(default)]
    pub ingest_records_delta: i64,
    #[serde(default)]
    pub read_payload_bytes_delta: i64,
    #[serde(default)]
    pub read_records_delta: i64,
    #[serde(default)]
    pub read_operations_delta: i64,
    #[serde(default)]
    pub queue_operations_delta: i64,
    #[serde(default)]
    pub append_requests_delta: i64,
    /// i128 as string.
    #[serde(default)]
    pub storage_byte_ms_delta: String,
}

#[cfg(test)]
mod tests;

// ---------------------------------------------------------------------
// Read-delivery meter (§7): ONE accumulator at the public response
// coordinator
// ---------------------------------------------------------------------

/// Who a stream's usage is billed to; `None` for a reserved system stream,
/// which no customer is billed for. Counts feed misses, so it is for METERING
/// paths only.
///
/// Edge #253: usage names its container and nothing above it; Console maps a
/// container to its project and workspace. A container absent from the policy
/// snapshot under enforce (feed lag, removal mid-sweep) still meters, and is
/// COUNTED so reconciliation sees the lag (shadow's deployment container is
/// absent from the platform feed by construction, so counting there would
/// drown the signal in noise).
pub(crate) fn billed_to(
    auth: &crate::auth::AuthService,
    desc: &crate::registry::StreamDesc,
) -> Option<BillingIdentity> {
    if is_reserved_stream(&desc.name) {
        return None;
    }
    if auth.mode == crate::auth::AuthMode::Enforce && !auth.knows_project(&desc.project_id) {
        UNOWNED_METER_EVENTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    Some(BillingIdentity {
        container_id: desc.project_id.as_str().to_string(),
    })
}

impl crate::registry::StreamDesc {
    /// The project a committed append of this stream is billed to
    /// (`billed_to`).
    pub(crate) fn billed_project(
        &self,
        auth: &crate::auth::AuthService,
    ) -> Option<crate::tenant::ProjectId> {
        billed_to(auth, self).map(|_| self.project_id.clone())
    }

    /// Meter an SSE/subscription payload chunk (no extra operation count).
    pub(crate) fn meter_read_chunk(&self, state: &AppState, bytes: u64, records: u64) {
        let delta = RowDelta {
            read_payload_bytes: bytes,
            read_records: records,
            ..Default::default()
        };
        meter(state, self, delta);
    }
}

/// Meter `delta` to the project `desc` is billed to.
pub(crate) fn meter(state: &AppState, desc: &crate::registry::StreamDesc, delta: RowDelta) {
    if let Some(id) = billed_to(&state.auth, desc) {
        state.billing.meter_read(&id, delta);
    }
}

/// Metering events under enforce whose container is absent from the policy
/// snapshot — exported in the ops snapshot as unowned_meter_events_total; a
/// nonzero steady rate means the feed is lying or lagging.
pub(crate) static UNOWNED_METER_EVENTS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Meter one externally delivered read page (op + payload bytes).
pub(crate) fn meter_read(
    state: &crate::http::AppState,
    desc: &crate::registry::StreamDesc,
    bytes: u64,
    records: u64,
) {
    let delta = RowDelta {
        read_payload_bytes: bytes,
        read_records: records,
        read_operations: 1,
        ..Default::default()
    };
    meter(state, desc, delta);
}

/// Count an accepted append request (informational dimension §4.5; the
/// BILLED ingest bytes come from the committer, not this counter).
pub(crate) fn meter_append_request(
    state: &crate::http::AppState,
    desc: &crate::registry::StreamDesc,
) {
    let delta = RowDelta {
        append_requests: 1,
        ..Default::default()
    };
    meter(state, desc, delta);
}

// ---------------------------------------------------------------------
// The telemetry drainer (§6.3/§7) and the `_usage` transport (§8)
// ---------------------------------------------------------------------

/// Envelope for one emission batch: read batches + the projects' snapshots,
/// appended to `_usage` as one JSON-array record
/// batch (one envelope per record).
fn envelope(
    cell: &str,
    payload: UsagePayload,
    event_time_ms: i64,
    event_id: String,
) -> UsageEnvelope {
    UsageEnvelope {
        v: 1,
        event_id,
        event_time_ms,
        emitted_ms: crate::shard::now_ms(),
        cell: cell.to_string(),
        payload,
    }
}

/// Encoded size of one envelope, for the drain's hard byte budget.
fn encoded_size(e: &UsageEnvelope) -> usize {
    serde_json::to_vec(e).map(|v| v.len()).unwrap_or(4096) + 1
}

/// Drain step 1: move sealed batches into the durable spool. On a
/// mid-loop store fault the failed batch AND the not-yet-persisted
/// remainder requeue at the accumulator head (round-22 item 2a) — a
/// fault after batch k of n must leave batches k..n in memory and
/// 1..k in the spool, nothing dropped.
pub(crate) async fn spool_sealed(
    acc: &ReadUsageAccumulator,
    spool: &ReadSpool,
    max: usize,
) -> Result<(), String> {
    let mut sealed = crate::billing_service::ReadDrain::new(acc, max);
    if sealed.batches.is_empty() {
        return Ok(());
    }
    // One WriteBatch + one flush for the whole round (OOM review item
    // 5). persist_all is all-or-nothing: on error nothing became
    // durable, so the WHOLE drained set — not just a suffix — requeues
    // (round-22 item 2a's no-loss guarantee, now trivially whole-set).
    spool
        .persist_all(&sealed.batches)
        .await
        .map_err(|e| format!("read spool persist: {e}"))?;
    // Until durable acceptance, Drop returns the whole set even when the
    // future is cancelled at a storage await. An ambiguous accepted write
    // may replay; the unchanged source/sequence identity deduplicates it.
    sealed.accepted();
    Ok(())
}

/// Ensure `_usage` exists and append one JSON-array body with the
/// system key, through the normal in-process raw path (ownership,
/// group commit and durability all apply). Ok(()) only after the
/// append acknowledged durably.
async fn usage_ledger_append(
    state: &std::sync::Arc<crate::http::AppState>,
    key: &str,
    body: Vec<u8>,
) -> Result<(), String> {
    system_append(state, USAGE_STREAM, key, body).await
}

/// The most envelopes one ledger append carries before a project row is left
/// to the next round. A snapshot's is under 1 KiB, so the rows add at most
/// 512 KiB beside the reads' `READ_ROUND_BYTES`.
const DRAIN_MAX_ENVELOPES: usize = 512;

/// One drain round (§6.3 steps 1-5): emit sealed read batches and every
/// project row the ledger lacks (+ the months it closed) to `_usage`, then
/// note what it holds. Idempotent under every crash interleaving: a lost
/// emission leaves the rows unsent, and rows sent twice are identical
/// snapshots the rollup deduplicates. Nothing is written back to a shard log
/// but the deletion of rows a split or a merge handed it.
pub(crate) async fn drain_once(
    state: &std::sync::Arc<crate::http::AppState>,
) -> Result<usize, String> {
    let Some(key) = state.billing.usage_key() else {
        return Ok(0);
    };
    let cell = state.deployment.cell_id().as_str().to_string();
    let mut envelopes: Vec<UsageEnvelope> = Vec::new();

    // 1. Read batches, the sweeps' queue operations among them: seal, then
    // SPOOL DURABLY before anything can forget them (round-21 blocker 3). The
    // ledger is fed from the spool, and a spooled batch is deleted only after
    // `_usage` acknowledged: an outage accumulates on disk, not in memory.
    queue_ops::meter_swept(state).await;
    state.billing.seal_aged_reads(READ_FLUSH_INTERVAL_MS);
    let mut spooled_keys: Vec<Vec<u8>> = Vec::new();
    let mut memless = state.billing.read_drain(0);
    let mut body_bytes = 0usize;
    let reads = read_records::ReadEmission {
        cell: &cell,
        ceiling: state.admission.record_ceiling(),
    };
    if state.billing.read_spool_open() {
        state.billing.spool_sealed_reads(64).await?;
        for (key, rb) in state.billing.pending_spooled(64).await? {
            if !reads.admit(
                &rb,
                &mut envelopes,
                &mut body_bytes,
                read_records::READ_ROUND_BYTES,
            ) {
                break;
            }
            spooled_keys.push(key);
        }
    } else if state.config.cli.billing_required() {
        // Round-22 item 2b: required mode has NO memory-only window.
        // Until the spool is open, drains fail (the meter keeps
        // accumulating; nothing is emitted from volatile state).
        return Err(
            "read spool not open (BILLING_MODE=required refuses the memory-only path)".into(),
        );
    } else {
        // No spool configured (bare test rigs): the pre-spool path.
        memless = state.billing.read_drain(16);
        for rb in &memless.batches {
            reads.admit(rb, &mut envelopes, &mut body_bytes, usize::MAX);
        }
    }

    // 2. What the ledger lacks of every open engine's rows.
    let sent = emit_shard_usage(state, &cell, &mut envelopes).await;
    if envelopes.is_empty() {
        return Ok(0);
    }
    let body = serde_json::to_vec(&envelopes).map_err(|e| e.to_string())?;
    // A failed append leaves the spooled batches in the spool and the rows
    // unsent, and `ReadDrain`'s drop returns the volatile batches.
    usage_ledger_append(state, &key, body).await?;
    memless.accepted();
    // Spooled batches leave the spool ONLY now, after the
    // ledger acknowledged durably.
    state.billing.remove_spooled(&spooled_keys).await?;
    for (engine, page) in sent {
        state.billing.usage_acks().note(engine.home(), page.through);
        if let Err(error) = engine.forget_handed_over(&page.handed_over).await {
            tracing::warn!("a sent usage row was not deleted (it is sent again): {error}");
        }
    }
    Ok(envelopes.len())
}

/// Add to `envelopes` what the ledger lacks of the next engines' rows, up to
/// `DRAIN_MAX_ENVELOPES`, and return each engine's page for its
/// acknowledgement. A log a split or a merge made has its streams counted
/// first. A read that fails skips its engine whole: nothing of it is sent or
/// noted, and the next round reads it again.
async fn emit_shard_usage(
    state: &std::sync::Arc<crate::http::AppState>,
    cell: &str,
    envelopes: &mut Vec<UsageEnvelope>,
) -> Vec<(
    std::sync::Arc<crate::shard::ShardEngine>,
    crate::shard::project_usage::UsagePage,
)> {
    let mut sent = Vec::new();
    for engine in state.billing.drain_engines(state.shards.engines(), 4) {
        let room = DRAIN_MAX_ENVELOPES.saturating_sub(envelopes.len());
        if room == 0 {
            break;
        }
        state.billing.begin_drain_engine(&engine.prefix);
        let acked = state.billing.usage_acks().through(engine.home());
        let page = match engine.count_project_usage().await {
            Ok(()) => engine.unsent_usage(acked, room).await,
            Err(error) => Err(error),
        };
        match page {
            Ok(Some(page)) => {
                envelopes.extend(page.snapshots.iter().map(|snapshot| {
                    envelope(
                        cell,
                        UsagePayload::ShardProject(snapshot.clone()),
                        snapshot.storage_accounted_through_ms,
                        snapshot.deterministic_event_id(),
                    )
                }));
                sent.push((engine, page));
            }
            Ok(None) => {}
            // A planned move, a split or a stop closed it: its next owner sends the rows.
            Err(error) if engine.is_closed() => {
                tracing::debug!(shard = %engine.prefix, "usage rows left to the next owner: {error}");
            }
            Err(error) => {
                tracing::error!(shard = %engine.prefix, "usage rows not read (sent next round): {error}");
            }
        }
    }
    sent
}

impl AppState {
    /// How many usage rows of the open logs the ledger lacks, and whether a
    /// log's could not be read.
    pub(crate) async fn unsent_usage(&self) -> (u64, bool) {
        let (mut unsent, mut unknown) = (0u64, false);
        for engine in self.shards.engines() {
            let acked = self.billing.usage_acks().through(engine.home());
            match engine.unsent_rows(acked).await {
                Ok(rows) => unsent = unsent.saturating_add(rows),
                Err(error) => {
                    tracing::warn!(%error, "usage debt unreadable; alert remains open");
                    unknown = true;
                }
            }
        }
        (unsent, unknown)
    }
}

/// Open the durable read spool (verified readable — `ReadSpool::open`
/// scans pending rows before returning) and register it on the state.
/// Required mode calls this SYNCHRONOUSLY before the instance serves
/// (round-22 items 2b/10): there is no memory-only window in which a
/// crash could lose metered reads.
pub(crate) async fn open_read_spool(
    state: &std::sync::Arc<crate::http::AppState>,
) -> anyhow::Result<()> {
    if state.billing.read_spool_open() {
        return Ok(());
    }
    let prefix = state.config.cli.path_prefix.clone().unwrap_or_default();
    let sp = ReadSpool::open_with_cache(
        state.data_store.clone(),
        &prefix,
        state.ownership.instance(),
        &state.config,
        state.runtime.telemetry.cache.clone(),
    )
    .await?;
    if state
        .billing
        .install_read_spool(std::sync::Arc::new(sp))
        .is_err()
    {
        tracing::warn!("read spool already installed; keeping the first");
    }
    Ok(())
}

// ---------------------------------------------------------------------
// The rollup consumer (§9.3) and month closer (§9.4-§9.6)
// ---------------------------------------------------------------------

/// One rollup step: read the next `_usage` page from the stored cursor
/// through the normal in-process read path, apply it transactionally,
/// advance. Returns envelopes applied (0 = caught up).
pub(crate) async fn rollup_step(
    state: &std::sync::Arc<crate::http::AppState>,
) -> Result<usize, String> {
    let Some(rollup) = state.rollup.get() else {
        return Ok(0);
    };
    let Some(key) = state.billing.usage_key() else {
        return Ok(0);
    };
    let cursor = rollup
        .cursor()
        .await
        .map_err(|e| e.to_string())?
        .filter(|c| !c.is_empty());
    let Some((body, next)) = system_read(state, USAGE_STREAM, &key, cursor).await? else {
        return Ok(0); // ledger not created yet
    };
    let envelopes: Vec<UsageEnvelope> = if body.is_empty() {
        Vec::new()
    } else {
        serde_json::from_slice(&body).map_err(|e| format!("ledger decode: {e}"))?
    };
    if envelopes.is_empty() {
        return Ok(0);
    }
    let t_apply = std::time::Instant::now();
    let stored = rollup
        .apply_page(&envelopes, &next)
        .await
        .map_err(|e| e.to_string())?;
    let now = state.runtime.clock.now();
    state.quotas.stored_table().publish(&stored, now.ms());
    state.runtime.telemetry.rollup_applied(
        now,
        u64::try_from(t_apply.elapsed().as_millis()).unwrap_or(u64::MAX),
    );
    Ok(envelopes.len())
}

/// One ops-metrics rollup step (§13.1): consume `_ops_metrics` from
/// its own cursor into raw + m1 tiers.
pub(crate) async fn ops_rollup_step(
    state: &std::sync::Arc<crate::http::AppState>,
) -> Result<usize, String> {
    let Some(rollup) = state.rollup.get() else {
        return Ok(0);
    };
    let Some(key) = state.billing.usage_key() else {
        return Ok(0);
    };
    let cursor = rollup
        .ops_cursor()
        .await
        .map_err(|e| e.to_string())?
        .filter(|c| !c.is_empty());
    let Some((body, next)) = system_read(state, OPS_METRICS_STREAM, &key, cursor).await? else {
        return Ok(0);
    };
    let snaps: Vec<crate::ops::OpsSnapshot> = if body.is_empty() {
        Vec::new()
    } else {
        serde_json::from_slice(&body).map_err(|e| format!("ops decode: {e}"))?
    };
    if snaps.is_empty() {
        return Ok(0);
    }
    rollup
        .apply_ops_page(&snaps, &next)
        .await
        .map_err(|e| e.to_string())?;
    Ok(snaps.len())
}

/// Process-wide lifetime count of the purges the tombstone walk and the
/// closure-debt pass asked for.
pub(crate) static WALK_CLOSE_SUBMITS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Monthly-artifact content mismatches observed at publication (an
/// AlreadyExists object whose bytes differ from the frozen row). Any
/// nonzero value is a standing operator alert: an immutable invoice
/// path holds content we did not stage.
pub(crate) static ARTIFACT_MISMATCHES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Publish pending monthly + correction artifacts (blocker 7 phase 2,
/// hardened by round-22 item 8): create-only PUT of each staged body
/// to its immutable path. AlreadyExists is trusted ONLY after reading
/// the object back and verifying its bytes equal what we staged — an
/// equal body is an earlier successful attempt; a different body is a
/// financial-integrity alarm and the row stays pending for an
/// operator, never silently marked published. Anything else stays
/// pending and retries next tick and after restart.
pub(crate) async fn publish_artifacts(
    rollup: &crate::rollup::UsageRollup,
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: &str,
) -> Result<usize, String> {
    use object_store::{ObjectStoreExt, PutMode, PutOptions, PutPayload};
    async fn create_verified(
        store: &std::sync::Arc<dyn object_store::ObjectStore>,
        path: &str,
        body: &[u8],
    ) -> bool {
        let opath = object_store::path::Path::from(path.to_string());
        match store
            .put_opts(
                &opath,
                PutPayload::from(body.to_vec()),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(_) => true,
            Err(object_store::Error::AlreadyExists { .. }) => match store.get(&opath).await {
                Ok(r) => match r.bytes().await {
                    Ok(existing) if existing.as_ref() == body => true,
                    Ok(existing) => {
                        ARTIFACT_MISMATCHES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        tracing::error!(
                            "artifact CONTENT MISMATCH at {path}: existing {}B != staged {}B — \
                                 refusing to mark published; operator must reconcile",
                            existing.len(),
                            body.len()
                        );
                        false
                    }
                    Err(e) => {
                        tracing::warn!("artifact verify read {path}: {e}");
                        false
                    }
                },
                Err(e) => {
                    tracing::warn!("artifact verify get {path}: {e}");
                    false
                }
            },
            Err(e) => {
                tracing::warn!("artifact PUT {path}: {e}");
                false
            }
        }
    }
    let pending = rollup
        .pending_artifacts(64)
        .await
        .map_err(|e| e.to_string())?;
    let mut published = 0usize;
    for (pkey, month, container, row) in pending {
        // Edge #253: the artifact path names the container and no account.
        let path = if prefix.is_empty() {
            format!("telemetry/usage-monthly/{container}/{month}.json")
        } else {
            format!("{prefix}/telemetry/usage-monthly/{container}/{month}.json")
        };
        let body = serde_json::to_vec(&row).map_err(|e| e.to_string())?;
        if create_verified(store, &path, &body).await {
            rollup
                .mark_artifact_published(&pkey, &path)
                .await
                .map_err(|e| e.to_string())?;
            published += 1;
        }
    }
    // Correction artifacts (round-22 item 8): each correction applied
    // to a finalized month is its own immutable object next to the
    // monthly artifact.
    let corr = rollup
        .pending_correction_artifacts(64)
        .await
        .map_err(|e| e.to_string())?;
    for (pkey, month, container, cid, body) in corr {
        let safe = cid.replace('/', "~");
        let path = if prefix.is_empty() {
            format!("telemetry/usage-monthly/{container}/{month}.corrections/{safe}.json")
        } else {
            format!("{prefix}/telemetry/usage-monthly/{container}/{month}.corrections/{safe}.json")
        };
        if create_verified(store, &path, &body).await {
            rollup
                .mark_correction_published(&pkey, &path)
                .await
                .map_err(|e| e.to_string())?;
            published += 1;
        }
    }
    Ok(published)
}

/// The rollup task: consume continuously; close the PREVIOUS month
/// after the grace period, writing one immutable artifact per container
/// (§9.6) under telemetry/usage-monthly/.
/// Open the rollup DB and register it on the state. Required mode
/// calls this synchronously BEFORE serving (round-22 item 10): a
/// rollup instance that cannot open its database is not ready.
pub(crate) async fn open_rollup(
    state: &std::sync::Arc<crate::http::AppState>,
    prefix: &str,
) -> anyhow::Result<()> {
    if state.rollup.get().is_some() {
        return Ok(());
    }
    let r = crate::rollup::UsageRollup::open_with_cache(
        state.data_store.clone(),
        prefix,
        &state.config,
        state.runtime.telemetry.cache.clone(),
    )
    .await?;
    let stored = state.quotas.stored_table();
    state.rollup.install_published(r, stored).await
}

#[expect(
    clippy::unwrap_used,
    reason = "spawn_rollup; open_rollup installs the rollup before this task is spawned, so the slot is populated for the task's whole life; a fallible read would turn a startup-order invariant into a runtime branch"
)]
pub(crate) fn spawn_rollup(
    state: std::sync::Arc<crate::http::AppState>,
    prefix: String,
    tasks: &crate::tasks::TaskSupervisor,
) {
    if let Err(rejected) = tasks.spawn(
        "usage-rollup",
        crate::tasks::Policy::Critical,
        move |cancel| async move {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return crate::tasks::TaskResult::Done,
                opened = open_rollup(&state, &prefix) => if let Err(e) = opened {
                    tracing::error!("usage rollup open failed: {e}");
                    return crate::tasks::TaskResult::Failed(format!("usage rollup open failed: {e}"));
                },
            }
            tracing::info!("usage rollup running");
            let grace_ms: i64 = state.config.billing.month_close_grace_ms;
            let mut last_close = None;
            loop {
                // Every application page commits its cursor with its rows;
                // pending artifacts remain durable until verified publication.
                // Dropping any active phase therefore leaves replayable debt.
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return crate::tasks::TaskResult::Done,
                    _ = async {
                        let usage_n = match rollup_step(&state).await {
                            Ok(n) => n,
                            Err(e) => {
                                tracing::warn!("rollup step: {e}");
                                0
                            }
                        };
                        let ops_n = match ops_rollup_step(&state).await {
                            Ok(n) => n,
                            Err(e) => {
                                tracing::warn!("ops rollup step: {e}");
                                0
                            }
                        };
                        if usage_n == 0 && ops_n == 0 {
                            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                        }
                        let monotonic = state.runtime.clock.monotonic();
                        if last_close.is_none_or(|previous| {
                            monotonic.since(previous) > std::time::Duration::from_secs(3600)
                        }) {
                            last_close = Some(monotonic);
                            let now = state.runtime.clock.now().ms();
                            let rollup2 = state.rollup.get().unwrap().clone();
                            let store2 = state.data_store.clone();
                            let pfx = prefix.clone();
                            if let Ok(n) = rollup2.sweep_ops_raw(now, 10_000).await
                                && n > 0
                            {
                                tracing::info!("ops raw retention: {n} points expired");
                            }
                            // Round-22 item 8: missed months catch up IN ORDER from
                            // the persisted oldest-unfinalized marker — a rollup
                            // that was down over one or more boundaries closes
                            // every overdue month, oldest first, before touching
                            // the newest.
                            match rollup2.close_months_due(grace_ms).await {
                                Ok(closed) => {
                                    for (mstr, n) in closed {
                                        if n > 0 {
                                            tracing::info!("month {mstr} closed: {n} streams");
                                        }
                                    }
                                }
                                Err(e) => tracing::warn!("month close: {e}"),
                            }
                            // Two-phase artifact publication (round-21 blocker 7):
                            // PutMode::Create against the immutable path; an
                            // AlreadyExists is an earlier successful PUT. Pending
                            // rows survive crash and retry here every tick.
                            if let Err(e) = publish_artifacts(&rollup2, &store2, &pfx).await {
                                tracing::warn!("artifact publication: {e}");
                            }
                        }
                    } => {}
                }
            }
        },
    ) {
        tracing::warn!("usage-rollup not spawned: {rejected:?}");
    }
}

// ---------------------------------------------------------------------
// Durable read spool (round-21 blocker 3)
// ---------------------------------------------------------------------

/// Telemetry DBs share a runtime-owned cache from their caller and stay
/// bounded apart from the shard/history DBs, next to which they are tiny and
/// quiet: small memtables and L0 targets, long metadata polls, history's slow
/// GC cadence, one older source per point-lookup probe. Never SlateDB defaults.
pub(crate) fn telemetry_settings(
    _cfg: &crate::config::BillingConfig,
    compactor: &slatedb::config::CompactorOptions,
) -> slatedb::config::Settings {
    let mut gc = slatedb::config::Settings::default()
        .garbage_collector_options
        .unwrap_or_default();
    for slot in [
        &mut gc.wal_options,
        &mut gc.manifest_options,
        &mut gc.compacted_options,
        &mut gc.compactions_options,
    ] {
        *slot = Some(slatedb::config::GarbageCollectorDirectoryOptions {
            interval: Some(std::time::Duration::from_secs(600)),
            ..slot.unwrap_or_default()
        });
    }
    // R28 review: `..Default::default()` silently gave the telemetry
    // DBs the UPSTREAM compaction worker (concurrency 4, 4
    // subcompactions, 4x2 MiB read-ahead, 256 MiB rolls) beside the
    // bounded shard DBs — the exact cross-DB working-set overlap the
    // R27-4 posture exists to prevent. Every DB shares the one resolved
    // compactor profile; only the poll cadence stays telemetry-slow
    // (compactor polls read the manifest, and telemetry is billed to
    // stay cheap).
    let mut co = compactor.clone();
    co.poll_interval = std::time::Duration::from_secs(60);
    slatedb::config::Settings {
        wal_enabled: false,
        flush_interval: Some(std::time::Duration::from_millis(200)),
        manifest_poll_interval: std::time::Duration::from_secs(300),
        garbage_collector_options: Some(gc),
        compression_codec: Some(slatedb::config::CompressionCodec::Zstd),
        max_unflushed_bytes: 8 * 1024 * 1024,
        l0_sst_size_bytes: 2 * 1024 * 1024,
        l0_max_ssts: 32,
        l0_max_ssts_per_key: 32,
        point_lookup_parallelism: 1,
        compactor_options: Some(co),
        ..Default::default()
    }
}

/// Open every shard THIS instance owns so its billing outbox becomes
/// drainable (round-21 blocker 4): the drainer must not depend on
/// customer traffic to rediscover dirty usage after a crash or an
/// ownership move. Bounded by the fleet's shard count.
/// Prefixes the SWEEP (or the tombstone walk) opened solely for
/// telemetry-debt discovery. Customer-opened engines never enter this
/// set and are never closed here.
/// R29 test-isolation fix: scheduler bookkeeping lives on the
/// AppState, not in process statics — parallel DST rigs each hold
/// their own budgeted residents, and a process-global gauge summed
/// them into false bound violations.
#[derive(Default)]
pub(crate) struct SweepSched {
    /// prefix -> custody value for engines this scheduler holds.
    // mt-lint: allow(name-keyed-map): shard prefix (sweep custody), not stream identity
    pub(super) opened: std::sync::Mutex<std::collections::HashMap<String, u64>>,
    /// prefix -> sweeps spent resident (quantum accounting).
    // mt-lint: allow(name-keyed-map): shard prefix (sweep quantum accounting)
    pub(super) cycles: std::sync::Mutex<std::collections::HashMap<String, usize>>,
    /// Peak concurrently scheduler-held engines (per state).
    pub(super) peak: std::sync::atomic::AtomicUsize,
    /// Sweep cycle counter (rotation).
    pub(super) cycle: std::sync::atomic::AtomicUsize,
    /// R30: tombstone-walk continuation — the registry page token to
    /// RESUME from next sweep. Set when the walk stops on a budget
    /// deferral (resume at the deferred descriptor's page), cleared on
    /// exhaustion (wrap to the beginning). Without it every sweep
    /// restarted at the first descriptor, and two early routes with
    /// persistent debt could starve every later terminal stream's
    /// billing closure indefinitely. In-memory: a restart resumes from
    /// the beginning, which costs one extra circle, never correctness
    /// (the walk is idempotent).
    pub(super) walk_cursor: std::sync::Mutex<Option<String>>,
}

/// Sweep-resident engine count (ops gauge): how many engines exist
/// ONLY because debt discovery opened them.
pub(crate) fn sweep_resident_engines(state: &std::sync::Arc<crate::http::AppState>) -> u64 {
    state.billing.sweep_resident_engines() as u64
}

/// Engines whose custody the scheduler currently holds, DERIVED from
/// the serving map (no counter to maintain or leak).
pub(crate) fn scheduler_held(state: &std::sync::Arc<crate::http::AppState>) -> usize {
    state
        .shards
        .engines()
        .iter()
        .filter(|e| e.sweep_custody.held())
        .count()
}

/// OOM review item 6: discovery must not mean PERMANENT residency. A
/// 16-shard topology swept at boot kept 16 full engines (memtables,
/// absorbers, history partitions) resident on a nominally idle
/// instance. Engines this sweep opens are MARKED; once their billing
/// debt is drained (no dirty rows, no month finals) a later pass
/// deliberately closes them again — the same remove+begin_close dance
/// the ownership-yield path uses. Debt probes fail toward KEEPING the
/// engine (discovery must not lose to a transient scan fault), and a
/// customer engine that raced into the mark window costs one benign
/// re-open on its next request.
pub(crate) async fn sweep_owned_outboxes(state: &std::sync::Arc<crate::http::AppState>) {
    read_handoff::import(state).await;
    let budget = sweep_resident_budget(&state.config.billing);
    let cycle = state.billing.next_sweep_cycle();

    // Phase 1 — audit the scheduler's existing residents. An engine we
    // opened on an earlier cycle is ours to close ONLY while the
    // customer has not adopted it: any external_touches movement since
    // our baseline revokes the scheduler's custody (the engine then
    // belongs to normal traffic + the ownership-yield path). Debt-free
    // residents close; indebted residents occupy budget slots in
    // rotation order.
    let mut retained = 0usize;
    // Shards evicted THIS sweep (quantum expiry / over budget) are
    // skipped by discovery below: without the cooldown the rotation
    // can re-admit a just-evicted resident ahead of shards that have
    // never had a turn (fairness hole found by the rotation gate).
    let mut evicted_now: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut marked: Vec<String> = state.billing.sweep_custody_prefixes();
    marked.sort();
    let n = marked.len();
    if n > 0 {
        marked.rotate_left(cycle % n);
    }
    for prefix in marked {
        if state.ownership.foreign_owner(&prefix).is_some() {
            unmark(state, &prefix);
            continue;
        }
        let Some(engine) = state.shards.open(&prefix) else {
            unmark(state, &prefix);
            continue;
        };
        if !custody_intact(state, &prefix, &engine) {
            // Customer traffic adopted it: no longer scheduler-owned.
            unmark(state, &prefix);
            continue;
        }
        let debt = probe_debt(state.billing.usage_acks(), &engine).await;
        let cycles = state.billing.note_sweep_cycle(&prefix);
        if debt.any() && retained < budget && cycles <= residence_quantum(&state.config.billing) {
            retained += 1;
            continue;
        }
        if debt.any() {
            evicted_now.insert(prefix.clone());
            tracing::info!(
                unabsorbed_frame_bytes = debt.maintenance,
                billing = debt.billing,
                "sweep closes {prefix} over residency budget {budget}; \
                 debt is durable and rotation returns to it"
            );
        }
        close_scheduler_engine(state, &prefix);
    }

    // Phase 2 — bounded discovery, STRICTLY one open at a time and only
    // while budget headroom remains. The R27-2 version opened every
    // owned shard to look for debt and only then closed the surplus —
    // reproducing exactly the cross-DB residency overlap the bound
    // exists to prevent (R28 review). Peak scheduler-held engines is
    // now retained + the single probe in flight, which never exceeds
    // the budget because discovery stops at the budget line.
    let discovery_cap: usize = state.config.billing.sweep_discovery_max;
    let mut discovered = 0usize;
    let mut owned: Vec<String> = state.shards.prefixes().to_vec();
    let n = owned.len();
    if n > 0 {
        owned.rotate_left(cycle % n);
    }
    for prefix in owned {
        if retained >= budget || discovered >= discovery_cap {
            break;
        }
        if evicted_now.contains(&prefix) {
            continue;
        }
        if state.ownership.foreign_owner(&prefix).is_some() {
            unmark(state, &prefix);
            continue;
        }
        if state.shards.is_open(&prefix) {
            // Already resident (customer traffic or an earlier mark):
            // the normal drain covers it; phase 1 audits marks.
            continue;
        }
        match state
            .shards
            .open_or_wait(&prefix, std::time::Duration::from_secs(20))
            .await
        {
            crate::sharddir::OpenOutcome::Ready(_) => {}
            _ => {
                tracing::debug!("sweep discovery could not open {prefix} (moving/contended)");
                continue;
            }
        }
        discovered += 1;
        let Some(engine) = state.shards.open(&prefix) else {
            continue;
        };
        if !mark(state, &prefix, &engine) {
            // Custody declined: a customer resolved this engine already
            // (possibly by coalescing into the open we just started).
            // It is theirs; the normal drain covers any debt.
            continue;
        }
        // Custody is installed before the first awaited probe. Cancellation
        // leaves a tracked resident for the next sweep or runtime shutdown.
        let debt = probe_debt(state.billing.usage_acks(), &engine).await;
        if debt.any() {
            tracing::info!(
                unabsorbed_frame_bytes = debt.maintenance,
                billing = debt.billing,
                "sweep retains {prefix} (debt; drain runs while resident)"
            );
            retained += 1;
        } else {
            close_scheduler_engine(state, &prefix);
        }
    }

    // Both budget their own opens (walk_engine_budgeted) and defer past it.
    tombstone_walk(state).await;
    replaced::settle_replaced(state).await;
}

/// One residency budget for EVERY debt class the scheduler can retain
/// an engine for — billing rows, month finals, maintenance backlog
/// (R28 review: an unconditional billing-debt
/// retention let a `_usage` outage keep every owned shard resident,
/// bypassing the bound entirely). Validated at startup: zero would
/// silently starve all cold-debt drain, so it is rejected there.
pub(crate) fn sweep_resident_budget(cfg: &crate::config::BillingConfig) -> usize {
    cfg.sweep_maint_resident.max(1)
}

#[derive(Debug, Clone, Copy)]
struct Debt {
    billing: bool,
    maintenance: u64,
    queues: bool,
    purges: bool,
}

impl Debt {
    fn any(&self) -> bool {
        self.billing || self.maintenance > 0 || self.queues || self.purges
    }
}

/// Probe failures count as debt: discovery must not lose to a
/// transient scan fault.
async fn probe_debt(
    acks: &crate::shard::project_usage::UsageAcks,
    engine: &std::sync::Arc<crate::shard::ShardEngine>,
) -> Debt {
    let acked = acks.through(engine.home());
    let billing = engine.owes_usage(acked).await.unwrap_or(true);
    let queues = has_queue_roster_work(&engine.db).await.unwrap_or(true);
    let now_ms = crate::shard::now_ms().max(0).unsigned_abs();
    let purges = engine.owes_purge(now_ms).await.unwrap_or(true);
    Debt {
        billing,
        maintenance: engine.maintenance_snapshot().unabsorbed_frame_bytes,
        queues,
        purges,
    }
}

async fn has_queue_roster_work(db: &slatedb::Db) -> Result<bool, slatedb::Error> {
    let opts = crate::native_queue::scan_options();
    let prefix = crate::native_queue::keys::roster_prefix();
    let mut iter = db.scan_prefix_with_options(prefix, .., &opts).await?;
    Ok(iter.next().await?.is_some())
}

/// R29: ONE process-wide adoption sequence, so custody values stay unique
/// across engines and across incarnations of one prefix: a custody record
/// left by a retired engine never matches its successor's custody. The
/// handshake itself is `SweepCustody`.
static ADOPTION_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Called from every EXTERNAL engine resolution (http engine_for fast
/// path and its gate Ready path). Held-count is DERIVED from custody
/// flags in the serving map, so revocation is just the swap.
pub(crate) fn stamp_external(engine: &std::sync::Arc<crate::shard::ShardEngine>) {
    let seq = ADOPTION_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    engine.sweep_custody.stamp_external(seq);
}

/// Install scheduler custody. Returns the custody value on success;
/// None means the engine has external history (or gained it during
/// the install race) and the scheduler must treat it as
/// customer-resident.
fn install_custody(engine: &std::sync::Arc<crate::shard::ShardEngine>) -> Option<u64> {
    let seq = ADOPTION_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    engine.sweep_custody.install(seq).then_some(seq)
}

fn residence_quantum(cfg: &crate::config::BillingConfig) -> usize {
    cfg.sweep_resident_quantum.max(1)
}

/// Take scheduler custody of an engine and register it for rotation.
/// False = external history; the engine belongs to customer traffic.
fn mark(
    state: &std::sync::Arc<crate::http::AppState>,
    prefix: &str,
    engine: &std::sync::Arc<crate::shard::ShardEngine>,
) -> bool {
    match install_custody(engine) {
        Some(seq) => {
            // `scheduler_held` derives from the engines' custody stamps
            // (already installed above), so the peak is exact here.
            state
                .billing
                .claim_sweep_custody(prefix, seq, scheduler_held(state));
            true
        }
        None => false,
    }
}

fn unmark(state: &std::sync::Arc<crate::http::AppState>, prefix: &str) {
    state.billing.release_sweep_custody(prefix);
}

/// Still under the custody value we installed? Anything else —
/// revoked by an external stamp, or no record — means adopted.
fn custody_intact(
    state: &std::sync::Arc<crate::http::AppState>,
    prefix: &str,
    engine: &std::sync::Arc<crate::shard::ShardEngine>,
) -> bool {
    state
        .billing
        .sweep_custody_seq(prefix)
        .is_some_and(|seq| engine.sweep_custody.holds(seq))
}

/// Peak concurrently scheduler-held engines, for the DST bound gate.
pub(crate) fn sweep_open_peak(state: &std::sync::Arc<crate::http::AppState>) -> usize {
    state.billing.sweep_peak()
}
#[cfg(test)]
pub(crate) fn sweep_open_peak_reset(state: &std::sync::Arc<crate::http::AppState>) {
    state.billing.reset_sweep_peak();
}
/// Close an engine the scheduler owns. Removal from the map happens
/// FIRST (no new engine_for resolution can hand it out), then the
/// touch counter is re-checked: engine_for increments it INSIDE the
/// map read guard, so any resolution that predates our write lock is
/// visible here — an adopted engine is reinstated instead of closed.
/// The residual is a request that resolved before the MARK-time
/// baseline and is still in flight a whole sweep cycle later; that
/// window is the ownership-move window, which clients already survive
/// by replay contract.
fn close_scheduler_engine(state: &std::sync::Arc<crate::http::AppState>, prefix: &str) {
    let Some(seq) = state.billing.sweep_custody_seq(prefix) else {
        return;
    };
    // R30: ONE write guard held through remove -> custody CAS ->
    // possible reinsertion. The previous version released the guard
    // between removal and the CAS, so a request arriving in that gap
    // observed an empty slot and could start a SECOND open while the
    // first engine was about to be reinstated — a replacement engine,
    // spurious fencing, and avoidable in-flight failures. With the
    // guard held, external resolution (which stamps under the READ
    // guard) is strictly ordered against this decision: whatever
    // stamped before we acquired the write lock is visible to the
    // CAS, and nothing can resolve or re-open the prefix until the
    // slot's fate is settled. Only begin_close() runs after release.
    // PR 6-A: the directory holds that one guard through remove ->
    // decide -> reinstate; the custody CAS is the decision.
    // PR 6.1.1-B: ONE retirement — the custody CAS is the decision, and
    // the directory removes, arms the holdoff and closes as one step.
    match state.shards.retire(
        prefix,
        crate::shard_directory::RetirementReason::SweepEviction,
        |engine, _incarnation| engine.sweep_custody.revoke_if(seq),
    ) {
        crate::shard_directory::RetireOutcome::Retired(_) => {
            unmark(state, prefix);
            tracing::info!("sweep closed shard {prefix}");
        }
        // Adopted (reinstated under the same guard), or already gone.
        crate::shard_directory::RetireOutcome::Kept
        | crate::shard_directory::RetireOutcome::Absent => unmark(state, prefix),
    }
}

/// After the walk finishes with a scheduler-opened engine: keep it as
/// a budgeted resident if it carries debt, close it otherwise.
async fn walk_settle(state: &std::sync::Arc<crate::http::AppState>, prefix: &str) {
    let Some(engine) = state.shards.open(prefix) else {
        unmark(state, prefix);
        return;
    };
    if !custody_intact(state, prefix, &engine) {
        unmark(state, prefix);
        return;
    }
    if !probe_debt(state.billing.usage_acks(), &engine).await.any() {
        close_scheduler_engine(state, prefix);
    }
    // Indebted: stays marked; phase 1 rotates it like any resident.
}

/// Descriptors skipped this sweep because the budget was full; the
/// next sweep's walk retries them (ops gauge).
pub(crate) static WALK_DEFERRED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// The tombstone walk: what ends the stored bytes of an incarnation whose
/// delete lost its purge request (a crash between the registry tombstone and
/// the request, an ownership move mid-delete) or that expired. Page the
/// registry RAW and CELL-WIDE — every project's tombstones and expirations,
/// not one tenant's — and for every terminal descriptor ask each segment this
/// instance owns to purge it, against the PERSISTED logical time. Idempotent:
/// a segment already asked keeps its first instant.
///
/// A recreation replaces the terminal descriptor this walk needs; it
/// records a closure debt first, which `replaced::settle_replaced`
/// settles after this walk.
pub(crate) async fn tombstone_walk(state: &std::sync::Arc<crate::http::AppState>) {
    if state.billing.usage_key().is_none() {
        return;
    }
    let after: Option<String> = state.billing.sweep_walk_cursor();
    let page = match state
        .registry
        .reconciliation_page(after.as_deref(), 256)
        .await
    {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!("tombstone walk paused (registry list): {e}");
            return;
        }
    };
    for d in &page.streams {
        // Dead for good: a tombstone, or an expiry old enough for the walk to
        // make it one (`walk::purge_if_dead`). Nothing else opens a shard.
        let now = crate::shard::now_ms();
        if !d.deleted && !crate::application::creation::expired_for_tombstone(d, now) {
            continue;
        }
        // Foreign routes are skipped — every instance walks the same
        // registry and purges what IT owns. A deferred segment STOPS
        // the walk, which resumes AT THIS PAGE next sweep (R30).
        if walk::walk_lineage(state, d).await == walk::Pass::Stop {
            state.billing.set_sweep_walk_cursor(after.clone());
            return;
        }
    }
    if page.exhausted || page.next_after.is_none() {
        // Full circle from wherever we started: wrap.
        state.billing.set_sweep_walk_cursor(None);
        return;
    }
    // One provider page is the pass budget. Only completed pages advance;
    // cancellation or a deferred segment replays the current page.
    state.billing.set_sweep_walk_cursor(page.next_after);
}

// ---------------------------------------------------------------------
// Fleet-safe system-stream client (round-21 blocker 5)
// ---------------------------------------------------------------------

/// Read a bounded 256 KiB page of a reserved system stream from ANY fleet member:
/// `read_inner` reads locally or takes the incarnation-bound peer read hop
/// (`allow_remote: true`, `internal: true`, unmetered). Returns (json body, next cursor).
// mt-lint: allow(name-param-shared-core): system ledger under the system project; names are crate constants, never customer input
pub(crate) async fn system_read(
    state: &std::sync::Arc<crate::http::AppState>,
    stream: &str,
    key: &str,
    offset: Option<String>,
) -> Result<Option<(bytes::Bytes, String)>, String> {
    use axum::http::{HeaderMap, HeaderValue};
    let mut hdrs = HeaderMap::new();
    hdrs.insert(
        "stream-encryption-key",
        HeaderValue::from_str(key).map_err(|_| "bad system key".to_string())?,
    );
    let params = crate::http::ReadParams {
        offset,
        internal: true,
        max_bytes: Some(256 << 10),
        ..Default::default()
    };
    let resp = crate::http::read_inner(
        state.clone(),
        // mt-lint: allow(stream-ref-construction): system ledger under the system project; names are crate constants
        crate::tenant::system_project().stream_ref(stream),
        params,
        hdrs,
        false,
        true,
        crate::http::SseSurface::Raw,
    )
    .await;
    if resp.status() == axum::http::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if resp.status().is_success() {
        let next = page_position(stream, resp.headers())?;
        let body = axum::body::to_bytes(resp.into_body(), 64 << 20)
            .await
            .map_err(|e| e.to_string())?;
        return Ok(Some((body, next)));
    }
    Err(format!("system read {stream}: {}", resp.status()))
}

/// A page IS its position: the offset the rollup commits with the rows.
/// A success without one would be checkpointed as "" and replayed from
/// the start of the ledger, so it is refused here, never defaulted.
fn page_position(ledger: &str, headers: &axum::http::HeaderMap) -> Result<String, String> {
    headers
        .get("stream-next-offset")
        .and_then(|v| v.to_str().ok())
        .filter(|next| !next.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("system read {ledger}: page without stream-next-offset"))
}
