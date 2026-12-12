//! Usage rollup (docs/OBSERVABILITY-BILLING.md §9): ONE partitioned
//! SlateDB materialization of the `_usage` ledger. Dashboard lookups
//! are point reads; the ledger is never scanned to answer a customer.
//!
//! Processing contract (§9.3): each ledger page becomes ONE WriteBatch
//! covering source-dedupe state, segment state, month/name/project
//! rows, and the consumed cursor — durable before the cursor advances,
//! so a crash replays the page and every apply is idempotent:
//!   - read batches dedupe by (source boot, seq);
//!   - segment snapshots dedupe by usage_version, and month/aggregate
//!     rows absorb them as DELTAS against the previously applied
//!     absolute values (never added twice);
//!   - corrections append to an explicit list; finalized months are
//!     never silently rewritten (§9.5).

use crate::billing::{UsageCorrection, UsageEnvelope, month_start_ms, next_month, parse_month};
mod allocation;
mod close;
mod page;
mod readiness;
mod reconciliation;
mod storage;
mod stored_index;
mod totals;

use serde::{Deserialize, Serialize};
use slatedb::{Db, WriteBatch};
use std::sync::Arc;

// v3 (layout 8, edge #253): every key names its container and no account;
// a container id is unique across cells, minted by the control plane, and
// Console maps it to its project and workspace. A fresh namespace in
// layout 8's single reset.
pub(crate) const ROLLUP_PATH: &str = "telemetry/usage-rollup/v3/p0";

// ---------------------------------------------------------------------
// Keyspace (§9.2)
// ---------------------------------------------------------------------

fn k_source(boot: &str) -> Vec<u8> {
    format!("source/{boot}").into_bytes()
}
fn k_segment(container: &str, stream_id: &str, seg: u32) -> Vec<u8> {
    format!("segment/{container}/{stream_id}/{seg}").into_bytes()
}
fn k_month(month: &str, container: &str, stream_id: &str) -> Vec<u8> {
    format!("month/{month}/{container}/{stream_id}").into_bytes()
}
fn k_month_prefix(month: &str) -> Vec<u8> {
    format!("month/{month}/").into_bytes()
}
// mt-lint: allow(name-param-shared-core): rollup row-key builder; the container is an explicit sibling parameter
fn k_name(month: &str, container: &str, name: &str) -> Vec<u8> {
    // Bare (non-tenant-qualified) hash is safe here: the key path already
    // embeds the container, so equal names in different containers land in
    // disjoint rows. The hash only canonicalizes the name segment.
    format!(
        "name/{month}/{container}/{}",
        crate::crypto::hex(&crate::crypto::stream_hash(name))
    )
    .into_bytes()
}
fn k_container(month: &str, container: &str) -> Vec<u8> {
    format!("container/{month}/{container}").into_bytes()
}
const K_CURSOR: &[u8] = b"meta/usage-cursor";
const K_OLDEST_UNCLOSED: &[u8] = b"meta/oldest-unclosed-month";

// ---------------------------------------------------------------------
// Row types
// ---------------------------------------------------------------------

/// Latest absolute state per segment: the dedupe floor for snapshots
/// and the source of storage extrapolation for provisional months.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct SegmentState {
    #[serde(default)]
    pub usage_version: u64,
    #[serde(default)]
    pub owned_frame_bytes_current: u64,
    #[serde(default)]
    pub storage_accounted_through_ms: i64,
    #[serde(default)]
    pub stream_name: String,
}

/// Per-segment contribution recorded inside a month row: the ABSOLUTE
/// per-(segment, month) values last applied, so an updated snapshot
/// applies as a delta and a replayed one applies as zero.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct SegMonth {
    #[serde(default)]
    pub usage_version: u64,
    #[serde(default)]
    pub ingest_bytes: u64,
    #[serde(default)]
    pub ingest_records: u64,
    /// u128 as string.
    #[serde(default)]
    pub storage_byte_ms: String,
    #[serde(default)]
    pub gauge_bytes: u64,
    #[serde(default)]
    pub accounted_through_ms: i64,
    /// True once a month-final snapshot landed — extrapolation stops.
    #[serde(default)]
    pub final_seen: bool,
}

/// One (month, project, stream incarnation): the invoice row.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct MonthRow {
    #[serde(default)]
    pub stream_name: String,
    /// Absolute per-segment ingest/storage state for delta application.
    #[serde(default)]
    pub segments: std::collections::HashMap<u32, SegMonth>,
    // Read-side accumulators (deltas, added once per deduped batch).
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
    #[serde(default)]
    pub finalized_at_ms: Option<i64>,
    /// Totals FROZEN at finalization (§9.5 / round-21 blocker 8): the
    /// invoice base. Late data appends to `corrections`; it never
    /// mutates these.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen: Option<FrozenTotals>,
    #[serde(default)]
    pub corrections: Vec<UsageCorrection>,
    /// Materialized sums over `corrections` (round-22 item 8).
    #[serde(default)]
    pub corr: CorrTotals,
    #[serde(default)]
    pub updated_ms: i64,
}

/// Materialized correction sums (round-22 item 8): effective totals
/// = base + these, served by the usage API without walking the
/// corrections list. Kept on month rows AND on name/project
/// aggregates so aggregate answers stay invoice-consistent.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub(crate) struct CorrTotals {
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
    #[serde(default)]
    pub count: u32,
}

impl CorrTotals {
    pub(crate) fn absorb(&mut self, c: &UsageCorrection) {
        self.ingest_payload_bytes_delta += c.ingest_payload_bytes_delta;
        self.ingest_records_delta += c.ingest_records_delta;
        self.read_payload_bytes_delta += c.read_payload_bytes_delta;
        self.read_records_delta += c.read_records_delta;
        self.read_operations_delta += c.read_operations_delta;
        self.queue_operations_delta += c.queue_operations_delta;
        self.append_requests_delta += c.append_requests_delta;
        let cur: i128 = self.storage_byte_ms_delta.parse().unwrap_or(0);
        let d: i128 = c.storage_byte_ms_delta.parse().unwrap_or(0);
        self.storage_byte_ms_delta = (cur + d).to_string();
        self.count += 1;
    }
}

/// base + signed delta, floored at zero (a correction can subtract).
pub(crate) fn eff_u64(base: u64, delta: i64) -> u64 {
    if delta >= 0 {
        base.saturating_add(delta.unsigned_abs())
    } else {
        base.saturating_sub(delta.unsigned_abs())
    }
}

pub(crate) fn eff_u128(base: u128, delta_str: &str) -> u128 {
    let d: i128 = delta_str.parse().unwrap_or(0);
    if d >= 0 {
        base.saturating_add(d.unsigned_abs())
    } else {
        base.saturating_sub(d.unsigned_abs())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct FrozenTotals {
    #[serde(default)]
    pub ingest_bytes: u64,
    #[serde(default)]
    pub ingest_records: u64,
    #[serde(default)]
    pub storage_byte_ms: String,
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

impl MonthRow {
    pub(crate) fn ingest_bytes(&self) -> u64 {
        self.segments.values().map(|s| s.ingest_bytes).sum()
    }
    pub(crate) fn ingest_records(&self) -> u64 {
        self.segments.values().map(|s| s.ingest_records).sum()
    }
    pub(crate) fn storage_byte_ms(&self) -> u128 {
        self.segments
            .values()
            .map(|s| s.storage_byte_ms.parse::<u128>().unwrap_or(0))
            .sum()
    }
    /// Provisional storage byte-time: the recorded integral plus each
    /// non-final segment gauge extrapolated to `now`, clamped to the
    /// month's end (§9.4).
    pub(crate) fn storage_byte_ms_provisional(&self, month: &str, now_ms: i64) -> u128 {
        let end = parse_month(month)
            .map(|(y, m)| {
                let (ny, nm) = next_month(y, m);
                month_start_ms(ny, nm)
            })
            .unwrap_or(i64::MAX);
        let upto = now_ms.min(end);
        self.segments
            .values()
            .map(|s| {
                let base = s.storage_byte_ms.parse::<u128>().unwrap_or(0);
                if s.final_seen || s.accounted_through_ms >= upto {
                    base
                } else {
                    base + storage::byte_ms(s.gauge_bytes, s.accounted_through_ms, upto)
                }
            })
            .sum()
    }
    pub(crate) fn owned_bytes_now(&self) -> u64 {
        self.segments.values().map(|s| s.gauge_bytes).sum()
    }
}

/// Aggregate across a project's streams for one month (also the shape
/// of the per-name aggregate, which additionally lists incarnations).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct AggRow {
    #[serde(default)]
    pub ingest_bytes: u64,
    #[serde(default)]
    pub ingest_records: u64,
    /// i128-safe accumulator as string (deltas are signed only via
    /// corrections; stored non-negative).
    #[serde(default)]
    pub storage_byte_ms: String,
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
    /// Name rows: the incarnations that contributed this month.
    #[serde(default)]
    pub incarnations: Vec<String>,
    /// Correction sums carried at the aggregate level too (round-22
    /// item 8): project/name answers include late-data effects.
    #[serde(default)]
    pub corr: CorrTotals,
}

impl AggRow {
    fn add_storage(&mut self, delta: u128) {
        let cur: u128 = self.storage_byte_ms.parse().unwrap_or(0);
        self.storage_byte_ms = (cur + delta).to_string();
    }
}

/// The widest month span one rollup page walks: carried storage spans
/// (`page::carried_months`) and read-batch spans (`month_spans`) fail past
/// it. The month close's own loop bound in `close.rs` is the same figure
/// and stays its own literal.
const MONTH_CLOSE_CAP: usize = 600;

/// Every (month, duration-ms) span of [from, to): walks each UTC month
/// boundary the interval crosses. Fails when the month math does not
/// advance, which no instant reaches with correct math, and past
/// `MONTH_CLOSE_CAP` spans.
fn month_spans(from_ms: i64, to_ms: i64) -> anyhow::Result<Vec<(String, i64)>> {
    let to = to_ms.max(from_ms + 1);
    let mut out = Vec::new();
    let mut cur = from_ms;
    while cur < to {
        let (y, m) = crate::billing::utc_year_month(cur);
        let (ny, nm) = next_month(y, m);
        let boundary = month_start_ms(ny, nm).min(to);
        anyhow::ensure!(
            boundary > cur,
            "month math did not advance past {cur}: next boundary {boundary}"
        );
        anyhow::ensure!(
            out.len() < MONTH_CLOSE_CAP,
            "read batch spans more than {MONTH_CLOSE_CAP} months"
        );
        out.push((crate::billing::month_str(y, m), boundary - cur));
        cur = boundary;
    }
    Ok(out)
}

/// The invoice-reconciliation verdict for one month (Stage 7): counts
/// walked and every disagreement, empty = the books balance.
#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct ReconcileReport {
    pub month: String,
    pub stream_rows: usize,
    pub projects: usize,
    pub mismatches: Vec<String>,
    pub ok: bool,
}

// ---------------------------------------------------------------------
// The rollup database
// ---------------------------------------------------------------------

/// PR 6.1-C: the rollup instance's DATABASE, installed once at startup
/// on the instance that runs the consumer (`ROLLUP=1`) and read by the
/// usage-lookup and operator surfaces. It is a store, not a decision:
/// the honest owner is a named install-once slot, not a getter on a
/// "billing service" that would then own nothing about it.
#[derive(Clone, Default)]
pub(crate) struct RollupSlot {
    inner: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<UsageRollup>>>,
}

impl RollupSlot {
    /// Install the database. `Err` means another install won: this
    /// instance already has one.
    pub(crate) fn install(
        &self,
        rollup: std::sync::Arc<UsageRollup>,
    ) -> Result<(), std::sync::Arc<UsageRollup>> {
        self.inner.set(rollup)
    }

    /// The database, if this instance is a rollup consumer.
    pub(crate) fn get(&self) -> Option<&std::sync::Arc<UsageRollup>> {
        self.inner.get()
    }

    /// Whether this instance runs the rollup consumer.
    pub(crate) fn installed(&self) -> bool {
        self.inner.get().is_some()
    }

    /// Publish the database's stored figures into admission's `table`,
    /// then install it, so admission holds the figures before the slot
    /// reads as installed. Another install winning is logged, not an error.
    pub(crate) async fn install_published(
        &self,
        rollup: UsageRollup,
        table: &crate::quota::stored::StoredTable,
    ) -> anyhow::Result<()> {
        rollup.publish_stored_into(table).await?;
        if self.install(Arc::new(rollup)).is_err() {
            tracing::warn!("usage rollup already installed; keeping the first");
        }
        Ok(())
    }
}

pub(crate) struct UsageRollup {
    pub db: Arc<Db>,
    close_rows_visited: std::sync::atomic::AtomicU64,
    /// The rollup database's metrics, its reads attributed by call site.
    metrics: Arc<crate::spill::metrics::ShardLogMetrics>,
}

/// Bytes a telemetry scan reads per GET once it misses: 64 of the
/// telemetry DBs' 4 KiB blocks.
const TELEMETRY_READ_AHEAD: usize = 256 << 10;

/// The scans of the telemetry databases (this rollup's and the read
/// spool's). SlateDB's default scan neither caches the blocks it reads nor
/// reads ahead, and the default cache policy caches compaction output's
/// index and filters only, so every drain round and outbox scan re-read
/// every sorted-run block under its prefix, one GET per block (S-GAP step
/// 1: half of S's Class B at 200 tenants). A scan caches what it reads,
/// in the telemetry cache, and reads 256 KiB a GET.
pub(crate) fn telemetry_scan() -> slatedb::config::ScanOptions {
    slatedb::config::ScanOptions {
        cache_blocks: true,
        read_ahead_bytes: TELEMETRY_READ_AHEAD,
        ..slatedb::config::ScanOptions::default()
    }
}

/// SlateDB scan_prefix subranges are SUFFIX-relative. Exclude the exact
/// persisted cursor and let SlateDB enforce the prefix's upper bound.
type CloseScanRange = (std::ops::Bound<Vec<u8>>, std::ops::Bound<Vec<u8>>);

fn close_scan_range(prefix: &[u8], after: Option<&[u8]>) -> anyhow::Result<CloseScanRange> {
    use std::ops::Bound;
    let lower = match after {
        None => Bound::Unbounded,
        Some(cursor) => Bound::Excluded(
            cursor
                .strip_prefix(prefix)
                .ok_or_else(|| anyhow::anyhow!("month-close cursor outside expected prefix"))?
                .to_vec(),
        ),
    };
    Ok((lower, Bound::Unbounded))
}

/// Missing rows alone initialize state; corrupt/unavailable rows block progress.
async fn get_json<T: for<'a> Deserialize<'a> + Default>(db: &Db, key: &[u8]) -> anyhow::Result<T> {
    Ok(read_json(db, key).await?.unwrap_or_default())
}

async fn read_bytes(db: &Db, key: &[u8]) -> anyhow::Result<Option<bytes::Bytes>> {
    #[cfg(test)]
    if read_faults()
        .lock()
        .unwrap()
        .remove(&(db as *const Db as usize, key.to_vec()))
    {
        anyhow::bail!("injected rollup repository read failure");
    }
    Ok(db.get(key).await?)
}

/// Checkpoints are opaque offset tokens. One that is not UTF-8 is a
/// corrupt checkpoint, never "no checkpoint yet".
async fn read_text(db: &Db, key: &[u8]) -> anyhow::Result<Option<String>> {
    read_bytes(db, key)
        .await?
        .map(|v| String::from_utf8(v.to_vec()).map_err(Into::into))
        .transpose()
}

async fn read_json<T: for<'a> Deserialize<'a>>(db: &Db, key: &[u8]) -> anyhow::Result<Option<T>> {
    read_bytes(db, key)
        .await?
        .map(|raw| decode_json(&raw))
        .transpose()
}

fn decode_json<T: for<'a> Deserialize<'a>>(raw: &[u8]) -> anyhow::Result<T> {
    // Persisted decimal fields intentionally accept the historical empty
    // representation of zero. Nonempty malformed values never become zero.
    fn validate_decimal(key: &str, value: &serde_json::Value) -> anyhow::Result<()> {
        if !key.contains("storage_byte_ms") {
            return Ok(());
        }
        let number = value
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("invalid decimal accounting field"))?;
        if number.is_empty() {
            return Ok(());
        }
        if key.ends_with("delta") {
            number.parse::<i128>()?;
        } else {
            number.parse::<u128>()?;
        }
        Ok(())
    }

    fn validate(v: &serde_json::Value) -> anyhow::Result<()> {
        match v {
            serde_json::Value::Object(fields) => {
                for (key, value) in fields {
                    validate_decimal(key, value)?;
                    validate(value)?;
                }
            }
            serde_json::Value::Array(values) => {
                for value in values {
                    validate(value)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    validate(&serde_json::from_slice::<serde_json::Value>(raw)?)?;
    Ok(serde_json::from_slice(raw)?)
}

/// One `artifact-pending/` row as the publisher reads it: (month,
/// container, stream-id, row). A row whose key or body does not
/// decode is logged and gives `None`: it is never published and stays in
/// the outbox for an operator, and the readiness report counts it blocked.
fn pending_artifact_row(key: &[u8], value: &[u8]) -> Option<(String, String, String, MonthRow)> {
    let k = std::str::from_utf8(key).unwrap_or("");
    let parts: Vec<&str> = k.splitn(4, '/').collect();
    let [_, month, container, stream_id] = parts.as_slice() else {
        tracing::error!(
            key = %String::from_utf8_lossy(key),
            error = "the key does not name a month, container and stream",
            "pending monthly artifact stays unpublished"
        );
        return None;
    };
    match serde_json::from_slice::<MonthRow>(value) {
        Ok(row) => Some((
            (*month).to_owned(),
            (*container).to_owned(),
            (*stream_id).to_owned(),
            row,
        )),
        Err(error) => {
            tracing::error!(key = %k, %error, "pending monthly artifact stays unpublished");
            None
        }
    }
}

#[cfg(test)]
type ReadFaults = std::sync::Mutex<std::collections::HashSet<(usize, Vec<u8>)>>;

#[cfg(test)]
pub(crate) fn read_faults() -> &'static ReadFaults {
    static FAULTS: std::sync::OnceLock<ReadFaults> = std::sync::OnceLock::new();
    FAULTS.get_or_init(Default::default)
}

/// Block cache admission policy for `UsageRollup`: admit index, filter, and
/// hot point-read rollup prefix data blocks on both memtable flush and
/// compaction output, while keeping write-once `ops/raw/` archive and outbox
/// receipt blocks out of the shared 16 MiB telemetry cache.
pub(crate) fn rollup_cache_policy() -> slatedb::BlockCachePolicy {
    use slatedb::CacheTarget;
    let targets = [
        CacheTarget::Index,
        CacheTarget::Filters,
        CacheTarget::data::<&[u8], _>(b"container/".as_slice()..b"container0".as_slice()),
        CacheTarget::data::<&[u8], _>(b"meta/".as_slice()..b"meta0".as_slice()),
        CacheTarget::data::<&[u8], _>(b"month/".as_slice()..b"month0".as_slice()),
        CacheTarget::data::<&[u8], _>(b"name/".as_slice()..b"name0".as_slice()),
        CacheTarget::data::<&[u8], _>(b"ops/m1/".as_slice()..b"ops/m10".as_slice()),
        CacheTarget::data::<&[u8], _>(b"segment/".as_slice()..b"segment0".as_slice()),
        CacheTarget::data::<&[u8], _>(b"source/".as_slice()..b"source0".as_slice()),
        // `'-'` (0x2D) < `'/'` (0x2F) < `'0'` (0x30): spans both `stored-seg/` and `stored/`.
        CacheTarget::data::<&[u8], _>(b"stored-seg/".as_slice()..b"stored0".as_slice()),
    ];
    slatedb::BlockCachePolicy::default()
        .with_flush_targets(&targets)
        .with_compaction_output_targets(&targets)
}

impl UsageRollup {
    /// Test-only convenience: independent tests construct independent caches.
    #[cfg(test)]
    pub(crate) async fn open(
        store: Arc<dyn object_store::ObjectStore>,
        prefix: &str,
        cfg: &crate::config::ServerConfig,
    ) -> anyhow::Result<Self> {
        Self::open_with_cache(
            store,
            prefix,
            cfg,
            crate::runtime::TelemetryResources::new(cfg.billing.telemetry_cache_bytes).cache,
        )
        .await
    }

    /// The runtime shares one telemetry cache across spool and rollup DBs.
    pub(crate) async fn open_with_cache(
        store: Arc<dyn object_store::ObjectStore>,
        prefix: &str,
        cfg: &crate::config::ServerConfig,
        cache: Arc<dyn slatedb::db_cache::DbCache>,
    ) -> anyhow::Result<Self> {
        let path = if prefix.is_empty() {
            ROLLUP_PATH.to_string()
        } else {
            format!("{prefix}/{ROLLUP_PATH}")
        };
        let settings =
            crate::billing::telemetry_settings(&cfg.billing, &cfg.engine.compactor_options());
        let metrics = crate::spill::metrics::for_log(&path);
        let recorder = metrics.recorder();
        let db = crate::bootstrap::on_slatedb_rt(async move {
            Db::builder(path.as_str(), store)
                .with_settings(settings)
                .with_block_cache_policy(rollup_cache_policy())
                .with_db_cache(cache, crate::runtime::block_cache::scope_of(path.as_str()))
                .with_metrics_recorder(recorder)
                .build()
                .await
        })
        .await?;
        Ok(UsageRollup {
            db: Arc::new(db),
            close_rows_visited: Default::default(),
            metrics,
        })
    }

    /// Tests: a rollup over an open database, its reads attributed to one
    /// test path.
    #[cfg(test)]
    pub(crate) fn over(db: Arc<Db>) -> Self {
        Self {
            db,
            close_rows_visited: Default::default(),
            metrics: crate::spill::metrics::for_log("tests/usage-rollup"),
        }
    }

    /// Attribute this database's reads until the guard drops to `site`
    /// (S-gap step 0: telemetry SST GETs per call site).
    pub(crate) fn call_site(&self, site: &'static str) -> crate::spill::metrics::CallSite {
        self.metrics.call_site(site)
    }

    pub(crate) async fn cursor(&self) -> anyhow::Result<Option<String>> {
        let _site = self.call_site("rollup_step");
        read_text(&self.db, K_CURSOR).await
    }

    /// Apply one ledger page and its cursor in one durable transaction.
    /// Answers the stored figures the page moved, for the caller to publish
    /// into admission's table once the page is durable (stored-cap B3).
    pub(crate) async fn apply_page(
        &self,
        envelopes: &[UsageEnvelope],
        next_cursor: &str,
    ) -> anyhow::Result<Vec<crate::quota::stored::StoredFigure>> {
        let _site = self.call_site("rollup_step");
        page::apply(&self.db, envelopes, next_cursor).await
    }

    /// L0 posture of the rollup DB (same in-memory manifest probe as
    /// the history partitions and the read spool).
    pub(crate) fn l0_stats(&self) -> (u64, u64, u64, u64) {
        crate::history::history_l0_stats(&self.db)
    }

    // ---- point reads (the customer API) ------------------------------

    pub(crate) async fn month_row(
        &self,
        month: &str,
        container: &str,
        stream_id: &str,
    ) -> anyhow::Result<Option<MonthRow>> {
        read_json(&self.db, &k_month(month, container, stream_id)).await
    }

    // mt-lint: allow(name-param-shared-core): rollup lookup; the container is an explicit sibling parameter
    pub(crate) async fn name_row(
        &self,
        month: &str,
        container: &str,
        name: &str,
    ) -> anyhow::Result<Option<AggRow>> {
        read_json(&self.db, &k_name(month, container, name)).await
    }

    pub(crate) async fn container_row(
        &self,
        month: &str,
        container: &str,
    ) -> anyhow::Result<Option<AggRow>> {
        read_json(&self.db, &k_container(month, container)).await
    }

    /// All persistent segment states for one stream (bounded by its
    /// segment count) — the current-month fallback when no month row
    /// exists yet (round-21 blocker 2).
    pub(crate) async fn stream_segment_states(
        &self,
        container: &str,
        stream_id: &str,
    ) -> anyhow::Result<Vec<SegmentState>> {
        let pfx = format!("segment/{container}/{stream_id}/").into_bytes();
        let mut out = Vec::new();
        let mut iter = self
            .db
            .scan_prefix_with_options(&pfx[..], .., &crate::rollup::telemetry_scan())
            .await?;
        while let Some(kv) = iter.next().await? {
            out.push(decode_json(&kv.value)?);
        }
        Ok(out)
    }

    /// Pending monthly artifacts (blocker 7): (pending key, month,
    /// project, stream-id, row). A row whose key or body does not decode is
    /// never published and never counted as pending, so every scan logs it;
    /// it stays in the outbox for an operator. The scan stops after the
    /// first row at which `max` rows are publishable, the rule the
    /// readiness report's outbox count shares (`artifact_outbox`).
    pub(crate) async fn pending_artifacts(
        &self,
        max: usize,
    ) -> anyhow::Result<Vec<(Vec<u8>, String, String, String, MonthRow)>> {
        let _site = self.call_site("outbox");
        let mut out = Vec::new();
        let mut iter = self
            .db
            .scan_prefix_with_options(
                &b"artifact-pending/"[..],
                ..,
                &crate::rollup::telemetry_scan(),
            )
            .await?;
        while let Some(kv) = iter.next().await? {
            if let Some((month, project, stream_id, row)) = pending_artifact_row(&kv.key, &kv.value)
            {
                out.push((kv.key.to_vec(), month, project, stream_id, row));
            }
            if out.len() >= max {
                break;
            }
        }
        Ok(out)
    }

    /// Phase 2 of publication: the object is verifiably in the store —
    /// retire the pending row and record the done marker.
    pub(crate) async fn mark_artifact_published(
        &self,
        pending_key: &[u8],
        object_path: &str,
    ) -> anyhow::Result<()> {
        let mut wb = WriteBatch::new();
        wb.delete(pending_key);
        let done_key = {
            let mut k = b"artifact-done/".to_vec();
            k.extend_from_slice(&pending_key[b"artifact-pending/".len()..]);
            k
        };
        wb.put(
            done_key,
            serde_json::to_vec(&serde_json::json!({
                "path": object_path,
                "published_ms": crate::billing::billing_now_ms(),
            }))?,
        );
        self.db.write(wb).await?;
        Ok(())
    }

    /// Pending correction artifacts (round-22 item 8): (pending key,
    /// month, container, stream-id, correction id, body).
    pub(crate) async fn pending_correction_artifacts(
        &self,
        max: usize,
    ) -> anyhow::Result<Vec<(Vec<u8>, String, String, String, String, Vec<u8>)>> {
        let _site = self.call_site("outbox");
        let mut out = Vec::new();
        let mut iter = self
            .db
            .scan_prefix_with_options(&b"corr-pending/"[..], .., &crate::rollup::telemetry_scan())
            .await?;
        while let Some(kv) = iter.next().await? {
            let k = std::str::from_utf8(&kv.key).unwrap_or("").to_string();
            let parts: Vec<&str> = k.splitn(5, '/').collect();
            if parts.len() == 5 {
                let cid = serde_json::from_slice::<UsageCorrection>(&kv.value)
                    .map(|c| c.correction_id)
                    .unwrap_or_else(|_| parts[4].to_string());
                out.push((
                    kv.key.to_vec(),
                    parts[1].to_string(),
                    parts[2].to_string(),
                    parts[3].to_string(),
                    cid,
                    kv.value.to_vec(),
                ));
            }
            if out.len() >= max {
                break;
            }
        }
        Ok(out)
    }

    pub(crate) async fn mark_correction_published(
        &self,
        pending_key: &[u8],
        object_path: &str,
    ) -> anyhow::Result<()> {
        let mut wb = WriteBatch::new();
        wb.delete(pending_key);
        let done_key = {
            let mut k = b"corr-done/".to_vec();
            k.extend_from_slice(&pending_key[b"corr-pending/".len()..]);
            k
        };
        wb.put(
            done_key,
            serde_json::to_vec(&serde_json::json!({
                "path": object_path,
                "published_ms": crate::billing::billing_now_ms(),
            }))?,
        );
        self.db.write(wb).await?;
        Ok(())
    }

    // ---- month close (§9.4/§9.5/§9.6) --------------------------------

    /// Physical rows visited by both close phases, including resumed runs.
    #[cfg(test)]
    pub(crate) fn close_rows_visited(&self) -> u64 {
        self.close_rows_visited
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests;

// ---------------------------------------------------------------------
// Operational metrics rollup (§13.1): raw 15 s points + 1-minute
// aggregates in the SAME materialization, with a raw-tier retention
// sweep. Longer tiers (5 m/1 h) are the same mechanism applied again.
// ---------------------------------------------------------------------

pub(crate) const K_OPS_CURSOR: &[u8] = b"meta/ops-cursor";
pub(crate) const OPS_RAW_RETENTION_MS: i64 = 7 * 86_400_000;

fn k_ops_raw(instance: &str, ts_ms: i64) -> Vec<u8> {
    format!("ops/raw/{instance}/{ts_ms:020}").into_bytes()
}
fn k_ops_m1(instance: &str, minute_ms: i64) -> Vec<u8> {
    format!("ops/m1/{instance}/{minute_ms:020}").into_bytes()
}

/// One-minute aggregate: last cumulative counters + max gauges seen.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct OpsM1 {
    #[serde(default)]
    // mt-lint: allow(name-keyed-map): metric name, not stream identity
    pub counters: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    // mt-lint: allow(name-keyed-map): metric name, not stream identity
    pub gauges_max: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    pub samples: u32,
}

impl UsageRollup {
    /// The `_ops_metrics` checkpoint. An unreadable one fails the ops
    /// step; it never reads as the start of the ledger, which would
    /// merge every snapshot into the minute tier again.
    pub(crate) async fn ops_cursor(&self) -> anyhow::Result<Option<String>> {
        let _site = self.call_site("ops_rollup_step");
        read_text(&self.db, K_OPS_CURSOR).await
    }

    /// Ingest one `_ops_metrics` page: raw point + m1 merge + cursor in
    /// one WriteBatch (same §9.3 discipline as usage pages).
    pub(crate) async fn apply_ops_page(
        &self,
        snaps: &[crate::ops::OpsSnapshot],
        next_cursor: &str,
    ) -> anyhow::Result<()> {
        let _site = self.call_site("ops_rollup_step");
        let mut wb = WriteBatch::new();
        let mut m1s: std::collections::HashMap<Vec<u8>, OpsM1> = Default::default();
        for s in snaps {
            wb.put(k_ops_raw(&s.instance, s.ts_ms), serde_json::to_vec(s)?);
            let minute = s.ts_ms - s.ts_ms.rem_euclid(60_000);
            let key = k_ops_m1(&s.instance, minute);
            let mut agg: OpsM1 = match m1s.get(&key) {
                Some(a) => a.clone(),
                None => get_json(&self.db, &key).await?,
            };
            for (k, v) in &s.counters {
                agg.counters.insert(k.clone(), *v); // cumulative: last wins
            }
            for (k, v) in &s.gauges {
                let e = agg.gauges_max.entry(k.clone()).or_insert(0);
                *e = (*e).max(*v);
            }
            agg.samples += 1;
            m1s.insert(key, agg);
        }
        for (k, agg) in &m1s {
            wb.put(k.clone(), serde_json::to_vec(agg)?);
        }
        wb.put(K_OPS_CURSOR, next_cursor.as_bytes());
        self.db.write(wb).await?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn ops_m1(&self, instance: &str, minute_ms: i64) -> Option<OpsM1> {
        self.db
            .get(&k_ops_m1(instance, minute_ms)[..])
            .await
            .ok()
            .flatten()
            .and_then(|v| serde_json::from_slice(&v).ok())
    }

    /// Retention sweep for the raw tier (§13.1): delete points older
    /// than the cutoff, bounded per call.
    pub(crate) async fn sweep_ops_raw(
        &self,
        now_ms: i64,
        max_deletes: usize,
    ) -> anyhow::Result<usize> {
        let _site = self.call_site("gc");
        let cutoff = now_ms - OPS_RAW_RETENTION_MS;
        let mut wb = WriteBatch::new();
        let mut n = 0usize;
        let mut iter = self
            .db
            .scan_prefix_with_options(&b"ops/raw/"[..], .., &crate::rollup::telemetry_scan())
            .await?;
        while let Some(kv) = iter.next().await? {
            if n >= max_deletes {
                break;
            }
            let key = std::str::from_utf8(&kv.key).unwrap_or("");
            let Some(ts) = key.rsplit('/').next().and_then(|t| t.parse::<i64>().ok()) else {
                continue;
            };
            if ts < cutoff {
                wb.delete(&kv.key);
                n += 1;
            }
        }
        if n > 0 {
            self.db.write(wb).await?;
        }
        Ok(n)
    }
}

#[cfg(test)]
mod accounting_failure_tests;

#[cfg(test)]
mod close_seek_tests;

#[cfg(test)]
pub(crate) mod scan_cache_tests;
