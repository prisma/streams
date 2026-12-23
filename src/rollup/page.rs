//! The pending state and durable commit of one usage-ledger page.
//!
//! Every read observes this page's prior updates. Only consuming `commit`
//! publishes rows, correction artifacts, source floors and the cursor together.
//! A failed read or validation drops the entire pending transaction.

use super::{
    AggRow, K_CURSOR, MONTH_CLOSE_CAP, MonthRow, ShardMonth, ShardState, decode_json, get_json,
    k_container, k_month, k_shard, k_source, month_spans, month_start_ms, next_month, parse_month,
    read_bytes, stored_index,
};
use crate::billing::{
    BillingIdentity, ReadBatch, ReadRow, ShardProjectSnapshot, UsageCorrection, UsageEnvelope,
    UsagePayload,
};
use crate::quota::stored::StoredFigure;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use serde::de::DeserializeOwned;
use slatedb::{Db, WriteBatch};
use std::collections::{HashMap, HashSet};

/// Bounded point-read prefetch concurrency for one rollup page: turns hundreds
/// of serial WAN S3 GETs on cold 1M rollup tables into parallel prefetches
/// without mutating commit order or write sets.
const PREFETCH_CONCURRENCY: usize = 32;

/// The only entry point: an application failure cannot reach the consuming commit.
/// Answers the stored figures the page moved (`stored_index`).
pub(super) async fn apply(
    db: &Db,
    envelopes: &[UsageEnvelope],
    next_cursor: &str,
) -> anyhow::Result<Vec<StoredFigure>> {
    let mut page = Page::new(db);
    page.prefetch(envelopes).await?;
    for envelope in envelopes {
        page.apply(envelope).await?;
    }
    page.commit(next_cursor).await
}

struct Page<'a> {
    db: &'a Db,
    prefetched: HashMap<Vec<u8>, Option<Bytes>>,
    // mt-lint: allow(name-keyed-map): source boot identifiers fence ledger batches across projects; these are not stream names
    sources: HashMap<String, u64>,
    months: HashMap<Vec<u8>, MonthRow>,
    shards: HashMap<Vec<u8>, ShardState>,
    aggregates: HashMap<Vec<u8>, AggRow>,
    stored: stored_index::Pending,
    writes: WriteBatch,
    now: i64,
}

impl<'a> Page<'a> {
    fn new(db: &'a Db) -> Self {
        Self {
            db,
            prefetched: HashMap::new(),
            sources: HashMap::new(),
            months: HashMap::new(),
            shards: HashMap::new(),
            aggregates: HashMap::new(),
            stored: stored_index::Pending::default(),
            writes: WriteBatch::new(),
            now: crate::shard::now_ms(),
        }
    }

    async fn prefetch(&mut self, envelopes: &[UsageEnvelope]) -> anyhow::Result<()> {
        let keys = collect_prefetch_keys(envelopes);
        let db = self.db;
        let fetched: Vec<(Vec<u8>, Option<Bytes>)> = stream::iter(keys)
            .map(|key| async move {
                let raw = read_bytes(db, &key).await?;
                Ok::<_, anyhow::Error>((key, raw))
            })
            .buffer_unordered(PREFETCH_CONCURRENCY)
            .try_collect()
            .await?;
        self.prefetched.extend(fetched);
        Ok(())
    }

    async fn load_bytes(&self, key: &[u8]) -> anyhow::Result<Option<Bytes>> {
        match self.prefetched.get(key) {
            Some(raw) => Ok(raw.clone()),
            None => read_bytes(self.db, key).await,
        }
    }

    async fn load_json<T: Default + DeserializeOwned>(&self, key: &[u8]) -> anyhow::Result<T> {
        match self.prefetched.get(key) {
            Some(Some(raw)) => decode_json(raw),
            Some(None) => Ok(T::default()),
            None => get_json(self.db, key).await,
        }
    }

    async fn apply(&mut self, env: &UsageEnvelope) -> anyhow::Result<()> {
        // Validate the same financial decimal encodings at input and storage boundaries.
        decode_json::<UsageEnvelope>(&serde_json::to_vec(env)?)?;
        match &env.payload {
            UsagePayload::ReadBatch(rb) => self.apply_read_batch(rb).await?,
            UsagePayload::ShardProject(snap) => self.apply_snapshot(snap).await?,
            UsagePayload::UsageCorrection(c) => self.apply_correction(env, c).await?,
        }
        Ok(())
    }

    async fn apply_correction(
        &mut self,
        env: &UsageEnvelope,
        c: &UsageCorrection,
    ) -> anyhow::Result<()> {
        let key = k_month(&c.month, &c.identity.container_id);
        let mut row: MonthRow = match self.months.get(&key) {
            Some(row) => row.clone(),
            None => self.load_json(&key).await?,
        };
        // Envelope provenance fills only missing fields; explicit corrections retain theirs.
        let mut c = c.clone();
        if c.correction_id.is_empty() {
            c.correction_id = env.event_id.clone();
        }
        if c.correction_version == 0 {
            c.correction_version = 1;
        }
        if c.source_event_id.is_empty() {
            c.source_event_id = env.event_id.clone();
        }
        if c.created_at_ms == 0 {
            c.created_at_ms = env.emitted_ms;
        }
        self.push_correction(&mut row, c).await?;
        self.months.insert(key, row);
        Ok(())
    }

    async fn commit(mut self, next_cursor: &str) -> anyhow::Result<Vec<StoredFigure>> {
        for (boot, seq) in self.sources {
            self.writes.put(k_source(&boot), seq.to_le_bytes());
        }
        for (key, mut row) in self.months {
            row.updated_ms = self.now;
            self.writes.put(key, serde_json::to_vec(&row)?);
        }
        for (key, row) in self.shards {
            self.writes.put(key, serde_json::to_vec(&row)?);
        }
        for (key, row) in self.aggregates {
            self.writes.put(key, serde_json::to_vec(&row)?);
        }
        let stored = self
            .stored
            .stage(self.db, &self.prefetched, &mut self.writes)
            .await?;
        self.writes.put(K_CURSOR, next_cursor.as_bytes());
        self.db.write(self.writes).await?;
        Ok(stored)
    }

    /// Append ONE correction to a month row: dedupe by correction_id
    /// (a replayed correction applies exactly once), materialize its
    /// sums on the row AND on its container's aggregate (round-22 item 8f), and
    /// stage its immutable artifact when the month is finalized (8e).
    async fn push_correction(
        &mut self,
        mr: &mut MonthRow,
        c: UsageCorrection,
    ) -> anyhow::Result<()> {
        if !c.correction_id.is_empty()
            && mr
                .corrections
                .iter()
                .any(|x| x.correction_id == c.correction_id)
        {
            return Ok(());
        }
        mr.corr.absorb(&c);
        let key = k_container(&c.month, &c.identity.container_id);
        self.aggregate(key).await?.corr.absorb(&c);
        if mr.finalized_at_ms.is_some() {
            let pk = format!(
                "corr-pending/{}/{}/{}",
                c.month,
                c.identity.container_id,
                c.correction_id.replace('/', "~"),
            );
            self.writes.put(pk.into_bytes(), serde_json::to_vec(&c)?);
        }
        mr.corrections.push(c);
        Ok(())
    }

    async fn apply_read_batch(&mut self, rb: &ReadBatch) -> anyhow::Result<()> {
        let boot = rb.source.boot.clone();
        let floor = match self.sources.get(&boot) {
            Some(v) => *v,
            None => self
                .load_bytes(&k_source(&boot))
                .await?
                .map(|v| crate::shard::decode_cursor(&v))
                .transpose()?
                .unwrap_or(u64::MAX),
        };
        if floor != u64::MAX && rb.seq <= floor {
            return Ok(()); // duplicate delivery of an applied batch
        }
        self.sources.insert(boot, rb.seq);
        // Round-22 item 5: EXACT integer allocation across every UTC
        // month boundary the batch intersects. Each dimension of each
        // row is split with integer proportions and the remainder goes
        // to the final span, so sum(allocations) == original for every
        // metered dimension — one byte can never bill twice, and a
        // batch spanning many months (a long outage) covers the
        // intermediate months too.
        let spans = month_spans(rb.from_ms, rb.to_ms)?;
        if spans.len() == 1 {
            for row in &rb.rows {
                self.apply_read_row(rb, row, &spans[0].0).await?;
            }
            return Ok(());
        }
        let durations = spans
            .iter()
            .map(|(_, duration)| u64::try_from(*duration))
            .collect::<Result<Vec<_>, _>>()?;
        // Retain month-first application order: each span sees all rows from
        // earlier spans before applying its own rows.
        let mut by_month = vec![Vec::with_capacity(rb.rows.len()); spans.len()];
        for row in &rb.rows {
            let dimensions = [
                row.read_payload_bytes,
                row.read_records,
                row.read_operations,
                row.queue_operations,
                row.append_requests,
            ];
            let allocations =
                super::allocation::allocate(dimensions, &durations).map_err(anyhow::Error::msg)?;
            for (rows, values) in by_month.iter_mut().zip(allocations) {
                rows.push(values);
            }
        }
        for ((month, _), values) in spans.iter().zip(by_month) {
            for (row, values) in rb.rows.iter().zip(values) {
                // Keep only meter arrays across months, not cloned identities.
                let scaled = ReadRow {
                    identity: row.identity.clone(),
                    read_payload_bytes: values[0],
                    read_records: values[1],
                    read_operations: values[2],
                    queue_operations: values[3],
                    append_requests: values[4],
                };
                self.apply_read_row(rb, &scaled, month).await?;
            }
        }
        Ok(())
    }

    async fn apply_read_row(
        &mut self,
        rb: &ReadBatch,
        row: &ReadRow,
        month: &str,
    ) -> anyhow::Result<()> {
        let mkey = k_month(month, &row.identity.container_id);
        let mut mr: MonthRow = match self.months.get(&mkey) {
            Some(r) => r.clone(),
            None => self.load_json(&mkey).await?,
        };
        if mr.finalized_at_ms.is_some() {
            // Late reads after finalization: explicit correction
            // carrying EVERY read dimension (round-22 item 8),
            // frozen base untouched (round-21 blocker 8).
            let c = UsageCorrection {
                identity: row.identity.clone(),
                month: month.to_string(),
                reason: format!(
                    "late read batch {}#{} after finalization",
                    rb.source.boot, rb.seq
                ),
                correction_id: format!(
                    "corr/read/{}/{}/{}/{}",
                    rb.source.boot, rb.seq, month, row.identity.container_id
                ),
                correction_version: 1,
                source_event_id: format!("read/{}/{}", rb.source.boot, rb.seq),
                created_at_ms: crate::billing::billing_now_ms(),
                ingest_payload_bytes_delta: 0,
                ingest_records_delta: 0,
                read_payload_bytes_delta: row.read_payload_bytes as i64,
                read_records_delta: row.read_records as i64,
                read_operations_delta: row.read_operations as i64,
                queue_operations_delta: row.queue_operations as i64,
                append_requests_delta: row.append_requests as i64,
                storage_byte_ms_delta: "0".into(),
            };
            self.push_correction(&mut mr, c).await?;
            self.months.insert(mkey, mr);
            return Ok(());
        }
        mr.read_payload_bytes += row.read_payload_bytes;
        mr.read_records += row.read_records;
        mr.read_operations += row.read_operations;
        mr.queue_operations += row.queue_operations;
        mr.append_requests += row.append_requests;
        self.months.insert(mkey, mr);
        let key = k_container(month, &row.identity.container_id);
        let a = self.aggregate(key).await?;
        a.read_payload_bytes += row.read_payload_bytes;
        a.read_records += row.read_records;
        a.read_operations += row.read_operations;
        a.queue_operations += row.queue_operations;
        a.append_requests += row.append_requests;
        Ok(())
    }

    /// Apply a project's figures in one shard log. They are absolute and
    /// ordered by version, so one at or below what the month holds of that log
    /// adds nothing. A month this log's carry already closed, or a finalized
    /// one, takes the snapshot's figure extended to the month's end
    /// (`month_total`): lower or higher than the carry's, it is exact.
    async fn apply_snapshot(&mut self, snap: &ShardProjectSnapshot) -> anyhow::Result<()> {
        let id = &snap.identity;
        let mkey = k_month(&snap.month, &id.container_id);
        let mut mr: MonthRow = match self.months.get(&mkey) {
            Some(r) => r.clone(),
            None => self.load_json(&mkey).await?,
        };
        let finalized = mr.finalized_at_ms.is_some();
        let held = mr.shards.entry(snap.shard_home).or_default();
        if snap.usage_version <= held.usage_version {
            return Ok(());
        }
        let ended = finalized || held.final_seen || snap.month_final;
        let (storage, through) = if ended {
            month_total(snap)?
        } else {
            let accrued = snap.storage_byte_ms_month.parse()?;
            (accrued, snap.storage_accounted_through_ms)
        };
        let moved = Moved {
            bytes: snap
                .ingest_payload_bytes_month
                .saturating_sub(held.ingest_bytes),
            records: snap
                .ingest_records_month
                .saturating_sub(held.ingest_records),
            storage: byte_time(storage)? - byte_time(held.storage_byte_ms.parse().unwrap_or(0))?,
        };
        *held = ShardMonth {
            usage_version: snap.usage_version,
            ingest_bytes: snap.ingest_payload_bytes_month,
            ingest_records: snap.ingest_records_month,
            storage_byte_ms: storage.to_string(),
            gauge_bytes: snap.owned_frame_bytes_current,
            accounted_through_ms: through,
            final_seen: ended,
        };
        self.count(&mut mr, snap, &snap.month, moved).await?;
        self.months.insert(mkey, mr);
        self.advance_shard_state(snap).await
    }

    /// Count what `snap` moved of `row`'s month: into its container's
    /// aggregate, or, once the month is finalized, as an explicit correction
    /// (round-21 blocker 8: the frozen base never mutates).
    async fn count(
        &mut self,
        row: &mut MonthRow,
        snap: &ShardProjectSnapshot,
        month: &str,
        moved: Moved,
    ) -> anyhow::Result<()> {
        if moved == Moved::default() {
            return Ok(());
        }
        if row.finalized_at_ms.is_some() {
            return self.push_correction(row, late(snap, month, &moved)).await;
        }
        let key = k_container(month, &snap.identity.container_id);
        let a = self.aggregate(key).await?;
        a.ingest_bytes += moved.bytes;
        a.ingest_records += moved.records;
        move_storage(a, moved.storage)
    }

    async fn aggregate(&mut self, key: Vec<u8>) -> anyhow::Result<&mut AggRow> {
        if !self.aggregates.contains_key(&key) {
            let row = self.load_json(&key).await?;
            self.aggregates.insert(key.clone(), row);
        }
        self.aggregates
            .get_mut(&key)
            .ok_or_else(|| anyhow::anyhow!("an aggregate just loaded is gone"))
    }

    /// The log's latest figures, which every later carry extends, become
    /// `snap`'s if they are newer: by version, then by the storage clock (a
    /// rollover sends a closed month and the live one under one version).
    ///
    /// The months carried since `snap`'s own were carried from the figures it
    /// supersedes. No snapshot of a later month was applied, or it would be
    /// the newer one, so each is pure carry and is stated again from `snap`'s
    /// gauge.
    async fn advance_shard_state(&mut self, snap: &ShardProjectSnapshot) -> anyhow::Result<()> {
        let id = &snap.identity;
        let skey = k_shard(&id.container_id, snap.shard_home);
        let held: ShardState = match self.shards.get(&skey) {
            Some(state) => state.clone(),
            None => self.load_json(&skey).await?,
        };
        let newest = (held.usage_version, held.storage_accounted_through_ms);
        if (snap.usage_version, snap.storage_accounted_through_ms) <= newest {
            return Ok(());
        }
        self.stored.moved(
            &id.container_id,
            held.owned_frame_bytes_current,
            snap.owned_frame_bytes_current,
        );
        let through = held
            .storage_accounted_through_ms
            .max(snap.storage_accounted_through_ms);
        let state = ShardState {
            usage_version: snap.usage_version,
            owned_frame_bytes_current: snap.owned_frame_bytes_current,
            storage_accounted_through_ms: through,
        };
        self.shards.insert(skey, state);
        for month in carried_months(&snap.month, held.storage_accounted_through_ms)? {
            self.recarry_month(snap, held.owned_frame_bytes_current, month)
                .await?;
        }
        Ok(())
    }

    /// State again what the carry of `month` billed of `snap`'s log from the
    /// gauge `carried`, now from `snap`'s. Anything but that carry's exact
    /// figure fails the page.
    async fn recarry_month(
        &mut self,
        snap: &ShardProjectSnapshot,
        carried: u64,
        (year, number): (i32, u32),
    ) -> anyhow::Result<()> {
        let month = crate::billing::month_str(year, number);
        let key = k_month(&month, &snap.identity.container_id);
        let mut row: MonthRow = match self.months.get(&key) {
            Some(r) => r.clone(),
            None => self.load_json(&key).await?,
        };
        let (next_year, next) = next_month(year, number);
        let (start, end) = (
            month_start_ms(year, number),
            month_start_ms(next_year, next),
        );
        let billed = super::storage::byte_ms(carried, start, end);
        let carry = row.shards.get_mut(&snap.shard_home).filter(|held| {
            held.usage_version == 0
                && held.final_seen
                && held.gauge_bytes == carried
                && held.storage_byte_ms.parse::<u128>().unwrap_or(0) == billed
        });
        let Some(held) = carry else {
            return Err(anyhow::anyhow!(
                "{month} holds storage its carry did not bill from the superseded gauge"
            ));
        };
        let gauge = snap.owned_frame_bytes_current;
        let exact = super::storage::byte_ms(gauge, start, end);
        held.storage_byte_ms = exact.to_string();
        held.gauge_bytes = gauge;
        let moved = Moved {
            storage: byte_time(exact)? - byte_time(billed)?,
            ..Moved::default()
        };
        self.count(&mut row, snap, &month, moved).await?;
        self.months.insert(key, row);
        Ok(())
    }
}

/// What a snapshot adds to a month it has figures for already.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Moved {
    bytes: u64,
    records: u64,
    storage: i128,
}

/// A byte-time as a signed figure. One month of a 64-bit gauge is below
/// 5e28, so a wider one is no month's: it refuses the page.
fn byte_time(figure: u128) -> anyhow::Result<i128> {
    i128::try_from(figure).map_err(|_| anyhow::anyhow!("a byte-time exceeds a correction"))
}

/// `snap`'s storage at the end of its month, and that instant: a closed
/// month's figure is there already, and a live one's gauge holds from its
/// storage clock on, since any change of it would be a newer snapshot.
fn month_total(snap: &ShardProjectSnapshot) -> anyhow::Result<(u128, i64)> {
    let (year, month) =
        parse_month(&snap.month).ok_or_else(|| anyhow::anyhow!("invalid snapshot month"))?;
    let (year, month) = next_month(year, month);
    let end = month_start_ms(year, month);
    let from = snap.storage_accounted_through_ms;
    let rest = super::storage::byte_ms(snap.owned_frame_bytes_current, from, end);
    let accrued: u128 = snap.storage_byte_ms_month.parse()?;
    Ok((accrued.saturating_add(rest), end))
}

/// The months after `month` whose carry ran before `through`, oldest
/// first. A span beyond the month close's own cap is no carry: it fails
/// the page before any month is read.
fn carried_months(month: &str, through: i64) -> anyhow::Result<Vec<(i32, u32)>> {
    let (mut year, mut number) =
        parse_month(month).ok_or_else(|| anyhow::anyhow!("invalid snapshot month"))?;
    let mut months = Vec::new();
    for _ in 0..=MONTH_CLOSE_CAP {
        (year, number) = next_month(year, number);
        if month_start_ms(year, number) >= through {
            return Ok(months);
        }
        months.push((year, number));
    }
    Err(anyhow::anyhow!(
        "carried storage spans more than {MONTH_CLOSE_CAP} months"
    ))
}

/// Moves an aggregate's storage by `amount`. Taking back more than it holds
/// is a corrupt aggregate: it fails the page.
fn move_storage(a: &mut AggRow, amount: i128) -> anyhow::Result<()> {
    let held: u128 = a.storage_byte_ms.parse().unwrap_or(0);
    let left = held
        .checked_add_signed(amount)
        .ok_or_else(|| anyhow::anyhow!("carried storage exceeds its aggregate"))?;
    a.storage_byte_ms = left.to_string();
    Ok(())
}

/// The correction of a finalized `month` that `snap` moved: one per
/// (snapshot, month), deterministic, so a replay corrects exactly once.
fn late(snap: &ShardProjectSnapshot, month: &str, moved: &Moved) -> UsageCorrection {
    let source = snap.deterministic_event_id();
    UsageCorrection {
        identity: snap.identity.clone(),
        month: month.to_owned(),
        reason: format!(
            "late usage of shard home {} at change {} after finalization",
            snap.shard_home, snap.usage_version
        ),
        correction_id: format!("corr/{source}/{month}"),
        correction_version: 1,
        source_event_id: source,
        created_at_ms: crate::billing::billing_now_ms(),
        ingest_payload_bytes_delta: moved.bytes as i64,
        ingest_records_delta: moved.records as i64,
        read_payload_bytes_delta: 0,
        read_records_delta: 0,
        read_operations_delta: 0,
        queue_operations_delta: 0,
        append_requests_delta: 0,
        storage_byte_ms_delta: moved.storage.to_string(),
    }
}

fn insert_identity_keys(keys: &mut HashSet<Vec<u8>>, month: &str, id: &BillingIdentity) {
    keys.insert(k_month(month, &id.container_id));
    keys.insert(k_container(month, &id.container_id));
}

fn insert_read_batch_keys(keys: &mut HashSet<Vec<u8>>, rb: &ReadBatch) {
    keys.insert(k_source(&rb.source.boot));
    let Ok(spans) = month_spans(rb.from_ms, rb.to_ms) else {
        return;
    };
    for (month, _) in &spans {
        for row in &rb.rows {
            insert_identity_keys(keys, month, &row.identity);
        }
    }
}

/// Collect the unique storage keys referenced by `envelopes` so `Page::prefetch`
/// can load them concurrently before sequential application.
fn collect_prefetch_keys(envelopes: &[UsageEnvelope]) -> Vec<Vec<u8>> {
    let mut keys = HashSet::new();
    for env in envelopes {
        match &env.payload {
            UsagePayload::ReadBatch(rb) => insert_read_batch_keys(&mut keys, rb),
            UsagePayload::ShardProject(snap) => {
                let id = &snap.identity;
                keys.insert(k_shard(&id.container_id, snap.shard_home));
                keys.insert(stored_index::k_stored(&id.container_id));
                insert_identity_keys(&mut keys, &snap.month, id);
            }
            UsagePayload::UsageCorrection(c) => {
                insert_identity_keys(&mut keys, &c.month, &c.identity);
            }
        }
    }
    keys.into_iter().collect()
}

#[cfg(test)]
mod late_close_tests;
#[cfg(test)]
mod tests;
