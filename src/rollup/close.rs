//! Month close has two resumable phases. Each bounded input page is staged
//! completely before its rows and exclusive resume cursor commit together.
//! Carry pages share month and aggregate caches so a container's shard logs
//! cannot overwrite each other's accrual.

use super::{
    AggRow, FrozenTotals, MonthRow, ShardState, UsageRollup, close_scan_range, decode_json,
    get_json, k_container, k_month, k_month_prefix, month_start_ms, next_month, parse_month,
};
use serde::de::DeserializeOwned;
use slatedb::WriteBatch;
use std::collections::{HashMap, hash_map::Entry};

struct MonthClose<'a> {
    rollup: &'a UsageRollup,
    month: String,
    start: i64,
    boundary: i64,
    now: i64,
}

impl UsageRollup {
    /// Round-22 item 8: close every overdue month IN ORDER from the
    /// persisted oldest-unclosed marker. A rollup that was down across
    /// one or more boundaries catches up oldest-first; the marker
    /// advances only after that month's close completed, so a crash
    /// resumes at the same month. Returns (month, containers closed).
    pub(crate) async fn close_months_due(
        &self,
        grace_ms: i64,
    ) -> anyhow::Result<Vec<(String, usize)>> {
        let _site = self.call_site("month_close");
        const MARKER: &[u8] = super::K_OLDEST_UNCLOSED;
        fn prev_month(y: i32, m: u32) -> (i32, u32) {
            if m == 1 { (y - 1, 12) } else { (y, m - 1) }
        }
        let now = crate::billing::billing_now_ms();
        let (cy, cm) = crate::billing::utc_year_month(now);
        let (mut y, mut m) = match self.db.get(MARKER).await? {
            Some(v) => {
                let s = std::str::from_utf8(&v)?;
                parse_month(s)
                    .ok_or_else(|| anyhow::anyhow!("invalid oldest-unclosed-month cursor"))?
            }
            None => {
                // First run: start at the OLDEST month with data — a
                // fresh marker must not skip a backlog that predates
                // it. `month/` keys sort by month string, so the first
                // key names the oldest.
                let mut it = self
                    .db
                    .scan_prefix_with_options(&b"month/"[..], .., &crate::rollup::telemetry_scan())
                    .await?;
                match it.next().await? {
                    Some(kv) => std::str::from_utf8(&kv.key)?
                        .split('/')
                        .nth(1)
                        .and_then(parse_month)
                        .ok_or_else(|| anyhow::anyhow!("invalid month index key"))?,
                    None => prev_month(cy, cm),
                }
            }
        };
        let mut out = Vec::new();
        // Safety cap far above any real backlog; the loop also stops
        // at the current (never-closeable) month.
        for _ in 0..600 {
            if (y, m) >= (cy, cm) {
                break;
            }
            let (ny, nm) = next_month(y, m);
            if now < month_start_ms(ny, nm) + grace_ms {
                break; // grace not yet met; younger months even less so
            }
            let n = self.close_month(y, m, grace_ms).await?;
            out.push((crate::billing::month_str(y, m), n));
            let mut wb = WriteBatch::new();
            wb.put(MARKER, crate::billing::month_str(ny, nm).as_bytes());
            self.db.write(wb).await?;
            (y, m) = (ny, nm);
        }
        Ok(out)
    }

    /// Close both bounded phases in order: carry retained storage gauges,
    /// then freeze invoice rows and stage their publication outbox. Every
    /// page commits its resume cursor with its rows, so a restart resumes
    /// after the last durable page. Month cursors clear only after both phases.
    pub(crate) async fn close_month(
        &self,
        year: i32,
        month: u32,
        grace_ms: i64,
    ) -> anyhow::Result<usize> {
        let (next_year, next_month) = next_month(year, month);
        let close = MonthClose {
            rollup: self,
            month: crate::billing::month_str(year, month),
            start: month_start_ms(year, month),
            boundary: month_start_ms(next_year, next_month),
            now: crate::billing::billing_now_ms(),
        };
        if close.now < close.boundary + grace_ms {
            return Ok(0);
        }
        let carry_cursor = format!("meta/close-carry-cursor/{}", close.month).into_bytes();
        let finalize_cursor = format!("meta/close-fin-cursor/{}", close.month).into_bytes();
        close.carry(&carry_cursor).await?;
        let closed = close.finalize(&finalize_cursor).await?;
        let mut batch = WriteBatch::new();
        batch.delete(carry_cursor);
        batch.delete(finalize_cursor);
        self.db.write(batch).await?;
        Ok(closed)
    }
}

impl MonthClose<'_> {
    async fn read_page<T: DeserializeOwned>(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
    ) -> anyhow::Result<Vec<(Vec<u8>, T)>> {
        const CLOSE_CHUNK: usize = 1000;
        const CLOSE_CHUNK_BYTES: usize = 1_000_000;
        let mut rows = Vec::new();
        let mut bytes = 0usize;
        let mut iter = self
            .rollup
            .db
            .scan_prefix_with_options(
                prefix,
                close_scan_range(prefix, after)?,
                &crate::rollup::telemetry_scan(),
            )
            .await?;
        while let Some(row) = iter.next().await? {
            self.rollup
                .close_rows_visited
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            bytes += row.value.len();
            rows.push((row.key.to_vec(), decode_json(&row.value)?));
            // A large row still makes progress; an empty page means the
            // phase is exhausted, never that decoding or a size check failed.
            if rows.len() >= CLOSE_CHUNK || bytes >= CLOSE_CHUNK_BYTES {
                break;
            }
        }
        Ok(rows)
    }

    async fn carry(&self, cursor: &[u8]) -> anyhow::Result<()> {
        let mut after = self.rollup.db.get(cursor).await?.map(|v| v.to_vec());
        loop {
            let rows = self
                .read_page::<ShardState>(b"shard-proj/", after.as_deref())
                .await?;
            let Some((last_key, _)) = rows.last() else {
                break;
            };
            let last_key = last_key.clone();
            let mut page = CarryPage {
                close: self,
                batch: WriteBatch::new(),
                months: HashMap::new(),
                aggregates: HashMap::new(),
            };
            for (key, state) in rows {
                page.shard(key, state).await?;
            }
            let mut batch = page.into_batch()?;
            batch.put(cursor, last_key.clone());
            self.rollup.db.write(batch).await?;
            #[cfg(test)]
            if super::read_faults().lock().unwrap().remove(&(
                std::sync::Arc::as_ptr(&self.rollup.db) as usize,
                b"stop-after-close-chunk".to_vec(),
            )) {
                anyhow::bail!("test interruption after committed close chunk");
            }
            after = Some(last_key);
        }
        Ok(())
    }

    async fn finalize(&self, cursor: &[u8]) -> anyhow::Result<usize> {
        let mut after = self.rollup.db.get(cursor).await?.map(|v| v.to_vec());
        let prefix = k_month_prefix(&self.month);
        let mut closed = 0;
        loop {
            let rows = self
                .read_page::<MonthRow>(&prefix, after.as_deref())
                .await?;
            let Some((last_key, _)) = rows.last() else {
                break;
            };
            let last_key = last_key.clone();
            let mut batch = WriteBatch::new();
            for (key, row) in rows {
                closed += self.finalize_row(&mut batch, &key, row).await?;
            }
            batch.put(cursor, last_key.clone());
            self.rollup.db.write(batch).await?;
            after = Some(last_key);
        }
        Ok(closed)
    }

    async fn finalize_row(
        &self,
        batch: &mut WriteBatch,
        key: &[u8],
        mut row: MonthRow,
    ) -> anyhow::Result<usize> {
        let parts: Vec<&str> = std::str::from_utf8(key)?.split('/').collect();
        anyhow::ensure!(
            parts.len() == 3
                && parts[0] == "month"
                && parts[1] == self.month
                && parts.iter().all(|p| !p.is_empty()),
            "invalid month accounting key"
        );
        if row.finalized_at_ms.is_some() {
            return Ok(0);
        }
        let mut added = 0u128;
        for shard in row.shards.values_mut() {
            if shard.final_seen || shard.accounted_through_ms >= self.boundary {
                continue;
            }
            let current: u128 = shard.storage_byte_ms.parse().unwrap_or(0);
            let from = shard.accounted_through_ms.max(self.start);
            let add = super::storage::byte_ms(shard.gauge_bytes, from, self.boundary);
            shard.storage_byte_ms = (current + add).to_string();
            shard.accounted_through_ms = self.boundary;
            shard.final_seen = true;
            added += add;
        }
        row.finalized_at_ms = Some(self.now);
        row.frozen = Some(FrozenTotals {
            ingest_bytes: row.ingest_bytes(),
            ingest_records: row.ingest_records(),
            storage_byte_ms: row.storage_byte_ms().to_string(),
            read_payload_bytes: row.read_payload_bytes,
            read_records: row.read_records,
            read_operations: row.read_operations,
            queue_operations: row.queue_operations,
            append_requests: row.append_requests,
        });
        if added > 0 {
            let agg_key = k_container(&self.month, parts[2]);
            let mut agg: AggRow = get_json(&self.rollup.db, &agg_key).await?;
            agg.add_storage(added);
            batch.put(agg_key, serde_json::to_vec(&agg)?);
        }
        // The immutable invoice and its publication outbox use identical bytes
        // in this page's durable batch. Failed publication retries the outbox.
        let pending = format!("artifact-pending/{}/{}", self.month, parts[2]);
        let value = serde_json::to_vec(&row)?;
        batch.put(pending.into_bytes(), value.clone());
        batch.put(key, value);
        Ok(1)
    }
}

struct CarryPage<'a, 'b> {
    close: &'a MonthClose<'b>,
    batch: WriteBatch,
    months: HashMap<Vec<u8>, MonthRow>,
    aggregates: HashMap<Vec<u8>, AggRow>,
}

impl CarryPage<'_, '_> {
    async fn shard(&mut self, key: Vec<u8>, mut state: ShardState) -> anyhow::Result<()> {
        let parts: Vec<&str> = std::str::from_utf8(&key)?.split('/').collect();
        anyhow::ensure!(
            parts.len() == 3 && parts[0] == "shard-proj" && parts.iter().all(|p| !p.is_empty()),
            "invalid shard accounting key"
        );
        let (container, home) = (parts[1], parts[2].parse::<u32>()?);
        if state.storage_accounted_through_ms >= self.close.boundary {
            return Ok(());
        }
        let month_key = k_month(&self.close.month, container);
        let mut row = match self.months.get(&month_key) {
            Some(row) => row.clone(),
            None => get_json::<MonthRow>(&self.close.rollup.db, &month_key).await?,
        };
        let held = row.shards.entry(home).or_default();
        if !held.final_seen {
            if state.owned_frame_bytes_current > 0 {
                // Both bounds of `from` are short of the boundary: the state's
                // by the return above, the month's start by construction.
                let from = state.storage_accounted_through_ms.max(self.close.start);
                let add = super::storage::byte_ms(
                    state.owned_frame_bytes_current,
                    from,
                    self.close.boundary,
                );
                let current: u128 = held.storage_byte_ms.parse().unwrap_or(0);
                held.storage_byte_ms = (current + add).to_string();
                let aggregate = k_container(&self.close.month, container);
                self.aggregate(aggregate).await?.add_storage(add);
            }
            held.gauge_bytes = state.owned_frame_bytes_current;
            held.accounted_through_ms = self.close.boundary;
            held.final_seen = true;
            row.updated_ms = self.close.now;
            self.months.insert(month_key, row);
        }
        state.storage_accounted_through_ms = self.close.boundary;
        self.batch.put(key, serde_json::to_vec(&state)?);
        Ok(())
    }

    async fn aggregate(&mut self, key: Vec<u8>) -> anyhow::Result<&mut AggRow> {
        Ok(match self.aggregates.entry(key) {
            Entry::Occupied(row) => row.into_mut(),
            Entry::Vacant(entry) => {
                let row = get_json(&self.close.rollup.db, entry.key()).await?;
                entry.insert(row)
            }
        })
    }

    fn into_batch(mut self) -> anyhow::Result<WriteBatch> {
        for (key, row) in self.months {
            self.batch.put(key, serde_json::to_vec(&row)?);
        }
        for (key, row) in self.aggregates {
            self.batch.put(key, serde_json::to_vec(&row)?);
        }
        Ok(self.batch)
    }
}

#[cfg(test)]
mod tests;
