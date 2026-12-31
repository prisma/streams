//! One project's usage in one shard log (layout 10): the counters a billed
//! commit group updates in its own batch, and the row that holds them.
//!
//! ```text
//! FF×16 'B' <home u32 BE> <project>  ->  the project's counters in the log of `home`
//! FF×16 'B'                          ->  when a split or a merge made this log (ms, i64 LE),
//!                                        until its streams are counted (`shard::project_usage`)
//! ```
//!
//! The counters are absolute, and every change of a log's rows takes the
//! log's next `seq`, so the ledger keeps the greatest and an emission sent
//! twice adds nothing. Storage is the integral of the bytes the project's
//! streams own, accrued whenever they change; the rollup extends the last
//! one it was sent, so a project nobody writes costs no row and no record.

use super::{
    BillingIdentity, ShardProjectSnapshot, month_start_ms, month_str, next_month, utc_year_month,
};
use crate::crypto_page::{get_varint, put_varint};
use crate::keyspace::{SENTINEL, tag};
use crate::tenant::ProjectId;

/// The row's format version.
const VERSION: u8 = 1;
/// The most months one advance closes: fifty years.
const MONTHS: usize = 600;

/// A year and a month, 1 to 12.
type Month = (i32, u32);
/// A stored row: its key and its value.
type Row = (Vec<u8>, Vec<u8>);

/// One month's figures.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Meters {
    payload_bytes: u64,
    records: u64,
    /// The bytes owned, integrated over the month's milliseconds. Negative
    /// only in a log whose streams are not counted yet.
    storage_byte_ms: i128,
}

/// A month's figures at its end, and the `seq` of the change that closed it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ClosedMonth {
    seq: u64,
    month: Month,
    meters: Meters,
    /// The stored bytes owned as it ended.
    owned_bytes: i64,
}

/// A project's counters in one shard log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProjectUsage {
    /// The log's change that wrote this row last.
    seq: u64,
    month: Month,
    meters: Meters,
    /// The stored bytes the project's streams own. Negative only in a log
    /// whose streams are not counted yet.
    owned_bytes: i64,
    /// Storage is accrued up to here.
    through_ms: i64,
    /// Closed months not yet superseded past the `MONTHS` retention cap,
    /// oldest first.
    closed: Vec<ClosedMonth>,
}

impl ProjectUsage {
    /// The counters of a project that owns nothing at `now_ms`.
    pub(crate) fn opened(now_ms: i64) -> Self {
        Self {
            seq: 0,
            month: utc_year_month(now_ms),
            meters: Meters::default(),
            owned_bytes: 0,
            through_ms: now_ms,
            closed: Vec::new(),
        }
    }

    /// The log's change that wrote this row last.
    pub(crate) fn seq(&self) -> u64 {
        self.seq
    }

    /// The stored bytes the project's streams own.
    pub(crate) fn owned_bytes(&self) -> i64 {
        self.owned_bytes
    }

    /// Accrue storage to `now_ms` and own `delta` more bytes from then on
    /// (fewer, when negative: a purged stream's).
    pub(crate) fn own(&mut self, now_ms: i64, delta: i64) {
        self.accrue(now_ms);
        self.owned_bytes = self.owned_bytes.saturating_add(delta);
    }

    /// Count `records` records of `payload_bytes` appended in the month the
    /// counters stand in.
    pub(crate) fn ingest(&mut self, records: u64, payload_bytes: u64) {
        self.meters.records = self.meters.records.saturating_add(records);
        self.meters.payload_bytes = self.meters.payload_bytes.saturating_add(payload_bytes);
    }

    /// The change that writes the row takes `seq`, and so does each month it
    /// closed.
    pub(crate) fn stamp(&mut self, seq: u64) {
        self.seq = seq;
        for month in self.closed.iter_mut().filter(|month| month.seq == 0) {
            month.seq = seq;
        }
    }

    /// Integrate the owned bytes up to `now_ms`, closing each month it
    /// crosses at its boundary. The counters' month always holds
    /// `through_ms`, so every boundary lies past it.
    fn accrue(&mut self, now_ms: i64) {
        let mut closed = Vec::new();
        for _ in 0..MONTHS {
            let (year, month) = next_month(self.month.0, self.month.1);
            let boundary = month_start_ms(year, month);
            let upto = now_ms.min(boundary).max(self.through_ms);
            let span = i128::from(upto) - i128::from(self.through_ms);
            self.meters.storage_byte_ms += span * i128::from(self.owned_bytes);
            self.through_ms = upto;
            if upto != boundary {
                break;
            }
            closed.push(ClosedMonth {
                seq: 0,
                month: self.month,
                meters: std::mem::take(&mut self.meters),
                owned_bytes: self.owned_bytes,
            });
            self.month = (year, month);
        }
        if !closed.is_empty() {
            self.closed.extend(closed);
            self.trim_closed();
        }
    }

    /// Cap retained closed months to the newest `MONTHS` entries so row size
    /// stays bounded even across decades without pruning.
    fn trim_closed(&mut self) {
        let excess = self.closed.len().saturating_sub(MONTHS);
        self.closed.drain(..excess);
    }

    /// Own `bytes` as if since `since_ms`: the streams a split or a merge
    /// brought into this log then, counted at `now_ms`.
    pub(crate) fn own_since(&mut self, since_ms: i64, now_ms: i64, bytes: i64) {
        self.accrue(now_ms);
        let mut brought = Self::opened(since_ms);
        brought.owned_bytes = bytes;
        brought.accrue(self.through_ms);
        self.owned_bytes = self.owned_bytes.saturating_add(bytes);
        self.meters.storage_byte_ms += brought.meters.storage_byte_ms;
        for month in brought.closed {
            match self.closed.iter_mut().find(|m| m.month == month.month) {
                Some(held) => {
                    held.meters.storage_byte_ms += month.meters.storage_byte_ms;
                    held.owned_bytes = held.owned_bytes.saturating_add(bytes);
                    held.seq = 0;
                }
                None => self.closed.push(month),
            }
        }
        self.closed.sort_by_key(|month| month.month);
        self.trim_closed();
    }

    /// The row's value.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = vec![VERSION];
        put_varint(&mut out, self.seq);
        out.extend_from_slice(&self.through_ms.to_le_bytes());
        out.extend_from_slice(&self.owned_bytes.to_le_bytes());
        put_month(&mut out, self.month, &self.meters);
        for month in &self.closed {
            put_varint(&mut out, month.seq);
            out.extend_from_slice(&month.owned_bytes.to_le_bytes());
            put_month(&mut out, month.month, &month.meters);
        }
        out
    }

    /// A row as stored; `None` for bytes no `encode` wrote.
    pub(crate) fn decode(raw: &[u8]) -> Option<Self> {
        let (&version, mut rest) = raw.split_first()?;
        let seq = get_varint(&mut rest)?;
        let through_ms = i64::from_le_bytes(take(&mut rest)?);
        let owned_bytes = i64::from_le_bytes(take(&mut rest)?);
        let (month, meters) = get_month(&mut rest)?;
        let mut closed = Vec::new();
        while !rest.is_empty() {
            let seq = get_varint(&mut rest)?;
            let owned_bytes = i64::from_le_bytes(take(&mut rest)?);
            let (month, meters) = get_month(&mut rest)?;
            closed.push(ClosedMonth {
                seq,
                month,
                meters,
                owned_bytes,
            });
        }
        (version == VERSION).then_some(Self {
            seq,
            month,
            meters,
            owned_bytes,
            through_ms,
            closed,
        })
    }

    /// What `_usage` is sent of `project`'s row in the log of `home` past
    /// the change `acked`: each month closed since, then the month it is in.
    pub(crate) fn snapshots(
        &self,
        home: u32,
        project: &str,
        acked: u64,
    ) -> Vec<ShardProjectSnapshot> {
        if self.seq <= acked {
            return Vec::new();
        }
        let of = |figures: ClosedMonth, through_ms, month_final| ShardProjectSnapshot {
            identity: BillingIdentity {
                container_id: project.to_owned(),
            },
            shard_home: home,
            usage_version: figures.seq,
            month: month_str(figures.month.0, figures.month.1),
            month_final,
            ingest_payload_bytes_month: figures.meters.payload_bytes,
            ingest_records_month: figures.meters.records,
            owned_frame_bytes_current: u64::try_from(figures.owned_bytes).unwrap_or(0),
            storage_byte_ms_month: figures.meters.storage_byte_ms.max(0).to_string(),
            storage_accounted_through_ms: through_ms,
        };
        let closed = self.closed.iter().filter(|month| month.seq > acked);
        let finals = closed.map(|closed| {
            let (year, month) = next_month(closed.month.0, closed.month.1);
            of(*closed, month_start_ms(year, month), true)
        });
        let live = ClosedMonth {
            seq: self.seq,
            month: self.month,
            meters: self.meters,
            owned_bytes: self.owned_bytes,
        };
        let live = of(live, self.through_ms, false);
        finals.chain([live]).collect()
    }
}

fn put_month(out: &mut Vec<u8>, month: Month, meters: &Meters) {
    out.extend_from_slice(&month.0.to_le_bytes());
    put_varint(out, u64::from(month.1));
    put_varint(out, meters.payload_bytes);
    put_varint(out, meters.records);
    out.extend_from_slice(&meters.storage_byte_ms.to_le_bytes());
}

fn get_month(rest: &mut &[u8]) -> Option<(Month, Meters)> {
    let year = i32::from_le_bytes(take(rest)?);
    let month = u32::try_from(get_varint(rest)?).ok()?;
    let meters = Meters {
        payload_bytes: get_varint(rest)?,
        records: get_varint(rest)?,
        storage_byte_ms: i128::from_le_bytes(take(rest)?),
    };
    (1..=12).contains(&month).then_some(((year, month), meters))
}

fn take<const N: usize>(rest: &mut &[u8]) -> Option<[u8; N]> {
    let (head, tail) = rest.split_first_chunk::<N>()?;
    *rest = tail;
    Some(*head)
}

/// The prefix of every usage row of a log, and the key of its count mark.
pub(crate) fn mark_key() -> Vec<u8> {
    let mut key = SENTINEL.to_vec();
    key.push(tag::USAGE);
    key
}

/// The key of `project`'s row in the log of `home`.
pub(crate) fn key(home: u32, project: &str) -> Vec<u8> {
    let mut key = mark_key();
    key.extend_from_slice(&home.to_be_bytes());
    key.extend_from_slice(project.as_bytes());
    key
}

/// What a stored usage row is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum StoredUsage {
    /// The counters of `project` in the log of `home`.
    Project {
        home: u32,
        project: ProjectId,
        usage: ProjectUsage,
    },
    /// The streams of this log are not counted since a split or a merge made
    /// it at this instant.
    Uncounted { since_ms: i64 },
}

/// A usage row as stored; `None` for one nothing wrote.
pub(crate) fn decode_row(key: &[u8], value: &[u8]) -> Option<StoredUsage> {
    let mut rest = key.strip_prefix(mark_key().as_slice())?;
    if rest.is_empty() {
        let since_ms = i64::from_le_bytes(value.try_into().ok()?);
        return Some(StoredUsage::Uncounted { since_ms });
    }
    let home = u32::from_be_bytes(take(&mut rest)?);
    Some(StoredUsage::Project {
        home,
        project: ProjectId::new(std::str::from_utf8(rest).ok()?).ok()?,
        usage: ProjectUsage::decode(value)?,
    })
}

/// The usage rows a split or a merge at `at_ms` seeds a child with: each
/// project's row of a source, closed there (it owns nothing after `at_ms`;
/// the child's own rows count its streams from then on), and the mark that
/// the child's streams are not counted yet. `homes` are the sources'. A row
/// a source was handed itself is passed on as it is. One child takes the
/// rows; every child takes the mark (`mark_row`).
pub(crate) fn handed_over<'a>(
    rows: impl Iterator<Item = (&'a Vec<u8>, &'a Vec<u8>)>,
    homes: &[u32],
    at_ms: i64,
) -> Result<Vec<Row>, String> {
    let mut handed = Vec::new();
    for (key, value) in rows.filter(|(key, _)| key.starts_with(&mark_key())) {
        match decode_row(key, value) {
            Some(StoredUsage::Project { home, usage, .. }) if homes.contains(&home) => {
                handed.push((key.clone(), usage.closed_at(at_ms).encode()));
            }
            Some(StoredUsage::Project { .. }) => handed.push((key.clone(), value.clone())),
            Some(StoredUsage::Uncounted { .. }) => {
                return Err("a source's streams are not counted for billing yet".to_owned());
            }
            None => return Err("a corrupt usage row".to_owned()),
        }
    }
    Ok(handed)
}

/// The mark of a child made at `at_ms`: its streams are not counted yet.
pub(crate) fn mark_row(at_ms: i64) -> Row {
    (mark_key(), at_ms.to_le_bytes().to_vec())
}

impl ProjectUsage {
    /// These counters once their log is retired at `at_ms`: accrued to then,
    /// owning nothing after it.
    fn closed_at(mut self, at_ms: i64) -> Self {
        self.accrue(at_ms);
        self.owned_bytes = 0;
        self.stamp(self.seq.saturating_add(1));
        self
    }
}

#[cfg(test)]
mod tests;
