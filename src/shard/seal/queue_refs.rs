//! What still needs a live queue's sealed offsets (S3b-DESIGN §4.3, §7.3;
//! layout 11), for the trim that retires its chunks, the seal that skips its
//! resolved prefix and the cleaner that asks how long a chunk is held.
//!
//! A queue's needed set `N = {o < frontier : o referenced} ∪ [frontier, ∞)`
//! only shrinks: the frontier only moves on, a reference is only ever created
//! at or past it, and an ended message never comes back. But a reference moves
//! from row to row while it lives, each time in one batch: a scheduled entry
//! (`'m'`) becomes a lease (`'l'`), a lease a retry or a failure (`'d'`) and a
//! retry a lease again. Two reads at two times could each miss it, so every
//! reference is read from one snapshot of the shard log, taken after the
//! durable state row whose frontier bounds what may go: the snapshot holds
//! every batch that row's does. It may hold later ones, not yet durable. A
//! message they ended is done for good all the same, since what its reader
//! then writes comes after them in the log, which is replayed in order.
use std::collections::BTreeMap;
use std::sync::Arc;

use slatedb::config::{DurabilityLevel, ReadOptions};
use slatedb::{DbIterator, DbSnapshot};

use super::gc::GcError;
use crate::native_queue::delivery::{Delivery, DeliveryRow};
use crate::native_queue::keys;
use crate::native_queue::rows::StateRow;
use crate::shard::ShardEngine;

/// Why a queue's references could not be read.
#[derive(Debug)]
pub(crate) enum Unread {
    Store(String),
    /// A row that does not decode.
    Corrupt(String),
}

impl From<Unread> for GcError {
    fn from(unread: Unread) -> Self {
        let (Unread::Store(why) | Unread::Corrupt(why)) = unread;
        Self::Store(why)
    }
}

fn store(error: impl std::fmt::Display) -> Unread {
    Unread::Store(error.to_string())
}

/// A live queue's references, as one snapshot of the shard log holds them.
pub(crate) struct QueueRefs {
    hash: [u8; 16],
    log: Arc<DbSnapshot>,
    /// Below it an offset nothing here references is done for good.
    pub(crate) frontier: u64,
    state: StateRow,
    /// The leased messages, each with its cycle deadline. The ids past every
    /// offset (`keys::INLINE_BIT`) are of messages the stream does not hold.
    leases: BTreeMap<u64, i64>,
}

impl ShardEngine {
    /// The references of the queue `hash`; `None` when it has no durable state
    /// row or is being deleted.
    pub(crate) async fn queue_refs(&self, hash: &[u8; 16]) -> Result<Option<QueueRefs>, Unread> {
        let durable = ReadOptions {
            durability_filter: DurabilityLevel::Remote,
            ..ReadOptions::default()
        };
        let raw = self.db.get_with_options(keys::state(hash), &durable).await;
        let Some(durable) = live(raw.map_err(store)?.as_deref())? else {
            return Ok(None);
        };
        let log = self.db.snapshot().map_err(store)?;
        let raw = log.get(keys::state(hash)).await.map_err(store)?;
        let Some(state) = live(raw.as_deref())? else {
            return Ok(None);
        };
        let mut refs = QueueRefs {
            hash: *hash,
            log,
            frontier: durable.frontier.min(state.frontier),
            state,
            leases: BTreeMap::new(),
        };
        refs.read_leases().await?;
        Ok(Some(refs))
    }
}

/// A stored state row, unless it is of a queue being deleted.
fn live(raw: Option<&[u8]>) -> Result<Option<StateRow>, Unread> {
    let state = raw.map(StateRow::decode).transpose();
    Ok(state.map_err(Unread::Corrupt)?.filter(|s| !s.deleting))
}

impl QueueRefs {
    /// The lowest offset of `[from, to)` something references.
    pub(crate) async fn first_in(&self, from: u64, to: u64) -> Result<Option<u64>, Unread> {
        let mut leased = self.leases.range(from..to).map(|(offset, _)| *offset);
        // An extended lease has a row of `'d'` too, at the same offset.
        let unleased = self.state.retrying + self.state.failed;
        let delivered = self.first(keys::DELIVERY, unleased, (from, to)).await?;
        let scheduled = self.scheduled(from, to).await?;
        let first = [leased.next(), delivered, scheduled];
        Ok(first.into_iter().flatten().min())
    }

    /// The lowest offset of `[from, to)` whose message waits for its time.
    pub(crate) async fn scheduled(&self, from: u64, to: u64) -> Result<Option<u64>, Unread> {
        let waiting = self.state.scheduled;
        self.first(keys::SCHEDULED_AT, waiting, (from, to)).await
    }

    /// The offset of a family's first row in `[from, to)`; none is looked for
    /// when the queue counts none.
    async fn first(&self, family: u8, count: u64, span: (u64, u64)) -> Result<Option<u64>, Unread> {
        if count == 0 {
            return Ok(None);
        }
        let mut rows = self.rows(family, span).await?;
        Ok(rows.next().await?.map(|(offset, _)| offset))
    }

    /// The latest end of a cycle among the deliveries of `[from, to)`: past it
    /// and the failure retention nobody needs their pages.
    pub(crate) async fn last_cycle_in(&self, from: u64, to: u64) -> Result<Option<i64>, Unread> {
        let leased = self.leases.range(from..to).map(|(_, deadline)| *deadline);
        let mut last = leased.max();
        let mut rows = self.rows(keys::DELIVERY, (from, to)).await?;
        while let Some((_, raw)) = rows.next().await? {
            let row = DeliveryRow::decode(&raw).map_err(Unread::Corrupt)?;
            if let DeliveryRow::Unleased(d) = row {
                last = last.max(Some(d.cycle_deadline));
            }
        }
        Ok(last)
    }

    async fn read_leases(&mut self) -> Result<(), Unread> {
        if self.state.leased == 0 {
            return Ok(());
        }
        let mut from = keys::family(&self.hash, keys::LEASES);
        let prefix = from.len();
        let floor = u64::try_from(self.state.floors.leases).unwrap_or(0);
        from.extend_from_slice(&floor.to_be_bytes());
        let to = keys::family_end(&self.hash, keys::LEASES);
        let options = crate::native_queue::scan_options();
        let rows = self.log.scan_with_options(from..to, &options).await;
        let mut rows = rows.map_err(store)?;
        while let Some(row) = rows.next().await.map_err(store)? {
            let Some((deadline, id)) = keys::decode_time_key(prefix, &row.key) else {
                return Err(Unread::Corrupt("a queue lease's key".to_owned()));
            };
            let lease = Delivery::decode_lease(deadline, &row.value);
            let lease = lease.map_err(Unread::Corrupt)?;
            self.leases.insert(id, lease.cycle_deadline);
        }
        Ok(())
    }

    /// A family's rows by offset in `[from, to)`.
    async fn rows(&self, family: u8, span: (u64, u64)) -> Result<Rows, Unread> {
        let prefix = keys::family(&self.hash, family).len();
        let (from, to) = span;
        // The store refuses to scan an empty range.
        if from == to {
            return Ok(Rows { prefix, rows: None });
        }
        let [start, end] = [from, to].map(|offset| keys::by_offset(&self.hash, family, offset));
        let options = crate::native_queue::scan_options();
        let rows = self.log.scan_with_options(start..end, &options).await;
        let rows = Some(rows.map_err(store)?);
        Ok(Rows { prefix, rows })
    }
}

/// A scan of rows keyed by offset.
struct Rows {
    /// The bytes before a key's offset.
    prefix: usize,
    rows: Option<DbIterator>,
}

impl Rows {
    async fn next(&mut self) -> Result<Option<(u64, bytes::Bytes)>, Unread> {
        let Some(rows) = &mut self.rows else {
            return Ok(None);
        };
        let Some(row) = rows.next().await.map_err(store)? else {
            return Ok(None);
        };
        let offset = keys::decode_offset_key(self.prefix, &row.key);
        let offset = offset.ok_or_else(|| Unread::Corrupt("a queue row's offset".to_owned()))?;
        Ok(Some((offset, row.value)))
    }
}
