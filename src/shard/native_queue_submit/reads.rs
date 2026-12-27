//! What an operator reads of a native queue (docs/QUEUES-DESIGN.md §6.7,
//! §7.2, §10): its state row, its failed and pending deliveries, one message
//! and their pages, none of them through the committer, whose every
//! operation holds the shard's others while it reads.
//!
//! A reader may show only what is durable (G1), and must show what any client
//! was already told: the committer answers an operation once its group is
//! durable, so whatever sees every durable batch sees both. The state row is
//! one row, read at the durable sequence. A view reads several rows and
//! pages, and the durable sequence is taken anew at every read, so two reads
//! of one view could see different batches. A view reads one snapshot of the
//! shard log instead, from the moment every batch the snapshot holds is
//! durable: neither torn nor early.
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use slatedb::DbSnapshot;
use slatedb::config::{DurabilityLevel, FlushOptions, FlushType, ReadOptions};
use tokio::sync::OnceCell;

use super::moved;
use crate::crypto_page::CheckedPage;
use crate::native_queue::range::{RangeRow, index_of};
use crate::native_queue::rows::{DeliveryRow, MessageFacts, StateRow, decode_scheduled};
use crate::native_queue::{DeliveryView, NqRefusal, keys};
use crate::shard::record::RangeReadError;
use crate::shard::{Deliver, RingScan, ShardEngine, queue_tail_key, stored_tail};
use crate::spill::pending::{PendingPages, pending_key};

/// The sealed pages one pending view reads at most (one segment chunk).
const SEALED_VIEW_BYTES: usize = 1 << 20;
/// Delivery rows a failed view reads at once.
const ROWS_AT_ONCE: usize = 16;
/// How long a view waits for its snapshot to be durable before it asks for
/// the flush itself. The pump flushes for the committer's groups; a batch
/// written beside them (an engine open's index repair) has no flush coming.
const FLUSH_WAIT: Duration = Duration::from_millis(250);

/// A page of the failed view, and the place (failedAt, offset) it ended at
/// when more follows.
pub(crate) type FailedPage = (Vec<DeliveryView>, Option<(i64, u64)>);
/// A page of the pending view, and the offset it continues after when more
/// follows.
pub(crate) type PendingPage = (Vec<DeliveryView>, Option<u64>);

/// One durable snapshot of the shard log, as an operator's view of the queue
/// `hash` reads it. It holds the log's compaction back while it lives.
pub(crate) struct QueueSnapshot<'a> {
    engine: &'a ShardEngine,
    hash: [u8; 16],
    log: Arc<DbSnapshot>,
    state: StateRow,
    stream: OnceCell<Stream>,
}

/// The queue's stream as the snapshot holds it: its sealed boundary, its next
/// offset and its unsealed pages between them.
struct Stream {
    sealed: u64,
    next: u64,
    unsealed: PendingPages,
}

fn internal(error: impl std::fmt::Display) -> NqRefusal {
    NqRefusal::Internal(error.to_string())
}

impl ShardEngine {
    /// The queue's state row as the shard log durably holds it: one read,
    /// which waits for no flush. A deleting queue still has one.
    pub(crate) async fn queue_state(&self, hash: [u8; 16]) -> Result<StateRow, NqRefusal> {
        let durable = ReadOptions {
            durability_filter: DurabilityLevel::Remote,
            ..ReadOptions::default()
        };
        let raw = self.db.get_with_options(keys::state(&hash), &durable).await;
        let raw = raw.map_err(internal)?.ok_or(NqRefusal::NotFound)?;
        StateRow::stored(&hash, &raw)
    }

    /// A snapshot of the shard log for the views of the queue `hash`.
    pub(crate) async fn queue_snapshot(
        &self,
        hash: [u8; 16],
    ) -> Result<QueueSnapshot<'_>, NqRefusal> {
        let log = self.durable_snapshot().await?;
        let raw = log.get(keys::state(&hash)).await.map_err(internal)?;
        let state = StateRow::stored(&hash, &raw.ok_or(NqRefusal::NotFound)?)?;
        if state.deleting {
            return Err(NqRefusal::Deleting);
        }
        Ok(QueueSnapshot {
            engine: self,
            hash,
            log,
            state,
            stream: OnceCell::new(),
        })
    }

    /// A snapshot of the shard log once every batch it holds is durable. Its
    /// reads take the default (Memory) durability: `Remote` would cap each
    /// one at the durable sequence of its own moment.
    async fn durable_snapshot(&self) -> Result<Arc<DbSnapshot>, NqRefusal> {
        let log = self.db.snapshot().map_err(internal)?;
        let mut status = self.db.subscribe();
        loop {
            let (durable, closed) = {
                let seen = status.borrow_and_update();
                (seen.durable_seq, seen.close_reason.is_some())
            };
            if closed || self.is_closed() {
                return Err(moved());
            }
            if durable >= log.seq() {
                return Ok(log);
            }
            match tokio::time::timeout(FLUSH_WAIT, status.changed()).await {
                Ok(changed) => changed.map_err(|_| moved())?,
                Err(_elapsed) => {
                    let wal = FlushOptions {
                        flush_type: FlushType::Wal,
                    };
                    self.db.flush_with_options(wal).await.map_err(internal)?;
                }
            }
        }
    }
}

impl QueueSnapshot<'_> {
    /// Failed deliveries (§7.2) after the place `after`, oldest failure
    /// first, at most `limit`: one seek, however many lie before.
    pub(crate) async fn failed(
        &self,
        after: Option<(i64, u64)>,
        limit: usize,
    ) -> Result<FailedPage, NqRefusal> {
        let from = after.map_or_else(
            || keys::family(&self.hash, keys::FAILED),
            |(at, offset)| past(keys::by_time(&self.hash, keys::FAILED, at, offset)),
        );
        // One entry past the page says whether another page follows.
        let rows = self
            .rows(keys::FAILED, from, limit.saturating_add(1))
            .await?;
        let prefix = keys::family(&self.hash, keys::FAILED).len();
        let mut places: Vec<(i64, u64)> = rows
            .iter()
            .filter_map(|(key, _)| keys::decode_time_key(prefix, key))
            .collect();
        let more = places.len() > limit;
        places.truncate(limit);
        let next = places.last().copied().filter(|_| more);
        let items: Vec<Option<DeliveryView>> = futures_util::stream::iter(places)
            .map(|(_, offset)| self.delivery(offset))
            .buffered(ROWS_AT_ONCE)
            .try_collect()
            .await?;
        Ok((items.into_iter().flatten().collect(), next))
    }

    /// Pending deliveries (§6.7) after the offset `after`: open deliveries,
    /// unresolved scheduled messages and the lane's untaken messages, by
    /// offset, at most `limit`. The page may end before that, where its read
    /// of the lane's sealed pages reached, and continues from there.
    pub(crate) async fn pending(
        &self,
        after: Option<u64>,
        limit: usize,
    ) -> Result<PendingPage, NqRefusal> {
        let from = after.map_or(0, |a| a.saturating_add(1));
        let want = limit.saturating_add(1);
        let mut items = BTreeMap::new();
        for (offset, raw) in self.rows_from(keys::DELIVERY, from, want).await? {
            items.insert(offset, delivery_view(offset, &raw)?);
        }
        for (offset, _) in self.rows_from(keys::SCHEDULED_AT, from, want).await? {
            if let (Entry::Vacant(slot), Some(view)) =
                (items.entry(offset), self.scheduled(offset).await?)
            {
                slot.insert(view);
            }
        }
        let reached = self.untaken(from, want, &mut items).await?;
        let mut items: Vec<DeliveryView> = items
            .into_values()
            .filter(|v| reached.is_none_or(|end| v.offset < end))
            .collect();
        if items.len() > limit {
            items.truncate(limit);
            let last = items.last().map(|v| v.offset);
            return Ok((items, last));
        }
        Ok((items, reached.map(|end| end.saturating_sub(1))))
    }

    /// One message by its offset: its open delivery, its scheduled entry or
    /// its untaken page; `Reclaimed` when it is resolved, or was never sent.
    pub(crate) async fn message(&self, offset: u64) -> Result<DeliveryView, NqRefusal> {
        if let Some(view) = self.delivery(offset).await? {
            return Ok(view);
        }
        if let Some(view) = self.scheduled(offset).await? {
            return Ok(view);
        }
        if offset >= self.state.frontier && !passed(&self.range(offset).await?, offset) {
            let page = self.page(offset).await.map_err(unread)?;
            if let Some(raw) = page {
                return untaken_view(offset, raw);
            }
        }
        Err(NqRefusal::Reclaimed)
    }

    /// The page of a message this snapshot showed: the one its view holds,
    /// else its stored one.
    pub(crate) async fn page_of(
        &self,
        view: &DeliveryView,
    ) -> Result<Option<Bytes>, RangeReadError> {
        match &view.page {
            Some(raw) => Ok(Some(raw.clone())),
            None => self.page(view.offset).await,
        }
    }

    /// The stored page of the message at `offset`, `None` when the stream
    /// holds none: an unsealed one from this snapshot, a sealed one from its
    /// segment. A page never changes once written, and the seal that moved the
    /// snapshot's boundary published its chunk first (TLA-018-F4).
    async fn page(&self, offset: u64) -> Result<Option<Bytes>, RangeReadError> {
        let stream = self.stream().await?;
        let pages = if offset < stream.sealed {
            self.sealed(offset, offset.saturating_add(1)).await?
        } else {
            let unsealed = stream.unsealed.from(offset).take(1);
            unsealed.map(|(at, _, raw)| (*at, raw.clone())).collect()
        };
        Ok(pages.into_iter().find(|p| p.0 == offset).map(|p| p.1))
    }

    /// Add the lane's untaken messages from `from` on to `items`, at most
    /// `limit`, each with its page: the first offset not walked, or `None`
    /// at the lane's end.
    async fn untaken(
        &self,
        from: u64,
        limit: usize,
        items: &mut BTreeMap<u64, DeliveryView>,
    ) -> Result<Option<u64>, NqRefusal> {
        let from = from.max(self.state.frontier);
        let stream = self.stream().await.map_err(internal)?;
        let sealed = if from < stream.sealed {
            self.sealed(from, stream.sealed).await.map_err(unread)?
        } else {
            Vec::new()
        };
        if from < stream.sealed && sealed.first().is_none_or(|first| first.0 != from) {
            return Err(NqRefusal::ReadFailed("a sealed page is missing".to_owned()));
        }
        let unsealed = stream.unsealed.from(from);
        let unsealed = unsealed.map(|(offset, _, raw)| (*offset, raw.clone()));
        let (mut due, mut taken) = (from, 0);
        let mut range = (index_of(from), self.range(from).await?);
        for (offset, raw) in sealed.into_iter().chain(unsealed) {
            // The sealed read ended at its budget, or the page is full.
            if offset != due || taken == limit {
                return Ok(Some(due));
            }
            due = due.saturating_add(1);
            if range.0 != index_of(offset) {
                range = (index_of(offset), self.range(offset).await?);
            }
            if !passed(&range.1, offset) {
                items.insert(offset, untaken_view(offset, raw)?);
                taken += 1;
            }
        }
        Ok((due < stream.next).then_some(due))
    }

    /// The stream's sealed pages in `[from, to)`, at most
    /// `SEALED_VIEW_BYTES` of them and always the first, through the one
    /// stream read path (S3b-DESIGN §6.2).
    async fn sealed(&self, from: u64, to: u64) -> Result<Vec<(u64, Bytes)>, RangeReadError> {
        let handle = self.engine.queue_stream_handle(self.hash).await?;
        let window = RingScan {
            from,
            to,
            max_bytes: SEALED_VIEW_BYTES,
        };
        let read = self
            .engine
            .read_stream_window(&handle, window, None, Deliver::Durable)
            .await?;
        let pages = read.frames.iter();
        Ok(pages
            .map(|slice| (slice.first(), slice.page().raw().clone()))
            .collect())
    }

    /// The queue's stream, read with its first page.
    async fn stream(&self) -> Result<&Stream, slatedb::Error> {
        let read = || async {
            let tail = match self.log.get(queue_tail_key(&self.hash)).await? {
                Some(raw) => stored_tail(&raw)?,
                None => Default::default(),
            };
            let unsealed = if tail.absorbed == tail.next {
                PendingPages::default()
            } else {
                let raw = self.log.get(pending_key(&self.hash)).await?;
                PendingPages::tiled(&raw.unwrap_or_default(), tail.absorbed, tail.next)
                    .map_err(slatedb::Error::data)?
            };
            Ok(Stream {
                sealed: tail.absorbed,
                next: tail.next,
                unsealed,
            })
        };
        self.stream.get_or_try_init(read).await
    }

    async fn delivery(&self, offset: u64) -> Result<Option<DeliveryView>, NqRefusal> {
        let raw = self
            .row(keys::by_offset(&self.hash, keys::DELIVERY, offset))
            .await?;
        raw.map(|raw| delivery_view(offset, &raw)).transpose()
    }

    /// An unresolved scheduled message, with its page when its entry
    /// carries it.
    async fn scheduled(&self, offset: u64) -> Result<Option<DeliveryView>, NqRefusal> {
        let key = keys::by_offset(&self.hash, keys::SCHEDULED_AT, offset);
        let Some(at) = self.row(key).await? else {
            return Ok(None);
        };
        let at =
            <[u8; 8]>::try_from(&at[..]).map_err(|_| internal("queue scheduled offset row"))?;
        let at = i64::from_le_bytes(at);
        let entry = self
            .row(keys::by_time(&self.hash, keys::AVAIL, at, offset))
            .await?
            .ok_or_else(|| internal(format!("scheduled entry {offset} missing")))?;
        let (facts, page) = decode_scheduled(at, &entry).map_err(internal)?;
        let page = (!page.is_empty()).then(|| Bytes::copy_from_slice(page));
        Ok(Some(DeliveryView {
            page,
            ..DeliveryView::of(offset, &facts, None)
        }))
    }

    async fn range(&self, offset: u64) -> Result<RangeRow, NqRefusal> {
        match self.row(keys::range(&self.hash, offset)).await? {
            Some(raw) => RangeRow::decode(&raw).map_err(internal),
            None => Ok(RangeRow::default()),
        }
    }

    async fn row(&self, key: Vec<u8>) -> Result<Option<Bytes>, NqRefusal> {
        self.log.get(key).await.map_err(internal)
    }

    /// Up to `limit` rows of a by-offset family from an offset on.
    async fn rows_from(
        &self,
        family: u8,
        from: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Bytes)>, NqRefusal> {
        let start = keys::by_offset(&self.hash, family, from);
        let prefix = keys::family(&self.hash, family).len();
        let rows = self.rows(family, start, limit).await?.into_iter();
        Ok(rows
            .filter_map(|(key, row)| Some((keys::decode_offset_key(prefix, &key)?, row)))
            .collect())
    }

    /// Up to `limit` rows of a family from the key `from` on.
    async fn rows(
        &self,
        family: u8,
        from: Vec<u8>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>, NqRefusal> {
        let to = keys::family_end(&self.hash, family);
        let options = crate::native_queue::scan_options();
        let scan = self.log.scan_with_options(from..to, &options).await;
        let mut scan = scan.map_err(internal)?;
        let mut out = Vec::new();
        while out.len() < limit
            && let Some(row) = scan.next().await.map_err(internal)?
        {
            out.push((row.key, row.value));
        }
        Ok(out)
    }
}

/// The first key after `key` among keys of its length.
fn past(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0);
    key
}

/// Whether the lane's frontier passes `offset` without taking it: a
/// scheduled message's, or a cancelled one's.
fn passed(range: &RangeRow, offset: u64) -> bool {
    range.skip.contains(offset) || range.cancel.contains(offset)
}

fn delivery_view(offset: u64, raw: &[u8]) -> Result<DeliveryView, NqRefusal> {
    let row = DeliveryRow::decode(raw).map_err(internal)?;
    Ok(DeliveryView::of(offset, &row.facts(), Some(&row)))
}

/// An untaken lane message as a pending view: its facts are its page's.
fn untaken_view(offset: u64, raw: Bytes) -> Result<DeliveryView, NqRefusal> {
    let page = CheckedPage::admit(raw.clone(), offset)
        .map_err(|e| internal(format!("queue page {offset}: {e:?}")))?;
    let facts = MessageFacts {
        enqueued_at: page.ts_ms(),
        available_at: page.ts_ms(),
        bytes: u32::try_from(raw.len()).unwrap_or(u32::MAX),
    };
    Ok(DeliveryView {
        page: Some(raw),
        ..DeliveryView::of(offset, &facts, None)
    })
}

fn unread(error: RangeReadError) -> NqRefusal {
    NqRefusal::ReadFailed(slatedb::Error::from(error).to_string())
}
