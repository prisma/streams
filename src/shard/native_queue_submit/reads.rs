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
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use slatedb::DbSnapshot;
use slatedb::config::{DurabilityLevel, FlushOptions, FlushType, ReadOptions};
use tokio::sync::OnceCell;

use super::moved;
use crate::crypto_page::CheckedPage;
use crate::native_queue::delivery::{DState, Delivery, DeliveryRow};
use crate::native_queue::rows::{MessageFacts, StateRow, decode_scheduled};
use crate::native_queue::{DeliveryView, NqRefusal, keys};
use crate::shard::record::{RangeReadError, RecordCorruption};
use crate::shard::{Deliver, RingScan, ShardEngine, stored_tail, tail_key};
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
    /// Every open lease's deadline, by its message's id: read by the first
    /// message that may be leased and that no other row names.
    leases: OnceCell<BTreeMap<u64, i64>>,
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
            leases: OnceCell::new(),
        })
    }

    /// A snapshot of the shard log once every batch it holds is durable. Its
    /// reads take the default (Memory) durability: `Remote` would cap each
    /// one at the durable sequence of its own moment.
    async fn durable_snapshot(&self) -> Result<Arc<DbSnapshot>, NqRefusal> {
        let log = self.db.snapshot().map_err(internal)?;
        let mut status = self.db.subscribe();
        let mut flushed = false;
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
            if flushed {
                return Err(internal("snapshot did not become durable"));
            }
            match tokio::time::timeout(FLUSH_WAIT, status.changed()).await {
                Ok(changed) => changed.map_err(|_| moved())?,
                Err(_elapsed) => {
                    let wal = FlushOptions {
                        flush_type: FlushType::Wal,
                    };
                    self.db.flush_with_options(wal).await.map_err(internal)?;
                    flushed = true;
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

    /// Pending deliveries (§6.7) after the id `after`: open deliveries,
    /// scheduled messages and the lane's untaken messages, by id, at most
    /// `limit`: the stream's messages by offset, then those that ride in their
    /// queue rows. The page may end before that, where its read of the lane's
    /// sealed pages reached, and continues from there.
    pub(crate) async fn pending(
        &self,
        after: Option<u64>,
        limit: usize,
    ) -> Result<PendingPage, NqRefusal> {
        let from = after.map_or(0, |a| a.saturating_add(1));
        let want = limit.saturating_add(1);
        let mut items = self.leased(from, want).await?;
        for (id, view) in self.retrying_from(from, want).await? {
            items.insert(id, view);
        }
        for (id, at) in self.rows_from(keys::SCHEDULED_AT, from, want).await? {
            items.insert(id, self.entry(id, &at).await?);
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

    /// One message by its id: its delivery, its scheduled entry or its
    /// untaken page; `Reclaimed` when it is resolved, or was never sent.
    pub(crate) async fn message(&self, id: u64) -> Result<DeliveryView, NqRefusal> {
        if let Some(view) = self.delivery(id).await? {
            return Ok(view);
        }
        let at = self.row(keys::by_offset(&self.hash, keys::SCHEDULED_AT, id));
        if let Some(at) = at.await? {
            return self.entry(id, &at).await;
        }
        if let Some(deadline) = self.leases().await?.get(&id) {
            return self.lease(id, *deadline).await;
        }
        if id >= self.state.frontier && self.marked(id, id).await?.is_empty() {
            let page = self.page(id).await.map_err(unread)?;
            if let Some(raw) = page {
                return untaken_view(id, raw);
            }
        }
        Err(NqRefusal::Reclaimed)
    }

    /// The pages of the messages among `ids` that ride in their queue rows; a
    /// message that is gone has none.
    pub(crate) async fn carried_pages(
        &self,
        ids: &[u64],
    ) -> Result<BTreeMap<u64, Bytes>, NqRefusal> {
        let mut pages = BTreeMap::new();
        for id in ids {
            let page = match self.message(*id).await {
                Ok(view) => view.page,
                Err(NqRefusal::Reclaimed) => None,
                Err(refusal) => return Err(refusal),
            };
            pages.extend(page.map(|page| (*id, page)));
        }
        Ok(pages)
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
            match self.sealed(offset, offset.saturating_add(1)).await {
                Ok(pages) => pages,
                Err(RangeReadError::Corrupt(RecordCorruption::Missing { .. }))
                    if self.trimmed_reclaimed().await.is_some_and(|r| offset < r) =>
                {
                    return Ok(None);
                }
                Err(e) => return Err(e),
            }
        } else {
            let unsealed = stream.unsealed.from(offset).take(1);
            unsealed.map(|(at, _, raw)| (*at, raw.clone())).collect()
        };
        Ok(pages.into_iter().find(|p| p.0 == offset).map(|p| p.1))
    }

    /// The live `'H'` row's `reclaimed` boundary when a missing sealed offset
    /// was concurrently trimmed and folded after this snapshot was taken (`Q-7B`).
    async fn trimmed_reclaimed(&self) -> Option<u64> {
        self.engine
            .head_row(&self.hash)
            .await
            .ok()
            .flatten()
            .map(|h| h.reclaimed)
    }

    /// Read sealed lane pages in `[from, sealed_end)`, advancing past any prefix
    /// concurrently trimmed and folded since this snapshot was taken (`Q-7B`).
    async fn sealed_untaken(
        &self,
        from: u64,
        sealed_end: u64,
    ) -> Result<(u64, Vec<(u64, Bytes)>), NqRefusal> {
        if from >= sealed_end {
            return Ok((from, Vec::new()));
        }
        match self.sealed(from, sealed_end).await {
            Ok(pages) if pages.first().is_some_and(|first| first.0 == from) => Ok((from, pages)),
            Ok(_) | Err(RangeReadError::Corrupt(RecordCorruption::Missing { .. })) => {
                let Some(reclaimed) = self.trimmed_reclaimed().await else {
                    return Err(NqRefusal::ReadFailed("a sealed page is missing".to_owned()));
                };
                let std::cmp::Ordering::Greater = reclaimed.cmp(&from) else {
                    return Err(NqRefusal::ReadFailed("a sealed page is missing".to_owned()));
                };
                if reclaimed >= sealed_end {
                    return Ok((reclaimed, Vec::new()));
                }
                let pages = self.sealed(reclaimed, sealed_end).await.map_err(unread)?;
                if pages.first().is_none_or(|first| first.0 != reclaimed) {
                    return Err(NqRefusal::ReadFailed("a sealed page is missing".to_owned()));
                }
                Ok((reclaimed, pages))
            }
            Err(e) => Err(unread(e)),
        }
    }

    /// Add the lane's untaken messages from `from` on to `items`, at most
    /// `limit`, each with its page: the first offset not walked, or `None`
    /// at the lane's end.
    pub(in crate::shard) async fn untaken(
        &self,
        from: u64,
        limit: usize,
        items: &mut BTreeMap<u64, DeliveryView>,
    ) -> Result<Option<u64>, NqRefusal> {
        let from = from.max(self.state.frontier);
        let stream = self.stream().await.map_err(internal)?;
        let (from, sealed) = self.sealed_untaken(from, stream.sealed).await?;
        let unsealed = stream.unsealed.from(from);
        let unsealed = unsealed.map(|(offset, _, raw)| (*offset, raw.clone()));
        let pages: Vec<(u64, Bytes)> = sealed.into_iter().chain(unsealed).collect();
        let last = pages.last().map_or(from, |page| page.0);
        let passed = self.marked(from, last).await?;
        let (mut due, mut taken) = (from, 0);
        for (offset, raw) in pages {
            // The sealed read ended at its budget, or the page is full.
            if offset != due || taken == limit {
                return Ok(Some(due));
            }
            due = due.saturating_add(1);
            if !passed.contains(&offset) {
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
        let handle = self.engine.stream_handle(self.hash).await?;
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
            let tail = match self.log.get(tail_key(&self.hash)).await? {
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

    /// The delivery the message `id`'s own row names: a retrying or failed
    /// one, or a lease that was extended.
    async fn delivery(&self, id: u64) -> Result<Option<DeliveryView>, NqRefusal> {
        let key = keys::by_offset(&self.hash, keys::DELIVERY, id);
        let Some(raw) = self.row(key).await? else {
            return Ok(None);
        };
        match DeliveryRow::decode(&raw).map_err(internal)? {
            DeliveryRow::Unleased(d) => Ok(Some(DeliveryView::of(id, &d))),
            DeliveryRow::Extended { deadline, .. } => self.lease(id, deadline).await.map(Some),
        }
    }

    /// The open lease of the message `id`, which ends at `deadline`.
    async fn lease(&self, id: u64, deadline: i64) -> Result<DeliveryView, NqRefusal> {
        let key = keys::by_time(&self.hash, keys::LEASES, deadline, id);
        let raw = self.row(key).await?;
        let raw = raw.ok_or_else(|| internal(format!("queue lease {id} missing")))?;
        let lease = Delivery::decode_lease(deadline, &raw).map_err(internal)?;
        Ok(DeliveryView::of(id, &lease))
    }

    /// The open leases of messages from the id `from` on, the `limit` lowest.
    async fn leased(
        &self,
        from: u64,
        limit: usize,
    ) -> Result<BTreeMap<u64, DeliveryView>, NqRefusal> {
        let mut out = BTreeMap::new();
        for (id, deadline) in self.leases().await?.range(from..).take(limit) {
            out.insert(*id, self.lease(*id, *deadline).await?);
        }
        Ok(out)
    }

    /// Every open lease's deadline, by its message's id: at most `maxInFlight`.
    async fn leases(&self) -> Result<&BTreeMap<u64, i64>, NqRefusal> {
        let read = || async {
            let open = usize::try_from(self.state.leased).unwrap_or(usize::MAX);
            let mut from = keys::family(&self.hash, keys::LEASES);
            let prefix = from.len();
            let floor = u64::try_from(self.state.floors.leases).unwrap_or(0);
            from.extend_from_slice(&floor.to_be_bytes());
            let rows = self.rows(keys::LEASES, from, open).await?.into_iter();
            Ok(rows
                .filter_map(|(key, _)| keys::decode_time_key(prefix, &key))
                .map(|(deadline, id)| (id, deadline))
                .collect())
        };
        self.leases.get_or_try_init(read).await
    }

    /// The untaken scheduled message `id`, whose row says it is due at `at`,
    /// with its page when its entry carries it.
    async fn entry(&self, id: u64, at: &[u8]) -> Result<DeliveryView, NqRefusal> {
        let at = <[u8; 8]>::try_from(at).map_err(|_| internal("queue scheduled offset row"))?;
        let at = i64::from_le_bytes(at);
        let entry = self
            .row(keys::by_time(&self.hash, keys::AVAIL, at, id))
            .await?
            .ok_or_else(|| internal(format!("scheduled entry {id} missing")))?;
        let (facts, page) = decode_scheduled(at, &entry).map_err(internal)?;
        let page = (!page.is_empty()).then(|| Bytes::copy_from_slice(page));
        Ok(DeliveryView::pending(id, &facts, page))
    }

    /// The offsets of `[from, to]` the lane's frontier passes without taking:
    /// scheduled messages' and cancelled ones'.
    async fn marked(&self, from: u64, to: u64) -> Result<BTreeSet<u64>, NqRefusal> {
        let mut out = BTreeSet::new();
        if self.state.cleanup_markers == 0 {
            return Ok(out);
        }
        for family in [keys::SKIP_SCHEDULED, keys::CANCELLED] {
            let start = keys::by_offset(&self.hash, family, from);
            let prefix = keys::family(&self.hash, family).len();
            let end = past(keys::by_offset(&self.hash, family, to));
            let rows = self.rows_to(start, end, usize::MAX).await?.into_iter();
            out.extend(rows.filter_map(|(key, _)| keys::decode_offset_key(prefix, &key)));
        }
        Ok(out)
    }

    async fn row(&self, key: Vec<u8>) -> Result<Option<Bytes>, NqRefusal> {
        self.log.get(key).await.map_err(internal)
    }

    /// Up to `limit` retrying (open) deliveries from `from` on, skipping
    /// `Failed` and `Extended` rows in `keys::DELIVERY` without counting them
    /// toward `limit` (`Q-7A`).
    pub(in crate::shard) async fn retrying_from(
        &self,
        from: u64,
        limit: usize,
    ) -> Result<Vec<(u64, DeliveryView)>, NqRefusal> {
        if self.state.retrying == 0 {
            return Ok(Vec::new());
        }
        let start = keys::by_offset(&self.hash, keys::DELIVERY, from);
        let end = keys::family_end(&self.hash, keys::DELIVERY);
        let prefix = keys::family(&self.hash, keys::DELIVERY).len();
        let options = crate::native_queue::scan_options();
        let mut scan = self
            .log
            .scan_with_options(start..end, &options)
            .await
            .map_err(internal)?;
        let mut out = Vec::new();
        while out.len() < limit
            && let Some(row) = scan.next().await.map_err(internal)?
        {
            let Some(id) = keys::decode_offset_key(prefix, &row.key) else {
                continue;
            };
            if let DeliveryRow::Unleased(d) = DeliveryRow::decode(&row.value).map_err(internal)?
                && matches!(d.state, DState::Retrying { .. })
            {
                out.push((id, DeliveryView::of(id, &d)));
            }
        }
        Ok(out)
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
    pub(in crate::shard) async fn rows(
        &self,
        family: u8,
        from: Vec<u8>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>, NqRefusal> {
        self.rows_to(from, keys::family_end(&self.hash, family), limit)
            .await
    }

    /// Up to `limit` rows with keys in `[from, to)`.
    async fn rows_to(
        &self,
        from: Vec<u8>,
        to: Vec<u8>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>, NqRefusal> {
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

/// An untaken lane message as a pending view: its facts are its page's.
fn untaken_view(offset: u64, raw: Bytes) -> Result<DeliveryView, NqRefusal> {
    let page = CheckedPage::admit(raw.clone(), offset)
        .map_err(|e| internal(format!("queue page {offset}: {e:?}")))?;
    let facts = MessageFacts {
        enqueued_at: page.ts_ms(),
        available_at: page.ts_ms(),
        bytes: u32::try_from(raw.len()).unwrap_or(u32::MAX),
    };
    Ok(DeliveryView::pending(offset, &facts, Some(raw)))
}

fn unread(error: RangeReadError) -> NqRefusal {
    NqRefusal::ReadFailed(slatedb::Error::from(error).to_string())
}
