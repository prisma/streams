//! The lane (S3b-DESIGN §4): an untaken immediate message has no row. The
//! frontier stands at the lowest immediate offset not yet processed for its
//! first delivery and walks the queue's pages from there; a marker row names
//! each offset at or past it that it passes without leasing, a scheduled
//! message's or a cancelled one's. Every offset below the frontier is resolved
//! (no row) or referenced (a lease, a delivery, a scheduled entry).
//!
//! The committer reads a page's clear header only: its offset, time and
//! length. The envelope is sealed under a key that only requests carry.
use super::super::CommitTransaction;
use super::super::overlay::StreamOverlay;
use super::stage::NativeStage;
use crate::native_queue::frontier::Marks;
use crate::native_queue::{NqRefusal, keys};

/// A page at or past the frontier, as the committer reads it.
pub(super) struct LanePage {
    pub offset: u64,
    /// Its send time (the header's `ts_ms`): an immediate message's
    /// `availableAt`.
    pub ts: i64,
    pub raw: bytes::Bytes,
    pub marks: Marks,
}

impl LanePage {
    /// The stored page's length, what the queued gauges count.
    pub(super) fn bytes(&self) -> u32 {
        u32::try_from(self.raw.len()).unwrap_or(u32::MAX)
    }
}

impl CommitTransaction<'_> {
    /// Mark the offset `offset` for the frontier with a row of `fam`
    /// (`keys::CANCELLED`, `keys::SKIP_SCHEDULED`).
    pub(super) fn nq_mark(&mut self, hash: &[u8; 16], st: &mut NativeStage, fam: u8, offset: u64) {
        self.nq_put(st, keys::by_offset(hash, fam, offset), Vec::new());
        st.state.cleanup_markers += 1;
    }

    /// The frontier passed a marked offset.
    pub(super) fn nq_unmark(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        fam: u8,
        offset: u64,
    ) {
        self.nq_delete(st, keys::by_offset(hash, fam, offset));
        st.state.cleanup_markers = st.state.cleanup_markers.saturating_sub(1);
    }

    /// Whether the frontier will pass `offset` without leasing it.
    pub(super) async fn nq_is_marked(
        &self,
        hash: &[u8; 16],
        st: &NativeStage,
        offset: u64,
    ) -> Result<bool, NqRefusal> {
        if st.state.cleanup_markers == 0 {
            return Ok(false);
        }
        for fam in [keys::SKIP_SCHEDULED, keys::CANCELLED] {
            let row = self.nq_get(st, &keys::by_offset(hash, fam, offset)).await;
            if row.map_err(NqRefusal::Internal)?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The offsets of `fam`'s markers in `[from, to]`, ascending; nothing is
    /// read of a queue that has no marker.
    pub(super) async fn nq_marked(
        &self,
        hash: &[u8; 16],
        st: &NativeStage,
        fam: u8,
        span: (u64, u64),
    ) -> Result<Vec<u64>, NqRefusal> {
        if st.state.cleanup_markers == 0 {
            return Ok(Vec::new());
        }
        let (from, to) = span;
        let range = (
            keys::by_offset(hash, fam, from),
            keys::by_offset(hash, fam, to.saturating_add(1)),
        );
        let rows = self.nq_scan(st, range, usize::MAX).await;
        let prefix = keys::family(hash, fam).len();
        let rows = rows.map_err(NqRefusal::Internal)?.into_iter();
        Ok(rows
            .filter_map(|(key, _)| keys::decode_offset_key(prefix, &key))
            .collect())
    }

    /// The lane's run from the frontier (`nq_lane_run`), each page with its
    /// markers.
    pub(super) async fn nq_lane(
        &self,
        local: &StreamOverlay,
        st: &NativeStage,
        prepared: &[(u64, bytes::Bytes)],
        limit: usize,
    ) -> Result<Vec<LanePage>, NqRefusal> {
        let (hash, from) = (&local.handle.hash, st.state.frontier);
        let mut pages = Self::nq_lane_run(local, prepared, from, limit)?;
        let Some(last) = pages.last().map(|page| page.offset) else {
            return Ok(pages);
        };
        let span = (from, last);
        let skipped = self.nq_marked(hash, st, keys::SKIP_SCHEDULED, span).await?;
        let cancelled = self.nq_marked(hash, st, keys::CANCELLED, span).await?;
        for page in &mut pages {
            page.marks = Marks {
                scheduled: skipped.binary_search(&page.offset).is_ok(),
                cancelled: cancelled.binary_search(&page.offset).is_ok(),
            };
        }
        Ok(pages)
    }

    /// Up to `limit` of the queue stream's unsealed pages from `from` on,
    /// in offset order: the pages its handle holds, then the group's own
    /// (S3b-DESIGN §6.1). A sealed offset (below the boundary) is not among
    /// them. A page whose header does not name its own offset is refused:
    /// the committer never serves a page it cannot place.
    pub(super) fn nq_lane_pages(
        local: &StreamOverlay,
        from: u64,
        limit: usize,
    ) -> Result<Vec<LanePage>, NqRefusal> {
        let st = local
            .handle
            .state
            .lock()
            .map_err(|_| NqRefusal::Internal("a queue stream's state is poisoned".into()))?;
        let group = local.frames.pending.iter().filter(|p| p.1 >= from);
        let mut out = Vec::new();
        for (first, _, raw) in st.pending.from(from).chain(group).take(limit) {
            let checked = crate::crypto_page::CheckedPage::admit(raw.clone(), *first)
                .map_err(|e| NqRefusal::Internal(format!("queue page {first}: {e:?}")))?;
            out.push(LanePage {
                offset: *first,
                ts: checked.ts_ms(),
                raw: raw.clone(),
                marks: Marks::default(),
            });
        }
        Ok(out)
    }

    /// The lane's run from `from`: the pages prepared outside the
    /// committer below the stream's sealed boundary, then its unsealed ones
    /// (`nq_lane_pages`), at most `limit`, in offset order and without a gap
    /// (S3b-DESIGN §6.2, §6.3). The run ends at the first offset it holds no
    /// page for, so no walk steps over a message; a prepared page is served
    /// only at the offset its header names, and one behind `from` is dropped.
    pub(super) fn nq_lane_run(
        local: &StreamOverlay,
        prepared: &[(u64, bytes::Bytes)],
        from: u64,
        limit: usize,
    ) -> Result<Vec<LanePage>, NqRefusal> {
        let sealed = local.fields.absorbed;
        let mut out = Vec::new();
        let mut expect = from;
        for (offset, raw) in prepared.iter().filter(|(o, _)| (from..sealed).contains(o)) {
            if out.len() >= limit || *offset != expect {
                return Ok(out);
            }
            let checked = crate::crypto_page::CheckedPage::admit(raw.clone(), *offset)
                .map_err(|e| NqRefusal::Internal(format!("queue page {offset}: {e:?}")))?;
            out.push(LanePage {
                offset: *offset,
                ts: checked.ts_ms(),
                raw: raw.clone(),
                marks: Marks::default(),
            });
            expect += 1;
        }
        if expect < sealed || out.len() >= limit {
            return Ok(out);
        }
        for page in Self::nq_lane_pages(local, expect, limit - out.len())? {
            if page.offset != expect {
                break;
            }
            out.push(page);
            expect += 1;
        }
        Ok(out)
    }

    /// Move the frontier one offset on, past `page`, and set when the lane
    /// next expires: the following page's time when the caller has it,
    /// else this one's (a lower bound: send times never fall), or none
    /// when the lane is now empty.
    pub(super) fn nq_advance(
        st: &mut NativeStage,
        page: &LanePage,
        following: Option<i64>,
        next: u64,
    ) {
        st.state.frontier = page.offset + 1;
        st.state.lane_expire_at = if st.state.frontier >= next {
            0
        } else {
            following
                .unwrap_or(page.ts)
                .saturating_add(st.state.cfg.retention_ms)
        };
        st.state_dirty = true;
    }
}
