//! Durable collection scan snapshots and bounded page progress. The caller
//! verifies/signs the cursor; this owner freezes and executes its segment plan.
use super::read::{PlainBatch, ReadFailure, ReadPlan, ReadRange, ReadService};
use crate::crypto::StreamKey;
use crate::product_cursor::ScanCursor;
use crate::registry::StreamDesc;
use crate::registry::replaced::lineage_archive::LineageScope;
use crate::shard_directory::{Adoption, ResolveError};

/// Archived segments loaded on demand per scan window (one archive page max).
const SCAN_ARCHIVE_WINDOW: u32 = 128;

#[derive(Clone)]
pub(crate) struct ScanCommand {
    pub descriptor: StreamDesc,
    pub key: StreamKey,
    pub cursor: Option<ScanCursor>,
    pub max_bytes: usize,
    pub now_ms: i64,
    pub lifetime_ms: i64,
}
pub(crate) struct ScanOutcome {
    pub records: PlainBatch,
    pub continuation: Option<ScanCursor>,
}

fn scan_archive_scope(seg_id: u32, frontier_next_seg_id: u32) -> LineageScope {
    let hi = seg_id
        .saturating_add(SCAN_ARCHIVE_WINDOW - 1)
        .min(frontier_next_seg_id.saturating_sub(1));
    LineageScope::range(seg_id, hi)
}

fn live_end_of(cursor: &ScanCursor, seg_id: u32) -> Option<u64> {
    cursor
        .live_ends
        .binary_search_by_key(&seg_id, |(id, _)| *id)
        .ok()
        .map(|idx| cursor.live_ends[idx].1)
}

fn has_archived_segment(desc: &StreamDesc, seg_id: u32) -> bool {
    desc.archive_pages()
        .iter()
        .any(|p| p.lo_seg_id <= seg_id && seg_id <= p.hi_seg_id)
}

/// Bounded-window lineage view for a single `:scan` page: keeps at most one
/// `SCAN_ARCHIVE_WINDOW` slice of archived segments attached to `base`.
struct ScanView<'a> {
    base: &'a StreamDesc,
    current: StreamDesc,
}

impl<'a> ScanView<'a> {
    fn new(base: &'a StreamDesc) -> Self {
        Self {
            base,
            current: base.clone(),
        }
    }

    fn descriptor(&self) -> &StreamDesc {
        &self.current
    }

    async fn ensure(
        &mut self,
        registry: &crate::registry::Registry,
        seg_id: u32,
        frontier_next_seg_id: u32,
    ) -> Result<(), ReadFailure> {
        let Some(map) = self.current.segments.as_ref() else {
            return if seg_id == 0 {
                Ok(())
            } else {
                Err(ReadFailure::InvalidCursor)
            };
        };
        if map.get(seg_id).is_some() {
            return Ok(());
        }
        if !has_archived_segment(self.base, seg_id) {
            return Err(ReadFailure::InvalidCursor);
        }
        let scope = scan_archive_scope(seg_id, frontier_next_seg_id);
        self.current = registry
            .lineage_view(self.base.clone(), scope)
            .await
            .map_err(|e| ReadFailure::Storage(e.into()))?;
        self.current
            .segments
            .as_ref()
            .and_then(|m| m.get(seg_id))
            .map(|_| ())
            .ok_or(ReadFailure::InvalidCursor)
    }

    async fn segment_end(
        &mut self,
        registry: &crate::registry::Registry,
        cursor: &ScanCursor,
        seg_id: u32,
    ) -> Result<u64, ReadFailure> {
        if let Some(end) = live_end_of(cursor, seg_id) {
            if cursor.current_offset < end {
                self.ensure(registry, seg_id, cursor.frontier_next_seg_id)
                    .await?;
            }
            return Ok(end);
        }
        self.ensure(registry, seg_id, cursor.frontier_next_seg_id)
            .await?;
        self.current
            .segments
            .as_ref()
            .and_then(|m| m.get(seg_id))
            .and_then(|s| s.sealed_next_offset)
            .ok_or(ReadFailure::InvalidCursor)
    }
}

/// Mutable scan-page state shared across segment steps.
struct ScanProgress<'a> {
    key: &'a StreamKey,
    cursor: &'a mut ScanCursor,
    records: &'a mut PlainBatch,
    budget: &'a mut super::read_budget::PageBudget,
}

impl ReadService {
    pub(crate) async fn execute_scan(
        &self,
        command: ScanCommand,
    ) -> Result<ScanOutcome, ReadFailure> {
        let desc = &command.descriptor;
        if !super::creation::desc_alive(desc) {
            return Err(ReadFailure::Missing);
        }
        if desc.init.is_some() {
            return Err(ReadFailure::Creating);
        }
        if command.key.fingerprint(&desc.epoch()) != desc.key_fingerprint {
            return Err(ReadFailure::WrongKey);
        }
        let mut cursor = match command.cursor {
            Some(cursor) => cursor,
            None => {
                self.snapshot_scan(desc, &command.key, command.now_ms, command.lifetime_ms)
                    .await?
            }
        };
        let mut view = ScanView::new(desc);
        let mut budget = super::read_budget::PageBudget::new(command.max_bytes);
        let mut records = PlainBatch::default();
        let start_seg = cursor.current_seg_id;
        for segment in start_seg..cursor.frontier_next_seg_id {
            if budget.full() {
                break;
            }
            cursor.current_seg_id = segment;
            let end = view.segment_end(&self.registry, &cursor, segment).await?;
            let mut progress = ScanProgress {
                key: &command.key,
                cursor: &mut cursor,
                records: &mut records,
                budget: &mut budget,
            };
            if !self
                .scan_one_segment(view.descriptor(), segment, end, &mut progress)
                .await?
            {
                break;
            }
            cursor.current_seg_id = segment + 1;
            cursor.current_offset = 0;
        }
        let complete = cursor.current_seg_id >= cursor.frontier_next_seg_id;
        Ok(ScanOutcome {
            records,
            continuation: (!complete).then_some(cursor),
        })
    }

    /// Drain `segment` up to `end`; returns `true` when the segment is finished
    /// and the caller should advance to `segment + 1`.
    async fn scan_one_segment(
        &self,
        desc: &StreamDesc,
        segment: u32,
        end: u64,
        progress: &mut ScanProgress<'_>,
    ) -> Result<bool, ReadFailure> {
        if progress.cursor.current_offset >= end {
            return Ok(true);
        }
        let page = self
            .read_scan_span(
                desc,
                progress.key,
                segment,
                ReadRange::bounded(progress.cursor.current_offset, end),
                progress.budget.remaining(),
            )
            .await?;
        let consumed = page
            .scanned_through(progress.cursor.current_offset)
            .min(end);
        if page.completed && page.end < end {
            return Err(ReadFailure::Storage(
                "durable scan snapshot frontier is no longer readable".into(),
            ));
        }
        let before = progress.cursor.current_offset;
        let admission =
            progress
                .records
                .append_selected(page.recs, before..end, None, progress.budget, 0);
        if let Some(withheld) = admission.withheld {
            progress.cursor.current_offset = withheld;
            return Ok(false);
        }
        progress.cursor.current_offset = if page.completed { end } else { consumed };
        Ok(progress.cursor.current_offset >= end)
    }
    async fn snapshot_scan(
        &self,
        desc: &StreamDesc,
        key: &StreamKey,
        now_ms: i64,
        lifetime_ms: i64,
    ) -> Result<ScanCursor, ReadFailure> {
        let frontier_next_seg_id = desc.segments.as_ref().map_or(1, |map| map.next_seg_id);
        let spans = super::read::ReadTopology::new(desc, None).spans;
        let mut live_ends = Vec::new();
        for span in spans {
            if span.sealed_next_offset.is_some() {
                continue;
            }
            let end = match self
                .shards
                .resolve_routed(&desc.segment_route(&span), Adoption::External)
                .await
            {
                Ok(engine) => {
                    let identity = desc.dynamic_segment_identity(span.seg_id);
                    let handle = engine
                        .read_handle(identity)
                        .await
                        .map_err(ReadFailure::Storage)?;
                    handle
                        .state
                        .lock()
                        .map_err(|_| ReadFailure::Storage("stream state poisoned".into()))?
                        .durable
                        .next
                }
                Err(ResolveError::NotOwner { owner, .. }) => {
                    self.remote_scan_span(
                        desc,
                        key,
                        span.seg_id,
                        ReadRange::open(u64::MAX),
                        4096,
                        &owner,
                    )
                    .await?
                    .end
                }
                Err(error) => return Err(ReadFailure::Resolve(error)),
            };
            live_ends.push((span.seg_id, end));
        }
        Ok(ScanCursor {
            epoch: desc.epoch(),
            frontier_next_seg_id,
            live_ends,
            current_seg_id: 0,
            current_offset: 0,
            expires_at_ms: now_ms.saturating_add(lifetime_ms),
        })
    }
    /// A scan names one physical segment. It does not inherit replay's hop or
    /// live-wait semantics; its frozen cursor owns the next segment decision.
    #[expect(
        clippy::too_many_arguments,
        reason = "ReadService::read_scan_span; a scan names the descriptor, key, segment, range and budget the frozen cursor resolved; a request struct would restate the cursor"
    )]
    async fn read_scan_span(
        &self,
        desc: &StreamDesc,
        key: &StreamKey,
        segment: u32,
        range: ReadRange,
        budget: usize,
    ) -> Result<super::read::ReadPage, ReadFailure> {
        let route = desc
            .segment_route_by_id(segment)
            .ok_or(ReadFailure::InvalidCursor)?;
        let engine = match self.shards.resolve_routed(&route, Adoption::External).await {
            Ok(engine) => engine,
            Err(ResolveError::NotOwner { owner, .. }) => {
                return self
                    .remote_scan_span(desc, key, segment, range, budget, &owner)
                    .await;
            }
            Err(error) => return Err(ReadFailure::Resolve(error)),
        };
        let identity = desc.dynamic_segment_identity(segment);
        let handle = engine
            .stream_handle(identity)
            .await
            .map_err(|e| ReadFailure::Storage(e.into()))?;
        self.keys.put(identity, key.clone(), desc.epoch());
        ReadPlan::segment(
            key,
            &desc.epoch(),
            &handle,
            &engine,
            range,
            None,
            budget,
            crate::shard::Deliver::Durable,
        )
        .execute()
        .await
        .map_err(ReadFailure::Storage)
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "ReadService::remote_scan_span; a remote scan names the descriptor, key, segment, range, budget and owner the frozen cursor resolved; a request struct would restate the cursor"
    )]
    async fn remote_scan_span(
        &self,
        desc: &StreamDesc,
        key: &StreamKey,
        segment: u32,
        range: ReadRange,
        budget: usize,
        owner: &str,
    ) -> Result<super::read::ReadPage, ReadFailure> {
        use base64::Engine;
        let target = super::read_remote::InternalTarget::of(desc, segment)
            .ok_or(ReadFailure::InvalidCursor)?;
        super::read_remote::remote_span_page(
            &self.peer,
            owner,
            desc,
            &target,
            range,
            budget,
            &base64::engine::general_purpose::STANDARD.encode(key.0),
        )
        .await
        .map(|page| page.out)
        .map_err(ReadFailure::Remote)
    }
}

#[cfg(test)]
mod tests {
    use super::{ScanView, has_archived_segment, live_end_of, scan_archive_scope};
    use crate::application::read::ReadFailure;
    use crate::product_cursor::ScanCursor;
    use crate::registry::replaced::lineage_archive::LineageScope;
    use crate::segmap::{KEYSPACE_END, SegmentMap};
    use std::sync::Arc;

    #[test]
    fn scan_archive_scope_and_live_end_boundaries() {
        assert_eq!(scan_archive_scope(0, 500), LineageScope::range(0, 127));
        assert_eq!(scan_archive_scope(100, 150), LineageScope::range(100, 149));
        assert_eq!(scan_archive_scope(0, 1), LineageScope::range(0, 0));
        let cursor = ScanCursor {
            epoch: [1; 16],
            frontier_next_seg_id: 10,
            live_ends: vec![(2, 11), (7, 29)],
            current_seg_id: 0,
            current_offset: 0,
            expires_at_ms: 0,
        };
        assert_eq!(live_end_of(&cursor, 2), Some(11));
        assert_eq!(live_end_of(&cursor, 7), Some(29));
        assert_eq!(live_end_of(&cursor, 3), None);
    }

    async fn seed_two_archive_pages(
        reg: &crate::registry::Registry,
    ) -> (crate::registry::StreamDesc, u32) {
        let base = crate::sse::feed::tests::test_desc("scan-view");
        let route = base.route_hash().0;
        let mut persisted = base.to_persisted();
        let sref = persisted.project_id.stream_ref(&persisted.name);
        let epoch = persisted.stream_epoch.clone();
        let mut map = SegmentMap::initial("", 1);
        let mut live = 0u32;
        for _ in 0..43u32 {
            let (a, b) = map
                .split(live, KEYSPACE_END / 2, 7, route, route, 2)
                .unwrap();
            live = map.merge(a, b, 9, 11, route, 2).unwrap();
        }
        persisted.segments = Some(map);
        reg.create(persisted).await.unwrap();
        assert!(reg.archive_lineage(&sref, &epoch).await.unwrap().is_some());
        let mut map = reg
            .get(&sref)
            .await
            .unwrap()
            .unwrap()
            .segments
            .clone()
            .unwrap();
        for _ in 0..43u32 {
            let (a, b) = map
                .split(live, KEYSPACE_END / 2, 7, route, route, 2)
                .unwrap();
            live = map.merge(a, b, 9, 11, route, 2).unwrap();
        }
        reg.cas_update(&sref, |d| {
            d.segments = Some(map.clone());
            true
        })
        .await
        .unwrap();
        reg.invalidate(&sref);
        assert!(reg.archive_lineage(&sref, &epoch).await.unwrap().is_some());
        (reg.get(&sref).await.unwrap().unwrap(), live)
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn scan_view_enforces_live_ends_precedence_windowed_archive_and_fail_closed() {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("cell-scan-view").unwrap();
        let reg = crate::registry::Registry::new(store, &cell);
        let (desc, live) = seed_two_archive_pages(&reg).await;
        assert_eq!(desc.archive_pages().len(), 2);
        let (p0, p1) = (&desc.archive_pages()[0], &desc.archive_pages()[1]);
        assert!(has_archived_segment(&desc, p0.lo_seg_id));
        assert!(has_archived_segment(&desc, p0.hi_seg_id));
        assert!(!has_archived_segment(&desc, live));

        let frontier = desc.segments.as_ref().unwrap().next_seg_id;
        let mut cursor = ScanCursor {
            epoch: desc.epoch(),
            frontier_next_seg_id: frontier,
            live_ends: vec![(p0.lo_seg_id, 3), (p1.lo_seg_id, 0)],
            current_seg_id: p0.lo_seg_id,
            current_offset: 0,
            expires_at_ms: i64::MAX,
        };
        let mut view = ScanView::new(&desc);
        assert_eq!(
            view.segment_end(&reg, &cursor, p0.lo_seg_id).await.unwrap(),
            3
        );
        assert!(
            view.descriptor()
                .segments
                .as_ref()
                .unwrap()
                .get(p0.hi_seg_id)
                .is_some()
        );
        assert!(
            view.descriptor()
                .segments
                .as_ref()
                .unwrap()
                .get(p1.lo_seg_id)
                .is_none()
        );
        assert_eq!(
            view.segment_end(&reg, &cursor, p1.lo_seg_id).await.unwrap(),
            0
        );
        assert!(
            view.descriptor()
                .segments
                .as_ref()
                .unwrap()
                .get(p1.lo_seg_id)
                .is_none()
        );
        assert!(
            view.segment_end(&reg, &cursor, p1.lo_seg_id + 1)
                .await
                .unwrap()
                > 0
        );
        assert!(
            view.descriptor()
                .segments
                .as_ref()
                .unwrap()
                .get(p1.lo_seg_id + 1)
                .is_some()
        );
        assert!(matches!(
            view.segment_end(&reg, &cursor, live).await,
            Err(ReadFailure::InvalidCursor)
        ));
        cursor.frontier_next_seg_id = frontier + 5;
        assert!(matches!(
            view.segment_end(&reg, &cursor, frontier + 1).await,
            Err(ReadFailure::InvalidCursor)
        ));
        let unmapped = crate::sse::feed::tests::test_desc("unmapped-scan");
        let mut uview = ScanView::new(&unmapped);
        let ucursor = ScanCursor {
            epoch: unmapped.epoch(),
            frontier_next_seg_id: 2,
            live_ends: vec![(1, 5)],
            current_seg_id: 0,
            current_offset: 0,
            expires_at_ms: i64::MAX,
        };
        assert!(matches!(
            uview.segment_end(&reg, &ucursor, 0).await,
            Err(ReadFailure::InvalidCursor)
        ));
        assert!(matches!(
            uview.segment_end(&reg, &ucursor, 1).await,
            Err(ReadFailure::InvalidCursor)
        ));
    }
}
