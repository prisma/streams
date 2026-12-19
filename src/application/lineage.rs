//! A routing key's lineage: the ordered chain of segments that ever owned
//! the key, from the descriptor's map and its archive pages.
//!
//! The contract every per-key walk (keyed history, lane resolution,
//! consumer order) builds on:
//!
//! - **Linear per key.** At any moment exactly one segment owns a key, and
//!   a merge child's other parent never contains the key's point, so the
//!   segments whose range contains the point form a chain, never a tree.
//! - **Allocation order is commit order.** Every predecessor seals before
//!   its successor accepts an append, and a successor's id exceeds its
//!   predecessors', so the chain in ascending segment id is the order the
//!   key's records were committed in. Wall clocks order nothing.
//! - **Immutable history.** A sealed span is `[0, end)` forever, so
//!   anything derived from it is final and can be walked in either
//!   direction and cached without revalidation.
//! - **Positions** are `(seg_id, offset)`, as `ReadPosition` carries them.
//!
//! A sealed segment that never took a record holds none of the key's
//! history and is left out of the chain. A caller must not read
//! `desc.segments` for a key's history: the map holds the live segments
//! and their parents only, and older spans are in the archive.
use crate::registry::replaced::lineage_archive::ArchivePage;
use crate::registry::{Registry, StreamDesc};
use crate::segmap::{ArchivePageRef, SegmentDesc};

/// Where a span ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SpanEnd {
    /// Sealed: the span is `[0, end)` forever.
    Sealed(u64),
    /// The segment the key's appends land on now.
    Live,
}

/// One segment of a key's chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    pub seg_id: u32,
    /// The segment's engine identity.
    pub identity: [u8; 16],
    /// The shard route its rows live under; ownership follows the route.
    pub route: [u8; 16],
    pub end: SpanEnd,
}

/// The engine identity of `segment`, a segment of `desc`'s incarnation
/// that its map may have archived: what `dynamic_segment_identity` derives
/// for a resident one, from the segment's own route.
fn identity_of(desc: &StreamDesc, segment: &SegmentDesc) -> [u8; 16] {
    if segment.seg_id == 0 {
        return desc.storage_hash();
    }
    let route = crate::crypto::RouteHash(desc.segment_route(segment));
    let stream = desc.sref();
    let identity =
        crate::crypto::SegmentHash::for_segment(&stream, &desc.stream_epoch, segment.seg_id);
    crate::keyspace::entity_hash(&route, &identity).bytes()
}

impl Span {
    fn of(desc: &StreamDesc, segment: &SegmentDesc) -> Self {
        Span {
            seg_id: segment.seg_id,
            identity: identity_of(desc, segment),
            route: desc.segment_route(segment),
            end: segment
                .sealed_next_offset
                .map_or(SpanEnd::Live, SpanEnd::Sealed),
        }
    }
}

/// A key's chain, oldest span first.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum KeyLineage {
    /// A stream that never split: its one segment, with nothing allocated.
    Single(Span),
    Chain(Chain),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Chain {
    point: u64,
    /// The spans known so far, oldest first.
    spans: Vec<Span>,
    /// Archive pages not loaded yet, oldest first; they are loaded newest
    /// first, so the known spans are always a suffix of the chain.
    archived: Vec<ArchivePageRef>,
}

impl KeyLineage {
    /// The chain of `routing_key` as the descriptor's map knows it: the
    /// live segment and every resident ancestor. `is_whole` says whether
    /// older spans are still in the archive.
    pub(crate) fn of(desc: &StreamDesc, routing_key: &str) -> Self {
        let Some(map) = desc.segments.as_ref() else {
            let only = desc.resolve_segment(routing_key);
            return Self::Single(Span {
                seg_id: only.seg_id,
                identity: only.identity,
                route: only.shard_route,
                end: SpanEnd::Live,
            });
        };
        let point = StreamDesc::key_point(routing_key);
        let mut chain = Chain {
            point,
            spans: Vec::new(),
            archived: map.archive_pages.clone(),
        };
        chain.prepend(desc, &map.segments);
        Self::Chain(chain)
    }

    /// The spans known so far, oldest first.
    pub(crate) fn spans(&self) -> &[Span] {
        match self {
            Self::Single(span) => std::slice::from_ref(span),
            Self::Chain(chain) => &chain.spans,
        }
    }

    /// Whether the chain reaches back to the key's first span: nothing of
    /// it is left in the archive. (Test-only until Part B's keyed reader,
    /// its first caller outside the tests, is wired in Wave 2.)
    #[cfg(test)]
    pub(crate) fn is_whole(&self) -> bool {
        match self {
            Self::Single(_) => true,
            Self::Chain(chain) => chain.archived.is_empty(),
        }
    }

    /// Load the newest archive page not loaded yet and put its spans of
    /// this key before the known ones. Returns whether a page was loaded.
    pub(crate) async fn load_older(
        &mut self,
        registry: &Registry,
        desc: &StreamDesc,
    ) -> Result<bool, object_store::Error> {
        let Self::Chain(chain) = self else {
            return Ok(false);
        };
        let Some(named) = chain.archived.last() else {
            return Ok(false);
        };
        let page: std::sync::Arc<ArchivePage> = registry.lineage_page(desc, named).await?;
        chain.archived.pop();
        chain.prepend(desc, &page.segments);
        Ok(true)
    }

    /// The whole chain, every archive page loaded.
    pub(crate) async fn whole(
        mut self,
        registry: &Registry,
        desc: &StreamDesc,
    ) -> Result<Self, object_store::Error> {
        while self.load_older(registry, desc).await? {}
        Ok(self)
    }

    /// The known spans grouped by `owner_of`, each group oldest first and
    /// the groups in the order their first span appears: a history query
    /// costs one call per owner, not one per span. (Test-only until Part
    /// B's keyed reader, its first caller outside the tests, is wired in
    /// Wave 2.)
    #[cfg(test)]
    pub(crate) fn by_owner<O: PartialEq>(
        &self,
        owner_of: impl Fn(&Span) -> O,
    ) -> Vec<(O, Vec<Span>)> {
        let mut groups: Vec<(O, Vec<Span>)> = Vec::new();
        for span in self.spans() {
            let owner = owner_of(span);
            match groups.iter_mut().find(|(known, _)| *known == owner) {
                Some((_, spans)) => spans.push(*span),
                None => groups.push((owner, vec![*span])),
            }
        }
        groups
    }
}

impl Chain {
    /// Put the spans of this key among `segments` into the chain, keeping
    /// it in ascending segment id.
    fn prepend(&mut self, desc: &StreamDesc, segments: &[SegmentDesc]) {
        let holds_history = |s: &&SegmentDesc| s.sealed_next_offset != Some(0);
        let of_key = segments.iter().filter(|s| s.contains(self.point));
        let mut spans: Vec<Span> = of_key
            .filter(holds_history)
            .map(|s| Span::of(desc, s))
            .collect();
        spans.append(&mut self.spans);
        spans.sort_by_key(|span| span.seg_id);
        self.spans = spans;
    }
}

#[cfg(test)]
mod tests {
    use super::{KeyLineage, Span, SpanEnd};
    use crate::registry::StreamDesc;
    use crate::segmap::{KEYSPACE_END, SegmentMap};

    fn desc_with(map: Option<SegmentMap>) -> StreamDesc {
        let mut desc = crate::sse::feed::tests::test_desc("lineage").to_persisted();
        desc.segments = map;
        StreamDesc::try_from(desc).unwrap()
    }

    /// A stream that never split is its one live segment.
    #[test]
    fn an_unsplit_stream_is_a_single_live_span() {
        let desc = desc_with(None);
        let lineage = KeyLineage::of(&desc, "k");
        let only = desc.resolve_segment("k");
        assert_eq!(
            lineage,
            KeyLineage::Single(Span {
                seg_id: 0,
                identity: only.identity,
                route: only.shard_route,
                end: SpanEnd::Live,
            })
        );
        assert!(lineage.is_whole());
        assert_eq!(lineage.spans().len(), 1);
    }

    /// The chain is the segments whose range holds the key, in allocation
    /// order; the other half of a split and a merge's other parent are not
    /// on it, and neither is a sealed segment that took no record.
    #[test]
    fn a_chain_is_the_segments_that_held_the_key_in_allocation_order() {
        let mut map = SegmentMap::initial("", 1);
        let mid = KEYSPACE_END / 2;
        let (low, high) = map.split(0, mid, 7, [1; 16], [2; 16], 2).unwrap();
        // The high half splits and the upper quarter never takes a record
        // before it merges back.
        let (hl, hh) = map
            .split(high, mid + mid / 2, 4, [2; 16], [3; 16], 3)
            .unwrap();
        let merged = map.merge(hl, hh, 9, 0, [2; 16], 4).unwrap();
        let desc = desc_with(Some(map));
        let key_at = |point: u64| {
            (0u32..)
                .map(|n| format!("k{n}"))
                .find(|k| StreamDesc::key_point(k) / (mid / 2) == point)
                .unwrap()
        };
        let ids = |key: &str| -> Vec<(u32, SpanEnd)> {
            let lineage = KeyLineage::of(&desc, key);
            lineage.spans().iter().map(|s| (s.seg_id, s.end)).collect()
        };
        assert_eq!(
            ids(&key_at(0)),
            [(0, SpanEnd::Sealed(7)), (low, SpanEnd::Live)]
        );
        assert_eq!(
            ids(&key_at(2)),
            [
                (0, SpanEnd::Sealed(7)),
                (high, SpanEnd::Sealed(4)),
                (hl, SpanEnd::Sealed(9)),
                (merged, SpanEnd::Live)
            ]
        );
        assert_eq!(
            ids(&key_at(3)),
            [
                (0, SpanEnd::Sealed(7)),
                (high, SpanEnd::Sealed(4)),
                (merged, SpanEnd::Live)
            ],
            "segment {hh} sealed empty: it holds none of the key's history"
        );
        // Each span carries what the descriptor derives for its segment.
        let lineage = KeyLineage::of(&desc, &key_at(2));
        for span in lineage.spans() {
            assert_eq!(span.identity, desc.dynamic_segment_identity(span.seg_id));
            assert_eq!(Some(span.route), desc.segment_route_by_id(span.seg_id));
        }
    }

    /// Spans group by owner in first-appearance order, each group in
    /// chain order.
    #[test]
    fn spans_group_by_owner_in_chain_order() {
        let mut map = SegmentMap::initial("", 1);
        let mut live = 0;
        for round in 0..3 {
            let (a, b) = map
                .split(live, KEYSPACE_END / 2, 3, [1; 16], [2; 16], round + 2)
                .unwrap();
            live = map.merge(a, b, 5, 5, [1; 16], round + 2).unwrap();
        }
        let desc = desc_with(Some(map));
        let lineage = KeyLineage::of(&desc, "k");
        let groups = lineage.by_owner(|span| span.route == [2; 16]);
        let ids = |spans: &[Span]| spans.iter().map(|s| s.seg_id).collect::<Vec<_>>();
        let chain = ids(lineage.spans());
        assert_eq!(chain.len(), 7, "three rounds of two spans and the live one");
        let (first, second) = (&groups[0], &groups[1]);
        assert_eq!(groups.len(), 2);
        assert!(!first.0 && ids(&first.1)[0] == 0, "the root comes first");
        let mut all = ids(&first.1);
        all.extend(ids(&second.1));
        all.sort_unstable();
        assert_eq!(all, chain, "every span is in exactly one group");
        assert!(ids(&second.1).is_sorted());
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn load_older_loads_one_archive_page_then_stops() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("cell-lin").unwrap();
        let reg = crate::registry::Registry::new(store, &cell);
        let mut map = SegmentMap::initial("", 1);
        let mut live = 0;
        for round in 0..22 {
            let (a, b) = map
                .split(live, KEYSPACE_END / 2, 3, [1; 16], [2; 16], round + 2)
                .unwrap();
            live = map.merge(a, b, 5, 5, [1; 16], round + 2).unwrap();
        }
        let mut persisted = crate::sse::feed::tests::test_desc("lin-arch").to_persisted();
        persisted.segments = Some(map);
        let sref = persisted.project_id.stream_ref(&persisted.name);
        reg.create(persisted).await.unwrap();
        let before = reg.get(&sref).await.unwrap().unwrap();
        let page = reg
            .archive_lineage(&sref, &before.stream_epoch)
            .await
            .unwrap();
        assert!(page.is_some());
        reg.invalidate(&sref);
        let desc = reg.get(&sref).await.unwrap().unwrap();
        let mut lineage = KeyLineage::of(&desc, "k");
        assert!(!lineage.is_whole());
        let initial_len = lineage.spans().len();
        assert!(lineage.load_older(&reg, &desc).await.unwrap());
        assert!(lineage.spans().len() > initial_len);
        assert!(lineage.is_whole());
        assert!(!lineage.load_older(&reg, &desc).await.unwrap());
    }
}
