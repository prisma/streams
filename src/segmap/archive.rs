//! Lineage archive batches: which sealed segments may leave the map, and
//! the one transition that takes them out.
//!
//! A sealed segment holds its records for the life of the incarnation, so
//! it can never be forgotten, only moved: out of the descriptor, which every
//! request decodes, into an immutable archive page that only a reader of
//! that history loads. A segment may go once nothing in the map can still
//! need it resident:
//!
//! - it is sealed and has successors (a sealed leaf is the routing
//!   authority for its range), and every successor is sealed too, so it is
//!   not the direct parent of a live segment: appends, tails and consumer
//!   frontiers read a live segment's direct parents on every request;
//! - every predecessor it still has in the map goes with it, because the
//!   map refuses a segment that names a missing successor
//!   (`SegmentDesc::validate_lineage`).
//!
//! Both conditions only ever become true (a segment is never unsealed and
//! the map only loses segments through `evict`), so the archivable set
//! grows monotonically between two evictions, and a lowest-id prefix of it
//! is itself closed under the second condition: predecessors carry lower
//! ids. That is what lets a page written from one view of the map be
//! applied to any later view that has not evicted since.
use super::{ArchivePageRef, SegmentDesc, SegmentMap, TopologyError};

/// A batch is cut once this many segments are archivable: an archive page
/// costs one object and one descriptor write, so they are paid per batch,
/// never per transition.
pub(crate) const ARCHIVE_BATCH_MIN: usize = 64;

/// The most segments one page takes, lowest id first. A page of this many
/// segments at their longest JSON stays under 64 KiB.
pub(crate) const ARCHIVE_PAGE_MAX: usize = 128;

/// Why `evict` refused a page.
#[derive(Debug, PartialEq)]
pub(crate) enum ArchiveError {
    /// The page is not the next one the map expects.
    PageOutOfOrder,
    /// The page is empty, over the page limit or not in ascending id order.
    Malformed,
    /// The segment is not in the map exactly as the page records it.
    Diverged(u32),
    /// The segment may not leave the map yet.
    NotArchivable(u32),
}

impl SegmentMap {
    /// Every segment that may leave the map now, in ascending id order.
    pub(crate) fn archivable(&self) -> Vec<u32> {
        let sealed = |id: &u32| self.get(*id).is_some_and(|s| !s.is_live());
        let mut candidates: Vec<&SegmentDesc> = self
            .segments
            .iter()
            .filter(|s| !s.is_live() && !s.successors.is_empty() && s.successors.iter().all(sealed))
            .collect();
        candidates.sort_by_key(|s| s.seg_id);
        // Ascending, so a predecessor is decided before any segment that
        // names it.
        let mut going: Vec<u32> = Vec::with_capacity(candidates.len());
        for segment in candidates {
            let leaves_no_one_behind = segment
                .predecessors
                .iter()
                .all(|p| self.get(*p).is_none() || going.binary_search(p).is_ok());
            if leaves_no_one_behind {
                going.push(segment.seg_id);
            }
        }
        going
    }

    /// The next archive page's segments, once a batch is due: the
    /// archivable segments of lowest id, at most a page of them.
    pub(crate) fn archive_batch(&self) -> Option<Vec<SegmentDesc>> {
        let going = self.archivable();
        if going.len() < ARCHIVE_BATCH_MIN {
            return None;
        }
        let page = going.iter().take(ARCHIVE_PAGE_MAX);
        Some(page.filter_map(|id| self.get(*id).cloned()).collect())
    }

    /// Move the segments of archive page `page_id` out of the map, exactly
    /// as the page records them. Refused unless the page is the map's next
    /// and each of its segments is in the map, unchanged, and archivable
    /// with the predecessors it has here; a refused page changes nothing.
    pub(crate) fn evict(
        &mut self,
        page_id: u32,
        archived: &[SegmentDesc],
    ) -> Result<ArchivePageRef, ArchiveError> {
        if usize::try_from(page_id).ok() != Some(self.archive_pages.len()) {
            return Err(ArchiveError::PageOutOfOrder);
        }
        let ascending = archived.windows(2).all(|w| w[0].seg_id < w[1].seg_id);
        let (Some(first), Some(last)) = (archived.first(), archived.last()) else {
            return Err(ArchiveError::Malformed);
        };
        if !ascending || archived.len() > ARCHIVE_PAGE_MAX {
            return Err(ArchiveError::Malformed);
        }
        let archivable = self.archivable();
        let in_page = |id: &u32| archived.binary_search_by_key(id, |s| s.seg_id).is_ok();
        for segment in archived {
            if self.get(segment.seg_id) != Some(segment) {
                return Err(ArchiveError::Diverged(segment.seg_id));
            }
            let stays_behind = |p: &u32| self.get(*p).is_some() && !in_page(p);
            if archivable.binary_search(&segment.seg_id).is_err()
                || segment.predecessors.iter().any(stays_behind)
            {
                return Err(ArchiveError::NotArchivable(segment.seg_id));
            }
        }
        let page = ArchivePageRef {
            page_id,
            lo_seg_id: first.seg_id,
            hi_seg_id: last.seg_id,
            record_count: u32::try_from(archived.len()).map_err(|_| ArchiveError::Malformed)?,
            max_sealed_ms: archived
                .iter()
                .filter_map(|s| s.sealed_ms)
                .max()
                .unwrap_or_default(),
        };
        self.segments.retain(|s| !in_page(&s.seg_id));
        self.archive_pages.push(page.clone());
        self.version += 1;
        Ok(page)
    }

    /// Whether every archive page reference is one `evict` could have
    /// written: numbered by position, over allocated ids, holding at least
    /// one segment and no more than its id range or the page limit allows.
    pub(super) fn validate_archive(&self) -> Result<(), TopologyError> {
        for (index, page) in self.archive_pages.iter().enumerate() {
            let width = u64::from(page.hi_seg_id.saturating_sub(page.lo_seg_id)) + 1;
            let count = u64::from(page.record_count);
            let well_formed = usize::try_from(page.page_id).ok() == Some(index)
                && page.lo_seg_id <= page.hi_seg_id
                && page.hi_seg_id < self.next_seg_id
                && (1..=width.min(ARCHIVE_PAGE_MAX as u64)).contains(&count);
            if !well_formed {
                return Err(TopologyError::ArchivePage(index));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::KEYSPACE_END;
    use super::{ARCHIVE_BATCH_MIN, ARCHIVE_PAGE_MAX, ArchiveError};
    use super::{ArchivePageRef, SegmentDesc, SegmentMap};

    /// `cycles` rounds of "split the one live segment, merge its children
    /// back": each round seals three segments and leaves one live.
    fn churned(cycles: u32) -> SegmentMap {
        let mut map = SegmentMap::initial("", 1);
        let mut live = 0;
        for round in 0..cycles {
            let now = i64::from(round) + 2;
            let (a, b) = map
                .split(live, KEYSPACE_END / 2, 3, [1; 16], [2; 16], now)
                .unwrap();
            live = map.merge(a, b, 5, 0, [1; 16], now).unwrap();
        }
        map
    }

    /// A sealed segment may leave once every successor is sealed: the
    /// direct parents of the live segment stay, and so does a sealed leaf.
    #[test]
    fn only_sealed_segments_with_no_live_child_are_archivable() {
        let map = churned(2);
        // Round 1: 0 -> (1, 2) -> 3. Round 2: 3 -> (4, 5) -> 6, live.
        assert_eq!(map.archivable(), [0, 1, 2, 3]);
        let mut leaf = SegmentMap::initial("", 1);
        leaf.segments[0].sealed_ms = Some(2);
        leaf.segments[0].sealed_next_offset = Some(9);
        assert!(leaf.validate().is_ok());
        assert_eq!(
            leaf.archivable(),
            [0u32; 0],
            "a sealed leaf routes its range"
        );
    }

    /// A segment whose resident predecessor has to stay stays with it: the
    /// map refuses a predecessor that names a missing successor.
    #[test]
    fn a_segment_stays_while_a_predecessor_has_to() {
        let mut map = SegmentMap::initial("", 1);
        let mid = KEYSPACE_END / 2;
        let (a, b) = map.split(0, mid, 3, [1; 16], [2; 16], 2).unwrap();
        // The low child splits and its children merge back: `a` and its two
        // children are sealed with sealed successors, but the root is the
        // direct parent of the live `b` and names `a`.
        let (c, d) = map.split(a, mid / 2, 3, [1; 16], [3; 16], 3).unwrap();
        let e = map.merge(c, d, 1, 1, [1; 16], 4).unwrap();
        let (f, g) = map.split(e, mid / 2, 0, [1; 16], [3; 16], 5).unwrap();
        assert!(map.validate().is_ok());
        assert_eq!(
            map.archivable(),
            [0u32; 0],
            "{a} waits for the root, {c} and {d} for {a}"
        );
        // Once `b` is sealed with a sealed successor the root goes, and
        // everything that waited for it.
        let h = map.merge(g, b, 0, 4, [2; 16], 6).unwrap();
        let (_, _) = map.split(h, mid, 0, [2; 16], [4; 16], 7).unwrap();
        assert_eq!(
            map.archivable(),
            [0, a, b, c, d],
            "{e} is a parent of the live {f}"
        );
    }

    /// No batch is cut below the minimum; at it, the page takes the
    /// archivable segments of lowest id and the map stays valid without
    /// them, naming the page.
    #[test]
    fn a_batch_of_64_leaves_the_map_as_one_page() {
        // 22 rounds archive 3 * 21 + 1 = 64 segments: the last round's
        // children are the live segment's parents.
        let short = churned(21);
        assert_eq!(short.archivable().len(), 61);
        assert_eq!(short.archive_batch(), None);
        let mut map = churned(22);
        let before = map.clone();
        let batch = map.archive_batch().unwrap();
        assert_eq!(batch.len(), ARCHIVE_BATCH_MIN);
        let page = map.evict(0, &batch).unwrap();
        assert_eq!(
            page,
            ArchivePageRef {
                page_id: 0,
                lo_seg_id: 0,
                hi_seg_id: 63,
                record_count: 64,
                max_sealed_ms: 23,
            }
        );
        assert_eq!(map.archive_pages, [page]);
        assert_eq!(map.version, before.version + 1);
        let ids: Vec<u32> = map.lineage().iter().map(|s| s.seg_id).collect();
        assert_eq!(ids, [64, 65, 66], "the live segment and its two parents");
        assert_eq!(map.validate(), Ok(()));
        assert!(map.check_partition());
        // The archived segments are exactly what the map lost.
        let mut whole = map.segments.clone();
        whole.extend(batch);
        whole.sort_by_key(|s| s.seg_id);
        assert_eq!(
            whole,
            before.lineage().into_iter().cloned().collect::<Vec<_>>()
        );
    }

    /// A page over more than the page limit is cut at the limit, lowest id
    /// first, and the rest waits for the next batch.
    #[test]
    fn a_page_takes_at_most_the_page_limit() {
        let mut map = churned(60);
        assert_eq!(map.archivable().len(), 178);
        let batch = map.archive_batch().unwrap();
        assert_eq!(batch.len(), ARCHIVE_PAGE_MAX);
        assert_eq!(batch.last().map(|s| s.seg_id), Some(127));
        map.evict(0, &batch).unwrap();
        assert_eq!(map.validate(), Ok(()));
        assert_eq!(map.archivable().len(), 50, "below a batch: they wait");
        assert_eq!(map.archive_batch(), None);
    }

    /// A page is applied only as the next page, in order, to segments the
    /// map holds unchanged and may let go; a refused page changes nothing.
    #[test]
    fn a_page_the_map_cannot_have_cut_is_refused() {
        let map = churned(22);
        let batch = map.archive_batch().unwrap();
        let refused = |page_id: u32, page: &[SegmentDesc]| {
            let mut attempt = map.clone();
            let error = attempt.evict(page_id, page).unwrap_err();
            assert_eq!(attempt, map, "a refused page changes nothing");
            error
        };
        assert_eq!(refused(1, &batch), ArchiveError::PageOutOfOrder);
        assert_eq!(refused(0, &[]), ArchiveError::Malformed);
        let mut reversed = batch.clone();
        reversed.reverse();
        assert_eq!(refused(0, &reversed), ArchiveError::Malformed);
        let mut diverged = batch.clone();
        diverged[7].sealed_next_offset = Some(99);
        assert_eq!(refused(0, &diverged), ArchiveError::Diverged(7));
        // A parent of the live segment, and the live segment itself.
        for id in [64, 66] {
            let page = [map.get(id).unwrap().clone()];
            assert_eq!(refused(0, &page), ArchiveError::NotArchivable(id));
        }
        // A segment without the predecessor it still has in the map.
        assert_eq!(refused(0, &batch[1..]), ArchiveError::NotArchivable(1));
        // A stale view's page still applies to a later map: the set only grows.
        let mut later = churned(23);
        assert_eq!(
            refused(0, &[batch[0].clone(), batch[0].clone()]),
            ArchiveError::Malformed
        );
        assert_eq!(later.evict(0, &batch).map(|page| page.record_count), Ok(64));
        assert_eq!(later.validate(), Ok(()));
    }

    /// A descriptor without an archive spells the map as it always did,
    /// and one written before archives existed decodes with none.
    #[test]
    fn a_map_without_an_archive_serializes_as_before() {
        let map = churned(1);
        let json = serde_json::to_value(&map).unwrap();
        assert!(json.get("archive_pages").is_none());
        let back: SegmentMap = serde_json::from_value(json).unwrap();
        assert_eq!(back, map);
        let mut archived = churned(22);
        let batch = archived.archive_batch().unwrap();
        archived.evict(0, &batch).unwrap();
        let json = serde_json::to_string(&archived).unwrap();
        assert_eq!(serde_json::from_str::<SegmentMap>(&json).unwrap(), archived);
    }

    /// The map refuses an archive index `evict` cannot have written.
    #[test]
    fn a_malformed_archive_index_fails_validation() {
        let mut map = churned(22);
        let batch = map.archive_batch().unwrap();
        map.evict(0, &batch).unwrap();
        let broken = |edit: fn(&mut ArchivePageRef)| {
            let mut map = map.clone();
            edit(&mut map.archive_pages[0]);
            map.validate().unwrap_err().to_string()
        };
        let message = "lineage archive page 0 is malformed";
        assert_eq!(broken(|page| page.page_id = 1), message);
        assert_eq!(broken(|page| page.lo_seg_id = 64), message);
        assert_eq!(broken(|page| page.hi_seg_id = 67), message);
        assert_eq!(broken(|page| page.record_count = 0), message);
        assert_eq!(broken(|page| page.record_count = 65), message);
    }
}
