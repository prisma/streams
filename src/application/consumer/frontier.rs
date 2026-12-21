//! A consumer's frontier over a stream's segments: which segments may
//! deliver now, and what the consumer has already drained.
//!
//! **The deliverability rule.** A segment may deliver once every older
//! segment whose key range overlaps its own is drained. Older segments
//! that overlap a segment's range are exactly its ancestors that can hold
//! one of its keys (a split child lies inside its parent, a merge child
//! covers both), so the rule is "predecessors before successors" for every
//! key, and nothing more: two segments over disjoint ranges hold no key in
//! common and never wait for each other. The walk it replaces stopped at
//! the first undrained sealed segment in id order, so a sealed segment
//! with a lease in flight held back live segments of unrelated key ranges.
//!
//! **The memo.** A sealed segment a consumer generation has drained stays
//! drained (a durable cursor only advances, and a deleted consumer comes
//! back under a new generation), so once its cursor is durably at the
//! segment's end it is remembered and never probed again:
//! a pull's cost follows the stream's live width, not its history. The
//! memo holds only such facts, so dropping an entry costs probes, never
//! correctness. It is bounded at 2 MiB, least recently used out first.
use crate::registry::StreamDesc;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Mutex, PoisonError};

/// The frontier memo's budget, by its own estimate of what it holds.
pub(crate) const FRONTIER_MEMO_BYTES: u64 = 2 << 20;

/// What a memo entry is charged beyond its drained ids: its key, with the
/// consumer's name, and its slots in the map and the order index.
const ENTRY_OVERHEAD: u64 = 256;

/// One segment as a consumer walks it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Segment {
    pub seg_id: u32,
    pub identity: [u8; 16],
    pub route: [u8; 16],
    /// The segment's key range, `[lo, hi)`.
    pub lo: u64,
    pub hi: u64,
    /// The sealed end; `None` for a live segment.
    pub sealed_end: Option<u64>,
}

impl Segment {
    fn overlaps(&self, (lo, hi): (u64, u64)) -> bool {
        self.lo < hi && lo < self.hi
    }

    /// A sealed segment that never took a record: nothing to drain.
    pub(crate) fn sealed_empty(&self) -> bool {
        self.sealed_end == Some(0)
    }
}

/// Every segment `desc` holds, in allocation order: the order a key's
/// records were committed in. A lineage view's attached segments included.
pub(crate) fn segments(desc: &StreamDesc) -> Vec<Segment> {
    let Some(map) = desc
        .segments
        .as_ref()
        .filter(|map| !map.segments.is_empty())
    else {
        let only = desc.resolve_segment("");
        return vec![Segment {
            seg_id: only.seg_id,
            identity: only.identity,
            route: only.shard_route,
            lo: 0,
            hi: crate::segmap::KEYSPACE_END,
            sealed_end: None,
        }];
    };
    let of = |segment: &&crate::segmap::SegmentDesc| Segment {
        seg_id: segment.seg_id,
        identity: desc.dynamic_segment_identity(segment.seg_id),
        route: desc.segment_route(segment),
        lo: segment.lo,
        hi: segment.hi,
        sealed_end: segment.sealed_next_offset,
    };
    map.lineage().iter().map(of).collect()
}

/// One segment of `desc` by `seg_id` in O(1) without materializing the whole
/// lineage vector.
pub(crate) fn segment_by_id(desc: &StreamDesc, seg_id: u32) -> Option<Segment> {
    let Some(map) = desc
        .segments
        .as_ref()
        .filter(|map| !map.segments.is_empty())
    else {
        let only = desc.resolve_segment("");
        return (only.seg_id == seg_id).then_some(Segment {
            seg_id: only.seg_id,
            identity: only.identity,
            route: only.shard_route,
            lo: 0,
            hi: crate::segmap::KEYSPACE_END,
            sealed_end: None,
        });
    };
    let segment = map.get(seg_id)?;
    Some(Segment {
        seg_id: segment.seg_id,
        identity: desc.dynamic_segment_identity(segment.seg_id),
        route: desc.segment_route(segment),
        lo: segment.lo,
        hi: segment.hi,
        sealed_end: segment.sealed_next_offset,
    })
}

/// One walk's view of what still holds segments back: the ranges of the
/// undrained segments it has passed, oldest first.
#[derive(Default)]
pub(crate) struct Frontier {
    undrained: Vec<(u64, u64)>,
}

impl Frontier {
    /// Whether `segment` may deliver: no undrained older segment the walk
    /// has passed overlaps its range.
    pub(crate) fn deliverable(&self, segment: &Segment) -> bool {
        !self.undrained.iter().any(|range| segment.overlaps(*range))
    }

    /// `segment` is not drained: every later segment over its range waits.
    pub(crate) fn hold(&mut self, segment: &Segment) {
        self.undrained.push((segment.lo, segment.hi));
    }
}

/// Whose frontier a memo entry is: a stream incarnation's consumer, in one
/// generation.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Consumer {
    /// The registry the incarnation was read from (`Registry::instance`):
    /// an incarnation is a registry's, and a process may hold several.
    pub registry: u64,
    pub epoch: [u8; 16],
    pub generation: u64,
    pub name: Box<str>,
}

#[derive(Default)]
struct Entry {
    /// The sealed segments this consumer generation has drained.
    drained: BTreeSet<u32>,
    /// How many of the incarnation's archive pages hold drained segments
    /// only: a walk loads the archive only while there are more.
    archive_done: usize,
    tick: u64,
}

impl Entry {
    fn charge(&self, consumer: &Consumer) -> u64 {
        let ids = u64::try_from(self.drained.len()).unwrap_or(u64::MAX);
        let name = u64::try_from(consumer.name.len()).unwrap_or(u64::MAX);
        ENTRY_OVERHEAD + 2 * name + 16 * ids
    }
}

#[derive(Default)]
struct Inner {
    // mt-lint: allow(name-keyed-map): the consumer name is scoped by the key's stream incarnation (a random 128-bit epoch) and generation
    entries: HashMap<Consumer, Entry>,
    order: BTreeMap<u64, Consumer>,
    tick: u64,
    bytes: u64,
}

/// The bounded memo of drained segments.
pub(crate) struct Memo {
    inner: Mutex<Inner>,
    budget: u64,
}

impl Memo {
    pub(crate) fn new(budget: u64) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            budget,
        }
    }

    // A poisoned memo holds whole entries only, each a fact about a durable
    // cursor, so its state is usable as it stands.
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What `consumer` is known to have drained: the segment ids, and how
    /// many archive pages are wholly drained.
    pub(crate) fn known(&self, consumer: &Consumer) -> (BTreeSet<u32>, usize) {
        let mut guard = self.lock();
        let inner = &mut *guard;
        inner.tick += 1;
        let tick = inner.tick;
        let Some(entry) = inner.entries.get_mut(consumer) else {
            return (BTreeSet::new(), 0);
        };
        inner.order.remove(&entry.tick);
        entry.tick = tick;
        inner.order.insert(tick, consumer.clone());
        (entry.drained.clone(), entry.archive_done)
    }

    /// Remember that `consumer` drained the sealed segments `drained`, and
    /// that `archive_done` archive pages hold drained segments only.
    pub(crate) fn remember(&self, consumer: &Consumer, drained: &[u32], archive_done: usize) {
        if drained.is_empty() && archive_done == 0 {
            return;
        }
        let mut guard = self.lock();
        let inner = &mut *guard;
        inner.tick += 1;
        let tick = inner.tick;
        let entry = inner.entries.entry(consumer.clone()).or_default();
        let before = if entry.tick == 0 {
            0
        } else {
            entry.charge(consumer)
        };
        inner.order.remove(&entry.tick);
        entry.tick = tick;
        entry.drained.extend(drained);
        entry.archive_done = entry.archive_done.max(archive_done);
        let after = entry.charge(consumer);
        inner.order.insert(tick, consumer.clone());
        inner.bytes = inner.bytes - before + after;
        while inner.bytes > self.budget {
            let Some((_, oldest)) = inner.order.pop_first() else {
                break;
            };
            if let Some(gone) = inner.entries.remove(&oldest) {
                inner.bytes -= gone.charge(&oldest);
            }
        }
    }

    /// The consumers held and the bytes they are charged.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, u64) {
        let inner = self.lock();
        (inner.entries.len(), inner.bytes)
    }
}

/// The process's frontier memo.
pub(crate) fn memo() -> &'static Memo {
    static MEMO: std::sync::LazyLock<Memo> =
        std::sync::LazyLock::new(|| Memo::new(FRONTIER_MEMO_BYTES));
    &MEMO
}

#[cfg(test)]
mod tests {
    use super::{Consumer, ENTRY_OVERHEAD, Frontier, Memo, Segment};
    use crate::segmap::KEYSPACE_END;
    use std::collections::BTreeSet;

    const MID: u64 = KEYSPACE_END / 2;

    fn segment(seg_id: u32, lo: u64, hi: u64, sealed_end: Option<u64>) -> Segment {
        Segment {
            seg_id,
            identity: [0; 16],
            route: [0; 16],
            lo,
            hi,
            sealed_end,
        }
    }

    /// The root split into a low and a high half, and the low half split
    /// again: 0 -> (1, 2), 1 -> (3, 4).
    fn tree() -> [Segment; 5] {
        [
            segment(0, 0, KEYSPACE_END, Some(9)),
            segment(1, 0, MID, Some(4)),
            segment(2, MID, KEYSPACE_END, None),
            segment(3, 0, MID / 2, None),
            segment(4, MID / 2, MID, None),
        ]
    }

    /// The ids that may deliver when the segments in `undrained` are not
    /// drained, walking oldest first as a pull does.
    fn deliverable(undrained: &[u32]) -> Vec<u32> {
        let mut frontier = Frontier::default();
        let mut may = Vec::new();
        for segment in tree() {
            if !frontier.deliverable(&segment) {
                continue;
            }
            if undrained.contains(&segment.seg_id) || segment.sealed_end.is_none() {
                may.push(segment.seg_id);
                frontier.hold(&segment);
            }
        }
        may
    }

    /// A segment waits for the undrained ancestors over its range, and for
    /// nothing else.
    #[test]
    fn a_segment_waits_only_for_undrained_segments_over_its_range() {
        // The root holds every key: nothing else delivers before it drains.
        assert_eq!(deliverable(&[0, 1]), [0]);
        // The sealed low half holds back its own children, not the high
        // half: the live sibling of an undrained sealed segment delivers.
        assert_eq!(deliverable(&[1]), [1, 2]);
        // Everything sealed is drained: every live segment delivers.
        assert_eq!(deliverable(&[]), [2, 3, 4]);
    }

    /// Adjacent ranges do not overlap, and a sealed empty segment has
    /// nothing to drain.
    #[test]
    fn adjacent_ranges_are_disjoint() {
        let [_, low, high, ..] = tree();
        let mut frontier = Frontier::default();
        frontier.hold(&low);
        assert!(frontier.deliverable(&high));
        assert!(!frontier.deliverable(&segment(9, MID - 1, MID + 1, None)));
        assert!(segment(5, 0, 1, Some(0)).sealed_empty());
        assert!(!segment(5, 0, 1, Some(1)).sealed_empty());
        assert!(!segment(5, 0, 1, None).sealed_empty());
    }

    fn consumer(name: &str, generation: u64) -> Consumer {
        Consumer {
            registry: 1,
            epoch: [1; 16],
            generation,
            name: name.into(),
        }
    }

    /// The memo remembers a generation's drained segments and its drained
    /// archive pages, and another generation of the name starts over.
    #[test]
    fn the_memo_remembers_what_a_generation_drained() {
        let memo = Memo::new(u64::MAX);
        let first = consumer("work", 1);
        assert_eq!(memo.known(&first), (BTreeSet::new(), 0));
        memo.remember(&first, &[0, 1], 0);
        memo.remember(&first, &[1, 5], 2);
        memo.remember(&first, &[], 1);
        assert_eq!(memo.known(&first), (BTreeSet::from([0, 1, 5]), 2));
        assert_eq!(memo.known(&consumer("work", 2)), (BTreeSet::new(), 0));
        assert_eq!(memo.held(), (1, ENTRY_OVERHEAD + 8 + 48));
        // Nothing learned is nothing held.
        memo.remember(&consumer("idle", 1), &[], 0);
        assert_eq!(memo.held().0, 1);
    }

    /// The memo holds its byte budget, least recently used out first.
    #[test]
    fn the_memo_holds_its_budget_least_recently_used_out_first() {
        let each = ENTRY_OVERHEAD + 2 + 16;
        let memo = Memo::new(10 * each);
        let name = |n: u64| consumer("c", n);
        for n in 0..14 {
            memo.remember(&name(n), &[0], 0);
            // Keep the first consumer the most recently used.
            assert_eq!(memo.known(&name(0)).0.len(), 1);
        }
        assert_eq!(memo.held(), (10, 10 * each));
        assert!(memo.known(&name(1)).0.is_empty(), "the oldest left");
        assert_eq!(memo.known(&name(13)).0.len(), 1);
        assert_eq!(super::FRONTIER_MEMO_BYTES, 2 * 1024 * 1024);
    }

    #[test]
    fn segment_by_id_handles_single_segment_and_mapped_descriptors() {
        let desc = crate::sse::feed::tests::test_desc("single-seg");
        assert_eq!(super::segment_by_id(&desc, 0).map(|s| s.seg_id), Some(0));
        assert!(super::segment_by_id(&desc, 1).is_none());
    }
}
