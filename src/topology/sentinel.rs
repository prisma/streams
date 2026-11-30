//! The sentinel helper (S4-DESIGN §7; S3a-DESIGN §2.8; shared with S6's merge): how a split builds
//! each child's sentinel rows from its sources' snapshot, one rule per tag
//! (`keyspace::split_rules`).
//!
//! - **Routed** ([`route`]): `'K'` and `'I'` go to every child as they are (every reader keeps only
//!   its range's entries, K-SPLIT-DECISION-2026-11-09); the rows keyed by an entity hash go to the
//!   child whose range holds it; `'G'`, `'L'`, `'E'` and `'C'` go to none.
//! - **Built for the child, not routed:** `'R'` and `'O'` are recomputed from the child's own
//!   entries, less those their stream already released ([`Released`]), `'N'` from its queues'
//!   state rows, and `'Y'` is written fresh.
//! - **Refused:** a source holding `'T'` (a retired parent is never a source), a sentinel tag with
//!   no rule, a key that is no sentinel row, or a routed hash no child holds.

use std::collections::BTreeMap;

use crate::keyspace::range::Range;
use crate::keyspace::split_rules::{SplitRule, routed_hash, split_rule};
use crate::keyspace::{EntityHash, SENTINEL, tag};
use crate::native_queue::intervals::{self, Interval};
use crate::spill::directory::{self, DirEntry};
use crate::spill::gc::{self, ObjectKind, Refcount};
use crate::spill::object::ObjectId;
use crate::spill::runindex::{self, Orphans};

/// One stored row: its key and its value.
pub(crate) type Row = (Vec<u8>, Vec<u8>);

/// Why the helper refused a source's rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PlanError {
    /// A key outside the sentinel range.
    NotSentinel(Vec<u8>),
    /// A sentinel tag with no split rule.
    UnknownTag(u8),
    /// A retired parent's `'T'`: it is never a source.
    Retired,
    /// A routed row whose hash no child's range holds, or whose key is too short to name one.
    Unrouted(Vec<u8>),
    /// A `'K'`, `'R'`, `'O'` or `'H'` row that does not decode.
    Corrupt(Vec<u8>),
    /// A stream's index entries the reclaim's live set refuses (`gc::live_entries`: two chunks of
    /// one span in one object).
    Index(String),
    /// The children's counts of an object do not sum to the source's (S4-DESIGN §6.2 step 2.2):
    /// the split rolls back. With the source's stored [`Sums`] and the children's summed ones
    /// (`None` where it counts no such row).
    Mismatch {
        id: ObjectId,
        stored: Option<Sums>,
        summed: Option<Sums>,
    },
}

/// An object's counts as the sum check compares them: its `'R'` row's chunks and bytes, then its
/// `'O'` row's chunks and bytes.
pub(crate) type Sums = (u64, u64, u64, u64);

impl std::fmt::Display for PlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSentinel(key) => write!(f, "not a sentinel row: {}", crate::crypto::hex(key)),
            Self::UnknownTag(tag) => write!(f, "sentinel tag {tag:#04x} has no split rule"),
            Self::Retired => f.write_str("the source holds 'T': a retired parent"),
            Self::Unrouted(key) => write!(f, "no child holds {}", crate::crypto::hex(key)),
            Self::Corrupt(key) => write!(f, "undecodable row {}", crate::crypto::hex(key)),
            Self::Index(why) => write!(f, "a stream's index entries: {why}"),
            Self::Mismatch { id, stored, summed } => write!(
                f,
                "the children's counts of {id:?} do not sum to the source's: (chunks, bytes, \
                 orphan chunks, orphan bytes) stored {stored:?}, summed {summed:?}"
            ),
        }
    }
}

/// Each child's routed rows from one source's sentinel `rows`, in `children`' order and in the
/// rows' order (see the module).
pub(crate) fn route(rows: &[Row], children: &[Range]) -> Result<Vec<Vec<Row>>, PlanError> {
    let mut out = vec![Vec::new(); children.len()];
    for (key, value) in rows {
        let tag = key
            .strip_prefix(&SENTINEL)
            .and_then(|rest| rest.first().copied())
            .ok_or_else(|| PlanError::NotSentinel(key.clone()))?;
        match split_rule(tag).ok_or(PlanError::UnknownTag(tag))? {
            SplitRule::CopyToBoth => {
                for child in &mut out {
                    child.push((key.clone(), value.clone()));
                }
            }
            SplitRule::ByHash | SplitRule::ByTrailingHash => {
                let hash = routed_hash(key).ok_or_else(|| PlanError::Unrouted(key.clone()))?;
                let at = children
                    .iter()
                    .position(|range| range.contains(hash))
                    .ok_or_else(|| PlanError::Unrouted(key.clone()))?;
                out[at].push((key.clone(), value.clone()));
            }
            SplitRule::Absent => return Err(PlanError::Retired),
            SplitRule::Drop
            | SplitRule::Recompute
            | SplitRule::WrittenFresh
            | SplitRule::RecomputedInPreparation => {}
        }
    }
    Ok(out)
}

/// A child's recomputed counts (S3a-DESIGN §2.8): its `'R'` rows, and its `'O'` rows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    /// Per object the child's entries name: its live chunks and bytes among them, with the source's
    /// creation time and length. Zero is absent.
    pub refcounts: Vec<(ObjectId, Refcount)>,
    /// The orphans (chunks a consolidation or a cleaner's copy superseded) of the objects whose
    /// first entry the child's range holds: an orphan count names no stream, so exactly one child
    /// takes each row, whole.
    pub orphans: Vec<(ObjectId, Orphans)>,
}

/// The entries a source's streams already released: every one its stream's `'H'` row puts below
/// `reclaimed` was decremented in the source's `'R'` (`spill::gc`), though a `'K'` row or a
/// run-index object written before the release may still name it until a fold or merge drops it
/// (the fold's `kept_entries` rule). A recount drops them too, so the children's `'R'` rows sum to
/// the source's. The split builds it once from the source's rows ([`Released::of`]) and hands it to
/// every child's [`child_counts`]; a release recorded outside the sentinel (a queue's trimmed
/// intervals, its `'k'` rows) is added by its caller before the counts ([`Released::add_intervals`]),
/// with one clause of [`Released::holds`]: the fold's own `inside` (S3b-DESIGN §7.4).
#[derive(Debug, Default)]
pub(crate) struct Released {
    /// Per stream with an `'H'` row, its `reclaimed`: every entry ending below it is released.
    below: BTreeMap<[u8; 16], u64>,
    /// Per queue with an `'H'` row in any state, the intervals its trim released above
    /// `reclaimed`: every entry lying inside one is released.
    intervals: BTreeMap<[u8; 16], intervals::Released>,
}

impl Released {
    /// The releases a source's sentinel `rows` record.
    pub(crate) fn of(rows: &[Row]) -> Result<Self, PlanError> {
        let mut released = Self::default();
        for (key, value) in rows {
            let corrupt = || PlanError::Corrupt(key.clone());
            if key.get(SENTINEL.len()) == Some(&tag::HEAD) {
                let hash = gc::parse_head_key(key).ok_or_else(corrupt)?;
                let head = gc::decode_head(value).ok_or_else(corrupt)?;
                released.below.insert(hash, head.reclaimed);
            }
        }
        Ok(released)
    }

    /// The streams with an `'H'` row: those whose queue intervals the caller reads.
    pub(crate) fn streams(&self) -> Vec<[u8; 16]> {
        self.below.keys().copied().collect()
    }

    /// Add the intervals the queue of `hash` released (its `'k'` rows, read by the caller).
    pub(crate) fn add_intervals(&mut self, hash: [u8; 16], released: &[Interval]) {
        if !released.is_empty() {
            self.intervals
                .insert(hash, intervals::Released::new(0, released));
        }
    }

    /// Whether the stream of `hash` already released `entry`.
    pub(crate) fn holds(&self, hash: &[u8; 16], entry: &impl gc::IndexChunk) -> bool {
        self.below
            .get(hash)
            .is_some_and(|reclaimed| entry.last() < *reclaimed)
            || self
                .intervals
                .get(hash)
                .is_some_and(|k| k.inside(entry.first(), entry.last()))
    }
}

/// The counts of the child of `range`, from a source's sentinel `rows` (its `'K'`, `'R'` and `'O'`)
/// and the `(hash, entry)` pairs of the source's run-index objects (the footers its `'I'` rows
/// name): per stream whose entity hash the range holds, its live chunks as the reclaim counts them
/// (`gc::live_entries`: a chunk a consolidation or a cleaner's copy superseded is dropped, though
/// its entry stays in a `'K'` row or a run until a fold or merge drops it), less those the stream
/// has `released`; each `'K'` row decoded whole so every kept chunk keeps the offset the row gives
/// it (K-SPLIT-DECISION-2026-11-09).
pub(crate) fn child_counts<'a>(
    rows: &[Row],
    run_entries: impl IntoIterator<Item = &'a ([u8; 16], DirEntry)>,
    range: Range,
    released: &Released,
) -> Result<Counts, PlanError> {
    let in_range = |hash: &[u8; 16]| range.contains(EntityHash::from_stored(*hash));
    let mut parent: BTreeMap<ObjectId, Refcount> = BTreeMap::new();
    let mut orphans: BTreeMap<ObjectId, Orphans> = BTreeMap::new();
    let mut streams: BTreeMap<[u8; 16], Vec<DirEntry>> = BTreeMap::new();
    let mut first: BTreeMap<ObjectId, [u8; 16]> = BTreeMap::new();
    for (key, value) in rows {
        let corrupt = || PlanError::Corrupt(key.clone());
        match key.get(SENTINEL.len()).copied() {
            Some(tag::DIRECTORY) => {
                let id = directory::parse_object_key(tag::DIRECTORY, key).ok_or_else(corrupt)?;
                let whole = directory::decode_row(id, value).ok_or_else(corrupt)?;
                if let Some((hash, _)) = whole.first() {
                    first.entry(id).or_insert(*hash);
                }
                for (hash, entry) in whole.into_iter().filter(|(hash, _)| in_range(hash)) {
                    streams.entry(hash).or_default().push(entry);
                }
            }
            Some(tag::REFCOUNT) => {
                let id = directory::parse_object_key(tag::REFCOUNT, key).ok_or_else(corrupt)?;
                parent.insert(id, gc::decode_refcount(value).ok_or_else(corrupt)?);
            }
            Some(tag::ORPHAN) => {
                let id = runindex::parse_sentinel_key(tag::ORPHAN, key).ok_or_else(corrupt)?;
                orphans.insert(id, runindex::decode_orphans(value).ok_or_else(corrupt)?);
            }
            _ => {}
        }
    }
    for (hash, entry) in run_entries {
        first.entry(entry.object).or_insert(*hash);
        if in_range(hash) {
            streams.entry(*hash).or_default().push(entry.clone());
        }
    }
    let mut entries: Vec<DirEntry> = Vec::new();
    for (hash, of_stream) in streams {
        let live = gc::live_entries(of_stream).map_err(PlanError::Index)?;
        entries.extend(
            live.into_iter()
                .filter(|entry| !released.holds(&hash, entry)),
        );
    }
    let refcounts = gc::recompute::recompute(&entries, &parent);
    let takes = |id: &ObjectId| {
        first
            .get(id)
            .is_some_and(|hash| range.contains(EntityHash::from_stored(*hash)))
    };
    let orphans = orphans.into_iter().filter(|(id, _)| takes(id)).collect();
    Ok(Counts { refcounts, orphans })
}

/// Whether the children's counts sum to the source's, per object (S4-DESIGN §6.2 step 2.2): every
/// stored `'R'` row's chunks and bytes, and every `'O'` row's, equal the children's sums, and the
/// children count no object the source does not. Else the first object that differs.
pub(crate) fn check_sums(rows: &[Row], children: &[Counts]) -> Result<(), PlanError> {
    // Only the source's `'O'` rows are read from it: no entry, so no release, is counted.
    let source = child_counts(rows, &[], Range::ALL, &Released::default())?;
    let mut stored: BTreeMap<ObjectId, Sums> = BTreeMap::new();
    for (key, value) in rows {
        let corrupt = || PlanError::Corrupt(key.clone());
        if key.get(SENTINEL.len()) == Some(&tag::REFCOUNT) {
            let id = directory::parse_object_key(tag::REFCOUNT, key).ok_or_else(corrupt)?;
            let r = gc::decode_refcount(value).ok_or_else(corrupt)?;
            stored.entry(id).or_default().0 += r.live_chunks;
            stored.entry(id).or_default().1 += r.live_bytes;
        }
    }
    for (id, o) in source.orphans {
        let at = stored.entry(id).or_default();
        (at.2, at.3) = (o.chunks, o.bytes);
    }
    let mut summed: BTreeMap<ObjectId, Sums> = BTreeMap::new();
    for child in children {
        for (id, r) in &child.refcounts {
            let at = summed.entry(*id).or_default();
            (at.0, at.1) = (at.0 + r.live_chunks, at.1 + r.live_bytes);
        }
        for (id, o) in &child.orphans {
            let at = summed.entry(*id).or_default();
            (at.2, at.3) = (at.2 + o.chunks, at.3 + o.bytes);
        }
    }
    let ids = stored.keys().chain(summed.keys());
    match ids.copied().find(|id| stored.get(id) != summed.get(id)) {
        Some(id) => Err(PlanError::Mismatch {
            id,
            stored: stored.get(&id).copied(),
            summed: summed.get(&id).copied(),
        }),
        None => Ok(()),
    }
}

/// An ancestor object a reference list names: its kind, epoch and seq (its home is the list's).
pub(crate) type ListEntry = (ObjectKind, u64, u64);

/// A child's reference-list entries (S4-DESIGN §7.3, S6-DESIGN §2.3): per ancestor home, the
/// objects of that home the child holds at birth. They are the segment objects its counts name and
/// the run-index objects the source's `'I'` rows name (both children read them all), each listed
/// once, in order. The split PUTs one list per home, in Preparing (S4 step 11).
pub(crate) fn child_lists(
    rows: &[Row],
    counts: &Counts,
) -> Result<BTreeMap<u32, Vec<ListEntry>>, PlanError> {
    let mut held: Vec<(ObjectKind, ObjectId)> = counts
        .refcounts
        .iter()
        .map(|(id, _)| (ObjectKind::Segment, *id))
        .collect();
    for (key, _) in rows {
        if key.get(SENTINEL.len()) == Some(&tag::POINTER) {
            let id = runindex::parse_sentinel_key(tag::POINTER, key)
                .ok_or_else(|| PlanError::Corrupt(key.clone()))?;
            held.push((ObjectKind::RunIndex, id));
        }
    }
    let mut lists: BTreeMap<u32, Vec<ListEntry>> = BTreeMap::new();
    for (kind, id) in held {
        lists
            .entry(id.home)
            .or_default()
            .push((kind, id.epoch, id.seq));
    }
    for list in lists.values_mut() {
        list.sort_unstable();
        list.dedup();
    }
    Ok(lists)
}

#[cfg(test)]
mod tests;
