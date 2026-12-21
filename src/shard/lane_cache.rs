//! Bounded lane memory: where a stream's dedupe lanes (its producer rows
//! and Stream-Seq rows, one per routing key) are held outside the store.
//!
//! A resident handle used to keep every lane it had ever seen for as long
//! as it stayed resident, so a stream with a million routing keys that
//! used producer ids pinned a million rows. Lanes now live in two places:
//!
//! - **Pinned, on the handle** (`StreamState::producers`, `seqs`): a lane a
//!   commit group applied whose group is not durable yet, and a lane seeded
//!   for a request on its way to the committer. The committer reads these
//!   first. A pinned lane is never dropped: the store may not hold its row
//!   durably, and a request decided against an older row would accept a
//!   duplicate.
//! - **Cached, in the process's lane cache** ([`lane_cache`], 4 MiB, least
//!   recently used out first): a lane whose latest applied row is durable,
//!   and a sealed predecessor's row (or its absence), which never changes
//!   again. A cached lane may be dropped at any time: its row is in the
//!   store, and the next request reads it there.
//!
//! The invariant that makes the cache safe to seed from: **a cached lane of
//! a live segment is that lane's latest applied row, or it is not cached.**
//! Every group that applies a lane removes its cached entry in the step
//! that pins the new row, and a lane enters the cache only when its newest
//! pin is durable, with the row the handle holds at that moment. Both
//! happen under the handle's state lock, and so does every seed, so a
//! reader never pairs a cached row with a handle that has moved past it.
//!
//! Groups of one stream become durable in the order they were applied. A
//! pin records the applied tail its group left (`next`) and whether the
//! group advanced it: the group is durable once the durable tail reaches
//! `next`, or passes it when the group consumed no offset (then only a
//! later group's durability proves it).
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use super::ProducerRow;
use crate::shard::StreamState;

/// The lane cache's budget, by its own estimate of what it holds.
pub(crate) const LANE_CACHE_BYTES: u64 = 4 << 20;

/// What an entry is charged beyond its producer id and sequence text: its
/// key and value, and its slots in the map and the order index (the key is
/// held twice).
const ENTRY_OVERHEAD: u64 = 192;

/// One dedupe lane of a routing key.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum LaneId {
    /// The key's Stream-Seq lane.
    Seq,
    /// The key's lane of one producer id.
    Producer(Box<str>),
}

/// A lane's stored row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum LaneRow {
    /// `Option<u32>`: `Some(seg_id)` when seeded from a predecessor segment,
    /// `None` when committed by this segment itself.
    Producer(Option<u32>, ProducerRow),
    Seq(String),
}

/// What is known of a lane without reading the store.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Known<T> {
    /// Nothing: the store, or the segment's owner, has to be asked.
    Unknown,
    /// The segment is sealed and has no row for the lane.
    Absent,
    Row(T),
}

impl<T> Known<T> {
    pub(crate) fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown)
    }

    /// The lane's row, when it is known to have one.
    pub(crate) fn row(self) -> Option<T> {
        match self {
            Self::Row(row) => Some(row),
            Self::Unknown | Self::Absent => None,
        }
    }

    fn of(row: Option<T>) -> Self {
        row.map_or(Self::Absent, Self::Row)
    }
}

/// A cached lane: whose cache it is (a handle's scope), the segment whose
/// row it is, the routing key and the lane.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct LaneKey {
    pub scope: u64,
    pub identity: [u8; 16],
    pub key_hash: [u8; 16],
    pub lane: LaneId,
}

impl LaneKey {
    fn charge(&self, row: Option<&LaneRow>) -> u64 {
        let text = |len: usize| u64::try_from(len).unwrap_or(u64::MAX);
        let id = match &self.lane {
            LaneId::Seq => 0,
            LaneId::Producer(id) => text(id.len()).saturating_mul(2),
        };
        let value = match row {
            Some(LaneRow::Seq(seq)) => text(seq.len()),
            Some(LaneRow::Producer(_, _)) | None => 0,
        };
        ENTRY_OVERHEAD.saturating_add(id).saturating_add(value)
    }
}

struct Slot {
    /// `None`: the segment is sealed and has no row for the lane.
    row: Option<LaneRow>,
    charge: u64,
    tick: u64,
}

#[derive(Default)]
struct Inner {
    map: HashMap<LaneKey, Slot>,
    order: BTreeMap<u64, LaneKey>,
    tick: u64,
    bytes: u64,
}

/// A byte-budgeted cache of lanes, least recently used out first.
pub(crate) struct LaneCache {
    inner: Mutex<Inner>,
    budget: u64,
}

impl LaneCache {
    pub(crate) fn new(budget: u64) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            budget,
        }
    }

    // A poisoned cache holds whole entries only (each change finishes its
    // map and order updates before anything can panic), and every entry is
    // a row the store also holds, so its state is usable as it stands.
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The cached lane.
    pub(crate) fn get(&self, key: &LaneKey) -> Known<LaneRow> {
        let mut guard = self.lock();
        let inner = &mut *guard;
        inner.tick = inner.tick.saturating_add(1);
        let tick = inner.tick;
        let Some(slot) = inner.map.get_mut(key) else {
            return Known::Unknown;
        };
        inner.order.remove(&slot.tick);
        slot.tick = tick;
        inner.order.insert(tick, key.clone());
        Known::of(slot.row.clone())
    }

    /// Hold `row` for `key`, and drop the least recently used lanes until
    /// the cache fits its budget.
    pub(crate) fn put(&self, key: LaneKey, row: Option<LaneRow>) {
        let charge = key.charge(row.as_ref());
        let mut guard = self.lock();
        let inner = &mut *guard;
        inner.tick = inner.tick.saturating_add(1);
        let tick = inner.tick;
        let slot = Slot { row, charge, tick };
        if let Some(old) = inner.map.insert(key.clone(), slot) {
            inner.order.remove(&old.tick);
            inner.bytes = inner.bytes.saturating_sub(old.charge);
        }
        inner.order.insert(tick, key);
        inner.bytes = inner.bytes.saturating_add(charge);
        while inner.bytes > self.budget {
            let Some((_, oldest)) = inner.order.pop_first() else {
                break;
            };
            if let Some(gone) = inner.map.remove(&oldest) {
                inner.bytes = inner.bytes.saturating_sub(gone.charge);
            }
        }
    }

    pub(crate) fn remove(&self, key: &LaneKey) {
        let mut guard = self.lock();
        let inner = &mut *guard;
        if let Some(gone) = inner.map.remove(key) {
            inner.order.remove(&gone.tick);
            inner.bytes = inner.bytes.saturating_sub(gone.charge);
        }
    }

    /// The lanes held and the bytes they are charged.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, u64) {
        let inner = self.lock();
        (inner.map.len(), inner.bytes)
    }
}

/// The process's lane cache.
pub(crate) fn lane_cache() -> &'static LaneCache {
    static CACHE: std::sync::LazyLock<LaneCache> =
        std::sync::LazyLock::new(|| LaneCache::new(LANE_CACHE_BYTES));
    &CACHE
}

/// A lane a group applied, or a request seeded, until its group is durable.
struct Pin {
    key_hash: [u8; 16],
    lane: LaneId,
    /// The pin's number among its handle's pins.
    id: u64,
    /// The applied tail the group left.
    next: u64,
    /// Whether the group advanced the tail to `next`.
    advanced: bool,
}

/// A resident handle's pinned lanes, in the order they were applied
/// (`resident::HotRows::lanes`, under the handle's state lock).
pub(crate) struct Pinned {
    /// This handle's cache scope: no other handle, of this stream or any
    /// other, in this process shares it, so a handle that is loaded again
    /// starts with nothing cached and reads the store.
    scope: u64,
    pins: VecDeque<Pin>,
    /// The newest pin of each pinned lane.
    newest: HashMap<([u8; 16], LaneId), u64>,
    last_id: u64,
    /// Monotonic revision bumped whenever the committer applies a lane row.
    rev: u64,
    /// Active request-scoped `SeedGuard` reference count per lane.
    in_flight_seeds: HashMap<([u8; 16], LaneId), usize>,
    /// Originating predecessor segment id for currently handle-resident
    /// predecessor-seeded producer rows.
    origins: HashMap<([u8; 16], Box<str>), u32>,
}

impl Default for Pinned {
    fn default() -> Self {
        static SCOPES: AtomicU64 = AtomicU64::new(1);
        Self {
            scope: SCOPES.fetch_add(1, Ordering::Relaxed),
            pins: VecDeque::new(),
            newest: HashMap::new(),
            last_id: 0,
            rev: 0,
            in_flight_seeds: HashMap::new(),
            origins: HashMap::new(),
        }
    }
}

/// A handle's pinned lanes, allocated with its first lane: a stream that
/// never uses a producer id or a sequence holds one empty pointer.
#[derive(Default)]
pub(crate) struct Lanes(Option<Box<Pinned>>);

impl Lanes {
    fn pins(&mut self) -> &mut Pinned {
        self.0.get_or_insert_with(Box::default)
    }

    /// This handle's cache scope.
    pub(crate) fn scope(&mut self) -> u64 {
        self.pins().scope
    }

    pub(crate) fn rev(&self) -> u64 {
        self.0.as_ref().map_or(0, |p| p.rev)
    }

    fn bump_rev(&mut self) {
        let p = self.pins();
        p.rev = p.rev.saturating_add(1);
    }

    fn is_pinned(&self, key_hash: &[u8; 16], lane: &LaneId) -> bool {
        self.0
            .as_ref()
            .is_some_and(|p| p.newest.contains_key(&(*key_hash, lane.clone())))
    }

    fn in_flight(&self, key_hash: &[u8; 16], lane: &LaneId) -> usize {
        self.0
            .as_ref()
            .and_then(|p| p.in_flight_seeds.get(&(*key_hash, lane.clone())).copied())
            .unwrap_or(0)
    }

    fn add_seed_ref(&mut self, key_hash: [u8; 16], lane: LaneId) {
        let slot = self
            .pins()
            .in_flight_seeds
            .entry((key_hash, lane))
            .or_insert(0);
        *slot = slot.saturating_add(1);
    }

    fn sub_seed_ref(&mut self, key_hash: [u8; 16], lane: &LaneId) -> usize {
        let Some(p) = self.0.as_mut() else {
            return 0;
        };
        let key = (key_hash, lane.clone());
        match p.in_flight_seeds.get_mut(&key) {
            Some(count) if *count > 1 => {
                *count = count.saturating_sub(1);
                *count
            }
            Some(_) => {
                p.in_flight_seeds.remove(&key);
                0
            }
            None => 0,
        }
    }

    fn origin(&self, key_hash: &[u8; 16], id: &str) -> Option<u32> {
        self.0
            .as_ref()
            .and_then(|p| p.origins.get(&(*key_hash, id.into())).copied())
    }

    fn set_origin(&mut self, key_hash: [u8; 16], id: Box<str>, origin: Option<u32>) {
        match origin {
            Some(seg_id) => {
                self.pins().origins.insert((key_hash, id), seg_id);
            }
            None => {
                if let Some(p) = self.0.as_mut() {
                    p.origins.remove(&(key_hash, id));
                }
            }
        }
    }

    fn pin(&mut self, key_hash: [u8; 16], lane: LaneId, next: u64, advanced: bool) {
        self.pins().pin(key_hash, lane, next, advanced);
    }

    fn take_durable(&mut self, durable: u64) -> Vec<([u8; 16], LaneId)> {
        match self.0.as_mut() {
            Some(pins) => pins.take_durable(durable),
            None => Vec::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn pinned(&self) -> usize {
        self.0.as_ref().map_or(0, |pins| pins.pins.len())
    }
}

impl Pinned {
    fn pin(&mut self, key_hash: [u8; 16], lane: LaneId, next: u64, advanced: bool) {
        self.last_id = self.last_id.saturating_add(1);
        let id = self.last_id;
        self.newest.insert((key_hash, lane.clone()), id);
        self.pins.push_back(Pin {
            key_hash,
            lane,
            id,
            next,
            advanced,
        });
    }

    /// The pins whose groups are durable at durable tail `durable`, oldest
    /// first; each with whether it is its lane's newest pin.
    fn take_durable(&mut self, durable: u64) -> Vec<([u8; 16], LaneId)> {
        let mut released = Vec::new();
        while let Some(pin) = self.pins.front() {
            let is_durable = if pin.advanced {
                durable >= pin.next
            } else {
                durable > pin.next
            };
            if !is_durable {
                break;
            }
            let Some(pin) = self.pins.pop_front() else {
                break;
            };
            let lane = (pin.key_hash, pin.lane);
            if self.newest.get(&lane) == Some(&pin.id) {
                self.newest.remove(&lane);
                released.push(lane);
            }
        }
        released
    }
}

/// The lanes a group applied to a stream (`StreamOverlay::publish_into`)
/// and the tail it left.
pub(in crate::shard) struct Applied<'a> {
    pub identity: [u8; 16],
    pub producers: &'a HashMap<([u8; 16], String), ProducerRow>,
    pub seqs: &'a HashMap<[u8; 16], String>,
    pub next: u64,
    pub advanced: bool,
}

/// Result of checking a handle + lane cache for one lane before async lookup.
#[derive(Debug, PartialEq)]
pub(in crate::shard) enum Acquire {
    /// Held on the handle with an active seed ref; carries `(origin_seg, row)`
    /// if the lane is a predecessor-seeded producer row.
    Held(Option<(u32, ProducerRow)>),
    /// Absent from both handle and cache; carries the handle's lane revision.
    Missing(u64),
}

/// Result of installing an asynchronously resolved lane seed on a handle.
#[derive(Debug, PartialEq)]
pub(crate) enum Install {
    /// Installed (or superseded by an already-held/cached row) with an active
    /// seed ref; carries `(origin_seg, row)` if the winning row is predecessor-seeded.
    Installed(Option<(u32, ProducerRow)>),
    /// The handle's lane revision advanced while the caller awaited async I/O
    /// and the lane is absent from handle & cache: re-read the child's store.
    StaleRev,
}

/// Parameters for `StreamState::try_install_seed`.
pub(in crate::shard) struct SeedInstall {
    pub identity: [u8; 16],
    pub key_hash: [u8; 16],
    pub lane: LaneId,
    pub row: LaneRow,
    pub rev_before: u64,
}

impl StreamState {
    fn lane_key(&mut self, identity: [u8; 16], key_hash: [u8; 16], lane: LaneId) -> LaneKey {
        LaneKey {
            scope: self.hot.lanes.scope(),
            identity,
            key_hash,
            lane,
        }
    }

    /// A group applied `applied`'s lanes (they are in `producers` and
    /// `seqs` already): each is pinned until the group is durable and
    /// leaves the cache, which may hold the row it replaced. Lanes whose
    /// groups are durable by now move to the cache.
    pub(in crate::shard) fn lanes_applied(&mut self, applied: &Applied<'_>, cache: &LaneCache) {
        if !applied.producers.is_empty() || !applied.seqs.is_empty() {
            self.hot.lanes.bump_rev();
        }
        for (key_hash, id) in applied.producers.keys() {
            self.hot
                .lanes
                .set_origin(*key_hash, id.as_str().into(), None);
        }
        let producers = applied.producers.keys();
        let producers = producers.map(|(key, id)| (*key, LaneId::Producer(id.as_str().into())));
        let seqs = applied.seqs.keys().map(|key| (*key, LaneId::Seq));
        for (key_hash, lane) in producers.chain(seqs) {
            let key = self.lane_key(applied.identity, key_hash, lane.clone());
            cache.remove(&key);
            let pins = &mut self.hot.lanes;
            pins.pin(key_hash, lane, applied.next, applied.advanced);
        }
        self.release_durable_lanes(applied.identity, cache);
    }
}

enum Inserted {
    BadKind,
    Ok(Option<(u32, ProducerRow)>),
}

impl StreamState {
    fn take_durable_row(
        &mut self,
        key_hash: [u8; 16],
        lane: &LaneId,
        keep_resident: bool,
    ) -> Option<LaneRow> {
        match lane {
            LaneId::Seq if keep_resident => self.seqs.get(&key_hash).cloned().map(LaneRow::Seq),
            LaneId::Seq => self.seqs.remove(&key_hash).map(LaneRow::Seq),
            LaneId::Producer(id) => {
                let plane = (key_hash, id.to_string());
                let row = if keep_resident {
                    self.producers.get(&plane).copied()
                } else {
                    self.producers.remove(&plane)
                };
                row.map(|r| LaneRow::Producer(None, r))
            }
        }
    }

    /// Move every lane whose newest pin is durable from the handle to the
    /// cache, with the row the handle holds for it (keeping handle residence
    /// while any request-scoped `SeedGuard` holds a reference).
    pub(in crate::shard) fn release_durable_lanes(
        &mut self,
        identity: [u8; 16],
        cache: &LaneCache,
    ) {
        let durable = self.durable.next;
        for (key_hash, lane) in self.hot.lanes.take_durable(durable) {
            let keep = self.hot.lanes.in_flight(&key_hash, &lane) > 0;
            let row = self.take_durable_row(key_hash, &lane, keep);
            if row.is_some() {
                let key = self.lane_key(identity, key_hash, lane);
                cache.put(key, row);
            }
        }
    }

    fn insert_row(&mut self, key_hash: [u8; 16], lane: &LaneId, row: LaneRow) -> Inserted {
        match (lane, row) {
            (LaneId::Seq, LaneRow::Seq(seq)) => {
                self.seqs.insert(key_hash, seq);
                Inserted::Ok(None)
            }
            (LaneId::Producer(id), LaneRow::Producer(origin, row)) => {
                self.producers.insert((key_hash, id.to_string()), row);
                self.hot.lanes.set_origin(key_hash, id.clone(), origin);
                Inserted::Ok(origin.map(|seg| (seg, row)))
            }
            (LaneId::Seq, LaneRow::Producer(_, _)) | (LaneId::Producer(_), LaneRow::Seq(_)) => {
                Inserted::BadKind
            }
        }
    }

    /// Check the handle and lane cache for `lane` of `key_hash`. When present,
    /// ensures handle residence and acquires a request-scoped seed reference.
    pub(in crate::shard) fn acquire_lane(
        &mut self,
        identity: [u8; 16],
        key_hash: [u8; 16],
        lane: &LaneId,
        cache: &LaneCache,
    ) -> Acquire {
        match lane {
            LaneId::Seq if self.seqs.contains_key(&key_hash) => {
                self.hot.lanes.add_seed_ref(key_hash, lane.clone());
                return Acquire::Held(None);
            }
            LaneId::Producer(id) => {
                if let Some(&row) = self.producers.get(&(key_hash, id.to_string())) {
                    let origin = self.hot.lanes.origin(&key_hash, id).map(|seg| (seg, row));
                    self.hot.lanes.add_seed_ref(key_hash, lane.clone());
                    return Acquire::Held(origin);
                }
            }
            _ => {}
        }
        let key = self.lane_key(identity, key_hash, lane.clone());
        match cache.get(&key) {
            Known::Row(row) => match self.insert_row(key_hash, lane, row) {
                Inserted::Ok(origin) => {
                    self.hot.lanes.add_seed_ref(key_hash, lane.clone());
                    Acquire::Held(origin)
                }
                Inserted::BadKind => Acquire::Missing(self.hot.lanes.rev()),
            },
            Known::Absent | Known::Unknown => Acquire::Missing(self.hot.lanes.rev()),
        }
    }

    /// Install an asynchronously resolved lane seed unless a held/cached row
    /// already wins or the handle's lane revision moved since `rev_before`.
    pub(in crate::shard) fn try_install_seed(
        &mut self,
        req: SeedInstall,
        cache: &LaneCache,
    ) -> Install {
        self.release_durable_lanes(req.identity, cache);
        if let Acquire::Held(origin) =
            self.acquire_lane(req.identity, req.key_hash, &req.lane, cache)
        {
            return Install::Installed(origin);
        }
        if self.hot.lanes.rev() != req.rev_before {
            return Install::StaleRev;
        }
        let cached_row = req.row.clone();
        let Inserted::Ok(origin) = self.insert_row(req.key_hash, &req.lane, req.row) else {
            return Install::Installed(None);
        };
        let key = self.lane_key(req.identity, req.key_hash, req.lane.clone());
        cache.put(key, Some(cached_row));
        self.hot.lanes.add_seed_ref(req.key_hash, req.lane);
        Install::Installed(origin)
    }

    /// Release one request-scoped seed reference; when none remain and no
    /// un-durable commit pins the lane, evict it from the handle (it stays
    /// in the bounded lane cache).
    pub(in crate::shard) fn release_seed(&mut self, key_hash: [u8; 16], lane: &LaneId) {
        if self.hot.lanes.sub_seed_ref(key_hash, lane) == 0
            && !self.hot.lanes.is_pinned(&key_hash, lane)
        {
            match lane {
                LaneId::Seq => {
                    self.seqs.remove(&key_hash);
                }
                LaneId::Producer(id) => {
                    self.producers.remove(&(key_hash, id.to_string()));
                    self.hot.lanes.set_origin(key_hash, id.clone(), None);
                }
            }
        }
    }

    /// Convert an active seed reference into a tail-advancing durability pin
    /// when a submitted request times out while possibly still queued.
    pub(in crate::shard) fn defuse_seed(&mut self, key_hash: [u8; 16], lane: LaneId) {
        self.hot.lanes.sub_seed_ref(key_hash, &lane);
        let next = self.applied.next;
        self.hot.lanes.pin(key_hash, lane, next, false);
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Acquire, Applied, ENTRY_OVERHEAD, Install, Known, LaneCache, LaneId, LaneKey, LaneRow,
        Pinned, SeedInstall,
    };
    use crate::shard::StreamState;
    use std::collections::HashMap;

    const ID: [u8; 16] = [7; 16];
    const KEY: [u8; 16] = [3; 16];

    fn state() -> StreamState {
        StreamState {
            durable: Default::default(),
            applied: Default::default(),
            producers: HashMap::new(),
            seqs: HashMap::new(),
            queue: Default::default(),
            hot: Default::default(),
            pending: Default::default(),
        }
    }

    fn writer() -> LaneId {
        LaneId::Producer("writer".into())
    }

    /// A group applies `row` for producer `writer` and `seq` for the key's
    /// sequence lane, leaving the applied tail at `next`.
    fn apply(st: &mut StreamState, cache: &LaneCache, row: u64, seq: &str, next: u64) {
        let advanced = next != st.applied.next;
        st.applied.next = next;
        let rows = HashMap::from([((KEY, "writer".to_string()), (1, row, next, [0; 16]))]);
        let seqs = HashMap::from([(KEY, seq.to_string())]);
        st.producers.extend(rows.clone());
        st.seqs.extend(seqs.clone());
        let applied = Applied {
            identity: ID,
            producers: &rows,
            seqs: &seqs,
            next,
            advanced,
        };
        st.lanes_applied(&applied, cache);
    }

    /// The sequence of producer `writer`'s row on the handle.
    fn writer_seq(st: &StreamState) -> Option<u64> {
        let row = st.producers.get(&(KEY, "writer".to_string()));
        row.map(|row| row.1)
    }

    fn cached(st: &mut StreamState, cache: &LaneCache, lane: LaneId) -> Known<LaneRow> {
        let key = st.lane_key(ID, KEY, lane);
        cache.get(&key)
    }

    /// The cache holds its byte budget, least recently used out first, and
    /// charges an entry its texts.
    #[test]
    fn the_cache_holds_its_budget_least_recently_used_out_first() {
        let cache = LaneCache::new(10 * ENTRY_OVERHEAD);
        let key = |n: u8| LaneKey {
            scope: 1,
            identity: [n; 16],
            key_hash: KEY,
            lane: LaneId::Seq,
        };
        for n in 0..14 {
            cache.put(key(n), None);
            // Keep the first lane the most recently used.
            assert_eq!(cache.get(&key(0)), Known::Absent);
        }
        assert_eq!(cache.held(), (10, 10 * ENTRY_OVERHEAD));
        assert_eq!(cache.get(&key(1)), Known::Unknown, "the oldest left");
        assert_eq!(cache.get(&key(13)), Known::Absent);
        cache.remove(&key(0));
        assert_eq!(cache.held(), (9, 9 * ENTRY_OVERHEAD));
        // A sequence text and a producer id (held twice) are charged.
        let texts = LaneCache::new(u64::MAX);
        texts.put(key(1), Some(LaneRow::Seq("abcd".into())));
        let mut named = key(2);
        named.lane = writer();
        texts.put(named, Some(LaneRow::Producer(None, (1, 2, 3, [0; 16]))));
        assert_eq!(texts.held(), (2, 2 * ENTRY_OVERHEAD + 4 + 12));
    }

    /// An applied lane stays on the handle until its group is durable,
    /// then moves to the cache; a request for it is seeded from there; and
    /// the next group that applies it takes its cached row out.
    #[test]
    fn an_applied_lane_is_pinned_until_durable_then_cached_and_never_stale() {
        let cache = LaneCache::new(u64::MAX);
        let mut st = state();
        apply(&mut st, &cache, 0, "a", 1);
        assert_eq!(st.hot.lanes.pinned(), 2);
        assert_eq!(cached(&mut st, &cache, writer()), Known::Unknown);
        // Not durable: nothing is released, however often it is tried.
        st.release_durable_lanes(ID, &cache);
        assert_eq!((st.producers.len(), st.seqs.len()), (1, 1));
        // Durable: both lanes leave the handle for the cache.
        st.durable.next = 1;
        st.release_durable_lanes(ID, &cache);
        assert!(st.producers.is_empty() && st.seqs.is_empty());
        assert_eq!(st.hot.lanes.pinned(), 0);
        let row = LaneRow::Producer(None, (1, 0, 1, [0; 16]));
        assert_eq!(cached(&mut st, &cache, writer()), Known::Row(row));
        assert_eq!(
            cached(&mut st, &cache, LaneId::Seq),
            Known::Row(LaneRow::Seq("a".into()))
        );
        // A request for the lane finds it held again, seeded from the cache.
        assert_eq!(
            st.acquire_lane(ID, KEY, &writer(), &cache),
            Acquire::Held(None)
        );
        assert_eq!(writer_seq(&st), Some(0));
        // The next group applies a newer row: the cached one is gone at once.
        apply(&mut st, &cache, 1, "b", 2);
        assert_eq!(cached(&mut st, &cache, writer()), Known::Unknown);
        assert_eq!(cached(&mut st, &cache, LaneId::Seq), Known::Unknown);
        assert_eq!(writer_seq(&st), Some(1));
        // Release the earlier request's seed ref before durability check.
        st.release_seed(KEY, &writer());
        // Its durability releases the newer row, never the seed's.
        st.durable.next = 2;
        st.release_durable_lanes(ID, &cache);
        let row = LaneRow::Producer(None, (1, 1, 2, [0; 16]));
        assert_eq!(cached(&mut st, &cache, writer()), Known::Row(row));
        assert!(st.producers.is_empty() && st.hot.lanes.pinned() == 0);
    }

    /// A group that consumed no offset leaves the durable tail where it
    /// was, so the tail reaching it proves nothing: its lanes stay pinned
    /// until a later group is durable.
    #[test]
    fn a_group_that_consumed_no_offset_is_released_by_a_later_durable_group() {
        let cache = LaneCache::new(u64::MAX);
        let mut st = state();
        st.applied.next = 5;
        st.durable.next = 5;
        apply(&mut st, &cache, 0, "a", 5);
        st.release_durable_lanes(ID, &cache);
        assert_eq!(st.hot.lanes.pinned(), 2, "not provably durable");
        assert_eq!(st.producers.len(), 1);
        apply(&mut st, &cache, 1, "b", 6);
        st.durable.next = 6;
        st.release_durable_lanes(ID, &cache);
        assert_eq!(st.hot.lanes.pinned(), 0);
        let row = LaneRow::Producer(None, (1, 1, 6, [0; 16]));
        assert_eq!(
            cached(&mut st, &cache, writer()),
            Known::Row(row),
            "the newest row"
        );
    }

    /// A seed preserves predecessor provenance across release + cache reload,
    /// leaves the handle when its request drops, rejects stale revisions after
    /// cache eviction, and never replaces an already-held child row.
    #[test]
    fn a_seed_preserves_provenance_rejects_stale_rev_and_releases_on_drop() {
        let cache = LaneCache::new(u64::MAX);
        let mut st = state();
        let prow = (1, 2, 42, [7; 16]);
        let rev0 = match st.acquire_lane(ID, KEY, &writer(), &cache) {
            Acquire::Missing(rev) => rev,
            other => panic!("expected Missing, got {other:?}"),
        };
        assert_eq!(
            st.try_install_seed(
                SeedInstall {
                    identity: ID,
                    key_hash: KEY,
                    lane: writer(),
                    row: LaneRow::Producer(Some(7), prow),
                    rev_before: rev0,
                },
                &cache,
            ),
            Install::Installed(Some((7, prow)))
        );
        // Concurrent second acquire sees the same origin while in flight.
        assert_eq!(
            st.acquire_lane(ID, KEY, &writer(), &cache),
            Acquire::Held(Some((7, prow)))
        );
        st.release_seed(KEY, &writer());
        assert_eq!(st.producers.len(), 1, "still held by first ref");
        st.release_seed(KEY, &writer());
        assert!(st.producers.is_empty(), "idle seed leaves handle on drop");
        assert!(
            st.hot.lanes.0.as_ref().unwrap().in_flight_seeds.is_empty(),
            "zero-ref seed entry is removed from in_flight_seeds"
        );
        assert_eq!(st.hot.lanes.pinned(), 0, "idle seed never creates a pin");
        // Reload from 4 MiB cache preserves parent provenance.
        assert_eq!(
            st.acquire_lane(ID, KEY, &writer(), &cache),
            Acquire::Held(Some((7, prow)))
        );
        st.release_seed(KEY, &writer());
        // Child commit replaces origin with None and bumps rev; evicting cache
        // afterwards forces StaleRev on any delayed older async seed.
        apply(&mut st, &cache, 3, "m", 1);
        st.durable.next = 1;
        st.release_durable_lanes(ID, &cache);
        let key = st.lane_key(ID, KEY, writer());
        cache.remove(&key);
        assert_eq!(
            st.try_install_seed(
                SeedInstall {
                    identity: ID,
                    key_hash: KEY,
                    lane: writer(),
                    row: LaneRow::Producer(Some(0), prow),
                    rev_before: rev0,
                },
                &cache,
            ),
            Install::StaleRev
        );
        assert!(st.producers.is_empty(), "stale seed must not be installed");
        // Mismatched lane/row kind installs nothing.
        let rev1 = st.hot.lanes.rev();
        let other = [9; 16];
        assert_eq!(
            st.try_install_seed(
                SeedInstall {
                    identity: ID,
                    key_hash: other,
                    lane: LaneId::Seq,
                    row: LaneRow::Producer(None, prow),
                    rev_before: rev1,
                },
                &cache,
            ),
            Install::Installed(None)
        );
        assert!(!st.seqs.contains_key(&other));
        // defuse_seed converts an active seed into a durability pin.
        assert_eq!(
            st.try_install_seed(
                SeedInstall {
                    identity: ID,
                    key_hash: other,
                    lane: LaneId::Seq,
                    row: LaneRow::Seq("s".into()),
                    rev_before: rev1,
                },
                &cache,
            ),
            Install::Installed(None)
        );
        st.defuse_seed(other, LaneId::Seq);
        assert_eq!(st.hot.lanes.pinned(), 1);
    }

    /// Every handle has its own cache scope: what one handle cached is not
    /// another's, even for the same segment identity.
    #[test]
    fn two_handles_never_share_a_cached_lane() {
        let cache = LaneCache::new(u64::MAX);
        assert_ne!(Pinned::default().scope, Pinned::default().scope);
        let (mut first, mut second) = (state(), state());
        apply(&mut first, &cache, 0, "a", 1);
        first.durable.next = 1;
        first.release_durable_lanes(ID, &cache);
        assert!(matches!(
            second.acquire_lane(ID, KEY, &writer(), &cache),
            Acquire::Missing(_)
        ));
        assert_eq!(
            first.acquire_lane(ID, KEY, &writer(), &cache),
            Acquire::Held(None)
        );
    }

    #[test]
    fn lane_cache_budget_and_known_helpers() {
        assert_eq!(super::LANE_CACHE_BYTES, 4 * 1024 * 1024);
        assert!(Known::<u32>::Unknown.is_unknown());
        assert!(!Known::<u32>::Absent.is_unknown());
        assert!(!Known::Row(7u32).is_unknown());
        assert_eq!(Known::Row(7u32).row(), Some(7));
        assert_eq!(Known::<u32>::Absent.row(), None);
        assert_eq!(Known::<u32>::Unknown.row(), None);
    }

    #[test]
    fn in_flight_seed_keeps_durable_rows_and_lanes_applied_bumps_rev() {
        let cache = LaneCache::new(u64::MAX);
        let mut st = state();
        let rev0 = st.hot.lanes.rev();
        let empty = Applied {
            identity: ID,
            producers: &HashMap::new(),
            seqs: &HashMap::new(),
            next: 0,
            advanced: false,
        };
        st.lanes_applied(&empty, &cache);
        assert_eq!(st.hot.lanes.rev(), rev0, "empty apply keeps rev");

        let mut prods = HashMap::new();
        prods.insert((KEY, "writer".into()), (1, 0, 1, [0; 16]));
        st.producers
            .insert((KEY, "writer".into()), (1, 0, 1, [0; 16]));
        let only_prod = Applied {
            identity: ID,
            producers: &prods,
            seqs: &HashMap::new(),
            next: 1,
            advanced: true,
        };
        st.lanes_applied(&only_prod, &cache);
        let rev1 = st.hot.lanes.rev();
        assert_eq!(rev1, rev0 + 1, "producer-only apply bumps rev");

        let mut seqs = HashMap::new();
        seqs.insert(KEY, "s1".into());
        st.seqs.insert(KEY, "s1".into());
        let only_seq = Applied {
            identity: ID,
            producers: &HashMap::new(),
            seqs: &seqs,
            next: 2,
            advanced: true,
        };
        st.lanes_applied(&only_seq, &cache);
        assert_eq!(st.hot.lanes.rev(), rev1 + 1, "seq-only apply bumps rev");

        // Resident uncached lanes must be acquired directly from handle state.
        assert_eq!(
            st.acquire_lane(ID, KEY, &LaneId::Seq, &cache),
            Acquire::Held(None)
        );
        assert_eq!(
            st.acquire_lane(ID, KEY, &writer(), &cache),
            Acquire::Held(None)
        );
        // Durable release must keep rows resident while seed refs are in flight.
        st.durable.next = 2;
        st.release_durable_lanes(ID, &cache);
        assert!(st.seqs.contains_key(&KEY), "in-flight seed keeps seq");
        assert!(
            st.producers.contains_key(&(KEY, "writer".into())),
            "in-flight seed keeps producer"
        );
        st.release_seed(KEY, &LaneId::Seq);
        st.release_seed(KEY, &writer());
        assert!(st.seqs.is_empty() && st.producers.is_empty());
    }
}
