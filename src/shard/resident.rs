//! A resident stream handle and the rows it keeps hot.
//!
//! The committer is the only writer of a stream's consumer records, so once
//! one is read or written through a resident handle the handle can hold it:
//! later commit groups take it from there instead of a store read on the
//! shard's one serial commit path. A group leaves its records on the handle
//! just before its write (`keep_hot_rows`); a group refused before the write
//! leaves nothing, and a failed write retires the engine and every handle it
//! holds (TLA-005-F5). An evicted handle takes its records with it, and the
//! next one reloads them. A billed stream's billing meta is resident the same
//! way, on the handle's applied tail (layout 6, f3: `billing_for_commit`).
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use super::{ShardEngine, StreamHandle, StreamState, TailFields, TailRing, now_ms};

/// Which handles are resident, and which leave (`evict`).
pub(super) mod evict;
/// What each stream took between two beats (`growth`).
pub(super) mod growth;
/// The most handles a shard held between two beats (`peak`, the lead's ruling L3).
pub(super) mod peak;
use crate::queue::{ConsumerLifecycle, ConsumerRecord};

/// Maximum resident delivery rows kept per hot native queue handle.
const MAX_HOT_DELIVERIES: usize = 256;
/// Maximum resident range rows kept per hot native queue handle.
const MAX_HOT_RANGES: usize = 32;

/// Lookup result for a cached native-queue row on a resident handle.
#[derive(Default)]
pub(in crate::shard) enum HotRow<T = Vec<u8>> {
    Hit(Option<T>),
    #[default]
    Miss,
}

/// A native queue's committed hot rows held on its resident `StreamHandle`
/// across commit groups. Only written from `keep_hot_rows()` (committed
/// state) or seeded read-only from `engine.db` during `warm_native`.
pub(in crate::shard) struct NativeHot {
    pub(in crate::shard) state: crate::native_queue::rows::StateRow,
    /// Encoded live delivery rows by offset; deleted deliveries are removed.
    deliveries: BTreeMap<u64, Vec<u8>>,
    /// Encoded range rows by range index (`None` caches known absence).
    ranges: BTreeMap<u64, Option<Vec<u8>>>,
}

impl NativeHot {
    pub(in crate::shard) fn new(state: crate::native_queue::rows::StateRow) -> Self {
        Self {
            state,
            deliveries: BTreeMap::new(),
            ranges: BTreeMap::new(),
        }
    }

    pub(in crate::shard) fn has_delivery(&self, offset: u64) -> bool {
        self.deliveries.contains_key(&offset)
    }

    pub(in crate::shard) fn has_range(&self, index: u64) -> bool {
        (!self.state.deleting && self.state.range_bytes == 0) || self.ranges.contains_key(&index)
    }

    pub(in crate::shard) fn seed_delivery(&mut self, offset: u64, raw: Vec<u8>) {
        if self.deliveries.len() >= MAX_HOT_DELIVERIES && !self.deliveries.contains_key(&offset) {
            self.deliveries.pop_first();
        }
        self.deliveries.insert(offset, raw);
    }

    pub(in crate::shard) fn seed_range(&mut self, index: u64, raw: Option<Vec<u8>>) {
        if self.ranges.len() >= MAX_HOT_RANGES && !self.ranges.contains_key(&index) {
            self.ranges.pop_first();
        }
        self.ranges.insert(index, raw);
    }

    fn apply_stage(
        &mut self,
        state: crate::native_queue::rows::StateRow,
        rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    ) {
        let deleting = state.deleting;
        let range_bytes = state.range_bytes;
        self.state = state;
        if deleting {
            self.deliveries.clear();
            self.ranges.clear();
            return;
        }
        if range_bytes == 0 {
            self.ranges.clear();
        }
        self.apply_rows(rows);
    }

    fn apply_rows(&mut self, rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>) {
        for (key, value) in rows {
            let Some((fam, offset)) = parse_native_offset_key(&key) else {
                continue;
            };
            match (fam, value) {
                (crate::native_queue::keys::DELIVERY, Some(raw)) => {
                    self.seed_delivery(offset, raw);
                }
                (crate::native_queue::keys::DELIVERY, None) => {
                    self.deliveries.remove(&offset);
                }
                (crate::native_queue::keys::RANGE, val) => self.seed_range(offset, val),
                _ => {}
            }
        }
    }
}

/// Parse a queue row key of the form `hash ‖ 'Q' ‖ fam ‖ u64 BE`.
pub(in crate::shard) fn parse_native_offset_key(key: &[u8]) -> Option<(u8, u64)> {
    if key.len() != 26 || key[16] != crate::keyspace::QUEUE_TAG {
        return None;
    }
    let fam = key[crate::native_queue::keys::FAMILY_AT];
    let offset = u64::from_be_bytes(key[18..26].try_into().ok()?);
    Some((fam, offset))
}

/// The rows a resident handle holds for the committer.
#[derive(Default)]
pub(crate) struct HotRows {
    /// Consumer records by name as the last staged group left them. A
    /// consumer with no record, or a deleted one, is never held and reads
    /// the store again, so names a stream churns through do not pile up.
    // mt-lint: allow(name-keyed-map): consumer names are scoped by the handle's tenant-qualified stream hash
    configs: HashMap<String, ConsumerRecord>,
    /// Native queue committed state, active deliveries, and range rows.
    /// Boxed so ordinary stream handles do not pay for `NativeHot` inline.
    native: HotRow<Box<NativeHot>>,
    /// The lanes pinned on this handle until their groups are durable
    /// (`lane_rows::lane_cache`).
    pub(super) lanes: super::lane_rows::lane_cache::Lanes,
}

impl HotRows {
    /// Hold every consumer record a group read or wrote.
    pub(super) fn keep(
        &mut self,
        // mt-lint: allow(name-keyed-map): a group's consumer records of the one stream this handle is
        configs: &HashMap<String, ConsumerRecord>,
    ) {
        for (consumer, record) in configs {
            self.keep_config(consumer, record);
        }
    }

    /// Hold a committed native queue stage on this resident handle; clears
    /// when the queue no longer exists.
    pub(super) fn keep_native(
        &mut self,
        state: crate::native_queue::rows::StateRow,
        exists: bool,
        rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    ) {
        if !exists {
            self.native = HotRow::Miss;
            return;
        }
        match self.native_mut() {
            Some(hot) => hot.apply_stage(state, rows),
            None => {
                let mut hot = NativeHot::new(state);
                if !hot.state.deleting {
                    hot.apply_rows(rows);
                }
                self.native = HotRow::Hit(Some(Box::new(hot)));
            }
        }
    }

    /// Seed committed native queue rows loaded from the store during
    /// `warm_native`, only when nothing is resident yet.
    pub(super) fn seed_native_if_absent(&mut self, hot: Option<NativeHot>) {
        if matches!(self.native, HotRow::Miss) {
            self.native = HotRow::Hit(hot.map(Box::new));
        }
    }

    /// Only a successful state lookup can seed a missing row. Staging
    /// consumes that observation once, then the group's overlay takes over.
    pub(super) fn take_native_state(&mut self) -> HotRow<crate::native_queue::rows::StateRow> {
        match &self.native {
            HotRow::Hit(Some(hot)) => HotRow::Hit(Some(hot.state.clone())),
            HotRow::Hit(None) => {
                self.native = HotRow::Miss;
                HotRow::Hit(None)
            }
            HotRow::Miss => HotRow::Miss,
        }
    }

    /// The resident native queue rows, if loaded.
    pub(in crate::shard) fn native(&self) -> Option<&NativeHot> {
        match &self.native {
            HotRow::Hit(row) => row.as_deref(),
            HotRow::Miss => None,
        }
    }

    /// Mutable access to resident native queue rows, if loaded.
    pub(in crate::shard) fn native_mut(&mut self) -> Option<&mut NativeHot> {
        match &mut self.native {
            HotRow::Hit(row) => row.as_deref_mut(),
            HotRow::Miss => None,
        }
    }

    /// Look up a cached `DELIVERY` or `RANGE` row value.
    pub(in crate::shard) fn native_row(&self, fam: u8, offset: u64) -> HotRow {
        let Some(hot) = self.native() else {
            return HotRow::Miss;
        };
        if fam == crate::native_queue::keys::DELIVERY {
            hot.deliveries
                .get(&offset)
                .cloned()
                .map_or(HotRow::Miss, |v| HotRow::Hit(Some(v)))
        } else if fam == crate::native_queue::keys::RANGE {
            if !hot.state.deleting && hot.state.range_bytes == 0 {
                return HotRow::Hit(None);
            }
            hot.ranges
                .get(&offset)
                .cloned()
                .map_or(HotRow::Miss, HotRow::Hit)
        } else {
            HotRow::Miss
        }
    }

    /// The resident record of `consumer`, if any.
    pub(super) fn config(&self, consumer: &str) -> Option<&ConsumerRecord> {
        self.configs.get(consumer)
    }

    /// Hold `record` as `consumer`'s record; a deleted one lets go of it.
    pub(super) fn keep_config(&mut self, consumer: &str, record: &ConsumerRecord) {
        if record.state == ConsumerLifecycle::Deleted {
            self.configs.remove(consumer);
        } else {
            self.configs.insert(consumer.to_owned(), record.clone());
        }
    }
}

impl ShardEngine {
    /// A fresh handle for `hash` at the stored `tail` (a native queue's when
    /// `native_queue`) holding its unsealed `pending` pages, no row resident.
    pub(super) fn fresh_handle(
        &self,
        hash: [u8; 16],
        tail: TailFields,
        native_queue: bool,
        pending: crate::spill::pending::PendingPages,
    ) -> Arc<StreamHandle> {
        Arc::new(StreamHandle {
            owner: Arc::downgrade(&self.db),
            hash,
            state: Mutex::new(StreamState {
                durable: tail.clone(),
                applied: tail,
                producers: HashMap::new(),
                seqs: HashMap::new(),
                queue: crate::queue::QueueState::default(),
                hot: HotRows::default(),
                pending,
            }),
            waiter: super::waiters::HandleWaiter::of(&self.layout.waiters, &hash),
            ring: Mutex::new(TailRing::default()),
            ring_pins: 0.into(),
            last_touch_ms: now_ms().unsigned_abs().into(),
            pressure: std::sync::OnceLock::new(),
            native_queue: native_queue.into(),
        })
    }

    /// How many stream handles are resident. A count, so a poisoned
    /// handle map is still counted.
    pub(crate) fn resident_streams(&self) -> usize {
        self.streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
    /// The records each stream took since the last call, which the heartbeat makes once a beat
    /// (S5, `hot_entity`); `None` the first time. It locks no stream.
    pub(crate) fn take_append_growth(&self) -> Option<growth::Growth> {
        self.layout.append_growth.take()
    }

    /// Resident handle for `hash`, if currently loaded.
    pub(crate) fn resident_handle(&self, hash: &[u8; 16]) -> Option<Arc<StreamHandle>> {
        self.streams.lock().ok()?.get(hash).cloned()
    }

    /// Look up a cached `StateRow` on `hash`'s resident handle.
    pub(in crate::shard) fn hot_native_state(
        &self,
        hash: &[u8; 16],
    ) -> Option<crate::native_queue::rows::StateRow> {
        let handle = self.resident_handle(hash)?;
        handle.hot(|h| h.native().map(|n| n.state.clone()))?
    }

    /// Look up a cached `DELIVERY` or `RANGE` row from the resident handle
    /// named by `key`.
    pub(in crate::shard) fn hot_native_row(&self, key: &[u8]) -> HotRow {
        let Some((fam, offset)) = parse_native_offset_key(key) else {
            return HotRow::Miss;
        };
        let Ok(hash) = <[u8; 16]>::try_from(&key[..16]) else {
            return HotRow::Miss;
        };
        let Some(handle) = self.resident_handle(&hash) else {
            return HotRow::Miss;
        };
        handle
            .hot(|h| h.native_row(fam, offset))
            .unwrap_or(HotRow::Miss)
    }

    /// Tests: clear resident native-queue caches on every loaded handle so
    /// cold-start or direct-DB-mutation tests read the store.
    #[cfg(test)]
    pub(crate) fn clear_hot_native(&self) {
        let handles: Vec<Arc<StreamHandle>> = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        for handle in handles {
            handle.hot(|h| h.native = HotRow::Miss);
        }
        self.layout.queue_debt.invalidate();
    }
}

impl StreamHandle {
    /// Whether this handle's container pressure attribution is already bound.
    pub(crate) fn has_pressure(&self) -> bool {
        self.pressure.get().is_some()
    }

    /// Whether anything but the resident map and the tail ring holds this
    /// handle: a reader, a commit group, or the unsealed set.
    pub(super) fn held(self: &Arc<Self>) -> bool {
        let pins = self.ring_pins.load(std::sync::atomic::Ordering::Relaxed);
        Arc::strong_count(self) > 1 + pins as usize
    }

    /// Run `f` on the handle's hot rows under its state lock. A poisoned
    /// state holds nothing resident: `None`, and the caller reads the store.
    pub(super) fn hot<T>(&self, f: impl FnOnce(&mut HotRows) -> T) -> Option<T> {
        let mut state = self.state.lock().ok()?;
        Some(f(&mut state.hot))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{HotRow, HotRows, NativeHot};
    use crate::native_queue::keys;
    use crate::native_queue::rows::StateRow;

    #[test]
    fn empty_range_bytes_derives_absent_range_without_allocating() {
        let mut hot = HotRows::default();
        let state = StateRow {
            range_bytes: 0,
            ..StateRow::default()
        };
        hot.seed_native_if_absent(Some(NativeHot::new(state.clone())));
        assert!(hot.native().expect("seeded").has_range(0));
        assert!(hot.native().expect("seeded").has_range(7));
        assert!(matches!(hot.native_row(keys::RANGE, 0), HotRow::Hit(None)));
        assert!(hot.native().expect("seeded").ranges.is_empty());

        let deleting = StateRow {
            deleting: true,
            ..state.clone()
        };
        let mut del_hot = HotRows::default();
        del_hot.seed_native_if_absent(Some(NativeHot::new(deleting)));
        assert!(!del_hot.native().expect("seeded").has_range(0));
        assert!(matches!(del_hot.native_row(keys::RANGE, 0), HotRow::Miss));

        let nonempty = StateRow {
            range_bytes: 64,
            ..state
        };
        let mut ne_hot = HotRows::default();
        ne_hot.seed_native_if_absent(Some(NativeHot::new(nonempty.clone())));
        assert!(!ne_hot.native().expect("seeded").has_range(0));
        assert!(matches!(ne_hot.native_row(keys::RANGE, 0), HotRow::Miss));

        ne_hot
            .native_mut()
            .expect("seeded")
            .seed_range(0, Some(vec![1, 2]));
        assert!(ne_hot.native().expect("seeded").has_range(0));
        assert!(matches!(
            ne_hot.native_row(keys::RANGE, 0),
            HotRow::Hit(Some(ref v)) if v == &[1, 2]
        ));

        let cleared = StateRow {
            range_bytes: 0,
            ..nonempty.clone()
        };
        ne_hot.keep_native(cleared, true, BTreeMap::new());
        assert!(ne_hot.native().expect("kept").ranges.is_empty());
        ne_hot.keep_native(nonempty.clone(), true, BTreeMap::new());
        assert!(matches!(ne_hot.native_row(keys::RANGE, 0), HotRow::Miss));

        let hash = [7u8; 16];
        let mut rows = BTreeMap::new();
        rows.insert(keys::by_offset(&hash, keys::DELIVERY, 3), Some(vec![9]));
        let mut fresh_del = HotRows::default();
        let del_state = StateRow {
            deleting: true,
            ..StateRow::default()
        };
        fresh_del.keep_native(del_state, true, rows.clone());
        assert!(matches!(
            fresh_del.native_row(keys::DELIVERY, 3),
            HotRow::Miss
        ));

        let mut fresh_live = HotRows::default();
        fresh_live.keep_native(nonempty, true, rows);
        assert!(matches!(
            fresh_live.native_row(keys::DELIVERY, 3),
            HotRow::Hit(Some(ref v)) if v == &[9]
        ));
    }

    #[test]
    fn hot_rows_boxes_native_state_so_streams_do_not_pay_for_it_inline() {
        let size = std::mem::size_of::<HotRows>();
        assert!(
            size <= 72,
            "HotRows is {size} bytes; NativeHot should be boxed"
        );
    }
}
