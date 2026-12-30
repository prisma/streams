//! A queue's rows within one commit group: the state row, and every row the
//! group staged, readable by the group's later operations before the batch
//! is written (read-your-writes inside the group). Rows not staged are read
//! from the shard log, which already holds every earlier group's write.
use std::collections::BTreeMap;
use std::ops::Bound;

use crate::native_queue::rows::StateRow;
use crate::native_queue::{NqRefusal, keys};
use crate::shard::layout::queue_gauges;

/// A row write staged by one queue operation, flushed into the commit
/// group's `WriteBatch` only when that operation succeeds (`Q-8B`).
pub(in crate::shard::transaction) enum OpWrite {
    Put(Vec<u8>, Vec<u8>),
    PutUntil(Vec<u8>, Vec<u8>, i64),
    Delete(Vec<u8>),
}

/// Staged update to `LayoutState`'s retry-sweep cursor (`Q-8B` / ASTRA-5).
#[derive(Clone, Copy)]
pub(in crate::shard::transaction) enum RetryCursorUpdate {
    Unchanged,
    Clear,
    Set(crate::shard::layout::RetrySweepCursor),
}

/// Snapshot of a `NativeStage` before one operation, restored if the
/// operation returns `Err` (`Q-8B`).
pub(in crate::shard::transaction) struct StageCheckpoint {
    state: StateRow,
    exists: bool,
    container: [u8; 16],
    state_dirty: bool,
    rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    hints: crate::native_queue::hints::HintRanges,
    became_due: u32,
    ended_ops: u64,
    retry_cursor: RetryCursorUpdate,
}

pub(in crate::shard::transaction) struct NativeStage {
    pub state: StateRow,
    /// Whether the queue exists (its state row was found or created).
    pub exists: bool,
    /// The queue's container in the shard's gauges (`StateRow::container`).
    pub container: [u8; 16],
    pub state_dirty: bool,
    /// Staged rows: `Some` put, `None` delete.
    pub rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// Buffered row writes for the operation currently in flight (`Q-8B`).
    pub op_writes: Vec<OpWrite>,
    /// The queue's bytes per category the shard's gauges hold for it.
    pub gauged: u64,
    /// Whether this queue's operations staged gauge moves in this group.
    pub gauges_staged: bool,
    /// The frontier as the shard log held it when the group loaded the
    /// queue: what the group's frontier moves start from (trim hints).
    pub loaded_frontier: u64,
    /// The references this group resolved, by offset (trim hints).
    pub hints: crate::native_queue::hints::HintRanges,
    /// The sequences of this group's hint rows for the queue.
    pub hint_seqs: Vec<u64>,
    /// The queue clock of the operation being staged.
    pub now: i64,
    /// The messages the group made due at once.
    pub became_due: u32,
    /// The queue operations of the messages the operation being staged ended.
    pub ended_ops: u64,
    /// Staged update to `LayoutState`'s retry sweep cursor, applied only when
    /// the enclosing operation succeeds (`Q-8B` / ASTRA-5).
    pub retry_cursor: RetryCursorUpdate,
    /// What a claim could find before the group's first operation, and the
    /// parked claims the group so far leaves something for (`wakes`).
    pub found: Option<super::wakes::Claimable>,
    pub wake: crate::shard::waiters::QueueWake,
}

impl NativeStage {
    /// Invariant F on insert: a put into a time-ordered family lowers its
    /// floor to the entry's time, and the state row carries it in the same
    /// batch as the entry.
    fn lower_floor(&mut self, key: &[u8]) {
        let (Some(&fam), Some(at)) = (key.get(keys::FAMILY_AT), key_time(key)) else {
            return;
        };
        if key.get(16) != Some(&crate::keyspace::QUEUE_TAG) {
            return;
        }
        if let Some(floor) = self.state.floors.of(fam) {
            let lowered = (*floor).min(at);
            if lowered != *floor {
                *floor = lowered;
                self.state_dirty = true;
            }
        }
    }

    /// Raise a family's floor to the first live entry a scan from the
    /// floor found (`i64::MAX` when it found none). Not a state change on
    /// its own: it rides the batch only if the state row is written.
    pub(in crate::shard::transaction) fn raise_floor(&mut self, fam: u8, first: Option<i64>) {
        if let Some(floor) = self.state.floors.of(fam) {
            *floor = (*floor).max(first.unwrap_or(i64::MAX));
        }
    }

    /// Reset any time-ordered family floor whose exact live count reached
    /// zero so subsequent claims, warm-ups and sweeps skip scanning empty
    /// tombstone ranges.
    fn reset_empty_floors(&mut self) {
        let s = &mut self.state;
        if s.leased == 0 {
            s.floors.leases = i64::MAX;
        }
        if s.retrying == 0 {
            s.floors.retries = i64::MAX;
            s.floors.retry_cycle = i64::MAX;
        }
        if s.scheduled == 0 {
            s.floors.avail = i64::MAX;
        }
        if s.failed == 0 {
            s.floors.fail_expiry = i64::MAX;
        }
    }

    pub(in crate::shard::transaction) fn absent() -> Self {
        Self {
            state: StateRow::default(),
            exists: false,
            container: [0; 16],
            state_dirty: false,
            rows: BTreeMap::new(),
            op_writes: Vec::new(),
            gauged: 0,
            gauges_staged: false,
            loaded_frontier: 0,
            hints: crate::native_queue::hints::HintRanges::default(),
            hint_seqs: Vec::new(),
            now: 0,
            became_due: 0,
            ended_ops: 0,
            retry_cursor: RetryCursorUpdate::Unchanged,
            found: None,
            wake: Default::default(),
        }
    }

    /// The queue's stage as `engine`'s shard log holds it: its stored state
    /// row and no staged row; [`Self::absent`] when it has no state row, and
    /// `StateRow::stored`'s refusal for one of an earlier format.
    pub(in crate::shard::transaction) async fn load(
        engine: &crate::shard::ShardEngine,
        hash: &[u8; 16],
    ) -> Result<Self, NqRefusal> {
        #[cfg(test)]
        crate::shard::test_support::held_native_state_read(&engine.prefix).await;
        let raw = match engine.db.get(keys::state(hash)).await {
            Ok(Some(raw)) => raw,
            Ok(None) => return Ok(Self::absent()),
            Err(e) => return Err(NqRefusal::Internal(e.to_string())),
        };
        let state = StateRow::stored(hash, &raw)?;
        Ok(Self {
            container: state.container(),
            gauged: queue_gauges::queue_bytes(&state),
            loaded_frontier: state.frontier,
            state,
            exists: true,
            ..Self::absent()
        })
    }

    pub(in crate::shard::transaction) fn checkpoint(&self) -> StageCheckpoint {
        StageCheckpoint {
            state: self.state.clone(),
            exists: self.exists,
            container: self.container,
            state_dirty: self.state_dirty,
            rows: self.rows.clone(),
            hints: self.hints.clone(),
            became_due: self.became_due,
            ended_ops: self.ended_ops,
            retry_cursor: self.retry_cursor,
        }
    }

    pub(in crate::shard::transaction) fn restore(&mut self, cp: StageCheckpoint) {
        self.state = cp.state;
        self.exists = cp.exists;
        self.container = cp.container;
        self.state_dirty = cp.state_dirty;
        self.rows = cp.rows;
        self.hints = cp.hints;
        self.became_due = cp.became_due;
        self.ended_ops = cp.ended_ops;
        self.retry_cursor = cp.retry_cursor;
        self.op_writes.clear();
    }
}

impl super::super::CommitTransaction<'_> {
    pub(super) async fn nq_load(&self, hash: &[u8; 16]) -> Result<NativeStage, NqRefusal> {
        NativeStage::load(self.engine, hash).await
    }

    pub(super) fn nq_put(&mut self, st: &mut NativeStage, key: Vec<u8>, value: Vec<u8>) {
        st.lower_floor(&key);
        st.rows.insert(key.clone(), Some(value.clone()));
        st.op_writes.push(OpWrite::Put(key, value));
    }

    /// [`Self::nq_put`] of a row the store drops by itself from `expires_at` on.
    pub(super) fn nq_put_until(
        &mut self,
        st: &mut NativeStage,
        row: (Vec<u8>, Vec<u8>),
        expires_at: i64,
    ) {
        let (key, value) = row;
        st.rows.insert(key.clone(), Some(value.clone()));
        st.op_writes.push(OpWrite::PutUntil(key, value, expires_at));
    }

    pub(super) fn nq_delete(&mut self, st: &mut NativeStage, key: Vec<u8>) {
        st.rows.insert(key.clone(), None);
        st.op_writes.push(OpWrite::Delete(key));
    }

    /// Flush buffered row writes and any staged retry-sweep cursor update of a
    /// succeeded queue operation into the commit group (`Q-8B`).
    pub(super) fn nq_commit_op_writes(&mut self, hash: [u8; 16], st: &mut NativeStage) {
        for write in st.op_writes.drain(..) {
            match write {
                OpWrite::Put(key, value) => self.batch.put(&key, &value),
                OpWrite::PutUntil(key, value, expires_at) => {
                    let options = slatedb::config::PutOptions {
                        ttl: slatedb::config::Ttl::ExpireAtMillis(expires_at),
                    };
                    self.batch.put_with_options(&key, &value, &options);
                }
                OpWrite::Delete(key) => self.batch.delete(&key),
            }
            self.extra_writes = true;
        }
        match std::mem::replace(&mut st.retry_cursor, RetryCursorUpdate::Unchanged) {
            RetryCursorUpdate::Unchanged => {}
            RetryCursorUpdate::Set(c) => self.engine.layout.set_retry_sweep_cursor(hash, c),
            RetryCursorUpdate::Clear => {
                let _ = self.engine.layout.take_retry_sweep_cursor(&hash);
            }
        }
    }

    pub(super) async fn nq_get(
        &self,
        st: &NativeStage,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, String> {
        if let Some(staged) = st.rows.get(key) {
            return Ok(staged.clone());
        }
        #[cfg(test)]
        crate::shard::test_support::held_native_row_read(&self.engine.prefix).await;
        self.engine
            .db
            .get(key)
            .await
            .map(|v| v.map(|b| b.to_vec()))
            .map_err(|e| e.to_string())
    }

    /// Up to `limit` live rows with keys in `[from, to)`, in key order,
    /// merging the group's staged rows over the shard log's.
    pub(super) async fn nq_scan(
        &self,
        st: &NativeStage,
        range: (Vec<u8>, Vec<u8>),
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let (from, to) = range;
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        // Stored rows: read past the limit by the staged deletes in range so
        // deleted rows cannot starve the page.
        let staged_in_range = st.rows.range(from.clone()..to.clone()).count();
        let want = limit.saturating_add(staged_in_range);
        #[cfg(test)]
        crate::shard::test_support::held_native_index_read(&self.engine.prefix).await;
        let mut it = self
            .engine
            .db
            .scan_with_options(
                from.clone()..to.clone(),
                &crate::native_queue::scan_options(),
            )
            .await
            .map_err(|e| e.to_string())?;
        for _ in 0..want {
            let Some(kv) = it.next().await.map_err(|e| e.to_string())? else {
                break;
            };
            merged.insert(kv.key.to_vec(), Some(kv.value.to_vec()));
        }
        for (k, v) in st.rows.range(from..to) {
            merged.insert(k.clone(), v.clone());
        }
        Ok(merged
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .take(limit)
            .collect())
    }

    /// Up to `limit` live entries of a time-ordered family, from its floor
    /// (for `avail`, from the later of the floor and the cursor), raising
    /// the floor to the first entry found.
    pub(super) async fn nq_index_scan(
        &self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        fam: u8,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let Some(range) = index_range(hash, fam, st) else {
            st.raise_floor(fam, None);
            return Ok(Vec::new());
        };
        let rows = self.nq_scan(st, range, limit).await?;
        st.raise_floor(fam, rows.first().and_then(|(k, _)| key_time(k)));
        Ok(rows)
    }

    /// For a claim at `t`: the live entries of a time-ordered family, read
    /// from where [`Self::nq_index_scan`] starts through its first live entry
    /// past `t` or at most `limit` stored rows (plus one per row the group
    /// staged in range, so its deletes cannot starve the read), with the
    /// time of the first entry past `t` among them: `i64::MAX` when the
    /// read reached the family's end without one, `None` when it stopped at
    /// the limit first. No stored row past that entry is read, and a staged
    /// row past the last stored row read is left out, so the rows are every
    /// live entry of a prefix of the family. Raises no floor: only the
    /// caller knows which entries it consumed.
    pub(super) async fn nq_due_scan(
        &self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        fam: u8,
        read: (usize, i64),
    ) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, Option<i64>), String> {
        let (limit, t) = read;
        let Some((from, to)) = index_range(hash, fam, st) else {
            return Ok((Vec::new(), Some(i64::MAX)));
        };
        let want = limit.saturating_add(st.rows.range(from.clone()..to.clone()).count());
        #[cfg(test)]
        crate::shard::test_support::held_native_index_read(&self.engine.prefix).await;
        let mut it = self
            .engine
            .db
            .scan_with_options(
                from.clone()..to.clone(),
                &crate::native_queue::scan_options(),
            )
            .await
            .map_err(|e| e.to_string())?;
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        let mut ended = false;
        for _ in 0..want {
            let Some(kv) = it.next().await.map_err(|e| e.to_string())? else {
                ended = true;
                break;
            };
            let key = kv.key.to_vec();
            // A row the group deleted does not end the read.
            let past = key_time(&key).is_some_and(|at| at > t) && st.rows.get(&key) != Some(&None);
            merged.insert(key, Some(kv.value.to_vec()));
            if past {
                break;
            }
        }
        let end = if ended {
            Bound::Excluded(to)
        } else {
            merged
                .keys()
                .next_back()
                .map_or(Bound::Excluded(from.clone()), |k| {
                    Bound::Included(k.clone())
                })
        };
        for (k, v) in st.rows.range((Bound::Included(from), end)) {
            merged.insert(k.clone(), v.clone());
        }
        let rows: Vec<_> = merged
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .collect();
        let next = rows
            .iter()
            .filter_map(|(k, _)| key_time(k))
            .find(|at| *at > t);
        Ok((rows, next.or(ended.then_some(i64::MAX))))
    }

    /// Writes the shard's queue gauges this operation moved, then the state
    /// row if anything changed it.
    pub(super) fn nq_flush_state(&mut self, hash: &[u8; 16], st: &mut NativeStage) {
        self.nq_flush_gauges(st);
        if st.state_dirty {
            st.reset_empty_floors();
            let raw = st.state.encode();
            self.batch.put(keys::state(hash), raw);
            self.extra_writes = true;
            st.state_dirty = false;
        }
    }
}

/// Whether a time-ordered index family has zero live entries by `StateRow`'s
/// exact counters.
fn family_empty(state: &StateRow, fam: u8) -> bool {
    match fam {
        keys::LEASES => state.leased == 0,
        keys::RETRIES => state.retrying == 0,
        keys::AVAIL => state.scheduled == 0,
        keys::FAIL_EXPIRY => state.failed == 0,
        _ => false,
    }
}

/// The time of a time-ordered index key (the eight bytes after
/// `'Q' ‖ gen ‖ hash ‖ family`).
pub(super) fn key_time(key: &[u8]) -> Option<i64> {
    let at = <[u8; 8]>::try_from(key.get(keys::FAMILY_AT + 1..keys::FAMILY_AT + 9)?).ok()?;
    i64::try_from(u64::from_be_bytes(at)).ok()
}

/// The key range of one row family.
pub(super) fn family_range(hash: &[u8; 16], fam: u8) -> (Vec<u8>, Vec<u8>) {
    (keys::family(hash, fam), keys::family_end(hash, fam))
}

/// The key range of a time-ordered family from its floor on: every live
/// entry by invariant F. `None` when the floor says the family is empty.
pub(super) fn floor_range(
    hash: &[u8; 16],
    fam: u8,
    st: &mut NativeStage,
) -> Option<(Vec<u8>, Vec<u8>)> {
    if family_empty(&st.state, fam) {
        return None;
    }
    let floor = *st.state.floors.of(fam)?;
    if floor == i64::MAX {
        return None;
    }
    let mut from = keys::family(hash, fam);
    from.extend_from_slice(&u64::try_from(floor).unwrap_or(0).to_be_bytes());
    Some((from, family_range(hash, fam).1))
}

/// The key range an index scan reads: [`floor_range`], for `avail` from
/// the later of the floor and the cursor.
pub(super) fn index_range(
    hash: &[u8; 16],
    fam: u8,
    st: &mut NativeStage,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let (mut from, to) = floor_range(hash, fam, st)?;
    let s = &st.state;
    if fam == keys::AVAIL && s.cursor_started {
        let cursor = keys::by_time(hash, fam, s.cursor_at, s.cursor_off.saturating_add(1));
        from = from.max(cursor);
    }
    Some((from, to))
}

#[cfg(test)]
mod floor_reset_tests {
    use super::{NativeStage, family_empty, floor_range};
    use crate::native_queue::keys;

    #[test]
    fn empty_family_resets_floors_and_skips_floor_range_for_all_four_families() {
        let hash = [7u8; 16];
        let mut st = NativeStage::absent();
        st.state.floors.leases = 10;
        st.state.floors.retries = 20;
        st.state.floors.retry_cycle = 25;
        st.state.floors.avail = 30;
        st.state.floors.fail_expiry = 40;

        for fam in [keys::LEASES, keys::RETRIES, keys::AVAIL, keys::FAIL_EXPIRY] {
            assert!(family_empty(&st.state, fam));
            assert!(floor_range(&hash, fam, &mut st).is_none());
        }
        assert!(!family_empty(&st.state, keys::DELIVERY));

        st.reset_empty_floors();
        assert_eq!(st.state.floors.leases, i64::MAX);
        assert_eq!(st.state.floors.retries, i64::MAX);
        assert_eq!(st.state.floors.retry_cycle, i64::MAX);
        assert_eq!(st.state.floors.avail, i64::MAX);
        assert_eq!(st.state.floors.fail_expiry, i64::MAX);

        // Non-zero counts keep their floors and produce ranges.
        st.state.leased = 1;
        st.state.retrying = 1;
        st.state.scheduled = 1;
        st.state.failed = 1;
        st.state.floors.leases = 10;
        st.state.floors.retries = 20;
        st.state.floors.retry_cycle = 25;
        st.state.floors.avail = 30;
        st.state.floors.fail_expiry = 40;
        st.reset_empty_floors();
        assert_eq!(st.state.floors.leases, 10);
        assert_eq!(st.state.floors.retries, 20);
        assert_eq!(st.state.floors.retry_cycle, 25);
        assert_eq!(st.state.floors.avail, 30);
        assert_eq!(st.state.floors.fail_expiry, 40);
        for fam in [keys::LEASES, keys::RETRIES, keys::AVAIL, keys::FAIL_EXPIRY] {
            assert!(!family_empty(&st.state, fam));
            assert!(floor_range(&hash, fam, &mut st).is_some());
        }
    }
}
