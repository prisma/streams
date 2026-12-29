//! The shard's queue-state gauge and its bound (S3b-DESIGN §8.2-§8.4,
//! SCALING-DESIGN rev 4 §6.4; edge change #246 as amended). The rows the
//! shard's queues keep in its log are bounded by `BOUND_BYTES`, all of them
//! together: open deliveries (leased, retrying), failed ones, scheduled
//! messages with the pages that ride in their rows, the dedup keys that count
//! against their queue's budget, and the offsets marked for a frontier to
//! pass.
//!
//! At the bound the refusal is per container first, then per queue: a
//! container at or over its share (the bound ÷ the containers with state),
//! and within it a queue at or over its share of the container's bytes, has
//! its claims lease nothing new and its scheduled sends and its sends with
//! fresh dedup keys refused. Nothing else is refused, least of all what ends
//! state.
//!
//! A queue's bytes follow from its state row's exact gauges with one fixed
//! weight per message, key or marker (its rows' keys and values and a 32-byte
//! entry overhead each, rounded up). The committer, the only writer, keeps the
//! shard's and every container's sums and puts them as `'N'` rows in the batch
//! that changes them: `'N' ‖ 16` holds the shard's bytes, `'N' ‖ 21` the rows'
//! generation, `'N' ‖ 32 ‖ container` a container's bytes and its queues with
//! state. They are read once, by the engine's first queue operation.
//!
//! A group's moves are staged apart from the written sums and put in its
//! batch at the next generation; the next group's first queue operation
//! takes them as written if the generation row holds that generation, and
//! drops them otherwise (a group that was rejected wrote nothing), so the
//! sums never hold a move the shard log does not.
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// The shard's queue-state bound (512 MiB for 1-shard shared-cell
/// compaction safety, edge change #283; lowered from provisional 2 GiB).
pub(crate) const BOUND_BYTES: u64 = 512 << 20;

/// Bytes one message holds, at least what its rows are: an open
/// delivery's (until layout 11 a row and a lease entry; now a lease's one row,
/// or a retry's row and entry); a
/// failed one's row and its two failure entries; a scheduled entry (38-byte
/// key, 12-byte value) and its by-offset row (30 + 8); a dedup entry (38 +
/// 17) and the expiry entry (46) each had until layout 11, whose bytes stay in
/// the weight so that the bound refuses where it did. Each row adds 32 bytes;
/// rounded up to 8.
pub(crate) const W_ACTIVE: u64 = 224;
pub(crate) const W_FAILED: u64 = 296;
pub(crate) const W_DELAYED: u64 = 160;
pub(crate) const W_DEDUP: u64 = 168;
/// A marker's stored bytes: its 26-byte key, no value, the entry's 32.
pub(crate) const W_MARKER: u64 = 58;

const TAG: u8 = crate::keyspace::tag::QUEUE_GAUGE;
const SHARD_ID: u8 = 16;
const GENERATION_ID: u8 = 21;
const REBUILD_ID: u8 = 22;
const CONTAINER_ID: u8 = 32;
/// The end of the ids gauges own.
const CONTAINER_END: u8 = CONTAINER_ID + 1;

/// A queue's bytes, from its gauges.
pub(crate) fn queue_bytes(s: &crate::native_queue::rows::StateRow) -> u64 {
    let weighed = [
        (s.leased.saturating_add(s.retrying), W_ACTIVE),
        (s.failed, W_FAILED),
        (s.scheduled, W_DELAYED),
        (s.dedup.live(), W_DEDUP),
        (s.cleanup_markers, W_MARKER),
    ];
    weighed.iter().fold(s.inline_bytes, |sum, (count, weight)| {
        sum.saturating_add(count.saturating_mul(*weight))
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ContainerTotals {
    bytes: u64,
    /// Its queues with state.
    queues: u64,
}

/// The shard's sums at one generation.
#[derive(Debug, Default)]
struct Totals {
    generation: u64,
    shard: u64,
    /// The containers with state.
    with_state: u64,
    containers: BTreeMap<[u8; 16], ContainerTotals>,
}

#[derive(Debug, Default)]
struct Sums {
    /// As the shard log holds them.
    written: Totals,
    /// As one group's moves, not yet known to be written, leave them; of the
    /// containers, those it touched.
    staged: Option<Totals>,
}

impl Sums {
    /// `staged`'s group was written: its sums are the shard log's.
    fn keep(&mut self, staged: Totals) {
        let w = &mut self.written;
        w.generation = staged.generation;
        w.shard = staged.shard;
        w.with_state = staged.with_state;
        for (container, p) in staged.containers {
            if p == ContainerTotals::default() {
                w.containers.remove(&container);
            } else {
                w.containers.insert(container, p);
            }
        }
    }
}

/// The shard's queue gauge (part of the engine's layout state).
#[derive(Default)]
pub(crate) struct QueueGauges {
    sums: Mutex<Option<Sums>>,
    /// Tests: a bound in place of `BOUND_BYTES` (0: the constant).
    bound_for_tests: AtomicU64,
}

impl QueueGauges {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Sums>> {
        // Every update replaces whole values: a poisoned value is whole.
        self.sums
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether the persisted gauges were read.
    pub(crate) fn loaded(&self) -> bool {
        self.lock().is_some()
    }

    /// Tests: as a new engine finds them, unread.
    #[cfg(test)]
    pub(crate) fn unload_for_tests(&self) {
        *self.lock() = None;
    }

    /// Take the persisted `'N'` rows (`rows`: key and value); a row that
    /// does not decode is left out (a later change rewrites it).
    pub(crate) fn load(&self, rows: &[(Vec<u8>, Vec<u8>)]) {
        let mut t = Totals::default();
        for (k, v) in rows {
            let Some((first, second)) = read_u64s(v) else {
                continue;
            };
            if *k == shard_key() {
                t.shard = first;
            } else if *k == generation_key() {
                t.generation = first;
            } else if let Some(container) = container_of(k) {
                let p = ContainerTotals {
                    bytes: first,
                    queues: second,
                };
                t.containers.insert(container, p);
            }
        }
        t.with_state = t.containers.values().map(|p| u64::from(p.bytes != 0)).sum();
        *self.lock() = Some(Sums {
            written: t,
            staged: None,
        });
    }

    pub(crate) fn bound(&self) -> u64 {
        match self.bound_for_tests.load(Ordering::Relaxed) {
            0 => BOUND_BYTES,
            n => n,
        }
    }

    #[cfg(test)]
    pub(crate) fn set_bound_for_tests(&self, bytes: u64) {
        self.bound_for_tests.store(bytes, Ordering::Relaxed);
    }

    /// The generation of the staged moves, if a group staged any.
    pub(crate) fn staged_generation(&self) -> Option<u64> {
        self.lock()
            .as_ref()
            .and_then(|s| s.staged.as_ref())
            .map(|s| s.generation)
    }

    /// The staged moves' group is over: they become the written sums when
    /// its batch was written, and are dropped when it was not.
    pub(crate) fn settle(&self, written: bool) {
        let mut guard = self.lock();
        let Some(sums) = guard.as_mut() else {
            return;
        };
        let Some(staged) = sums.staged.take() else {
            return;
        };
        if written {
            sums.keep(staged);
        }
    }

    /// Stage a queue of `container` moving from `before` to `after` bytes
    /// (`moved`), without encoding rows yet; `false` when it did not move. The
    /// commit group's rows are emitted once, by
    /// [`Self::take_staged_rows_and_settle`].
    pub(crate) fn stage(&self, container: [u8; 16], moved: (u64, u64)) -> bool {
        let (before, after) = moved;
        if before == after {
            return false;
        }
        let mut guard = self.lock();
        let Sums { written, staged } = guard.get_or_insert_with(Sums::default);
        let s = staged.get_or_insert_with(|| Totals {
            generation: written.generation.wrapping_add(1),
            shard: written.shard,
            with_state: written.with_state,
            containers: BTreeMap::new(),
        });
        let p = s.containers.entry(container).or_insert_with(|| {
            let held = written.containers.get(&container);
            held.copied().unwrap_or_default()
        });
        let had = p.bytes != 0;
        s.shard = s.shard.saturating_sub(before).saturating_add(after);
        p.bytes = p.bytes.saturating_sub(before).saturating_add(after);
        p.queues = (p.queues + u64::from(after != 0)).saturating_sub(u64::from(before != 0));
        s.with_state = (s.with_state + u64::from(p.bytes != 0)).saturating_sub(u64::from(had));
        true
    }

    /// The `'N'` rows of what this commit group moved, for its batch, the
    /// staged moves settled into the written sums under the same lock: the
    /// shard's, one a container it touched, and the generation.
    pub(crate) fn take_staged_rows_and_settle(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut guard = self.lock();
        let Some(sums) = guard.as_mut() else {
            return Vec::new();
        };
        let Some(staged) = sums.staged.take() else {
            return Vec::new();
        };
        let containers = staged.containers.iter().map(|(container, p)| {
            let value = [p.bytes.to_le_bytes(), p.queues.to_le_bytes()].concat();
            (container_key(container), value)
        });
        let mut out: Vec<_> = containers.collect();
        out.push((shard_key(), staged.shard.to_le_bytes().to_vec()));
        out.push((generation_key(), staged.generation.to_le_bytes().to_vec()));
        sums.keep(staged);
        out
    }

    /// Whether a queue of `container` holding `queue` bytes is refused at the
    /// bound: the shard at it, the container at or over its share of it, the
    /// queue at or over its share of the container's bytes (so the container's
    /// largest queue always is, and one that holds nothing never). The group's
    /// staged sums count.
    pub(crate) fn limited(&self, container: [u8; 16], queue: u64) -> bool {
        let bound = self.bound();
        let guard = self.lock();
        let Some(sums) = guard.as_ref() else {
            return false;
        };
        let now = sums.staged.as_ref().unwrap_or(&sums.written);
        let held = now.containers.get(&container);
        let Some(p) = held.or_else(|| sums.written.containers.get(&container)) else {
            return false;
        };
        now.shard >= bound
            && p.bytes >= bound / now.with_state.max(1)
            && queue >= p.bytes / p.queues.max(1)
    }

    /// The shard's bytes, the group's staged moves counted.
    #[cfg(test)]
    pub(crate) fn shard(&self) -> u64 {
        self.lock().as_ref().map_or(0, |s| {
            s.staged.as_ref().map_or(s.written.shard, |st| st.shard)
        })
    }
}

/// Encoded `(key, value)` gauge seed rows.
pub(crate) type GaugeRows = Vec<(Vec<u8>, Vec<u8>)>;

impl crate::shard::ShardEngine {
    /// Read `(container, queue_bytes)` for each live queue in `hashes` whose
    /// state row exists in this shard and holds non-zero queue-state bytes
    /// (for recomputing `'N'` rows on split and merge, `Q-2`).
    pub(crate) async fn read_queue_gauge_entries(
        &self,
        hashes: &[[u8; 16]],
    ) -> Result<Vec<([u8; 16], u64)>, String> {
        let mut out = Vec::new();
        for hash in hashes {
            let Some(raw) = self
                .db
                .get(crate::native_queue::keys::state(hash))
                .await
                .map_err(|e| format!("queue state read: {e}"))?
            else {
                continue;
            };
            let state = crate::native_queue::rows::StateRow::decode(&raw)
                .map_err(|e| format!("queue state decode: {e}"))?;
            let bytes = queue_bytes(&state);
            if bytes > 0 {
                out.push((state.container(), bytes));
            }
        }
        Ok(out)
    }

    /// Encode persisted `'N'` (`QUEUE_GAUGE`) seed rows from `(container, bytes)`
    /// entries of every live queue in a child or merged shard (`Q-2`).
    pub(crate) fn encode_queue_gauge_seed(entries: &[([u8; 16], u64)]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut shard = 0u64;
        let mut containers: BTreeMap<[u8; 16], ContainerTotals> = BTreeMap::new();
        for &(container, bytes) in entries {
            if bytes == 0 {
                continue;
            }
            shard = shard.saturating_add(bytes);
            let p = containers.entry(container).or_default();
            p.bytes = p.bytes.saturating_add(bytes);
            p.queues += 1;
        }
        if containers.is_empty() {
            return Vec::new();
        }
        let mut out: Vec<(Vec<u8>, Vec<u8>)> = containers
            .into_iter()
            .map(|(container, p)| {
                let value = [p.bytes.to_le_bytes(), p.queues.to_le_bytes()].concat();
                (container_key(&container), value)
            })
            .collect();
        out.push((shard_key(), shard.to_le_bytes().to_vec()));
        out.push((generation_key(), 1u64.to_le_bytes().to_vec()));
        out
    }

    /// Mark each split child carrying rostered queues for lazy `'N'` gauge
    /// rebuild on its first queue operation (zero store GETs during the
    /// split pause, `Q-2`).
    pub(crate) async fn seed_split_queue_gauges<C>(
        &self,
        plan: &mut [(GaugeRows, C)],
    ) -> Result<(), String> {
        for (routed, _) in plan {
            if !roster_hashes(routed).is_empty() {
                routed.push((rebuild_key(), Vec::new()));
            }
        }
        Ok(())
    }

    /// Mark a merged shard carrying rostered queues for lazy `'N'` gauge
    /// rebuild on its first queue operation (`Q-2`).
    pub(crate) async fn seed_merge_queue_gauges(
        _sources: &[&Self],
        merged: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), String> {
        if !roster_hashes(merged).is_empty() {
            merged.push((rebuild_key(), Vec::new()));
        }
        Ok(())
    }

    /// Recompute persisted `'N'` (`QUEUE_GAUGE`) rows from this shard's own
    /// `'Q'` roster and queue state rows (`Q-2`).
    pub(crate) async fn rebuild_queue_gauges(&self) -> Result<GaugeRows, String> {
        let from = crate::native_queue::keys::roster_prefix();
        let mut to = from.clone();
        if let Some(last) = to.last_mut() {
            *last += 1;
        }
        let mut it = self
            .db
            .scan_with_options(from..to, &crate::native_queue::scan_options())
            .await
            .map_err(|e| format!("queue roster scan: {e}"))?;
        let mut hashes = std::collections::BTreeSet::new();
        while let Some(kv) = it
            .next()
            .await
            .map_err(|e| format!("queue roster scan: {e}"))?
        {
            if let Some((_, hash)) = crate::native_queue::keys::decode_roster(&kv.key) {
                hashes.insert(hash);
            }
        }
        let hashes: Vec<[u8; 16]> = hashes.into_iter().collect();
        let entries = self.read_queue_gauge_entries(&hashes).await?;
        Ok(Self::encode_queue_gauge_seed(&entries))
    }

    /// Tests: this engine's queue gauges.
    #[cfg(test)]
    pub(crate) fn queue_gauges_for_tests(&self) -> &QueueGauges {
        &self.layout.queue_gauges
    }
}

/// Unique queue hashes named by `tag::ROSTER` rows in `rows`.
fn roster_hashes(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<[u8; 16]> {
    let mut hashes = std::collections::BTreeSet::new();
    for (key, _) in rows {
        if let Some((_, hash)) = crate::native_queue::keys::decode_roster(key) {
            hashes.insert(hash);
        }
    }
    hashes.into_iter().collect()
}

/// `0xFF×16 ‖ 'N' ‖ id`: a gauge row's key, or a container's before its key
/// (the whole tag is the gauges'; the ids they do not use are unused).
fn id_key(id: u8) -> Vec<u8> {
    let mut k = crate::spill::runindex::sentinel_prefix(TAG);
    k.push(id);
    k
}

/// The keys of every gauge row: ids 16 through 32.
pub(crate) fn key_range() -> (Vec<u8>, Vec<u8>) {
    (shard_key(), id_key(CONTAINER_END))
}

/// The row holding the generation of the gauge rows the shard log holds.
pub(crate) fn generation_key() -> Vec<u8> {
    id_key(GENERATION_ID)
}

/// Marker written by split/merge into a child or merged shard carrying
/// rostered queues so `nq_load_gauges` rebuilds `'N'` once on first queue op.
pub(crate) fn rebuild_key() -> Vec<u8> {
    id_key(REBUILD_ID)
}

/// The generation a generation row holds.
pub(crate) fn read_generation(v: &[u8]) -> Option<u64> {
    read_u64s(v).map(|(generation, _)| generation)
}

fn shard_key() -> Vec<u8> {
    id_key(SHARD_ID)
}

fn container_key(container: &[u8; 16]) -> Vec<u8> {
    let mut k = id_key(CONTAINER_ID);
    k.extend_from_slice(container);
    k
}

/// The container a container row's key names.
fn container_of(key: &[u8]) -> Option<[u8; 16]> {
    let container = key.strip_prefix(&id_key(CONTAINER_ID)[..])?;
    container.try_into().ok()
}

/// A gauge row's value: its bytes, and for a container its queues.
fn read_u64s(v: &[u8]) -> Option<(u64, u64)> {
    let first = u64::from_le_bytes(v.get(..8)?.try_into().ok()?);
    let second = match v.get(8..16) {
        Some(b) => u64::from_le_bytes(b.try_into().ok()?),
        None if v.len() == 8 => 0,
        None => return None,
    };
    Some((first, second))
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: [u8; 16] = [1; 16];
    const B: [u8; 16] = [2; 16];
    const C: [u8; 16] = [3; 16];

    /// A loaded, empty gauge under a bound of 1,000 bytes.
    fn gauge() -> QueueGauges {
        let g = QueueGauges::default();
        g.set_bound_for_tests(1_000);
        g.load(&[]);
        g
    }

    /// Stage each move of `moves`: (container, before, after).
    fn staged(g: &QueueGauges, moves: &[([u8; 16], u64, u64)]) {
        for (container, before, after) in moves {
            assert!(g.stage(*container, (*before, *after)));
        }
    }

    #[test]
    fn the_bound_is_512_mib_unless_a_test_sets_one() {
        assert_eq!(QueueGauges::default().bound(), 536_870_912);
        assert_eq!(gauge().bound(), 1_000);
    }

    #[test]
    fn a_queues_bytes_are_its_counts_by_weight_and_its_inline_pages() {
        let mut dedup = crate::native_queue::dedup_ring::DedupRing::default();
        dedup.add(7);
        let s = crate::native_queue::rows::StateRow {
            leased: 2,
            retrying: 3,
            failed: 5,
            scheduled: 7,
            inline_bytes: 11,
            cleanup_markers: 13,
            dedup,
            ..Default::default()
        };
        let want = 5 * 224 + 5 * 296 + 7 * 160 + 11 + 7 * 168 + 13 * 58;
        assert_eq!(queue_bytes(&s), want);
        assert_eq!(queue_bytes(&Default::default()), 0);
    }

    #[test]
    fn a_container_over_its_share_at_the_bound_is_refused_and_another_is_not() {
        let g = gauge();
        staged(&g, &[(A, 0, 700), (B, 0, 299)]);
        assert_eq!(g.shard(), 999);
        assert!(!g.limited(A, 700), "a byte under the bound");
        staged(&g, &[(B, 299, 300)]);
        assert_eq!(g.shard(), 1_000, "at the bound, a share of 500 each");
        assert!(g.limited(A, 700) && !g.limited(B, 300));
        assert!(!g.limited(C, 1_000), "a container with no state");
        staged(&g, &[(A, 700, 500), (B, 300, 500)]);
        assert!(g.limited(A, 500) && g.limited(B, 500), "each at its share");
        staged(&g, &[(A, 500, 499), (B, 500, 501)]);
        assert!(!g.limited(A, 499) && g.limited(B, 501), "one under it");
    }

    #[test]
    fn within_a_container_only_a_queue_at_or_over_its_share_is_refused() {
        let g = gauge();
        staged(&g, &[(A, 0, 900), (A, 0, 300)]);
        assert!(g.limited(A, 900), "of the container's 1,200, two queues");
        assert!(g.limited(A, 600) && !g.limited(A, 599), "a share of 600");
        assert!(!g.limited(A, 300), "the small queue is not");
        assert!(!g.limited(A, 0), "nor one that holds nothing");
    }

    #[test]
    fn staged_moves_become_written_only_when_their_batch_was() {
        let g = gauge();
        assert!(!g.stage(A, (168, 168)), "nothing moved");
        assert_eq!(g.staged_generation(), None);
        for (written, generation) in [(false, 1), (true, 1), (true, 2)] {
            let held = g.shard();
            staged(&g, &[(A, held, held + 168)]);
            assert_eq!(g.staged_generation(), Some(generation));
            assert_eq!(g.shard(), held + 168, "the group sees its own move");
            g.settle(written);
            let want = held + if written { 168 } else { 0 };
            assert_eq!((g.staged_generation(), g.shard()), (None, want));
        }
        g.settle(true);
        assert_eq!(g.shard(), 336, "no moves to settle");
    }

    #[test]
    fn the_containers_with_state_follow_containers_entering_and_leaving() {
        let g = gauge();
        staged(&g, &[(A, 0, 700), (B, 0, 400)]);
        assert!(g.limited(A, 700) && !g.limited(B, 400), "shares of 500");
        staged(&g, &[(A, 700, 0), (C, 0, 700)]);
        for settled in [false, true] {
            if settled {
                g.settle(true);
            }
            assert!(g.limited(C, 700), "settled {settled}");
            assert!(!g.limited(B, 400), "still two: settled {settled}");
            assert!(!g.limited(A, 700), "it left: settled {settled}");
        }
        staged(&g, &[(C, 700, 0), (B, 400, 1_000)]);
        assert!(g.limited(B, 1_000), "alone, its share is the bound");
        staged(&g, &[(B, 1_000, 999), (C, 0, 1)]);
        assert!(g.limited(B, 999), "two again, a share of 500");
    }

    /// A queue that holds nothing any more is not among its container's
    /// queues: the queue share is of the bytes the others hold.
    #[test]
    fn a_queue_with_no_state_left_leaves_its_containers_queue_count() {
        let g = gauge();
        staged(&g, &[(A, 0, 900), (A, 0, 500)]);
        assert!(g.limited(A, 700) && !g.limited(A, 699), "1,400 of two");
        staged(&g, &[(A, 500, 0), (A, 900, 1_100)]);
        assert!(g.limited(A, 1_100) && !g.limited(A, 1_099), "all of one");
    }

    /// Every gauge row's key, byte for byte (layout 12): `FF×16 ‖ 'N' ‖ id`, a
    /// container's followed by its key; 16 the shard's bytes, 21 the
    /// generation, 32 a container's.
    #[test]
    fn every_gauge_key_is_pinned() {
        let ff = "ff".repeat(16);
        let key = "33".repeat(16);
        let hex = |k: Vec<u8>| crate::crypto::hex(&k);
        let pinned = [
            (hex(shard_key()), format!("{ff}4e10")),
            (hex(generation_key()), format!("{ff}4e15")),
            (hex(container_key(&[0x33; 16])), format!("{ff}4e20{key}")),
            (hex(key_range().0), format!("{ff}4e10")),
            (hex(key_range().1), format!("{ff}4e21")),
        ];
        for (key, want) in pinned {
            assert_eq!(key, want);
        }
        assert_eq!(container_of(&container_key(&B)), Some(B));
        for other in [shard_key(), container_key(&B)[..33].to_vec()] {
            assert_eq!(container_of(&other), None);
        }
    }

    /// A commit group's moves are three rows for one container, whatever it
    /// changed and however often: the shard's bytes, the container's bytes and
    /// queues, the generation. A gauge that reads them answers as the one that
    /// wrote them, a container that holds nothing any more counted in no share.
    #[test]
    fn a_group_writes_each_row_once_and_its_rows_read_back_as_its_sums() {
        let g = gauge();
        assert_eq!(g.take_staged_rows_and_settle(), [], "nothing staged");
        staged(&g, &[(A, 0, 224), (A, 224, 520), (A, 0, 160)]);
        let one = g.take_staged_rows_and_settle();
        assert_eq!(g.staged_generation(), None);
        let pair = |bytes: u64, queues: u64| [bytes.to_le_bytes(), queues.to_le_bytes()].concat();
        let want = [
            (container_key(&A), pair(680, 2)),
            (shard_key(), 680u64.to_le_bytes().to_vec()),
            (generation_key(), 1u64.to_le_bytes().to_vec()),
        ];
        assert_eq!(one, want);
        staged(&g, &[(A, 520, 0), (A, 160, 0), (B, 0, 800), (C, 0, 300)]);
        let two = g.take_staged_rows_and_settle();
        assert_eq!(two.len(), 5);
        assert!(two.contains(&(container_key(&A), pair(0, 0))));
        assert!(two.contains(&(generation_key(), 2u64.to_le_bytes().to_vec())));
        let read = QueueGauges::default();
        read.set_bound_for_tests(1_000);
        read.load(&two);
        for g in [&g, &read] {
            assert_eq!(g.shard(), 1_100);
            assert!(g.limited(B, 800) && !g.limited(B, 799));
            assert!(!g.limited(C, 300), "a share of 500 between two");
            staged(g, &[(B, 800, 801)]);
            assert_eq!(g.staged_generation(), Some(3));
        }
    }

    /// A row whose key is none of the gauges' three, or whose value is neither
    /// 8 nor 16 bytes, is left out, even where it sorts after the row it
    /// imitates.
    #[test]
    fn a_row_that_does_not_decode_is_left_out() {
        let row = |k: Vec<u8>, v: u64| (k, v.to_le_bytes().to_vec());
        let long = |mut k: Vec<u8>| {
            k.extend_from_slice(&[1, 2, 3]);
            k
        };
        let g = gauge();
        g.load(&[
            row(shard_key(), 168),
            row(long(shard_key()), 999),
            row(id_key(SHARD_ID + 1), 999),
            row(generation_key(), 7),
            row(long(generation_key()), 70),
        ]);
        assert_eq!(g.shard(), 168);
        staged(&g, &[(A, 0, 168)]);
        assert_eq!(g.staged_generation(), Some(8));
        assert_eq!(read_generation(&7u64.to_le_bytes()), Some(7));
        let mut twelve = 999u64.to_le_bytes().to_vec();
        twelve.extend_from_slice(&[0; 4]);
        assert_eq!(read_generation(&twelve), None);
        g.load(&[(shard_key(), twelve)]);
        assert_eq!(g.shard(), 0, "a 12-byte value is left out");
    }

    #[test]
    fn encode_queue_gauge_seed_round_trips_into_queue_gauges_load() {
        assert!(crate::shard::ShardEngine::encode_queue_gauge_seed(&[]).is_empty());
        assert!(crate::shard::ShardEngine::encode_queue_gauge_seed(&[(A, 0)]).is_empty());
        let rows = crate::shard::ShardEngine::encode_queue_gauge_seed(&[
            (A, 168),
            (A, 0),
            (A, 336),
            (B, 224),
        ]);
        let g = gauge();
        g.set_bound_for_tests(728);
        g.load(&rows);
        assert_eq!(g.shard(), 728);
        // Container A has 504 >= 728 / 2 = 364 across 2 queues (share 252).
        assert!(g.limited(A, 336));
        assert!(!g.limited(A, 168));
        // Container B has 224 < 364 -> not limited.
        assert!(!g.limited(B, 224));
        staged(&g, &[(B, 224, 225)]);
        assert_eq!(g.staged_generation(), Some(2));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn read_queue_gauge_entries_returns_only_live_nonzero_queues() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let db = crate::keyspace::db_builder("qgauge-read", store.clone())
            .build()
            .await
            .unwrap();
        let engine = crate::shard::ShardEngine::start(
            "00".to_string(),
            std::sync::Arc::new(db),
            store,
            crate::shard::ShardConfig::default(),
            None,
            Default::default(),
        );
        let empty = crate::native_queue::rows::StateRow {
            project_id: Some(crate::tenant::ProjectId::new("proj-a").unwrap()),
            ..Default::default()
        };
        let live = crate::native_queue::rows::StateRow {
            leased: 2,
            project_id: Some(crate::tenant::ProjectId::new("proj-a").unwrap()),
            ..Default::default()
        };
        engine
            .db
            .put(crate::native_queue::keys::state(&A), empty.encode())
            .await
            .unwrap();
        engine
            .db
            .put(crate::native_queue::keys::state(&B), live.encode())
            .await
            .unwrap();
        let got = engine.read_queue_gauge_entries(&[A, B, C]).await.unwrap();
        assert_eq!(got, vec![(live.container(), 2 * W_ACTIVE)]);

        // Split/merge seeding marks children carrying rostered queues without
        // reading queue state rows during the topology pause.
        let roster_a = (crate::native_queue::keys::roster(10, &A), Vec::new());
        let roster_b = (crate::native_queue::keys::roster(20, &B), Vec::new());
        let mut plan = vec![(Vec::new(), ()), (vec![roster_b.clone()], ())];
        engine.seed_split_queue_gauges(&mut plan).await.unwrap();
        assert!(plan[0].0.is_empty(), "child without roster gets no marker");
        assert!(
            plan[1].0.iter().any(|(k, _)| *k == rebuild_key()),
            "child with roster gets rebuild marker"
        );

        let mut empty_merge = Vec::new();
        crate::shard::ShardEngine::seed_merge_queue_gauges(&[&engine], &mut empty_merge)
            .await
            .unwrap();
        assert!(empty_merge.is_empty());
        let mut merged = vec![roster_a.clone(), roster_b.clone()];
        crate::shard::ShardEngine::seed_merge_queue_gauges(&[&engine], &mut merged)
            .await
            .unwrap();
        assert!(merged.iter().any(|(k, _)| *k == rebuild_key()));

        // `rebuild_queue_gauges` scans the shard's own roster and rebuilds `'N'`.
        engine.db.put(&roster_a.0, &roster_a.1).await.unwrap();
        engine.db.put(&roster_b.0, &roster_b.1).await.unwrap();
        let rebuilt = engine.rebuild_queue_gauges().await.unwrap();
        let gm = gauge();
        gm.load(&rebuilt);
        assert_eq!(gm.shard(), 2 * W_ACTIVE);
        engine.begin_close();
    }
}
