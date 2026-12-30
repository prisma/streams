//! The resident stream handles, and which of them leave.
//!
//! A shard keeps at most `handle_max_resident` handles beside those something
//! holds, and it keeps to that at every load: a cold load past the cap evicts
//! the stream longest untouched that nothing holds, looking at a few handles
//! from the front of a second-chance queue, so its cost does not grow with the
//! shard. With only the tail ring holding the clean ones, the ring gives up a
//! batch and its stream is evicted. The sealer's sweep, every five seconds,
//! evicts by age, and takes down to the cap what seals made clean since.
//!
//! Eviction is safe because nothing holds an evicted handle: a commit group,
//! a reader and the sealer's unsealed set each hold a clone. A load that began
//! before one, though, may have read the stream's tail before the evicted
//! handle committed to it. The map counts evictions, so such a load reads
//! again instead of making the older tail resident.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::super::{ShardEngine, StreamHandle, now_ms};

#[cfg(test)]
mod tests;

/// The handles one load looks at for one to evict.
const PROBES: usize = 16;
/// The eviction counters. Streams share one by their hash, so a load reads
/// again for another stream's eviction one time in this many.
const EVICTION_COUNTERS: usize = 4_096;

/// The resident handles by stream.
pub(in crate::shard) struct ResidentMap {
    map: HashMap<[u8; 16], Arc<StreamHandle>>,
    /// Every resident stream and when it was last touched as it was queued,
    /// longest untouched first but for those touched since. Holds nothing
    /// without a cap, and may name streams that left at most once each.
    clock: VecDeque<([u8; 16], u64)>,
    /// Exact set of stream hashes currently present in `clock`, preventing
    /// duplicate entries across direct `evict()` + reload cycles.
    queued: HashSet<[u8; 16]>,
    evictions: Vec<u32>,
}

impl Default for ResidentMap {
    fn default() -> Self {
        Self {
            map: HashMap::new(),
            clock: VecDeque::new(),
            queued: HashSet::new(),
            evictions: vec![0; EVICTION_COUNTERS],
        }
    }
}

fn counter(hash: &[u8; 16]) -> usize {
    usize::from(u16::from_be_bytes([hash[14], hash[15]])) % EVICTION_COUNTERS
}

fn touched(handle: &StreamHandle) -> u64 {
    handle.last_touch_ms.load(Ordering::Relaxed)
}

/// Whether nothing but the map holds `handle`.
fn unheld(handle: &Arc<StreamHandle>) -> bool {
    Arc::strong_count(handle) == 1
}

impl ResidentMap {
    pub(in crate::shard) fn len(&self) -> usize {
        self.map.len()
    }

    pub(in crate::shard) fn get(&self, hash: &[u8; 16]) -> Option<&Arc<StreamHandle>> {
        self.map.get(hash)
    }

    #[cfg(test)]
    pub(in crate::shard) fn contains_key(&self, hash: &[u8; 16]) -> bool {
        self.map.contains_key(hash)
    }

    #[cfg(test)]
    pub(in crate::shard) fn values(&self) -> impl Iterator<Item = &Arc<StreamHandle>> {
        self.map.values()
    }

    /// The handles something besides this map and the tail ring holds.
    fn unevictable(&self) -> usize {
        self.map.values().filter(|handle| handle.held()).count()
    }

    /// The evictions counted against `hash`.
    fn evictions(&self, hash: &[u8; 16]) -> u32 {
        self.evictions[counter(hash)]
    }

    pub(in crate::shard) fn evict(&mut self, hash: &[u8; 16]) {
        self.map.remove(hash);
        let evictions = &mut self.evictions[counter(hash)];
        *evictions = evictions.wrapping_add(1);
    }

    /// Drop every resident handle and its clock bookkeeping, returning their
    /// backing tables to the allocator, and bump every eviction counter so any
    /// concurrent cold load re-reads instead of installing a stale tail.
    pub(in crate::shard) fn clear_all(&mut self) {
        self.map = HashMap::new();
        self.clock = VecDeque::new();
        self.queued = HashSet::new();
        for count in &mut self.evictions {
            *count = count.wrapping_add(1);
        }
    }

    /// The handle resident for `handle`'s stream from now: the one there, or
    /// `handle`, loaded since `evictions` was read. `None` when an eviction was
    /// counted against the stream since: load it again.
    fn keep(
        &mut self,
        handle: Arc<StreamHandle>,
        evictions: u32,
        cap: usize,
    ) -> Option<Arc<StreamHandle>> {
        if let Some(resident) = self.map.get(&handle.hash) {
            return Some(resident.clone());
        }
        if self.evictions(&handle.hash) != evictions {
            return None;
        }
        if cap > 0 {
            if self.map.len() >= cap {
                self.evict_next();
            }
            if self.queued.insert(handle.hash) {
                self.clock.push_back((handle.hash, touched(&handle)));
            }
        }
        self.map.insert(handle.hash, handle.clone());
        Some(handle)
    }

    /// Evict the first of the next `PROBES` streams of the queue that nothing
    /// holds or touched since it was queued. The others go to its back.
    fn evict_next(&mut self) {
        for _ in 0..PROBES {
            let Some((hash, queued)) = self.clock.pop_front() else {
                return;
            };
            let Some(handle) = self.map.get(&hash) else {
                self.queued.remove(&hash);
                continue;
            };
            let touched = touched(handle);
            if touched <= queued && unheld(handle) {
                self.queued.remove(&hash);
                return self.evict(&hash);
            }
            self.clock.push_back((hash, touched));
        }
    }

    /// Evict every unheld handle last touched by `cutoff`, then the longest
    /// untouched ones past `cap` (0: no cap); how many went.
    fn sweep(&mut self, cutoff: Option<u64>, cap: usize) -> usize {
        let before = self.map.len();
        let idle = |handle| cutoff.is_some_and(|cutoff| touched(handle) <= cutoff);
        let idle = self.map.values().filter(|h| unheld(h) && idle(h)).count();
        let over = if cap > 0 {
            before.saturating_sub(cap)
        } else {
            0
        };
        // The idle ones are the longest untouched, so the two rules differ
        // only in how many leave.
        for hash in self.longest_untouched(idle.max(over)) {
            self.evict(&hash);
        }
        if self.clock.len() != self.map.len() {
            self.clock.retain(|(hash, _)| self.map.contains_key(hash));
            self.queued.retain(|hash| self.map.contains_key(hash));
        }
        before - self.map.len()
    }

    /// The `count` streams longest untouched that nothing holds, or all there
    /// are, in any order.
    fn longest_untouched(&self, count: usize) -> Vec<[u8; 16]> {
        if count == 0 {
            return Vec::new();
        }
        let unheld = self.map.iter().filter(|(_, handle)| unheld(handle));
        let mut streams: Vec<_> = unheld.map(|(hash, h)| (touched(h), *hash)).collect();
        if count < streams.len() {
            streams.select_nth_unstable(count);
            streams.truncate(count);
        }
        streams.into_iter().map(|(_, hash)| hash).collect()
    }
}

impl ShardEngine {
    /// How many resident handles no eviction can take: those of streams with
    /// unsealed records, and those a request holds. A handle the tail ring
    /// alone pins is not one: the ring gives it up (`keep_resident`). A
    /// count, so a poisoned map is still counted.
    pub(crate) fn unevictable_streams(&self) -> usize {
        self.streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .unevictable()
    }

    /// `hash`'s handle, loaded from the store and resident from now.
    pub(in crate::shard) async fn load_resident(
        &self,
        hash: [u8; 16],
    ) -> Result<Arc<StreamHandle>, slatedb::Error> {
        for _ in 0..64 {
            let evictions = self.streams.lock().map_err(poisoned)?.evictions(&hash);
            let loaded = self.load_tail(&hash).await?;
            let handle = self.new_handle(hash, loaded);
            if let Some(resident) = self.keep_resident(handle, evictions)? {
                return Ok(resident);
            }
        }
        Err(slatedb::Error::unavailable(
            "resident load overtaken repeatedly; retry".to_owned(),
        ))
    }

    /// `ResidentMap::keep` at the shard's cap. With the map past it and no
    /// handle to evict, the tail ring gives up a batch whose stream only it
    /// and the map hold, and the stream is evicted with its last one. The two
    /// locks are never held together.
    fn keep_resident(
        &self,
        handle: Arc<StreamHandle>,
        evictions: u32,
    ) -> Result<Option<Arc<StreamHandle>>, slatedb::Error> {
        let cap = self.handle_max_resident;
        let (kept, resident) = {
            let mut map = self.streams.lock().map_err(poisoned)?;
            (map.keep(handle, evictions, cap), map.len())
        };
        if cap > 0
            && resident > cap
            && let Some(ringed) = self.ring_release_one()
        {
            let mut map = self.streams.lock().map_err(poisoned)?;
            // Held by the map and by `ringed`.
            if Arc::strong_count(&ringed) == 2 {
                map.evict(&ringed.hash);
            }
        }
        Ok(kept)
    }

    /// Evict the handles nothing holds that were last touched `idle` ago or
    /// longer (zero: none for its age), then, while more than `max_resident`
    /// are resident (zero: no cap), the longest untouched ones nothing holds.
    /// How many went. A handle a reader, a commit group, the tail ring or the
    /// unsealed set holds never goes, so the map can stay past the cap by
    /// those. A later touch loads the stream again. A poisoned map evicts
    /// nothing: its next lookup ends the committer, and the engine with it.
    pub(crate) fn evict_idle_handles(&self, idle: Duration, max_resident: usize) -> usize {
        let Ok(mut map) = self.streams.lock() else {
            return 0;
        };
        let idle_ms = u64::try_from(idle.as_millis()).unwrap_or(u64::MAX);
        let cutoff = now_ms().unsigned_abs().saturating_sub(idle_ms);
        map.sweep((!idle.is_zero()).then_some(cutoff), max_resident)
    }
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> slatedb::Error {
    slatedb::Error::internal("shard streams lock poisoned".to_owned())
}
