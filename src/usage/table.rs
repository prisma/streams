//! The tracked streams' buckets and counters, at most [`MAX_TRACKED`] of
//! them, in one contiguous table under a clock hand.
//!
//! A bucket nothing charged for a whole burst (`LIMIT_BURST_SECS`) is full
//! again, exactly as a new stream's starts, so a full table gives its slot to
//! a new stream and no limit is bypassed. The hand looks at a few slots per
//! new stream, going on from where it stopped, so the cost is constant however
//! full the table is; when each of them spent tokens within the burst, the
//! caller falls back to the shared overflow bucket and counters.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use super::{Bucket, Counters, LimitHit, Limits, MAX_TRACKED, admit_on};
use crate::runtime::MonotonicNow;

/// The slots one new stream looks at for a full bucket.
const PROBES: usize = 16;

/// One tracked stream.
pub(super) struct Slot {
    stream: [u8; 16],
    bucket: Bucket,
    pub(super) counters: Arc<Counters>,
}

#[derive(Default)]
pub(super) struct UsageTable {
    slots: Vec<Slot>,
    /// Each tracked stream's slot.
    index: HashMap<[u8; 16], u16>,
    /// Where the next look for a full bucket starts.
    hand: usize,
}

impl UsageTable {
    pub(super) fn len(&self) -> usize {
        self.slots.len()
    }

    /// `stream`'s slot, tracked from now with a full bucket if it was not;
    /// `None` when the table is full and no slot looked at has a full bucket.
    pub(super) fn track(
        &mut self,
        stream: &[u8; 16],
        limits: &Limits,
        now: MonotonicNow,
    ) -> Option<&mut Slot> {
        let at = match self.index.get(stream) {
            Some(at) => usize::from(*at),
            None => self.insert(stream, limits, now)?,
        };
        self.slots.get_mut(at)
    }

    /// Admit an append of `size` (bytes, records) whole against `stream`'s own
    /// bucket, for the counters it counts on; `None` when it has no slot.
    pub(super) fn admit(
        &mut self,
        stream: &[u8; 16],
        limits: &Limits,
        size: (u64, u64),
        now: MonotonicNow,
    ) -> Option<Result<Arc<Counters>, LimitHit>> {
        let slot = self.track(stream, limits, now)?;
        let admitted = admit_on(&mut slot.bucket, limits, size.0, size.1, now);
        Some(admitted.map(|()| slot.counters.clone()))
    }

    fn insert(&mut self, stream: &[u8; 16], limits: &Limits, now: MonotonicNow) -> Option<usize> {
        if self.len() == MAX_TRACKED {
            let burst = Duration::try_from_secs_f64(limits.burst_secs).ok()?;
            if !self.evict(burst, now, PROBES) {
                return None;
            }
        }
        let at = self.len();
        self.index.insert(*stream, u16::try_from(at).ok()?);
        self.slots.push(Slot {
            stream: *stream,
            bucket: Bucket {
                bytes: limits.bytes_per_sec * limits.burst_secs,
                reqs: limits.reqs_per_sec * limits.burst_secs,
                recs: limits.recs_per_sec * limits.burst_secs,
                last: now,
            },
            counters: Counters::fresh(),
        });
        Some(at)
    }

    /// Stop tracking the first of the next `probes` slots whose bucket was
    /// not charged for `idle`; whether there was one. Its counters restart at
    /// zero, under a new generation, if the stream returns.
    pub(super) fn evict(&mut self, idle: Duration, now: MonotonicNow, probes: usize) -> bool {
        for _ in 0..probes.min(self.len()) {
            let at = self.hand % self.len();
            self.hand = at + 1;
            let refilled = |slot: &Slot| now.since(slot.bucket.last) >= idle;
            if self.slots.get(at).is_some_and(refilled) {
                self.remove(at);
                return true;
            }
        }
        false
    }

    /// Take slot `at` out; the last slot takes its place.
    fn remove(&mut self, at: usize) {
        let gone = self.slots.swap_remove(at);
        let place = self.index.remove(&gone.stream);
        if let (Some(place), Some(moved)) = (place, self.slots.get(at)) {
            self.index.insert(moved.stream, place);
        }
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&[u8; 16], &Slot)> {
        self.slots.iter().map(|slot| (&slot.stream, slot))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use super::super::{LimitHit, MAX_TRACKED, UsageService};
    use crate::config::AdmissionConfig;
    use crate::runtime::ManualClock;

    /// Ten requests a stream in a two-second burst; no other limit.
    fn service() -> (UsageService, Arc<ManualClock>) {
        let clock = Arc::new(ManualClock::at(0));
        let limits = AdmissionConfig {
            limit_bytes_per_sec: 0.0,
            limit_reqs_per_sec: 5.0,
            limit_recs_per_sec: 0.0,
            limit_burst_secs: 2.0,
            ..Default::default()
        };
        (UsageService::new(&limits, clock.clone()), clock)
    }

    fn stream(n: usize) -> [u8; 16] {
        (n as u128).to_be_bytes()
    }

    fn admitted(usage: &UsageService, n: usize) -> bool {
        usage.admit_append(&stream(n), 1, 1).is_ok()
    }

    /// A tracker holding streams `0..MAX_TRACKED`, each at one append.
    fn full() -> (UsageService, Arc<ManualClock>) {
        let (usage, clock) = service();
        for n in 0..MAX_TRACKED {
            assert!(admitted(&usage, n));
        }
        assert_eq!(usage.tracked_streams(), MAX_TRACKED);
        (usage, clock)
    }

    /// Appends admitted through the shared overflow bucket.
    fn shared(usage: &UsageService) -> u64 {
        usage.overflow_stats().0
    }

    /// **Streams past the cap whose bucket refilled make room**: of 65,536
    /// streams that each appended once, every one is back at a full bucket
    /// two seconds (its burst) later, so 1,000 new streams are each tracked
    /// under their own limit. Sharing the one overflow bucket refused them
    /// after its ten requests.
    #[test]
    fn new_streams_past_the_cap_take_the_slots_of_streams_whose_bucket_refilled() {
        let (usage, clock) = full();
        clock.advance_monotonic(Duration::from_secs(3));
        let refused = (0..1_000)
            .filter(|n| !admitted(&usage, MAX_TRACKED + n))
            .count();
        assert_eq!((refused, shared(&usage)), (0, 0), "(refused, shared)");
        assert_eq!(usage.tracked_streams(), MAX_TRACKED);
    }

    /// The same for a stream first met by a read (`counters`): it counts on
    /// its own, not on the shared aggregate.
    #[test]
    fn a_read_past_the_cap_counts_on_its_own_stream() {
        let (usage, clock) = full();
        let shared_counters = usage.counters(&stream(MAX_TRACKED));
        assert!(Arc::ptr_eq(&shared_counters, &usage.overflow_counters));
        clock.advance_monotonic(Duration::from_secs(2));
        let own = usage.counters(&stream(MAX_TRACKED));
        assert!(!Arc::ptr_eq(&own, &usage.overflow_counters));
        assert!(Arc::ptr_eq(&own, &usage.counters(&stream(MAX_TRACKED))));
        assert_eq!(usage.tracked_streams(), MAX_TRACKED);
    }

    /// A stream keeps its slot, and what it spent, until the instant its
    /// bucket is full again: one nanosecond before, a new stream goes to the
    /// shared bucket and the stream is still limited.
    #[test]
    fn a_stream_keeps_its_slot_until_its_bucket_is_full_again() {
        let (usage, clock) = full();
        for _ in 0..9 {
            assert!(admitted(&usage, 0));
        }
        assert!(matches!(
            usage.admit_append(&stream(0), 1, 1),
            Err(LimitHit::Requests { .. })
        ));
        clock.advance_monotonic(Duration::from_secs(2) - Duration::from_nanos(1));
        assert!(admitted(&usage, MAX_TRACKED));
        assert_eq!(shared(&usage), 1);
        clock.advance_monotonic(Duration::from_nanos(1));
        assert!(admitted(&usage, MAX_TRACKED + 1));
        assert_eq!(shared(&usage), 1);
    }

    /// One admission looks at sixteen slots from where the last one stopped,
    /// and the hand wraps. With only stream 16 refilled the first new stream
    /// finds nothing and the second takes its slot; with only stream 3
    /// refilled then, the hand comes round to it after the 65,519 slots past
    /// 16 and the first four, on the 4,096th look.
    #[test]
    fn an_admission_looks_at_sixteen_slots_from_a_hand_that_wraps() {
        let (usage, clock) = full();
        clock.advance_monotonic(Duration::from_secs(1));
        for n in (0..MAX_TRACKED).filter(|n| *n != 16) {
            assert!(admitted(&usage, n));
        }
        clock.advance_monotonic(Duration::from_secs(1));
        assert!(admitted(&usage, MAX_TRACKED));
        assert_eq!(shared(&usage), 1, "0 to 15 hold their slots");
        assert!(admitted(&usage, MAX_TRACKED + 1));
        assert_eq!(shared(&usage), 1, "16 gave its slot up");

        clock.advance_monotonic(Duration::from_millis(500));
        for n in (0..=MAX_TRACKED + 1).filter(|n| ![3, 16, MAX_TRACKED].contains(n)) {
            assert!(admitted(&usage, n));
        }
        assert_eq!(shared(&usage), 1, "every one of them was tracked");
        clock.advance_monotonic(Duration::from_millis(500));
        let shares = |_: &i32| {
            let counters = usage.counters(&stream(16));
            Arc::ptr_eq(&counters, &usage.overflow_counters)
        };
        assert_eq!((0..4_096).take_while(shares).count(), 4_095);
        assert_eq!(usage.tracked_streams(), MAX_TRACKED);
    }

    /// Eviction moves the last slot into the hole: every stream still
    /// tracked keeps its own counters, whichever slot it now sits in.
    #[test]
    fn a_stream_moved_by_an_eviction_keeps_its_counters() {
        let (usage, clock) = service();
        let held: Vec<_> = (0..5).map(|n| usage.counters(&stream(n))).collect();
        for (n, counters) in held.iter().enumerate() {
            counters.requests.store(n as u64 + 1, Ordering::Relaxed);
        }
        clock.advance_monotonic(Duration::from_secs(2));
        for left in (0..5).rev() {
            assert!(usage.evict_idle_for_test(Duration::from_secs(2)));
            assert_eq!(usage.tracked_streams(), left);
            let mut rows = usage.snapshot();
            rows.sort_unstable();
            for row in &rows {
                let n = usize::try_from(u128::from_be_bytes(row.0)).unwrap();
                assert_eq!(row.2, n as u64 + 1, "the row of stream {n}");
                assert!(Arc::ptr_eq(&held[n], &usage.counters(&stream(n))));
            }
            assert_eq!(rows.len(), left);
        }
        assert!(!usage.evict_idle_for_test(Duration::ZERO));
    }
}
