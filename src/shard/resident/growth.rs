//! How many records each stream of a shard took between two heartbeats: what the beat's
//! hot-entity share is measured from (S5, SCALING-DESIGN rev 4 §4.3; edge change #301).
//!
//! The beat used to read every resident stream's applied tail and compare it with the beat
//! before: a lock on each of thousands of handles, most of them idle, every beat. The committer
//! knows what each group adds, so it notes that instead, and a beat takes what was noted.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use crate::keyspace::EntityHash;

/// Records appended, by stream.
pub(crate) type Growth = HashMap<EntityHash, u64>;

/// The most streams noted between two beats. A beat comes every few seconds, so a shard is far
/// below it; it bounds the map of an engine whose beats stop.
const MAX_STREAMS: usize = 65_536;

/// The growth noted since the last beat took it; `None` until a first beat has, so an engine no
/// heartbeat reads (a server with no fleet) notes nothing. Each count is whole as it stands, so a
/// poisoned lock's value is kept.
#[derive(Default)]
pub(crate) struct AppendGrowth(Mutex<Option<Growth>>);

impl AppendGrowth {
    /// A commit group is about to write `appended` more records to each stream. A stream that
    /// took none is left out, and so is a new one past `MAX_STREAMS`.
    pub(in crate::shard) fn note(&self, appended: impl Iterator<Item = (EntityHash, u64)>) {
        let mut growth = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(growth) = growth.as_mut() else {
            return;
        };
        for (stream, records) in appended.filter(|(_, records)| *records != 0) {
            if growth.len() < MAX_STREAMS || growth.contains_key(&stream) {
                let total = growth.entry(stream).or_default();
                *total = total.saturating_add(records);
            }
        }
    }

    /// Everything noted since the last take, or `None` the first time: nothing was measured.
    pub(in crate::shard) fn take(&self) -> Option<Growth> {
        let mut growth = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        growth.replace(Growth::new())
    }
}

#[cfg(test)]
mod tests {
    use super::{AppendGrowth, Growth, MAX_STREAMS};
    use crate::keyspace::EntityHash;

    fn stream(n: usize) -> EntityHash {
        EntityHash::from_stored((n as u128).to_be_bytes())
    }

    /// Nothing is noted before the first take; after it, each take reads the sums noted since the
    /// one before, with no entry for a stream that took nothing.
    #[test]
    fn a_take_reads_what_was_noted_since_the_last() {
        let growth = AppendGrowth::default();
        growth.note([(stream(1), 9)].into_iter());
        assert_eq!(growth.take(), None, "no beat had asked");
        growth.note([(stream(1), 2), (stream(2), 0)].into_iter());
        growth.note([(stream(1), 3), (stream(3), 1)].into_iter());
        let noted = Growth::from([(stream(1), 5), (stream(3), 1)]);
        assert_eq!(growth.take(), Some(noted));
        assert_eq!(growth.take(), Some(Growth::new()));
    }

    /// Past the bound a new stream is not noted, and one already there still is.
    #[test]
    fn a_map_no_beat_takes_is_bounded() {
        let growth = AppendGrowth::default();
        assert_eq!(growth.take(), None);
        growth.note((0..=MAX_STREAMS).map(|n| (stream(n), 1)));
        growth.note([(stream(0), 6)].into_iter());
        let noted = growth.take().unwrap();
        assert_eq!(noted.len(), MAX_STREAMS);
        assert_eq!(noted[&stream(0)], 7);
        assert!(!noted.contains_key(&stream(MAX_STREAMS)));
    }
}
