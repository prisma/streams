//! How much of its dedup budget a queue uses (docs/QUEUES-DESIGN.md §8.4).
//! The store drops a dedup entry by itself when its window ends, so no scan
//! counts what is left: the state row counts the keys sent in each sixteenth
//! of the window instead. A key counts from its send until the clock is
//! sixteen sixteenths past the one it was sent in, so for its whole window
//! but at most the last sixteenth of it.

/// The parts a window is counted in.
const PARTS: u64 = 16;
/// `PARTS`, as the ring's length.
const LEN: usize = 16;

/// The keys sent in the window's last sixteen sixteenths.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DedupRing {
    /// The newest sixteenth counted, numbered from the Unix epoch.
    head: u64,
    /// The keys of the sixteen up to `head`, each at its number modulo sixteen.
    sent: [u32; LEN],
}

/// A sixteenth of a window; a window under 16 ms is counted in milliseconds.
fn part_ms(window_ms: i64) -> i64 {
    (window_ms / 16).max(1)
}

fn slot(part: u64) -> usize {
    usize::try_from(part % PARTS).unwrap_or(0)
}

impl DedupRing {
    /// The bytes a ring is stored in.
    pub(crate) const STORED: usize = 8 + 4 * LEN;

    /// Move on to the sixteenth `t` lies in, forgetting the keys whose window is over.
    /// Whether it forgot any.
    pub(crate) fn advance(&mut self, t: i64, window_ms: i64) -> bool {
        let part = u64::try_from(t / part_ms(window_ms)).unwrap_or(0);
        let before = self.live();
        for passed in (self.head + 1..=part).take(LEN) {
            self.sent[slot(passed)] = 0;
        }
        self.head = self.head.max(part);
        self.live() != before
    }

    /// Count `keys` more, sent in the sixteenth the ring last moved to.
    pub(crate) fn add(&mut self, keys: u32) {
        let newest = &mut self.sent[slot(self.head)];
        *newest = newest.saturating_add(keys);
    }

    pub(crate) fn live(&self) -> u64 {
        self.sent.iter().copied().map(u64::from).sum()
    }

    /// When the last key counted now is forgotten; `None` when none is.
    pub(crate) fn clears_at(&self, window_ms: i64) -> Option<i64> {
        let newest = (0..PARTS)
            .map(|back| self.head.saturating_sub(back))
            .find(|part| self.sent[slot(*part)] != 0)?;
        let part = i64::try_from(newest + PARTS).ok()?;
        Some(part.saturating_mul(part_ms(window_ms)))
    }

    /// The head, then the sixteen counts by their place in the ring.
    pub(crate) fn encode(&self) -> [u8; Self::STORED] {
        let mut raw = [0; Self::STORED];
        let (head, sent) = raw.split_at_mut(8);
        head.copy_from_slice(&self.head.to_le_bytes());
        sent.copy_from_slice(self.sent.map(u32::to_le_bytes).as_flattened());
        raw
    }

    /// The ring `encode` stored; `None` for bytes of any other length.
    pub(crate) fn decode(raw: &[u8]) -> Option<Self> {
        let (head, sent) = raw.split_first_chunk::<8>()?;
        let (counts, []) = sent.as_chunks::<4>() else {
            return None;
        };
        let counts: &[[u8; 4]; LEN] = counts.try_into().ok()?;
        Some(Self {
            head: u64::from_le_bytes(*head),
            sent: counts.map(u32::from_le_bytes),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::DedupRing;

    /// A window of sixteen parts of ten milliseconds.
    const W: i64 = 160;

    /// Keys count until the clock is a whole window past the sixteenth they were sent in,
    /// whatever part of the ring that is; a jump of many windows forgets all of them.
    #[test]
    fn a_key_counts_until_sixteen_parts_have_passed() {
        let mut ring = DedupRing::default();
        assert!(!ring.advance(1_000, W), "nothing to forget");
        ring.add(3);
        assert!(!ring.advance(1_059, W));
        ring.add(4);
        assert_eq!((ring.live(), ring.clears_at(W)), (7, Some(1_050 + W)));
        assert!(!ring.advance(1_159, W), "the first part's last millisecond");
        assert_eq!(ring.live(), 7);
        assert!(ring.advance(1_160, W), "the first three are over");
        assert_eq!((ring.live(), ring.clears_at(W)), (4, Some(1_050 + W)));
        assert!(!ring.advance(1_000, W), "a clock never goes back");
        ring.add(1);
        assert_eq!((ring.live(), ring.clears_at(W)), (5, Some(1_160 + W)));
        assert!(ring.advance(1_000_000, W));
        assert_eq!((ring.live(), ring.clears_at(W)), (0, None));
    }

    /// A window too short for sixteen parts is counted a millisecond a part.
    #[test]
    fn a_window_under_sixteen_milliseconds_counts_in_milliseconds() {
        for window in [0, 1, 15] {
            let mut ring = DedupRing::default();
            ring.advance(100, window);
            ring.add(u32::MAX);
            ring.add(1);
            assert_eq!(ring.live(), u64::from(u32::MAX), "a count never wraps");
            assert_eq!(ring.clears_at(window), Some(116));
            assert!(!ring.advance(115, window));
            assert!(ring.advance(116, window));
        }
    }

    #[test]
    fn a_ring_is_stored_as_its_head_and_its_counts_in_place() {
        let mut ring = DedupRing::default();
        for part in 0..16i64 {
            ring.advance((0x0102_0304 + part) * 10, W);
            ring.add(u32::try_from(part).unwrap() + 0x0a0b_0c00);
        }
        let raw = ring.encode();
        assert_eq!(raw[..8], [0x13, 3, 2, 1, 0, 0, 0, 0], "the newest part");
        assert_eq!(raw[8..16], [0x0c, 0x0c, 0x0b, 0x0a, 0x0d, 0x0c, 0x0b, 0x0a]);
        assert_eq!(DedupRing::decode(&raw), Some(ring));
        for other in [&raw[..71], &raw[..68], &[&raw[..], &[0; 4]].concat()] {
            assert_eq!(DedupRing::decode(other), None, "{} bytes", other.len());
        }
    }
}
