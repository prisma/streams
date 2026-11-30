//! A pending join, as return-home and count balance judge it (GATE-DECISION-s22-join-2026-11-20
//! Addenda 94 §2 and 95). From the count's rise, the leaf a join is about to move is moved by
//! nobody else until the joiner is listed, until the count falls back, or until [`JOIN_PHASE`]
//! has run on either of two clocks: the store's, from desired.json's stamp of the rise, and this
//! instance's own, from its first sight of the join pending. So a scale-out moves such a leaf
//! once, when the join lands, never home first and then on to the joiner.

use std::sync::Mutex;
use std::time::Duration;

use super::Overrides;
use super::join::JOIN_PHASE;
use super::record::{ordinal, ordinal_key};
use crate::runtime::MonotonicNow;

/// The prospective ring over the ring `active` and the overrides document: `active` with every
/// ordinal within `count` the document does not list, in ordinal order, the set a member's pins
/// are computed over (`join`'s `of_member`); `None` when every ordinal within the count is listed
/// (an older cell's document, which lists nobody, by the ring).
pub(super) fn prospective(
    active: &[String],
    overrides: &Overrides,
    count: u64,
) -> Option<Vec<String>> {
    let listed = |name: &String| match overrides.members.as_deref() {
        Some(members) => members.iter().any(|member| &member.name == name),
        None => active.contains(name),
    };
    let unlisted: Vec<String> = ordinal(count)
        .into_iter()
        .filter(|name| !listed(name) && !active.contains(name))
        .collect();
    if unlisted.is_empty() {
        return None;
    }
    let mut ring = active.to_vec();
    ring.extend(unlisted);
    ring.sort_by(|a, b| ordinal_key(a).cmp(&ordinal_key(b)));
    Some(ring)
}

/// Whether a pending join's hold still stands `rise_age_ms` after the rise on the store's clock (a
/// stamp in the future counts as age zero) and `seen_for` after this instance first saw the join
/// pending on its own: under [`JOIN_PHASE`] on both, so a writer's clock ahead of this one's never
/// lengthens the hold (Addendum 95).
fn stands(rise_age_ms: i64, seen_for: Duration) -> bool {
    let rise_age = Duration::from_millis(u64::try_from(rise_age_ms).unwrap_or(0));
    rise_age < JOIN_PHASE && seen_for < JOIN_PHASE
}

/// This instance's first sight of a pending join, on its own monotonic clock; cleared when no join
/// is pending.
#[derive(Debug, Default)]
pub(crate) struct Sighting(Mutex<Option<MonotonicNow>>);

impl Sighting {
    /// Whether a join holds the moves now (`now_ms` on the wall clock, `now` on this runtime's
    /// monotonic one): `unlisted`, an ordinal within the count is unlisted, and the hold stands from
    /// desired.json's `rise_ms` (none read: no hold) and from the first sight it records. A poisoned
    /// sighting holds nothing: the moves run as they did before the hold.
    pub(super) fn holds(
        &self,
        unlisted: bool,
        rise_ms: Option<i64>,
        now_ms: i64,
        now: MonotonicNow,
    ) -> bool {
        let stands_from =
            |first: MonotonicNow, rise| stands(now_ms.saturating_sub(rise), now.since(first));
        self.see(unlisted, now)
            .is_some_and(|first| rise_ms.is_some_and(|rise| stands_from(first, rise)))
    }

    /// Record this instance's sight at `now` of whether a join is pending (`unlisted`): the first
    /// instant it saw one pending, kept until it sees none, which clears it. `None` when none is
    /// pending or the sighting is poisoned.
    fn see(&self, unlisted: bool, now: MonotonicNow) -> Option<MonotonicNow> {
        let mut first = self.0.lock().ok()?;
        if !unlisted {
            *first = None;
            return None;
        }
        Some(*first.get_or_insert(now))
    }
}

/// The tick's sight of a pending join, taken where it reads the overrides document, over `ring`
/// and `count` (GATE-DECISION-s22-join-2026-11-20 Addendum 106): before its eager opens, which can
/// pass the tick's deadline and skip return-home, so a tick cut short still starts this instance's
/// own `JOIN_PHASE` from the first document that showed the join pending.
pub(super) fn sight(
    sighting: &Sighting,
    ring: &[String],
    overrides: &Overrides,
    count: u64,
    now: MonotonicNow,
) {
    let unlisted = prospective(ring, overrides, count).is_some();
    sighting.see(unlisted, now);
}

#[cfg(test)]
mod tests {
    use super::{JOIN_PHASE, prospective, stands};
    use crate::fleet::{Member, Overrides};
    use std::time::Duration;

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|name| (*name).to_string()).collect()
    }

    fn listing(list: &[&str]) -> Overrides {
        let member = |name: &&str| Member {
            name: (*name).to_string(),
            boot_id: None,
        };
        Overrides {
            members: Some(list.iter().map(member).collect()),
            ..Default::default()
        }
    }

    /// The prospective ring adds the ordinals within the count the document does not list, in
    /// ordinal order, and is none once every one is listed or the count falls back.
    #[test]
    fn the_prospective_ring_adds_each_unlisted_ordinal_within_the_count() {
        let active = names(&["streams-1", "streams-2"]);
        let two = listing(&["streams-1", "streams-2"]);
        assert_eq!(
            prospective(&active, &two, 3),
            Some(names(&["streams-1", "streams-2", "streams-3"]))
        );
        assert_eq!(prospective(&active, &two, 2), None, "the count fell back");
        let three = listing(&["streams-1", "streams-2", "streams-3"]);
        assert_eq!(
            prospective(&active, &three, 3),
            None,
            "the joiner is listed"
        );
        // A listed member the ring lacks (no fresh beat) is no joiner: nothing is pending.
        let lacking = names(&["streams-1"]);
        assert_eq!(prospective(&lacking, &two, 2), None);
        // An older cell's document lists nobody: the ring stands for the listing.
        let older = Overrides::default();
        assert_eq!(
            prospective(&active, &older, 4),
            Some(names(&["streams-1", "streams-2", "streams-3", "streams-4"]))
        );
    }

    /// The hold lapses at `JOIN_PHASE` on either clock, and a rise stamped an hour ahead of this
    /// instance's clock counts as age zero: the instance's own clock still ends the hold.
    #[test]
    fn the_hold_lapses_at_join_phase_on_either_clock() {
        let phase_ms = i64::try_from(JOIN_PHASE.as_millis()).unwrap();
        let second = Duration::from_secs(1);
        assert!(stands(0, Duration::ZERO));
        assert!(stands(phase_ms - 1, JOIN_PHASE - second));
        assert!(!stands(phase_ms, Duration::ZERO), "the store's clock");
        assert!(!stands(0, JOIN_PHASE), "the instance's own clock");
        let hour_ahead = -3_600_000;
        assert!(stands(hour_ahead, JOIN_PHASE - second));
        assert!(
            !stands(hour_ahead, JOIN_PHASE),
            "gone at its own JOIN_PHASE"
        );
    }

    /// A sighting keeps the first instant it saw the join pending, holds nothing with no stamp
    /// read, and forgets the instant once nothing is pending, so the next rise starts a fresh one.
    #[test]
    fn a_sighting_keeps_its_first_instant_until_nothing_is_pending() {
        use crate::runtime::Clock as _;
        let clock = crate::runtime::ManualClock::at(1_000_000);
        let sighting = super::Sighting::default();
        let hour_ahead = Some(1_000_000 + 3_600_000);
        let holds = |unlisted, rise| sighting.holds(unlisted, rise, 1_000_000, clock.monotonic());
        assert!(!holds(true, None), "no desired.json read: no hold");
        assert!(holds(true, hour_ahead), "the first sight");
        clock.advance(JOIN_PHASE - Duration::from_secs(1));
        assert!(holds(true, hour_ahead), "within its own JOIN_PHASE");
        clock.advance(Duration::from_secs(1));
        assert!(
            !holds(true, hour_ahead),
            "its own JOIN_PHASE from the first sight"
        );
        assert!(!holds(false, hour_ahead), "the joiner listed");
        assert!(holds(true, hour_ahead), "a fresh sight after a clear");
    }
}
