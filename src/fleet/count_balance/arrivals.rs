//! When each shard arrived here: the first pass whose view of the ring named this member its owner
//! (GATE-DECISION-s22-join-2026-11-20 Addendum 148 §3). Count balance moves no shard away within a
//! move cooldown of its arrival. A return-home leaves no override, so neither protection that reads
//! overrides (the return window, the cooldown since the fleet's newest override) sees the shard it
//! returned; the receiver does, from its own view, and needs nothing from the giver. A return, a
//! join's return and any other arrival count alike. What the first pass after boot finds held
//! arrived with the boot: the boot's own move cooldown (`Pacing::booted`) already holds it, and a
//! clock that runs on before that pass must not hold it a second cooldown.

use std::collections::HashMap;
use std::time::Duration;

use super::AppState;
use crate::runtime::MonotonicNow;

/// The shards this member's view names it the owner of, each with the pass it arrived at.
#[derive(Debug)]
pub(super) struct Arrivals {
    cooldown: Duration,
    /// The boot, until the first pass: what that pass finds held arrived at it.
    boot: Option<MonotonicNow>,
    // mt-lint: allow(name-keyed-map): shard prefix -> the pass it arrived here at
    held: HashMap<String, MonotonicNow>,
}

impl Arrivals {
    pub(super) fn booted(now: MonotonicNow, cooldown: Duration) -> Self {
        Self {
            cooldown,
            boot: Some(now),
            held: HashMap::new(),
        }
    }

    /// The view at `now` names this member the owner of `mine`: a shard not held at the last pass
    /// arrives now (at the boot, on the first pass), one held keeps its arrival, and one no longer
    /// held is forgotten, so that its next arrival counts afresh.
    pub(super) fn observe<'a>(
        &mut self,
        mine: impl IntoIterator<Item = &'a str>,
        now: MonotonicNow,
    ) {
        let arrived = self.boot.take().unwrap_or(now);
        let held = mine.into_iter().map(|prefix| {
            let at = self.held.get(prefix).copied().unwrap_or(arrived);
            (prefix.to_owned(), at)
        });
        self.held = held.collect();
    }

    /// Whether `prefix` has been held here a whole move cooldown at `now`: never one the last
    /// pass did not see held, as the document may name this member before its view does.
    pub(super) fn settled(&self, prefix: &str, now: MonotonicNow) -> bool {
        self.held
            .get(prefix)
            .is_some_and(|at| now.since(*at) >= self.cooldown)
    }
}

/// Whether this instance owes a shard by either rule in its mirror of the ring: more than the fair
/// share, or a whole gap more than another member within the count (the spread rule, `pick`). The
/// cheap test that spares a balanced fleet every read; the plan judges health and movability. It
/// notes the arrivals the mirror shows on every pass, read or not, so a shard's arrival is the first
/// pass that saw it held; a view that names no member is not known
/// (`OwnershipService::awaits_view`), so it notes nothing.
pub(super) fn uneven_in_mirror(state: &AppState, me: &str, arrivals: &mut Arrivals) -> bool {
    let active = state.ownership.ring_active();
    let prefixes = state.shards.prefixes();
    let owners: Vec<Option<String>> = prefixes
        .iter()
        .map(|prefix| state.ownership.effective_owner(prefix))
        .collect();
    let held_by = |member: &str| {
        owners
            .iter()
            .filter(|o| o.as_deref() == Some(member))
            .count()
    };
    if !active.is_empty() {
        let now = state.runtime.clock.monotonic();
        let mine = prefixes.iter().zip(&owners);
        let mine = mine.filter(|(_, owner)| owner.as_deref() == Some(me));
        arrivals.observe(mine.map(|(prefix, _)| prefix.as_str()), now);
    }
    let owned = held_by(me);
    // The share over the members within the count the tick's last pass read, as the plan's
    // (Addendum 60 §2); before the first pass, every member.
    let count = state.fleet.standing().pass_count().unwrap_or(u64::MAX);
    let sharing = crate::fleet::record::sharing(&active, count);
    let fewest = sharing.iter().filter(|m| m.as_str() != me);
    let fewest = fewest.map(|member| held_by(member)).min();
    super::past_share(owned, prefixes.len(), sharing.len())
        || fewest.is_some_and(|fewest| super::gapped(owned, fewest))
}

#[cfg(test)]
mod tests {
    use super::Arrivals;
    use crate::fleet::count_balance::FleetRead;
    use crate::fleet::{OverrideEntry, Overrides};
    use crate::runtime::{Clock, ManualClock};
    use std::collections::HashMap;
    use std::time::Duration;

    const COOLDOWN: Duration = Duration::from_secs(60);

    /// A shard settles a whole cooldown after the pass that first saw it held, not a millisecond
    /// before, and what the first pass finds held a cooldown after the boot, however late that
    /// pass; one never seen held is not settled; one given away and back arrives afresh.
    #[test]
    fn a_shard_settles_a_cooldown_after_it_arrives_and_afresh_after_it_leaves() {
        let clock = ManualClock::at(0);
        let mut arrivals = Arrivals::booted(clock.monotonic(), COOLDOWN);
        clock.advance_monotonic(Duration::from_secs(20));
        arrivals.observe(["00", "01"], clock.monotonic());
        clock.advance_monotonic(Duration::from_secs(10));
        arrivals.observe(["00", "01", "10"], clock.monotonic());
        clock.advance_monotonic(COOLDOWN - Duration::from_secs(30) - Duration::from_millis(1));
        // A millisecond short of a cooldown after the boot: 00 and 01 arrived with it, 10 later.
        let now = clock.monotonic();
        assert!(
            !arrivals.settled("00", now),
            "a millisecond short of the cooldown"
        );
        assert!(!arrivals.settled("11", now), "never held here");
        clock.advance_monotonic(Duration::from_millis(1));
        let now = clock.monotonic();
        assert!(arrivals.settled("00", now) && arrivals.settled("01", now));
        assert!(!arrivals.settled("10", now), "10 arrived 30 s later");
        arrivals.observe(["01", "10"], now);
        arrivals.observe(["00", "01", "10"], now);
        assert!(
            !arrivals.settled("00", now),
            "00 left and came back: it arrives again"
        );
        assert!(arrivals.settled("01", now), "01 stayed");
    }

    /// `movable`, the plan's test of a shard (`FleetRead::plan`): over 00 and 01 (homes of
    /// `streams-1`) and 10 and 11 (overridden to it, aged past the return window), `streams-1`
    /// holds four of a share of two and moves the first by name that has been here a cooldown: 00
    /// when every one has; 01 when 00 arrived just now; none when none has.
    #[test]
    fn movable_admits_only_a_shard_here_a_whole_cooldown() {
        let me = "streams-1";
        let active: Vec<String> = [me, "streams-2"].map(String::from).to_vec();
        let prefixes: Vec<String> = ["00", "01", "10", "11"].map(String::from).to_vec();
        let homes: Vec<usize> = prefixes
            .iter()
            .map(|prefix| crate::ownership::ring_pick(prefix, &active))
            .collect();
        assert_eq!(homes, [0, 0, 1, 1], "the ring's homes the test assumes");
        let aged = |prefix: &str| {
            let entry = OverrideEntry {
                to: me.to_string(),
                ms: 1_000,
            };
            (prefix.to_string(), entry)
        };
        let read = FleetRead {
            active,
            count: 2,
            lags: HashMap::from([("streams-2".to_string(), 0)]),
            reserved: HashMap::new(),
            sources: Vec::new(),
            overrides: Overrides {
                entries: ["10", "11"].map(aged).into_iter().collect(),
                ..Default::default()
            },
            aged: crate::fleet::repository::bearer::Aged::before(2_000),
            join_pending: false,
            beats: Vec::new(),
        };
        let clock = ManualClock::at(0);
        let mut arrivals = Arrivals::booted(clock.monotonic(), COOLDOWN);
        let to = |prefix: &str| Some((prefix.to_string(), "streams-2".to_string()));
        let plan = |arrivals: &Arrivals| {
            let now = clock.monotonic();
            read.plan(&prefixes, me, |prefix| arrivals.settled(prefix, now))
        };
        arrivals.observe(["01", "10", "11"], clock.monotonic());
        assert_eq!(plan(&arrivals), None, "nothing has been here a cooldown");
        clock.advance_monotonic(COOLDOWN);
        arrivals.observe(["00", "01", "10", "11"], clock.monotonic());
        assert_eq!(plan(&arrivals), to("01"), "00 arrived just now");
        clock.advance_monotonic(COOLDOWN);
        assert_eq!(
            plan(&arrivals),
            to("00"),
            "every one has been here a cooldown"
        );
    }
}
