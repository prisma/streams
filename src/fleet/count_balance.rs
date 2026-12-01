//! Count rebalance: the ring's rendezvous hash spreads shards unevenly over
//! members whose names differ only in a digit (FNV-1a scores of
//! `"<shard> streams-<n>"` are correlated; 64 shards over 8 members gave
//! one member 33), and the lag-driven rebalancer moves nothing while no
//! shard stalls. An instance that owns more than the fair share
//! ceil(shards / members) moves one shard to a member below the share,
//! through the same override, retirement and eager handoff a lag move uses,
//! until every member is within the share.
//!
//! It runs as its own supervised task beside the fleet tick, on the tick's
//! period, and reads the coordination documents itself: owners come from
//! the overrides document it is about to replace, never from the mirror, so
//! one pass cannot move a shard twice. A move waits out this instance's own
//! move cooldown (counted from its boot), any override younger than the
//! cooldown anywhere in the fleet (lag moves included: the fleet makes at
//! most one count move per cooldown, and none within a cooldown of any
//! move), and an imbalance seen by two consecutive reads. It reads nothing while its mirror of the ring keeps it within the
//! share, and a read that finds no move holds the next for a cooldown. No shard moves within a
//! cooldown of its arrival here ([`arrivals`]), which a return-home's deleted override cannot show.
//! Return-home admits a return only within the same share
//! ([`super::return_home_allowed`]), so the two passes never undo each other.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use super::planning::{self, Candidacy};
use super::{AppState, Heartbeat, OverrideEntry, Overrides, may_receive};
use crate::runtime::MonotonicNow;
use crate::shard::now_ms;
use crate::tasks::{Cancellation, Policy, TaskResult, TaskSupervisor};

/// The name a member's reserved shard counts under in a plan: never a prefix, never moved.
const RESERVED: &str = "reserved:";
/// Consecutive passes that must each find the same instance past the share
/// before it moves: one pass can read a ring that is still settling.
const SETTLED_PASSES: u32 = 2;
/// A heartbeat older than this carries no load a target is judged by: the
/// fleet tick's own freshness window for its peers' load.
const LOAD_FRESH_MS: i64 = 10_000;
/// The outbox bound the fleet tick keeps on the overrides document.
const MAX_PENDING_EVENTS: usize = 64;

/// The fair share of `shards` over `members`: ceil(shards / members), and
/// every shard while there is no member.
fn fair_share(shards: usize, members: usize) -> usize {
    shards.div_ceil(members.max(1))
}

/// Whether a member owning `owned` of `shards` is past the fair share over
/// `members`.
fn past_share(owned: usize, shards: usize, members: usize) -> bool {
    owned > fair_share(shards, members)
}

/// The move that brings `me` one shard closer to the fair share, given each
/// shard's owner: the first by name of `me`'s shards, to a healthy active
/// member below the share. Members past
/// the share move at the same ticks, so each takes a different target: the
/// one at its own rank, by name, among the members past the share, of the
/// members below it ordered by fewest shards. Only a shard `movable` admits moves: one here a move
/// cooldown (A148 §3) with no override naming a member, or one past the return window (F2 A5), so a
/// count move never undoes a recent lag, count or return move. None when `me` is within the share, or no member
/// is below it, or none of its shards may move.
pub(crate) fn pick(
    owners: &[(String, String)],
    active: &[String],
    me: &str,
    healthy: impl Fn(&str) -> bool,
    movable: impl Fn(&str) -> bool,
) -> Option<(String, String)> {
    let share = fair_share(owners.len(), active.len());
    let mut counts: HashMap<&str, usize> = active.iter().map(|m| (m.as_str(), 0)).collect();
    for (_, owner) in owners {
        if let Some(count) = counts.get_mut(owner.as_str()) {
            *count += 1;
        }
    }
    let count = |member: &str| counts.get(member).copied().unwrap_or(0);
    let mut over: Vec<&str> = active
        .iter()
        .map(String::as_str)
        .filter(|m| count(m) > share)
        .collect();
    over.sort_unstable();
    // A member within the share, or none of the ring, has no rank.
    let rank = over.iter().position(|m| *m == me)?;
    let mut below: Vec<&String> = active
        .iter()
        .filter(|m| m.as_str() != me && healthy(m) && count(m) < share)
        .collect();
    below.sort_unstable_by_key(|m| (count(m), m.as_str()));
    let to = *below.get(rank % below.len().max(1))?;
    let prefix = owners
        .iter()
        .filter(|(prefix, owner)| owner == me && movable(prefix))
        .map(|(prefix, _)| prefix)
        .min()?;
    Some((prefix.clone(), to.clone()))
}

/// Whether this instance may give a shard away: it is not lagging. The fleet
/// tick counts a lag over the threshold towards a lag move instead.
fn may_shed(my_lag_secs: u64, lag_threshold_secs: u64) -> bool {
    my_lag_secs <= lag_threshold_secs
}

/// Every shard's owner as the overrides document assigns it: an override
/// names a member of `active`, or the ring's rendezvous home holds the shard
/// (the readers' own rule, `OwnershipService::effective_owner`).
fn document_owners(
    prefixes: &[String],
    active: &[String],
    overrides: &Overrides,
) -> Vec<(String, String)> {
    prefixes
        .iter()
        .filter(|_| !active.is_empty())
        .map(|prefix| {
            let owner = overrides
                .entries
                .get(prefix)
                .map(|entry| &entry.to)
                .filter(|to| active.contains(to))
                .unwrap_or_else(|| &active[crate::ownership::ring_pick(prefix, active)]);
            (prefix.clone(), owner.clone())
        })
        .collect()
}

/// When this instance may read the fleet and move. Reads wait out a hold:
/// the move cooldown from its boot and from each of its moves, the
/// cooldown again after a read that found no move, and the rest of the
/// cooldown of the fleet's newest override. A move also needs the imbalance
/// seen by [`SETTLED_PASSES`] consecutive reads; a hold restarts the count.
#[derive(Debug)]
struct Pacing {
    cooldown: Duration,
    arrivals: arrivals::Arrivals,
    held_from: MonotonicNow,
    hold: Duration,
    streak: u32,
}

impl Pacing {
    /// A booting instance waits a whole cooldown before its first move: its
    /// peers may have moved just before it started.
    fn booted(now: MonotonicNow, cooldown: Duration) -> Self {
        Self {
            cooldown,
            arrivals: arrivals::Arrivals::booted(now, cooldown),
            held_from: now,
            hold: cooldown,
            streak: 0,
        }
    }

    /// Whether the hold has passed at `now`.
    fn may_read(&self, now: MonotonicNow) -> bool {
        now.since(self.held_from) >= self.hold
    }

    fn hold_for(&mut self, now: MonotonicNow, hold: Duration) {
        self.held_from = now;
        self.hold = hold;
    }

    /// A pass that did not read the fleet, or could not.
    fn idle(&mut self) {
        self.streak = 0;
    }

    /// A read that found no move: the next waits a cooldown, so a fleet
    /// where this instance cannot shed is not read every pass.
    fn nothing_to_move(&mut self, now: MonotonicNow) {
        self.streak = 0;
        self.hold_for(now, self.cooldown);
    }

    /// Whether a read at `now` that found a move makes it, while the fleet's
    /// newest override is `newest_override_age_ms` old (None: no override).
    /// A younger override holds the reads until it is a cooldown old.
    fn due(&mut self, now: MonotonicNow, newest_override_age_ms: Option<i64>) -> bool {
        self.streak = self.streak.saturating_add(1);
        if self.streak < SETTLED_PASSES {
            return false;
        }
        let cooldown_ms = i64::try_from(self.cooldown.as_millis()).unwrap_or(i64::MAX);
        let young = newest_override_age_ms.map(|age| cooldown_ms.saturating_sub(age));
        match young.filter(|rest| *rest > 0) {
            Some(rest) => {
                // The reads after the hold count afresh: the two that found
                // the move must be consecutive.
                self.streak = 0;
                self.hold_for(now, Duration::from_millis(rest.unsigned_abs()));
                false
            }
            None => true,
        }
    }

    /// A move committed at `now`.
    fn moved(&mut self, now: MonotonicNow) {
        self.streak = 0;
        self.hold_for(now, self.cooldown);
    }
}

/// Every heartbeat's candidacy, and the lag of each one fresh enough to
/// carry load (younger than 10 s and not draining), as the fleet tick folds
/// them: absorb lag or wedge, whichever is longer.
// mt-lint: allow(name-keyed-map): fleet instance -> candidacy, fresh lag
type Folded = (HashMap<String, Candidacy>, HashMap<String, u64>);

fn fold(heartbeats: Vec<Heartbeat>, now: i64) -> Folded {
    let (mut candidacies, mut lags) = (HashMap::new(), HashMap::new());
    for beat in heartbeats {
        candidacies.insert(beat.instance.clone(), beat.candidacy(now));
        if now - beat.ts_ms < LOAD_FRESH_MS && !beat.draining {
            let wedge_secs = u64::try_from(beat.wedge_max_ms / 1000).unwrap_or(0);
            lags.insert(beat.instance, beat.absorb_lag_max_secs.max(wedge_secs));
        }
    }
    (candidacies, lags)
}

/// Each member's shards held in reserve for its own live split, every member listed: a
/// reservation of none adds no shard to the count (`FleetRead::plan`).
// mt-lint: allow(name-keyed-map): fleet instance -> its reserved shards
fn reserved_by_member(candidacies: &HashMap<String, Candidacy>) -> HashMap<String, u32> {
    let reserved =
        |(member, candidacy): (&String, &Candidacy)| (member.clone(), candidacy.reserved_shards());
    candidacies.iter().map(reserved).collect()
}

/// `overrides` with `prefix` moved to `to` at `now_ms` and its
/// `rebalance_move` event, within the outbox bound, as a lag move writes them.
pub(super) fn moved_document(
    mut overrides: Overrides,
    prefix: &str,
    to: &str,
    now_ms: i64,
) -> Overrides {
    if overrides.pending_events.len() < MAX_PENDING_EVENTS {
        overrides.pending_events.push(
            crate::ops::OpsEvent::new("rebalance_move", format!("move/{prefix}/{}", now_ms / 1000))
                .shard(prefix)
                .fields(serde_json::Value::Object(serde_json::Map::from_iter([(
                    "to".to_owned(),
                    serde_json::Value::from(to),
                )]))),
        );
    }
    let entry = OverrideEntry {
        to: to.to_owned(),
        ms: now_ms,
    };
    overrides.entries.insert(prefix.to_owned(), entry);
    overrides
}

/// What one read gives a pass: the ring's active members, the fresh members' lag, the overrides
/// document (the move itself rereads it, `fleet::handoff`), and in `beats` each heartbeat read
/// with its age (`share_line::beats`, Addendum 148 §3).
struct FleetRead {
    active: Vec<String>,
    /// The count read (C11).
    count: u64,
    // mt-lint: allow(name-keyed-map): fleet instance -> its fresh lag
    lags: HashMap<String, u64>,
    /// Each member's shards held in reserve for its own live split, and the prefixes the live
    /// topology intent names as its sources (S4-DESIGN §4.4).
    // mt-lint: allow(name-keyed-map): fleet instance -> its reserved shards
    reserved: HashMap<String, u32>,
    sources: Vec<String>,
    overrides: Overrides,
    /// An override past its window (`REBALANCE_RETURN_SECS`, A5; one move cooldown for a leaf this
    /// member bore, Addendum 154 (a)) no longer pins its shard.
    aged: super::repository::bearer::Aged,
    /// Whether a pending join holds every count move (`fleet::pending`, Addenda 94 §2 and 95).
    join_pending: bool,
    beats: Vec<(String, i64)>,
}

impl FleetRead {
    /// The heartbeats (peeked, as every reader but the tick does), the
    /// desired count and the overrides document; None when one is
    /// unreadable.
    async fn read(state: &AppState, me: &str) -> Option<Self> {
        let heartbeats = state
            .fleet
            .peek_heartbeat_set()
            .await
            .inspect_err(|error| tracing::debug!(%error, "count balance: heartbeats unreadable"))
            .ok()?;
        let (candidacies, lags) = fold(heartbeats, now_ms());
        let reserved = reserved_by_member(&candidacies);
        let (desired, _) = state.fleet.read_desired_state().await.ok()?;
        let rise_ms = desired.as_ref().map(|desired| desired.computed_at_ms);
        let count = desired.map_or(1, |desired| desired.count);
        let (overrides, _) = state.fleet.read_overrides().await.ok()?;
        // The ring of the document read, over these candidates (§22 C1-C3).
        let candidates = planning::active_members(count, me, &candidacies);
        let candidates = candidates.with_boot(&state.runtime.identity.boot_id);
        let active = candidates.ring(overrides.members.as_deref());
        let unlisted = super::pending::prospective(&active, &overrides, count).is_some();
        let sighting = state.fleet.standing().returns_held().sighting();
        let now = state.runtime.clock.monotonic();
        let join_pending = sighting.holds(unlisted, rise_ms, now_ms(), now);
        Some(Self {
            active,
            count,
            lags,
            reserved,
            sources: state.fleet.standing().unmovable(),
            overrides,
            aged: state.fleet.bearer().aged(&state.config.fleet, me, now_ms()),
            join_pending,
            beats: super::share_line::beats(&candidacies),
        })
    }

    /// The move `me` would make over `prefixes` (see [`pick`]). A member's reserved shards count as
    /// shards it holds, and neither they nor what `Standing::unmovable` names (a source of the live
    /// topology intent, a shielded half) ever move (S4-DESIGN §4.4; Addendum 13 (2)).
    fn plan(
        &self,
        prefixes: &[String],
        me: &str,
        here: impl Fn(&str) -> bool,
    ) -> Option<(String, String)> {
        let mut owners = document_owners(prefixes, &self.active, &self.overrides);
        let held = owners.len();
        for (member, reserved) in &self.reserved {
            let phantoms =
                (0..*reserved).map(|n| (format!("{RESERVED}{member}/{n}"), member.clone()));
            owners.extend(phantoms);
        }
        // The share divides by the members within the count, and only they are targets (Addendum
        // 41 B item 2, C11): a leaver beyond it stays in the ring until it releases, and its
        // shards are its own leave's to move.
        pick(
            &owners,
            &super::record::sharing(&self.active, self.count),
            me,
            |member| self.lags.get(member).is_some_and(|lag| may_receive(*lag)),
            // An override to a non-member is void (every reader ignores it),
            // so its shard moves as one with none; so does one past the return window.
            |prefix| {
                let real = owners[..held].iter().any(|(p, _)| p == prefix);
                let source = self.sources.iter().any(|p| p == prefix);
                let unowned = self.overrides.entries.get(prefix).is_none_or(|entry| {
                    !self.active.contains(&entry.to) || self.aged.lapsed(prefix, entry)
                });
                real && !source && unowned && here(prefix)
            },
        )
    }

    /// The age of the fleet's newest override.
    fn newest_override_age_ms(&self) -> Option<i64> {
        let now = now_ms();
        self.overrides
            .entries
            .values()
            .map(|entry| now - entry.ms)
            .min()
    }
}

/// One pass: read the fleet when this instance may be past the share, and
/// move one shard when the pacing allows.
async fn pass(state: &AppState, me: &str, pacing: &mut Pacing) {
    let threshold = state.config.fleet.rebalance_lag_secs;
    let (_, _, my_lag) = state.fleet_pressure();
    let now = state.runtime.clock.monotonic();
    let past = arrivals::past_share_in_mirror(state, me, &mut pacing.arrivals);
    if !pacing.may_read(now) || !may_shed(my_lag, threshold) || !past {
        return pacing.idle();
    }
    let Some(read) = FleetRead::read(state, me).await else {
        return pacing.idle();
    };
    // A share about to become a joiner's would move leaves the join then moves again.
    if read.join_pending {
        tracing::info!(why = "join_pending", "count balance held");
        return pacing.nothing_to_move(now);
    }
    let here = |prefix: &str| pacing.arrivals.settled(prefix, now);
    let Some((prefix, to)) = read.plan(&state.shards.prefixes(), me, here) else {
        return pacing.nothing_to_move(now);
    };
    if !pacing.due(now, read.newest_override_age_ms()) {
        return;
    }
    // Giver first (F6): parked, flushed and closed here before the overrides name `to`.
    let change = super::handoff::Change::To(to.clone());
    let outcome = super::handoff::hand_off_paced(&state.fleet, &prefix, change, false).await;
    let inputs = read.judged(&state.shards.prefixes(), me, &prefix, now_ms());
    tracing::info!(shard = %prefix, %to, ?outcome, %inputs, "count balance: a shard past the fair share");
    if outcome == super::handoff::Outcome::Moved {
        pacing.moved(now);
    }
}

/// Start this runtime's count balance beside its fleet tick.
pub(super) fn start(state: Arc<AppState>, instance: String, tasks: &TaskSupervisor) {
    if let Err(rejected) = tasks.spawn("fleet-count-balance", Policy::Noncritical, move |cancel| {
        run(state, instance, cancel)
    }) {
        tracing::debug!(
            ?rejected,
            "runtime stopping: the fleet count balance was not started"
        );
    }
}

/// A pass every tick period until cancelled; a pass that overruns the
/// tick's own pass deadline is abandoned.
async fn run(state: Arc<AppState>, instance: String, cancel: Cancellation) -> TaskResult {
    let cooldown = Duration::from_secs(state.config.fleet.rebalance_move_cooldown_secs);
    let mut pacing = Pacing::booted(state.runtime.clock.monotonic(), cooldown);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return TaskResult::Done,
            _ = tokio::time::sleep(planning::TICK_PERIOD) => {}
        }
        let passed = tokio::select! {
            _ = cancel.cancelled() => return TaskResult::Done,
            passed = tokio::time::timeout(planning::PASS_DEADLINE, pass(&state, &instance, &mut pacing)) => passed,
        };
        if passed.is_err() {
            tracing::warn!("count balance: pass abandoned at its deadline");
            pacing.idle();
        }
    }
}

mod arrivals;
mod judged;
#[cfg(test)]
mod share_tests;

#[cfg(test)]
mod tests {
    use super::{
        FleetRead, Heartbeat, OverrideEntry, Overrides, Pacing, document_owners, fair_share, fold,
        may_receive, may_shed, moved_document, past_share, pick, reserved_by_member,
    };
    use crate::fleet::repository::bearer::Aged;
    use crate::runtime::{Clock, ManualClock};
    use std::time::Duration;

    fn members(n: usize) -> Vec<String> {
        (1..=n).map(|k| format!("streams-{k}")).collect()
    }

    /// 64 six-bit shards, owned as the ring assigns them.
    fn ring_owners(active: &[String]) -> Vec<(String, String)> {
        (0..64_u32)
            .map(|k| {
                let prefix = format!("{k:06b}");
                let owner = active[crate::ownership::ring_pick(&prefix, active)].clone();
                (prefix, owner)
            })
            .collect()
    }

    /// `counts[i]` shards owned by `active[i]`, numbered in order.
    fn owned(active: &[String], counts: &[usize]) -> Vec<(String, String)> {
        active
            .iter()
            .zip(counts)
            .flat_map(|(member, n)| std::iter::repeat_n(member.clone(), *n))
            .enumerate()
            .map(|(k, member)| (format!("{k:04b}"), member))
            .collect()
    }

    fn owner_of<'a>(owners: &'a [(String, String)], prefix: &str) -> Option<&'a str> {
        owners
            .iter()
            .find(|(p, _)| p == prefix)
            .map(|(_, owner)| owner.as_str())
    }

    /// One round: each member makes the move it would, against the owners
    /// as the moves before it left them. The number of moves.
    fn round(owners: &mut [(String, String)], active: &[String]) -> usize {
        let mut moves = 0;
        for me in active {
            let Some((prefix, to)) = pick(owners, active, me, |_| true, |_| true) else {
                continue;
            };
            assert_eq!(
                owner_of(owners, &prefix),
                Some(me.as_str()),
                "{me} moves its own shard"
            );
            owners
                .iter_mut()
                .filter(|entry| entry.0 == prefix)
                .for_each(|entry| entry.1.clone_from(&to));
            moves += 1;
        }
        moves
    }

    /// Apply at most 64 rounds; then no member moves. The largest count
    /// left and the number of moves.
    fn converge(active: &[String]) -> (usize, usize) {
        let mut owners = ring_owners(active);
        let mut moves = 0;
        for _ in 0..64 {
            moves += round(&mut owners, active);
        }
        assert_eq!(
            round(&mut owners, active),
            0,
            "{} members: still moving after 64 rounds",
            active.len()
        );
        let largest = active
            .iter()
            .map(|m| owners.iter().filter(|(_, o)| o == m).count())
            .max()
            .unwrap_or(0);
        (largest, moves)
    }

    #[test]
    fn the_ring_alone_gives_one_of_eight_members_more_than_three_times_its_share() {
        let active = members(8);
        let owners = ring_owners(&active);
        let largest = active
            .iter()
            .map(|m| owners.iter().filter(|(_, o)| o == m).count())
            .max()
            .unwrap_or(0);
        assert!(
            largest > 24,
            "the skew this pass exists for: {largest} of 64"
        );
    }

    #[test]
    fn moves_bring_every_member_within_the_fair_share() {
        for n in [2, 3, 4, 5, 8, 16, 64] {
            let active = members(n);
            let (largest, moves) = converge(&active);
            assert!(largest <= 64_usize.div_ceil(n), "{n} members: {largest}");
            assert!(moves <= 64, "{n} members: {moves} moves");
        }
    }

    #[test]
    fn members_past_the_share_move_to_different_targets_at_once() {
        let active = members(4);
        // streams-1 and streams-2 hold 7 each of 16; the share is 4.
        let owners = owned(&active, &[7, 7, 1, 1]);
        let first = pick(&owners, &active, "streams-1", |_| true, |_| true).expect("a move");
        let second = pick(&owners, &active, "streams-2", |_| true, |_| true).expect("a move");
        assert_ne!(first.1, second.1, "{first:?} {second:?}");
    }

    #[test]
    fn a_member_within_the_share_or_with_no_room_elsewhere_moves_nothing() {
        let active = members(2);
        let even: Vec<(String, String)> = (0..4)
            .map(|k| (format!("{k:02b}"), active[k % 2].clone()))
            .collect();
        assert_eq!(pick(&even, &active, "streams-1", |_| true, |_| true), None);
        let skewed = owned(&active, &[4, 0]);
        assert!(pick(&skewed, &active, "streams-1", |_| true, |_| true).is_some());
        assert_eq!(
            pick(&skewed, &active, "streams-1", |_| false, |_| true),
            None,
            "no healthy member to move to"
        );
        assert_eq!(
            pick(&skewed, &active, "streams-9", |_| true, |_| true),
            None,
            "not a member"
        );
        assert_eq!(
            pick(&skewed, &active, "streams-1", |_| true, |p| p == "0011"),
            Some(("0011".to_owned(), "streams-2".to_owned())),
            "only a shard without an override moves"
        );
        assert_eq!(
            pick(&skewed, &active, "streams-1", |_| true, |_| false),
            None,
            "every shard has an override"
        );
        assert_eq!(
            pick(&skewed, &[], "streams-1", |_| true, |_| true),
            None,
            "no ring"
        );
    }

    /// A member exactly at the share is not past it, so it takes no rank: the
    /// one member past the share has rank 0 and the first target below it.
    #[test]
    fn only_members_past_the_share_rank_for_targets() {
        let active = members(4);
        // 8 shards, share 2: streams-1 at the share, streams-2 past it.
        let owners = owned(&active, &[2, 4, 1, 1]);
        let (prefix, to) = pick(&owners, &active, "streams-2", |_| true, |_| true).expect("a move");
        assert_eq!(to, "streams-3", "rank 0 takes the first target");
        assert_eq!(owner_of(&owners, &prefix), Some("streams-2"));
    }

    /// A member at the share has no room: it is never a target.
    #[test]
    fn a_member_at_the_share_is_no_target() {
        let active = members(4);
        // 12 shards, share 3: streams-1 and streams-2 past it, streams-3 at it.
        let owners = owned(&active, &[5, 4, 3, 0]);
        let first = pick(&owners, &active, "streams-1", |_| true, |_| true).expect("a move");
        let second = pick(&owners, &active, "streams-2", |_| true, |_| true).expect("a move");
        assert_eq!(
            (first.1.as_str(), second.1.as_str()),
            ("streams-4", "streams-4")
        );
    }

    /// 5 shards over 2 members: a share of 3. A member at 3 is within it, so
    /// it neither moves nor reads; at 4 it is past it.
    #[test]
    fn the_fair_share_rounds_up() {
        assert_eq!(fair_share(5, 2), 3);
        assert_eq!(fair_share(5, 0), 5, "no member");
        assert!(!past_share(3, 5, 2), "a member at the share reads nothing");
        assert!(past_share(4, 5, 2));
        let active = members(2);
        let owners = owned(&active, &[3, 2]);
        assert_eq!(
            pick(&owners, &active, "streams-1", |_| true, |_| true),
            None
        );
        let owners = owned(&active, &[4, 1]);
        assert_eq!(
            pick(&owners, &active, "streams-1", |_| true, |_| true),
            Some(("0000".to_owned(), "streams-2".to_owned())),
            "the first of its shards by name"
        );
    }

    /// An override naming a member outside the ring is void: every reader
    /// gives the shard to its rendezvous home, so the count balance may move
    /// it and rewrite the entry. A void override must not pin its shard after
    /// a scale-in.
    #[test]
    fn a_shard_whose_override_names_a_non_member_may_move() {
        let entry = |to: &str| OverrideEntry {
            to: to.to_owned(),
            ms: 0,
        };
        let read = FleetRead {
            active: members(2),
            count: 2,
            lags: [("streams-2".to_owned(), 0)].into_iter().collect(),
            reserved: std::collections::HashMap::new(),
            sources: Vec::new(),
            overrides: Overrides {
                entries: [
                    ("00", "streams-9"),
                    ("01", "streams-9"),
                    ("10", "streams-1"),
                    ("11", "streams-1"),
                ]
                .into_iter()
                .map(|(prefix, to)| (prefix.to_owned(), entry(to)))
                .collect(),
                ..Default::default()
            },
            aged: Aged::before(i64::MIN),
            join_pending: false,
            beats: Vec::new(),
        };
        let prefixes: Vec<String> = ["00", "01", "10", "11"].map(str::to_owned).to_vec();
        assert_eq!(
            read.plan(&prefixes, "streams-1", |_| true),
            Some(("00".to_owned(), "streams-2".to_owned()))
        );
    }

    /// **An override pins its shard for one return window, not for ever** (F2 A5): `streams-1`
    /// holds all four shards by overrides naming it; with `00` stamped at the window's edge none
    /// may move, 1 ms before it `00` moves to `streams-2`.
    #[test]
    fn an_override_older_than_the_return_window_may_move() {
        let entry = |ms| OverrideEntry {
            to: "streams-1".to_owned(),
            ms,
        };
        let entries = |ms_00| [("00", ms_00), ("01", 1_000), ("10", 1_000), ("11", 1_000)];
        let read = |ms_00: i64| FleetRead {
            active: members(2),
            count: 2,
            lags: [("streams-2".to_owned(), 0)].into_iter().collect(),
            reserved: std::collections::HashMap::new(),
            sources: Vec::new(),
            overrides: Overrides {
                entries: entries(ms_00)
                    .map(|(p, ms)| (p.to_owned(), entry(ms)))
                    .into(),
                ..Default::default()
            },
            aged: Aged::before(1_000),
            join_pending: false,
            beats: Vec::new(),
        };
        let prefixes: Vec<String> = ["00", "01", "10", "11"].map(str::to_owned).to_vec();
        assert_eq!(
            read(1_000).plan(&prefixes, "streams-1", |_| true),
            None,
            "young"
        );
        let moved = read(999).plan(&prefixes, "streams-1", |_| true);
        assert_eq!(moved, Some(("00".to_owned(), "streams-2".to_owned())));
    }

    /// **A member's split reservation counts as shards it holds, and a split's source never moves**
    /// (S4-DESIGN §4.4). Two members hold two shards each by the ring, a balanced ring. Once
    /// `streams-2` reserves two for its split of its first shard, it holds four of the share's three:
    /// it sheds one, but not the source and never a reserved one, so its other shard goes to
    /// `streams-1`; `streams-1`, within the share, moves nothing.
    #[test]
    fn a_split_reservation_counts_as_held_and_its_source_never_moves() {
        let active = members(2);
        let mut by: [Vec<String>; 2] = [Vec::new(), Vec::new()];
        for n in 0..64u32 {
            let prefix = format!("{n:08b}");
            let home = crate::ownership::ring_pick(&prefix, &active);
            if by[home].len() < 2 {
                by[home].push(prefix);
            }
        }
        let [ones, twos] = by;
        let source = twos[0].clone();
        let read = |reserved: u32| FleetRead {
            active: active.clone(),
            count: 2,
            lags: [("streams-1".to_owned(), 0), ("streams-2".to_owned(), 0)]
                .into_iter()
                .collect(),
            reserved: [("streams-2".to_owned(), reserved)]
                .into_iter()
                .filter(|(_, r)| *r > 0)
                .collect(),
            sources: vec![source.clone()],
            overrides: Overrides::default(),
            aged: Aged::before(i64::MIN),
            join_pending: false,
            beats: Vec::new(),
        };
        let mut prefixes: Vec<String> = ones.iter().chain(&twos).cloned().collect();
        prefixes.sort();
        assert_eq!(
            read(0).plan(&prefixes, "streams-2", |_| true),
            None,
            "balanced"
        );
        assert_eq!(
            read(2).plan(&prefixes, "streams-2", |_| true),
            Some((twos[1].clone(), "streams-1".to_owned()))
        );
        assert_eq!(read(2).plan(&prefixes, "streams-1", |_| true), None);
        // Holding only the source and three reserved, streams-2 is past the share with nothing
        // it may shed: a reserved shard is no shard to move.
        let held: Vec<String> = ones.iter().chain([&source]).cloned().collect();
        assert_eq!(
            read(3).plan(&held, "streams-2", |_| true),
            None,
            "only reserved"
        );
    }

    /// Every member's reservation is read from its beat, none for one that reserves none.
    #[test]
    fn each_members_reservation_is_read_from_its_beat() {
        let beat = |instance: &str, reserved: u32| -> Heartbeat {
            let json = format!(
                r#"{{"instance":"{instance}","ts_ms":0,"rps":0.0,"owned_shards":[],"draining":false,"reserved_shards":{reserved}}}"#
            );
            serde_json::from_str(&json).unwrap()
        };
        let (candidacies, _) = fold(vec![beat("splits", 2), beat("idle", 0)], 0);
        let reserved = reserved_by_member(&candidacies);
        let want = [("splits".to_owned(), 2), ("idle".to_owned(), 0)];
        assert_eq!(reserved, want.into_iter().collect());
    }

    #[test]
    fn an_instance_sheds_at_the_lag_threshold_but_not_past_it() {
        assert!(may_shed(0, 60));
        assert!(may_shed(60, 60));
        assert!(!may_shed(61, 60));
    }

    #[test]
    fn a_target_must_be_under_the_receive_line() {
        assert!(may_receive(48), "a home up its seal's sawtooth receives");
        assert!(
            !may_receive(49),
            "one a tick and a beat past its seal does not"
        );
    }

    #[test]
    fn owners_follow_the_document_and_ignore_an_override_to_a_non_member() {
        let active = members(2);
        let entry = |to: &str| OverrideEntry {
            to: to.to_owned(),
            ms: 0,
        };
        let overrides = Overrides {
            entries: [
                ("00".to_owned(), entry("streams-2")),
                ("01".to_owned(), entry("streams-9")),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        let prefixes: Vec<String> = ["00", "01", "10"].iter().map(|p| (*p).to_owned()).collect();
        assert_eq!(
            document_owners(&prefixes, &active, &overrides),
            [
                ("00".to_owned(), "streams-2".to_owned()),
                ("01".to_owned(), "streams-1".to_owned()),
                ("10".to_owned(), "streams-2".to_owned()),
            ]
        );
        assert!(document_owners(&prefixes, &[], &overrides).is_empty());
    }

    const COOLDOWN: Duration = Duration::from_secs(60);

    /// A clock and a pacing booted on it, `after` its boot.
    fn pacing(after: Duration) -> (ManualClock, Pacing) {
        let clock = ManualClock::at(0);
        let pacing = Pacing::booted(clock.monotonic(), COOLDOWN);
        clock.advance_monotonic(after);
        (clock, pacing)
    }

    #[test]
    fn reads_wait_out_the_boot_cooldown() {
        let (clock, pacing) = pacing(Duration::from_millis(59_999));
        assert!(!pacing.may_read(clock.monotonic()));
        clock.advance_monotonic(Duration::from_millis(1));
        assert!(pacing.may_read(clock.monotonic()));
    }

    #[test]
    fn a_move_needs_two_consecutive_reads_that_found_it() {
        let (clock, mut pacing) = pacing(COOLDOWN);
        let now = clock.monotonic();
        assert!(!pacing.due(now, None), "one read");
        assert!(pacing.due(now, None), "the second");
        let (_, mut pacing) = self::pacing(COOLDOWN);
        assert!(!pacing.due(now, None));
        pacing.idle();
        assert!(
            !pacing.due(now, None),
            "a pass that did not read restarts the count"
        );
        assert!(pacing.due(now, None));
    }

    #[test]
    fn a_read_with_nothing_to_move_holds_the_next_for_a_cooldown() {
        let (clock, mut pacing) = pacing(COOLDOWN);
        assert!(!pacing.due(clock.monotonic(), None));
        pacing.nothing_to_move(clock.monotonic());
        clock.advance_monotonic(COOLDOWN - Duration::from_millis(1));
        assert!(!pacing.may_read(clock.monotonic()));
        clock.advance_monotonic(Duration::from_millis(1));
        assert!(pacing.may_read(clock.monotonic()));
        assert!(!pacing.due(clock.monotonic(), None), "the count restarts");
        assert!(pacing.due(clock.monotonic(), None));
    }

    #[test]
    fn a_younger_override_holds_the_reads_for_the_rest_of_its_cooldown() {
        let (clock, mut pacing) = pacing(COOLDOWN);
        assert!(!pacing.due(clock.monotonic(), None));
        assert!(!pacing.due(clock.monotonic(), Some(40_000)));
        clock.advance_monotonic(Duration::from_millis(19_999));
        assert!(!pacing.may_read(clock.monotonic()));
        clock.advance_monotonic(Duration::from_millis(1));
        assert!(pacing.may_read(clock.monotonic()));
        assert!(
            !pacing.due(clock.monotonic(), None),
            "the two reads count again after the hold"
        );
        assert!(pacing.due(clock.monotonic(), None));
    }

    #[test]
    fn an_override_a_cooldown_old_holds_nothing() {
        let (clock, mut pacing) = pacing(COOLDOWN);
        assert!(!pacing.due(clock.monotonic(), None));
        assert!(
            pacing.due(clock.monotonic(), Some(60_000)),
            "a cooldown old"
        );
        let (clock, mut pacing) = self::pacing(COOLDOWN);
        assert!(!pacing.due(clock.monotonic(), None));
        assert!(
            !pacing.due(clock.monotonic(), Some(59_999)),
            "a millisecond short"
        );
        assert!(
            !pacing.may_read(clock.monotonic()),
            "held for that millisecond"
        );
        clock.advance_monotonic(Duration::from_millis(1));
        assert!(pacing.may_read(clock.monotonic()));
    }

    #[test]
    fn a_move_restarts_the_cooldown_and_the_count() {
        let (clock, mut pacing) = pacing(COOLDOWN);
        pacing.moved(clock.monotonic());
        clock.advance_monotonic(COOLDOWN - Duration::from_millis(1));
        assert!(!pacing.may_read(clock.monotonic()));
        clock.advance_monotonic(Duration::from_millis(1));
        assert!(pacing.may_read(clock.monotonic()));
        assert!(!pacing.due(clock.monotonic(), None));
        assert!(pacing.due(clock.monotonic(), None));
    }

    fn heartbeat(instance: &str, ts_ms: i64, lag: u64, wedge_ms: i64, draining: bool) -> Heartbeat {
        serde_json::from_str(&format!(
            r#"{{"instance":"{instance}","ts_ms":{ts_ms},"rps":0.0,"owned_shards":[],"draining":{draining},"absorb_lag_max_secs":{lag},"wedge_max_ms":{wedge_ms}}}"#
        ))
        .unwrap()
    }

    #[test]
    fn a_member_carries_load_while_younger_than_ten_seconds_and_not_draining() {
        let now = 100_000;
        let (candidacies, lags) = fold(
            vec![
                heartbeat("wedged", now - 9_999, 3, 31_000, false),
                heartbeat("lagging", now, 7, 0, false),
                heartbeat("stale", now - 10_000, 0, 0, false),
                heartbeat("draining", now, 0, 0, true),
            ],
            now,
        );
        assert_eq!(candidacies.len(), 4, "every heartbeat is a candidate");
        let lags: std::collections::BTreeMap<_, _> = lags.into_iter().collect();
        assert_eq!(
            lags,
            [("lagging".to_owned(), 7), ("wedged".to_owned(), 31)]
                .into_iter()
                .collect()
        );
    }

    #[test]
    fn a_move_writes_its_entry_and_its_event_within_the_outbox_bound() {
        let moved = moved_document(Overrides::default(), "00", "streams-2", 61_500);
        let entries: Vec<(&str, &str, i64)> = moved
            .entries
            .iter()
            .map(|(prefix, entry)| (prefix.as_str(), entry.to.as_str(), entry.ms))
            .collect();
        assert_eq!(entries, [("00", "streams-2", 61_500)]);
        let events: Vec<(&str, &str)> = moved
            .pending_events
            .iter()
            .map(|event| (event.event_type.as_str(), event.event_id.as_str()))
            .collect();
        assert_eq!(events, [("rebalance_move", "move/00/61")]);
        assert_eq!(
            moved.pending_events[0].fields.to_string(),
            r#"{"to":"streams-2"}"#,
            "the lag move's event fields"
        );
        let event = |k: usize| crate::ops::OpsEvent::new("desired_changed", format!("desired/{k}"));
        let nearly_full = Overrides {
            pending_events: (0..63).map(event).collect(),
            ..Default::default()
        };
        let full = moved_document(nearly_full, "00", "streams-2", 0);
        assert_eq!(full.pending_events.len(), 64);
        let bounded = moved_document(full, "01", "streams-2", 0);
        assert_eq!(bounded.pending_events.len(), 64, "the outbox bound holds");
        assert!(
            bounded.entries.contains_key("01"),
            "and the move is still written"
        );
    }
}
