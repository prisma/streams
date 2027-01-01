//! The fleet tick's two shard moves, return-home and the lag move (SCALING.md §4, the R4
//! rebalancer), outside the tick itself (GATE-DECISION-f6-addendum-2026-11-17, item 1).
//!
//! The tick reads the authority once: the heartbeats, the ring's active set and the overrides
//! document with the version its replacement must match. [`Tick`] is that read as the moves
//! plan over it; each move then commits by one CAS of the overrides document, which the tick
//! runs under its own pass deadline and cancellation, exactly where it ran it before.

use std::collections::HashMap;

use object_store::UpdateVersion;

use super::planning::{Candidacy, Reservations as _};
use super::share_line::Inputs;
use super::{AppState, FleetDocument, Overrides, pick_move_target, return_home_allowed};
use crate::shard::now_ms;

mod order;
mod spread;

/// C6(b): the home of `prefix` over `active` with every ordinal within `count` and every member
/// `overrides` lists (the join ruling, Addendum 6). Rendezvous over a superset of every reader's
/// ring over that document: an entry whose holder wins here is a no-op over the document's own
/// ring, so dropping it changes no owner.
fn counted_home(active: &[String], overrides: &Overrides, count: u64, prefix: &str) -> String {
    let mut counted = active.to_vec();
    let ordinals = super::record::ordinal(count).into_iter();
    counted.extend(ordinals.filter(|name| !active.contains(name)));
    let listed = overrides
        .members
        .iter()
        .flatten()
        .map(|member| &member.name);
    let unseen: Vec<String> = listed
        .filter(|name| !counted.contains(name))
        .cloned()
        .collect();
    counted.extend(unseen);
    // In ordinal order, as every ring (the join ruling, Addendum 23 §3): a rendezvous tie goes to
    // the first, so a superset in its sources' order could name another home than the ring's.
    counted.sort_by(|a, b| super::record::ordinal_key(a).cmp(&super::record::ordinal_key(b)));
    counted[crate::ownership::ring_pick(prefix, &counted)].clone()
}

/// The outbox bound every writer of the overrides document keeps (§12.4).
const MAX_PENDING_EVENTS: usize = 64;
/// Extra grace past the fleet-wide override cooldown during which discretionary
/// rebalancer moves yield when any fresh peer reports a ready split waiting on
/// `fleet_settling` (three 10 s policy ticks, covering the 10 s peer-first grace).
pub(super) const SPLIT_OPPORTUNITY_GRACE_MS: i64 = 30_000;

/// Whether a discretionary lag move must wait for the fleet-wide override cooldown
/// (extended by `SPLIT_OPPORTUNITY_GRACE_MS` while any fresh peer reports a split
/// waiting on `fleet_settling`).
pub(super) fn lag_move_cooldown_holds(
    now_ms: i64,
    youngest_override_ms: Option<i64>,
    desired_computed_ms: Option<i64>,
    cooldown_ms: i64,
    split_waiting: bool,
) -> bool {
    let anchor = if split_waiting {
        youngest_override_ms
            .into_iter()
            .chain(desired_computed_ms)
            .max()
    } else {
        youngest_override_ms
    };
    let window_ms = if split_waiting {
        cooldown_ms.saturating_add(SPLIT_OPPORTUNITY_GRACE_MS)
    } else {
        cooldown_ms
    };
    anchor.is_some_and(|at| now_ms.saturating_sub(at) < window_ms)
}

/// Why return-home last held back each shard an entry names this instance for
/// (GATE-DECISION-s22-join-2026-11-20 Addendum 77 §1), by prefix: a diagnosis line, `return held
/// shard=.. home=.. why=home_lag|over_share|spread|join_pending|skips|shield|not_returnable`, logged
/// once per change of reason and not every pass. No stable-key promise beyond that (RUNBOOK
/// §3.5b). Beside it, this instance's first sight of a pending join (Addendum 95), which count
/// balance reads too.
#[derive(Debug, Default)]
pub(crate) struct Held(
    // mt-lint: allow(name-keyed-map): keys are shard prefixes (layout-4 leaves), never stream or tenant names.
    std::sync::Mutex<HashMap<String, &'static str>>,
    super::pending::Sighting,
    std::sync::atomic::AtomicI64,
);

impl Held {
    pub(crate) fn note_returned(&self, at_ms: i64) {
        self.2.store(at_ms, std::sync::atomic::Ordering::Relaxed);
    }
    pub(super) fn last_returned_ms(&self) -> Option<i64> {
        let ms = self.2.load(std::sync::atomic::Ordering::Relaxed);
        (ms > 0).then_some(ms)
    }
    /// `prefix` held back from its ring home `home` for `why`, or no longer held (`None`): one
    /// INFO line when its reason changes, with the `inputs` return-home judged by (Addendum 124).
    pub(super) fn note(
        &self,
        prefix: &str,
        home: &str,
        why: Option<&'static str>,
        inputs: impl FnOnce() -> Inputs,
    ) {
        let Ok(mut held) = self.0.lock() else {
            return;
        };
        let Some(why) = why else {
            held.remove(prefix);
            return;
        };
        let changed = held.insert(prefix.to_string(), why) != Some(why);
        drop(held);
        if changed {
            let inputs = inputs();
            tracing::info!(shard = %prefix, %home, why, %inputs, "return held");
        }
    }
    /// This instance's first sight of a pending join (`fleet::pending`).
    pub(super) fn sighting(&self) -> &super::pending::Sighting {
        &self.1
    }
    /// Tests: why `prefix` is held, if it is.
    #[cfg(test)]
    pub(super) fn reason(&self, prefix: &str) -> Option<&'static str> {
        self.0.lock().ok()?.get(prefix).copied()
    }
}

/// Why return-home skips an entry this pass: `skips` within the return window or while a live
/// topology intent names it, else `shield` while it is shielded; `None` when it is not skipped.
fn skipped((skips, shielded): (bool, bool)) -> Option<&'static str> {
    if skips {
        Some("skips")
    } else {
        shielded.then_some("shield")
    }
}

/// The hold to note for an entry naming `named` whose ring home is `home`, held for `why`: only
/// one naming this instance `me` whose home is another; `None` otherwise.
fn held_for(me: &str, named: &str, home: &str, why: Option<&'static str>) -> Option<&'static str> {
    why.filter(|_| named == me && home != me)
}

/// What one fleet tick read, as its moves plan over it.
pub(super) struct Tick<'a> {
    state: &'a AppState,
    /// This instance.
    me: &'a str,
    /// The ring's active members this tick published (§22 C3: the ring, not the candidates).
    active: Vec<String>,
    /// The count the tick's pass read (C6(b), C8, C11).
    count: u64,
    /// Fresh peers' (cpu, effective absorb lag): the health test of both moves.
    // mt-lint: allow(name-keyed-map): fleet instance -> its fresh load
    peer_load: &'a HashMap<String, (f64, u64)>,
    /// Each heartbeat's candidacy: the members' split reservations (S4-DESIGN §4.4).
    // mt-lint: allow(name-keyed-map): fleet instance -> its candidacy
    candidacies: &'a HashMap<String, Candidacy>,
}

impl AppState {
    /// The fleet tick's read, as its moves plan over it: this instance `me`, the ring the tick
    /// published from its pass's candidates and the overrides document (§22 C3: the moves plan
    /// over that ring, never over the candidates, which `fleet::start` passes unchanged), its fresh
    /// peers' load and every heartbeat's candidacy.
    pub(super) fn moves<'a>(
        &'a self,
        me: &'a str,
        // The moves plan over the ring (§22 C3), never over the candidates; of these only the
        // count is read (C6(b), C8, C11).
        candidates: &'a super::record::Candidates,
        // mt-lint: allow(name-keyed-map): fleet instance -> its fresh load
        peer_load: &'a HashMap<String, (f64, u64)>,
        // mt-lint: allow(name-keyed-map): fleet instance -> its candidacy
        candidacies: &'a HashMap<String, Candidacy>,
    ) -> Tick<'a> {
        Tick {
            state: self,
            me,
            active: self.ownership.ring_active(),
            count: candidates.count(),
            peer_load,
            candidacies,
        }
    }
}

impl Tick<'_> {
    /// Return-home's plan: the entries of `overrides` to drop this tick, by who may remove one
    /// (§22 C6): (a) the instance it names, by a planned move, giver first, returning the shard to
    /// its ring home once that home is a ring member within the count, fresh and healthy (C8, J5;
    /// R1d), past the hysteresis window (a pin has none, C7); (b) the instance it names, as a
    /// no-op, when it is the home over the ring with every ordinal within the count; (c) anyone,
    /// when it names an instance the document does not list (an older cell's document: no ring
    /// member); (d) the stale-leaf prune (`stale`). Nobody removes or rewrites an entry naming
    /// another listed member, whatever its beats say. Otherwise moves are sticky and an instance
    /// that lagged once is drained forever (ladder p3: streams-2 owned nothing by D3).
    pub(super) fn returns(&self, overrides: &Overrides) -> Vec<String> {
        // A born entry's window on its bearer is one move cooldown (Addendum 154 (a)).
        let aged = self
            .state
            .fleet
            .bearer()
            .aged(&self.state.config.fleet, self.me, now_ms());
        let mut drop_keys: Vec<String> = Vec::new();
        // The leaves this pass already returns from here, which the spread hold counts as given.
        let mut giving = 0;
        // While a join is pending a return is judged on the prospective ring (Addenda 94 §2, 95).
        let prospective = self.prospective(overrides);
        let ring = prospective.as_deref().unwrap_or(&self.active);
        // A live topology intent's sources keep their override (S4-DESIGN §4.4).
        for (prefix, entry) in &overrides.entries {
            let standing = self.state.fleet.standing();
            if self.active.is_empty() {
                continue;
            }
            let home = self.active[crate::ownership::ring_pick(prefix, &self.active)].clone();
            let age_ms = now_ms() - entry.ms;
            let inputs = || self.return_inputs(overrides, ring, &home, age_ms);
            let held = |why| {
                standing.returns_held().note(
                    prefix,
                    &home,
                    held_for(self.me, &entry.to, &home, why),
                    inputs,
                )
            };
            let window_secs = aged.window_ms(prefix, entry) / 1000;
            let skips = standing.return_home_skips(prefix, age_ms, window_secs);
            let skipped = skipped((skips, standing.shielded(prefix)));
            if skipped.is_some() {
                held(skipped);
                continue;
            }
            if void(overrides.members.as_deref(), &self.active, &entry.to) {
                drop_keys.push(prefix.clone()); // C6(c)
                continue;
            }
            if entry.to != self.me {
                continue; // only the instance an entry names removes or rewrites it
            }
            if counted_home(&self.active, overrides, self.count, prefix) == self.me {
                drop_keys.push(prefix.clone()); // C6(b): a no-op over the counted ordinals
                continue;
            }
            let why = if !returnable(&home, self.me, self.count) {
                Some("not_returnable")
            } else if ring[crate::ownership::ring_pick(prefix, ring)] != home {
                Some("join_pending") // the join moves it, once
            } else {
                let leaves = self.state.shards.prefixes();
                let order = order::of(overrides, ring, self.count, &aged, (&home, &leaves));
                let place = (order::rank(&order, prefix), giving);
                self.holds_back(&home, overrides, ring, place)
            };
            held(why);
            if why.is_some() {
                continue;
            }
            let inputs = inputs();
            tracing::info!(shard = %prefix, %home, %inputs, "return-home returns");
            drop_keys.push(prefix.clone());
            giving += 1;
        }
        drop_keys
    }

    /// The inputs return-home judges `home`'s share by for an entry `age_ms` old (Addendum 124): the
    /// share over the leaves and the members of `ring` within the count, the home's holdings by the
    /// document and its reserve (`holds_back`'s, as every giver reads them).
    fn return_inputs(
        &self,
        overrides: &Overrides,
        ring: &[String],
        home: &str,
        age_ms: i64,
    ) -> Inputs {
        let leaves = self.state.shards.prefixes();
        let members = super::record::sharing(ring, self.count);
        Inputs {
            share: super::share_line::share(leaves.len(), members.len()),
            members,
            leaves: leaves.len(),
            holdings: owned_by(overrides, ring, &leaves, home),
            reserved: self.candidacies.reserved_of(home),
            entry_age_ms: Some(age_ms),
            beats: super::share_line::beats(self.candidacies),
        }
    }

    /// The ring a pending join will make (`fleet::pending`), while its hold stands; `None`
    /// otherwise, when every move plans over the ring.
    fn prospective(&self, overrides: &Overrides) -> Option<Vec<String>> {
        let ring = super::pending::prospective(&self.active, overrides, self.count);
        let standing = self.state.fleet.standing();
        let rise = standing.doc_times().desired_computed_ms;
        let now = self.state.runtime.clock.monotonic();
        let holds = standing
            .returns_held()
            .sighting()
            .holds(ring.is_some(), rise, now_ms(), now);
        ring.filter(|_| holds)
    }

    /// Why `home` may not take back the shard at `rank` in its return order (`order`) over
    /// `ring`, while this instance already returns `giving` others this pass: `home_lag` unless it
    /// is healthy, `over_share` when its holdings and the `rank` candidates before it reach its
    /// fair share over `ring`, `spread` when they would leave it a gap more than another member
    /// ([`spread::holds`]); `None` when it may.
    fn holds_back(
        &self,
        home: &str,
        overrides: &Overrides,
        ring: &[String],
        (rank, giving): (usize, usize),
    ) -> Option<&'static str> {
        let shards = &self.state.shards;
        let healthy = |member: &str| {
            let peer_lag = self.peer_load.get(member).map(|(_, lag)| *lag);
            home_healthy(peer_lag, member, self.me, shards.stall_max_secs())
        };
        if !healthy(home) {
            return Some("home_lag");
        }
        // Load-aware return: giving the shard back must not push the home above its fair
        // share, or the rebalancer moves it right out again and the pair flap on a
        // ~return_secs period (FLEET-CAMPAIGN.md: 4 shards over 4 instances). A drained home
        // (the ladder-p3 case this block exists for) is below the mean and still gets its
        // shards back.
        // Read from the document and the ring, as every giver reads them, not from this giver's
        // own queue (GATE-DECISION-s22-join-2026-11-20 Addendum 83 §1).
        let owned = owned_by(overrides, ring, &shards.prefixes(), home);
        let gain = rank + 1 + self.candidacies.reserved_of(home);
        let leaves = shards.prefixes().len();
        if !within_share(owned, gain, leaves, ring, self.count) {
            return Some("over_share");
        }
        let candidate = spread::Candidate {
            home,
            home_after: owned + gain,
            giver: self.me,
            giving,
        };
        let holdings = self.holdings(overrides, ring);
        spread::holds(&candidate, &holdings, healthy).then_some("spread")
    }

    /// Each member of `ring` within the count with the leaves it holds by `overrides`, its
    /// reserved shards included (S4-DESIGN §4.4), as return-home reads a home's.
    fn holdings(&self, overrides: &Overrides, ring: &[String]) -> Vec<(String, usize)> {
        let leaves = self.state.shards.prefixes();
        let held = |member: String| {
            let owned = owned_by(overrides, ring, &leaves, &member);
            let reserved = self.candidacies.reserved_of(&member);
            (member, owned + reserved)
        };
        super::record::sharing(ring, self.count)
            .into_iter()
            .map(held)
            .collect()
    }

    /// The lag move's plan: this instance's laggiest shard (`AppState::lag_victim`, over the
    /// wedge the tick measured) and the coolest HEALTHY peer for it, as `(prefix, to)`. A peer
    /// that is itself lagging must not receive more work: under global backlog every instance
    /// breaches the threshold and unguarded moves just hand the backlog around (ladder p3: 7
    /// moves in 10 min, shard ping-pong, zero net absorption gained).
    pub(super) fn lag_plan(
        &self,
        wedge_prefix: &str,
        wedge_max_ms: i64,
    ) -> Option<(String, String)> {
        let docs = self.state.fleet.standing().doc_times();
        let last_move = docs.youngest_override_ms.max(
            self.state
                .fleet
                .standing()
                .returns_held()
                .last_returned_ms(),
        );
        let cooldown_ms = i64::try_from(self.state.config.fleet.rebalance_move_cooldown_secs)
            .unwrap_or(i64::MAX)
            .saturating_mul(1_000);
        let split_waiting = self.candidacies.values().any(Candidacy::split_waiting);
        if lag_move_cooldown_holds(
            now_ms(),
            last_move,
            docs.desired_computed_ms,
            cooldown_ms,
            split_waiting,
        ) {
            tracing::info!(
                split_waiting,
                "rebalancer: lag move held for fleet override cooldown"
            );
            return None;
        }
        // C11: no planned move names a listed member beyond the count.
        let counted = |name: &&String| super::record::within_count(name, self.count);
        let within: Vec<String> = self.active.iter().filter(counted).cloned().collect();
        let unreserved = self.candidacies.unreserved(&within);
        let target = pick_move_target(self.peer_load, &unreserved, self.me);
        if target.is_none() {
            let (_, _, my_lag) = self.state.fleet_pressure();
            tracing::info!("rebalancer: lag {my_lag}s but no healthy peer; holding shards");
        }
        let victim = self.state.lag_victim(wedge_prefix, wedge_max_ms);
        Some((victim?, target?))
    }
}

#[cfg(test)]
impl AppState {
    pub(crate) fn test_note_returned(&self, at_ms: i64) {
        self.fleet.standing().returns_held().note_returned(at_ms);
    }

    pub(crate) fn test_last_returned_ms(&self) -> Option<i64> {
        self.fleet.standing().returns_held().last_returned_ms()
    }

    pub(crate) fn test_lag_plan(
        &self,
        count: u64,
        peer_load: &HashMap<String, (f64, u64)>,
        beats: &[super::Heartbeat],
        wedge: (&str, i64),
    ) -> Option<(String, String)> {
        let now = now_ms();
        let candidacies: HashMap<String, Candidacy> = beats
            .iter()
            .map(|b| (b.instance.clone(), b.candidacy(now)))
            .collect();
        let active = super::planning::active_members(
            count,
            self.config.cli.instance_name.as_str(),
            &candidacies,
        );
        self.moves(
            self.config.cli.instance_name.as_str(),
            &active,
            peer_load,
            &candidacies,
        )
        .lag_plan(wedge.0, wedge.1)
    }
}

impl Overrides {
    /// Return-home's commit: this document with each of `drop_keys` ([`Tick::returns`]) removed,
    /// by one CAS against `version`; the document as replaced, when it committed.
    pub(crate) async fn return_home(
        &self,
        drop_keys: &[String],
        state: &AppState,
        version: Option<UpdateVersion>,
    ) -> Option<Overrides> {
        let (handed, plain): (Vec<String>, Vec<String>) = drop_keys
            .iter()
            .cloned()
            .partition(|key| self.hands_back(key, state));
        let mut replaced = None;
        if !plain.is_empty() {
            let next = returned(self.clone(), &plain, now_ms());
            if replace(state, &next, version).await {
                tracing::info!(
                    "rebalancer: returned {} shard(s) to rendezvous owners: {:?}",
                    plain.len(),
                    plain
                );
                replaced = Some(next);
            }
        }
        for key in &handed {
            let change = super::handoff::Change::Return;
            let outcome = super::handoff::hand_off_paced(&state.fleet, key, change, false).await;
            if outcome == super::handoff::Outcome::Moved {
                state
                    .fleet
                    .standing()
                    .returns_held()
                    .note_returned(now_ms());
            }
            tracing::info!(shard = %key, ?outcome, "rebalancer: returned a shard to its rendezvous owner");
        }
        replaced
    }

    /// Whether return-home gives `key` back by a handoff: its entry names this instance and the
    /// ring's home is another (F6). A no-op or a void entry is dropped by the plain CAS.
    fn hands_back(&self, key: &str, state: &AppState) -> bool {
        let me = state.config.cli.instance_name.as_str();
        let active = state.ownership.ring_active();
        let named_here = self.entries.get(key).is_some_and(|entry| entry.to == me);
        let home_here =
            !active.is_empty() && active[crate::ownership::ring_pick(key, &active)] == me;
        named_here && !home_here
    }

    /// The lag move's commit: `prefix` moved to `to` ([`Tick::lag_plan`]) by one CAS against
    /// `version`, then mirrored and retired here; whether it moved.
    pub(crate) async fn lag_move(
        self,
        (prefix, to): &(String, String),
        state: &AppState,
        version: Option<UpdateVersion>,
    ) -> bool {
        let change = super::handoff::Change::To(to.clone());
        match super::handoff::hand_off_paced(&state.fleet, prefix, change, true).await {
            super::handoff::Outcome::Moved => {
                tracing::info!("rebalancer: moved shard {prefix} -> {to} giver first");
                true
            }
            super::handoff::Outcome::Evacuate => {
                self.evacuate((prefix.as_str(), to.as_str()), state, version)
                    .await
            }
            outcome => {
                tracing::info!(shard = %prefix, ?outcome, "rebalancer: lag move not made");
                false
            }
        }
    }

    /// The lag move's evacuation of a wedged shard that cannot park or flush within its bound
    /// (F6 D4, H4; edge #266): today's CAS, mirror and retirement; the new owner fences the log.
    async fn evacuate(
        self,
        (prefix, to): (&str, &str),
        state: &AppState,
        version: Option<UpdateVersion>,
    ) -> bool {
        let next = super::count_balance::moved_document(self, prefix, to, now_ms());
        if !replace(state, &next, version).await {
            tracing::info!("rebalancer: overrides CAS lost; retry next tick");
            return false;
        }
        let (_, _, my_lag) = state.fleet_pressure();
        tracing::info!("rebalancer: moving shard {prefix} -> {to} (absorb lag {my_lag}s)");
        super::view::installed(&state.fleet, &state.ownership, Some(&state.registry), &next);
        // A wedged shard stops serving at once: the new owner fences the log on its first routed
        // request.
        state.shards.retire(
            prefix,
            crate::shard_directory::RetirementReason::FleetEviction,
            |_, _| true,
        );
        true
    }
}

/// Whether a home owning `owned` of `leaves` may take `gain` more back: within the fair share
/// over the members of `ring` within `count` (Addendum 41 B item 2). A leaver beyond the count
/// stays in the ring until it releases.
fn within_share(owned: usize, gain: usize, leaves: usize, ring: &[String], count: u64) -> bool {
    return_home_allowed(
        owned,
        gain,
        leaves,
        super::record::sharing(ring, count).len(),
    )
}

/// The leaves of `leaves` that `home` serves over `overrides` and the ring `active`: an entry's
/// holder while it is active, else the ring's pick (`OwnershipService::effective_owner`).
fn owned_by(overrides: &Overrides, active: &[String], leaves: &[String], home: &str) -> usize {
    let owner = |leaf: &String| match overrides.entries.get(leaf) {
        Some(entry) if active.contains(&entry.to) => entry.to.as_str(),
        _ => active[crate::ownership::ring_pick(leaf, active)].as_str(),
    };
    leaves.iter().filter(|leaf| owner(leaf) == home).count()
}

/// Whether return-home may give a shard back to `home`, by the rule every placement uses
/// (`fleet::may_receive`, GATE-DECISION-s22-join-2026-11-20 Addendum 94 §3): a home with a fresh
/// heartbeat (`peer_lag`) when its lag is under the receive line; one without, only when it is
/// this instance (`me`) and its worst shard stall (`my_stall_secs`) is under it. Another member
/// without a fresh heartbeat is never healthy, at any lag.
fn home_healthy(peer_lag: Option<u64>, home: &str, me: &str, my_stall_secs: u64) -> bool {
    let lag = peer_lag.or((home == me).then_some(my_stall_secs));
    lag.is_some_and(super::may_receive)
}

/// Tests: why return-home last held back `prefix` on this instance, if it is held.
#[cfg(test)]
pub(crate) fn return_held(state: &AppState, prefix: &str) -> Option<&'static str> {
    state.fleet.standing().returns_held().reason(prefix)
}

/// CAS-replace the overrides document with `next`; whether it committed.
async fn replace(state: &AppState, next: &Overrides, version: Option<UpdateVersion>) -> bool {
    match serde_json::to_vec(next) {
        Ok(body) => {
            let document = FleetDocument::Overrides;
            state.fleet.replace_document(document, body, version).await
        }
        Err(error) => {
            tracing::warn!(%error, "rebalancer: overrides unserialisable");
            false
        }
    }
}

/// `overrides` with each of `drop_keys` removed and its `rebalance_return` event, within the
/// outbox bound.
pub(super) fn returned(mut overrides: Overrides, drop_keys: &[String], now_ms: i64) -> Overrides {
    for key in drop_keys {
        if overrides.pending_events.len() < MAX_PENDING_EVENTS {
            let id = format!("return/{key}/{}", now_ms / 1000);
            let event = crate::ops::OpsEvent::new("rebalance_return", id).shard(key);
            overrides.pending_events.push(event);
        }
        overrides.entries.remove(key);
    }
    overrides
}

/// C6(c): whether an entry naming `to` is void: the document lists `members` and not `to`, or (an
/// older cell's document, no `members`) `to` is not in the ring `active`.
fn void(members: Option<&[super::Member]>, active: &[String], to: &str) -> bool {
    match members {
        Some(listed) => listed.iter().all(|member| member.name != to),
        None => !active.iter().any(|name| name == to),
    }
}

/// Whether `me` may return a shard to its ring home `home`: another instance, within the count.
fn returnable(home: &str, me: &str, count: u64) -> bool {
    home != me && super::record::within_count(home, count)
}

#[cfg(test)]
mod tests {
    use super::{
        Held, counted_home, held_for, home_healthy, owned_by, returnable, returned, skipped, void,
        within_share,
    };

    /// `prefix`'s place in the return order to `home` with every entry due (`order`).
    fn return_rank(
        doc: &Overrides,
        active: &[String],
        count: u64,
        home: &str,
        prefix: &str,
    ) -> usize {
        let aged = crate::fleet::repository::bearer::Aged::before(1);
        let leaves: Vec<String> = (0..4).map(|n| format!("{n:02b}")).collect();
        let order = super::order::of(doc, active, count, &aged, (home, &leaves));
        super::order::rank(&order, prefix)
    }

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|name| (*name).to_string()).collect()
    }

    fn listing(list: &[&str]) -> Overrides {
        let member = |name: &&str| crate::fleet::Member {
            name: (*name).to_string(),
            boot_id: None,
        };
        let members = Some(list.iter().map(member).collect());
        Overrides {
            members,
            ..Overrides::default()
        }
    }

    /// C6(b)'s no-op is judged over the ring, every ordinal within the count and every listed
    /// member (Addendum 6): `10` is `streams-2`'s over `[1, 2]`, and `streams-3`'s once `streams-3`
    /// is counted, or listed beyond a count of two.
    #[test]
    fn a_no_op_is_judged_over_the_ring_the_ordinals_and_the_listed() {
        let (ring, one) = (names(&["streams-1", "streams-2"]), names(&["streams-1"]));
        let unlisted = Overrides::default();
        let three = listing(&["streams-1", "streams-2", "streams-3"]);
        let two = listing(&["streams-1", "streams-2"]);
        let homes = [
            counted_home(&ring, &unlisted, 2, "10"),
            counted_home(&ring, &unlisted, 3, "10"),
            counted_home(&ring, &three, 2, "10"),
            counted_home(&one, &two, 1, "10"),
        ];
        assert_eq!(homes, ["streams-2", "streams-3", "streams-3", "streams-2"]);
    }

    /// The counted ring is in ordinal order (Addendum 23 §3): `streams-112789` and `streams-349192`
    /// tie on the leaf `0`, and the home is the lower ordinal whatever order the ring and the
    /// listing give them in.
    #[test]
    fn a_counted_home_is_judged_in_ordinal_order_so_a_tie_has_one_home() {
        let (low, high) = ("streams-112789", "streams-349192");
        let homes = [
            counted_home(&names(&[low, high]), &Overrides::default(), 0, "0"),
            counted_home(&names(&[high, low]), &Overrides::default(), 0, "0"),
            counted_home(&names(&[high]), &listing(&[low]), 0, "0"),
        ];
        assert_eq!(homes, [low, low, low]);
    }

    /// A home takes a shard back while its lag is under the receive line (Addendum 94 §3): 48 s
    /// does and 49 s does not, by its fresh beat or, as this instance without one, by its own
    /// worst stall; the fresh beat is the one read when both are known.
    #[test]
    fn a_home_under_the_receive_line_takes_a_shard_back() {
        let cases = [
            (Some(48), "s2", 0),
            (Some(49), "s2", 0),
            (None, "s1", 48),
            (None, "s1", 49),
            (Some(48), "s1", 49),
            (Some(49), "s1", 0),
        ];
        let healthy = cases.map(|(lag, home, stall)| home_healthy(lag, home, "s1", stall));
        assert_eq!(healthy, [true, false, true, false, true, false]);
    }

    /// Another member without a fresh beat is never healthy, at any stall of this instance's.
    #[test]
    fn a_member_with_no_fresh_beat_is_never_healthy() {
        for stall in [0, 1, 44, 48, 49, 60, u64::MAX] {
            assert!(!home_healthy(None, "s2", "s1", stall), "stall {stall}");
        }
    }

    /// A home receives anywhere up its seal's 0-44 s sawtooth and never at the default lag
    /// move's line (`lag > REBALANCE_LAG_SECS`, `fleet::start`): a home handed a shard back is
    /// never one the next tick drains.
    #[test]
    fn a_home_receives_up_its_seals_sawtooth_and_never_at_the_lag_moves_line() {
        let receives = |lag: u64| home_healthy(Some(lag), "s2", "s1", 0);
        assert!((0..=48).all(receives), "the sawtooth and a tick and a beat");
        let threshold = crate::config::FleetConfig::default().rebalance_lag_secs;
        assert!(!(49..=threshold).any(receives));
    }
    use crate::fleet::{OverrideEntry, Overrides};

    #[test]
    fn a_return_drops_its_entries_and_records_each_within_the_outbox_bound() {
        let entry = |to: &str| OverrideEntry {
            to: to.to_owned(),
            ms: 1,
        };
        let mut doc = Overrides::default();
        doc.entries.insert("0".to_owned(), entry("streams-1"));
        doc.entries.insert("1".to_owned(), entry("streams-2"));
        let next = returned(doc.clone(), &["1".to_owned()], 5_000);
        assert_eq!(next.entries.keys().collect::<Vec<_>>(), ["0"]);
        let events: Vec<_> = next
            .pending_events
            .iter()
            .map(|e| e.event_id.clone())
            .collect();
        assert_eq!(events, ["return/1/5"]);
        doc.pending_events = (0..64)
            .map(|n| crate::ops::OpsEvent::new("x", format!("x/{n}")))
            .collect();
        let full = returned(doc, &["0".to_owned()], 5_000);
        assert_eq!((full.entries.len(), full.pending_events.len()), (1, 64));
    }

    /// C6(c): an entry is void when the document lists members and not its target, or, with no
    /// `members` (an older cell's), when its target is not in the ring (#183's survivors in
    /// `Tick::void`: the `!` deleted and the `==` as `!=`).
    #[test]
    fn an_entry_is_void_only_when_its_target_is_neither_listed_nor_ringed() {
        let ring = names(&["streams-1", "streams-2"]);
        let listed = listing(&["streams-1"]);
        let members = listed.members.as_deref();
        let got = [
            void(members, &ring, "streams-1"),
            void(members, &ring, "streams-2"),
            void(None, &ring, "streams-2"),
            void(None, &ring, "streams-3"),
        ];
        assert_eq!(
            got,
            [false, true, false, true],
            "(listed, unlisted, ringed, unringed)"
        );
    }

    /// A shard goes back only to a home that is another instance within the count (#183's
    /// survivor in `Tick::returns`: its first `||` as `&&`).
    #[test]
    fn a_shard_returns_only_to_another_home_within_the_count() {
        let got = [
            returnable("streams-2", "streams-1", 2),
            returnable("streams-1", "streams-1", 2),
            returnable("streams-3", "streams-1", 2),
        ];
        assert_eq!(
            got,
            [true, false, false],
            "(another within, itself, beyond the count)"
        );
    }

    /// Return-home's share divides by the ring's members within the count (Addendum 41 B item 2):
    /// six leaves over `streams-1` and `streams-2` within a count of two give a share of three, so
    /// a home holding two takes one back though `streams-3`, beyond the count, is still in the ring.
    #[test]
    fn return_homes_share_divides_by_the_members_within_the_count() {
        let ring = names(&["streams-1", "streams-2", "streams-3"]);
        assert!(within_share(2, 1, 6, &ring, 2), "a share of three");
        assert!(!within_share(3, 1, 6, &ring, 2), "past the share of three");
        assert!(
            !within_share(2, 1, 6, &ring, 3),
            "within a count of three: two"
        );
        assert!(!within_share(0, 1, 6, &[], 2), "no ring");
    }

    /// A hold is noted only for an entry naming this instance whose ring home is another
    /// (Addendum 77 §1): not for another member's entry, nor for one whose home is this instance.
    #[test]
    fn a_hold_is_noted_only_for_this_instances_entry_with_another_home() {
        let got = [
            held_for("streams-1", "streams-1", "streams-2", Some("home_lag")),
            held_for("streams-1", "streams-2", "streams-3", Some("home_lag")),
            held_for(
                "streams-1",
                "streams-1",
                "streams-1",
                Some("not_returnable"),
            ),
            held_for("streams-1", "streams-1", "streams-2", None),
        ];
        assert_eq!(got, [Some("home_lag"), None, None, None]);
        let skips = [
            skipped((true, true)),
            skipped((true, false)),
            skipped((false, true)),
            skipped((false, false)),
        ];
        assert_eq!(
            skips,
            [Some("skips"), Some("skips"), Some("shield"), None],
            "(skips, shielded)"
        );
    }

    /// `return held` is logged once per change of a shard's reason, never every pass (Addendum 77
    /// §1): a reason repeated logs nothing, a new reason logs, and a hold that ended and came
    /// back logs again; each shard has its own reason.
    #[test]
    fn a_return_hold_is_logged_once_per_change_of_its_reason() {
        let log = crate::sse::test_log::ErrorLog::capture_field("why");
        let held = Held::default();
        for why in [
            Some("home_lag"),
            Some("home_lag"),
            Some("over_share"),
            None,
            Some("over_share"),
        ] {
            held.note("01", "streams-2", why, inputs);
        }
        held.note("10", "streams-2", Some("over_share"), inputs);
        held.note("10", "streams-2", Some("over_share"), inputs);
        // The capture records the field as its Debug form: each reason in quotes.
        assert_eq!(
            log.causes(),
            [
                "\"home_lag\"",
                "\"over_share\"",
                "\"over_share\"",
                "\"over_share\""
            ]
        );
    }

    /// A share's inputs as a test's hold reads them.
    fn inputs() -> super::Inputs {
        super::Inputs {
            share: 2,
            members: vec!["streams-1".to_string(), "streams-2".to_string()],
            leaves: 4,
            holdings: 2,
            reserved: 0,
            entry_age_ms: Some(9_000),
            beats: Vec::new(),
        }
    }

    /// `return held` carries the inputs return-home judged by (Addendum 124), on the line of each
    /// change of reason only.
    #[test]
    fn a_return_hold_names_the_inputs_it_was_judged_by() {
        let log = crate::sse::test_log::ErrorLog::capture_field("inputs");
        let held = Held::default();
        held.note("01", "streams-2", Some("over_share"), inputs);
        held.note("01", "streams-2", Some("over_share"), inputs);
        assert_eq!(
            log.causes(),
            [
                "share=2 members=streams-1,streams-2 leaves=4 holdings=2 reserved=0 entry_age_ms=9000 beats=none"
            ]
        );
    }

    /// The two leaves of `leaves` the ring `active` gives `home`, in leaf order.
    fn won_by(home: &str, active: &[String]) -> Vec<String> {
        let leaves = [
            "00", "01", "10", "11", "000", "001", "010", "011", "100", "101", "110", "111",
        ];
        let mut won: Vec<String> = leaves
            .iter()
            .filter(|leaf| active[crate::ownership::ring_pick(leaf, active)] == home)
            .map(|leaf| (*leaf).to_string())
            .collect();
        won.truncate(2);
        assert_eq!(won.len(), 2, "two leaves the ring gives {home}");
        won
    }

    /// The return order (Addendum 83 §1): the returns to one home are one order over the document
    /// that every giver computes alike, by leaf, so of two leaves two givers hold for a joiner whose
    /// share is one, only the first returns; a held first keeps its place and the second still
    /// waits; a home already at its share takes neither; a void entry or a C6(b) no-op takes no place.
    #[test]
    fn the_returns_to_one_home_are_one_order_every_giver_computes_alike() {
        let active = names(&["streams-1", "streams-2", "streams-3", "streams-4"]);
        let home = "streams-4";
        let [first, second] = <[String; 2]>::try_from(won_by(home, &active)).unwrap();
        let mut doc = listing(&["streams-1", "streams-2", "streams-3", "streams-4"]);
        let entry = |to: &str| crate::fleet::OverrideEntry {
            to: to.to_string(),
            ms: 0,
        };
        doc.entries.insert(second.clone(), entry("streams-3"));
        doc.entries.insert(first.clone(), entry("streams-1"));
        let ranks = [
            return_rank(&doc, &active, 4, home, &first),
            return_rank(&doc, &active, 4, home, &second),
        ];
        assert_eq!(ranks, [0, 1], "by leaf, whichever giver asks");
        let leaves: Vec<String> = (0..4).map(|n| format!("{:02b}", n)).collect();
        let owned = owned_by(&doc, &active, &leaves, home);
        let returns = [0, 1].map(|rank| within_share(owned, rank + 1, 4, &active, 4));
        assert_eq!(
            returns,
            [true, false],
            "four leaves over four members: one returns, one stands"
        );
        doc.entries.insert(first.clone(), entry("streams-4"));
        assert_eq!(
            owned_by(&doc, &active, &leaves, home),
            owned + 1,
            "an entry naming the home is its own"
        );
        assert!(
            !within_share(owned + 1, 1, 4, &active, 4),
            "a home at its share takes none back"
        );
        doc.entries.insert(first, entry("streams-9"));
        assert_eq!(
            return_rank(&doc, &active, 4, home, &second),
            0,
            "a void entry takes no place"
        );
        assert_eq!(
            owned_by(&doc, &active, &leaves, home),
            owned + 1,
            "a void entry's leaf is owned by its ring home"
        );
    }

    #[test]
    fn lag_move_cooldown_holds_respects_fleet_cooldown_and_split_grace_boundaries() {
        let (now, cd) = (200_000, 60_000);
        let holds = |ov, des, split| super::lag_move_cooldown_holds(now, ov, des, cd, split);
        assert!(!holds(None, None, false));
        assert!(holds(Some(now - 59_999), None, false));
        assert!(!holds(Some(now - 60_000), None, false));
        // Waiting split extends hold to cooldown + 30 s grace and also honors desired_computed_ms.
        assert!(holds(Some(now - 89_999), None, true));
        assert!(!holds(Some(now - 90_000), None, true));
        assert!(holds(None, Some(now - 89_999), true));
        assert!(!holds(None, Some(now - 10_000), false));
        let held = super::Held::default();
        assert_eq!(held.last_returned_ms(), None);
        held.note_returned(500);
        assert_eq!(held.last_returned_ms(), Some(500));
    }
}
