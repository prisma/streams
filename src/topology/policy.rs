//! The topology policy (SCALING-DESIGN rev 4 §4.3, S5): when a leaf splits and when two
//! siblings merge, decided over one tick's view of the cell's leaves, on the tick's clock,
//! like `fleet::planning::Demand::plan`. Pure: the policy loop reads the beats, the fleet's
//! desired state and the intent, and acts on the decision.
//!
//! Each tick yields one decision for the instance that runs it. The cell's leaves and their
//! loads are the same on every instance, up to beat timing, so every instance picks the same
//! candidate and only its owner acts; the intent serialises what timing leaves over.
use std::collections::BTreeMap;

/// One axis of a leaf's load. Stored payload backlog is no axis: segment bytes are not load.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Axis {
    Appends,
    /// Resident handles against the shard's `HANDLE_MAX_RESIDENT`.
    Streams,
    /// The committer's serial busy percent.
    Committer,
}

/// A leaf's use of one axis against the axis's measured safe capacity, and the largest share
/// any one stream or queue carries of that use. An axis with no measured capacity is no
/// constraint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Usage {
    pub used: u64,
    pub safe: u64,
    pub top_entity: u64,
}

/// One leaf of the cell's topology as the tick sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Leaf {
    /// The bit-prefix string `registry::shard_for_hash` routes by; its length is its depth.
    pub prefix: String,
    /// When the split that made it published; a cell's first leaves are born with it.
    pub born_ms: i64,
    pub owner: String,
    /// The owner's latest beat carrying this leaf's load; `None` when no beat carried it.
    pub beat_ms: Option<i64>,
    pub load: BTreeMap<Axis, Usage>,
    /// When this member's view first named it the owner of this leaf after another member held it:
    /// a move's arrival here, a return's included, which may leave no override
    /// (GATE-DECISION-s22-join-2026-11-20 Addendum 159 (b)). `None` for a leaf born here, one held
    /// here since the loop's first pass, and another member's.
    pub arrived_ms: Option<i64>,
}

/// An instance's room for shards, from its latest beat.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Instance {
    pub id: String,
    pub resident_shards: u32,
    /// Fresh, not draining, not withdrawn and below its RSS shed line: one that may take a
    /// shard.
    pub accepting: bool,
    /// A member whose latest beat counted a refusal more instances could relieve (`View::congested`
    /// for this member alone): its leaves split first (#261 amendment B7).
    pub shedding: bool,
    /// Its ordinal is within the desired count this instance's last pass read (true before the
    /// first pass). One beyond it is leaving: no planned move names it, as the room move's or a
    /// co-location's target, and it starts no co-location (C11; GATE-DECISION-s22-join-2026-11-20
    /// Addendum 41 B, item 10).
    pub within_count: bool,
}

/// One tick's view of the cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct View {
    pub now_ms: i64,
    /// The instance running the policy.
    pub me: String,
    pub leaves: Vec<Leaf>,
    pub instances: Vec<Instance>,
    /// The fleet's demand for instances past the shards (`planning::Need::split_demand`) on
    /// the latest fold: the fleet axis.
    pub split_demand: u64,
    /// The live instances: beating, not draining, not withdrawn. At `Limits::fleet_max` no
    /// instance can join, so a split never asks for one.
    pub live: u32,
    /// The fleet tick's cached beats are no older than the stale age. Stale, they are stale
    /// beats from every owner: merges are blocked, splits are not.
    pub beats_fresh: bool,
    /// A topology intent is non-terminal.
    pub intent_live: bool,
    /// When the last topology operation ended.
    pub last_op_end_ms: Option<i64>,
    /// The topology's latest version, when it is a split's publish (`fleet::rise::split_published`).
    pub published_split: Option<u64>,
    /// `fleet/desired.json`'s `computed_at_ms`; `None` when the fleet has published none.
    pub desired_computed_ms: Option<i64>,
    /// When the youngest ownership override anywhere on the cell was made.
    pub youngest_override_ms: Option<i64>,
    /// A `503 shard_busy`, a queued-bytes refusal or a shed anywhere on the cell in the window.
    pub congested: bool,
}

/// The policy's thresholds and its per-instance ceiling (rev 4 §4.3's table; Q4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Limits {
    pub split_line_pct: u64,
    /// The split line while the cell has exactly one live member and can grow, on every axis the
    /// line judges ([`SOLO_SPLIT_LINE_PCT`]; the owner's decision of 2026-12-02).
    pub solo_split_line_pct: u64,
    pub split_sustain_ms: i64,
    pub emergency_line_pct: u64,
    pub emergency_sustain_ms: i64,
    pub merge_line_pct: u64,
    pub merge_sustain_ms: i64,
    pub reversal_min_ms: i64,
    pub cooldown_ms: i64,
    pub beat_stale_ms: i64,
    pub override_cooldown_ms: i64,
    pub shards_per_instance_max: u32,
    /// `FLEET_MAX`: the most instances the fleet grows to.
    pub fleet_max: u32,
}

/// The split line of a cell with exactly one live member that can grow (the owner's decision of
/// 2026-12-02, "Yes, 50%", scoped by the lead's ruling to `FLEET_MAX` above one): its burst has no
/// second member to take a leaf until one joins, so its split fires sooner. With two or more
/// members, or at a fleet maximum of one, the line is `Limits::split_line_pct`.
pub(crate) const SOLO_SPLIT_LINE_PCT: u64 = 50;

/// How long a doubling's step waits, once the gates clear, for a peer's leaf the split order puts
/// first (#261 amendment B7): one of the policy loop's periods (`policy_loop::PERIOD`), in which
/// every member's pass falls once. Past it the member splits its own leaf, so no member waits on a
/// peer for longer (B6).
pub(crate) const PEER_FIRST_GRACE_MS: i64 = 10_000;

/// The deepest prefix there is: a 24-bit leaf never splits.
pub(crate) const MAX_DEPTH: usize = 24;
/// The most leaves a cell has: a split that would make more is refused.
pub(crate) const MAX_LEAVES: usize = 64;

/// What made a split ready: the 70% line (or the fleet axis), or the 90% line. Rev 4's other
/// emergency, predicted exhaustion before an instance can join, waits for stage 2's evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SplitKind {
    Normal,
    Emergency,
}

/// Why a tick starts nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Hold {
    Steady,
    PeerActs,
    IntentLive,
    Cooldown,
    FleetSettling,
    OverrideRecent,
    HotEntity,
    MaxDepth,
    TopologyAtMax,
    Congested,
    BeatsStale,
    /// A split of a leaf that arrived here less than a move cooldown ago (Addendum 159 (b)).
    ArrivalCooldown,
    /// A doubling's step that waits one grace for a peer's leaf the order puts first (#261
    /// amendment B7).
    PeerFirst,
    /// A room move that was not made, by how it ended.
    MoveNotStarted,
    MoveKept,
    MoveBackedOff,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    /// Split `prefix`; `doubling` when it is one step of splitting every leaf, and
    /// `fleet_axis` the fleet's demand when that axis made the split ready (0 otherwise).
    Split {
        prefix: String,
        kind: SplitKind,
        doubling: bool,
        fleet_axis: u64,
    },
    /// Merge the leaves `parent + "0"` and `parent + "1"`.
    Merge {
        parent: String,
    },
    /// A split waits for an instance: the actor cannot hold two children beside the parent,
    /// or no other instance can take one.
    AskInstance {
        resident: u32,
        max: u32,
    },
    Hold(Hold),
}

/// A leaf's sustain starts: since when it has been over each split line on fresh beats.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Sustain {
    over: Option<i64>,
    emergency: Option<i64>,
}

/// How a split goes: what made it ready, and whether it is a doubling's step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Plan {
    kind: SplitKind,
    doubling: bool,
    fleet_axis: u64,
}

/// A doubling in progress: how it started, and the leaves it still splits, in order.
#[derive(Debug)]
struct Doubling {
    plan: Plan,
    remaining: Vec<String>,
}

/// What the policy carries between ticks.
#[derive(Debug, Default)]
pub(crate) struct Policy {
    // mt-lint: allow(name-keyed-map): shard prefix (a leaf) -> its split sustain
    leaves: BTreeMap<String, Sustain>,
    /// Since when each sibling pair, by its parent's prefix, has been quiet on fresh beats.
    // mt-lint: allow(name-keyed-map): shard prefix (a sibling pair's parent) -> quiet since
    quiet: BTreeMap<String, i64>,
    /// Since when every fresh fold has shown the fleet's demand past the shards: the cell's
    /// sustain, which no topology operation restarts.
    fleet: Option<i64>,
    doubling: Option<Doubling>,
    /// The last decision's candidate was a split: its hold is a split's (#261 amendment).
    split: bool,
    /// The parent of the last decision's merge candidate when this instance is its partner and
    /// only the gate's `peer_acts` held it (`partner_merge`).
    partner: Option<String>,
    /// The parent of the last decision's merge candidate, whatever held it (`merge_pair`).
    merging: Option<String>,
    /// The leaf whose split the last decision held for its arrival: its line is written once.
    arriving: Option<String>,
    /// The leaf and decision of the last `topology split trigger` line: one per change of either.
    triggered: Option<(String, String)>,
    /// Minority leaves that already completed a solo-line sustain and emitted `AskInstance`.
    solo_latch: latch::SoloLatch,
}

/// What a tick would start, before the gates.
enum Candidate<'a> {
    Split(&'a Leaf, Plan),
    /// The sibling pair under `parent`, acted on by the owner of its `…0` leaf.
    Merge(String, &'a Leaf),
}

impl Policy {
    /// Tests: a policy in the middle of a doubling on the 70% line that still splits `remaining`,
    /// in order, as it would have kept it from its start.
    #[cfg(test)]
    pub(crate) fn doubling(remaining: &[&str]) -> Self {
        let plan = Plan {
            kind: SplitKind::Normal,
            doubling: true,
            fleet_axis: 0,
        };
        let remaining = remaining
            .iter()
            .map(|prefix| (*prefix).to_owned())
            .collect();
        Self {
            doubling: Some(Doubling { plan, remaining }),
            ..Self::default()
        }
    }

    /// The decision for `view`, advancing the sustains to its clock.
    pub(crate) fn decide(&mut self, view: &View, at: &Limits) -> Decision {
        let held_arriving = self.arriving.take();
        self.observe(view, at);
        self.split = false;
        self.partner = None;
        self.merging = None;
        let held = match self.split_candidate(view, at) {
            Some(Ok((split, solo_ready))) => {
                self.split = true;
                let (leaf, plan) = match &split {
                    Candidate::Split(leaf, plan) => (*leaf, Some(*plan)),
                    Candidate::Merge(_, leaf) => (*leaf, None),
                };
                let decision = act(view, at, split);
                if matches!(decision, Decision::AskInstance { .. }) && !solo_ready.is_empty() {
                    self.solo_latch.record(view.now_ms, at, solo_ready);
                }
                self.arriving = arrival_line(&decision, leaf, held_arriving.as_deref());
                if let Some(plan) = plan {
                    self.note_trigger(view, at, (leaf, plan), &decision);
                }
                return decision;
            }
            Some(Err(held)) => held,
            None => Hold::Steady,
        };
        if !view.beats_fresh {
            return Decision::Hold(Hold::BeatsStale);
        }
        match self.merge_candidate(view, at) {
            Some(merge) => {
                self.partner = partner_of(view, at, &merge);
                if let Candidate::Merge(parent, _) = &merge {
                    self.merging = Some(parent.clone());
                }
                act(view, at, merge)
            }
            None => Decision::Hold(held),
        }
    }

    /// The parent of the last decision's merge candidate when this instance holds its `…1`,
    /// another instance its `…0`, and nothing but the gate's `peer_acts` held it: the pair whose
    /// half this instance's pass co-locates (#261 B1 as amended, GATE-DECISION-s22-join-2026-11-20
    /// Addendum 7). `None` for the actor and for any other decision.
    pub(crate) fn partner_merge(&self) -> Option<&str> {
        self.partner.as_deref()
    }

    /// The parent of the last decision's merge candidate, whatever held it: the pair whose halves
    /// this instance shields while it is co-located and merged (GATE-DECISION-s22-join-2026-11-20
    /// Addendum 13 (2)). `None` when the last decision had no merge candidate.
    pub(crate) fn merge_pair(&self) -> Option<&str> {
        self.merging.as_deref()
    }

    /// The `topology split trigger` line of `decision` on `leaf`'s split (Fable, after Addendum 159
    /// (c)): which axis fired, every axis against its line, the sustains' starts, the fleet's count
    /// and what the fleet axis read. Once per change of the leaf or the decision, not every tick.
    fn note_trigger(
        &mut self,
        view: &View,
        at: &Limits,
        split: (&Leaf, Plan),
        decision: &Decision,
    ) {
        let key = (split.0.prefix.clone(), decision.reason());
        if self.triggered.as_ref() == Some(&key) {
            return;
        }
        let sustain = self.leaves.get(&key.0).copied().unwrap_or_default();
        let inputs = trigger_inputs(view, at, split, (sustain, self.fleet));
        let line = format!("{inputs} decision={}", key.1);
        tracing::info!(trigger = %line, "topology split trigger");
        self.triggered = Some(key);
    }

    /// Whether the last decision's candidate was a split, not a merge or none: a hold it ended in
    /// is a ready split's, which the loop tells the fleet about when it is the fleet's own settle.
    pub(crate) fn decided_split(&self) -> bool {
        self.split
    }

    /// Advances every sustain to `view`'s clock and forgets leaves and pairs that are gone.
    fn observe(&mut self, view: &View, at: &Limits) {
        let now = view.now_ms;
        let present = |prefix: &str| view.leaves.iter().any(|leaf| leaf.prefix == prefix);
        self.leaves.retain(|prefix, _| present(prefix));
        for leaf in &view.leaves {
            let fresh = fresh(view, at, leaf);
            let sustain = self.leaves.entry(leaf.prefix.clone()).or_default();
            sustain.over = since(
                sustain.over,
                fresh && over(&leaf.load, split_line(view, at)),
                now,
            );
            sustain.emergency = since(
                sustain.emergency,
                fresh && over(&leaf.load, at.emergency_line_pct),
                now,
            );
        }
        self.fleet = since(self.fleet, view.beats_fresh && view.split_demand > 0, now);
        let pairs = pairs(&view.leaves);
        self.quiet
            .retain(|parent, _| pairs.iter().any(|(p, _, _)| p == parent));
        for (parent, zero, one) in pairs {
            let quiet = view.beats_fresh
                && fresh(view, at, zero)
                && fresh(view, at, one)
                && quiet(&zero.load, &one.load, at.merge_line_pct);
            match (quiet, self.quiet.get(&parent)) {
                (true, None) => {
                    self.quiet.insert(parent, now);
                }
                (false, _) => {
                    self.quiet.remove(&parent);
                }
                (true, Some(_)) => {}
            }
        }
        self.solo_latch.prune(view, at);
        if let Some(doubling) = &mut self.doubling {
            let gone: Vec<String> = doubling
                .remaining
                .iter()
                .filter(|p| !present(p))
                .cloned()
                .collect();
            doubling.remaining.retain(|prefix| present(prefix));
            if !gone.is_empty() {
                let line = format!("gone prefixes={gone:?} remaining={:?}", doubling.remaining);
                tracing::info!(doubling = %line, "topology doubling");
            }
        }
    }

    /// The leaf to split, or why a leaf ready to split does not. A doubling in progress goes
    /// on with this member's own next leaf (`doubling_step`); half or more of the leaves ready
    /// starts one; otherwise the first ready leaf in the split order (`sooner`) splits.
    /// A leaf is ready on its own line's sustain, or as one of the fleet axis's `d` busiest.
    fn split_candidate<'a>(
        &mut self,
        view: &'a View,
        at: &Limits,
    ) -> Option<Result<(Candidate<'a>, latch::LatchedLeaves), Hold>> {
        if let Some(doubling) = &mut self.doubling {
            doubling
                .remaining
                .retain(|prefix| !held_at_max(view, at, prefix));
        }
        if let Some(step) = self.doubling_step(view, at) {
            return Some(step.map(|c| (c, Vec::new())));
        }
        let d = if elapsed(self.fleet, at.split_sustain_ms, view.now_ms) {
            view.split_demand
        } else {
            0
        };
        let marked = busiest(&view.leaves, d);
        let mut held = None;
        let mut ready: Vec<(&Leaf, bool)> = Vec::new();
        for leaf in &view.leaves {
            let sustain = self.leaves.get(&leaf.prefix).copied().unwrap_or_default();
            let emergency = elapsed(sustain.emergency, at.emergency_sustain_ms, view.now_ms);
            let normal = elapsed(sustain.over, at.split_sustain_ms, view.now_ms)
                || marked.contains(&leaf.prefix.as_str())
                || self.solo_latch.contains(&leaf.prefix);
            if !emergency && !normal {
                continue;
            }
            if hot(&leaf.load) {
                held = Some(Hold::HotEntity);
            } else if leaf.prefix.len() >= MAX_DEPTH {
                held = Some(Hold::MaxDepth);
            } else {
                ready.push((leaf, emergency));
            }
        }
        ready.sort_by(|&(a, _), &(b, _)| sooner(view, a, b));
        let Some(&(first, emergency)) = ready.first() else {
            return held.map(Err);
        };
        let kind = if emergency {
            SplitKind::Emergency
        } else {
            SplitKind::Normal
        };
        if ready.len() * 2 >= view.leaves.len() {
            let plan = Plan {
                kind,
                doubling: true,
                fleet_axis: d,
            };
            if let Some(step) = self.start_doubling(view, at, plan) {
                return Some(step.map(|c| (c, Vec::new())));
            }
        }
        let solo_ready = if view.live == 1 && at.fleet_max > 1 {
            ready
                .iter()
                .map(|(leaf, _)| (leaf.prefix.clone(), leaf.born_ms))
                .collect()
        } else {
            Vec::new()
        };
        let fleet_axis = if marked.contains(&first.prefix.as_str()) {
            d
        } else {
            0
        };
        Some(Ok((
            Candidate::Split(
                first,
                Plan {
                    kind,
                    doubling: false,
                    fleet_axis,
                },
            ),
            solo_ready,
        )))
    }

    /// Starts a doubling of every leaf, deepest first, and gives its first step on this member. A
    /// doubling of none of this member's own leaves is not started (the lead's ruling L1): the
    /// ordinary path decides, as it does once a doubling ends.
    fn start_doubling<'a>(
        &mut self,
        view: &'a View,
        at: &Limits,
        plan: Plan,
    ) -> Option<Result<Candidate<'a>, Hold>> {
        let mut remaining = deepest_first(&view.leaves);
        remaining.retain(|prefix| !held_at_max(view, at, prefix));
        let own = owned(view, &remaining);
        if own.is_empty() {
            return None;
        }
        let line = format!("start remaining={remaining:?} own={own:?}");
        tracing::info!(doubling = %line, "topology doubling");
        self.doubling = Some(Doubling { plan, remaining });
        self.doubling_step(view, at)
    }

    /// The doubling's next step on this member: the first leaf of its `remaining` that this member
    /// owns in the split order (`sooner`; #261 amendment B7). When it owns none of them its doubling
    /// ends and the pass goes on to the ordinary split path: a member never waits on another
    /// member's doubling step past one grace (the lead's ruling L1 on
    /// GATE-DECISION-s22-join-2026-11-20, #261 amendment B6). Each member's `remaining` is its own
    /// snapshot from when it started, so heads that were each other's leaves held every member at
    /// `peer_acts`. A peer's leaf in `remaining` that the order puts first holds the step
    /// `peer_first` while the gates have been clear for less than [`PEER_FIRST_GRACE_MS`]
    /// (`peer_first`, the function). One operation at a time is still the live intent's, the
    /// cooldowns' and the override gate's.
    fn doubling_step<'a>(
        &mut self,
        view: &'a View,
        at: &Limits,
    ) -> Option<Result<Candidate<'a>, Hold>> {
        let doubling = self.doubling.as_ref()?;
        let plan = doubling.plan;
        let leaves: Vec<&Leaf> = doubling
            .remaining
            .iter()
            .filter_map(|prefix| view.leaves.iter().find(|leaf| leaf.prefix == *prefix))
            .collect();
        let first = |own: bool| {
            let whose = leaves.iter().filter(|leaf| (leaf.owner == view.me) == own);
            whose.min_by(|a, b| sooner(view, a, b)).copied()
        };
        let Some(own) = first(true) else {
            let why = if doubling.remaining.is_empty() {
                "done"
            } else {
                "no_own_leaf"
            };
            let line = format!("end why={why} remaining={:?}", doubling.remaining);
            tracing::info!(doubling = %line, "topology doubling");
            self.doubling = None;
            return None;
        };
        let before = first(false).is_some_and(|peer| sooner(view, peer, own).is_lt());
        if before && peer_first(view, at, own) {
            return Some(Err(Hold::PeerFirst));
        }
        Some(Ok(Candidate::Split(own, plan)))
    }

    /// The deepest sibling pair quiet for the full sustain whose leaves are both past the
    /// split-reversal age.
    fn merge_candidate<'a>(&self, view: &'a View, at: &Limits) -> Option<Candidate<'a>> {
        let old = |leaf: &Leaf| view.now_ms - leaf.born_ms >= at.reversal_min_ms;
        pairs(&view.leaves)
            .into_iter()
            .filter(|(parent, zero, one)| {
                elapsed(
                    self.quiet.get(parent).copied(),
                    at.merge_sustain_ms,
                    view.now_ms,
                ) && old(zero)
                    && old(one)
            })
            .min_by(|(a, _, _), (b, _, _)| b.len().cmp(&a.len()).then(a.cmp(b)))
            .map(|(parent, zero, _)| Candidate::Merge(parent, zero))
    }
}

/// The decision for a candidate: the gates, then a split's reservation or a merge's guard.
fn act(view: &View, at: &Limits, candidate: Candidate<'_>) -> Decision {
    let actor = match &candidate {
        Candidate::Split(leaf, _) | Candidate::Merge(_, leaf) => leaf,
    };
    let split = matches!(candidate, Candidate::Split(..));
    if let Some(held) = gate(view, at, actor, split) {
        return Decision::Hold(held);
    }
    match candidate {
        Candidate::Split(leaf, _) if arriving(view, at, leaf) => {
            Decision::Hold(Hold::ArrivalCooldown)
        }
        Candidate::Split(leaf, plan) => reserve(view, at).unwrap_or_else(|| Decision::Split {
            prefix: leaf.prefix.clone(),
            kind: plan.kind,
            doubling: plan.doubling,
            fleet_axis: plan.fleet_axis,
        }),
        Candidate::Merge(_, _) if view.congested => Decision::Hold(Hold::Congested),
        Candidate::Merge(parent, _) => Decision::Merge { parent },
    }
}

/// The parent of `candidate`, a merge, when `view.me` holds its `…1` and another instance its
/// `…0`, and the gate holds it for that alone: the same gate run for the partner's own half, and
/// no congestion (see `Policy::partner_merge`).
fn partner_of(view: &View, at: &Limits, candidate: &Candidate<'_>) -> Option<String> {
    let Candidate::Merge(parent, zero) = candidate else {
        return None;
    };
    let one = format!("{parent}1");
    let held = view
        .leaves
        .iter()
        .find(|leaf| leaf.prefix == one && leaf.owner == view.me)?;
    let free = zero.owner != view.me && !view.congested && gate(view, at, held, false).is_none();
    free.then(|| parent.clone())
}

/// Why `actor`'s operation, a split when `split`, may not start this tick (S4 §10.1 rule 1, rev
/// 4's serialisation). A split in its scale-out's own rise, the latest version a split's publish
/// and the split demand above 0, is not held for the fleet's settle or a young override (rule 1 as
/// amended by the lead's ruling L14 fix 2'): the split route judges the rise in full
/// (`fleet::rise::own_rise`) and refuses any other `fleet`, which the loop holds as
/// `fleet_settling`.
fn gate(view: &View, at: &Limits, actor: &Leaf, split: bool) -> Option<Hold> {
    let recent =
        |at_ms: Option<i64>, window_ms: i64| at_ms.is_some_and(|t| view.now_ms - t < window_ms);
    let rise = split && view.published_split.is_some() && view.split_demand > 0;
    if actor.owner != view.me {
        Some(Hold::PeerActs)
    } else if view.intent_live {
        Some(Hold::IntentLive)
    } else if recent(view.last_op_end_ms, at.cooldown_ms) {
        Some(Hold::Cooldown)
    } else if !rise && recent(view.desired_computed_ms, at.cooldown_ms) {
        Some(Hold::FleetSettling)
    } else if !rise && recent(view.youngest_override_ms, at.override_cooldown_ms) {
        Some(Hold::OverrideRecent)
    } else {
        None
    }
}

/// The leaf whose split `decision` holds for its arrival: its `split held` line is written when the
/// last decision did not hold it so (`was`), once while the hold lasts.
fn arrival_line(decision: &Decision, leaf: &Leaf, was: Option<&str>) -> Option<String> {
    if *decision != Decision::Hold(Hold::ArrivalCooldown) {
        return None;
    }
    if was != Some(leaf.prefix.as_str()) {
        tracing::info!(
            prefix = %leaf.prefix,
            arrived_ms = leaf.arrived_ms,
            why = "arrival_cooldown",
            "split held"
        );
    }
    Some(leaf.prefix.clone())
}

/// The inputs of a split's trigger line: the leaf, the kind, the axis that fired (one over the
/// kind's line, or `fleet` when the fleet axis marked it), each axis's use against its capacity,
/// both lines and sustains with when each sustain started, the live instances, the fleet's
/// demand past the shards and what the plan took of it, and since when that demand has held.
fn trigger_inputs(
    view: &View,
    at: &Limits,
    (leaf, plan): (&Leaf, Plan),
    (sustain, fleet_since): (Sustain, Option<i64>),
) -> String {
    let line_pct = match plan.kind {
        SplitKind::Normal => split_line(view, at),
        SplitKind::Emergency => at.emergency_line_pct,
    };
    let fired = if plan.fleet_axis > 0 {
        Some("fleet")
    } else {
        let fired = leaf.load.iter().find(|(_, u)| over_one(u, line_pct));
        fired.map(|(axis, _)| axis_name(*axis))
    };
    let axes: Vec<String> = leaf
        .load
        .iter()
        .map(|(axis, u)| format!("{}={}/{}", axis_name(*axis), u.used, u.safe))
        .collect();
    let ms = |at: Option<i64>| at.map_or_else(|| "none".to_owned(), |t| t.to_string());
    let prefix = if leaf.prefix.is_empty() {
        "root"
    } else {
        &leaf.prefix
    };
    format!(
        "prefix={prefix} kind={:?} fired={} {} split_line_pct={} emergency_line_pct={} \
         over_since_ms={} emergency_since_ms={} split_sustain_ms={} emergency_sustain_ms={} \
         live={} split_demand={} fleet_axis={} fleet_since_ms={}",
        plan.kind,
        fired.unwrap_or("none"),
        axes.join(" "),
        split_line(view, at),
        at.emergency_line_pct,
        ms(sustain.over),
        ms(sustain.emergency),
        at.split_sustain_ms,
        at.emergency_sustain_ms,
        view.live,
        view.split_demand,
        plan.fleet_axis,
        ms(fleet_since),
    )
}

/// The split line `view`'s cell is judged by: [`Limits::solo_split_line_pct`] while it has exactly
/// one live member and can grow (`FLEET_MAX` above one; the lead's ruling of 2026-12-02: a cell
/// capped at one member cannot get a second one, and there the lower line would only add splits on
/// the same instance), else [`Limits::split_line_pct`]. The emergency line is the same for both.
fn split_line(view: &View, at: &Limits) -> u64 {
    if view.live == 1 && at.fleet_max > 1 {
        at.solo_split_line_pct
    } else {
        at.split_line_pct
    }
}

/// An axis's name on a line.
fn axis_name(axis: Axis) -> &'static str {
    match axis {
        Axis::Appends => "appends",
        Axis::Streams => "streams",
        Axis::Committer => "committer",
    }
}

/// Whether `leaf` arrived here less than a move cooldown ago: a split does not start on it
/// (Addendum 159 (b), the split's side of Addendum 148 §3; S4 §10.1 rule 1 for a move that left no
/// override). A merge is not held by it: its co-location's arrival is the merge's own.
fn arriving(view: &View, at: &Limits, leaf: &Leaf) -> bool {
    leaf.arrived_ms
        .is_some_and(|ms| view.now_ms - ms < at.override_cooldown_ms)
}

/// Reserve, then split: what holds a split this instance would start. It needs the leaf
/// count's headroom, room for two children beside the parent here, and another instance with
/// room for one; short of room it asks for an instance. At `FLEET_MAX` it never asks: with room
/// here it splits without a destination, and without it holds at the topology's maximum. The
/// transition's memory is S4's split entry's own check, whose `instance_full` the loop answers the
/// same way. Without room here, but with another instance that has room for the shard and its two
/// children (`room_for_split`), the split goes ahead to S4, whose `instance_full` the loop answers by
/// moving the shard there (`policy_loop::room`, GATE-DECISION-f2-convergence-2026-11-17): it asks
/// for an instance only when no member has room.
fn reserve(view: &View, at: &Limits) -> Option<Decision> {
    if view.leaves.len() >= MAX_LEAVES {
        return Some(Decision::Hold(Hold::TopologyAtMax));
    }
    let max = at.shards_per_instance_max;
    let me = view
        .instances
        .iter()
        .find(|instance| instance.id == view.me);
    let resident = me.map_or(0, |instance| instance.resident_shards);
    let here = me.is_some() && room(resident, max);
    let there = view.instances.iter().any(|instance| {
        instance.id != view.me && instance.accepting && instance.resident_shards < max
    });
    match (here, there, at_fleet_max(view, at)) {
        (true, true, _) | (true, false, true) => None,
        (false, _, _) if room_for_split(view, max, &view.me).is_some() => None,
        (false, _, true) => Some(Decision::Hold(Hold::TopologyAtMax)),
        _ => Some(Decision::AskInstance { resident, max }),
    }
}

/// What an instance takes when a split's shard moves to it: the shard, then its two children
/// beside it until the publish.
const MOVED_SPLIT_TAKES: u32 = 3;

/// The instance the shard of a split this instance `me` has no room for goes to: an accepting
/// instance within the count other than `me` whose resident shards plus the shard and its two children fit under
/// `max`, fewest shards first, then by name; none when no instance has room.
pub(crate) fn room_for_split(view: &View, max: u32, me: &str) -> Option<String> {
    let mut candidates: Vec<&Instance> = view
        .instances
        .iter()
        .filter(|i| i.accepting && i.within_count && i.id != me)
        .filter(|i| i.resident_shards.saturating_add(MOVED_SPLIT_TAKES) <= max)
        .collect();
    candidates.sort_by_key(|i| (i.resident_shards, i.id.clone()));
    candidates.first().map(|i| i.id.clone())
}

/// Whether an instance holding `resident` shards has room for a split's two children beside the
/// parent under the ceiling `max`.
fn room(resident: u32, max: u32) -> bool {
    u64::from(resident) + 2 <= u64::from(max)
}

/// Whether the fleet is at `FLEET_MAX`: no instance can join, so a split never asks for one; it
/// goes ahead on its actor with room, or holds at the topology's maximum (EDGE-261-RATIFICATION §3).
fn at_fleet_max(view: &View, at: &Limits) -> bool {
    view.live >= at.fleet_max
}

/// Whether `prefix`'s split would hold `topology_at_max` for good: the fleet at its maximum and
/// the leaf's owner without room. A doubling passes over such a leaf.
fn held_at_max(view: &View, at: &Limits, prefix: &str) -> bool {
    let owner = view
        .leaves
        .iter()
        .find(|leaf| leaf.prefix == prefix)
        .map(|leaf| &leaf.owner);
    let resident = view
        .instances
        .iter()
        .find(|instance| Some(&instance.id) == owner)
        .map_or(0, |instance| instance.resident_shards);
    at_fleet_max(view, at) && !room(resident, at.shards_per_instance_max)
}

/// Whether `leaf`'s load comes from a beat no older than the stale age.
fn fresh(view: &View, at: &Limits, leaf: &Leaf) -> bool {
    leaf.beat_ms
        .is_some_and(|beat| view.now_ms - beat <= at.beat_stale_ms)
}

/// A sustain start: kept while `holds`, started now when it begins, cleared when it ends.
fn since(start: Option<i64>, holds: bool, now: i64) -> Option<i64> {
    holds.then(|| start.unwrap_or(now))
}

fn elapsed(start: Option<i64>, sustain_ms: i64, now: i64) -> bool {
    start.is_some_and(|t| now - t >= sustain_ms)
}

/// Whether any measured axis is at `pct` or more of its safe capacity.
fn over(load: &BTreeMap<Axis, Usage>, pct: u64) -> bool {
    load.values().any(|u| over_one(u, pct))
}

/// Whether one measured axis is at `pct` or more of its safe capacity.
fn over_one(u: &Usage, pct: u64) -> bool {
    u.safe > 0 && u128::from(u.used) * 100 >= u128::from(pct) * u128::from(u.safe)
}

/// The binding axis: the measured one most used against its capacity.
fn binding(load: &BTreeMap<Axis, Usage>) -> Option<&Usage> {
    load.values().filter(|u| u.safe > 0).max_by(|a, b| {
        (u128::from(a.used) * u128::from(b.safe)).cmp(&(u128::from(b.used) * u128::from(a.safe)))
    })
}

/// Whether one entity carries half or more of the binding axis.
fn hot(load: &BTreeMap<Axis, Usage>) -> bool {
    binding(load).is_some_and(|u| u.used > 0 && u128::from(u.top_entity) * 2 >= u128::from(u.used))
}

/// `a` against `b` by readiness: the more used on its binding axis first, then the deeper,
/// then by prefix.
fn readiest(a: &Leaf, b: &Leaf) -> std::cmp::Ordering {
    let fraction = |leaf: &Leaf| {
        binding(&leaf.load).map_or((0, 1), |u| (u128::from(u.used), u128::from(u.safe)))
    };
    let ((ua, sa), (ub, sb)) = (fraction(a), fraction(b));
    (ua * sb)
        .cmp(&(ub * sa))
        .then(a.prefix.len().cmp(&b.prefix.len()))
        .then(b.prefix.cmp(&a.prefix))
}

/// `a` against `b` by the order a split is granted in (the lead's ruling L14 fix 1, #261
/// amendment B7): a leaf on a shedding member first, then the larger keyspace share (the shorter
/// prefix), then the readier (`readiest`).
fn sooner(view: &View, a: &Leaf, b: &Leaf) -> std::cmp::Ordering {
    let shedding = |leaf: &Leaf| {
        let owner = view.instances.iter().find(|i| i.id == leaf.owner);
        owner.is_some_and(|i| i.shedding)
    };
    shedding(b)
        .cmp(&shedding(a))
        .then(a.prefix.len().cmp(&b.prefix.len()))
        .then(readiest(b, a))
}

/// Whether `own`'s doubling step waits for a peer's leaf the order puts first: no gate holds it,
/// and the gates cleared less than [`PEER_FIRST_GRACE_MS`] ago (the latest of the last
/// operation's end, the desired count's publish and the youngest override, each plus its
/// cooldown).
fn peer_first(view: &View, at: &Limits, own: &Leaf) -> bool {
    let cleared = [
        view.last_op_end_ms.map(|t| t + at.cooldown_ms),
        view.desired_computed_ms.map(|t| t + at.cooldown_ms),
        view.youngest_override_ms
            .map(|t| t + at.override_cooldown_ms),
    ];
    let cleared = cleared.into_iter().flatten().max();
    gate(view, at, own, true).is_none()
        && cleared.is_some_and(|t| view.now_ms - t < PEER_FIRST_GRACE_MS)
}

/// The prefixes of the `d` busiest leaves: the fleet axis's share of the split line.
fn busiest(leaves: &[Leaf], d: u64) -> Vec<&str> {
    let mut by_readiness: Vec<&Leaf> = leaves.iter().collect();
    by_readiness.sort_by(|a, b| readiest(b, a));
    let d = usize::try_from(d).unwrap_or(usize::MAX);
    by_readiness
        .into_iter()
        .take(d)
        .map(|leaf| leaf.prefix.as_str())
        .collect()
}

/// Whether two siblings combined use less than `pct` of one leaf's safe capacity on every
/// axis either measures (the smaller capacity when both do).
fn quiet(a: &BTreeMap<Axis, Usage>, b: &BTreeMap<Axis, Usage>, pct: u64) -> bool {
    a.keys().chain(b.keys()).all(|axis| {
        let (ua, ub) = (a.get(axis), b.get(axis));
        let used = ua.map_or(0, |u| u128::from(u.used)) + ub.map_or(0, |u| u128::from(u.used));
        let safe = [ua, ub]
            .into_iter()
            .flatten()
            .map(|u| u.safe)
            .filter(|&s| s > 0)
            .min();
        safe.is_none_or(|safe| used * 100 < u128::from(pct) * u128::from(safe))
    })
}

/// The sibling leaf pairs, each by its parent's prefix.
fn pairs(leaves: &[Leaf]) -> Vec<(String, &Leaf, &Leaf)> {
    leaves
        .iter()
        .filter_map(|zero| {
            let parent = zero.prefix.strip_suffix('0')?;
            let sibling = format!("{parent}1");
            let one = leaves.iter().find(|leaf| leaf.prefix == sibling)?;
            Some((parent.to_owned(), zero, one))
        })
        .collect()
}

/// The prefixes of the leaves a doubling splits, deepest first, then in prefix order.
/// The prefixes of `remaining` whose leaf `view.me` owns, in `remaining`'s order.
fn owned(view: &View, remaining: &[String]) -> Vec<String> {
    let mine = |prefix: &&String| {
        view.leaves
            .iter()
            .any(|leaf| leaf.prefix == **prefix && leaf.owner == view.me)
    };
    remaining.iter().filter(mine).cloned().collect()
}

fn deepest_first(leaves: &[Leaf]) -> Vec<String> {
    let mut prefixes: Vec<String> = leaves
        .iter()
        .filter(|leaf| leaf.prefix.len() < MAX_DEPTH)
        .map(|leaf| leaf.prefix.clone())
        .collect();
    prefixes.sort_by(|a, b| b.len().cmp(&a.len()).then(a.cmp(b)));
    prefixes
}

mod latch;
mod reason;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod merge_tests;

#[cfg(test)]
mod room_tests;

#[cfg(test)]
mod arrival_tests;

#[cfg(test)]
mod trigger_tests;

#[cfg(test)]
mod doubling_tests;

#[cfg(test)]
mod solo_tests;

#[cfg(test)]
mod sawtooth_tests;

#[cfg(test)]
mod rank_tests;

#[cfg(test)]
mod rise_tests;
