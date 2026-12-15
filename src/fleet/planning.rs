//! Pure fleet-view preparation. Required authority reads must all succeed
//! before the controller publishes the resulting ring and override snapshot.
use std::collections::HashMap;
use std::time::Duration;

/// The fleet tick's pacing (`fleet::start`): the sleep between passes, and
/// the deadline that abandons a pass whose store operations have not
/// finished (each bounded on its own, `repository::DOCUMENT_DEADLINE`).
const TICK_PERIOD_MS: u64 = 2_000;
const PASS_DEADLINE_MS: u64 = 45_000;
pub(super) const TICK_PERIOD: Duration = Duration::from_millis(TICK_PERIOD_MS);
pub(super) const PASS_DEADLINE: Duration = Duration::from_millis(PASS_DEADLINE_MS);

/// A peer keeps its place in the ring while its heartbeat is younger than
/// this on the reader's clock: fifteen beats of its own publisher
/// (`fleet::heartbeat`). This is process liveness only.
pub(super) const RING_LIVENESS_MS: i64 = 30_000;

/// A candidate's controller must have completed a pass (published its
/// ownership view from a complete authority read) within this long of its
/// latest heartbeat. Derived from the budgets a pass may use, never tuned:
/// a pass publishes after its reads and may spend the rest of its deadline
/// on its moves, so two consecutive publications can lie two deadlines and
/// a period apart; one pass abandoned at its deadline (the next retries its
/// reads) adds a period and a deadline. The age is the publisher's own
/// monotonic measure, so neither host skew nor a stepped wall clock moves
/// the judgement.
pub(super) const PROGRESS_DEADLINE_MS: u64 = 3 * PASS_DEADLINE_MS + 2 * TICK_PERIOD_MS;

/// What the ring planner reads from one published heartbeat: separate
/// facts, never inferred from traffic (an idle instance keeps its place).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Candidacy {
    /// The heartbeat's age on the reader's clock: is the process alive.
    age_ms: i64,
    /// How long before that heartbeat the publisher's fleet tick last
    /// completed a pass: is its controller progressing.
    progress_age_ms: u64,
    /// Whether it withdrew from new ownership, instance-wide.
    withdrawn: bool,
    /// Whether it is handing its ownership off in a planned drain.
    draining: bool,
    /// The shards it holds in reserve for its own live split (S4-DESIGN §4.4).
    reserved_shards: u32,
    /// The incarnation it is a beat of (§22 R1: evidence counts only against that boot id).
    boot: u64,
    /// The beat's own time, which a newer beat of the boot advances (Addendum 46's guard).
    ts_ms: i64,
    /// Whether this member currently reports a ready split waiting on `fleet_settling`.
    split_waiting: bool,
}

impl super::Heartbeat {
    /// This heartbeat as the ring planner judges it at `now_ms`. A version
    /// that publishes no progress stamped its heartbeat inside its tick, so
    /// there the stamp itself is the progress.
    pub(super) fn candidacy(&self, now_ms: i64) -> Candidacy {
        Candidacy {
            age_ms: now_ms - self.ts_ms,
            progress_age_ms: self.progress_age_ms.unwrap_or(0),
            withdrawn: self.withdrawn.is_some(),
            draining: self.draining,
            reserved_shards: self.reserved_shards,
            boot: super::record::boot_of(&self.boot_id),
            ts_ms: self.ts_ms,
            split_waiting: self.split_refused.as_deref()
                == Some(crate::topology::policy_loop::FLEET_SETTLING),
        }
    }
}

impl Candidacy {
    /// The incarnation this is a beat of, and whether it qualifies the instance for the ring.
    pub(super) fn judged(&self, is_self: bool) -> (u64, bool) {
        (self.boot, member(is_self, Some(self)))
    }

    /// The heartbeat's age on the reader's clock when it was read.
    pub(super) fn age_ms(&self) -> i64 {
        self.age_ms
    }

    /// The shards it holds in reserve for its own live split, which the rebalancers count as held.
    pub(super) fn reserved_shards(&self) -> u32 {
        self.reserved_shards
    }

    /// Whether a peer with this candidacy is a ring member: one that can
    /// take ownership over.
    pub(super) fn takes_ownership(&self) -> bool {
        member(false, Some(self))
    }

    /// Whether this heartbeat is live on the reader's clock.
    pub(super) fn live(&self) -> bool {
        self.age_ms < RING_LIVENESS_MS
    }

    /// Whether a peer's views keep being published: its heartbeat is live
    /// and its controller progresses. A drain waits for every such peer to
    /// read it, whatever the peer's own standing.
    pub(super) fn publishes_views(&self) -> bool {
        self.live() && self.progress_age_ms < PROGRESS_DEADLINE_MS
    }

    /// Whether this fresh, non-draining member reports a ready split held `fleet_settling`.
    pub(super) fn split_waiting(&self) -> bool {
        self.live() && !self.draining && self.split_waiting
    }
}

/// Whether a ring of `count` keeps a member other than `instance`: another
/// of the first `count` ordinals takes ownership. Without one, every ring
/// falls back to the ordinal set, which holds `instance` again, so its
/// ownership cannot be handed off.
// mt-lint: allow(name-keyed-map): fleet instance -> its published candidacy
pub(super) fn another_member(
    count: u64,
    instance: &str,
    candidacies: &HashMap<String, Candidacy>,
) -> bool {
    (1..=count.max(1))
        .map(|index| format!("streams-{index}"))
        .any(|name| {
            name != instance
                && candidacies
                    .get(&name)
                    .is_some_and(Candidacy::takes_ownership)
        })
}

/// The pass's candidates (§22 C3): every instance that has neither withdrawn nor begun a planned
/// drain, whose controller published a completed pass within the progress deadline of its latest
/// heartbeat and, for a peer, whose heartbeat is still live, with the `count` read; no ordinal
/// filter. This instance is running (its own tick is asking), so its liveness is not judged, and
/// it is kept when the listing missed its heartbeat. The ring is made from them and the overrides
/// document (`record::Candidates::ring`); today's rule, the first `count` ordinals among them or
/// all of them unfiltered, is `record::Candidates::today`. Each held beat is kept with its boot id
/// and its judgement, the evidence a listed member leaves a ring on (§22 R1).
// mt-lint: allow(name-keyed-map): fleet instance -> its published candidacy
pub(super) fn active_members(
    count: u64,
    instance: &str,
    candidacies: &HashMap<String, Candidacy>,
) -> super::record::Candidates {
    let held = candidacies
        .iter()
        .map(|(name, candidacy)| (name.clone(), candidacy.judged(name.as_str() == instance)));
    let stated = |c: &Candidacy| c.withdrawn || c.draining;
    let beats = candidacies
        .iter()
        .map(|(name, c)| (name.clone(), (c.ts_ms, stated(c), c.draining)));
    super::record::Candidates::held(count, instance, held.collect()).with_beats(beats.collect())
}

/// One candidate's ring membership (see `active_members`).
fn member(is_self: bool, candidacy: Option<&Candidacy>) -> bool {
    match candidacy {
        Some(candidacy) => {
            (is_self || candidacy.age_ms < RING_LIVENESS_MS)
                && candidacy.progress_age_ms < PROGRESS_DEADLINE_MS
                && !candidacy.withdrawn
                && !candidacy.draining
        }
        None => is_self,
    }
}

/// The published URL map's entries whose values are bare trusted origins;
/// every other entry is logged and dropped.
// mt-lint: allow(name-keyed-map): fleet instance -> validated peer base URL
pub(super) fn trusted_urls(
    map: HashMap<String, String>,
    policy: &crate::config::FleetConfig,
) -> HashMap<String, String> {
    map.into_iter()
        .filter(|(instance, url)| {
            let valid = super::valid_peer_url(url, policy);
            if !valid {
                tracing::warn!(%instance,"rejecting malformed peer URL from urls.json");
            }
            valid
        })
        .collect()
}

/// A member whose beats report refusals this many beats in a row counts as
/// hot (item 6, #149): the tiny-stream ramp refused reads and new projects
/// for minutes while every instance's CPU stayed under the cpu-hot line.
pub(super) const REFUSAL_BEATS_HOT: u32 = 3;
/// A member whose RSS is at this share of its shed line counts as hot (the
/// lead's ruling, 2026-11-03): an RSS sum would count every instance's idle
/// floor, so RSS is a per-member signal, like CPU.
pub(super) const RSS_HOT_SHARE: f64 = 0.8;

/// What the desired count is planned from: the tick's fold of its fresh,
/// non-draining peers' beats, the routers' edge latency, and the topology.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Loads {
    pub(super) cores_used: f64,
    /// The cores of the members doing real work (≥ 5 rps): what the split demand's utilization
    /// reads (#243 as amended), so CPU no request explains asks for no split.
    pub(super) loaded_cores: f64,
    /// The members' in-flight requests, each beat's most since its previous beat (`inflight_peak`,
    /// or `inflight` where that is more), summed; the fleet tick's gate holds it (`hysteresis`).
    pub(super) inflight: f64,
    /// The most in flight any one member reported since its previous beat: the headroom term.
    pub(super) max_inflight_peak: f64,
    pub(super) rps: f64,
    pub(super) live: u64,
    /// The highest latency (ack p50, or the touch path's store-read p50)
    /// and CPU of the members doing real work (≥ 5 rps).
    pub(super) max_loaded_p50: f64,
    pub(super) max_loaded_cpu: f64,
    pub(super) edge_p50: f64,
    /// The longest refusal streak any member reports, the highest RSS (MB)
    /// across all members (for `reason`), and the highest RSS among members
    /// holding at least two shards (movable shard memory; #243 Amendment A2).
    pub(super) max_refusal_beats: u32,
    pub(super) max_rss_mb: f64,
    pub(super) max_movable_rss_mb: f64,
    /// The members' descriptor-cache entries and tracked projects, summed:
    /// the instance resources a fleet fills (occupancy).
    pub(super) cached_streams: u64,
    pub(super) tracked_projects: u64,
    /// The topology's shards: a fleet larger than them adds nothing.
    pub(super) shards: u64,
    /// A member reports a live topology intent (S4-DESIGN §10.1), or a split ready on it that
    /// waits for the fleet to settle (`fleet_settling`, #261 amendment): no shrink.
    pub(super) topology_busy: bool,
    /// A member reports a splittable leaf at or above the normal split line: hold scale-in while
    /// its split sustain runs so `SCALE_IN_SECS < SHARD_SPLIT_SUSTAIN_SECS` cannot tear down an
    /// instance mid-sustain.
    pub(super) split_sustaining: bool,
    /// A member reports a splittable leaf at or above the 50% solo split line: floor `shrink` at
    /// 2 so a `2 -> 1` scale-in never drops straight into a 50% solo re-ask.
    pub(super) solo_split_sustaining: bool,
    /// Sum of resident stream/queue handles reported across live members (detects warming
    /// newborn children even when `rps` omits native-queue traffic).
    pub(super) resident_streams: u64,
    /// Configured `SHARD_SPLIT_SUSTAIN_SECS` reported by live members, bounding the activity-
    /// gated post-split cold-child warm-up hold.
    pub(super) split_sustain_secs: u64,
    /// The most ring-resident shards of a member whose split waits for an instance (its
    /// topology policy's `instance_full`, S5 and Q4); `None` while no split waits.
    pub(super) instance_full: Option<u32>,
}

impl Loads {
    /// Fold one fresh, non-draining member's beat. The load-gated
    /// dimensions count only members doing real work (≥ 5 rps), so idle
    /// blips and cold starts (binary download, shard replay burn CPU) do not
    /// scale the fleet; refusals, RSS and occupancy count whatever the rate:
    /// a cell full of tiny streams fills at a low rate.
    pub(super) fn fold(&mut self, beat: &super::Heartbeat) {
        self.live += 1;
        self.rps += beat.rps;
        self.cores_used += beat.cpu_pct / 100.0;
        let peak = beat.inflight_peak.max(beat.inflight).max(0) as f64;
        self.inflight += peak;
        self.max_inflight_peak = self.max_inflight_peak.max(peak);
        self.max_refusal_beats = self.max_refusal_beats.max(beat.refusal_beats);
        self.max_rss_mb = self.max_rss_mb.max(beat.rss_mb);
        if beat.owned_shards.len() >= 2 || beat.shards_resident >= 2 {
            let movable_rss_mb = (beat.rss_mb - beat.non_movable_rss_mb).max(0.0);
            self.max_movable_rss_mb = self.max_movable_rss_mb.max(movable_rss_mb);
        }
        self.cached_streams = self.cached_streams.saturating_add(beat.cached_streams);
        self.tracked_projects = self.tracked_projects.saturating_add(beat.tracked_projects);
        self.topology_busy |= beat.topology_intent.is_some();
        self.split_sustaining |= shard_split_sustaining(beat, SPLIT_HOLD_LINE_PCT);
        self.solo_split_sustaining |= shard_split_sustaining(beat, SOLO_SPLIT_HOLD_LINE_PCT);
        self.resident_streams = self.resident_streams.saturating_add(beat.resident_streams);
        self.split_sustain_secs = self.split_sustain_secs.max(beat.split_sustain_secs);
        match beat.split_refused.as_deref() {
            Some(crate::topology::policy_loop::INSTANCE_FULL) => {
                self.instance_full = self.instance_full.max(Some(beat.shards_resident));
            }
            Some(crate::topology::policy_loop::FLEET_SETTLING) => self.topology_busy = true,
            _ => {}
        }
        if beat.rps >= 5.0 {
            let store = beat.store_read_p50_ms as f64;
            self.max_loaded_p50 = self.max_loaded_p50.max(beat.ack_p50_ms).max(store);
            self.max_loaded_cpu = self.max_loaded_cpu.max(beat.cpu_pct);
            self.loaded_cores += beat.cpu_pct / 100.0;
        }
    }
}

/// The normal split line (`SHARD_SPLIT_LINE_PCT` default) for holding scale-in during a leaf's
/// split sustain, and the solo split line (`SOLO_SPLIT_LINE_PCT`) that floors `shrink` at 2.
const SPLIT_HOLD_LINE_PCT: u64 = 70;
const SOLO_SPLIT_HOLD_LINE_PCT: u64 = 50;

/// Whether `beat` reports an owned, splittable leaf at or above `line_pct`. Never holds when the
/// policy already refused the member as unsplittable or when a leaf is at `MAX_DEPTH`.
fn shard_split_sustaining(beat: &super::Heartbeat, line_pct: u64) -> bool {
    if matches!(
        beat.topology_decision.as_str(),
        "hold=hot_entity" | "hold=max_depth" | "hold=topology_at_max"
    ) {
        return false;
    }
    beat.shard_loads.iter().any(|shard| {
        if shard.prefix.len() >= crate::topology::policy::MAX_DEPTH {
            return false;
        }
        let streams_over = shard.handle_max_resident > 0
            && u128::from(shard.resident_streams) * 100
                >= u128::from(line_pct) * u128::from(shard.handle_max_resident);
        streams_over || shard.committer_busy_pct >= line_pct
    })
}

/// The members' split reservations, as the fleet tick's candidacies carry them (S4-DESIGN §4.4).
pub(super) trait Reservations {
    /// The members of `active` that may receive a lag move: those holding no split reservation
    /// (the actor of a live split is about to hold two more shards).
    fn unreserved(&self, active: &[String]) -> Vec<String>;
    /// The shards `member` holds in reserve for its own live split.
    fn reserved_of(&self, member: &str) -> usize;
}

impl Reservations for HashMap<String, Candidacy> {
    fn unreserved(&self, active: &[String]) -> Vec<String> {
        let reserving = |m: &String| self.get(m).is_some_and(|c| c.reserved_shards > 0);
        active.iter().filter(|m| !reserving(m)).cloned().collect()
    }

    fn reserved_of(&self, member: &str) -> usize {
        let reserved = self.get(member).map_or(0, |c| c.reserved_shards);
        usize::try_from(reserved).unwrap_or(usize::MAX)
    }
}

/// The planning thresholds: `fleet::FleetCfg`'s, this instance's RSS shed
/// line, and the per-instance capacities every member of one build shares.
#[derive(Clone, Copy, Debug)]
pub(super) struct Thresholds {
    pub(super) target_util: f64,
    pub(super) scale_in_util: f64,
    pub(super) edge_slots: u64,
    pub(super) latency_ms: u64,
    pub(super) latency_sustain: Duration,
    pub(super) edge_latency_ms: u64,
    pub(super) hot_cpu_pct: f64,
    pub(super) cpu_sustain: Duration,
    pub(super) max: u64,
    /// `ADMIT_RSS_SHED_MB`; 0 = no shed line, no RSS signal.
    pub(super) rss_shed_mb: u64,
    /// `REGISTRY_CACHE_MAX` and `MAX_TRACKED_PROJECTS`.
    pub(super) cache_capacity: u64,
    pub(super) tracker_capacity: u64,
    /// `SHARDS_PER_INSTANCE_MAX` (Q4), for the reason a waiting split publishes.
    pub(super) shards_per_instance_max: u32,
    /// `ADMIT_MAX_INFLIGHT`, the in-flight cap admission refuses past; 0 = no headroom term.
    pub(super) admit_cap: u64,
}

/// A pass's plan: the count to grow to, the conservative count to shrink
/// to, how far the demand runs past the topology's shards, and the reason a
/// published count records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Need {
    pub(super) need: u64,
    pub(super) shrink: u64,
    /// The demand, within `FLEET_MAX`, past the shards: published on the
    /// heartbeat for shard split (item 7) to read; 0 while the shards cover
    /// it. Its utilization counts loaded members only, and a split's wait for
    /// an instance is not part of it (#243 as amended).
    pub(super) split_demand: u64,
    /// Each dimension's reading and what it wanted.
    pub(super) reason: String,
}

/// The desired-count planner's state across passes: when the sustained
/// dimensions began to breach, plus post-split cold-child warm-up tracking.
#[derive(Debug, Default)]
pub(super) struct Demand {
    latency_since: Option<std::time::Instant>,
    hot_since: Option<std::time::Instant>,
    load_hot_since: Option<std::time::Instant>,
    last_shards: Option<u64>,
    last_residents: u64,
    post_split_warm_until: Option<std::time::Instant>,
}

impl Demand {
    /// Holds scale-in for one `split_sustain_secs` window after a split lands while
    /// traffic (or warming resident handles) remains active, preventing `SCALE_IN_SECS`
    /// from tearing down cold newborn children mid-warm-up while adding zero delay to
    /// idle cells.
    fn post_split_warming(&mut self, loads: &Loads, now: std::time::Instant) -> bool {
        let split_landed = self.last_shards.is_some_and(|prev| loads.shards > prev);
        let residents_grew = loads.resident_streams > self.last_residents;
        self.last_shards = Some(loads.shards);
        self.last_residents = loads.resident_streams;
        if split_landed {
            self.post_split_warm_until = Some(now + Duration::from_secs(loads.split_sustain_secs));
        }
        let active = loads.rps >= 5.0 || residents_grew;
        self.post_split_warm_until
            .is_some_and(|until| now < until && active)
    }
    /// Sustained hot demand: `(need_hot, need_split_hot)`. `rss_hot` counts
    /// only multi-shard members (`max_movable_rss_mb`) and feeds `need_hot`
    /// without requesting splits (`need_split_hot`; #243 Amendment A2).
    fn hot_needs(&mut self, loads: &Loads, at: &Thresholds, now: std::time::Instant) -> (u64, u64) {
        let live_plus_one = loads.live + 1;
        let rss_hot =
            at.rss_shed_mb > 0 && loads.max_movable_rss_mb >= RSS_HOT_SHARE * at.rss_shed_mb as f64;
        let load_hot =
            loads.max_loaded_cpu >= at.hot_cpu_pct || loads.max_refusal_beats >= REFUSAL_BEATS_HOT;
        let need_hot = if sustained(
            &mut self.hot_since,
            load_hot || rss_hot,
            at.cpu_sustain,
            now,
        ) {
            live_plus_one
        } else {
            0
        };
        let need_split_hot = if sustained(&mut self.load_hot_since, load_hot, at.cpu_sustain, now) {
            live_plus_one
        } else {
            0
        };
        (need_hot, need_split_hot)
    }

    /// The pass's plan at `now`, the maximum over the dimensions (§4.1/§4.2):
    /// - utilization (primary): ceil(cores in use / target_util), so scale-out
    ///   begins when the fleet nears 75 % of its maximum;
    /// - edge slots: in-flight requests (each member's peak since its previous
    ///   beat, summed and held by the tick's gate) against the per-instance
    ///   admission budget at target_util of it, before the edge queue forms;
    /// - headroom: one member whose in-flight peak reached target_util of the
    ///   admission cap wants one more at once (the lead's ruling L5); it is
    ///   not in the split demand;
    /// - latency: a sustained ack-p50 or store-read-p50 breach of a loaded
    ///   member wants one more (congestion that does not show as CPU, and a
    ///   slow or refused read is not an ack);
    /// - edge: a router-observed p50 breach wants one more;
    /// - hot (sustained): a loaded member at the cpu-hot line, one reporting
    ///   `REFUSAL_BEATS_HOT` beats of refusals in a row, or one whose RSS is
    ///   at `RSS_HOT_SHARE` of its shed line wants one more (item 6);
    /// - occupancy: the descriptor cache's and the tracker's fill over the
    ///   fleet, ceil(total / (target_util × capacity)) (item 6).
    ///
    /// The count is clamped to the topology's shards and to the fleet's
    /// maximum, and what the demand runs past the shards is the split
    /// demand, whose utilization reads only loaded members' cores and which
    /// leaves out a split's wait for an instance (#243 as amended). The shrink target uses the conservative divisor, and keeps
    /// the sustained dimensions, so a sustained refusal, RSS or latency
    /// breach blocks a shrink; edge congestion blocks it outright, since rps
    /// falls while clients queue at the edge, and so does a member's live
    /// topology intent (S4-DESIGN §10.1: a split or merge is never raced by a
    /// scale-in; scale-out is never blocked).
    pub(super) fn plan(&mut self, loads: &Loads, at: &Thresholds, now: std::time::Instant) -> Need {
        let live_plus_one = loads.live + 1;
        let need_util = ceil_count(loads.cores_used / at.target_util);
        let slots = |util: f64| {
            if at.edge_slots > 0 {
                ceil_count(loads.inflight / (util * at.edge_slots as f64).max(1.0))
            } else {
                0
            }
        };
        let latency = loads.max_loaded_p50 > at.latency_ms as f64;
        let need_latency = if sustained(&mut self.latency_since, latency, at.latency_sustain, now) {
            live_plus_one
        } else {
            0
        };
        let edge_hot = loads.edge_p50 > at.edge_latency_ms as f64 && loads.rps >= 5.0;
        let need_edge = if edge_hot { live_plus_one } else { 0 };
        let (need_hot, need_split_hot) = self.hot_needs(loads, at, now);
        let need_slots = slots(at.target_util);
        let need_headroom = headroom(loads, at);
        let need_occupancy = occupancy(loads, at, at.target_util);
        let need_instance = if loads.instance_full.is_some() {
            live_plus_one
        } else {
            0
        };
        let wanted = need_util
            .max(need_slots)
            .max(need_headroom)
            .max(need_latency)
            .max(need_hot)
            .max(need_edge)
            .max(need_occupancy)
            .max(need_instance);
        let shards = if loads.shards == 0 {
            u64::MAX
        } else {
            loads.shards
        };
        // A split that waits for an instance wants the home of the child it adds: past the
        // clamp by that one shard (S4 §10.1 rule 4 otherwise stands).
        let waiting = need_instance.min(shards.saturating_add(1));
        let need = wanted.min(shards).max(waiting).clamp(1, at.max);
        let split_hold =
            loads.split_sustaining && loads.shards < crate::topology::policy::MAX_LEAVES as u64;
        let warm_hold = self.post_split_warming(loads, now);
        let shrink = if edge_hot || loads.topology_busy || split_hold || warm_hold {
            at.max // sentinel: never below the current count, so no shrink
        } else {
            let solo_floor = solo_shrink_floor(loads);
            ceil_count(loads.cores_used / at.scale_in_util)
                .max(slots(at.scale_in_util))
                .max(need_latency)
                .max(need_hot)
                .max(occupancy(loads, at, at.scale_in_util))
                .min(shards)
                .max(waiting)
                .max(solo_floor)
                .clamp(1, at.max)
        };
        // The split demand counts load (#243 as amended A1/A2): CPU only from loaded members,
        // no rss_hot (which moves existing shards off multi-shard nodes without splitting), and
        // not a split's own wait for an instance, which would otherwise keep that ask alive.
        let split_wanted = ceil_count(loads.loaded_cores / at.target_util)
            .max(need_slots)
            .max(need_latency)
            .max(need_split_hot)
            .max(need_edge)
            .max(need_occupancy);
        let split_demand = split_wanted.min(at.max).saturating_sub(shards);
        let l = loads;
        let mut reason = format!(
            "cores_used={:.2} util->{need_util} inflight={:.0} slots->{need_slots} peak_max={:.0} headroom->{need_headroom} hot_cpu={:.0}% refusal_beats={} rss_max={:.0}MB ({need_hot}) ack_p50={:.0}ms ({need_latency}) edge_p50={:.0}ms ({need_edge}) cached={} projects={} ({need_occupancy}) shards={} split->{split_demand} rps={:.0} live={}",
            l.cores_used,
            l.inflight,
            l.max_inflight_peak,
            l.max_loaded_cpu,
            l.max_refusal_beats,
            l.max_rss_mb,
            l.max_loaded_p50,
            l.edge_p50,
            l.cached_streams,
            l.tracked_projects,
            l.shards,
            l.rps,
            l.live,
        );
        if let Some(resident) = l.instance_full {
            let max = at.shards_per_instance_max;
            reason.push_str(&format!(
                " shards_per_instance={resident}/{max} ({need_instance})"
            ));
        }
        Need {
            need,
            shrink,
            split_demand,
            reason,
        }
    }
}

fn solo_shrink_floor(loads: &Loads) -> u64 {
    if loads.solo_split_sustaining
        && loads.shards >= 2
        && loads.shards < crate::topology::policy::MAX_LEAVES as u64
    {
        2
    } else {
        1
    }
}

/// The instances the fleet's filling resources want at `util` of each
/// instance's capacity: its descriptor-cache entries and its tracked
/// projects, each ceil(total / (util × capacity)), the larger.
fn occupancy(loads: &Loads, at: &Thresholds, util: f64) -> u64 {
    let over = |total: u64, capacity: u64| {
        if capacity == 0 {
            0
        } else {
            ceil_count(total as f64 / (util * capacity as f64))
        }
    };
    over(loads.cached_streams, at.cache_capacity)
        .max(over(loads.tracked_projects, at.tracker_capacity))
}

/// One more than the live members once one member's in-flight peak reached target_util of the
/// admission cap, else 0 (the lead's ruling L5): the refusals it predicts arrive within seconds,
/// so it is not sustained.
fn headroom(loads: &Loads, at: &Thresholds) -> u64 {
    let line = at.target_util * at.admit_cap as f64;
    if at.admit_cap > 0 && loads.max_inflight_peak >= line {
        loads.live + 1
    } else {
        0
    }
}

/// A desired count from a non-negative ratio: its ceiling.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "ceil_count; the desired counts are ceilings of non-negative ratios bounded by the fleet maximum, far below u64, and Rust float conversion saturates; checked conversions would only restate that bound"
)]
fn ceil_count(ratio: f64) -> u64 {
    ratio.ceil() as u64
}

/// Whether a breach (`breaching` now) has lasted `sustain`: `since` holds
/// when it began, and a pass that finds no breach clears it.
fn sustained(
    since: &mut Option<std::time::Instant>,
    breaching: bool,
    sustain: Duration,
    now: std::time::Instant,
) -> bool {
    if !breaching {
        *since = None;
        return false;
    }
    now.duration_since(*since.get_or_insert(now)) >= sustain
}

#[cfg(test)]
mod tests {
    use super::{
        Candidacy, PROGRESS_DEADLINE_MS, RING_LIVENESS_MS, active_members, another_member,
    };
    use std::collections::HashMap;

    const NOW: i64 = 1_000_000;

    /// `instance`'s candidacy from a published heartbeat `age_ms` old whose
    /// controller completed a pass `progress_age_ms` before it (`None`: a
    /// version that publishes no progress).
    fn beat(instance: &str, age_ms: i64, progress_age_ms: Option<u64>) -> (String, Candidacy) {
        let progress =
            progress_age_ms.map_or(String::new(), |age| format!(r#","progress_age_ms":{age}"#));
        let document = format!(
            r#"{{"instance":"{instance}","ts_ms":{},"rps":0.0,"owned_shards":[],"draining":false{progress}}}"#,
            NOW - age_ms
        );
        let heartbeat: crate::fleet::Heartbeat = serde_json::from_str(&document).unwrap();
        (instance.to_string(), heartbeat.candidacy(NOW))
    }

    fn ring(count: u64, beats: &[(String, Candidacy)]) -> Vec<String> {
        active_members(count, "streams-1", &beats.iter().cloned().collect()).today()
    }

    #[test]
    fn a_live_peer_whose_controller_stopped_progressing_leaves_the_ring() {
        let progressing = [
            beat("streams-1", 0, Some(0)),
            beat("streams-2", 1_000, Some(PROGRESS_DEADLINE_MS - 1)),
        ];
        assert_eq!(ring(2, &progressing), ["streams-1", "streams-2"]);
        let stuck = [
            beat("streams-1", 0, Some(0)),
            beat("streams-2", 1_000, Some(PROGRESS_DEADLINE_MS)),
        ];
        assert_eq!(ring(2, &stuck), ["streams-1"]);
    }

    #[test]
    fn a_dark_peer_leaves_the_ring_whatever_its_last_progress() {
        let live = [
            beat("streams-1", 0, Some(0)),
            beat("streams-2", RING_LIVENESS_MS - 1, Some(0)),
        ];
        assert_eq!(ring(2, &live), ["streams-1", "streams-2"]);
        let dark = [
            beat("streams-1", 0, Some(0)),
            beat("streams-2", RING_LIVENESS_MS, Some(0)),
        ];
        assert_eq!(ring(2, &dark), ["streams-1"]);
        assert_eq!(ring(2, &[]), ["streams-1"], "an unlisted peer is not live");
    }

    #[test]
    fn this_instance_is_judged_on_its_progress_not_on_the_listing() {
        let stale_listing = [
            beat("streams-1", 2 * RING_LIVENESS_MS, Some(0)),
            beat("streams-2", 0, Some(0)),
        ];
        assert_eq!(ring(2, &stale_listing), ["streams-1", "streams-2"]);
        let unlisted = [beat("streams-2", 0, Some(0))];
        assert_eq!(ring(2, &unlisted), ["streams-1", "streams-2"]);
        let stuck = [
            beat("streams-1", 0, Some(PROGRESS_DEADLINE_MS)),
            beat("streams-2", 0, Some(0)),
        ];
        assert_eq!(
            ring(2, &stuck),
            ["streams-2"],
            "its peers judge it the same way"
        );
    }

    #[test]
    fn a_withdrawn_instance_leaves_every_ring_itself_included() {
        let withdrawn = |instance: &str| {
            let document = format!(
                r#"{{"instance":"{instance}","ts_ms":{NOW},"rps":0.0,"owned_shards":[],"draining":false,"withdrawn":"critical task terminated"}}"#
            );
            let heartbeat: crate::fleet::Heartbeat = serde_json::from_str(&document).unwrap();
            (instance.to_string(), heartbeat.candidacy(NOW))
        };
        let peer = [beat("streams-1", 0, Some(0)), withdrawn("streams-2")];
        assert_eq!(ring(2, &peer), ["streams-1"]);
        let this = [withdrawn("streams-1"), beat("streams-2", 0, Some(0))];
        assert_eq!(ring(2, &this), ["streams-2"]);
    }

    #[test]
    fn a_draining_instance_leaves_every_ring_itself_included() {
        let draining = |instance: &str| {
            let document = format!(
                r#"{{"instance":"{instance}","ts_ms":{NOW},"rps":0.0,"owned_shards":[],"draining":true}}"#
            );
            let heartbeat: crate::fleet::Heartbeat = serde_json::from_str(&document).unwrap();
            (instance.to_string(), heartbeat.candidacy(NOW))
        };
        let peer = [beat("streams-1", 0, Some(0)), draining("streams-2")];
        assert_eq!(ring(2, &peer), ["streams-1"]);
        assert!(!peer[1].1.takes_ownership());
        assert!(peer[0].1.takes_ownership());
        let this = [draining("streams-1"), beat("streams-2", 0, Some(0))];
        assert_eq!(ring(2, &this), ["streams-2"]);
    }

    #[test]
    fn a_handoff_needs_another_member_within_the_count() {
        let candidacies = |beats: &[(String, Candidacy)]| beats.iter().cloned().collect();
        let two = candidacies(&[beat("streams-1", 0, Some(0)), beat("streams-2", 0, Some(0))]);
        assert!(another_member(2, "streams-1", &two));
        assert!(
            !another_member(1, "streams-1", &two),
            "streams-2 is above the count"
        );
        assert!(another_member(1, "streams-2", &two));
        let stuck = candidacies(&[
            beat("streams-1", 0, Some(0)),
            beat("streams-2", 0, Some(PROGRESS_DEADLINE_MS)),
        ]);
        assert!(!another_member(2, "streams-1", &stuck));
        assert!(!another_member(2, "streams-1", &HashMap::new()));
    }

    #[test]
    fn a_live_progressing_peer_publishes_views_whatever_its_standing() {
        let peer = |extra: &str| {
            let document = format!(
                r#"{{"instance":"streams-2","ts_ms":{NOW},"rps":0.0,"owned_shards":[],"draining":false{extra}}}"#
            );
            let heartbeat: crate::fleet::Heartbeat = serde_json::from_str(&document).unwrap();
            heartbeat.candidacy(NOW)
        };
        assert!(peer("").publishes_views());
        assert!(peer(r#","withdrawn":"x""#).publishes_views());
        assert!(!peer(&format!(r#","progress_age_ms":{PROGRESS_DEADLINE_MS}"#)).publishes_views());
        assert!(beat("streams-2", RING_LIVENESS_MS - 1, Some(0)).1.live());
        assert!(!beat("streams-2", RING_LIVENESS_MS, Some(0)).1.live());
    }

    #[test]
    fn a_heartbeat_without_progress_is_its_own_progress() {
        let earlier_version = [
            beat("streams-1", 0, Some(0)),
            beat("streams-2", 1_000, None),
        ];
        assert_eq!(ring(2, &earlier_version), ["streams-1", "streams-2"]);
    }

    #[test]
    fn the_progress_deadline_is_three_pass_deadlines_and_two_periods() {
        assert_eq!(
            PROGRESS_DEADLINE_MS, 139_000,
            "the pilot's ring mirror (src/bin/pilot/lb.rs) repeats this value"
        );
    }

    /// C3: the candidates carry no ordinal filter; today's ring keeps it.
    #[test]
    fn a_qualified_instance_beyond_the_count_is_a_candidate_outside_todays_ring() {
        let beats = [beat("streams-1", 0, Some(0)), beat("streams-3", 0, Some(0))];
        let candidates = active_members(2, "streams-1", &beats.iter().cloned().collect());
        assert!(candidates.contains("streams-3"));
        assert_eq!(candidates.today(), ["streams-1"]);
    }

    #[test]
    fn a_ring_every_candidate_left_is_every_ordinal() {
        let none_eligible = [
            beat("streams-1", 0, Some(PROGRESS_DEADLINE_MS)),
            beat("streams-2", RING_LIVENESS_MS, Some(0)),
        ];
        assert_eq!(ring(2, &none_eligible), ["streams-1", "streams-2"]);
        assert_eq!(
            ring(0, &[]),
            ["streams-1"],
            "a ring has at least one ordinal"
        );
    }

    /// **The tick's moves honour a split's reservation** (S4-DESIGN §4.4). A member whose beat
    /// reserves two shards for its own split receives no lag move and counts the two as held in
    /// return-home's share; the others, and a member with no beat, reserve nothing.
    #[test]
    fn a_split_reservation_bars_a_lag_move_and_counts_as_held() {
        use super::Reservations;
        let reserving = |instance: &str, reserved: u32| {
            let document = format!(
                r#"{{"instance":"{instance}","ts_ms":{NOW},"rps":0.0,"owned_shards":[],"draining":false,"reserved_shards":{reserved}}}"#
            );
            let heartbeat: crate::fleet::Heartbeat = serde_json::from_str(&document).unwrap();
            (instance.to_string(), heartbeat.candidacy(NOW))
        };
        let candidacies: HashMap<String, Candidacy> =
            [reserving("streams-1", 0), reserving("streams-2", 2)]
                .into_iter()
                .collect();
        let active: Vec<String> = ["streams-1", "streams-2", "streams-3"]
            .map(str::to_string)
            .to_vec();
        assert_eq!(candidacies.unreserved(&active), ["streams-1", "streams-3"]);
        let held: Vec<usize> = active.iter().map(|m| candidacies.reserved_of(m)).collect();
        assert_eq!(held, [0, 2, 0]);
    }

    #[test]
    fn split_waiting_requires_live_non_draining_fleet_settling_beat() {
        let mk = |age_ms: i64, draining: bool, refused: Option<&str>| -> Candidacy {
            let refused = refused
                .map(|r| format!(r#","split_refused":"{r}""#))
                .unwrap_or_default();
            let doc = format!(
                r#"{{"instance":"streams-1","ts_ms":{},"rps":0.0,"owned_shards":[],"draining":{draining}{refused}}}"#,
                NOW - age_ms
            );
            let hb: crate::fleet::Heartbeat = serde_json::from_str(&doc).unwrap();
            hb.candidacy(NOW)
        };
        assert!(mk(0, false, Some("fleet_settling")).split_waiting());
        assert!(!mk(0, false, None).split_waiting());
        assert!(!mk(0, false, Some("instance_full")).split_waiting());
        assert!(!mk(0, true, Some("fleet_settling")).split_waiting());
        assert!(!mk(RING_LIVENESS_MS, false, Some("fleet_settling")).split_waiting());
    }
}

#[cfg(test)]
mod waiting_tests;

#[cfg(test)]
mod split_demand_tests;

#[cfg(test)]
mod demand_tests;
