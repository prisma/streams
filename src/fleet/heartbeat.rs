//! This instance's heartbeat, `fleet/<instance>.json`, published by its own
//! supervised task once per beat (item 40, the owner's decision).
//!
//! The heartbeat's stamp is the process's liveness: this task can still
//! publish. It used to be the first step of the fleet tick, so its period
//! was the whole tick: a slow coordination document stretched it, and a
//! held heartbeat PUT stopped the controller. The document also carries,
//! separately, how long ago that controller last completed a pass
//! (`Heartbeat::progress_age_ms`); the ring planner judges the two apart
//! (`planning::active_members`). A beat costs one PUT, and a slow or failed
//! PUT delays only the next beat.
//!
//! A beat also carries this runtime's instance-wide withdrawal
//! (`Heartbeat::withdrawn`), and a stopping runtime's last beat withdraws
//! it: its peers drop it at their next pass instead of waiting out its
//! liveness, while its fencing still holds for as long as it runs. A beat
//! also says when this runtime drains, and which beat of each candidate its
//! current ownership view read, which a peer's planned drain waits on
//! (`fleet::drain`).
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::{AppState, cpu_time_secs, rss_bytes, standing};
use crate::tasks::{Cancellation, Policy, TaskResult, TaskSupervisor};

mod shard_load;

/// How often this instance publishes its heartbeat.
pub(super) const PERIOD: Duration = Duration::from_secs(2);
/// Periods a listed boot may wait for its decision before it is warned and reports unready: the
/// three passes the join ruling allows an unstamped listing (`join::UNSTAMPED_PASSES`), one
/// period each.
const UNDECIDED_PERIODS: u32 = super::join::UNSTAMPED_PASSES;
/// Commits older than this no longer describe the durable-write cost; the
/// store's WAL-PUT summary covers the same window.
const ACK_WINDOW_MS: i64 = 15_000;
/// The last beat's bound. The supervisor joins its tasks within its own
/// grace (the ordered stop allows 10 s), so a store that no longer answers
/// delays the stop by this much at most.
const LAST_BEAT_DEADLINE: Duration = Duration::from_secs(3);

/// The heartbeat document, `fleet/<instance>.json`.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub(crate) struct Heartbeat {
    pub instance: String,
    /// When this beat was published (publisher clock). Its own supervised
    /// task publishes every beat, so its age is process liveness only
    /// (`fleet::heartbeat`).
    pub ts_ms: i64,
    pub rps: f64,
    /// p50 of commit durable-wait over the last 15 s across owned shards
    /// (ms). The latency dimension of the load vector (§4.2): rps alone
    /// deadlocks — a congested instance caps its own throughput signal.
    #[serde(default)]
    pub ack_p50_ms: f64,
    /// Measured process CPU (user+sys) over the last heartbeat interval,
    /// as % of one core. THE primary scaling signal: assumed-capacity
    /// constants go stale every time the engine changes speed (run 5
    /// scaled out at ~5 % utilization because SCALE_RPS_CAPACITY still
    /// described the pre-pacing engine). Utilization is workload- and
    /// version-independent.
    #[serde(default)]
    pub cpu_pct: f64,
    /// In-flight HTTP requests at heartbeat time / windowed peak since the
    /// last beat. Measures ADMITTED CONCURRENCY — the per-instance
    /// resource the platform edge actually bounds (runs 6–8: the fleet
    /// ceiling at 16–25 % CPU). Requests parked in a wait (long-polls,
    /// consumer pulls, watch waits) are not counted (shared cells M1).
    #[serde(default)]
    pub inflight: i64,
    #[serde(default)]
    pub inflight_peak: i64,
    /// Resident set size (MB). The 1 GB boxes die at ~RSS cap (the
    /// block-cache epidemic); scaling and alarms need to see it.
    #[serde(default)]
    pub rss_mb: f64,
    /// Non-movable rollup telemetry cache excess (MB) held only on `ROLLUP=1`:
    /// subtracted from `max_movable_rss_mb` so the rollup cache alone does not
    /// trigger fleet scale-out while raw `rss_mb` and shedding remain exact.
    #[serde(default)]
    pub non_movable_rss_mb: f64,
    /// O14a: WAL PUT latency at the object_store client over the last 15 s
    /// (ms) — the durable-commit path's raw store cost, same window as
    /// ack_p50_ms so excursions correlate sample-for-sample.
    #[serde(default)]
    pub wal_put_p50_ms: u64,
    #[serde(default)]
    pub wal_put_p99_ms: u64,
    /// Outbound object-store ops in flight now / peak. The platform egress
    /// budget (~50 concurrent per instance) gates these; a pinned peak
    /// during an ack excursion is the egress-exhaustion signature.
    #[serde(default)]
    pub out_inflight: i64,
    #[serde(default)]
    pub out_inflight_peak: i64,
    /// Refusals more instances could relieve since the previous beat (item
    /// 6, #149): reads refused for read memory (429
    /// `container_memory_pressure`, 503 `read_memory_busy`), projects the
    /// tracker refused (503 `container_tracker_capacity`), and admission's
    /// in-flight, RSS and survival sheds. A quota, per-stream, wedged-shard
    /// or fair shed is not one: another instance would not relieve it. The
    /// resources the tiny-stream ramp exhausted while CPU stayed low.
    #[serde(default)]
    pub refusals: u64,
    /// Consecutive beats, this one included, that each counted a refusal.
    /// The publisher counts them, so a peer that reads one beat in three
    /// judges the streak whole (`planning::Demand`).
    #[serde(default)]
    pub refusal_beats: u32,
    /// Stream descriptors this instance's descriptor cache holds (of
    /// `REGISTRY_CACHE_MAX`): an instance resource the fleet scales on.
    #[serde(default)]
    pub cached_streams: u64,
    /// Stream handles resident across the owned shards, and in the fullest
    /// one (of `HANDLE_MAX_RESIDENT`, a per-shard limit), the clean ones they
    /// cache included. What shard split reads is `shard_loads`' own count.
    #[serde(default)]
    pub resident_streams: u64,
    #[serde(default)]
    pub resident_streams_max_shard: u64,
    /// Active projects the quota tracker holds (of `MAX_TRACKED_PROJECTS`).
    #[serde(default)]
    pub tracked_projects: u64,
    /// The touch path's store-read latency over the last 15 s (ms): GETs
    /// of data objects, 0 below a sustained sample.
    #[serde(default)]
    pub store_read_p50_ms: u64,
    #[serde(default)]
    pub store_read_p99_ms: u64,
    /// How far the publisher's last load demand ran past the topology's
    /// shards: the split demand shard split (item 7) reads; 0 while the
    /// shards cover the fleet. Its utilization counts only members at 5 rps
    /// or more, and a split's wait for an instance is not part of it (#243 as
    /// amended).
    #[serde(default)]
    pub split_demand: u64,
    /// Why the topology policy's split waits (`instance_full`: no room for both children
    /// beside the parent, or no other instance with room for one; `fleet_settling`: a split
    /// ready here is held until the fleet settles, and the fleet does not shrink meanwhile,
    /// #261 amendment); absent while none waits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_refused: Option<String>,
    /// The shards the ring gives this instance, as its topology policy counts them.
    #[serde(default)]
    pub shards_resident: u32,
    /// The topology policy's latest decision as its segments (E6): `split prefix=… kind=…
    /// doubling=… fleet_axis=…`, `instance_full shards_per_instance=<n>/<max>`, or `hold=<name>`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub topology_decision: String,
    pub owned_shards: Vec<String>,
    /// The publisher is handing its ownership off in a planned drain: every
    /// ring drops it while it keeps beating (`fleet::drain`).
    pub draining: bool,
    /// The longest maintenance stall across owned shards (s): seconds since
    /// a shard's sealer last retired unsealed bytes while some are held
    /// (layout 6). The rebalance signal: sustained > REBALANCE_LAG_SECS
    /// means this host cannot keep up with its shards' internal machinery
    /// and one should move (SCALING.md §4).
    #[serde(default)]
    pub absorb_lag_max_secs: u64,
    /// Worst wedge across owned shards (ms): blocked commit write or
    /// stale durability. Complements absorb lag as the rebalance signal —
    /// a backpressured shard sheds appends BEFORE they commit, so lag
    /// (age of committed-but-unabsorbed bytes) never grows on a wedged
    /// instance (ladder p4b D3: zero-flow vacuous run).
    #[serde(default)]
    pub wedge_max_ms: i64,
    /// This instance's own base URL (SELF_URL env), published so peers
    /// can fan segment-scoped work out to the owner — cross-owner
    /// lineage reads and consumer sweeps need an address, and only the
    /// platform (not the instance's peers) knows it otherwise.
    #[serde(default)]
    pub url: String,
    /// The publishing runtime's boot identity: Compute reuses ordinal
    /// names across deploys, so the name alone cannot tell two processes
    /// apart.
    #[serde(default)]
    pub boot_id: String,
    /// How long before this beat the publisher's fleet tick last completed
    /// a pass (monotonic): controller progress, judged apart from liveness
    /// (`planning::active_members`). Absent from a version whose tick
    /// stamped the heartbeat itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_age_ms: Option<u64>,
    /// Why this instance takes no new ownership (instance-wide withdrawal:
    /// a lost Critical loop, a cell failure, or the runtime stopping);
    /// absent while it may. Every ring drops a withdrawn instance, its own
    /// included, while its heartbeat stays live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withdrawn: Option<String>,
    /// This beat's sequence number within its boot.
    #[serde(default)]
    pub seq: u64,
    /// Which draining beat of each draining candidate the publisher's
    /// current ownership view read and leaves out. A peer's planned drain
    /// waits until every peer's view has read one of its draining beats and
    /// left it out (`fleet::drain`). It holds only live draining candidates,
    /// so it stays small whatever the fleet's size. Empty from an earlier
    /// version.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub viewed: standing::Viewed,
    /// The `op_id` of the cell's live topology intent as this instance last
    /// read it (`topology::intent::Watch`; `unreadable` when the read
    /// failed): while any member reports one the fleet does not shrink
    /// (S4-DESIGN §10.1). Absent with none, and from an earlier version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology_intent: Option<String>,
    /// The shards this instance holds in reserve for its own live split
    /// (S4-DESIGN §4.4, §10): two, its children, from the intent's creation
    /// until it is terminal; the rebalancers count them as held. Zero
    /// otherwise, and from an earlier version.
    #[serde(default)]
    pub reserved_shards: u32,
    /// The shard split sustain window (seconds) configured on this member:
    /// bounds the activity-gated post-split cold-child scale-in hold.
    #[serde(default)]
    pub split_sustain_secs: u64,
    /// Each owned shard's load: the topology policy's split and merge lines (S5).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shard_loads: Vec<shard_load::ShardLoad>,
}

/// Start this runtime's heartbeat beside its fleet tick. It joins the fleet
/// first: the tick reads this instance's heartbeat beside the members it
/// names (`FleetRepository::join`).
pub(super) fn start(state: Arc<AppState>, instance: String, tasks: &TaskSupervisor) {
    state.fleet.join(&instance);
    if let Err(rejected) = tasks.spawn("fleet-heartbeat", Policy::Critical, move |cancel| {
        run(state, instance, cancel)
    }) {
        tracing::debug!(
            ?rejected,
            "runtime stopping: the fleet heartbeat was not started"
        );
    }
}

/// Everything before the first beat (the join ruling, Addenda 2 and 3): C13's verdict (this
/// instance's previous beat, read once, decides whether a listing of another boot or an unstamped
/// one is a restart in place, `fleet::join::in_place`), the drain marker every tick revalidates
/// (created if absent, `repository::drains`), and this task's own read of the overrides document.
/// A boot whose name is not listed beats at once, with no tick involved. A listed one (with another
/// boot id, or unstamped) holds its beat until a read of the document shows its decision, which the
/// tick's pass writes and records (`fleet::join::pass`). A document it cannot read is no beat: it
/// asks again each period.
async fn before_the_first_beat(state: &AppState, instance: &str) {
    let previous = state.fleet.read_previous_beat(instance).await;
    let young = super::join::in_place(previous.as_ref(), crate::shard::now_ms());
    state.fleet.standing().decide_boot(young);
    state.fleet.create_drain_marker().await;
    if !listed_at_boot(state, instance).await {
        state.fleet.standing().allow_beats();
    }
    held_until_decided(state).await;
    // Tests only: a first beat held between its release and its write.
    #[cfg(test)]
    if let Some(point) = state.fleet.standing().take_first_beat_pause()
        && point.reached.send(()).is_ok()
    {
        drop(point.go.await);
    }
}

/// Whether the overrides document lists `instance`, read by this task once it answers.
async fn listed_at_boot(state: &AppState, instance: &str) -> bool {
    loop {
        if let Ok((document, _)) = state.fleet.read_overrides().await {
            let listed = document.members.iter().flatten();
            return listed.into_iter().any(|member| member.name == instance);
        }
        tokio::time::sleep(PERIOD).await;
    }
}

/// Wait until this boot may beat. A listed boot whose decision is not in the document after
/// [`UNDECIDED_PERIODS`] periods is warned, counted and reports unready (`/health` answers
/// `503 fleet boot undecided`) until it is.
async fn held_until_decided(state: &AppState) {
    let standing = state.fleet.standing();
    let wait = UNDECIDED_PERIODS * PERIOD;
    if tokio::time::timeout(wait, standing.beats_allowed())
        .await
        .is_ok()
    {
        return;
    }
    tracing::warn!(
        periods = UNDECIDED_PERIODS,
        "fleet boot listed and undecided: no beat until its decision is in the document"
    );
    standing.note_undecided_boot(true);
    standing.beats_allowed().await;
    standing.note_undecided_boot(false);
}

/// Publish a beat every period until cancelled, then a last, withdrawing
/// one.
async fn run(state: Arc<AppState>, instance: String, cancel: Cancellation) -> TaskResult {
    let mut sampler = Sampler::starting(
        Instant::now(),
        state.admission.fleet_ops(),
        cpu_time_secs(),
        instance_refusals(&state),
    );
    let mut beats = tokio::time::interval(PERIOD);
    beats.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The interval's first tick is immediate; then everything before the first beat (C13's
    // verdict, the drain marker, the hold until this boot's decision), and the first beat follows
    // at once.
    beats.tick().await;
    tokio::select! {
        _ = cancel.cancelled() => return TaskResult::Done,
        () = before_the_first_beat(&state, &instance) => {}
    }
    beats.reset_immediately();
    let mut intent = crate::topology::intent::Watch::default();
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = beats.tick() => {}
            () = state.fleet.standing().beat_requested() => {}
        }
        let live = tokio::select! {
            _ = cancel.cancelled() => break,
            live = intent.live(&*state.data_store) => live,
        };
        open_unopened_sources(&state, live.as_ref()).await;
        // Raced against the cancel like the loop's other I/O: a prune dropped mid-read or mid-CAS
        // is safe (level-triggered, CAS-guarded, repeated by the next beat), and the cancel
        // reaches the withdrawing beat.
        tokio::select! {
            _ = cancel.cancelled() => break,
            () = prune_stale_overrides(&state) => {}
        }
        state.fleet.standing().set_topology_intent(live.clone());
        let reserved_shards = reserved_by(live.as_ref(), &instance);
        let topology_intent = live.map(|l| l.op_id);
        sampler.observe(
            Instant::now(),
            state.admission.fleet_ops(),
            cpu_time_secs(),
            instance_refusals(&state),
        );
        sampler.top.observe(&state.shards.engines_by_prefix());
        let heartbeat = Heartbeat {
            topology_intent,
            reserved_shards,
            ..sampler.heartbeat(&state, &instance)
        };
        let published = tokio::select! {
            _ = cancel.cancelled() => break,
            published = state.fleet.publish_heartbeat(&instance, &heartbeat) => published,
        };
        if let Err(error) = published {
            tracing::warn!(%error, "heartbeat put failed");
        }
    }
    let mut last = sampler.heartbeat(&state, &instance);
    last.withdrawn
        .get_or_insert_with(|| "runtime stopping".into());
    let published = tokio::time::timeout(
        LAST_BEAT_DEADLINE,
        state.fleet.publish_heartbeat(&instance, &last),
    );
    match published.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, "last heartbeat put failed"),
        Err(_) => tracing::warn!("last heartbeat put timed out"),
    }
    TaskResult::Done
}

/// The shards `instance` holds in reserve for `live` (S4-DESIGN §4.4, §10): a split's two
/// children while the instance is its actor, none for a merge (it lowers the count) or another
/// instance's operation.
/// Open each source of the live intent `live` that this instance owns and does not hold open
/// (TLA-048's liveness): only a source's opener claims a lapsed intent, and a source no request
/// reaches is otherwise never opened again (a merge's halves are cold by the policy's rule; an
/// actor that died, or ended `Unfinished` and dropped its barriers, left them closed). The open's
/// fence holds while the intent's lease is fresh, so nothing is decided under a live actor, whose
/// sources are open on its own instance anyway; once the lease lapsed it claims the intent and
/// rolls it back or forward. A prefix that is no leaf here (a published split's parent) is left
/// to the intent's reclaim: the directory opens only leaves (`ShardDirectory::open_or_wait`).
/// Nothing opens before the fleet tick published a ring: in fleet mode an empty ring means "not
/// known yet", while `is_mine` counts every shard this instance's, so the first beat would fence
/// another instance's shard and could decide its intent (DESIGN-DECISION-c3-incomplete-rig
/// Addendum 9). The next beat after the first view opens what this instance owns.
pub(crate) async fn open_unopened_sources(
    state: &AppState,
    live: Option<&crate::topology::intent::Live>,
) {
    if state.ownership.ring_active().is_empty() {
        return;
    }
    let Some(live) = live.filter(|live| live.op_id != crate::topology::intent::UNREADABLE) else {
        return;
    };
    for prefix in &live.sources {
        let unopened = state.ownership.is_mine(prefix) && !state.shards.is_open(prefix);
        if unopened {
            let _reason = state.shards.open_reason(
                prefix,
                crate::sharddir::open_reason::OpenReason::IntentSource,
            );
            let outcome = state
                .shards
                .open_or_wait(prefix, Duration::from_secs(1))
                .await;
            let ready = matches!(outcome, crate::sharddir::OpenOutcome::Ready(_));
            tracing::info!(shard = %prefix, op_id = %live.op_id, ready, "opening a live intent's source for its fence");
        }
    }
}

/// Drop the overrides that name no leaf (#251 amendment R3-d) once this instance's mirror holds
/// one that is no leaf of its installed topology: level-triggered and free while the mirror is
/// clean. Every instance may fire; the CAS lets one land and the mirror follows on the next tick.
/// The authority is the stored topology (`stale::pruned`), so an instance whose installed topology
/// lags writes nothing.
async fn prune_stale_overrides(state: &AppState) {
    let leaves = state.shards.prefixes();
    let mirror = state.ownership.view();
    let stale = mirror
        .overrides
        .keys()
        .any(|prefix| !leaves.shards.leaves.contains_key(prefix));
    if stale && super::stale::prune(&state.fleet, &*state.data_store).await {
        tracing::info!("overrides: a beat dropped the entries that name no leaf");
    }
}

fn reserved_by(live: Option<&crate::topology::intent::Live>, instance: &str) -> u32 {
    let ours = live.is_some_and(|live| live.kind == "split" && live.owner == instance);
    if ours { 2 } else { 0 }
}

/// The smoothed request and CPU rates, the last beat's read-memory
/// refusals and their streak, and the previous reading, so each beat's
/// rates and refusals span exactly one beat.
#[derive(Debug)]
struct Sampler {
    at: Instant,
    ops: u64,
    cpu_secs: f64,
    rps: f64,
    cpu_pct: f64,
    /// The read-memory refusal counter at the previous reading.
    refusals: u64,
    /// Refusals since the previous reading.
    refused: u64,
    /// Consecutive readings that each counted a refusal.
    refusal_beats: u32,
    /// Each owned shard's streams' tails at the last reading (S5's hot entity).
    top: shard_load::TopStreams,
}

impl Sampler {
    fn starting(at: Instant, ops: u64, cpu_secs: f64, refusals: u64) -> Self {
        Sampler {
            at,
            ops,
            cpu_secs,
            rps: 0.0,
            cpu_pct: 0.0,
            refusals,
            refused: 0,
            refusal_beats: 0,
            top: shard_load::TopStreams::default(),
        }
    }

    /// Fold the reading taken at `at` (the admitted-operation counter, the
    /// process CPU seconds and the read-memory refusal counter) into the
    /// smoothed rates and the refusal streak.
    fn observe(&mut self, at: Instant, ops: u64, cpu_secs: f64, refusals: u64) {
        let secs = at.duration_since(self.at).as_secs_f64().max(0.001);
        self.rps = ewma(self.rps, ops.saturating_sub(self.ops) as f64 / secs);
        self.cpu_pct = ewma(
            self.cpu_pct,
            ((cpu_secs - self.cpu_secs) / secs * 100.0).max(0.0),
        );
        self.refused = refusals.saturating_sub(self.refusals);
        self.refusal_beats = if self.refused > 0 {
            self.refusal_beats.saturating_add(1)
        } else {
            0
        };
        (self.at, self.ops, self.cpu_secs, self.refusals) = (at, ops, cpu_secs, refusals);
    }

    fn heartbeat(&self, state: &AppState, instance: &str) -> Heartbeat {
        let engines = state.shards.engines_by_prefix();
        let (_, wedge_max_ms) = worst_wedge(
            engines
                .iter()
                .map(|(prefix, engine)| (prefix.clone(), engine.wedge_ms())),
        );
        // An engine whose timing ring is poisoned may hold a half-recorded
        // wait, so its samples are left out.
        let waits: Vec<(i64, u32)> = engines
            .iter()
            .filter_map(|(_, engine)| engine.timings.lock().ok())
            .flat_map(|timings| {
                timings
                    .iter()
                    .map(|group| (group.ts_ms, group.durable_wait_us))
                    .collect::<Vec<_>>()
            })
            .collect();
        // Active requests only: parked waits never ask for servers (M1).
        let (inflight, inflight_peak) = state.admission.swap_active_peak();
        let (wal_put_p50_ms, wal_put_p99_ms, out_inflight, out_inflight_peak) =
            crate::store_timing::heartbeat_summary();
        let (store_read_p50_ms, store_read_p99_ms) = crate::store_timing::store_read_summary();
        let residents: Vec<u64> = engines
            .iter()
            .map(|(_, engine)| engine.resident_streams() as u64)
            .collect();
        let ts_ms = state.fleet.standing().beat_stamp();
        // The sequence first: a beat numbered from the drain's first on
        // reads the drain that began before its number was taken.
        let seq = state.fleet.standing().next_beat();
        let handle_max = state.config.cli.handle_max_resident;
        let shard_loads =
            shard_load::of_engines(&engines, handle_max, ts_ms, ACK_WINDOW_MS, &self.top);
        Heartbeat {
            instance: instance.to_string(),
            ts_ms,
            rps: tenths(self.rps),
            ack_p50_ms: recent_p50_ms(waits, ts_ms),
            cpu_pct: tenths(self.cpu_pct),
            inflight,
            inflight_peak,
            rss_mb: megabytes(rss_bytes()),
            non_movable_rss_mb: megabytes(
                crate::runtime::non_movable_telemetry_cache_excess_bytes(&state.config) as u64,
            ),
            wal_put_p50_ms,
            wal_put_p99_ms,
            out_inflight,
            out_inflight_peak,
            refusals: self.refused,
            refusal_beats: self.refusal_beats,
            cached_streams: state.registry.cache_len() as u64,
            resident_streams: residents.iter().sum(),
            resident_streams_max_shard: residents.iter().copied().max().unwrap_or(0),
            tracked_projects: state.quotas.stats().0 as u64,
            store_read_p50_ms,
            store_read_p99_ms,
            split_demand: state.fleet.standing().split_demand(),
            split_refused: state.fleet.standing().split_refused().map(str::to_owned),
            shards_resident: state.fleet.standing().shards_resident(),
            topology_decision: state.fleet.standing().topology_decision(),
            owned_shards: engines.into_iter().map(|(prefix, _)| prefix).collect(),
            draining: state.fleet.standing().draining(),
            absorb_lag_max_secs: state.shards.stall_max_secs(),
            wedge_max_ms,
            url: state.config.fleet.self_url.clone(),
            boot_id: state.runtime.identity.boot_id.clone(),
            progress_age_ms: state.fleet.standing().progress_age_ms(),
            withdrawn: state.withdrawal(),
            seq,
            viewed: left_out(state),
            topology_intent: None,
            reserved_shards: 0,
            split_sustain_secs: state.config.cli.shard_split_sustain_secs,
            shard_loads,
        }
    }
}

/// The draining beats this runtime's published view read, less any whose
/// instance the view still holds (the ring's fallback can): read before the
/// ring, so a view published in between can only hold an entry back.
fn left_out(state: &AppState) -> standing::Viewed {
    let mut viewed = state.fleet.standing().viewed();
    let ring = state.ownership.ring_active();
    viewed.retain(|instance, _| !ring.contains(instance));
    viewed
}

impl AppState {
    /// Why this runtime takes no new ownership, instance-wide; `None` while
    /// it may. It is the readiness verdict: a supervisor that is stopping
    /// (a planned drain's only once it is announced) or lost a Critical loop,
    /// or a shard directory that reports a cell failure, never opened a
    /// shard, or could not close one.
    pub(super) fn withdrawal(&self) -> Option<String> {
        let tasks = self.tasks.readiness_reason();
        if tasks.as_deref() == Some(crate::tasks::DRAINING) {
            // A cell failure says more than the drain that is under way. Until the drain is
            // announced it withdraws nothing itself: it is handing its shards off, giver first,
            // and its peers must keep counting it until it holds none (F6's drain addendum, the
            // ratification's X1). `/health` answers `runtime draining` from the signal on.
            let announced = self.fleet.standing().draining().then_some(tasks).flatten();
            return self.shards.unready_reason().or(announced);
        }
        tasks.or_else(|| self.shards.unready_reason())
    }

    /// This runtime's own maintenance pressure as its rebalancer judges it
    /// at the tick: the most wedged shard it serves (prefix, ms) and its
    /// effective lag in seconds.
    pub(crate) fn fleet_pressure(&self) -> (String, i64, u64) {
        // A source of the live topology intent, or a shielded half, is never a lag move's shard
        // (S4-DESIGN §4.4; Addendum 13 (2)).
        let sources = self.fleet.standing().unmovable();
        let engines = self.shards.engines_by_prefix().into_iter();
        let (wedge_prefix, wedge_max_ms) = wedge_of(
            engines.map(|(prefix, engine)| (prefix, engine.wedge_ms())),
            &sources,
        );
        let stall = movable_stall_max_secs(&self.shards.shard_stalls(), &sources);
        let lag = effective_lag_secs(stall, wedge_max_ms);
        (wedge_prefix, wedge_max_ms, lag)
    }

    /// The shard the lag move gives up: the most stalled shard this runtime holds (possession
    /// first, keyed by the shard whose sealer stalls, never re-derived from a stream hash), else,
    /// with no committed backlog anywhere (shed before commit), the wedged one `fleet_pressure`
    /// named. A source of the live topology intent, or a shielded half, is never it (S4-DESIGN
    /// §4.4; Addendum 13 (2)).
    pub(crate) fn lag_victim(&self, wedge_prefix: &str, wedge_max_ms: i64) -> Option<String> {
        let held = self.shards.held_prefixes();
        let sources = self.fleet.standing().unmovable();
        let wedge = (wedge_prefix, wedge_max_ms);
        lag_victim_of(&self.shards.shard_stalls(), held, &sources, wedge)
    }
}

/// The largest maintenance stall among shards not named in `sources` (live intent sources or
/// shielded merge halves), so an unmovable shard's stall cannot trigger a lag move of a healthy
/// peer.
fn movable_stall_max_secs(stalls: &[(String, u64)], sources: &[String]) -> u64 {
    stalls
        .iter()
        .filter(|(prefix, _)| !sources.iter().any(|source| source == prefix))
        .map(|(_, secs)| *secs)
        .max()
        .unwrap_or(0)
}

/// `AppState::lag_victim` over its reads: the most stalled of the `held` shards (`stalls` by
/// prefix, strictly positive) that no live intent names among its `sources`, else the wedged
/// shard `(prefix, ms)` when it is wedged, named and no source either. When a movable wedged
/// shard's wedge seconds exceed the worst movable stall, the wedged shard wins.
fn lag_victim_of(
    stalls: &[(String, u64)],
    held: Vec<String>,
    sources: &[String],
    (wedge_prefix, wedge_max_ms): (&str, i64),
) -> Option<String> {
    let movable = |prefix: &str| !sources.iter().any(|source| source == prefix);
    let served: Vec<String> = held.into_iter().filter(|p| movable(p)).collect();
    let stalled: Vec<(String, u64)> = stalls
        .iter()
        .filter(|(_, secs)| *secs > 0)
        .cloned()
        .collect();
    let best_stall = stalled
        .iter()
        .filter(|(p, _)| served.iter().any(|s| s == p))
        .map(|(_, secs)| *secs)
        .max()
        .unwrap_or(0);
    let wedged = wedge_max_ms > 0 && !wedge_prefix.is_empty() && movable(wedge_prefix);
    let wedge_secs = u64::try_from(wedge_max_ms / 1000).unwrap_or(0);
    if wedged && wedge_secs > best_stall {
        return Some(wedge_prefix.to_owned());
    }
    super::pick_victim_shard(&stalled, &served).or_else(|| wedged.then(|| wedge_prefix.to_owned()))
}

/// `AppState::fleet_pressure`'s pick: the most wedged shard of `wedges` that no live intent names
/// among its `sources` (S4-DESIGN §4.4), `("", 0)` when there is none.
fn wedge_of(wedges: impl Iterator<Item = (String, i64)>, sources: &[String]) -> (String, i64) {
    worst_wedge(wedges.filter(|(prefix, _)| !sources.contains(prefix)))
}

/// The most wedged shard of `wedges` (prefix, blocked commit write or stale
/// durability in ms), `("", 0)` when there is none.
fn worst_wedge(wedges: impl Iterator<Item = (String, i64)>) -> (String, i64) {
    wedges.max_by_key(|(_, wedge)| *wedge).unwrap_or_default()
}

/// A shard host's lag as the rebalancer judges it: the longest sealer
/// stall or the wedge, whichever is longer. A backpressured shard sheds
/// appends before they commit, so a wedge never shows as absorb lag.
fn effective_lag_secs(absorb_lag_secs: u64, wedge_ms: i64) -> u64 {
    absorb_lag_secs.max(u64::try_from(wedge_ms / 1000).unwrap_or(0))
}

/// The median durable wait (ms, to a tenth) of the commits in `waits`
/// (commit time, wait in µs) recorded within `ACK_WINDOW_MS` of `now_ms`.
fn recent_p50_ms(waits: Vec<(i64, u32)>, now_ms: i64) -> f64 {
    let cutoff = now_ms - ACK_WINDOW_MS;
    let mut recent: Vec<u32> = waits
        .into_iter()
        .filter(|(ts_ms, _)| *ts_ms >= cutoff)
        .map(|(_, wait_us)| wait_us)
        .collect();
    recent.sort_unstable();
    recent
        .get(recent.len() / 2)
        .map_or(0.0, |wait_us| tenths(f64::from(*wait_us) / 1000.0))
}

/// The fleet's smoothing: a first reading is taken as is.
fn ewma(previous: f64, reading: f64) -> f64 {
    if previous == 0.0 {
        reading
    } else {
        previous * 0.6 + reading * 0.4
    }
}

/// The refusals more instances could relieve, since boot: admission's and
/// the project tracker's.
pub(crate) fn instance_refusals(state: &AppState) -> u64 {
    state
        .admission
        .instance_refusals()
        .saturating_add(state.quotas.tracker_refusals())
}

fn megabytes(bytes: u64) -> f64 {
    tenths(bytes as f64 / 1_048_576.0)
}

fn tenths(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

#[cfg(test)]
mod tests {
    use super::{
        ACK_WINDOW_MS, Sampler, effective_lag_secs, ewma, lag_victim_of, megabytes,
        movable_stall_max_secs, recent_p50_ms, tenths, wedge_of, worst_wedge,
    };
    use std::time::{Duration, Instant};

    /// The lag move gives up the most stalled held shard that is no live intent's source; with
    /// none, the wedged shard while it is wedged (`ms > 0`), named and no source; else nothing.
    #[test]
    fn the_lag_victim_is_never_a_live_intents_source() {
        let names = |list: &[&str]| list.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
        let stalls = vec![("a".to_owned(), 5), ("b".to_owned(), 9)];
        let held = names(&["a", "b"]);
        let some = |p: &str| Some(p.to_owned());
        assert_eq!(
            lag_victim_of(&stalls, held.clone(), &[], ("w", 1)),
            some("b")
        );
        assert_eq!(
            lag_victim_of(&stalls, held.clone(), &names(&["b"]), ("w", 1)),
            some("a")
        );
        let both = names(&["a", "b"]);
        assert_eq!(lag_victim_of(&stalls, held, &both, ("w", 1)), some("w"));
        assert_eq!(lag_victim_of(&stalls, Vec::new(), &[], ("w", 1)), some("w"));
        assert_eq!(lag_victim_of(&stalls, Vec::new(), &[], ("w", 0)), None);
        assert_eq!(lag_victim_of(&stalls, Vec::new(), &[], ("", 1)), None);
        assert_eq!(
            lag_victim_of(&stalls, Vec::new(), &names(&["w"]), ("w", 1)),
            None
        );
    }

    #[test]
    fn zero_stall_shards_are_never_picked_as_lag_victims_over_a_wedge_or_unmovable_source() {
        let names = |list: &[&str]| list.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
        // Healthy zero-stall shards must not shadow a wedged shard.
        let zero_stalls = vec![("a".to_owned(), 0), ("b".to_owned(), 0)];
        assert_eq!(
            lag_victim_of(&zero_stalls, names(&["a", "b"]), &[], ("a", 65_000)),
            Some("a".to_owned())
        );
        // An unmovable stalled source with a healthy peer must yield no victim or pressure.
        let src_stalled = vec![("src".to_owned(), 90), ("healthy".to_owned(), 0)];
        assert_eq!(movable_stall_max_secs(&src_stalled, &names(&["src"])), 0);
        assert_eq!(movable_stall_max_secs(&src_stalled, &[]), 90);
        assert_eq!(
            lag_victim_of(
                &src_stalled,
                names(&["src", "healthy"]),
                &names(&["src"]),
                ("", 0),
            ),
            None
        );
        // A higher wedge beats a smaller movable stall; equal stall keeps the stalled shard.
        let minor_stall = vec![("a".to_owned(), 5), ("b".to_owned(), 0)];
        assert_eq!(
            lag_victim_of(&minor_stall, names(&["a", "b"]), &[], ("b", 65_000)),
            Some("b".to_owned())
        );
        assert_eq!(
            lag_victim_of(&minor_stall, names(&["a", "b"]), &[], ("b", 5_000)),
            Some("a".to_owned())
        );
        // Unmovable source stall does not block a movable wedge, and an unmovable wedge
        // never preempts a movable stalled shard.
        let mixed = vec![("src".to_owned(), 90), ("a".to_owned(), 5)];
        assert_eq!(
            lag_victim_of(
                &mixed,
                names(&["src", "a"]),
                &names(&["src"]),
                ("w", 65_000)
            ),
            Some("w".to_owned())
        );
        assert_eq!(
            lag_victim_of(
                &mixed,
                names(&["src", "a"]),
                &names(&["src"]),
                ("src", 65_000)
            ),
            Some("a".to_owned())
        );
    }

    #[test]
    fn each_beat_rates_one_beat_and_smooths_after_the_first() {
        let start = Instant::now();
        let mut sampler = Sampler::starting(start, 1_000, 10.0, 0);
        sampler.observe(start + Duration::from_secs(2), 1_100, 11.0, 0);
        assert_eq!((sampler.rps, sampler.cpu_pct), (50.0, 50.0));
        sampler.observe(start + Duration::from_secs(4), 1_300, 11.0, 0);
        assert_eq!((sampler.rps, sampler.cpu_pct), (70.0, 30.0));
    }

    /// Each beat publishes the refusals since the previous one, and how many
    /// beats in a row each counted one: the streak a peer that reads one beat
    /// in three judges whole.
    #[test]
    fn each_beat_counts_its_refusals_and_their_streak() {
        let start = Instant::now();
        let mut sampler = Sampler::starting(start, 0, 0.0, 5);
        let mut beats = Vec::new();
        for (beat, refusals) in [(1, 5), (2, 7), (3, 8), (4, 12), (5, 12), (6, 13)] {
            sampler.observe(start + Duration::from_secs(2 * beat), 0, 0.0, refusals);
            beats.push((sampler.refused, sampler.refusal_beats));
        }
        assert_eq!(beats, [(0, 0), (2, 1), (1, 2), (4, 3), (0, 0), (1, 1)]);
    }

    #[test]
    fn the_worst_wedge_names_its_shard() {
        let wedges = [("a", 5), ("b", 9), ("c", 0)].map(|(prefix, ms)| (prefix.to_string(), ms));
        assert_eq!(worst_wedge(wedges.into_iter()), ("b".to_string(), 9));
        assert_eq!(worst_wedge(std::iter::empty()), (String::new(), 0));
    }

    /// The wedge the lag move may name is never a live intent's source, however wedged it is: the
    /// most wedged of the others is, and with every shard a source there is none.
    #[test]
    fn the_pressures_wedge_is_never_a_live_intents_source() {
        let wedges = || {
            [("a", 5), ("src", 9)]
                .map(|(p, ms)| (p.to_owned(), ms))
                .into_iter()
        };
        let names = |list: &[&str]| list.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
        assert_eq!(wedge_of(wedges(), &names(&["src"])), ("a".to_owned(), 5));
        assert_eq!(wedge_of(wedges(), &[]), ("src".to_owned(), 9));
        assert_eq!(
            wedge_of(wedges(), &names(&["a", "src"])),
            (String::new(), 0)
        );
    }

    #[test]
    fn a_wedge_counts_as_lag_in_whole_seconds() {
        assert_eq!(effective_lag_secs(3, 7_999), 7);
        assert_eq!(effective_lag_secs(9, 7_999), 9);
        assert_eq!(effective_lag_secs(3, -5_000), 3);
    }

    #[test]
    fn the_ack_median_covers_only_the_window() {
        let now = 100_000;
        // The stale sample and the window's edge each move the median.
        let waits = vec![
            (now - ACK_WINDOW_MS - 1, 900_000),
            (now - ACK_WINDOW_MS, 1_000),
            (now, 3_000),
            (now - 1, 5_000),
        ];
        assert_eq!(recent_p50_ms(waits, now), 3.0);
        let even = vec![(now, 1_000), (now, 2_000), (now, 3_000), (now, 4_000)];
        assert_eq!(recent_p50_ms(even, now), 3.0, "the upper median");
        assert_eq!(recent_p50_ms(Vec::new(), now), 0.0);
    }

    #[test]
    fn readings_are_published_to_a_tenth() {
        assert_eq!(ewma(0.0, 7.0), 7.0);
        assert_eq!(ewma(10.0, 20.0), 14.0);
        assert_eq!(megabytes(3 * 1_048_576 + 104_858), 3.1);
        assert_eq!(tenths(1.26), 1.3);
    }
}
