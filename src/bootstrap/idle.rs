//! The supervised idle release: once the instance has been quiet, it lets go
//! of its SlateDB block caches and its postings slices, so the memory a load
//! left behind returns to the OS instead of holding the instance near its shed
//! line (Q0). The next read refills what it needs.
use super::AppState;
use crate::admission::AdmissionController;
use crate::quota::QuotaRegistry;
use crate::registry::Registry;
use crate::runtime::{MonotonicNow, RuntimeCaps};
use crate::shard_directory::ShardDirectory;
use crate::tasks::{Cancellation, Policy, TaskResult, TaskSupervisor};
use std::sync::Arc;
use std::time::Duration;

/// How often the loop reads the instance.
const TICK: Duration = Duration::from_secs(2);
/// Quiet needed before a release: no data-plane request arrived. It is two to
/// four times any client long-poll or heartbeat cadence, and a measured drain
/// settles about 90 s after its backlog is absorbed (Q0 PROFILE §4).
const QUIET: Duration = Duration::from_secs(120);
/// Bytes written into the released caches (trailing compactions, the server's
/// own telemetry flushes) that earn another release while still quiet.
const REFILL_FLOOR: u64 = 1 << 20;
/// Bytes still owed to the history partitions below which the drain has
/// ended. Under `ABSORB_AGE_SECS=60` the server's own telemetry appends stay
/// owed for up to a minute at idle (760-3,066 bytes at almost every tick in
/// the Q0 rig's F3 posture), which would hold the release until a tick lands
/// in the instant after an absorb pass. A backlog this small costs the
/// absorber a handful of reads after a release.
const DRAINED: u64 = 1 << 20;
/// The least time between two releases in one quiet period.
const RERELEASE_AFTER: Duration = Duration::from_secs(60);
/// After a release, allocator collect rounds at +0, +30 and +60 s: the first
/// returns most of the freed pages, the later ones what trailing frees left
/// (Q0 PROFILE §4d: 1-7 MiB more).
const COLLECT_ROUNDS: u32 = 3;
const COLLECT_EVERY: Duration = Duration::from_secs(30);
/// The least time between two releases under memory pressure (RSS over the
/// shed line, quiet or not): the caches refill from the store between them.
const PRESSURE_RELEASE_AFTER: Duration = Duration::from_secs(30);
/// The least time between two warm trims below the shed line (expired
/// descriptor sweep + allocator collect, keeping warm block caches intact).
const WARM_TRIM_AFTER: Duration = Duration::from_secs(30);
/// How often the loop sweeps idle container quota trackers past
/// `IDLE_EVICT_MS`, so idle cells drop stale occupancy and unblock scale-in.
const QUOTA_SWEEP_EVERY: Duration = Duration::from_secs(60);

/// One tick's reading of the instance.
#[derive(Clone, Copy, Debug)]
struct Reading {
    now: MonotonicNow,
    /// Data-plane requests (`/v1/stream*`) that have arrived since boot.
    arrivals: u64,
    /// Requests in flight that are not parked in a wait.
    active: i64,
    /// Bytes the absorber still owes the history partitions.
    unabsorbed: u64,
    /// Bytes inserted into the caches since they were last released.
    refilled: u64,
    /// The sampled RSS is over a set shed line: writes are being shed.
    over_line: bool,
    /// The sampled RSS is at or above three quarters of a set shed line.
    warm_trim: bool,
    /// Resident open shards on this instance.
    open_shards: usize,
}

/// When to release, as a pure function of successive readings.
#[derive(Debug)]
struct IdlePolicy {
    arrivals: u64,
    quiet_since: MonotonicNow,
    /// The last release in the current quiet period.
    released_at: Option<MonotonicNow>,
    /// The last release, and the collect rounds requested since.
    collecting: Option<(MonotonicNow, u32)>,
    /// The last release under memory pressure.
    pressed_at: Option<MonotonicNow>,
    /// The last warm trim below the shed line.
    warm_trimmed_at: Option<MonotonicNow>,
    /// Resident open shards seen on the previous reading.
    open_shards: usize,
    /// An open shard closed since the last warm trim ran.
    shard_closed: bool,
    /// The last periodic idle quota-tracker sweep.
    quota_swept_at: MonotonicNow,
}

impl IdlePolicy {
    fn new(first: &Reading) -> Self {
        Self {
            arrivals: first.arrivals,
            quiet_since: first.now,
            released_at: None,
            collecting: None,
            pressed_at: None,
            warm_trimmed_at: None,
            open_shards: first.open_shards,
            shard_closed: false,
            quota_swept_at: first.now,
        }
    }

    /// Whether the caches are released for memory pressure at `reading`:
    /// RSS is at or above the pressure-release line (95% of a set shed line,
    /// before write shedding begins above the line), and no pressure release
    /// came in the last `PRESSURE_RELEASE_AFTER`. Quiet or not: memory
    /// pressure must lower what the instance holds, and the caches are the
    /// memory it can let go of at once.
    fn pressure_release_due(&mut self, reading: &Reading) -> bool {
        let due = reading.over_line
            && self
                .pressed_at
                .is_none_or(|at| reading.now.since(at) >= PRESSURE_RELEASE_AFTER);
        if due {
            self.pressed_at = Some(reading.now);
        }
        due
    }

    /// Whether expired descriptors are swept and empty allocator pages
    /// collected below the shed line at `reading`, keeping the warm block
    /// caches intact: RSS is at or above three quarters of a set shed line
    /// or an open shard closed since the last warm trim, and no warm trim
    /// ran in the last `WARM_TRIM_AFTER`. Over the shed line
    /// `pressure_release_due` handles it instead.
    fn warm_trim_due(&mut self, reading: &Reading) -> bool {
        if reading.open_shards < self.open_shards {
            self.shard_closed = true;
        }
        self.open_shards = reading.open_shards;
        let due = !reading.over_line
            && (reading.warm_trim || self.shard_closed)
            && self
                .warm_trimmed_at
                .is_none_or(|at| reading.now.since(at) >= WARM_TRIM_AFTER);
        if due {
            self.warm_trimmed_at = Some(reading.now);
            self.shard_closed = false;
        }
        due
    }

    /// Whether the caches are released at `reading`. An arrival starts a new
    /// quiet period. A release needs `QUIET` of it with no request active and
    /// the absorb backlog drained (below `DRAINED`), so a drain holds it back
    /// until it ends. One
    /// release per quiet period, and another only once `REFILL_FLOOR` bytes
    /// were written back and `RERELEASE_AFTER` has passed.
    fn release_due(&mut self, reading: &Reading) -> bool {
        if self.arrived(reading) {
            return false;
        }
        if reading.active > 0
            || reading.unabsorbed >= DRAINED
            || reading.now.since(self.quiet_since) < QUIET
        {
            return false;
        }
        let due = self.released_at.is_none_or(|at| {
            reading.refilled >= REFILL_FLOOR && reading.now.since(at) >= RERELEASE_AFTER
        });
        if due {
            self.released_at = Some(reading.now);
            self.collecting = Some((reading.now, 0));
        }
        due
    }

    /// Starts a new quiet period when a data-plane request arrived since the
    /// last reading, which ends the last release's collect rounds. Whether
    /// one did.
    fn arrived(&mut self, reading: &Reading) -> bool {
        if reading.arrivals == self.arrivals {
            return false;
        }
        self.arrivals = reading.arrivals;
        self.quiet_since = reading.now;
        self.released_at = None;
        self.collecting = None;
        true
    }

    /// Whether an allocator collect round is requested at `now`: rounds at
    /// `COLLECT_EVERY` steps from the last release, `COLLECT_ROUNDS` of them.
    /// An arrival ends them (`arrived`), so no round holds the workers
    /// that serve resumed traffic.
    fn collect_due(&mut self, now: MonotonicNow) -> bool {
        let Some((released, rounds)) = self.collecting else {
            return false;
        };
        let due = rounds < COLLECT_ROUNDS && now.since(released) >= COLLECT_EVERY * rounds;
        if due {
            self.collecting = Some((released, rounds + 1));
        }
        due
    }

    /// Whether idle container quota trackers are swept at `now`: once every
    /// `QUOTA_SWEEP_EVERY` regardless of traffic, so stale entries past
    /// `IDLE_EVICT_MS` do not keep fleet occupancy high once load stops.
    fn quota_sweep_due(&mut self, now: MonotonicNow) -> bool {
        let due = now.since(self.quota_swept_at) >= QUOTA_SWEEP_EVERY;
        if due {
            self.quota_swept_at = now;
        }
        due
    }
}

struct IdleTargets {
    admission: AdmissionController,
    shards: ShardDirectory,
    runtime: RuntimeCaps,
    registry: Arc<Registry>,
    quotas: QuotaRegistry,
}

/// Starts the `idle-release` loop under `tasks`, over the instance's
/// admission, shards and runtime. Losing it costs memory hygiene, not
/// service; a refused spawn (only while stopping) is logged.
pub(crate) fn start(state: &AppState, tasks: &TaskSupervisor) {
    // The idle release owns the descriptor cache's memory: it sizes the
    // retained tier its sweeps fill (`REGISTRY_RETAIN_MB`) before it runs.
    state
        .registry
        .set_retain_budget(state.config.registry_retain_bytes());
    state
        .shards
        .topology_ops()
        .attach_caches(state.runtime.shared_cache.clone(), state.registry.clone());
    let targets = IdleTargets {
        admission: state.admission.clone(),
        shards: state.shards.clone(),
        runtime: state.runtime.clone(),
        registry: state.registry.clone(),
        quotas: state.quotas.clone(),
    };
    if let Err(rejected) = tasks.spawn("idle-release", Policy::Noncritical, move |cancel| {
        run(targets, cancel)
    }) {
        tracing::warn!("idle-release not spawned: {rejected:?}");
    }
}

async fn run(targets: IdleTargets, cancel: Cancellation) -> TaskResult {
    let mut policy = IdlePolicy::new(&read(&targets.admission, &targets.shards, &targets.runtime));
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return TaskResult::Done,
            _ = targets.runtime.clock.sleep(TICK) => {}
        }
        let reading = read(&targets.admission, &targets.shards, &targets.runtime);
        if policy.release_due(&reading) {
            tokio::select! {
                _ = cancel.cancelled() => return TaskResult::Done,
                () = flush_memtables(&targets.shards) => {}
            }
            // A request that arrived during the flush ends the quiet period,
            // and with it this release and its collect rounds.
            if !policy.arrived(&read(&targets.admission, &targets.shards, &targets.runtime)) {
                release(&targets.runtime, &targets.registry, "idle").await;
            }
        }
        // Under load the workers are not held for a collect: each collects
        // its empty pages at its next park.
        if policy.pressure_release_due(&reading) {
            release(&targets.runtime, &targets.registry, "memory pressure").await;
            super::allocator::request_collect();
        }
        if policy.warm_trim_due(&reading) {
            warm_trim(&targets.registry, &targets.quotas, reading.open_shards).await;
        }
        if policy.quota_sweep_due(reading.now) {
            let evicted = targets.quotas.sweep_idle(crate::shard::now_ms());
            tracing::debug!(evicted, "swept idle container quota trackers");
        }
        if policy.collect_due(reading.now) {
            collect_allocator_pages().await;
        }
    }
}

/// Request a mimalloc collection round and run it on every worker of both the
/// service and SlateDB runtimes so freed pages return to the OS promptly.
pub(crate) async fn collect_allocator_pages() {
    super::allocator::request_collect();
    super::allocator::collect_on_every_worker(&tokio::runtime::Handle::current()).await;
    super::allocator::collect_on_every_worker(super::slatedb_runtime().handle()).await;
}

fn read(
    admission: &AdmissionController,
    shards: &ShardDirectory,
    runtime: &RuntimeCaps,
) -> Reading {
    let rss_mb = admission.rss_mb();
    let line_mb = admission.rss_shed_mb();
    Reading {
        now: runtime.clock.monotonic(),
        arrivals: admission.data_plane_arrivals(),
        active: admission.active(),
        unabsorbed: crate::backpressure::snapshot(shards).unabsorbed_bytes_instance,
        refilled: [&runtime.shared_cache, &runtime.telemetry.cache]
            .map(|cache| cache.inserted_bytes())
            .iter()
            .sum(),
        over_line: at_pressure_release_line(rss_mb, line_mb),
        warm_trim: at_warm_trim_line(rss_mb, line_mb),
        open_shards: shards.open_count(),
    }
}

/// Whether a sampled RSS of `rss_mb` is at or above the pressure-release line
/// (95% of a set shed line `line_mb`, releasing block caches before write
/// shedding begins strictly above `line_mb`; for small lines `< 20` without a
/// 5% margin, strictly above `line_mb`; 0: no line).
fn at_pressure_release_line(rss_mb: u64, line_mb: u64) -> bool {
    line_mb > 0
        && (rss_mb > line_mb
            || (line_mb >= 20 && u128::from(rss_mb) * 20 >= u128::from(line_mb) * 19))
}

/// Whether a sampled RSS of `rss_mb` is at or above three quarters of a set
/// shed line `line_mb` (0: no line), where warm pre-shed trimming begins.
fn at_warm_trim_line(rss_mb: u64, line_mb: u64) -> bool {
    line_mb > 0 && u128::from(rss_mb) * 4 >= u128::from(line_mb) * 3
}

/// Sweeps expired registry descriptors and collects empty allocator pages
/// without releasing the warm block caches. The HTTP runtime's workers are not
/// held (each collects on its next park and the running thread collects here);
/// the storage runtime's workers are collected explicitly so a parked worker
/// does not hold closed-shard pages.
async fn warm_trim(registry: &Registry, quotas: &QuotaRegistry, open_shards: usize) {
    let descriptors = registry.sweep_cache();
    let retained_freed = registry
        .trim_retained_async(registry.retain_budget() / 2)
        .await;
    let quota_trackers = quotas.sweep_idle(crate::shard::now_ms());
    super::allocator::request_collect();
    super::allocator::collect_if_requested();
    super::allocator::collect_on_every_worker(super::slatedb_runtime().handle()).await;
    tracing::info!(
        descriptor_slots = descriptors,
        retained_freed,
        quota_trackers,
        open_shards,
        "warm-trimmed expired descriptors and collected allocator pages"
    );
}

#[cfg(test)]
pub(crate) fn collect_round_for_tests() -> u64 {
    super::allocator::current_round()
}

#[cfg(test)]
pub(crate) async fn storage_worker_rounds_for_tests() -> Vec<u64> {
    super::allocator::rounds_seen_on_every_worker(super::slatedb_runtime().handle())
        .await
        .into_iter()
        .map(|(_, round)| round)
        .collect()
}

/// Seals every open shard (layout 6): its unsealed pages go to a segment
/// object and its memtable to an L0 table after an awaited WAL flush, so
/// what the queue sweeper and the billing drain wrote once appends stopped
/// does not stay in memory at idle. The seal runs before the caches are
/// emptied, so the blocks it caches on write go with them. A shard whose
/// seal fails keeps its memtable and its unsealed pages; its sealer retries.
async fn flush_memtables(shards: &ShardDirectory) {
    for engine in shards.engines() {
        if let Err(error) = engine.seal_requested().await {
            tracing::warn!(shard = %engine.prefix, "idle: seal failed: {error}");
        }
    }
}

/// Releases the two block caches and sweeps the registry's stale
/// descriptor slots, at idle or under memory pressure (`why`); the release
/// is tested after a quiet period and beside live keyed reads, appends and
/// installs (DST `idle_release`).
async fn release(runtime: &RuntimeCaps, registry: &Registry, why: &'static str) {
    let shared = runtime.shared_cache.release();
    let telemetry = runtime.telemetry.cache.release();
    let descriptors = registry.sweep_cache();
    let retained_freed = registry.trim_retained_async(0).await;
    // The byte counts are what writes inserted into each released generation
    // since the release before it (evicted entries included), not what it
    // held: foyer does not expose its usage.
    tracing::info!(
        release = runtime.shared_cache.releases(),
        shared_inserted_bytes = shared,
        telemetry_inserted_bytes = telemetry,
        descriptor_slots = descriptors,
        retained_freed,
        why,
        "released the block caches"
    );
}

#[cfg(test)]
mod tests;
