//! Each SlateDB's metrics, by path: the sealer's memtable trigger counts in
//! SlateDB's own units (`spill::estimate`), from the counters SlateDB
//! records while it writes, and every database's request attribution
//! (`attribution`, served under each shard's `seal` in
//! `GET /v1/debug/timings`). The shard log builder (`keyspace::db_builder`)
//! and the telemetry databases (the usage rollup, the read spool) each get
//! one recorder, kept here by the database's path for the life of the
//! process, so a reopen of the same path records into the same recorder and
//! its counters keep counting (the sealer reads them as deltas). A path no
//! builder built has none.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use slatedb_common::metrics::{
    CounterFn, DefaultMetricsRecorder, GaugeFn, MetricValue, MetricsRecorder, UpDownCounterFn,
};

/// The gauge holding the shard log's memtable freeze size.
const FREEZE_BYTES: &str = "prisma_streams.shard_log.freeze_bytes";

struct SiteHandles {
    gets: Arc<dyn CounterFn>,
    calls: Arc<dyn CounterFn>,
}

/// One shard log's recorder and cached metric handles.
pub(crate) struct ShardLogMetrics {
    recorder: Arc<DefaultMetricsRecorder>,
    active: Arc<dyn UpDownCounterFn>,
    started: Arc<dyn CounterFn>,
    /// Serializes `(active, started)` transitions so `alone` is linearizable
    /// without snapshotting the entire recorder.
    call_state: Mutex<(u64, u64)>,
    sites: Mutex<BTreeMap<&'static str, SiteHandles>>,
    freeze: OnceLock<Arc<dyn GaugeFn>>,
}

impl ShardLogMetrics {
    fn new() -> Arc<Self> {
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let active =
            recorder.register_up_down_counter(CALL_SITES_ACTIVE, "call sites running", &[]);
        let started = recorder.register_counter(CALL_SITES_STARTED, "call sites started", &[]);
        Arc::new(Self {
            recorder,
            active,
            started,
            call_state: Mutex::new((0, 0)),
            sites: Mutex::new(BTreeMap::new()),
            freeze: OnceLock::new(),
        })
    }

    /// The recorder the shard log's builder takes.
    pub(crate) fn recorder(&self) -> Arc<dyn MetricsRecorder> {
        self.recorder.clone()
    }

    #[cfg(test)]
    pub(super) fn recorder_snapshot_for_test(&self) -> slatedb_common::metrics::Metrics {
        self.recorder.snapshot()
    }

    /// Record the size at which this shard log's SlateDB freezes its
    /// memtable by itself (`L0_SST_SIZE_BYTES`), for the sealer's memtable
    /// trigger (`seal::memtable_trigger`); the shard log builder records it.
    pub(crate) fn note_freeze_bytes(&self, bytes: usize) {
        let gauge = self.freeze.get_or_init(|| {
            self.recorder
                .register_gauge(FREEZE_BYTES, "the memtable size SlateDB freezes at", &[])
        });
        gauge.set(i64::try_from(bytes).unwrap_or(i64::MAX));
    }

    /// The freeze size the builder recorded, if it did.
    pub(crate) fn freeze_bytes(&self) -> Option<usize> {
        self.recorder
            .snapshot()
            .by_name(FREEZE_BYTES)
            .iter()
            .find_map(|m| match m.value {
                MetricValue::Gauge(v) => usize::try_from(v).ok(),
                _ => None,
            })
    }

    pub(super) fn site_handles(
        &self,
        site: &'static str,
    ) -> (Arc<dyn CounterFn>, Arc<dyn CounterFn>) {
        let mut sites = self.sites.lock().unwrap_or_else(PoisonError::into_inner);
        let handles = sites.entry(site).or_insert_with(|| {
            let labels = [("site", site)];
            let described = "a call site's reader GETs of its database's main store";
            SiteHandles {
                gets: self
                    .recorder
                    .register_counter(CALL_SITE_GETS, described, &labels),
                calls: self.recorder.register_counter(
                    CALL_SITE_CALLS,
                    "a call site's calls",
                    &labels,
                ),
            }
        });
        (handles.gets.clone(), handles.calls.clone())
    }

    /// Attribute this database's reads until the returned guard drops to
    /// `site` (S-gap step 0: telemetry SST GETs per call site).
    pub(crate) fn call_site(self: &Arc<Self>, site: &'static str) -> CallSite {
        let (started, alone) = {
            let mut state = self
                .call_state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.0 += 1;
            state.1 += 1;
            self.active.increment(1);
            self.started.increment(1);
            (state.1, state.0 == 1)
        };
        CallSite {
            metrics: self.clone(),
            site,
            gets: self.reader_gets(),
            started,
            alone,
        }
    }

    /// The reader's GETs of the database's main store: SlateDB's object-store
    /// request counter with `component=db`, `store_type=main`, `api=get`
    /// (SST blocks, indexes and filters, read by range, and the manifest a
    /// read may refresh; HEADs and LISTs are not reads of data).
    pub(crate) fn reader_gets(&self) -> u64 {
        let wanted = [
            ("component", "db"),
            ("store_type", "main"),
            ("op", "get"),
            ("api", "get"),
        ];
        self.recorder
            .snapshot()
            .by_name("slatedb.object_store.request_count")
            .iter()
            .filter(|m| {
                wanted
                    .iter()
                    .all(|(k, v)| m.labels.iter().any(|(lk, lv)| lk == k && lv == v))
            })
            .map(|m| match m.value {
                MetricValue::Counter(v) => v,
                _ => 0,
            })
            .sum()
    }

    /// Tests: a call site's (calls, reader GETs) so far.
    #[cfg(test)]
    pub(crate) fn call_site_counts(&self, site: &str) -> (u64, u64) {
        let of = |metric: &str| {
            self.recorder
                .snapshot()
                .by_name(metric)
                .iter()
                .filter(|m| m.labels.iter().any(|(k, v)| k == "site" && v == site))
                .map(|m| match m.value {
                    MetricValue::Counter(v) => v,
                    _ => 0,
                })
                .sum()
        };
        (of(CALL_SITE_CALLS), of(CALL_SITE_GETS))
    }

    /// A gauge's value now, summed over its labels (0 before SlateDB registers it).
    pub(crate) fn gauge(&self, metric: &str) -> i64 {
        self.recorder
            .snapshot()
            .by_name(metric)
            .iter()
            .map(|m| match m.value {
                MetricValue::Gauge(v) => v,
                _ => 0,
            })
            .sum()
    }

    /// The database's object-store requests so far by `component.api` (`db.get`, `db.head`,
    /// `compactor.put`, ...), every store type summed: an open's line counts them per kind.
    pub(crate) fn requests(&self) -> BTreeMap<String, u64> {
        let mut out = BTreeMap::new();
        for m in self
            .recorder
            .snapshot()
            .by_name("slatedb.object_store.request_count")
        {
            let label = |key: &str| {
                m.labels
                    .iter()
                    .find(|(k, _)| k == key)
                    .map_or("", |(_, v)| v.as_str())
            };
            if let MetricValue::Counter(v) = m.value {
                *out.entry(format!("{}.{}", label("component"), label("api")))
                    .or_default() += v;
            }
        }
        out
    }

    /// A counter's value now (0 before SlateDB registers it).
    pub(crate) fn counter(&self, metric: &str) -> u64 {
        self.recorder
            .snapshot()
            .by_name(metric)
            .iter()
            .map(|m| match m.value {
                MetricValue::Counter(v) => v,
                _ => 0,
            })
            .sum()
    }
}

/// The requests made between two of `requests`' counts, `kind=n` in key order, kinds that made
/// none left out.
pub(crate) fn requests_since(
    before: &BTreeMap<String, u64>,
    after: &BTreeMap<String, u64>,
) -> String {
    let made = after.iter().filter_map(|(kind, n)| {
        let since = n.saturating_sub(before.get(kind).copied().unwrap_or(0));
        (since > 0).then(|| format!("{kind}={since}"))
    });
    made.collect::<Vec<_>>().join(" ")
}

/// The counters `attribution` reports per database: its object-store
/// requests by component and API, its reads by kind, its block cache.
const ATTRIBUTED: [&str; 6] = [
    "slatedb.object_store.request_count",
    "slatedb.db.request_count",
    "slatedb.db_cache.access_count",
    "slatedb.db.sst_count",
    CALL_SITE_GETS,
    CALL_SITE_CALLS,
];

/// A call site's share of its database's reader GETs, by `site` (`overlap`
/// for calls that ran beside another call site of the same database). A
/// lower bound on the GETs the site causes: a block SlateDB's own tasks
/// fetch first (and the site then finds in flight or cached) counts outside
/// every site, in the database's residual.
const CALL_SITE_GETS: &str = "prisma_streams.call_site.sst_gets";
/// A call site's guarded calls, by `site` as `CALL_SITE_GETS`: a rollup
/// step counts its cursor read and its page apply, the outbox each of its
/// two pending scans.
const CALL_SITE_CALLS: &str = "prisma_streams.call_site.calls";
/// Call sites of the database running now, and started since boot.
const CALL_SITES_ACTIVE: &str = "prisma_streams.call_site.active";
const CALL_SITES_STARTED: &str = "prisma_streams.call_site.started";

/// One call of a database's attributed call site (`ShardLogMetrics::call_site`):
/// when it drops, the reader GETs of the database's main store since it
/// began go to its site, or to `overlap` when another call site of the same
/// database ran meanwhile. The compactor's and the collector's GETs carry
/// their own component and never count.
pub(crate) struct CallSite {
    metrics: Arc<ShardLogMetrics>,
    site: &'static str,
    gets: u64,
    started: u64,
    alone: bool,
}

impl Drop for CallSite {
    fn drop(&mut self) {
        let m = &self.metrics;
        let gets = m.reader_gets().saturating_sub(self.gets);
        let alone = {
            let mut state = m.call_state.lock().unwrap_or_else(PoisonError::into_inner);
            let alone = self.alone && state.1 == self.started;
            state.0 = state.0.saturating_sub(1);
            m.active.increment(-1);
            alone
        };
        let site = if alone { self.site } else { "overlap" };
        let (gets_counter, calls_counter) = m.site_handles(site);
        gets_counter.increment(gets);
        calls_counter.increment(1);
    }
}

/// Every database's request attribution, by path: each attributed counter
/// as `name{labels}` -> value, zeros left out (step 0 of the S-gap plan).
pub(crate) fn attribution() -> serde_json::Value {
    let logs: Vec<(String, Arc<ShardLogMetrics>)> = registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .map(|(path, m)| (path.clone(), m.clone()))
        .collect();
    let mut out = serde_json::Map::new();
    for (path, m) in logs {
        let mut counters = serde_json::Map::new();
        for metric in m.recorder.snapshot().all() {
            if !ATTRIBUTED.contains(&metric.name.as_str()) {
                continue;
            }
            let value = match metric.value {
                MetricValue::Counter(v) => v,
                MetricValue::Gauge(v) | MetricValue::UpDownCounter(v) => v.unsigned_abs(),
                _ => continue,
            };
            if value == 0 {
                continue;
            }
            let labels: Vec<String> = metric
                .labels
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            counters.insert(
                format!("{}{{{}}}", metric.name, labels.join(",")),
                value.into(),
            );
        }
        out.insert(path, serde_json::Value::Object(counters));
    }
    serde_json::Value::Object(out)
}

#[derive(Default)]
struct LogRegistry {
    // mt-lint: allow(name-keyed-map): keyed by shard log path, never by a stream or tenant identity
    by_path: BTreeMap<String, Arc<ShardLogMetrics>>,
}

impl LogRegistry {
    fn for_path(&mut self, path: &str) -> Arc<ShardLogMetrics> {
        self.by_path
            .entry(path.to_string())
            .or_insert_with(ShardLogMetrics::new)
            .clone()
    }

    fn get(&self, path: &str) -> Option<&Arc<ShardLogMetrics>> {
        self.by_path.get(path)
    }

    fn iter(&self) -> std::collections::btree_map::Iter<'_, String, Arc<ShardLogMetrics>> {
        self.by_path.iter()
    }
}

type Registry = Mutex<LogRegistry>;

fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(Registry::default)
}

/// The metrics of the shard log at `path`, made on its first build.
#[expect(
    clippy::unwrap_used,
    reason = "spill::metrics::for_log; a poisoned registry may hold a half-inserted recorder; recovering it could give two builds of one path two recorders and the sealer counters that never move"
)]
pub(crate) fn for_log(path: &str) -> Arc<ShardLogMetrics> {
    registry().lock().unwrap().for_path(path)
}

/// The metrics of the shard log at `path`, if a shard log builder built it.
#[expect(
    clippy::unwrap_used,
    reason = "spill::metrics::of_log; a poisoned registry may hold a half-inserted recorder; recovering it could give two builds of one path two recorders and the sealer counters that never move"
)]
pub(crate) fn of_log(path: &str) -> Option<Arc<ShardLogMetrics>> {
    registry().lock().unwrap().get(path).cloned()
}
