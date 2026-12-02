//! One owned shard's load in the heartbeat: the topology policy's input (S5, SCALING-DESIGN
//! rev 4 §4.3). Rates span the ack latency's window of the shard's commit-group timings.
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::shard::{GroupTiming, ShardEngine};

/// The groups a shard's timing ring keeps (`ShardEngine::timings`): a full ring may cover less
/// than the window, and then its rates span what it covers.
const TIMING_RING: usize = 128;

/// One owned shard's load. Every field defaults, so a beat from a version without it reads as
/// an idle shard.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ShardLoad {
    pub prefix: String,
    /// Records committed per second.
    #[serde(default)]
    pub appends_per_s: u64,
    #[serde(default)]
    pub append_bytes_per_s: u64,
    /// The committer's serial work (encode and write) as a percent of the span: its occupancy.
    #[serde(default)]
    pub committer_busy_pct: u64,
    /// The most stream handles the shard held since the previous beat, of its
    /// `HANDLE_MAX_RESIDENT` (0: eviction off): an idle sweep between two beats cannot hide a shard
    /// that is filling again (the lead's ruling L3, edge change #277).
    #[serde(default)]
    pub resident_streams: u64,
    #[serde(default)]
    pub handle_max_resident: u64,
    /// The part of `appends_per_s` the shard's busiest stream carried over the last beat: one
    /// entity's share of the appends axis, which a split cannot relieve (`hot_entity`).
    #[serde(default)]
    pub top_stream_appends_per_s: u64,
}

/// Each owned shard's resident streams' applied tails at the last beat, and so how much of the
/// shard's appends its busiest stream carried since the beat before (rev 4 §4.3's hot entity).
#[derive(Debug, Default)]
pub(super) struct TopStreams {
    // mt-lint: allow(name-keyed-map): shard prefix -> its resident streams' tails, not stream identity
    tails: BTreeMap<String, HashMap<[u8; 16], u64>>,
    /// By shard: the busiest stream's growth over the last beat, and every stream's.
    // mt-lint: allow(name-keyed-map): shard prefix -> its busiest stream's share, not stream identity
    shares: BTreeMap<String, (u64, u64)>,
}

impl TopStreams {
    /// Read each of `engines`' streams' tails now, and measure each shard's share against the
    /// last reading.
    pub(super) fn observe(&mut self, engines: &[(String, Arc<ShardEngine>)]) {
        let mut tails = BTreeMap::new();
        let mut shares = BTreeMap::new();
        for (prefix, engine) in engines {
            let now: HashMap<[u8; 16], u64> = engine.applied_tails().into_iter().collect();
            shares.insert(prefix.clone(), share(self.tails.get(prefix), &now));
            tails.insert(prefix.clone(), now);
        }
        (self.tails, self.shares) = (tails, shares);
    }

    /// The part of `appends_per_s` the busiest stream of `prefix` carried over the last beat.
    fn top_of(&self, prefix: &str, appends_per_s: u64) -> u64 {
        match self.shares.get(prefix) {
            Some(&(top, all)) if all > 0 => {
                let part = u128::from(appends_per_s) * u128::from(top) / u128::from(all);
                u64::try_from(part).unwrap_or(u64::MAX)
            }
            _ => 0,
        }
    }
}

/// The busiest stream's growth from `before` to `now`, and every stream's. A stream not in
/// `before` has no measured growth; with no `before` nothing is measured.
fn share(before: Option<&HashMap<[u8; 16], u64>>, now: &HashMap<[u8; 16], u64>) -> (u64, u64) {
    let Some(before) = before else {
        return (0, 0);
    };
    let (mut top, mut all) = (0_u64, 0_u64);
    for (hash, next) in now {
        if let Some(previous) = before.get(hash) {
            let grew = next.saturating_sub(*previous);
            top = top.max(grew);
            all = all.saturating_add(grew);
        }
    }
    (top, all)
}

/// What `groups` committed in the `window_ms` before `now_ms`: records and bytes per second,
/// and the committer's busy percent.
fn rates(groups: &[GroupTiming], now_ms: i64, window_ms: i64) -> (u64, u64, u64) {
    let cutoff = now_ms - window_ms;
    let oldest = groups
        .iter()
        .map(|group| group.ts_ms)
        .min()
        .unwrap_or(cutoff);
    let start = if groups.len() >= TIMING_RING {
        oldest.max(cutoff)
    } else {
        cutoff
    };
    let span_ms = u64::try_from(now_ms - start).unwrap_or(0).max(1);
    let (mut records, mut bytes, mut busy_us) = (0_u64, 0_u64, 0_u64);
    for group in groups.iter().filter(|group| group.ts_ms >= cutoff) {
        records += u64::from(group.records);
        bytes += group.bytes;
        busy_us += u64::from(group.encode_us) + u64::from(group.write_us);
    }
    (
        records * 1_000 / span_ms,
        bytes * 1_000 / span_ms,
        busy_us / (span_ms * 10),
    )
}

/// The load of each of `engines`, at `now_ms`, against the handle cap `handle_max_resident`.
pub(super) fn of_engines(
    engines: &[(String, Arc<ShardEngine>)],
    handle_max_resident: usize,
    now_ms: i64,
    window_ms: i64,
    top: &TopStreams,
) -> Vec<ShardLoad> {
    engines
        .iter()
        .map(|(prefix, engine)| {
            // A poisoned ring may hold a half-recorded group: the shard reads as idle.
            let groups: Vec<GroupTiming> = engine
                .timings
                .lock()
                .map(|ring| ring.iter().copied().collect())
                .unwrap_or_default();
            let (appends_per_s, append_bytes_per_s, committer_busy_pct) =
                rates(&groups, now_ms, window_ms);
            ShardLoad {
                prefix: prefix.clone(),
                appends_per_s,
                append_bytes_per_s,
                committer_busy_pct,
                resident_streams: engine.resident_streams_peak() as u64,
                handle_max_resident: handle_max_resident as u64,
                top_stream_appends_per_s: top.top_of(prefix, appends_per_s),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{GroupTiming, ShardLoad, TIMING_RING, TopStreams, of_engines, rates, share};
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    const NOW: i64 = 1_000_000;

    /// A group committed at `ts_ms` of `records` records and `bytes` bytes, whose committer
    /// spent `busy_us` encoding and writing it.
    fn group(ts_ms: i64, records: u32, bytes: u64, busy_us: u32) -> GroupTiming {
        GroupTiming {
            ts_ms,
            queue_wait_us: 0,
            encode_us: busy_us / 2,
            write_us: busy_us - busy_us / 2,
            durable_wait_us: 0,
            reqs: records,
            records,
            bytes,
        }
    }

    #[test]
    fn a_shards_rates_span_the_window_and_leave_older_groups_out() {
        let groups = [
            group(NOW - 15_001, 9_000, 9_000, 9_000_000),
            group(NOW - 15_000, 1_500, 30_000, 1_500_000),
            group(NOW - 1, 1_500, 30_000, 1_500_000),
        ];
        assert_eq!(rates(&groups, NOW, 15_000), (200, 4_000, 20));
    }

    #[test]
    fn a_full_ring_newer_than_the_window_spans_what_it_covers() {
        let groups: Vec<GroupTiming> = (0..TIMING_RING as i64)
            .map(|i| group(NOW - 5_000 + i * 39, 100, 1_000, 10_000))
            .collect();
        // 128 groups over the 5 s the ring covers: 12,800 records, 128,000 bytes, 1.28 s busy.
        assert_eq!(rates(&groups, NOW, 15_000), (2_560, 25_600, 25));
        let one_short = &groups[1..];
        assert_eq!(
            rates(one_short, NOW, 15_000),
            (846, 8_466, 8),
            "a ring not full spans the window"
        );
    }

    /// The busiest stream's growth over the beat against every stream's: a stream new since
    /// the last beat, and a first beat, measure nothing.
    #[test]
    fn a_shards_busiest_stream_is_measured_by_its_tails_growth() {
        let tails = |pairs: &[(u8, u64)]| -> HashMap<[u8; 16], u64> {
            pairs.iter().map(|&(id, next)| ([id; 16], next)).collect()
        };
        let before = tails(&[(1, 100), (2, 50), (3, 10)]);
        let now = tails(&[(1, 160), (2, 70), (3, 10), (4, 900)]);
        assert_eq!(share(Some(&before), &now), (60, 80));
        assert_eq!(share(None, &now), (0, 0));
        let top = TopStreams {
            tails: BTreeMap::new(),
            shares: BTreeMap::from([("0".to_owned(), (60, 80)), ("1".to_owned(), (0, 0))]),
        };
        assert_eq!(top.top_of("0", 200), 150, "three quarters of 200");
        assert_eq!(top.top_of("1", 200), 0, "nothing measured");
        assert_eq!(top.top_of("10", 200), 0, "a shard not observed");
    }

    #[test]
    fn an_idle_shard_has_no_load() {
        assert_eq!(rates(&[], NOW, 15_000), (0, 0, 0));
    }

    /// A real engine over an in-memory store.
    async fn open_engine(prefix: &str) -> Arc<crate::shard::ShardEngine> {
        open_engine_with(prefix, crate::shard::ShardConfig::default()).await
    }

    /// A real engine over an in-memory store, under `config`.
    async fn open_engine_with(
        prefix: &str,
        config: crate::shard::ShardConfig,
    ) -> Arc<crate::shard::ShardEngine> {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let db = crate::keyspace::db_builder(prefix, store.clone())
            .build()
            .await
            .expect("open db");
        let maintenance = crate::shard::load_or_rebuild_maintenance(&db)
            .await
            .expect("load maintenance");
        crate::shard::ShardEngine::start(
            prefix.into(),
            Arc::new(db),
            store,
            config,
            None,
            maintenance,
        )
    }

    /// Each engine's load in the beat: its timing ring's rates over the window, its resident
    /// handles against the cap, and its busiest stream's part of its appends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn each_engines_load_reads_its_ring_its_handles_and_its_busiest_stream() {
        let engine = open_engine("01").await;
        engine.timings.lock().unwrap().extend([
            group(NOW - 15_000, 1_500, 30_000, 1_500_000),
            group(NOW - 1, 1_500, 30_000, 1_500_000),
        ]);
        let top = TopStreams {
            tails: BTreeMap::new(),
            shares: BTreeMap::from([("01".to_owned(), (1, 4))]),
        };
        let loads = of_engines(&[("01".to_owned(), engine)], 9, NOW, 15_000, &top);
        let load = ShardLoad {
            prefix: "01".into(),
            appends_per_s: 200,
            append_bytes_per_s: 4_000,
            committer_busy_pct: 20,
            resident_streams: 0,
            handle_max_resident: 9,
            top_stream_appends_per_s: 50,
        };
        assert_eq!(loads, [load]);
    }

    /// **A beat reports the most handles its shard held since the previous beat** (the lead's
    /// ruling L3, edge change #277). On confirm-020827982 at 40k, leaf 0's beat read 50-89% of its
    /// 8,192 handles under the rig's 10 s idle window, as the sealer's sweep (every 5 s) emptied and
    /// the load refilled it, and its owner's split sustain never completed. Here an engine whose
    /// idle window is 300 ms holds 12 handles; the sealer's sweep drops them; the next beat reports
    /// 12, not the 0 left, and the beat after it the count then.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn a_beat_reports_the_most_handles_its_shard_held_since_the_previous_beat() {
        let config = crate::shard::ShardConfig {
            handle_idle_evict: std::time::Duration::from_millis(300),
            ..crate::shard::ShardConfig::default()
        };
        let engine = open_engine_with("01", config).await;
        let top = TopStreams {
            tails: BTreeMap::new(),
            shares: BTreeMap::new(),
        };
        let beat = || {
            of_engines(&[("01".to_owned(), engine.clone())], 9, NOW, 15_000, &top)[0]
                .resident_streams
        };
        assert_eq!(beat(), 0, "a first beat");
        for n in 0..12_u8 {
            engine.stream_handle([n; 16]).await.unwrap();
        }
        assert_eq!(engine.resident_streams(), 12);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        while engine.resident_streams() > 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the sealer's sweep drops them"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(
            beat(),
            12,
            "the most the shard held since the previous beat"
        );
        assert_eq!(beat(), 0, "then the count");
    }
}
