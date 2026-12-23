//! One owned shard's load in the heartbeat: the topology policy's input (S5, SCALING-DESIGN
//! rev 4 §4.3). Rates span the ack latency's window of the shard's commit-group timings.
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::keyspace::EntityHash;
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
    /// The most stream handles nothing could evict that the shard held since the previous beat
    /// (`resident::peak`), of its `HANDLE_MAX_RESIDENT` (0: eviction off): those of streams with
    /// unsealed records and those requests held, not the clean ones it caches (edge change #312,
    /// superseding #277's count of all).
    #[serde(default)]
    pub resident_streams: u64,
    #[serde(default)]
    pub handle_max_resident: u64,
    /// The part of `appends_per_s` the shard's busiest stream carried over the last beat: one
    /// entity's share of the appends axis (`hot_entity`).
    #[serde(default)]
    pub top_stream_appends_per_s: u64,
    /// The part of `appends_per_s` carried by the quieter side of the shard's next split cut
    /// (`bit(prefix.len())`) over the last beat: `min(child_0, child_1)`, 0 at depth 24 or on a
    /// non-bit label (`hot_entity`).
    #[serde(default)]
    pub lesser_child_appends_per_s: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Share {
    top: u64,
    lesser: u64,
    all: u64,
}

/// How much of each owned shard's appends its busiest stream and its next cut's quieter child
/// carried since the beat before (rev 4 §4.3's hot entity, amended by #301).
#[derive(Debug, Default)]
pub(super) struct TopStreams {
    /// By shard: the busiest stream's growth, the quieter cut side's growth, and every stream's.
    // mt-lint: allow(name-keyed-map): shard prefix -> its busiest stream's share, not stream identity
    shares: BTreeMap<String, Share>,
}

impl TopStreams {
    /// Take what each of `engines`' streams took since the last beat, and measure each shard's
    /// share. It costs the streams appended to since then, however many are resident; an engine's
    /// first beat measures nothing.
    pub(super) fn observe(&mut self, engines: &[(String, Arc<ShardEngine>)]) {
        self.shares = engines
            .iter()
            .map(|(prefix, engine)| {
                let growth = engine.take_append_growth().unwrap_or_default();
                (prefix.clone(), share(prefix, &growth))
            })
            .collect();
    }

    /// The part of `appends_per_s` the busiest stream of `prefix` carried over the last beat.
    fn top_of(&self, prefix: &str, appends_per_s: u64) -> u64 {
        self.shares
            .get(prefix)
            .map_or(0, |s| scale(s.top, s.all, appends_per_s))
    }

    /// The part of `appends_per_s` the quieter side of `prefix`'s next split cut carried.
    fn lesser_of(&self, prefix: &str, appends_per_s: u64) -> u64 {
        self.shares
            .get(prefix)
            .map_or(0, |s| scale(s.lesser, s.all, appends_per_s))
    }
}

fn scale(part: u64, all: u64, appends_per_s: u64) -> u64 {
    if all == 0 {
        return 0;
    }
    let scaled = u128::from(appends_per_s) * u128::from(part) / u128::from(all);
    u64::try_from(scaled).unwrap_or(u64::MAX)
}

fn cut_bit(prefix: &str) -> Option<usize> {
    crate::keyspace::range::Range::parse(prefix)?;
    (prefix.len() < crate::keyspace::ROUTE_PREFIX_BITS).then_some(prefix.len())
}

/// The busiest stream's growth, the quieter side of `prefix`'s next cut (`bit(prefix.len())`),
/// and every stream's growth, from each stream's `growth` over a beat.
fn share(prefix: &str, growth: &HashMap<EntityHash, u64>) -> Share {
    let cut = cut_bit(prefix);
    let (mut top, mut all, mut children) = (0_u64, 0_u64, [0_u64; 2]);
    for (stream, grew) in growth {
        top = top.max(*grew);
        all = all.saturating_add(*grew);
        if let Some(d) = cut {
            let side = usize::from((stream.bytes()[d / 8] >> (7 - (d % 8))) & 1);
            children[side] = children[side].saturating_add(*grew);
        }
    }
    Share {
        top,
        lesser: children[0].min(children[1]),
        all,
    }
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
                resident_streams: engine.unevictable_streams_peak() as u64,
                handle_max_resident: handle_max_resident as u64,
                top_stream_appends_per_s: top.top_of(prefix, appends_per_s),
                lesser_child_appends_per_s: top.lesser_of(prefix, appends_per_s),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{
        EntityHash, GroupTiming, ShardLoad, Share, TIMING_RING, TopStreams, of_engines, rates,
        share,
    };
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

    /// The busiest stream's growth and the next cut's quieter child over the beat against every
    /// stream's: a stream that took nothing, a 24-bit leaf, and a beat with no growth.
    #[test]
    fn a_shards_busiest_stream_is_measured_by_its_tails_growth() {
        let growth = HashMap::from(
            [(0x20, 60), (0xA0, 20), (0x10, 0)]
                .map(|(id, grew)| (EntityHash::from_stored([id; 16]), grew)),
        );
        assert_eq!(
            share("", &growth),
            Share {
                top: 60,
                lesser: 20,
                all: 80
            }
        );
        assert_eq!(share("", &HashMap::new()), Share::default());
        let deepest = "0".repeat(crate::keyspace::ROUTE_PREFIX_BITS);
        assert_eq!(
            share(&deepest, &growth),
            Share {
                top: 60,
                lesser: 0,
                all: 80
            }
        );
        let top = TopStreams {
            shares: BTreeMap::from([
                (
                    "0".to_owned(),
                    Share {
                        top: 60,
                        lesser: 20,
                        all: 80,
                    },
                ),
                ("1".to_owned(), Share::default()),
            ]),
        };
        assert_eq!(top.top_of("0", 200), 150, "three quarters of 200");
        assert_eq!(top.lesser_of("0", 200), 50, "one quarter of 200");
        assert_eq!(top.top_of("1", 200), 0, "nothing measured");
        assert_eq!(top.lesser_of("1", 200), 0, "nothing measured");
        assert_eq!(top.top_of("10", 200), 0, "a shard not observed");
        assert_eq!(top.lesser_of("10", 200), 0, "a shard not observed");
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
            shares: BTreeMap::from([(
                "01".to_owned(),
                Share {
                    top: 1,
                    lesser: 1,
                    all: 4,
                },
            )]),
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
            lesser_child_appends_per_s: 50,
        };
        assert_eq!(loads, [load]);
    }

    /// What `engine`'s next beat reports on the `streams` axis.
    fn beat(engine: &Arc<crate::shard::ShardEngine>) -> u64 {
        let engines = [("01".to_owned(), engine.clone())];
        let top = TopStreams::default();
        of_engines(&engines, 16, NOW, 15_000, &top)[0].resident_streams
    }

    /// Twelve streams of one unsealed record each on an engine whose tail ring holds them all and
    /// whose sealer waits.
    async fn twelve_dirty() -> Arc<crate::shard::ShardEngine> {
        let config = crate::shard::ShardConfig {
            tail_ring_bytes: 1 << 20,
            ..crate::shard::ShardConfig::default()
        };
        let engine = open_engine_with("01", config).await;
        engine.pause_seal(true);
        for n in 0..12_u8 {
            append(&engine, [n; 16], 1).await;
        }
        assert_eq!(engine.resident_streams(), 12);
        engine
    }

    /// **A beat counts the handles nothing can evict** (edge change #312): twelve streams with
    /// unsealed records are twelve of a shard's sixteen, past its 70% split line. Sealed, their
    /// handles are a cache, resident still and each pinned by the tail ring, and a split would
    /// relieve the shard of nothing: they count for none, and a stream a request holds for one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn a_beat_counts_the_handles_nothing_can_evict_and_not_the_ones_it_caches() {
        let engine = twelve_dirty().await;
        assert_eq!(beat(&engine), 12, "unsealed");
        while engine.seal_requested().await.unwrap().streams > 0 {}
        assert_eq!(beat(&engine), 12, "the most since the beat before");
        assert_eq!((engine.resident_streams(), beat(&engine)), (12, 0));
        let held = engine.stream_handle([0; 16]).await.unwrap();
        assert_eq!(beat(&engine), 1, "a request holds it");
        drop(held);
        engine.begin_close();
    }

    /// **A beat reports the most handles its shard held since the previous beat** (the lead's
    /// ruling L3, edge change #277). On confirm-020827982 at 40k, leaf 0's count sawed between two
    /// beats and its owner's split sustain never completed. The count saws with every seal, which
    /// lets every unsealed stream go: the sealer notes it as a seal starts and at its idle sweep,
    /// so the next beat reports it, and the beat after that the count then.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn a_beat_reports_the_most_handles_its_shard_held_since_the_previous_beat() {
        let engine = twelve_dirty().await;
        engine.configure_seal(|s| {
            s.auto = true;
            s.age_seal = std::time::Duration::from_millis(1);
            s.tick = std::time::Duration::from_millis(20);
        });
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        while engine.unevictable_streams() > 0 {
            let now = tokio::time::Instant::now();
            assert!(now < deadline, "the sealer seals them");
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(beat(&engine), 12, "noted as the seal started");
        assert_eq!(beat(&engine), 0, "then the count");

        let mut held = Vec::new();
        for n in 0..5_u8 {
            held.push(engine.stream_handle([n; 16]).await.unwrap());
        }
        engine.evict_idle_noting(std::time::Duration::ZERO, 0);
        drop(held);
        assert_eq!(beat(&engine), 5, "noted at the sweep");
        assert_eq!(beat(&engine), 0);
        engine.begin_close();
    }

    /// `records` appends of one record each to `stream`, each acked before the next.
    async fn append(engine: &Arc<crate::shard::ShardEngine>, stream: [u8; 16], records: usize) {
        use crate::dst::{Coverage, Outcome, Workload};
        let workload = Workload::new(Arc::new(Coverage::default()));
        let key = crate::crypto::StreamKey([7; 32]);
        for _ in 0..records {
            let reply = workload
                .attempt_with_deadline(engine, stream, &key, "k", "record", None, None)
                .await;
            assert!(matches!(reply, Outcome::Acked { .. }), "{reply:?}");
        }
    }

    /// The streams of a shard at prefix `0`: two on opposite sides of its next cut, and one no
    /// beat of a test finds written.
    const BUSY: [u8; 16] = [0x20; 16];
    const QUIET: [u8; 16] = [0x60; 16];
    const IDLE: [u8; 16] = [0x10; 16];

    /// **A beat measures every stream appended to since the last, one new to the shard
    /// included.** The first beat has no beat before it and measures nothing; the second reads
    /// three records on one stream and one on another; the third, with nothing appended, none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn a_beat_measures_every_stream_appended_to_since_the_last() {
        let engine = open_engine("0").await;
        let engines = [("0".to_owned(), engine.clone())];
        let mut top = TopStreams::default();
        append(&engine, IDLE, 2).await;
        top.observe(&engines);
        assert_eq!(top.shares["0"], Share::default(), "a first beat");
        append(&engine, BUSY, 3).await;
        append(&engine, QUIET, 1).await;
        top.observe(&engines);
        let grew = Share {
            top: 3,
            lesser: 1,
            all: 4,
        };
        assert_eq!(top.shares["0"], grew);
        top.observe(&engines);
        assert_eq!(top.shares["0"], Share::default(), "nothing appended");
        top.observe(&[]);
        assert!(top.shares.is_empty(), "a shard the server no longer owns");
        engine.begin_close();
    }

    /// What `beat` reads while `idle`'s state is held, if it answers within five seconds.
    fn beside_a_held_stream(
        idle: &crate::shard::StreamHandle,
        beat: impl FnOnce() -> u64 + Send,
    ) -> Option<u64> {
        let (seen, sees) = std::sync::mpsc::channel();
        std::thread::scope(|threads| {
            let held = idle.state.lock().unwrap();
            threads.spawn(|| seen.send(beat()));
            let answer = sees.recv_timeout(std::time::Duration::from_secs(5));
            drop(held);
            answer.ok()
        })
    }

    /// **A beat waits on no stream.** With an idle stream's state held, as a read or a commit on
    /// it holds it, the beat still measures the one appended to.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn a_beat_takes_no_idle_streams_lock() {
        let engine = open_engine("0").await;
        let engines = [("0".to_owned(), engine.clone())];
        let mut top = TopStreams::default();
        append(&engine, IDLE, 1).await;
        append(&engine, BUSY, 1).await;
        top.observe(&engines);
        append(&engine, BUSY, 3).await;
        let idle = engine.resident_handle(&IDLE).unwrap();
        let beat = beside_a_held_stream(&idle, || {
            top.observe(&engines);
            top.shares["0"].top
        });
        assert_eq!(beat, Some(3), "the beat, with an idle stream's state held");
        engine.begin_close();
    }

    #[test]
    fn share_extracts_cut_bit_across_byte_boundaries() {
        // Depth 9 inspects byte 1 (9 / 8 = 1), bit 1 from MSB (7 - (9 % 8) = 6 -> mask 0x40).
        let h_zero_a = [0xFF, 0xBF, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let h_one = [0x00, 0x40, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let h_zero_b = [0x00, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let growth = HashMap::from(
            [(h_zero_a, 30), (h_one, 25), (h_zero_b, 15)]
                .map(|(hash, grew)| (EntityHash::from_stored(hash), grew)),
        );
        let measured = share("000000000", &growth);
        assert_eq!((measured.top, measured.lesser, measured.all), (30, 25, 70));
        // Depth 10 inspects byte 1 (10 / 8), bit 2 (mask 0x20), and never byte 2 (10 % 8).
        let growth = HashMap::from([([0x20, 0], 4), ([0, 0x20], 9), ([0x20, 0x20], 1)].map(
            |([one, two], grew)| {
                let mut hash = [0; 16];
                (hash[1], hash[2]) = (one, two);
                (EntityHash::from_stored(hash), grew)
            },
        ));
        let measured = share("0000000000", &growth);
        assert_eq!((measured.top, measured.lesser, measured.all), (9, 5, 14));
    }
}
