#![cfg(test)]
//! **The sealer's open reads its rows ahead** (GATE-DECISION-s22-join-2026-11-20 Addendum 86 §1).
//! A moved leaf's reads from a stream's start wait in `seal_ready` until the open returns, and the
//! open was long because its scans fetched one 4 KiB block a round trip (Addendum 84 §1's
//! measurement: about 37 `get:sst` one at a time in `rebuild_directory`, 1,860 of 2,162 ms at
//! 50 ms). Every scan of the open now takes `open_index::sentinel_scan_opts`.
//!
//! The rig: a leaf's log seeded on the production log profile (`shard_log_builder` over
//! `shard_settings` of the default command line) through an engine of the production
//! configuration, its sealer driven by hand, so its directory spans at least 32 blocks; its rows
//! written as one table, as a compacted leaf holds them; then opened cold over a store 10 ms away
//! behind the production store wrapper (`TimingStore`) and its
//! pools. Each of the open's scan functions runs alone on its own cold open, with the sealer's own
//! open held off, and the log tables' GETs (`get:sst`) it makes, their bytes and their peak in
//! flight are counted by its own span (a tracing dispatch scoped to its future, which SlateDB's
//! fetch tasks carry), never by a time window. Each is set against the same prefixes scanned on
//! SlateDB's defaults on another cold open of the same log.
//!
//! The measured opens run no compactor (the production settings' compactor would compact the
//! seeded tables at the open and its GETs would be counted with the scans'); nothing else of the
//! profile changes. No wall-clock assertion: the time follows from the rounds.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use object_store::path::Path as ObjPath;
use object_store::{GetOptions, GetResult, ObjectStore};
use rand::{Rng, SeedableRng, rngs::StdRng};

use super::super::SealSettings;
use super::super::tests::append;
use crate::shard::ShardEngine;
use crate::spill::directory::{self, Directory};
use crate::spill::runindex::{
    ORPHAN_TAG, Orphans, POINTER_TAG, decode_orphans, decode_pointer, parse_sentinel_key,
    sentinel_prefix,
};

/// The streams of the seeded leaf.
const STREAMS: usize = 12_000;
/// Seal rounds: each appends once to every stream and seals them all.
const ROUNDS: usize = 4;
/// The leaf: a prefix no other test opens, since the held sealer opens are keyed by it.
const PREFIX: &str = "0110100111";

/// A scan's table GETs (`classify` class 2), their bytes, and their peak in flight.
#[derive(Debug, Default)]
struct Counts {
    gets: AtomicUsize,
    bytes: AtomicUsize,
    now: AtomicUsize,
    peak: AtomicUsize,
}

/// What a scan's span counted.
#[derive(Clone, Copy, Debug)]
struct Counted {
    gets: usize,
    bytes: usize,
    peak: usize,
}

impl Counts {
    fn counted(&self) -> Counted {
        Counted {
            gets: self.gets.load(Ordering::SeqCst),
            bytes: self.bytes.load(Ordering::SeqCst),
            peak: self.peak.load(Ordering::SeqCst),
        }
    }
}

/// A scan's own span: a tracing dispatch scoped to the scan's future. SlateDB starts a scan's
/// block fetches on tasks that carry the caller's dispatch (`spawn_with_optional_subscriber`),
/// so a table GET is the scan's exactly when this dispatch is current beneath the store, and the
/// engine's other readers, which run on their own tasks, are never counted with it. It records
/// nothing.
struct ScanSpan(Arc<Counts>);

impl tracing::Subscriber for ScanSpan {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        false
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, _: &tracing::Event<'_>) {}

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// Runs `scan` in its own span, returning its output and what the span counted.
async fn spanned<T>(scan: impl std::future::Future<Output = T>) -> (T, Counted) {
    use tracing::instrument::WithSubscriber;
    let counts = Arc::new(Counts::default());
    let dispatch = tracing::Dispatch::new(ScanSpan(counts.clone()));
    let out = scan.with_subscriber(dispatch).await;
    (out, counts.counted())
}

/// A store that counts each log-table GET beneath it into the span of the scan it serves.
#[derive(Debug)]
struct Tables {
    inner: Arc<dyn ObjectStore>,
}

impl std::fmt::Display for Tables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Tables({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Tables {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let span = tracing::dispatcher::get_default(|d| {
            d.downcast_ref::<ScanSpan>().map(|span| span.0.clone())
        });
        let Some(counts) =
            span.filter(|_| !options.head && crate::store_timing::classify(location.as_ref()) == 2)
        else {
            return self.inner.get_opts(location, options).await;
        };
        counts.gets.fetch_add(1, Ordering::SeqCst);
        let now = counts.now.fetch_add(1, Ordering::SeqCst) + 1;
        counts.peak.fetch_max(now, Ordering::SeqCst);
        let got = self.inner.get_opts(location, options).await;
        counts.now.fetch_sub(1, Ordering::SeqCst);
        if let Ok(got) = &got {
            let bytes = usize::try_from(got.range.end - got.range.start).unwrap_or(usize::MAX);
            counts.bytes.fetch_add(bytes, Ordering::SeqCst);
        }
        got
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>> {
        self.inner.delete_stream(locations)
    }
}

/// The production log settings of a server that sets nothing, its compactor off when `measured`.
fn settings(measured: bool) -> slatedb::config::Settings {
    let config = crate::config::ServerConfig::load(
        crate::config::CliArgs::deterministic(),
        &crate::config::MapEnvironment::empty(),
    );
    let mut settings = crate::config::validation::shard_settings(&config.cli, &config.engine);
    if measured {
        settings.compactor_options = None;
    }
    settings
}

/// The leaf's log at `path` on `store`, as production opens it.
async fn log(store: Arc<dyn ObjectStore>, path: &str, measured: bool) -> Arc<slatedb::Db> {
    let builder =
        crate::native_queue::compaction_guard::shard_log_builder(path, store, settings(measured));
    Arc::new(builder.build().await.expect("the leaf's log opens"))
}

/// An engine of the production configuration on `db`, its sealer driven by hand.
async fn engine(
    prefix: &str,
    db: Arc<slatedb::Db>,
    store: Arc<dyn ObjectStore>,
) -> Arc<ShardEngine> {
    let maintenance = crate::shard::load_or_rebuild_maintenance(&db)
        .await
        .expect("the maintenance rows load");
    let config = crate::bootstrap::engine_config(&crate::config::CliArgs::deterministic());
    let engine = ShardEngine::start(prefix.to_string(), db, store, config, None, maintenance);
    engine.layout.seal.configure(|s| {
        *s = SealSettings {
            auto: false,
            max_streams: 1024,
            ..SealSettings::default()
        };
    });
    engine.layout.seal.fold.configure(|f| f.auto = false);
    engine
}

async fn stop(engine: &Arc<ShardEngine>) {
    let ended = engine.await_terminated(Duration::from_secs(20)).await;
    assert_eq!(ended, Ok(()), "the engine's storage close ends");
}

/// Seals every stream with unsealed pages on `engine`.
async fn seal_all(engine: &Arc<ShardEngine>) {
    let mut seals = 0usize;
    for _ in 0..1_000 {
        match engine.seal_once(super::super::Trigger::Requested).await {
            Ok(report) if report.object.is_some() => seals += 1,
            Ok(_) => {
                assert!(seals > 0, "seal_all sealed no objects");
                return;
            }
            Err(e) => panic!("a seal of the seeded streams: {e:?}"),
        }
    }
    panic!("the seeded streams sealed within 1,000 seals");
}

/// A leaf of `STREAMS` streams in `prefix`'s range (no latency), sealed in `ROUNDS` rounds, the
/// first folded into a run-index object, then one more append each left unsealed; its rows are
/// then written as one table of a fresh log at the same path, as a compacted leaf holds them in
/// one sorted run, on the store returned. (Left as the engine wrote it, the log is many L0 tables,
/// and a scan opens each table's iterator at once: its first fetches overlap whatever the options,
/// and hide the serial walk the leg measured.)
async fn seeded(prefix: &str) -> Arc<dyn ObjectStore> {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let path = crate::sharddir::shard_db_path(prefix);
    let db = log(store.clone(), &path, false).await;
    let engine = engine(prefix, db, store.clone()).await;
    tokio::time::timeout(Duration::from_secs(20), engine.seal_ready())
        .await
        .expect("the seeding engine's sealer opens")
        .unwrap();
    let mut rng = StdRng::seed_from_u64(0xA86);
    let streams: Vec<[u8; 16]> = (0..STREAMS)
        .map(|_| {
            let mut hash = [0u8; 16];
            rng.fill(&mut hash[..]);
            // Every stream is in `PREFIX`'s range: `01101001` then `11`.
            hash[0] = 0x69;
            hash[1] = 0xC0 | (hash[1] & 0x3F);
            hash
        })
        .collect();
    for round in 0..=ROUNDS {
        for chunk in streams.chunks(256) {
            let record = Bytes::from(vec![u8::try_from(round).unwrap(); 200]);
            let appends = chunk
                .iter()
                .map(|hash| append(&engine, *hash, vec![record.clone()]));
            futures_util::future::join_all(appends).await;
        }
        if round < ROUNDS {
            seal_all(&engine).await;
        }
        if round == 0 {
            engine.fold_once().await.expect("the first round folds");
        }
    }
    let mut all = engine.db.scan(..).await.unwrap();
    let mut rows = Vec::new();
    while let Some(kv) = all.next().await.unwrap() {
        rows.push((kv.key, kv.value));
    }
    drop(all);
    stop(&engine).await;
    let compacted: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let db = log(compacted.clone(), &path, true).await;
    // Include all locator rows. A single atomic write keeps SlateDB from
    // freezing the memtable partway through this compacted-leaf fixture.
    let mut batch = slatedb::WriteBatch::new();
    for (key, value) in rows {
        batch.put(key, value);
    }
    db.write(batch).await.unwrap();
    db.flush_with_options(slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::MemTable,
    })
    .await
    .expect("the memtable flushes");
    assert_eq!(db.manifest().l0().len(), 1, "the leaf's rows are one table");
    db.close().await.unwrap();
    compacted
}

/// The leaf's log opened cold over `store` 10 ms away, behind the production store wrapper, with
/// each scan's table GETs counted beneath it.
async fn cold(store: &Arc<dyn ObjectStore>, path: &str) -> Arc<slatedb::Db> {
    let plan = crate::dst::FaultPlan {
        latency_pct: 100,
        latency_ms: (10, 10),
        ..crate::dst::FaultPlan::CLEAN
    };
    let away: Arc<dyn ObjectStore> = crate::dst::FaultStore::uniform(store.clone(), 0xA860, plan);
    let tables: Arc<dyn ObjectStore> = Arc::new(Tables { inner: away });
    let io = Arc::new(crate::store_timing::StoreResources::new(
        &crate::config::StorageConfig::default(),
    ));
    let timed: Arc<dyn ObjectStore> = Arc::new(crate::store_timing::TimingStore::new(tables, io));
    log(timed, path, true).await
}

/// An engine on a cold open of the leaf's log, its sealer's own open held off.
async fn opened(store: &Arc<dyn ObjectStore>, path: &str) -> Arc<ShardEngine> {
    engine(PREFIX, cold(store, path).await, store.clone()).await
}

/// A prefix's rows on SlateDB's default scan options, on a cold open of the log, with what the
/// scan's span counted.
async fn default_rows(
    store: &Arc<dyn ObjectStore>,
    path: &str,
    prefix: &[u8],
) -> (Vec<(Vec<u8>, Vec<u8>)>, Counted) {
    let db = cold(store, path).await;
    let (out, counted) = spanned(async {
        let mut rows = db.scan_prefix(prefix, ..).await.unwrap();
        let mut out = Vec::new();
        while let Some(kv) = rows.next().await.unwrap() {
            out.push((kv.key.to_vec(), kv.value.to_vec()));
        }
        out
    })
    .await;
    db.close().await.unwrap();
    (out, counted)
}

/// What one of the open's scan functions did on a cold open, beside the same prefixes scanned on
/// the defaults (GETs and bytes summed, the larger peak), and its read-ahead cap: for each prefix,
/// ceil(the bytes the defaults read / `read_ahead_bytes`) + 1 (Addendum 91).
struct Scanned {
    name: &'static str,
    open: Counted,
    defaults: Counted,
    cap: usize,
}

impl Scanned {
    fn new(name: &'static str, open: Counted, prefixes: &[Counted]) -> Self {
        let read_ahead = crate::shard::open_index::sentinel_scan_opts().read_ahead_bytes;
        let defaults = Counted {
            gets: prefixes.iter().map(|c| c.gets).sum(),
            bytes: prefixes.iter().map(|c| c.bytes).sum(),
            peak: prefixes.iter().map(|c| c.peak).max().unwrap_or(0),
        };
        let cap = prefixes
            .iter()
            .map(|c| c.bytes.div_ceil(read_ahead) + 1)
            .sum();
        Self {
            name,
            open,
            defaults,
            cap,
        }
    }

    /// The most GETs the pin allows: the read-ahead cap, and half the defaults' where the
    /// defaults read more than one block.
    fn bound(&self) -> usize {
        if self.defaults.gets > 1 {
            self.cap.min(self.defaults.gets / 2)
        } else {
            self.cap
        }
    }
}

impl std::fmt::Display for Scanned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "`{}`: {} `get:sst`, peak in flight {} (defaults: {}, peak {}, {} bytes; a bound of {} \
             (half the defaults' {}) and of {} (the read-ahead cap))",
            self.name,
            self.open.gets,
            self.open.peak,
            self.defaults.gets,
            self.defaults.peak,
            self.defaults.bytes,
            self.defaults.gets / 2,
            self.defaults.gets,
            self.cap
        )
    }
}

/// The streams `rows` (of an index) name, sorted.
fn members(rows: &[(Vec<u8>, Vec<u8>)], prefix: &[u8]) -> Vec<[u8; 16]> {
    let mut hashes: Vec<[u8; 16]> = rows
        .iter()
        .filter_map(|(key, _)| key.get(prefix.len()..)?.try_into().ok())
        .collect();
    hashes.sort_unstable();
    hashes
}

async fn heads(store: &Arc<dyn ObjectStore>, path: &str) -> Scanned {
    let heads_prefix = sentinel_prefix(crate::spill::gc::HEAD_TAG);
    let (heads_rows, defaults) = default_rows(store, path, &heads_prefix).await;
    let engine = opened(store, path).await;
    let (probed, open) = spanned(engine.probe_heads()).await;
    probed.unwrap();
    assert_eq!(
        engine.gc_state().heads_exist(),
        !heads_rows.is_empty(),
        "the heads probe finds what the serial scan finds"
    );
    stop(&engine).await;
    Scanned::new("probe_heads", open, &[defaults])
}

async fn directory_scan(store: &Arc<dyn ObjectStore>, path: &str) -> Scanned {
    let (k_rows, defaults) = default_rows(store, path, &directory::directory_prefix()).await;
    let engine = opened(store, path).await;
    let (dir, open) = spanned(engine.rebuild_directory()).await;
    let dir = dir.unwrap();
    let mut serial_dir = Directory::default();
    let mut hashes = Vec::new();
    for (key, value) in &k_rows {
        let id = directory::parse_directory_key(key).expect("a directory key");
        let entries = directory::split::decode_row_in_range(id, value, engine.range())
            .expect("a directory row");
        for (hash, entry) in entries {
            hashes.push(hash);
            serial_dir.insert(hash, entry);
        }
    }
    hashes.sort_unstable();
    hashes.dedup();
    assert!(!hashes.is_empty(), "the directory names the seeded streams");
    assert_eq!(
        dir.entries(),
        serial_dir.entries(),
        "the directory's entries"
    );
    for hash in &hashes {
        assert_eq!(
            dir.from(hash, 0, usize::MAX),
            serial_dir.from(hash, 0, usize::MAX),
            "a stream's directory entries"
        );
    }
    stop(&engine).await;
    assert!(
        defaults.gets >= 32,
        "the directory spans at least 32 blocks: {} default-option GETs",
        defaults.gets
    );
    Scanned::new("rebuild_directory", open, &[defaults])
}

async fn run_index(store: &Arc<dyn ObjectStore>, path: &str) -> Scanned {
    let (pointer_rows, pointers) = default_rows(store, path, &sentinel_prefix(POINTER_TAG)).await;
    let (orphan_rows, orphans) = default_rows(store, path, &sentinel_prefix(ORPHAN_TAG)).await;
    let engine = opened(store, path).await;
    let (rebuilt, open) = spanned(engine.rebuild_run_index()).await;
    rebuilt.unwrap();
    let serial_set: BTreeMap<_, _> = pointer_rows
        .iter()
        .map(|(key, value)| {
            let id = parse_sentinel_key(POINTER_TAG, key).expect("a pointer key");
            (id, decode_pointer(id, value).expect("a pointer row"))
        })
        .collect();
    assert!(
        !serial_set.is_empty(),
        "the first round's fold left a pointer row"
    );
    assert_eq!(
        *engine.layout.seal.fold.set(),
        serial_set,
        "the run-index set"
    );
    let unfolded = orphan_rows
        .iter()
        .fold(Orphans::default(), |sum, (_, value)| {
            sum.add(decode_orphans(value).expect("an orphan row"))
        });
    let folded = serial_set
        .values()
        .fold(Orphans::default(), |sum, p| sum.add(p.orphans));
    assert_eq!(
        engine.layout.seal.fold.orphans(),
        folded.add(unfolded),
        "the orphans"
    );
    stop(&engine).await;
    Scanned::new("rebuild_run_index", open, &[pointers, orphans])
}

async fn tails(store: &Arc<dyn ObjectStore>, path: &str) -> Scanned {
    let dirty_prefix = sentinel_prefix(crate::keyspace::tag::USAGE_DIRTY);
    let unsealed_prefix = sentinel_prefix(crate::keyspace::tag::UNSEALED);
    let (dirty_rows, dirty) = default_rows(store, path, &dirty_prefix).await;
    let (unsealed_rows, unsealed) = default_rows(store, path, &unsealed_prefix).await;
    let engine = opened(store, path).await;
    let (tails, open) = spanned(engine.scan_tails()).await;
    let mut tails = tails.unwrap();
    tails.sort_unstable();
    let expected = members(&unsealed_rows, &unsealed_prefix);
    assert!(!expected.is_empty(), "the last round left streams unsealed");
    assert_eq!(tails, expected, "the unsealed index's members");
    let marked: HashMap<[u8; 16], u64> = engine
        .layout
        .usage_page(None, usize::MAX)
        .0
        .into_iter()
        .collect();
    let dirty_expected: HashMap<[u8; 16], u64> = dirty_rows
        .iter()
        .filter_map(|(key, value)| {
            let hash: [u8; 16] = key.get(dirty_prefix.len()..)?.try_into().ok()?;
            Some((hash, u64::from_be_bytes(value.as_slice().try_into().ok()?)))
        })
        .collect();
    assert_eq!(marked, dirty_expected, "the usage-dirty index's members");
    stop(&engine).await;
    Scanned::new("scan_tails", open, &[dirty, unsealed])
}

/// **Every scan of the sealer's open reads ahead and builds what the serial open builds**
/// (Addendum 86 §1, its pin as Addendum 91 rules it). A leaf of 12,000 streams sealed in four
/// rounds (the first folded), its directory over at least 32 blocks, opened cold once per scan
/// function: `probe_heads`, `rebuild_directory`, `rebuild_run_index` (pointer and orphan rows)
/// and `scan_tails` (the usage-dirty and unsealed indexes), each counted by its own span.
/// Asserted for each, against the same prefixes scanned on the defaults: at most half the
/// defaults' table GETs where those read more than one block, and at most the read-ahead cap;
/// more than one GET in flight at peak wherever it makes more than one; and the directory, the
/// run-index set and orphans, the heads probe and the two indexes' members equal those built from
/// the rows the defaults read. Red before Addendum 86 by its text: `rebuild_directory`: N
/// `get:sst`, ... a bound of N/2 ... and of 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_sealer_opens_scans_read_ahead_and_build_what_the_serial_open_builds() {
    let path = crate::sharddir::shard_db_path(PREFIX);
    let store = seeded(PREFIX).await;
    crate::shard::test_support::inject_seal_open_faults(PREFIX, u32::MAX);
    let scanned = [
        heads(&store, &path).await,
        directory_scan(&store, &path).await,
        run_index(&store, &path).await,
        tails(&store, &path).await,
    ];
    crate::shard::test_support::inject_seal_open_faults(PREFIX, 0);
    let lines: Vec<String> = scanned.iter().map(ToString::to_string).collect();
    println!("OPEN_SCANS {}", lines.join("; "));
    for scan in &scanned {
        assert!(scan.open.gets <= scan.bound(), "{scan}");
        if scan.open.gets > 1 {
            assert!(scan.open.peak > 1, "more than one GET in flight: {scan}");
        }
    }
}
