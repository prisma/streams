#![cfg(test)]
//! **A split's release under closed-loop appenders that read after each append** (pin 1 of the
//! paced-release design, GATE-DECISION-s22-join-2026-11-20 Addendum 148; the leg's case:
//! confirm-4bc929eaf, split 1 on streams-3, 415 held appends released at once and 23 appends shed
//! one second later).
//!
//! **The product, as deployed:** the production store wrapper (`TimingStore`) and its pools as
//! built (the general pool's 256 permits), the instance's in-flight cap of 512 on a cell of one share
//! (the leg's CONTAINER_SHARE_K=1), the process chunk cache at its 8 MiB, over a store at
//! s3lite's configured latency, 22 ms for every call: the pool's congestion is the product's own
//! (its 256 permits), not a slower store.
//!
//! **The streams, as the leg's:** `STREAMS` streams over `PROJECTS` projects in two leaves, `0` and
//! `1` (the leg's instance served the shards beside the one that split), each with one record
//! in each of `ROUNDS` seals, so a read from the start fetches about ten history frames, and more
//! streams than the chunk cache holds frames for between two reads of one stream.
//!
//! **The clients:** `APPENDERS` closed-loop appenders, each touching one of its streams every
//! `INTERVAL` (append, then read the stream from its start, then wait for its next turn), about
//! the leg's 450 touches a second. The split of `0` is let go as soon as it parks: its hold is
//! its own pause and its children's opens, about the leg's (1.1-1.7 s), and the appends to `0`
//! over it (about half) are its pile, under the waiting places' cap of 512.
//!
//! **Run alone, not in the suite** (ignored by the lead under the owner's delegation of 2026-12-01; run
//! alone as evidence): its four arms are load-shaped (about 100 s each, 640-760 appenders over 9,000
//! streams), and under the parallel suite's load the doubled and fitted arms are not the leg (judged
//! 522 and 523 of 512, 430 and 355 appends refused in the 5 s after the publish, in the gate of
//! 8c892c188). The pins are `split_release_hold` (the mechanism's red), `split_release_bound` (the
//! deadline, the late pile, the places held in flight and returned) and `admission::release::tests`.
//! To run them alone, under the machine's lock (one at a time; about 7 minutes in all):
//! `cargo test --locked --release --lib -- --ignored --test-threads 1 dst::dst_tests::split_release:: --nocapture`
//!
//! Asserted, in A148's terms:
//! - (a) released requests in flight are at most the places, `CAP / 4` (the places taken, sampled
//!   every 2 ms; the children's commit groups are printed beside it);
//! - (b) the write gate's judged count never passes `CAP`;
//! - (c) no append is refused in the 5 s after the publish;
//! - (d) no held append waits past the split's hold plus 1 s.

use super::fixture_cell::{Cell, CellSpec, error_code, open_cell};
use super::fixture_http::engine_shutdown;
use super::store_first_creates::seeded;
use crate::dst::fault_store::{FaultPlan, FaultProfile, FaultStore};
use crate::dst::{ObjClass, StoreOp};
use crate::shard::GroupTiming;
use crate::store_timing::{StoreResources, TimingStore};
use object_store::ObjectStore;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::Instant;

/// The instance's in-flight cap, its production value.
const CAP: i64 = 512;
/// The release places #179 gives a cap: a quarter of it.
const PLACES: i64 = CAP / 4;
/// The projects the streams belong to (the leg's six).
const PROJECTS: usize = 6;
/// The streams, all in the root leaf before the split.
const STREAMS: usize = 9_000;
/// The seals each stream has a record in: a read from its start fetches about this many frames.
const ROUNDS: usize = 10;
/// The closed-loop appenders.
const APPENDERS: usize = 760;
/// Each appender's turn: `APPENDERS / INTERVAL`, about 400 touches a second.
const INTERVAL: Duration = Duration::from_millis(1_600);
/// The steady run before the split.
const WARM: Duration = Duration::from_secs(10);
/// The leaves the streams live in, and the one that splits, with its children.
const LEAVES: [&str; 2] = ["0", "1"];
const SPLITS: &str = "0";
const CHILDREN: [&str; 2] = ["00", "01"];
/// The window after the publish the assertions read.
const AFTER: Duration = Duration::from_secs(5);
/// Every call's latency, and a GET of the `Other` class's (ms): s3lite's configured latency.
const LATENCY_MS: (u64, u64) = (22, 22);

/// The project of appender or stream `n`, and the stream's name.
fn stream(n: usize) -> (usize, String) {
    (n % PROJECTS, format!("s{}", n / PROJECTS))
}

/// One project's request: its status and error code.
async fn call(
    cell: &Cell,
    project: usize,
    method: &str,
    path: &str,
    body: &[u8],
) -> (u16, Option<String>) {
    let (status, _, answer) = cell.call(project, method, path, body).await;
    (status, error_code(&answer))
}

/// The cell over `objects`: `STREAMS` streams created, each appended to once per round and every
/// round sealed, so each has a record in `ROUNDS` seals; the topology stored; then shut down.
async fn seed(objects: Arc<dyn ObjectStore>) {
    let shared: fn(&mut crate::config::CliArgs) = |cli| cli.project_share_k = 1;
    let cell = open_cell(CellSpec {
        store: objects.clone(),
        quotas: seeded,
        cli: shared,
        prefixes: LEAVES.map(String::from).to_vec(),
        ..CellSpec::open(PROJECTS)
    })
    .await;
    let topology = crate::topology::model::Topology {
        version: 1,
        shards: cell.state.shards.prefixes().shards.clone(),
        last_op: None,
        max_request_body_bytes: None,
    };
    let raw = serde_json::to_vec(&topology).unwrap();
    object_store::ObjectStoreExt::put(&*objects, &"topology.json".into(), raw.into())
        .await
        .unwrap();
    let all: Vec<usize> = (0..STREAMS).collect();
    for chunk in all.chunks(64) {
        let made = at_once(&cell, chunk, "PUT", "", super::fixture_cell::CREATE).await;
        assert!(made.iter().all(|s| *s == 201), "creates: {made:?}");
    }
    for round in 0..ROUNDS {
        for chunk in all.chunks(64) {
            let written = at_once(&cell, chunk, "POST", "/records", br#"{"n":0}"#).await;
            assert!(
                written.iter().all(|s| *s == 200),
                "round {round}: {written:?}"
            );
        }
        // Each leaf opened by the round's appends.
        for leaf in LEAVES {
            let engine = cell.state.shards.open(leaf).expect("the leaf is open");
            sealed(&engine).await;
        }
    }
    engine_shutdown(&cell.state).await;
    cell.state.rollup.get().unwrap().db.close().await.unwrap();
}

/// One request `method` on `/v1/streams/<name><suffix>` with `body` for each stream of `chunk`, at
/// once: their statuses.
async fn at_once(
    cell: &Cell,
    chunk: &[usize],
    method: &str,
    suffix: &str,
    body: &[u8],
) -> Vec<u16> {
    let calls = chunk.iter().map(|n| {
        let (p, name) = stream(*n);
        let path = format!("/v1/streams/{name}{suffix}");
        async move { call(cell, p, method, &path, body).await.0 }
    });
    futures_util::future::join_all(calls).await
}

/// Seals `engine` until a seal finds nothing to seal.
async fn sealed(engine: &Arc<crate::shard::ShardEngine>) {
    for _ in 0..1_000 {
        match engine
            .seal_once(crate::shard::seal::Trigger::Requested)
            .await
        {
            Ok(report) if report.object.is_some() => {}
            Ok(_) => return,
            Err(e) => panic!("a seal of the seeded streams: {e:?}"),
        }
    }
}

/// The store's latency in an arm: fixed (every call's, an `Other` GET's, in ms), or fitted.
#[derive(Clone, Copy, Debug)]
enum Latency {
    Fixed(u64, u64),
    /// **The fitted curve** (Addendum 151 (4); fitted once to the leg, written before its first
    /// run, never changed after): every call 22 ms, plus 0.25 ms for each call in flight through
    /// the store beyond 192 (counting itself), so 22 ms up to 192 in flight and 38 ms at the
    /// pool's 256. **Derivation:** confirm-4bc929eaf's own store rows (`store-latency-*-40000` and
    /// `-70000.jsonl`, every server, the seconds with at least 500 `get:other`), the store's p50
    /// binned by its calls in flight at the sample, 32 to a bin: 23 ms from 0 to 223 in flight
    /// (rows 2,594 / 2,287 / 929 / 403 / 154 / 62 / 15, p50 medians 22-23 ms) and 36 ms at 224-255
    /// (12 rows); 256-287 had 3 rows (24 ms) and is not used. The line from 22 ms at 192 to 38 ms
    /// at 256 is flat where the rows are flat and gives 36 at 248, the 224-255 bin's middle.
    Fitted,
}

/// The fitted curve's extra latency for a call that finds `n` calls in flight, itself included.
fn fitted_extra(n: usize) -> Duration {
    Duration::from_micros(250 * u64::try_from(n.saturating_sub(192)).unwrap_or(u64::MAX))
}

/// A store whose every call waits `fitted_extra` of the calls in flight through it before it
/// goes to `inner` (listings and delete streams go straight through).
#[derive(Debug)]
struct LoadedStore {
    inner: Arc<dyn ObjectStore>,
    in_flight: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Display for LoadedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LoadedStore({})", self.inner)
    }
}

/// One call in flight through a `LoadedStore`, counted until it ends.
struct InFlight<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl LoadedStore {
    /// The call's own place in flight, after its fitted wait.
    async fn enter(&self) -> InFlight<'_> {
        let n = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        let flight = InFlight(&self.in_flight);
        tokio::time::sleep(fitted_extra(n)).await;
        flight
    }
}

#[async_trait::async_trait]
impl ObjectStore for LoadedStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let _flight = self.enter().await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        let _flight = self.enter().await;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let _flight = self.enter().await;
        self.inner.get_opts(location, options).await
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        let _flight = self.enter().await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        let _flight = self.enter().await;
        self.inner.copy_opts(from, to, opts).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(locations)
    }
}

/// `objects` at `latency`, behind the production store wrapper and its pools.
fn measured(
    objects: Arc<dyn ObjectStore>,
    latency: Latency,
) -> (Arc<dyn ObjectStore>, Arc<StoreResources>) {
    let io = Arc::new(StoreResources::new(&crate::config::StorageConfig::default()));
    let (all, other) = match latency {
        Latency::Fixed(all, other) => (all, other),
        Latency::Fitted => (22, 22),
    };
    let fixed = fixed_store(objects, all, other);
    let store: Arc<dyn ObjectStore> = match latency {
        Latency::Fixed(..) => fixed,
        Latency::Fitted => Arc::new(LoadedStore {
            inner: fixed,
            in_flight: std::sync::atomic::AtomicUsize::new(0),
        }),
    };
    (Arc::new(TimingStore::new(store, io.clone())), io)
}

/// `objects` with every call `all` ms away and an `Other` GET `other` ms away.
fn fixed_store(objects: Arc<dyn ObjectStore>, all: u64, other: u64) -> Arc<dyn ObjectStore> {
    let latency = |ms: u64| FaultPlan {
        latency_pct: 100,
        latency_ms: (ms, ms),
        ..FaultPlan::CLEAN
    };
    let profile = FaultProfile::uniform(latency(all)).with_op_class(
        StoreOp::Get,
        ObjClass::Other,
        latency(other),
    );
    FaultStore::new(objects, 0xA148, profile)
}

/// One append of the closed loop: who sent it, when it was sent and answered, its status and code.
#[derive(Clone, Debug)]
struct Touch {
    sent: Instant,
    answered: Instant,
    status: u16,
    code: Option<String>,
}

/// Appender `j`'s loop until `stop`: each `INTERVAL` from its phase, one append to its next stream
/// and, if acked, a read of that stream from its start. Its appends.
async fn appender(cell: &Cell, j: usize, t0: Instant, stop: &AtomicBool) -> Vec<Touch> {
    let mine: Vec<usize> = (j..STREAMS).step_by(APPENDERS).collect();
    let phase = INTERVAL * u32::try_from(j).unwrap() / u32::try_from(APPENDERS).unwrap();
    let mut touches = Vec::new();
    for turn in 0u32.. {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        tokio::time::sleep_until(t0 + phase + INTERVAL * turn).await;
        let (p, name) = stream(mine[usize::try_from(turn).unwrap() % mine.len()]);
        let sent = Instant::now();
        let path = format!("/v1/streams/{name}/records");
        let (status, code) = call(cell, p, "POST", &path, br#"{"n":1}"#).await;
        touches.push(Touch {
            sent,
            answered: Instant::now(),
            status,
            code,
        });
        if status == 200 {
            let read = format!("{path}?maxBytes=8388608");
            call(cell, p, "GET", &read, b"").await;
        }
    }
    touches
}

/// What the sampler saw: each sample's time, the gate's judged count, requests in flight and the
/// requests waiting on a move or an open; and each child's commit groups after the publish.
#[derive(Default)]
struct Seen {
    samples: Vec<(Instant, i64, i64, i64, i64)>,
    groups: BTreeMap<String, Vec<GroupTiming>>,
}

/// The commit groups `engine` (the child `child`) recorded that `kept` has not seen, into `seen`.
fn keep_groups(
    engine: &crate::shard::ShardEngine,
    child: &str,
    kept: &mut HashSet<String>,
    seen: &mut Seen,
) {
    for group in engine.timings.lock().unwrap().iter() {
        if kept.insert(format!("{child}{group:?}")) {
            seen.groups
                .entry(child.to_string())
                .or_default()
                .push(*group);
        }
    }
}

/// The most release places taken at once: the set's size (its free count at the first sample,
/// before any split) less its fewest free.
fn released_peak(seen: &Seen) -> i64 {
    let size = seen.samples.first().map_or(0, |s| s.4);
    size - seen.samples.iter().map(|s| s.4).min().unwrap_or(size)
}

/// Samples `cell` every 2 ms until `stop`, and the children's commit groups once they exist.
async fn sampler(cell: &Cell, stop: &AtomicBool) -> Seen {
    let admission = &cell.state.admission;
    let mut seen = Seen::default();
    let mut kept: HashSet<String> = HashSet::new();
    while !stop.load(Ordering::Relaxed) {
        let free = i64::try_from(admission.release_places().available_permits()).unwrap_or(0);
        seen.samples.push((
            Instant::now(),
            admission.judged(),
            admission.active(),
            admission.waiting_places(),
            free,
        ));
        for child in CHILDREN {
            if let Some(engine) = cell.state.shards.open(child) {
                keep_groups(&engine, child, &mut kept, &mut seen);
            }
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    seen
}

/// The split of `SPLITS`, let go as soon as it parks: when it parked, when it was let go, when it
/// published, how many waited at the park,
/// and its phases.
struct Split {
    parked: Instant,
    go: Instant,
    published: Instant,
    waiting: i64,
    phases: String,
}

async fn split(cell: &Cell) -> Split {
    let parent = cell.state.shards.open(SPLITS).expect("the leaf is open");
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    parent
        .gc_state()
        .gate
        .pause_at_park(crate::topology::gate::PausePoint { reached, go });
    let clock = cell.state.runtime.clock.clone();
    let run =
        crate::topology::split::split(&cell.state.shards, &parent, "op-pace", "inst-a", &*clock);
    let control = async {
        reached_rx.await.expect("the split parks");
        let parked = Instant::now();
        let waiting = cell.state.admission.waiting_places();
        let go = Instant::now();
        assert!(go_tx.send(()).is_ok(), "the split waits for go");
        (parked, go, waiting)
    };
    let (published, (parked, go, waiting)) = futures_util::future::join(run, control).await;
    let published_at = Instant::now();
    let published = published
        .map_err(|refused| refused.to_string())
        .expect("the split publishes");
    Split {
        parked,
        go,
        published: published_at,
        waiting,
        phases: crate::topology::split::shown_phases(&published),
    }
}

/// A shed: the gate's `429 rate_limited`, or a raw `503 overloaded`.
fn refused(touch: &Touch) -> bool {
    matches!(
        (touch.status, touch.code.as_deref()),
        (429, _) | (503, Some("overloaded"))
    )
}

/// The chunk cache's hits and misses now.
fn chunk_cache() -> (u64, u64) {
    let j = crate::spill::cache::json();
    let n = |k: &str| j["chunk_cache"][k].as_u64().unwrap_or(0);
    (n("hits"), n("misses"))
}

/// **A split's release under closed-loop appenders, at s3lite's fixed latency** (A148 pin 1, A151
/// (2)-(3)): (a), released appends in flight at most the places, is the places' pin, red on
/// 4bc929eaf (a child committed 187 held appends at once); (b), (c) and (d) are do-no-harm
/// assertions, green on 4bc929eaf at this latency.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
#[ignore = "measurement, run alone under the machine's lock"]
async fn a_split_under_closed_loop_appenders_releases_its_pile_through_the_places() {
    arm("as measured", Latency::Fixed(LATENCY_MS.0, LATENCY_MS.1)).await;
}

/// The same, the store's latency halved: a do-no-harm arm, no constant changed (A149, A151 (3)).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
#[ignore = "measurement, run alone under the machine's lock"]
async fn the_release_holds_with_the_stores_latency_halved() {
    arm("halved", Latency::Fixed(LATENCY_MS.0 / 2, LATENCY_MS.1 / 2)).await;
}

/// The same, the store's latency doubled: a do-no-harm arm, no constant changed (A149, A151 (3)).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
#[ignore = "measurement, run alone under the machine's lock"]
async fn the_release_holds_with_the_stores_latency_doubled() {
    arm(
        "doubled",
        Latency::Fixed(LATENCY_MS.0 * 2, LATENCY_MS.1 * 2),
    )
    .await;
}

/// **The fitted arm** (A151 (4)): the store's latency grows with its calls in flight, along the
/// curve fitted once to the leg (`Latency::Fitted`). Run once on 4bc929eaf: if it sheds unfixed
/// and not fixed it is the strong pin; if it does not shed unfixed, it stays as a must-stay-green
/// arm, with no second fit.
///
/// **Its one run on 4bc929eaf (2026-12-01, `pace-red151`) did not shed, and was not the leg:**
/// 0 appends refused in the 5 s after the publish, judged peak 410 of 512, the largest child
/// group 105. Its pre-park judged peak was 497 (the leg's about 90), and the split's hold 4,068 ms
/// (the leg's 1,739), its checkpoint alone 1,937 ms on the loaded store, so 704 held appends were
/// answered #249's 503 `temporarily_unavailable` past the split's 2 s hold. The DST does not
/// reproduce the leg's shed; this arm is a must-stay-green arm, not a red, and not the leg.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
#[ignore = "measurement, run alone under the machine's lock"]
async fn the_release_under_a_store_whose_latency_grows_with_load() {
    arm("fitted", Latency::Fitted).await;
}

/// One arm of pin 1 at the store latency `latency`.
async fn arm(label: &str, latency: Latency) {
    let objects = super::fixture_storage::mem();
    seed(objects.clone()).await;
    let (store, io) = measured(objects, latency);
    let shared: fn(&mut crate::config::CliArgs) = |cli| cli.project_share_k = 1;
    let cell = open_cell(CellSpec {
        store,
        quotas: seeded,
        cli: shared,
        incarnation: 1,
        prefixes: LEAVES.map(String::from).to_vec(),
        ..CellSpec::open(PROJECTS)
    })
    .await;
    cell.state.admission.set_max_inflight(CAP);
    let (stop, sampled) = (AtomicBool::new(false), AtomicBool::new(false));
    let (cache0, shed0, t0) = (
        chunk_cache(),
        cell.state.admission.snapshot().shed,
        Instant::now(),
    );
    let clients =
        futures_util::future::join_all((0..APPENDERS).map(|j| appender(&cell, j, t0, &stop)));
    let watch = sampler(&cell, &sampled);
    let control = async {
        tokio::time::sleep(WARM).await;
        let held = split(&cell).await;
        tokio::time::sleep_until(held.published + AFTER).await;
        stop.store(true, Ordering::Relaxed);
        sampled.store(true, Ordering::Relaxed);
        held
    };
    let (touches, held, seen) = futures_util::future::join3(clients, control, watch).await;
    let (cache1, shed1) = (chunk_cache(), cell.state.admission.snapshot().shed);
    let touches: Vec<Touch> = touches.into_iter().flatten().collect();
    let report = Report::of(&touches, &held, &seen, t0);
    let paced = CHILDREN.map(|child| {
        cell.state
            .shards
            .open(child)
            .and_then(|engine| engine.gc_state().gate.release.reported())
    });
    println!(
        "PACE {label} {latency:?}: paced [released, placed, bounded, headroom waits, place waits, longest from park ms] {paced:?}\nPACE held {} (waiting {}) hold {} ms pause [{}]; judged peak {} / cap {CAP} (pre-park peak {}), \
         active peak {}; refused in {AFTER:?} after the publish {} {:?}; gate shed inflight +{}, \
         total +{}; released in flight peak {} (largest child group {}, groups {:?}); held waits p100 {} ms vs hold + 1 s {} ms; \
         chunk cache hits +{} misses +{}; pools (peak, waits) general {:?} commit {:?}",
        report.held,
        held.waiting,
        held.published.duration_since(held.parked).as_millis(),
        held.phases,
        report.peak,
        report.steady,
        report.active,
        report.refused,
        report.by_status,
        shed1.inflight - shed0.inflight,
        shed1.total - shed0.total,
        report.released,
        report.group,
        report.groups,
        report.longest_wait,
        report.bound,
        cache1.0 - cache0.0,
        cache1.1 - cache0.1,
        io.count_seen()[0],
        io.count_seen()[1],
    );
    println!("PACE tenths {}", report.tenths);
    engine_shutdown(&cell.state).await;
    report.assert();
}

/// What the run showed, in A148's terms.
struct Report {
    held: usize,
    peak: i64,
    steady: i64,
    active: i64,
    refused: usize,
    by_status: BTreeMap<(u16, Option<String>), usize>,
    group: u32,
    released: i64,
    groups: Vec<(String, u32)>,
    longest_wait: u128,
    bound: u128,
    tenths: String,
}

impl Report {
    fn of(touches: &[Touch], split: &Split, seen: &Seen, t0: Instant) -> Self {
        let window = split.published..split.published + AFTER;
        let after: Vec<&Touch> = touches
            .iter()
            .filter(|t| window.contains(&t.sent))
            .collect();
        let mut by_status = BTreeMap::new();
        for t in touches.iter().filter(|t| t.sent >= t0 + WARM / 2) {
            *by_status.entry((t.status, t.code.clone())).or_insert(0) += 1;
        }
        let held: Vec<&Touch> = touches
            .iter()
            .filter(|t| {
                t.sent <= split.go
                    && t.answered >= split.go
                    && t.sent + Duration::from_secs(3) > split.parked
            })
            .collect();
        let peak_in = |from: Instant, to: Instant| {
            seen.samples
                .iter()
                .filter(|s| s.0 >= from && s.0 < to)
                .map(|s| s.1)
                .max()
                .unwrap_or(0)
        };
        let groups: Vec<(String, u32)> = seen
            .groups
            .iter()
            .flat_map(|(child, gs)| gs.iter().map(move |g| (child.clone(), g.reqs)))
            .collect();
        let hold = split.published.duration_since(split.parked);
        Report {
            held: held.len(),
            peak: peak_in(split.go, split.published + AFTER),
            steady: peak_in(t0 + WARM / 2, split.parked),
            active: seen
                .samples
                .iter()
                .filter(|s| s.0 >= split.go)
                .map(|s| s.2)
                .max()
                .unwrap_or(0),
            refused: after.iter().filter(|t| refused(t)).count(),
            by_status,
            group: groups.iter().map(|g| g.1).max().unwrap_or(0),
            released: released_peak(seen),
            groups: groups.iter().take(12).cloned().collect(),
            longest_wait: held
                .iter()
                .map(|t| t.answered.duration_since(t.sent).as_millis())
                .max()
                .unwrap_or(0),
            bound: (hold + Duration::from_secs(1)).as_millis(),
            tenths: tenths(seen, split),
        }
    }

    /// The four assertions, each with its own text; every failed one is reported.
    fn assert(&self) {
        let mut failed = Vec::new();
        if self.released > PLACES {
            failed.push(format!(
                "(a) released appends in flight (places taken) left: {} right: <= {PLACES}",
                self.released
            ));
        }
        if self.peak > CAP {
            failed.push(format!(
                "(b) the write gate's judged count passed its cap left: {} right: <= {CAP}",
                self.peak
            ));
        }
        if self.refused > 0 {
            failed.push(format!(
                "(c) appends refused in the 5 s after the publish left: {} right: 0",
                self.refused
            ));
        }
        if self.longest_wait > self.bound {
            failed.push(format!(
                "(d) a held append waited past hold + 1 s left: {} ms right: <= {} ms",
                self.longest_wait, self.bound
            ));
        }
        assert!(failed.is_empty(), "A148 pin 1:\n{}", failed.join("\n"));
    }
}

/// Each tenth of a second from 1 s before the publish to 3 s after: the judged count's peak and
/// the waiting places' peak.
fn tenths(seen: &Seen, split: &Split) -> String {
    let from = split.published - Duration::from_secs(1);
    (0..40)
        .map(|k| {
            let (a, b) = (
                from + Duration::from_millis(100 * k),
                from + Duration::from_millis(100 * (k + 1)),
            );
            let inside = seen.samples.iter().filter(|s| s.0 >= a && s.0 < b);
            let (judged, waiting) = inside.fold((0, 0), |(j, w), s| (j.max(s.1), w.max(s.3)));
            format!("{}:{judged}/{waiting}", i64::try_from(k).unwrap() - 10)
        })
        .collect::<Vec<_>>()
        .join(" ")
}
