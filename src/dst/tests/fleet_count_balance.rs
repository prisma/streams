//! Count balance (edge change #236): an instance that owns more than the
//! fair share ceil(shards / members) moves one shard to a member below it,
//! through the overrides document a lag move writes, once its own move
//! cooldown (counted from its boot) and every override in the fleet are
//! older than the cooldown, and only after two consecutive passes saw the
//! imbalance. A target's lag must be under half the lag threshold.
//!
//! Every scenario runs `streams-1` over the shards 00, 01, 10 and 11 of a
//! ring whose rendezvous homes are 00 and 01 on `streams-1` and 10 and 11 on
//! `streams-2`, with 10 and 11 overridden to `streams-1`: it owns all four of
//! a share of two. The cooldown is the default 60 s on the runtime's
//! monotonic clock, which only the scenario advances; every wait is bounded.
//! A read that finds no move holds the next for a cooldown, and an instance
//! within the share reads nothing. The spread scenarios at the end (ruling
//! L5, #236 amendment S1, ratified) build cells of three and four seen
//! from `streams-2` (`spread_cell`).
use super::super::fixture_http::{HttpRig, HttpRigOptions, engine_shutdown, http_rig_build};
use super::super::fixture_runtime::RigRuntime;
use super::super::fixture_storage::mem;
use super::settled;
use crate::shard::now_ms;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[path = "fleet_count_premise.rs"]
mod count_premise;
#[path = "fleet_spread_returns.rs"]
mod spread_returns;

const PREFIXES: [&str; 4] = ["00", "01", "10", "11"];
/// The seeded overrides' age: past the 60 s move cooldown, short of
/// return-home's 300 s, so the tick keeps them.
const AGED_MS: i64 = 120_000;
/// Four count-balance passes: twice the passes a move needs.
const QUIET: Duration = Duration::from_secs(8);
/// The bound on the move once nothing holds it.
const MOVE_BUDGET: Duration = Duration::from_secs(14);

async fn put(store: &Arc<dyn ObjectStore>, path: &str, body: Vec<u8>) {
    store
        .put(&Path::from(path), PutPayload::from(body))
        .await
        .unwrap();
}

/// A live, non-draining heartbeat for `instance` with `lag_secs` of absorb
/// lag, stamped 60 s ahead so it stays fresh for the whole scenario.
async fn beat(store: &Arc<dyn ObjectStore>, instance: &str, lag_secs: u64) {
    let ts_ms = now_ms() + 60_000;
    let body = format!(
        r#"{{"instance":"{instance}","ts_ms":{ts_ms},"rps":0.0,"absorb_lag_max_secs":{lag_secs},"owned_shards":[],"draining":false,"url":"https://{instance}.invalid"}}"#
    );
    put(store, &format!("fleet/{instance}.json"), body.into_bytes()).await;
}

/// The desired count.
async fn seed_count(store: &Arc<dyn ObjectStore>, count: u64, epoch: u64) {
    let body = format!(r#"{{"count":{count},"epoch":{epoch},"reason":"seed","computed_at_ms":0}}"#);
    put(store, "fleet/desired.json", body.into_bytes()).await;
}

/// The overrides document: 10 and 11 to `streams-1`, `ages_ms` old.
async fn seed_overrides(store: &Arc<dyn ObjectStore>, ages_ms: [i64; 2]) {
    let now = now_ms();
    let overrides = crate::fleet::Overrides {
        entries: [("10", ages_ms[0]), ("11", ages_ms[1])]
            .into_iter()
            .map(|(prefix, age)| {
                let entry = crate::fleet::OverrideEntry {
                    to: "streams-1".to_string(),
                    ms: now - age,
                };
                (prefix.to_string(), entry)
            })
            .collect(),
        ..Default::default()
    };
    put(
        store,
        "fleet/overrides.json",
        serde_json::to_vec(&overrides).unwrap(),
    )
    .await;
}

/// The stored overrides document's entries: prefix -> (target, ms).
async fn entries(rig: &HttpRig) -> BTreeMap<String, (String, i64)> {
    let (overrides, _) = rig.state.fleet.read_overrides().await.unwrap();
    overrides
        .entries
        .into_iter()
        .map(|(prefix, entry)| (prefix, (entry.to, entry.ms)))
        .collect()
}

/// The count held at the seeded two: the controller reads the host's cores, and on a loaded host it
/// raises the count, so the holder would pin for ordinals the scenario never boots (the join's
/// C7). Setup only.
fn held_at_two(cli: &mut crate::config::CliArgs) {
    cli.fleet_max = 2;
}

/// `streams-1` over `fleet` with shard 00 open, its fleet started under the
/// command line `cli` edits; returns once the tick has published a ring of
/// `members`.
async fn started(
    fleet: Arc<dyn ObjectStore>,
    members: usize,
    cli: fn(&mut crate::config::CliArgs),
) -> HttpRig {
    let rig = booted(fleet, cli).await;
    launched(&rig);
    published(&rig, members).await;
    rig
}

/// `streams-1` over `fleet` with shard 00 open and no view, its fleet not yet started.
async fn booted(fleet: Arc<dyn ObjectStore>, cli: fn(&mut crate::config::CliArgs)) -> HttpRig {
    let ring = ["streams-1".to_string(), "streams-2".to_string()];
    let homes: Vec<usize> = PREFIXES
        .iter()
        .map(|prefix| crate::ownership::ring_pick(prefix, &ring))
        .collect();
    assert_eq!(homes, [0, 0, 1, 1], "the ring's homes the scenarios assume");
    let rig = http_rig_build(
        mem(),
        RigRuntime::first(),
        HttpRigOptions {
            fleet_store: Some(fleet),
            instance: Some("streams-1".into()),
            prefixes: PREFIXES
                .iter()
                .map(|prefix| (*prefix).to_string())
                .collect(),
            cli,
            ..Default::default()
        },
    )
    .await;
    // A fleet instance opens nothing before a view (edge change #263): a view of this instance
    // alone opens 00, and is withdrawn so the ring asserted below is the tick's own.
    let owner = || vec!["streams-1".to_string()];
    rig.state
        .ownership
        .set_view(owner(), std::collections::HashMap::new());
    let crate::sharddir::OpenOutcome::Ready(engine) = rig
        .state
        .shards
        .open_or_wait("00", Duration::from_secs(5))
        .await
    else {
        panic!("shard 00 opens");
    };
    drop(engine);
    rig.state
        .ownership
        .set_view(Vec::new(), std::collections::HashMap::new());
    rig
}

/// Start the fleet; a fleet that did not start fails here at once, not after its waits.
fn launched(rig: &HttpRig) {
    assert!(crate::fleet::start_configured(
        rig.state.clone(),
        &rig.tasks
    ));
    let tasks = rig.tasks.monitor().snapshot();
    assert!(
        tasks.iter().any(|t| t.name == "fleet"),
        "the fleet tick runs"
    );
}

/// Wait, bounded, for the tick to publish a ring of `members`.
async fn published(rig: &HttpRig, members: usize) {
    settled(Duration::from_secs(10), || {
        rig.state.ownership.ring_active().len() == members
    })
    .await;
    assert_eq!(
        rig.state.ownership.ring_active().len(),
        members,
        "the tick publishes the ring"
    );
}

/// Wait out `QUIET` and assert the stored entries are still `seeded`.
async fn holds(rig: &HttpRig, seeded: &BTreeMap<String, (String, i64)>, why: &str) {
    tokio::time::sleep(QUIET).await;
    assert_eq!(&entries(rig).await, seeded, "{why}");
    assert!(rig.state.shards.is_open("00"), "{why}: 00 stays");
}

/// Wait, bounded, for the move of 00; assert it is the only change to
/// `seeded` and that 00 closed here.
async fn moves_00(rig: &HttpRig, seeded: &BTreeMap<String, (String, i64)>) {
    moves_00_as(rig, seeded, "00 moves to streams-2").await;
}

/// [`moves_00`], its move asserted as `why`.
async fn moves_00_as(rig: &HttpRig, seeded: &BTreeMap<String, (String, i64)>, why: &str) {
    let deadline = tokio::time::Instant::now() + MOVE_BUDGET;
    let mut stored = entries(rig).await;
    while !stored.contains_key("00") && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
        stored = entries(rig).await;
    }
    let moved = stored.remove("00").map(|(to, _)| to);
    assert_eq!(moved.as_deref(), Some("streams-2"), "{why}");
    assert_eq!(&stored, seeded, "the seeded overrides stay as they were");
    settled(Duration::from_secs(10), || !rig.state.shards.is_open("00")).await;
    assert!(
        !rig.state.shards.is_open("00"),
        "the moved shard closes here"
    );
}

async fn stop(rig: HttpRig) {
    let report = rig.tasks.shutdown(Duration::from_secs(3)).await;
    assert!(report.aborted.is_empty(), "{report:?}");
    engine_shutdown(&rig.state).await;
}

/// The positive path and its boot cooldown: nothing moves until this
/// instance's own cooldown has run from its boot, then exactly one shard,
/// 00, moves to the member below the share, and the next waits a cooldown:
/// the mover reads nothing more (it lists no heartbeats), though it still
/// owns three of a share of two. The tick's own possession yield would close
/// 00 without the mover's retirement, so only the reads show the mover took
/// its committed move as made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_count_move_waits_out_the_boot_cooldown_then_moves_one_shard() {
    let inner = mem();
    seed_count(&inner, 2, 1).await;
    seed_overrides(&inner, [AGED_MS, AGED_MS]).await;
    beat(&inner, "streams-2", 0).await;
    let fleet = Arc::new(Listings {
        inner,
        fleet: AtomicU64::new(0),
    });
    let rig = started(fleet.clone(), 2, held_at_two).await;
    let seeded = entries(&rig).await;
    assert_eq!(seeded.keys().collect::<Vec<_>>(), ["10", "11"]);
    holds(&rig, &seeded, "no move within the boot cooldown").await;
    rig.clock.advance_monotonic(Duration::from_secs(61));
    let deadline = tokio::time::Instant::now() + MOVE_BUDGET;
    while !entries(&rig).await.contains_key("00") && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(entries(&rig).await.contains_key("00"), "00 moves in time");
    let listed = fleet.fleet.load(Ordering::SeqCst);
    moves_00(&rig, &seeded).await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(entries(&rig).await.len(), 3, "one move per cooldown");
    assert_eq!(
        fleet.fleet.load(Ordering::SeqCst),
        listed,
        "a committed move holds the mover's reads for a cooldown"
    );
    stop(rig).await;
}

/// A fleet store that counts the listings of the heartbeat namespace.
#[derive(Debug)]
struct Listings {
    inner: Arc<dyn ObjectStore>,
    fleet: AtomicU64,
}
impl std::fmt::Display for Listings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "counted-fleet-listings")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Listings {
    async fn put_opts(
        &self,
        path: &Path,
        body: PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(path, body, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(
        &self,
        path: &Path,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(path, opts).await
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }
    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        if prefix.is_some_and(|prefix| prefix.as_ref() == "fleet") {
            self.fleet.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

/// A member within the share reads nothing for the count balance: no
/// listing of the heartbeats, which the tick itself makes only on its first
/// pass and every 30th after it (a minute).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_member_within_the_share_reads_nothing_for_the_count_balance() {
    let inner = mem();
    seed_count(&inner, 2, 1).await;
    put(
        &inner,
        "fleet/overrides.json",
        br#"{"entries":{}}"#.to_vec(),
    )
    .await;
    beat(&inner, "streams-2", 0).await;
    let fleet = Arc::new(Listings {
        inner,
        fleet: AtomicU64::new(0),
    });
    let rig = started(fleet.clone(), 2, held_at_two).await;
    rig.clock.advance_monotonic(Duration::from_secs(61));
    let listed = fleet.fleet.load(Ordering::SeqCst);
    assert!(listed > 0, "the tick's first pass lists the heartbeats");
    tokio::time::sleep(QUIET).await;
    assert_eq!(
        fleet.fleet.load(Ordering::SeqCst),
        listed,
        "streams-1 owns 00 and 01, its share of two"
    );
    assert!(entries(&rig).await.is_empty(), "and moves nothing");
    stop(rig).await;
}

/// The target rule is the lag move's: a lag under the receive line (Addendum 94 §3: the seal's
/// 45 s trigger, a tick and a beat). At the 49 s line nothing moves; a second under it, 00 does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_member_at_the_receive_line_receives_no_count_move() {
    let fleet = mem();
    seed_count(&fleet, 2, 1).await;
    seed_overrides(&fleet, [AGED_MS, AGED_MS]).await;
    beat(&fleet, "streams-2", 49).await;
    let rig = started(fleet.clone(), 2, held_at_two).await;
    let seeded = entries(&rig).await;
    rig.clock.advance_monotonic(Duration::from_secs(61));
    holds(&rig, &seeded, "a target at the receive line").await;
    beat(&fleet, "streams-2", 48).await;
    // The read that found no target held the next for a cooldown.
    rig.clock.advance_monotonic(Duration::from_secs(61));
    moves_00(&rig, &seeded).await;
    stop(rig).await;
}

/// **A pending join holds every count move for `JOIN_PHASE` from the first tick's read; count
/// balance moves at its first read after, at most one move cooldown later** (GATE-DECISION-s22-
/// join-2026-11-20 Addenda 94 §2, 95, 106, 109). The document lists `streams-1` and `streams-2`
/// (only a join CAS lists a joiner), the count rises to three at once, stamped now, and `streams-3`
/// never beats. The first tick is held after its documents' read, before its eager opens and
/// return-home, while the clock passes the boot cooldown: `streams-1`, past the share of two by
/// the seeded entries, moves nothing, since a share about to become a third's would move leaves
/// the join then moves again, and still nothing a second short of `JOIN_PHASE` after boot, so the
/// hold does not lapse early. The instance first saw the join pending at that read, before
/// anything the tick can skip, so the hold lapses at `JOIN_PHASE` on its own clock however late
/// the tick reached return-home, and count balance moves 00 at its first read after the lapse: a
/// held read paces the next by one move cooldown, so 00 moves by `JOIN_PHASE` and one move
/// cooldown after boot, as with no rise. `fleet::pending`'s unit tests pin the exact lapse.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_pending_join_holds_the_count_move_for_join_phase_and_one_cooldown() {
    let fleet = mem();
    let now = now_ms();
    let body = format!(r#"{{"count":3,"epoch":2,"reason":"seed","computed_at_ms":{now}}}"#);
    put(&fleet, "fleet/desired.json", body.into_bytes()).await;
    seed_overrides(&fleet, [AGED_MS, AGED_MS]).await;
    super::super::fixture_members::joined_peer(&fleet, "streams-2").await;
    let first = RigRuntime::first();
    super::super::fixture_members::seed_members(&fleet, &[("streams-1", &first)]).await;
    let rig = booted(fleet.clone(), |cli| cli.fleet_max = 3).await;
    let (reached, read) = tokio::sync::oneshot::channel();
    let (go, held) = tokio::sync::oneshot::channel();
    let point = crate::topology::gate::PausePoint { reached, go: held };
    rig.state.fleet.standing().pause_view_publication(point);
    launched(&rig);
    let read = tokio::time::timeout(Duration::from_secs(10), read).await;
    let read = matches!(read, Ok(Ok(())));
    assert!(read, "the first tick reads the documents");
    let seeded = entries(&rig).await;
    let booting = Duration::from_secs(61);
    rig.clock.advance_monotonic(booting);
    holds(&rig, &seeded, "a pending join holds the count move").await;
    assert!(go.send(()).is_ok(), "the held tick goes on");
    published(&rig, 2).await;
    let (phase, second) = (crate::fleet::JOIN_PHASE, Duration::from_secs(1));
    rig.clock.advance_monotonic(phase - booting - second);
    holds(&rig, &seeded, "a second short of JOIN_PHASE").await;
    let cooldown = rig.state.config.fleet.rebalance_move_cooldown_secs;
    rig.clock
        .advance_monotonic(second + Duration::from_secs(cooldown));
    let why = "00 moves to streams-2 by JOIN_PHASE and one move cooldown";
    moves_00_as(&rig, &seeded, why).await;
    stop(rig).await;
}

/// A ring of one holds every shard within its share: nothing moves. Once
/// the desired count names a second member, 00 does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_ring_of_one_makes_no_count_move() {
    let fleet = mem();
    seed_count(&fleet, 1, 1).await;
    seed_overrides(&fleet, [AGED_MS, AGED_MS]).await;
    beat(&fleet, "streams-2", 0).await;
    // The test process's CPU, which every concurrent test shares, would
    // otherwise scale the ring out to the beating streams-2.
    let rig = started(fleet.clone(), 1, |cli| cli.fleet_max = 1).await;
    let seeded = entries(&rig).await;
    rig.clock.advance_monotonic(Duration::from_secs(61));
    holds(&rig, &seeded, "a ring of one").await;
    seed_count(&fleet, 2, 2).await;
    // The seeded `streams-2` has no process: list it as its join would have (the join ruling,
    // Addendum 3), stamped with its seeded beat's boot id (none: empty).
    super::super::fixture_members::seed_joined(&fleet, "streams-2", "").await;
    moves_00(&rig, &seeded).await;
    stop(rig).await;
}

/// A heartbeat from an instance no desired count names is no ring member,
/// so it receives no shard however idle it is: `pick` draws its targets from
/// the active members only. streams-10 beats beside streams-2, idle as it
/// is, and sorts before it by name, so a target drawn from the heartbeats
/// would be streams-10; 00 moves to streams-2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_heartbeat_outside_the_ring_receives_no_count_move() {
    let fleet = mem();
    seed_count(&fleet, 2, 1).await;
    seed_overrides(&fleet, [AGED_MS, AGED_MS]).await;
    beat(&fleet, "streams-10", 0).await;
    beat(&fleet, "streams-2", 0).await;
    let rig = started(fleet, 2, held_at_two).await;
    let seeded = entries(&rig).await;
    rig.clock.advance_monotonic(Duration::from_secs(61));
    moves_00(&rig, &seeded).await;
    stop(rig).await;
}

/// Any override younger than the move cooldown, here a peer's move of 10,
/// holds every count move in the fleet. Once it has aged, 00 moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_fresh_override_anywhere_holds_the_count_move() {
    let fleet = mem();
    seed_count(&fleet, 2, 1).await;
    seed_overrides(&fleet, [0, AGED_MS]).await;
    beat(&fleet, "streams-2", 0).await;
    let rig = started(fleet.clone(), 2, held_at_two).await;
    let fresh = entries(&rig).await;
    rig.clock.advance_monotonic(Duration::from_secs(61));
    holds(&rig, &fresh, "an override younger than the cooldown").await;
    seed_overrides(&fleet, [AGED_MS, AGED_MS]).await;
    let aged = entries(&rig).await;
    // The young override held the reads for the rest of its cooldown.
    rig.clock.advance_monotonic(Duration::from_secs(61));
    moves_00(&rig, &aged).await;
    stop(rig).await;
}

/// **A count move prunes every override that names no leaf** (edge #251 amendment R3's carry,
/// before #149's ramp): beside the two seeded moves, the document holds what a split of `1` and a
/// merge of `000` and `001` leave behind (an entry for each, aged as the moves), none of them a
/// leaf of the cell's stored topology. The move of 00 to `streams-2` writes the document with only
/// the stored leaves' entries: 00, 10 and 11.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_count_move_prunes_every_override_that_names_no_leaf() {
    let inner = mem();
    seed_count(&inner, 2, 1).await;
    let now = now_ms();
    let entry = |to: &str| crate::fleet::OverrideEntry {
        to: to.to_string(),
        ms: now - AGED_MS,
    };
    let overrides = crate::fleet::Overrides {
        entries: [
            ("10", entry("streams-1")),
            ("11", entry("streams-1")),
            ("1", entry("streams-1")),
            ("000", entry("streams-2")),
            ("001", entry("streams-2")),
        ]
        .into_iter()
        .map(|(prefix, entry)| (prefix.to_string(), entry))
        .collect(),
        ..Default::default()
    };
    let body = serde_json::to_vec(&overrides).unwrap();
    put(&inner, "fleet/overrides.json", body).await;
    beat(&inner, "streams-2", 0).await;
    let rig = started(inner, 2, held_at_two).await;
    let topology = crate::topology::model::Topology {
        version: 1,
        shards: rig.state.shards.prefixes().shards.clone(),
        last_op: None,
        max_request_body_bytes: None,
    };
    let raw = serde_json::to_vec(&topology).unwrap();
    put(&rig.state.data_store, "topology.json", raw).await;
    rig.clock.advance_monotonic(Duration::from_secs(61));
    let deadline = tokio::time::Instant::now() + MOVE_BUDGET;
    while !entries(&rig).await.contains_key("00") && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let stored = entries(&rig).await;
    let named: Vec<&str> = stored.keys().map(String::as_str).collect();
    assert_eq!(named, ["00", "10", "11"], "only the stored leaves' entries");
    stop(rig).await;
}

/// **Return-home counts its home's reserved shards** (S4-DESIGN §4.4). The ring is `streams-1`
/// (this rig) and `streams-2`, which reserves one shard for a split of its own. Of the four shards,
/// one whose ring home is `streams-2` sits overridden on `streams-1`, aged past return-home's
/// 300 s; `streams-2` holds one other (younger overrides, which return-home skips, make it
/// exactly one). Returning the aged shard would put `streams-2` at one held, one returned and one
/// reserved, past its fair share of two, so through four ticks the override stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn return_home_counts_its_homes_reserved_shards() {
    let ring = ["streams-1", "streams-2"].map(String::from).to_vec();
    let home = |p: &str| ring[crate::ownership::ring_pick(p, &ring)].clone();
    let (to_s2, to_s1): (Vec<&str>, Vec<&str>) =
        PREFIXES.iter().partition(|p| home(p) == "streams-2");
    let aged = *to_s2.first().expect("the ring gives streams-2 a shard");
    let now = now_ms();
    let mut entries = vec![(aged, "streams-1", now - 400_000)];
    match to_s2.get(1) {
        // streams-2 keeps its second ring shard; any further ones move to streams-1.
        Some(_) => entries.extend(to_s2[2..].iter().map(|p| (*p, "streams-1", now - 30_000))),
        // streams-2 has no other ring shard: give it one of streams-1's.
        None => entries.push((to_s1[0], "streams-2", now - 30_000)),
    }
    let body = entries
        .iter()
        .map(|(p, to, ms)| format!(r#""{p}":{{"to":"{to}","ms":{ms}}}"#))
        .collect::<Vec<_>>()
        .join(",");
    let inner = mem();
    let beat = format!(
        r#"{{"instance":"streams-2","ts_ms":{},"rps":0.0,"cpu_pct":0.0,"inflight":0,"owned_shards":[],"draining":false,"reserved_shards":1,"url":"https://streams-2.invalid"}}"#,
        now + 60_000
    );
    for (path, doc) in [
        (
            "fleet/desired.json",
            r#"{"count":2,"epoch":1,"reason":"seed","computed_at_ms":0}"#.to_string(),
        ),
        (
            "fleet/overrides.json",
            format!(r#"{{"entries":{{{body}}}}}"#),
        ),
        ("fleet/streams-2.json", beat),
    ] {
        inner
            .put(&Path::from(path), PutPayload::from(doc))
            .await
            .unwrap();
    }
    let rig = http_rig_build(
        mem(),
        RigRuntime::first(),
        HttpRigOptions {
            fleet_store: Some(inner.clone()),
            instance: Some("streams-1".into()),
            prefixes: PREFIXES.map(String::from).to_vec(),
            ..Default::default()
        },
    )
    .await;
    assert!(crate::fleet::start_configured(
        rig.state.clone(),
        &rig.tasks
    ));
    settled(Duration::from_secs(12), || {
        rig.state.ownership.ring_active() == ring
    })
    .await;
    // Four ticks (a 2 s period), each reading the aged override as a return-home candidate.
    tokio::time::sleep(Duration::from_secs(8)).await;
    let (overrides, _) = rig.state.fleet.read_overrides().await.unwrap();
    let kept = overrides.entries.get(aged).map(|entry| entry.to.as_str());
    let all: Vec<(&String, &str)> = overrides
        .entries
        .iter()
        .map(|(prefix, entry)| (prefix, entry.to.as_str()))
        .collect();
    assert_eq!(kept, Some("streams-1"), "{aged} stays: {all:?}");
    let report = rig.tasks.shutdown(Duration::from_secs(3)).await;
    assert!(report.aborted.is_empty(), "{report:?}");
    engine_shutdown(&rig.state).await;
}

/// The overrides document: each `(prefix, to)` of `placed`, [`AGED_MS`] old.
async fn seed_placed(store: &Arc<dyn ObjectStore>, placed: &[(&str, &str)]) {
    let ms = now_ms() - AGED_MS;
    let entries = placed.iter().map(|(prefix, to)| {
        let entry = crate::fleet::OverrideEntry {
            to: (*to).to_string(),
            ms,
        };
        ((*prefix).to_string(), entry)
    });
    let overrides = crate::fleet::Overrides {
        entries: entries.collect(),
        ..Default::default()
    };
    put(
        store,
        "fleet/overrides.json",
        serde_json::to_vec(&overrides).unwrap(),
    )
    .await;
}

/// 00's override deleted, as a return-home by its holder leaves the document: no entry for it.
async fn return_00(store: &Arc<dyn ObjectStore>) {
    let path = Path::from("fleet/overrides.json");
    let body = store.get(&path).await.unwrap().bytes().await.unwrap();
    let mut overrides: crate::fleet::Overrides = serde_json::from_slice(&body).unwrap();
    assert!(
        overrides.entries.remove("00").is_some(),
        "00 was placed away"
    );
    put(
        store,
        "fleet/overrides.json",
        serde_json::to_vec(&overrides).unwrap(),
    )
    .await;
}

/// Seed `placed` (00 to `streams-2` among them), start `streams-1`, and return 00 to it half a
/// move cooldown after its boot: returns once its view names it 00's owner, with the entries then
/// stored, and the clock at the boot cooldown's end, 31 s after 00's return. The shards the ring
/// gives it at boot are noted by count balance's passes before the clock moves.
async fn returned_at_half_cooldown(
    placed: &[(&str, &str)],
) -> (HttpRig, BTreeMap<String, (String, i64)>) {
    let inner = mem();
    seed_count(&inner, 2, 1).await;
    seed_placed(&inner, placed).await;
    beat(&inner, "streams-2", 0).await;
    let rig = started(inner.clone(), 2, held_at_two).await;
    // Two count-balance passes (a 2 s tick) note the shards the ring gives `streams-1` at boot.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let owner = |rig: &HttpRig| rig.state.ownership.effective_owner("00");
    settled(Duration::from_secs(10), || {
        owner(&rig).as_deref() == Some("streams-2")
    })
    .await;
    assert_eq!(owner(&rig).as_deref(), Some("streams-2"), "00 starts away");
    rig.clock.advance_monotonic(Duration::from_secs(30));
    return_00(&inner).await;
    settled(Duration::from_secs(10), || {
        owner(&rig).as_deref() == Some("streams-1")
    })
    .await;
    assert_eq!(
        owner(&rig).as_deref(),
        Some("streams-1"),
        "00 is returned here"
    );
    let seeded = entries(&rig).await;
    rig.clock.advance_monotonic(Duration::from_secs(31));
    (rig, seeded)
}

/// **A leaf just given to a member is not count-balanced away within a move cooldown of its
/// arrival** (GATE-DECISION-s22-join-2026-11-20 Addendum 148 §3). A return-home leaves no
/// override, so neither the return window nor the cooldown since the fleet's newest override sees
/// it. 00 comes home to `streams-1` by its override's deletion half a cooldown after boot, while
/// 01, 10 and 11 are pinned to it by entries inside the return window: past its share of two, with
/// only 00 movable, it moves nothing at the boot cooldown's end (00 arrived 31 s before); 00 moves
/// once it has been here a cooldown (the empty read holds the next for one). 00 is never opened in
/// that window: its arrival is the view that names it here, not an open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_leaf_returned_here_waits_a_move_cooldown_before_a_count_move() {
    let placed = [
        ("00", "streams-2"),
        ("01", "streams-1"),
        ("10", "streams-1"),
        ("11", "streams-1"),
    ];
    let (rig, seeded) = returned_at_half_cooldown(&placed).await;
    assert_eq!(seeded.keys().collect::<Vec<_>>(), ["01", "10", "11"]);
    let opened = |rig: &HttpRig| rig.state.shards.is_open("00");
    assert!(!opened(&rig), "00 is returned here, never opened");
    let why = "00 was returned here 31 s ago: no count move within a move cooldown of its arrival";
    tokio::time::sleep(QUIET).await;
    assert_eq!(entries(&rig).await, seeded, "{why}");
    assert!(!opened(&rig), "00 stays unopened through the cooldown");
    rig.clock.advance_monotonic(Duration::from_secs(61));
    moves_00_as(&rig, &seeded, "00 moves once it has been here a cooldown").await;
    stop(rig).await;
}

/// **A leaf resident here longer than a move cooldown moves as before**, beside one just returned
/// (Addendum 148 §3): with 01 here since boot by the ring and 00 returned 31 s before the boot
/// cooldown's end, count balance moves 01, the first of its leaves by name that may move, and
/// leaves 00.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_leaf_resident_a_cooldown_moves_beside_one_just_returned() {
    let placed = [
        ("00", "streams-2"),
        ("10", "streams-1"),
        ("11", "streams-1"),
    ];
    let (rig, seeded) = returned_at_half_cooldown(&placed).await;
    assert_eq!(seeded.keys().collect::<Vec<_>>(), ["10", "11"]);
    let deadline = tokio::time::Instant::now() + MOVE_BUDGET;
    let mut stored = entries(&rig).await;
    while stored.len() == seeded.len() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
        stored = entries(&rig).await;
    }
    let moved: Vec<(&String, &str)> = stored
        .iter()
        .filter(|(prefix, _)| !seeded.contains_key(*prefix))
        .map(|(prefix, (to, _))| (prefix, to.as_str()))
        .collect();
    let want = "01".to_string();
    assert_eq!(
        moved,
        [(&want, "streams-2")],
        "the resident 01 moves, the returned 00 stays"
    );
    stop(rig).await;
}

/// Only the test moves the count: the ring of `streams-1` to `streams-3`, no growth on the test
/// host's cores and no shrink before an hour.
fn held_at_three(cli: &mut crate::config::CliArgs) {
    cli.fleet_max = 3;
    cli.scale_in_secs = 3_600;
}

/// [`held_at_three`] for the ring of four.
fn held_at_four(cli: &mut crate::config::CliArgs) {
    cli.fleet_max = 4;
    cli.scale_in_secs = 3_600;
}

/// Each of `prefixes`' ring homes over `ring`.
fn homes_over<'a>(prefixes: &[&str], ring: &[&'a str]) -> Vec<&'a str> {
    let members: Vec<String> = ring.iter().map(|member| (*member).to_string()).collect();
    let home = |prefix: &&str| ring[crate::ownership::ring_pick(prefix, &members)];
    prefixes.iter().map(home).collect()
}

/// A spread scenario's cell, seen from `me` (the rig).
struct Cell<'a> {
    me: &'a str,
    ring: &'a [&'a str],
    prefixes: &'a [&'a str],
    /// (prefix, to, age in ms) in the overrides document.
    placed: &'a [(&'a str, &'a str, i64)],
    /// (member, shards) a peer's beat reserves for a split of its own.
    reserved: &'a [(&'a str, u32)],
    cli: fn(&mut crate::config::CliArgs),
}

/// A live beat for `instance` at no lag that reserves `reserved` shards, stamped 60 s ahead.
async fn reserving_beat(store: &Arc<dyn ObjectStore>, instance: &str, reserved: u32) {
    let ts_ms = now_ms() + 60_000;
    let body = format!(
        r#"{{"instance":"{instance}","ts_ms":{ts_ms},"rps":0.0,"absorb_lag_max_secs":0,"owned_shards":[],"draining":false,"reserved_shards":{reserved},"url":"https://{instance}.invalid"}}"#
    );
    put(store, &format!("fleet/{instance}.json"), body.into_bytes()).await;
}

/// A cell of `ring` seen from `me` (the rig): the count at the ring's size, every member listed,
/// `me` with the rig's boot (setup only, listed as its join would have listed it, so the scenario
/// is the spread's, not the join's), every other member a beat at no lag with no process behind
/// it (reserving its `reserved` shards), and `placed` in the overrides document. Returns once the
/// tick has published `ring`.
async fn spread_cell(cell: Cell<'_>) -> HttpRig {
    let inner = mem();
    spread_cell_on(inner.clone(), inner, cell).await
}

/// [`spread_cell`] seeded on `inner`, the rig's fleet store `fleet` (`inner` behind a fault store).
async fn spread_cell_on(
    inner: Arc<dyn ObjectStore>,
    fleet: Arc<dyn ObjectStore>,
    cell: Cell<'_>,
) -> HttpRig {
    let Cell {
        me,
        ring,
        prefixes,
        placed,
        reserved,
        cli,
    } = cell;
    let runtime = RigRuntime::first();
    let boot = runtime.caps.identity.boot_id.clone();
    seed_count(&inner, u64::try_from(ring.len()).unwrap(), 1).await;
    let now = now_ms();
    let member = |name: &&str| crate::fleet::Member {
        name: (*name).to_string(),
        boot_id: (*name == me).then(|| boot.clone()),
    };
    let entry = |(prefix, to, age): &(&str, &str, i64)| {
        let to = (*to).to_string();
        let entry = crate::fleet::OverrideEntry { to, ms: now - age };
        ((*prefix).to_string(), entry)
    };
    let overrides = crate::fleet::Overrides {
        entries: placed.iter().map(entry).collect(),
        members: Some(ring.iter().map(member).collect()),
        ..Default::default()
    };
    let body = serde_json::to_vec(&overrides).unwrap();
    put(&inner, "fleet/overrides.json", body).await;
    for peer in ring.iter().filter(|member| **member != me) {
        let shards = reserved.iter().find(|(member, _)| member == peer);
        reserving_beat(&inner, peer, shards.map_or(0, |(_, n)| *n)).await;
    }
    let options = HttpRigOptions {
        fleet_store: Some(fleet),
        instance: Some(me.to_string()),
        prefixes: prefixes
            .iter()
            .map(|prefix| (*prefix).to_string())
            .collect(),
        cli,
        ..Default::default()
    };
    let rig = http_rig_build(mem(), runtime, options).await;
    launched(&rig);
    let want: Vec<String> = ring.iter().map(|member| (*member).to_string()).collect();
    settled(Duration::from_secs(12), || {
        rig.state.ownership.ring_active() == want
    })
    .await;
    assert_eq!(
        rig.state.ownership.ring_active(),
        want,
        "the tick publishes the ring"
    );
    rig
}

/// **Return-home lands no leaf on a member it would leave two past another** (the lead's ruling L5,
/// edge change #236 amendment S1, ratified). confirm-26dcd1f7b's 40k settle: over
/// `streams-1` to `streams-3` the ring homes both of leaf 0's children, 00 and 01, on
/// `streams-1`; `streams-2` (this rig) holds 01 by an override past the return window and
/// `streams-3` holds 10 and 11 (11 by a young override). Returning 01 would leave `streams-1` two
/// and `streams-2` none; before the hold it did (within `streams-1`'s share of two), and at 70k
/// `streams-1` ran out of admission while its peers held fewer. Through four ticks 01 stays,
/// held as `spread`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn return_home_lands_no_leaf_where_it_opens_a_gap_of_two() {
    let ring = ["streams-1", "streams-2", "streams-3"];
    assert_eq!(
        homes_over(&PREFIXES, &ring),
        ["streams-1", "streams-1", "streams-3", "streams-2"],
        "the ring's homes the scenario assumes"
    );
    let placed = [("01", "streams-2", 400_000), ("11", "streams-3", 30_000)];
    let rig = spread_cell(Cell {
        me: "streams-2",
        ring: &ring,
        prefixes: &PREFIXES,
        placed: &placed,
        reserved: &[],
        cli: held_at_three,
    })
    .await;
    tokio::time::sleep(QUIET).await;
    let stored = entries(&rig).await;
    let kept = stored.get("01").map(|(to, _)| to.as_str());
    assert_eq!(kept, Some("streams-2"), "01 stays on streams-2: {stored:?}");
    assert_eq!(
        crate::fleet::return_held(&rig.state, "01"),
        Some("spread"),
        "01's return is held as opening a gap of two"
    );
    stop(rig).await;
}

/// **A member two past a healthy member gives it one while nobody is past the share** (the lead's
/// ruling L5, edge change #236 amendment S1, ratified). confirm-26dcd1f7b's 70k burst 2 in
/// small: five leaves over four members, the bare ring placing 01 on `streams-1`, 101 and 11 on
/// `streams-2` (this rig), none on `streams-3`, and 00 and 100 on `streams-4`: 1-2-0-2 against a
/// share of two. Nobody is past it, so before the spread rule nothing moved and `streams-3` idled.
/// Now, once the boot cooldown has run, `streams-2` (the first by name of the two holding two)
/// moves 101, the first of its leaves by name, to `streams-3`, and nothing else moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_member_two_past_an_empty_member_gives_it_one_within_the_share() {
    let ring = ["streams-1", "streams-2", "streams-3", "streams-4"];
    let prefixes = ["00", "01", "100", "101", "11"];
    assert_eq!(
        homes_over(&prefixes, &ring),
        [
            "streams-4",
            "streams-1",
            "streams-4",
            "streams-2",
            "streams-2"
        ],
        "the ring's homes the scenario assumes"
    );
    let rig = spread_cell(Cell {
        me: "streams-2",
        ring: &ring,
        prefixes: &prefixes,
        placed: &[],
        reserved: &[],
        cli: held_at_four,
    })
    .await;
    // Two count-balance passes (a 2 s tick) note the leaves the ring gives `streams-2` at boot.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(
        entries(&rig).await.is_empty(),
        "no move within the boot cooldown"
    );
    rig.clock.advance_monotonic(Duration::from_secs(61));
    let deadline = tokio::time::Instant::now() + MOVE_BUDGET;
    let mut stored = entries(&rig).await;
    while stored.is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
        stored = entries(&rig).await;
    }
    let moved: Vec<(&str, &str)> = stored
        .iter()
        .map(|(prefix, (to, _))| (prefix.as_str(), to.as_str()))
        .collect();
    assert_eq!(
        moved,
        [("101", "streams-3")],
        "101 moves to streams-3, alone"
    );
    stop(rig).await;
}
