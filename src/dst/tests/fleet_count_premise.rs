//! Count balance's premise at its commit (the lead's ruling L12 B; record-72a4c7392 at 40k):
//! count balance plans from its own read of the fleet, and another mover on the same giver can
//! commit between that read and the count move's commit. On the leg, return-home's handoff of `1`
//! off `streams-2` committed while count balance's read still had `streams-2` holding two of three
//! leaves, and count balance then moved `01` too, leaving `streams-2` none and `streams-3` three
//! quarters of the keyspace. The commit re-checks the premise on the document it replaces and
//! writes nothing once it no longer holds.
//!
//! The premise's other half (the lead's ruling L15, mode A of the record red): a joiner the tie
//! rule's returns leave with nothing is fed by count balance on the member past its share, one move
//! cooldown after that member's boot, by `Change::Balance`.
use super::{AGED_MS, Cell, MOVE_BUDGET, QUIET, entries, held_at_three, homes_over, stop};
use crate::dst::dst_tests::fixture_http::HttpRig;
use crate::dst::dst_tests::fixture_runtime::RigRuntime;
use crate::dst::dst_tests::fleet_record as record;
use crate::dst::fault_store::{FaultProfile, FaultStore};
use crate::dst::{ObjClass, StoreOp};
use crate::fleet::handoff::Outcome;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

const OVERRIDES: &str = "fleet/overrides.json";

/// [`held_at_three`] with no merge pair: 00 and 01 are siblings.
fn unmerged_at_three(cli: &mut crate::config::CliArgs) {
    held_at_three(cli);
    cli.shard_merge_line_pct = 0;
    cli.shard_merge_sustain_secs = 86_400;
}

/// **A count move whose premise is gone at its commit writes nothing.** Over `streams-1` to
/// `streams-3` the ring homes 00 and 01 on `streams-1` and 1 on `streams-3`. `streams-2` (this rig)
/// holds 01 by an entry past the return window and 1 by one past the move cooldown but inside the
/// window; `streams-1` holds 00: 1-2-0, `streams-2` past the share of one. Once its boot cooldown
/// is over, count balance plans 01 to `streams-3`, and its commit's first CAS is parked in the
/// store. Meanwhile the document drops 1's entry, as return-home's commit of 1 to its home
/// `streams-3` did on the leg: 1-1-1. The parked CAS then loses to that write; the commit reads the
/// document again, finds `streams-2` owing nothing, and ends `Kept` with nothing written: 01 stays
/// on `streams-2`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_count_move_whose_premise_is_gone_at_its_commit_writes_nothing() {
    let ring = ["streams-1", "streams-2", "streams-3"];
    let leaves = ["00", "01", "1"];
    assert_eq!(
        homes_over(&leaves, &ring),
        ["streams-1", "streams-1", "streams-3"],
        "the ring's homes the scenario assumes"
    );
    let inner = super::mem();
    let store = FaultStore::new(inner.clone(), 0x0112_B000, FaultProfile::clean());
    let fleet: Arc<dyn ObjectStore> = store.clone();
    let placed = [("01", "streams-2", 400_000), ("1", "streams-2", AGED_MS)];
    let cell = Cell {
        me: "streams-2",
        ring: &ring,
        prefixes: &leaves,
        placed: &placed,
        reserved: &[],
        cli: unmerged_at_three,
    };
    let rig = super::spread_cell_on(inner.clone(), fleet, cell).await;
    let parked = store.hold_class_under(StoreOp::Put, ObjClass::Fleet, OVERRIDES, 1);
    rig.clock.advance_monotonic(Duration::from_secs(61));
    let t0 = tokio::time::Instant::now();
    while parked.load(Ordering::SeqCst) == 0 {
        assert!(
            t0.elapsed() < MOVE_BUDGET,
            "count balance's commit reaches the store"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let engaged = tokio::time::Instant::now();
    let path = Path::from(OVERRIDES);
    let read = inner.get(&path).await.unwrap().bytes().await.unwrap();
    let mut returned: crate::fleet::Overrides = serde_json::from_slice(&read).unwrap();
    assert!(
        returned.entries.remove("1").is_some(),
        "1's entry is in the document"
    );
    let body = PutPayload::from(serde_json::to_vec(&returned).unwrap());
    inner.put(&path, body).await.unwrap();
    store.release_hold();
    let window = engaged.elapsed();
    while !matches!(
        rig.state.fleet.standing().attempts().last,
        Some((_, "commit"))
    ) {
        assert!(
            t0.elapsed() < MOVE_BUDGET,
            "the count move ends at its commit"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(QUIET).await;
    let stored = entries(&rig).await;
    let targets: Vec<(&str, &str)> = stored
        .iter()
        .map(|(leaf, (to, _))| (leaf.as_str(), to.as_str()))
        .collect();
    assert_eq!(
        (targets, rig.state.fleet.standing().attempts().last),
        (vec![("01", "streams-2")], Some((Outcome::Kept, "commit"))),
        "(the entries, how the last move ended); the CAS was parked {window:?}"
    );
    assert!(
        window < Duration::from_secs(1),
        "the document changed well inside the commit's bound: {window:?}"
    );
    stop(rig).await;
}

/// The leaves of the cell [`record::member_of_four`] boots.
const LEAVES: [&str; 4] = ["00", "01", "10", "11"];

/// Three of the fleet's 2 s passes.
const PASSES: Duration = Duration::from_secs(6);

/// `rig`'s owner of each of [`LEAVES`].
fn layout(rig: &HttpRig) -> [Option<String>; 4] {
    LEAVES.map(|leaf| rig.state.ownership.effective_owner(leaf))
}

fn named(owners: [&str; 4]) -> [Option<String>; 4] {
    owners.map(|owner| Some(owner.to_string()))
}

/// The stored entries, sorted: each leaf, its target, and whether it is a pin (stamped 0).
async fn stored(fleet: &Arc<dyn ObjectStore>) -> Vec<(String, String, bool)> {
    let body = fleet.get(&Path::from(OVERRIDES)).await.unwrap();
    let read: crate::fleet::Overrides =
        serde_json::from_slice(&body.bytes().await.unwrap()).unwrap();
    let mut entries: Vec<_> = read
        .entries
        .into_iter()
        .map(|(leaf, entry)| (leaf, entry.to, entry.ms == 0))
        .collect();
    entries.sort();
    entries
}

fn entry(leaf: &str, to: &str, pin: bool) -> (String, String, bool) {
    (leaf.to_string(), to.to_string(), pin)
}

/// Every layout one view showed, in order, one per change.
struct Seen(Vec<[Option<String>; 4]>);

impl Seen {
    fn sample(&mut self, rig: &HttpRig) {
        let now = layout(rig);
        if self.0.last() != Some(&now) {
            self.0.push(now);
        }
    }

    /// Sample `rig` every 20 ms for `span`.
    async fn over(&mut self, rig: &HttpRig, span: Duration) {
        let t0 = tokio::time::Instant::now();
        while t0.elapsed() < span {
            self.sample(rig);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// How many times each leaf changed owner.
    fn moves(&self) -> Vec<usize> {
        let changed = |at: usize| self.0.windows(2).filter(|w| w[0][at] != w[1][at]).count();
        (0..LEAVES.len()).map(changed).collect()
    }

    /// Whether any layout seen gave `member` a leaf.
    fn gave(&self, member: &str) -> bool {
        self.0
            .iter()
            .flatten()
            .any(|owner| owner.as_deref() == Some(member))
    }
}

/// Advance every rig's monotonic clock by `by`: count balance's pacing reads it.
fn advance(rigs: &[HttpRig], by: Duration) {
    for rig in rigs {
        rig.clock.advance_monotonic(by);
    }
}

/// Mode A of ruling L15's record red, from the document rather than a listing race (pass timing,
/// not the listing order alone, left it on the leg): `streams-1` to `streams-3` are listed with their
/// boot ids and 01 is pinned on `streams-2`. Over three the ring homes 00 and 01 on `streams-1`, 10 on
/// `streams-3` and 11 on `streams-2`, so the cell settles 1-2-1 at the share of two, and 01's return
/// to `streams-1` (2-1) is one the tie rule holds.
async fn settled_with_01_on_streams_2(
    data: &Arc<dyn ObjectStore>,
    fleet: &Arc<dyn ObjectStore>,
) -> Vec<HttpRig> {
    record::desired(fleet, 3, 1).await;
    let names = ["streams-1", "streams-2", "streams-3"];
    let runtimes: Vec<RigRuntime> = (0..3).map(RigRuntime::incarnation).collect();
    let listed: Vec<(&str, &RigRuntime)> = names.into_iter().zip(&runtimes).collect();
    crate::dst::dst_tests::fixture_members::seed_members(fleet, &listed).await;
    let path = Path::from(OVERRIDES);
    let body = fleet.get(&path).await.unwrap().bytes().await.unwrap();
    let mut pinned: crate::fleet::Overrides = serde_json::from_slice(&body).unwrap();
    let pin = crate::fleet::OverrideEntry {
        to: "streams-2".to_string(),
        ms: 0,
    };
    pinned.entries.insert("01".to_string(), pin);
    let body = PutPayload::from(serde_json::to_vec(&pinned).unwrap());
    fleet.put(&path, body).await.unwrap();
    let mut rigs = Vec::new();
    for (n, name) in (0..).zip(names) {
        let runtime = RigRuntime::incarnation(n);
        rigs.push(record::member_of_four(data, fleet.clone(), name, runtime).await);
    }
    let three: Vec<&HttpRig> = rigs.iter().collect();
    let pins =
        crate::dst::dst_tests::fixture_members::settled(fleet, &three, record::BOUND * 2).await;
    assert_eq!(
        (pins, layout(&rigs[0])),
        (
            vec![("01".to_string(), "streams-2".to_string())],
            named(["streams-1", "streams-2", "streams-3", "streams-2"])
        ),
        "setup: (the pins, the layout) at the count's rise"
    );
    rigs
}

/// Wait, within `bound` and sampling `seen` on `rigs[0]`, until every view rings the four and the
/// join's pins stand beside 01's: 00 on `streams-1` and 10 on `streams-3`, each a 1-0 return to
/// `streams-4` the tie rule holds.
async fn joined_at_four(fleet: &Arc<dyn ObjectStore>, rigs: &[HttpRig], seen: &mut Seen) {
    let pins = [
        entry("00", "streams-1", true),
        entry("01", "streams-2", true),
        entry("10", "streams-3", true),
    ];
    let t0 = tokio::time::Instant::now();
    loop {
        seen.sample(&rigs[0]);
        let rings = rigs
            .iter()
            .all(|rig| rig.state.ownership.ring_active().len() == 4);
        let views = rigs.iter().all(|rig| layout(rig) == layout(&rigs[0]));
        if rings && views && stored(fleet).await == pins {
            return;
        }
        assert!(t0.elapsed() < record::BOUND, "the join at four");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// **Count balance gives a joiner the returns leave empty its leaf one cooldown after the giver's
/// boot** (the lead's ruling L15; #236 amendment S2 rule (3), `Change::Balance`). Settled 1-2-1
/// with 01 pinned on `streams-2` ([`settled_with_01_on_streams_2`]), the count rises to four and
/// `streams-4` joins. Over four the ring gives it 00 and 10, but each giver holds one and its return
/// would leave it none against the joiner's one, a 1-0 move the tie rule holds, and 01 and 11, the
/// leaves of `streams-2`, past the share of one, are not the joiner's homes: no return feeds it.
/// Count balance on `streams-2` does, once its boot's move cooldown is over and two passes have read
/// the imbalance. A second short of that cooldown, three passes move nothing; a second past it,
/// `streams-2` hands 01 to `streams-4` by an entry stamped at the move. The cell ends one each, the
/// join's pins stand held `over_share`, 01's entry within its return window (`skips`), no leaf moves
/// twice and nothing is fenced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn count_balance_gives_a_joiner_the_returns_leave_empty_its_leaf_one_cooldown_after_the_givers_boot()
 {
    let (data, fleet) = (super::mem(), super::mem());
    let mut rigs = settled_with_01_on_streams_2(&data, &fleet).await;
    let cooldown = Duration::from_secs(rigs[1].state.config.fleet.rebalance_move_cooldown_secs);
    record::desired(&fleet, 4, 2).await;
    let joiner = record::member_of_four(
        &data,
        fleet.clone(),
        "streams-4",
        RigRuntime::incarnation(3),
    );
    rigs.push(joiner.await);
    let mut seen = Seen(vec![layout(&rigs[0])]);
    joined_at_four(&fleet, &rigs, &mut seen).await;
    advance(&rigs, cooldown - Duration::from_secs(1));
    seen.over(&rigs[0], PASSES).await;
    let held = [
        entry("00", "streams-1", true),
        entry("01", "streams-2", true),
        entry("10", "streams-3", true),
    ];
    assert_eq!(
        (stored(&fleet).await, seen.gave("streams-4")),
        (held.to_vec(), false),
        "(the entries, whether streams-4 held a leaf) a second short of one cooldown: {:?}",
        seen.0
    );
    advance(&rigs, Duration::from_secs(2));
    let t0 = tokio::time::Instant::now();
    while !seen.gave("streams-4") {
        assert!(
            t0.elapsed() < record::BOUND,
            "count balance feeds streams-4 within a cooldown and a second: {:?}",
            seen.0
        );
        seen.over(&rigs[0], Duration::from_millis(100)).await;
    }
    seen.over(&rigs[0], PASSES).await;
    at_one_each(&fleet, &rigs, &seen).await;
    for rig in rigs {
        record::stop(rig).await;
    }
}

/// The end of [`count_balance_gives_a_joiner_the_returns_leave_empty_its_leaf_one_cooldown_after_the_givers_boot`]:
/// every view one each, 01 moved once (from `streams-2`), the join's pins held `over_share` and
/// 01's entry `skips`, and nothing fenced.
async fn at_one_each(fleet: &Arc<dyn ObjectStore>, rigs: &[HttpRig], seen: &Seen) {
    let views: Vec<_> = rigs.iter().map(layout).collect();
    let holders = [(0, "00"), (3, "01"), (2, "10"), (1, "11")];
    let holds = holders.map(|(at, leaf)| crate::fleet::return_held(&rigs[at].state, leaf));
    let all: Vec<&HttpRig> = rigs.iter().collect();
    assert_eq!(
        (
            views,
            stored(fleet).await,
            holds,
            seen.moves(),
            record::fences(&all)
        ),
        (
            vec![named(["streams-1", "streams-4", "streams-3", "streams-2"]); 4],
            vec![
                entry("00", "streams-1", true),
                entry("01", "streams-4", false),
                entry("10", "streams-3", true),
            ],
            [Some("over_share"), Some("skips"), Some("over_share"), None],
            vec![0, 1, 0, 0],
            vec![(0, 0); 4],
        ),
        "(each view's layout, the entries, each holder's return hold, moves per leaf, fences) over {:?}",
        seen.0
    );
}
