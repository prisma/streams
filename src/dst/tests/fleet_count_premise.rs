//! Count balance's premise at its commit (the lead's ruling L12 B; record-72a4c7392 at 40k):
//! count balance plans from its own read of the fleet, and another mover on the same giver can
//! commit between that read and the count move's commit. On the leg, return-home's handoff of `1`
//! off `streams-2` committed while count balance's read still had `streams-2` holding two of three
//! leaves, and count balance then moved `01` too, leaving `streams-2` none and `streams-3` three
//! quarters of the keyspace. The commit re-checks the premise on the document it replaces and
//! writes nothing once it no longer holds.
use super::{AGED_MS, Cell, MOVE_BUDGET, QUIET, entries, held_at_three, homes_over, stop};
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
