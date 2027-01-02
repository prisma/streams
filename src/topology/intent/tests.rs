#![cfg(test)]
//! The intent's store protocol and its clocks (S4-DESIGN §4).

use std::sync::Arc;
use std::time::Duration;

use object_store::{ObjectStore, ObjectStoreExt};

use super::{Intent, IntentError, LEASE, Lapse, Lease, Outcome, SKEW, State, UNREADABLE, Watch};
use crate::runtime::{Clock, ManualClock};

fn store() -> Arc<dyn ObjectStore> {
    Arc::new(object_store::memory::InMemory::new())
}

fn split(op_id: &str) -> Intent {
    Intent {
        kind: "split".to_string(),
        op_id: op_id.to_string(),
        sources: vec![("1".to_string(), 1)],
        children: vec![2, 3],
        version_seen: 1,
        state: State::Preparing,
        lease_owner: "inst-a".to_string(),
        lease_epoch: 1,
        lease_until_ms: 10_000,
        started_ms: 0,
        outcome: None,
    }
}

fn ended(mut intent: Intent, state: State, result: &str) -> Intent {
    intent.state = state;
    intent.outcome = Some(Outcome {
        result: result.to_string(),
        reason: "test".to_string(),
    });
    intent
}

/// **A live intent refuses a second operation; a terminal one is written over.** The first
/// create lands; a second operation's meets `Busy` naming the live one, and the stored intent
/// is unchanged; once the first is `Reclaimed`, the second's create replaces it with its own
/// `op_id`.
#[tokio::test(crate = "crate::test_rt")]
async fn a_live_intent_refuses_a_second_operation_and_a_terminal_one_is_written_over() {
    let store = store();
    let first = super::create(&*store, &split("op-1")).await.unwrap();
    let refused = super::create(&*store, &split("op-2")).await;
    assert!(
        matches!(&refused, Err(IntentError::Busy(live)) if live.op_id == "op-1"),
        "{refused:?}"
    );
    let stored = super::read(&*store).await.unwrap().unwrap();
    assert_eq!(stored, first, "the live intent is unchanged");
    let done = ended(first.intent.clone(), State::Reclaimed, "published");
    super::replace(&*store, &first, done).await.unwrap();
    let second = super::create(&*store, &split("op-2")).await.unwrap();
    let stored = super::read(&*store).await.unwrap().unwrap();
    assert_eq!(
        (stored.intent.op_id.as_str(), stored.intent.state),
        ("op-2", State::Preparing)
    );
    assert_eq!(stored, second);
}

/// **A write over an intent that moved loses, and a terminal intent stays.** A renewal lands
/// and moves the ETag; a stale actor's terminal write over the old ETag is `Lost` and changes
/// nothing; the current holder's terminal write lands, and the intent is still there, terminal,
/// with its outcome: nothing deletes it.
#[tokio::test(crate = "crate::test_rt")]
async fn a_write_over_a_moved_intent_loses_and_a_terminal_intent_stays() {
    let store = store();
    let held = super::create(&*store, &split("op-1")).await.unwrap();
    let mut renewed = held.intent.clone();
    renewed.lease_until_ms += 3_300;
    let current = super::replace(&*store, &held, renewed).await.unwrap();
    let stale = ended(held.intent.clone(), State::RolledBack, "rolled_back");
    let lost = super::replace(&*store, &held, stale).await;
    assert!(matches!(lost, Err(IntentError::Lost)), "{lost:?}");
    assert_eq!(super::read(&*store).await.unwrap().unwrap(), current);
    let done = ended(current.intent.clone(), State::Reclaimed, "published");
    super::replace(&*store, &current, done.clone())
        .await
        .unwrap();
    let stored = super::read(&*store).await.unwrap().unwrap();
    assert_eq!(stored.intent, done);
    assert!(stored.intent.is_terminal());
}

/// **The lease and the lapse are measured on the observer's own monotonic clock.** An actor
/// owns its intent for less than the lease plus the skew since its last successful renewal. A
/// claimant sees a lapse only once the ETag has stayed the same across that span of its own
/// observations, and an ETag that moved starts the span again; the wall clock never takes
/// part (a jump of an hour changes nothing).
#[test]
fn the_lease_and_the_lapse_are_measured_on_the_observers_monotonic_clock() {
    let clock = ManualClock::at(0);
    let span = LEASE + SKEW;
    let lease = Lease::renewed_at(clock.monotonic());
    let mut lapse = Lapse::first("e1", clock.monotonic());
    clock.jump_wall(3_600_000);
    clock.advance_monotonic(span - Duration::from_millis(1));
    assert!(lease.owned(clock.monotonic()), "owned until the span");
    assert_eq!(
        lapse.observe("e1", clock.monotonic()),
        None,
        "not yet lapsed"
    );
    clock.advance_monotonic(Duration::from_millis(1));
    assert!(!lease.owned(clock.monotonic()), "the span passed");
    assert_eq!(lapse.observe("e1", clock.monotonic()), Some(Duration::ZERO));
    clock.advance_monotonic(Duration::from_secs(4));
    assert_eq!(
        lapse.observe("e1", clock.monotonic()),
        Some(Duration::from_secs(4))
    );
    assert_eq!(
        lapse.observe("e2", clock.monotonic()),
        None,
        "a moved ETag starts again"
    );
    clock.advance_monotonic(span - Duration::from_millis(1));
    assert_eq!(lapse.observe("e2", clock.monotonic()), None);
}

/// **The fleet's watch reports the live intent's operation, and none once it ends.** No intent:
/// none. A live split: its `op_id`, kind, actor and sources, again while the object is unchanged. Ended `Reclaimed`: none.
/// An object that does not decode: `unreadable` (the fleet then holds its size), and a live intent
/// written over it is read again.
#[tokio::test(crate = "crate::test_rt")]
async fn the_watch_reports_the_live_intents_operation_and_none_once_it_ends() {
    let store = store();
    let mut watch = Watch::default();
    assert_eq!(watch.live(&*store).await, None, "no intent");
    let held = super::create(&*store, &split("op-w")).await.unwrap();
    let live = watch.live(&*store).await.unwrap();
    let named = (live.op_id.as_str(), live.kind.as_str(), live.owner.as_str());
    assert_eq!(
        (named, live.sources),
        (("op-w", "split", "inst-a"), vec!["1".to_string()])
    );
    let op = |live: Option<super::Live>| live.map(|live| live.op_id);
    assert_eq!(
        op(watch.live(&*store).await).as_deref(),
        Some("op-w"),
        "unchanged"
    );
    let done = ended(held.intent.clone(), State::Reclaimed, "published");
    super::replace(&*store, &held, done).await.unwrap();
    assert_eq!(watch.live(&*store).await, None, "ended");
    let path = object_store::path::Path::from(super::INTENT_PATH);
    store.put(&path, b"{".to_vec().into()).await.unwrap();
    assert_eq!(op(watch.live(&*store).await).as_deref(), Some(UNREADABLE));
    let raw = serde_json::to_vec(&split("op-x")).unwrap();
    store.put(&path, raw.into()).await.unwrap();
    assert_eq!(op(watch.live(&*store).await).as_deref(), Some("op-x"));
}

/// Each refusal of an intent write reads as what happened: the live intent that holds the cell,
/// a CAS lost to another write, or the store's failure.
#[test]
fn an_intent_refusal_reads_as_its_cause() {
    let live = Intent {
        kind: "merge".to_string(),
        op_id: "op-m".to_string(),
        sources: Vec::new(),
        children: Vec::new(),
        version_seen: 1,
        state: State::Preparing,
        lease_owner: "inst-a".to_string(),
        lease_epoch: 1,
        lease_until_ms: 0,
        started_ms: 0,
        outcome: None,
    };
    assert_eq!(
        IntentError::Busy(Box::new(live)).to_string(),
        "a live merge intent op-m holds the cell"
    );
    assert_eq!(
        IntentError::Lost.to_string(),
        "the intent changed under the write"
    );
}

/// **A live split keeps exactly its two children** (GATE-DECISION-f2-children-on-actor A4): the
/// split of `0` keeps `00` and `01`, never `0`, `1`, `000`, `010` or `0x`; the split of the root
/// keeps `0` and `1`; a merge keeps exactly its product (§22 C19), never its sources (they keep
/// their entries as sources, not as children) or another prefix.
#[test]
fn a_live_split_keeps_exactly_its_two_children() {
    let live = |kind: &str, sources: &[&str]| super::Live {
        op_id: "op".to_owned(),
        kind: kind.to_owned(),
        owner: "streams-1".to_owned(),
        sources: sources.iter().map(|s| (*s).to_owned()).collect(),
    };
    let split = live("split", &["0"]);
    let kept = ["00", "01", "0", "1", "000", "010", "0x"].map(|p| split.keeps(p));
    assert_eq!(kept, [true, true, false, false, false, false, false]);
    let root = live("split", &[""]);
    assert_eq!(
        ["0", "1", "", "00"].map(|p| root.keeps(p)),
        [true, true, false, false]
    );
    let merge = live("merge", &["00", "01"]);
    assert_eq!(
        ["000", "001", "00", "01", "0", "1", ""].map(|p| merge.keeps(p)),
        [false, false, false, false, true, false, false]
    );
}

/// **`create_verified` keeps the intent only when the stored topology still matches `version_seen`
/// and every source `(prefix, home)` leaf; otherwise it rolls the intent back and returns `Lost`**
/// (`ASTRA-3`).
#[tokio::test(crate = "crate::test_rt")]
async fn create_verified_rolls_back_when_topology_or_sources_moved() {
    use crate::config::validation::InitialShards;
    use crate::topology::store;

    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    crate::registry::load_or_init_topology(&store, InitialShards::new(2).unwrap(), 1 << 20)
        .await
        .unwrap();

    // Matching version (1) and live leaf ("0", 0) succeeds.
    let ok_intent = Intent {
        sources: vec![("0".to_string(), 0)],
        ..split("op-ok")
    };
    let held = super::create_verified(&*store, &ok_intent).await.unwrap();
    let done = ended(held.intent.clone(), State::Reclaimed, "published");
    super::replace(&*store, &held, done).await.unwrap();

    // Wrong source home at same version (1) rolls back and returns Lost.
    let bad_home = Intent {
        sources: vec![("0".to_string(), 99)],
        ..split("op-bad-home")
    };
    assert!(matches!(
        super::create_verified(&*store, &bad_home).await,
        Err(IntentError::Lost)
    ));
    let stored = super::read(&*store).await.unwrap().unwrap().intent;
    assert_eq!(
        (stored.op_id.as_str(), stored.state),
        ("op-bad-home", State::RolledBack)
    );
    assert!(stored.outcome.is_some(), "rollback records outcome");

    // Unrelated op advances version to 2 while "0" stays a leaf; stale version_seen=1 rolls back.
    let (topo, etag) = store::read(&*store).await.unwrap();
    let (reserved, homes) = topo.reserve_homes().unwrap();
    let next = reserved.split("1", homes, "op-other").unwrap();
    store::replace(&*store, &etag, &next).await.unwrap();
    let stale_ver = Intent {
        sources: vec![("0".to_string(), 0)],
        ..split("op-stale-ver")
    };
    assert!(matches!(
        super::create_verified(&*store, &stale_ver).await,
        Err(IntentError::Lost)
    ));
    let stored = super::read(&*store).await.unwrap().unwrap().intent;
    assert_eq!(
        (stored.op_id.as_str(), stored.state),
        ("op-stale-ver", State::RolledBack)
    );
    assert!(stored.outcome.is_some(), "rollback records outcome");
}
