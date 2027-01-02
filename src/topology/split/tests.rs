#![cfg(test)]
//! The split's shared pieces, and the split end to end (S4-DESIGN §6).

use std::ops::Bound;

use bytes::Bytes;

use super::{Lists, drained, fold_ahead, key_bounds, pause_lists, seed_rows, supplements};
use crate::keyspace::SENTINEL;
use crate::spill::gc::ObjectKind;
use crate::topology::sentinel::Counts;

fn at(bytes: [u8; 16]) -> Bytes {
    Bytes::copy_from_slice(&bytes)
}

/// **A child's keys run from its range's first hash to the next prefix's, never into the
/// sentinel.** `0` runs from the start to `0x80…`; `1` from `0x80…` to the sentinel; `10` from
/// `0x80…` to `0xC0…`.
#[test]
fn a_childs_keys_run_from_its_first_hash_to_the_next_prefixs() {
    let mut half = [0u8; 16];
    half[0] = 0x80;
    let mut quarter = [0u8; 16];
    quarter[0] = 0xC0;
    assert_eq!(
        key_bounds("0"),
        (Bound::Unbounded, Bound::Excluded(at(half)))
    );
    assert_eq!(
        key_bounds("1"),
        (Bound::Included(at(half)), Bound::Excluded(at(SENTINEL)))
    );
    assert_eq!(
        key_bounds("10"),
        (Bound::Included(at(half)), Bound::Excluded(at(quarter)))
    );
}

/// **A child's seed holds its routed rows, its counts and its own `'Y'`, one row per key, in
/// order.**
#[test]
fn a_childs_seed_holds_its_rows_counts_and_identity_in_order() {
    let routed = vec![(vec![0xFF; 17], vec![1]), (vec![0xFF; 17], vec![2])];
    let id = crate::spill::object::ObjectId {
        home: 1,
        epoch: 1,
        seq: 1,
    };
    let counts = Counts {
        refcounts: vec![(id, crate::spill::gc::Refcount::default())],
        orphans: vec![],
    };
    let seed = seed_rows(&routed, &counts, 9);
    let (y_key, y_value) = crate::shard::open_index::identity_row(9);
    assert!(
        seed.windows(2).all(|w| w[0].0 < w[1].0),
        "in order, one per key"
    );
    assert!(seed.contains(&(y_key, y_value)), "its own identity");
    assert!(
        seed.iter()
            .any(|(k, _)| *k == crate::spill::gc::refcount_key(id))
    );
    assert_eq!(
        seed.len(),
        3,
        "the routed key once, the count, the identity"
    );
}

/// **A child's seed table carries the shard log's own filter** (`keyspace::filter`), as every table
/// its engine will write does: a reader skips a table by a filter of that name alone, so a seed under
/// SlateDB's default one was read by every scan the child makes until a compaction rewrote it. `00`
/// cloned into `000` at home 5: the one table under the child's path names the filter.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_childs_seed_table_carries_the_shard_logs_filter() {
    let store: std::sync::Arc<dyn object_store::ObjectStore> =
        std::sync::Arc::new(object_store::memory::InMemory::new());
    let path = crate::sharddir::shard_db_path("00");
    let db = crate::keyspace::db_builder(path.as_str(), store.clone());
    let parent = crate::shard::ShardEngine::start(
        "00".to_string(),
        std::sync::Arc::new(db.build().await.unwrap()),
        store.clone(),
        crate::shard::ShardConfig::default(),
        None,
        Default::default(),
    );
    let options = slatedb::config::CheckpointOptions::default();
    let checkpoint = parent
        .db
        .create_checkpoint(slatedb::config::CheckpointScope::All, &options)
        .await
        .unwrap();
    let child = super::Child {
        prefix: "000".to_string(),
        home: 5,
        range: crate::keyspace::range::Range::of("000"),
    };
    let seed = seed_rows(&[], &Counts::default(), child.home);
    super::clone_child(&parent, &checkpoint, &child, seed)
        .await
        .unwrap();
    let path = crate::topology::model::born_home_path("000", 5);
    let tables = crate::keyspace::filter::tests::tables_by_filter(&*store, &path).await;
    assert_eq!(tables, (1, 1, 0), "(tables, the log's filter, the default)");
    parent.begin_close();
}

/// **A split's future is `Send`**, so a supervised task (package 1's policy loop) can run it: it
/// holds nothing across an await that cannot cross threads. The check is the compiler's; the test
/// only names it.
#[test]
fn a_splits_future_is_send() {
    fn send<T: Send>(_: &T) {}
    fn check(
        dir: &crate::shard_directory::ShardDirectory,
        parent: &std::sync::Arc<crate::shard::ShardEngine>,
        clock: &dyn crate::runtime::Clock,
    ) {
        let split = super::split(dir, parent, "op", "owner", clock);
        send(&split);
    }
    let _checked: fn(
        &crate::shard_directory::ShardDirectory,
        &std::sync::Arc<crate::shard::ShardEngine>,
        &dyn crate::runtime::Clock,
    ) = check;
}

/// **The pause's `-d` lists hold exactly the holdings Preparing's lists lack** (S4-DESIGN §7.3).
/// Preparing listed a segment and a run index of home 0. By the pause a seal added a segment of
/// home 0 and a run index of home 3 appeared, and the listed run index is gone (a holding removed
/// is not supplemented). The `-d` lists hold the new segment under home 0 and the run index under
/// home 3; the same lists again add nothing.
#[test]
fn the_pauses_supplements_hold_exactly_what_preparing_lacks() {
    let (seg, run) = (ObjectKind::Segment, ObjectKind::RunIndex);
    let put = Lists::from([(0, vec![(seg, 1, 1), (run, 1, 2)])]);
    let now = Lists::from([(0, vec![(seg, 1, 1), (seg, 1, 3)]), (3, vec![(run, 2, 9)])]);
    let want = Lists::from([(0, vec![(seg, 1, 3)]), (3, vec![(run, 2, 9)])]);
    assert_eq!(supplements(&put, &now), want);
    assert_eq!(supplements(&now, &now), Lists::new());
}

/// **A home the child first holds in the pause gets its reference list, not a `-d` list** (S4-DESIGN
/// §7.3; S6's readers require a reference list for every ancestor home). Of the pause's additions
/// above, the segment of home 0 (which Preparing listed) goes to home 0's `-d` list, and the run
/// index of home 3 (which it did not) to home 3's reference list.
#[test]
fn a_home_first_held_in_the_pause_gets_its_reference_list() {
    let (seg, run) = (ObjectKind::Segment, ObjectKind::RunIndex);
    let put = Lists::from([(0, vec![(seg, 1, 1)])]);
    let added = Lists::from([(0, vec![(seg, 1, 3)]), (3, vec![(run, 2, 9)])]);
    let (first, more) = pause_lists(&put, added);
    assert_eq!(first, Lists::from([(3, vec![(run, 2, 9)])]));
    assert_eq!(more, Lists::from([(0, vec![(seg, 1, 3)])]));
    assert_eq!(
        pause_lists(&Lists::new(), Lists::new()),
        (Lists::new(), Lists::new())
    );
}

/// **Each refusal reads as what the split did** (logs and the DSTs' messages show them; the
/// operator route answers from the variant, not this text). An `Unfinished` split says the parent's
/// next open decides it, forward or back, since its `'T'` write may not have landed.
#[test]
fn each_refusal_reads_as_what_the_split_did() {
    use super::Refused;
    let texts = [
        (Refused::Busy("intent"), "topology_busy: intent"),
        (
            Refused::NotOwner("inst-b".to_string()),
            "not_ring_owner: inst-b holds the parent",
        ),
        (
            Refused::InstanceFull {
                resident: 9,
                max: 8,
            },
            "instance_full: 9 resident shards at the split's peak, past 8",
        ),
        (
            Refused::Unavailable("no loop".to_string()),
            "topology_unavailable: no loop",
        ),
        (
            Refused::NotSplittable("a retired parent".to_string()),
            "not_splittable: a retired parent",
        ),
        (Refused::UnknownPrefix, "unknown_prefix"),
        (
            Refused::RolledBack("the clone".to_string()),
            "rolled back: the clone",
        ),
        (
            Refused::Unfinished("'T': the flush failed".to_string()),
            "past 'T', unpublished: 'T': the flush failed; the next open of the parent decides it",
        ),
    ];
    for (refused, text) in texts {
        assert_eq!(refused.to_string(), text);
    }
}

/// The folds `fold_ahead` runs when its fold answers `answers` in turn (then `false`), at most
/// `max`.
async fn folds_for(answers: &[bool], max: usize) -> usize {
    let calls = std::cell::Cell::new(0);
    let fold = || {
        let n = calls.get();
        calls.set(n + 1);
        let more = answers.get(n).copied().unwrap_or(false);
        async move { more }
    };
    fold_ahead(fold, max).await;
    calls.get()
}

/// **Preparing folds while rows are left, at most its bound, and stops at the first fold that
/// leaves none or fails**: two folds with rows left then one without is three folds; a fold that
/// always leaves rows stops at the bound; a first fold that leaves none (or fails) is the only one.
#[tokio::test(flavor = "current_thread", crate = "crate::test_rt")]
async fn the_preparing_fold_runs_until_nothing_is_left_within_its_bound() {
    assert_eq!(folds_for(&[true, true, false], 8).await, 3);
    assert_eq!(folds_for(&[true; 20], 8).await, 8);
    assert_eq!(folds_for(&[false], 8).await, 1);
    assert_eq!(folds_for(&[true], 0).await, 0);
}

/// **A retired parent is retired once its queued operations drained, or once the drain's time is
/// up, and at once when none is queued**: a queue of three that drains one per look returns once
/// it is empty, well inside its time; an empty one returns at once though its time is long; one
/// that never drains returns when its time is up, not before.
#[tokio::test(flavor = "current_thread", crate = "crate::test_rt")]
async fn a_retired_parent_waits_for_its_queued_operations_within_the_drain() {
    use std::time::{Duration, Instant};
    let looks = std::cell::Cell::new(0_usize);
    let queued = || {
        let n = looks.get();
        looks.set(n + 1);
        3_usize.saturating_sub(n)
    };
    let t0 = Instant::now();
    drained(queued, Duration::from_secs(10)).await;
    assert_eq!(
        looks.get(),
        4,
        "three looks with operations queued, one without"
    );
    assert!(t0.elapsed() < Duration::from_secs(5), "{:?}", t0.elapsed());
    let t0 = Instant::now();
    drained(|| 0, Duration::from_secs(10)).await;
    assert!(t0.elapsed() < Duration::from_secs(1), "{:?}", t0.elapsed());
    let t0 = Instant::now();
    drained(|| 1, Duration::from_millis(300)).await;
    let waited = t0.elapsed();
    assert!(waited >= Duration::from_millis(300), "{waited:?}");
    assert!(waited < Duration::from_secs(5), "{waited:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn split_begin_refuses_when_home_space_is_exhausted() {
    use object_store::{ObjectStore, ObjectStoreExt};
    let store: std::sync::Arc<dyn ObjectStore> =
        std::sync::Arc::new(object_store::memory::InMemory::new());
    let mut topology = crate::config::validation::InitialShards::new(2)
        .unwrap()
        .topology(1 << 20);
    topology.shards.next_home = u32::MAX - 1;
    let raw = serde_json::to_vec(&topology).unwrap();
    store
        .put(&"topology.json".into(), raw.into())
        .await
        .unwrap();
    let db =
        crate::keyspace::db_builder(crate::sharddir::shard_db_path("0").as_str(), store.clone())
            .build()
            .await
            .unwrap();
    let parent = crate::shard::ShardEngine::start(
        "0".to_string(),
        std::sync::Arc::new(db),
        store.clone(),
        crate::shard::ShardConfig::default(),
        None,
        Default::default(),
    );
    let err = super::begin(&*store, &parent, 0, "op-exhausted", "inst-a")
        .await
        .err();
    assert!(
        matches!(err, Some(super::Refused::RolledBack(ref msg)) if msg == "shard home space exhausted"),
        "expected RolledBack(shard home space exhausted), got {err:?}"
    );
    let (stored, _) = crate::topology::store::read(&*store).await.unwrap();
    assert_eq!(stored, topology);
    assert!(
        crate::topology::intent::read(&*store)
            .await
            .unwrap()
            .is_none()
    );
    parent.begin_close();
}
