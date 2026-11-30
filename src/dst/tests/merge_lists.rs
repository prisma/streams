#![cfg(test)]
//! A merge's lineage lists (S6-DESIGN §7 step 2, S4-DESIGN §7.3; GATE-DECISION-s22-join-2026-11-20
//! Addendum 143). Preparing PUTs `M`'s reference list under every ancestor home it holds and hands
//! them to the pause, which PUTs only the diff: a reference list for a home Preparing did not list,
//! a `-d` list of the holdings added since under a home it did. A quiet pause PUTs no list.
//!
//! The diff rests on one fact: between Preparing and the park the holdings only grow (collection
//! is off on both sources, and with it the consolidation and the fold's merge). A seal and a fold
//! in that window add holdings and the merge publishes; a holding removed in it fails the merge,
//! which rolls back. Either way what each reader sees under each home afterwards is exact:
//! - the open-time detector (`lineage_refusal`) HEADs `refs/<M>` under every home `M`'s rows name;
//! - the sweeper's holder listing (`topology::lineage::listed_under`) takes a holder from
//!   `refs/<M>` or `refs/<M>-d`, and the sweep (`held_by`) reads `refs/<M>` with `refs/<M>-d`,
//!   less the releases logged;
//! - the collector reads no list: it logs releases from its own `'E'` rows (`log_releases`), which
//!   `held_by` subtracts from the union.
//!
//! So after the pause, per home, `held_by` is exactly the list a full rewrite at the park would
//! hold (`sentinel::child_lists` over `M`'s rows), and no home outside it has a list of `M`.

use super::fixture_http::{engine_shutdown, http_rig_two_bit_cold};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use super::merge_k::{Rig, halves_of_00, rig_over, split_00};
use crate::dst::trace_store::{TraceEventKind, TraceStore};
use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
use crate::shard::ShardEngine;
use crate::spill::lineage;
use crate::topology::merge::Refused;
use futures_util::StreamExt;
use object_store::ObjectStore;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

/// A merge-ready cell: `00` split, each child holding a record sealed into an object of its own
/// home (beside the parent's shared one), so `M` holds objects of three ancestor homes. Sealers
/// seal only when asked. Its store is traced over a fault store.
struct Ready {
    rig: Rig,
    trace: Arc<TraceStore>,
    faults: Arc<FaultStore>,
    children: [Arc<ShardEngine>; 2],
    /// The roots of the parent's and both children's homes.
    roots: [String; 3],
    /// `M`'s home, the next the topology reserves.
    m: u32,
}

async fn ready() -> Ready {
    let faults = FaultStore::uniform(mem(), 0x1157, FaultPlan::CLEAN);
    let trace = TraceStore::verbatim(faults.clone());
    let store: Arc<dyn ObjectStore> = trace.clone();
    let rigged = http_rig_two_bit_cold(store.clone(), None, RigRuntime::first()).await;
    let rig = rig_over(store, rigged).await;
    let parent_home = rig.state.shards.prefixes().shards.leaves["00"];
    split_00(&rig.state, &rig.parent).await;
    let children = halves_of_00(&rig.state).await;
    append_and_seal(&rig, &children, 5).await;
    let snapshot = rig.state.shards.prefixes();
    let root = |h: u32| snapshot.shards.homes[&h].path.clone();
    let leaf = |p: &str| snapshot.shards.leaves[p];
    let roots = [root(parent_home), root(leaf("000")), root(leaf("001"))];
    let m = snapshot.shards.next_home;
    Ready {
        rig,
        trace,
        faults,
        children,
        roots,
        m,
    }
}

/// One record appended to each of `rig`'s streams (`n` tells them apart), then both `children`
/// sealed: each seal writes an object of its child's own home.
async fn append_and_seal(rig: &Rig, children: &[Arc<ShardEngine>; 2], n: u32) {
    for name in [&rig.low, &rig.high] {
        let body = format!(r#"[{{"n":{n},"pad":"{}"}}]"#, "y".repeat(64));
        let path = format!("/v1/stream/{name}");
        let (status, _, _) = hreq(
            rig.addr,
            "POST",
            &path,
            &[super::billing_closure_debts::JSON],
            body.as_bytes(),
        )
        .await;
        assert_eq!(status, 204, "append to {name}");
    }
    for child in children {
        child.seal_requested().await.expect("seal");
    }
}

/// The merge of `ready`'s children as `op_id`.
async fn merge(ready: &Ready, op_id: &str) -> Result<crate::topology::merge::Published, Refused> {
    let clock = ready.rig.state.runtime.clock.clone();
    let [left, right] = &ready.children;
    crate::topology::merge::merge(
        &ready.rig.state.shards,
        [left, right],
        op_id,
        "inst-a",
        &*clock,
    )
    .await
}

/// Until `holds()`, within 10 s (`what` names the wait).
async fn until(holds: impl Fn() -> bool, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !holds() {
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Whether `path` exists in `store`.
async fn exists(store: &dyn ObjectStore, path: &str) -> bool {
    object_store::ObjectStoreExt::head(store, &path.into())
        .await
        .is_ok()
}

/// `ready`'s merge as `op_id`, with `window` run between Preparing's read and the park:
/// Preparing's last reference list PUT (under the newest home's root, the third of `ready.roots`)
/// is parked, so its rows were read and the sources serve and seal freely (no gate is held); once
/// it parks, `window` runs, the PUT is let go and `then` runs at once, before the merge goes on.
/// Why a parked PUT and not a held topology gate: a test holding a source's gate shared stalls the
/// quiesce, but the merge's queued exclusive then blocks that source's own seal behind it, so the
/// window's seal waited out the quiesce's deadline. That deadlock is the test's own hold, not the
/// product's; parking Preparing's last PUT stalls the merge with every gate free.
async fn merge_with_window<W: std::future::Future<Output = ()>>(
    ready: &Ready,
    op_id: &str,
    window: W,
    then: impl FnOnce(),
) -> Result<crate::topology::merge::Published, Refused> {
    let last = format!("{}/lineage/refs/", ready.roots[2]);
    let parked = ready
        .faults
        .hold_class_under(StoreOp::Put, ObjClass::Other, &last, 1);
    let control = async {
        let engaged = || parked.load(std::sync::atomic::Ordering::SeqCst) > 0;
        until(engaged, "Preparing's last list PUT parks").await;
        let gate = &ready.children[0].gc_state().gate;
        assert!(gate.collection_off(), "the merge prepared");
        window.await;
        ready.faults.release_hold();
        then();
    };
    let (merged, ()) = futures_util::future::join(merge(ready, op_id), control).await;
    merged
}

/// The PUTs of lineage lists of `m` in `trace` after its event `from`: (reference, `-d`).
fn list_puts(trace: &TraceStore, from: u64, m: u32) -> (usize, usize) {
    let (reference, supplement) = (format!("/lineage/refs/{m}"), format!("/lineage/refs/{m}-d"));
    let puts: Vec<String> = trace
        .events()
        .into_iter()
        .filter(|e| e.seq > from && e.kind == TraceEventKind::Operation && e.op == StoreOp::Put)
        .map(|e| e.path)
        .collect();
    (
        puts.iter().filter(|p| p.ends_with(&reference)).count(),
        puts.iter().filter(|p| p.ends_with(&supplement)).count(),
    )
}

/// Every lineage list of `m` in `store`, by path.
async fn lists_of_m(store: &dyn ObjectStore, m: u32) -> BTreeSet<String> {
    let names = [m.to_string(), format!("{m}-d")];
    let mut listing = store.list(None);
    let mut found = BTreeSet::new();
    while let Some(meta) = listing.next().await {
        let path = meta.expect("list").location.to_string();
        let under_refs = path.contains("/lineage/refs/");
        if under_refs && names.iter().any(|n| path.ends_with(&format!("/{n}"))) {
            found.insert(path);
        }
    }
    found
}

/// `engine`'s sentinel rows, read now.
async fn sentinel_rows(engine: &ShardEngine) -> Vec<(Vec<u8>, Vec<u8>)> {
    let options = crate::shard::open_index::sentinel_scan_opts();
    let sentinel = &crate::keyspace::SENTINEL[..];
    let mut scan = engine
        .db
        .scan_prefix_with_options(sentinel, .., &options)
        .await
        .expect("scan");
    let mut rows = Vec::new();
    while let Some(kv) = scan.next().await.expect("row") {
        rows.push((kv.key.to_vec(), kv.value.to_vec()));
    }
    rows
}

/// What each reader sees of the published `M` (`engine`) is exactly a full rewrite at the park:
/// per ancestor home of `M`'s rows (its own home aside), `held_by` is that home's list from `M`'s
/// rows; the detector refuses nothing; and the only lists of `M` in the store are under those
/// homes.
async fn readers_see_a_full_rewrite(ready: &Ready, engine: &ShardEngine) {
    let m = engine.home();
    let refcounts = engine.refcount_rows().await.expect("'R' rows");
    let counts = crate::topology::sentinel::Counts {
        refcounts: refcounts
            .into_iter()
            .filter_map(|(id, r)| Some((id, r?)))
            .collect(),
        ..Default::default()
    };
    let rows = sentinel_rows(engine).await;
    let mut full = crate::topology::sentinel::child_lists(&rows, &counts).expect("M's lists");
    full.remove(&m);
    assert!(
        full.len() >= 3,
        "M holds objects of three homes: {:?}",
        full.keys()
    );
    for (home, entries) in &full {
        let root = engine.object_root(*home);
        let held = engine.held_by(&root, m).await.expect("held_by");
        let want: BTreeSet<_> = entries.iter().copied().collect();
        assert_eq!(held, Some(want), "the sweep's view of home {home}");
    }
    let check = engine.lineage_refusal().await.expect("the detector reads");
    assert_eq!(
        check.refusal, None,
        "the detector finds every reference list"
    );
    let homes: BTreeSet<String> = full.keys().map(|h| engine.object_root(*h)).collect();
    for path in lists_of_m(&*ready.rig.store, m).await {
        let root = path.split("/lineage/refs/").next().unwrap_or_default();
        assert!(
            homes.contains(root),
            "a list of M under a home it holds nothing of: {path}"
        );
    }
}

/// The note `label` of `published`.
fn note(published: &crate::topology::merge::Published, label: &str) -> u64 {
    let found = published.notes.iter().find(|(l, _)| l == label);
    found
        .map(|(_, n)| *n)
        .unwrap_or_else(|| panic!("the note {label}"))
}

/// **A quiet merge PUTs one list per ancestor home, all in Preparing** (Addendum 143, S6-DESIGN §7
/// step 2). `M` holds objects of three ancestor homes (the parent's, each child's own); nothing
/// changes between Preparing and the park, so the merge PUTs exactly three lists, one reference
/// list per home and no `-d` list; the pause notes `lists=0` and the rows it read; what each reader
/// sees is a full rewrite at the park. Red before: the pause PUT every reference list again, six.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_quiet_merge_puts_one_list_per_ancestor_home() {
    let ready = ready().await;
    let from = ready.trace.events().last().map_or(0, |e| e.seq);
    let published = merge(&ready, "op-q").await.expect("the merge publishes");
    assert_eq!(
        published.merged.1, ready.m,
        "M's home is the one reserved next"
    );
    let homes = lists_of_m(&*ready.rig.store, ready.m).await.len();
    assert_eq!(homes, 3, "M's reference lists: one per ancestor home");
    assert_eq!(
        list_puts(&ready.trace, from, ready.m),
        (homes, 0),
        "list PUTs (reference, -d) at {homes} ancestor homes"
    );
    assert_eq!(note(&published, "lists"), 0, "the quiet pause PUTs no list");
    assert!(note(&published, "rows") > 0, "the pause read M's rows");
    let engine = published.merged.2.as_ref().expect("M opened");
    readers_see_a_full_rewrite(&ready, engine).await;
    engine_shutdown(&ready.rig.state).await;
}

/// **A seal and a fold between Preparing and the park only add holdings, and the pause lists
/// exactly those** (Addendum 143). With Preparing's three reference lists PUT and the quiesce held,
/// each child takes a record, seals it into a new object of its own home and folds; the merge then
/// publishes, so no holding Preparing listed was gone at the park (the pause fails the merge on
/// one, `a_holding_lost_*`). The pause PUT a `-d` list under each child's home and nothing else
/// (`lists=2`), and what each reader sees is a full rewrite at the park.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_seal_and_a_fold_in_the_window_only_add_holdings() {
    let ready = ready().await;
    let from = ready.trace.events().last().map_or(0, |e| e.seq);
    let window = async {
        append_and_seal(&ready.rig, &ready.children, 6).await;
        for child in &ready.children {
            child.fold_once().await.expect("the fold");
        }
    };
    let published = merge_with_window(&ready, "op-w", window, || {})
        .await
        .expect("the merge publishes");
    let [_, h0, h1] = &ready.roots;
    for root in [h0, h1] {
        let supplement = lineage::supplementary_list_path(root, ready.m);
        assert!(
            exists(&*ready.rig.store, &supplement).await,
            "the seal's holding: {supplement}"
        );
    }
    assert_eq!(
        list_puts(&ready.trace, from, ready.m),
        (3, 2),
        "list PUTs (reference, -d)"
    );
    assert_eq!(
        note(&published, "lists"),
        2,
        "the pause PUT the two -d lists"
    );
    let engine = published.merged.2.as_ref().expect("M opened");
    readers_see_a_full_rewrite(&ready, engine).await;
    engine_shutdown(&ready.rig.state).await;
}

/// **A merge that rolls back after a seal in the window leaves no list of `M` under any home**
/// (Addendum 143). A seal between Preparing's read and the park adds holdings, so the pause PUTs
/// `-d` lists; its first fails, and the merge rolls back. The store then holds no list of `M`,
/// reference or `-d`, counted over every object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_rollback_after_a_seal_in_the_window_leaves_no_list() {
    let ready = ready().await;
    let supplement = lineage::supplementary_list_path(&ready.roots[1], ready.m);
    let slot: std::sync::Mutex<Option<Arc<std::sync::atomic::AtomicU64>>> = Default::default();
    let window = append_and_seal(&ready.rig, &ready.children, 7);
    // Armed as Preparing's last PUT is let go, before the merge goes on to its pause.
    let arm = || {
        let parked = ready
            .faults
            .hold_class_under(StoreOp::Put, ObjClass::Other, &supplement, 1);
        *slot.lock().unwrap() = Some(parked);
    };
    let failing = async {
        let parks = || {
            let held = slot.lock().unwrap();
            held.as_ref()
                .is_some_and(|p| p.load(std::sync::atomic::Ordering::SeqCst) > 0)
        };
        until(parks, "the pause's -d PUT parks").await;
        ready.faults.release_hold_failing();
    };
    let merging = merge_with_window(&ready, "op-r", window, arm);
    let (merged, ()) = futures_util::future::join(merging, failing).await;
    assert!(
        matches!(merged, Err(Refused::RolledBack(_))),
        "{:?}",
        merged.err()
    );
    let left = lists_of_m(&*ready.rig.store, ready.m).await;
    assert_eq!(left, BTreeSet::new(), "lists of M left after the rollback");
    engine_shutdown(&ready.rig.state).await;
}

/// **A holding gone between Preparing and the park fails the merge** (Addendum 143): a `-d` list
/// can only add, so the pause refuses rather than leave a diff that cannot say a holding left.
/// With Preparing's lists PUT, the test deletes the left child's `'R'` row of an object of its own
/// home; the merge rolls back naming the holding, and no list of `M` is left under any home.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_holding_lost_between_preparing_and_the_park_fails_the_merge() {
    let ready = ready().await;
    let left = &ready.children[0];
    let own = left.home();
    let rows = left.refcount_rows().await.expect("'R' rows");
    let ids: BTreeMap<_, _> = rows.into_iter().filter(|(id, _)| id.home == own).collect();
    let (&id, _) = ids
        .first_key_value()
        .expect("an object of the left child's own home");
    let window = async {
        let key = crate::spill::gc::refcount_key(id);
        left.db.delete(&key).await.expect("delete the 'R' row");
    };
    let merged = merge_with_window(&ready, "op-l", window, || {}).await;
    let Err(Refused::RolledBack(why)) = merged else {
        panic!("the merge rolls back: {:?}", merged.map(|p| p.version));
    };
    assert!(
        why.contains(&format!("home {own}'s object")) && why.contains("no holding at the park"),
        "{why}"
    );
    let lists = lists_of_m(&*ready.rig.store, ready.m).await;
    assert_eq!(lists, BTreeSet::new(), "lists of M left after the rollback");
    engine_shutdown(&ready.rig.state).await;
}

/// **A pause whose list PUT fails returns only once its other list PUTs ended, both sources still
/// parked** (Addenda 141 (a) and 143, test 2). With a seal in the window the pause PUTs two `-d`
/// lists at once; the left child's (sent first) is held while the right child's fails at once.
/// Until the held one is let go the merge has not returned and both sources' barriers still hold;
/// then it rolls back, and no list of `M` is left under any home, the held one included. Red
/// before: one PUT at a time, so the second was not sent while the first was held (one `-d` PUT
/// in flight, not two).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_failed_pause_list_put_waits_for_the_others_with_both_sources_parked() {
    let ready = ready().await;
    let first = lineage::supplementary_list_path(&ready.roots[1], ready.m);
    let second = lineage::supplementary_list_path(&ready.roots[2], ready.m);
    let slot: std::sync::Mutex<Option<Arc<std::sync::atomic::AtomicU64>>> = Default::default();
    let from = ready.trace.events().last().map_or(0, |e| e.seq);
    let window = append_and_seal(&ready.rig, &ready.children, 8);
    let arm = || {
        let parked = ready
            .faults
            .hold_class_under(StoreOp::Put, ObjClass::Other, &first, 1);
        ready
            .faults
            .fail_next_under(StoreOp::Put, ObjClass::Other, &second);
        *slot.lock().unwrap() = Some(parked);
    };
    let done = std::sync::atomic::AtomicBool::new(false);
    let merging = async {
        let merged = merge_with_window(&ready, "op-f", window, arm).await;
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        merged
    };
    let control = async {
        let parks = || {
            let held = slot.lock().unwrap();
            held.as_ref()
                .is_some_and(|p| p.load(std::sync::atomic::Ordering::SeqCst) > 0)
        };
        until(parks, "the left child's -d PUT parks").await;
        let sent = || list_puts(&ready.trace, from, ready.m).1;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while sent() < 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(sent(), 2, "the pause sent its two -d PUTs at once");
        until(
            || ready.faults.injected_errors() > 0,
            "the right child's failed",
        )
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let returned = done.load(std::sync::atomic::Ordering::SeqCst);
        assert!(!returned, "the merge returned with a list PUT in flight");
        for child in &ready.children {
            let parked = child.gc_state().gate.parked();
            assert!(
                parked,
                "{}: resumed with a list PUT in flight",
                child.prefix
            );
        }
        ready.faults.release_hold();
    };
    let (merged, ()) = futures_util::future::join(merging, control).await;
    assert!(
        matches!(merged, Err(Refused::RolledBack(_))),
        "{:?}",
        merged.err()
    );
    let left = lists_of_m(&*ready.rig.store, ready.m).await;
    assert_eq!(left, BTreeSet::new(), "lists of M left after the rollback");
    engine_shutdown(&ready.rig.state).await;
}

/// **A merge whose clone fails after a seal in the window leaves no list of `M`** (Addendum 143).
/// A manifest that does not decode sits at `M`'s path, so `M`'s clone fails on every try (the fault
/// of `merge_finish_k::a_quiesced_source_writes_nothing_until_the_merge_rolls_back`; SlateDB
/// retries a failed store request, not a manifest that does not decode). With a seal in the window
/// the pause PUT its two `-d` lists first. The merge rolls back naming the path, and no list of
/// `M`, reference or `-d`, is left under any home.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_clone_that_fails_after_a_seal_in_the_window_leaves_no_list() {
    let ready = ready().await;
    let path = crate::topology::model::born_home_path("00", ready.m);
    let junk = format!("{path}/manifest/00000000000000000001.manifest");
    let junk = object_store::path::Path::from(junk.as_str());
    object_store::ObjectStoreExt::put(&*ready.rig.store, &junk, b"junk".to_vec().into())
        .await
        .expect("the junk manifest");
    let from = ready.trace.events().last().map_or(0, |e| e.seq);
    let window = append_and_seal(&ready.rig, &ready.children, 9);
    let merged = merge_with_window(&ready, "op-c", window, || {}).await;
    let Err(Refused::RolledBack(why)) = merged else {
        panic!("the merge rolls back: {:?}", merged.map(|p| p.version));
    };
    assert!(
        why.contains(&path),
        "the clone's failure names M's path: {why}"
    );
    assert_eq!(
        list_puts(&ready.trace, from, ready.m),
        (3, 2),
        "Preparing's three reference lists and the pause's two -d lists were PUT"
    );
    let left = lists_of_m(&*ready.rig.store, ready.m).await;
    assert_eq!(left, BTreeSet::new(), "lists of M left after the rollback");
    engine_shutdown(&ready.rig.state).await;
}
