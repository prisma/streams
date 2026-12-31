#![cfg(test)]
//! A split's start (S4-DESIGN §6.2 steps 0.1 and 0.2): its refusals, the version it splits from and
//! the home its intent names, and the engines its publish hands back. `refuse` answers before
//! `begin` reserves homes, so a refused start leaves the stored topology as it was.

use super::fixture_http::{OpenWrap, RigShard, engine_shutdown};
use super::fixture_split::{Cell, append, cell, leaf_cell_with_shard, records};
use super::fixture_storage::mem;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

/// **A split of a split's child starts from the version the first published and names the child's
/// own home, and each published child is the engine of its own prefix.** Leaf `00` splits into
/// `000` and `001` at version 2, its intent ended `Reclaimed`; a terminal intent holds nothing, so
/// a split of `000` starts: it answers version 2, and its intent, `Preparing`, names `000` at the
/// home the first split gave it (never home 0) and the version it saw.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_of_a_child_starts_from_the_published_version_at_the_childs_home() {
    let Cell { state, parent, .. } = cell().await;
    let clock = state.runtime.clock.clone();
    let published =
        crate::topology::split::split(&state.shards, &parent, "op-1", "inst-a", &*clock)
            .await
            .expect("the first split publishes");
    assert_eq!(published.version, 2);
    for (prefix, _, child) in &published.children {
        assert_eq!(&child.prefix, prefix, "the engine published for {prefix}");
    }
    let (_, home, child) = &published.children[0];
    assert!(*home > 0, "an operation-born home: {home}");
    let store = state.data_store.clone();
    let first = crate::topology::intent::read(&*store)
        .await
        .unwrap()
        .unwrap()
        .intent;
    assert_eq!(first.state, crate::topology::intent::State::Reclaimed);
    let started = crate::topology::split::start(&state.shards, child, "op-2", "inst-a")
        .await
        .map_err(|refused| refused.to_string())
        .expect("a split of the child starts");
    assert_eq!(started.version(), 2, "the version it splits from");
    let second = crate::topology::intent::read(&*store)
        .await
        .unwrap()
        .unwrap()
        .intent;
    assert_eq!(
        (second.op_id.as_str(), second.state, second.version_seen),
        ("op-2", crate::topology::intent::State::Preparing, 2)
    );
    assert_eq!(second.sources, [("000".to_string(), *home)]);
    drop(started);
    engine_shutdown(&state).await;
}

/// **A split under a live intent is refused `topology_busy` (`intent`) before it reserves homes.**
/// One split of `00` has started and holds the cell's intent, `Preparing`; a second start of the
/// same leaf is refused `Busy("intent")`, the stored topology is unchanged (no home CAS: its
/// `next_home` did not move), and the intent is still the first's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_under_a_live_intent_is_refused_busy() {
    let Cell { state, parent, .. } = cell().await;
    let first = crate::topology::split::start(&state.shards, &parent, "op-live", "inst-a")
        .await
        .map_err(|refused| refused.to_string())
        .expect("the first split starts");
    let store = state.data_store.clone();
    let (before, _) = crate::topology::store::read(&*store).await.unwrap();
    let refused = crate::topology::split::start(&state.shards, &parent, "op-late", "inst-a")
        .await
        .err()
        .expect("the second start is refused");
    assert!(
        matches!(refused, crate::topology::split::Refused::Busy("intent")),
        "{refused}"
    );
    let (after, _) = crate::topology::store::read(&*store).await.unwrap();
    assert_eq!(after, before, "a refused start reserves no homes");
    let held = crate::topology::intent::read(&*store)
        .await
        .unwrap()
        .unwrap()
        .intent;
    assert_eq!(
        (held.op_id.as_str(), held.state),
        ("op-live", crate::topology::intent::State::Preparing)
    );
    drop(first);
    engine_shutdown(&state).await;
}

/// **A split started with a birth names its actor for both children in the fleet's overrides and
/// its view** (GATE-DECISION-f2-children-on-actor A2; PR #158's survivor split.rs:292:13, a
/// `born_by` that drops its birth). Leaf `00` is split by `inst-a` with a birth over a fleet store
/// of its own: once the split published, the overrides document's entries are exactly `000` and
/// `001`, each naming `inst-a`, and the birth's ownership view holds the same two overrides. A
/// split whose birth was dropped leaves the document without an entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_started_with_a_birth_names_its_actor_for_both_children() {
    let Cell { state, parent, .. } = cell().await;
    let fleet_store = super::fixture_storage::mem();
    let fleet = crate::fleet::FleetRepository::new(Some(fleet_store));
    let ownership = fleet.ownership("inst-a".to_string());
    let birth =
        crate::topology::split::Birth::new(fleet.clone(), ownership.clone(), "inst-a".to_string());
    let started = crate::topology::split::start(&state.shards, &parent, "op-born", "inst-a")
        .await
        .map_err(|refused| refused.to_string())
        .expect("the split starts");
    let clock = state.runtime.clock.clone();
    let published = started
        .born_by(birth)
        .finish(&*clock)
        .await
        .map_err(|refused| refused.to_string())
        .expect("the split publishes");
    let children: Vec<String> = published
        .children
        .iter()
        .map(|(p, _, _)| p.clone())
        .collect();
    assert_eq!(children, ["000", "001"]);
    let (doc, _) = fleet.read_overrides().await.unwrap();
    let mut named: Vec<(String, String)> =
        doc.entries.into_iter().map(|(p, e)| (p, e.to)).collect();
    named.sort();
    let view: Vec<(String, String)> = ownership.view().overrides.into_iter().collect();
    let born = [("000", "inst-a"), ("001", "inst-a")].map(|(p, o)| (p.to_owned(), o.to_owned()));
    assert_eq!(
        (named, view),
        (born.to_vec(), born.to_vec()),
        "the children's entries"
    );
    engine_shutdown(&state).await;
}

/// **A published split carries its phases in order** (GATE-DECISION-meas149-rerun-10000-2026-11-17,
/// M). Leaf `00` split by `inst-a`: the published split's phases are the pause's, in order
/// (`flush`, `checkpoint`, the log read's `snapshot` and `sentinel`, `plan`, `lists`, `clones`,
/// `'T'`, `births`, `cas`), then both children's opens (as each finished) and `drain`; the pause the
/// split reports is at least the sum of the pause's phases, and the published split notes the rows
/// the pause read and the streams with an `'H'` row among them (F5's counts), which its log line
/// prints after the phases.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_published_split_carries_its_phases_in_order() {
    let Cell { state, parent, .. } = cell().await;
    let clock = state.runtime.clock.clone();
    let published =
        crate::topology::split::split(&state.shards, &parent, "op-ph", "inst-a", &*clock)
            .await
            .map_err(|refused| refused.to_string())
            .expect("the split publishes");
    let names: Vec<&str> = published.phases.iter().map(|(n, _)| n.as_str()).collect();
    let pause = [
        "flush",
        "checkpoint",
        "snapshot",
        "sentinel",
        "plan",
        "lists",
        "clones",
        "'T'",
        "births",
        "cas",
    ];
    assert_eq!(names.len(), pause.len() + 3, "{names:?}");
    assert_eq!(names[..pause.len()], pause, "the pause's phases");
    let mut opens = names[pause.len()..pause.len() + 2].to_vec();
    opens.sort_unstable();
    assert_eq!(opens, ["open 000", "open 001"], "the children's opens");
    assert_eq!(names[pause.len() + 2], "drain");
    let paused: u64 = published.phases[..pause.len()]
        .iter()
        .map(|(_, ms)| ms)
        .sum();
    let reported = u64::try_from(published.pause.as_millis()).unwrap();
    assert!(
        reported + 1 >= paused,
        "pause {reported} ms, its phases {paused} ms"
    );
    let notes: Vec<&str> = published.notes.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(
        notes,
        [
            "settle_ms",
            "l0",
            "l0_max",
            "warm_reads",
            "rows",
            "heads",
            "run_entries",
            "entries_held",
            "run_objects",
            "run_objects_new"
        ],
        "Preparing's settle, the pause's read counts and its plan's run-index entries and objects"
    );
    let shown = crate::topology::split::shown_phases(&published);
    let held = format!(" run_objects_new={}", published.notes[9].1);
    assert!(
        shown.starts_with("flush=") && shown.contains(" drain=") && shown.ends_with(&held),
        "the log line's phases then counts: {shown}"
    );
    assert!(
        published.notes[4].1 > 0,
        "the sentinel rows read: {:?}",
        published.notes
    );
    engine_shutdown(&state).await;
}

/// **A split logs its Preparing by stage** (GATE-DECISION-s22-join-2026-11-20 Addendum 154 (b)):
/// from its start to the barrier's park, one `the split prepared, by stage` line whose `stages` are
/// the refusals, the intent, the wait for its task, the settle, the fold, the log reads, the plan,
/// the lists, the warm check, the ownership check, the quiesce and the barrier, in order. On
/// confirm-accd28c9f split 10's Preparing took 9.5 s and no line said where.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_logs_its_preparing_by_stage() {
    let Cell { state, parent, .. } = cell().await;
    let clock = state.runtime.clock.clone();
    let log = crate::sse::test_log::ErrorLog::capture_field("stages");
    crate::topology::split::split(&state.shards, &parent, "op-pr", "inst-a", &*clock)
        .await
        .map_err(|refused| refused.to_string())
        .expect("the split publishes");
    let lines = log.causes();
    drop(log);
    assert_eq!(lines.len(), 1, "one Preparing line: {lines:?}");
    let names: Vec<&str> = lines[0]
        .trim_matches('"')
        .split(' ')
        .map(|stage| stage.split('=').next().unwrap_or_default())
        .collect();
    assert_eq!(
        names,
        [
            "refuse", "begin", "queued", "settle", "fold", "reads", "plan", "lists", "warm",
            "owned", "quiesce", "barrier"
        ],
        "Preparing's stages in order: {lines:?}"
    );
    engine_shutdown(&state).await;
}

/// Snapshot of the parent engine taken right before a split child begins opening.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ChildOpenView {
    prefix: String,
    parent_in_dir: bool,
    parent_alive: bool,
    resident_streams: usize,
    ring_bytes: u64,
    closed: bool,
}

type OpenProbeTarget = Arc<
    OnceLock<(
        crate::shard_directory::ShardDirectory,
        Weak<crate::shard::ShardEngine>,
    )>,
>;

fn record_child_open(prefix: &str, target: &OpenProbeTarget, seen: &Mutex<Vec<ChildOpenView>>) {
    if prefix != "000" && prefix != "001" {
        return;
    }
    let (dir, weak) = target.get().expect("probe wired before split");
    let parent = weak.upgrade();
    let view = ChildOpenView {
        prefix: prefix.to_string(),
        parent_in_dir: dir.resident_incarnation("00").is_some(),
        parent_alive: parent.is_some(),
        resident_streams: parent.as_ref().map_or(0, |p| p.resident_streams()),
        ring_bytes: parent.as_ref().map_or(0, |p| p.ring_resident_bytes()),
        closed: parent.as_ref().is_none_or(|p| p.is_closed()),
    };
    seen.lock().unwrap().push(view);
}

async fn wait_for_queued_op(engine: &crate::shard::ShardEngine) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while engine.queued_ops() == 0 {
        assert!(tokio::time::Instant::now() < deadline, "append parks");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Wrap the directory opener so every open of a child of `"00"` records whether the parent is still
/// resident in the directory, alive in memory, or holding resident handles / tail-ring bytes.
fn observe_before_child_open(
    target: OpenProbeTarget,
    seen: Arc<Mutex<Vec<ChildOpenView>>>,
) -> OpenWrap {
    Box::new(move |open| {
        let open = Arc::new(open);
        Box::new(move |prefix: String, path: String, inc| {
            let (open, target, seen) = (open.clone(), target.clone(), seen.clone());
            Box::pin(async move {
                record_child_open(&prefix, &target, &seen);
                (*open)(prefix, path, inc).await
            })
        })
    })
}

/// A `leaf_cell` around `"00"` with a 1 MiB tail ring enabled.
async fn ring_cell(open_wrap: OpenWrap) -> Cell {
    let shard = RigShard::from(crate::shard::ShardConfig {
        tail_ring_bytes: 1024 * 1024,
        ..Default::default()
    });
    leaf_cell_with_shard(mem(), "00", shard, open_wrap).await
}

/// **A quiet split retires, settles and drops its parent before opening children** (Round 7 P0:
/// prevents overlapping the ~300 MiB frozen parent with the opening child under 1 GiB RAM).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_quiet_split_closes_and_drops_its_parent_before_opening_children() {
    let target: OpenProbeTarget = Arc::new(OnceLock::new());
    let seen: Arc<Mutex<Vec<ChildOpenView>>> = Arc::new(Mutex::new(Vec::new()));
    let wrap = observe_before_child_open(target.clone(), seen.clone());
    let Cell {
        state,
        addr,
        low,
        high,
        parent,
    } = ring_cell(wrap).await;
    parent.seal_requested().await.expect("initial seal");
    let (status, _) = append(addr, &low, 3).await;
    assert_eq!(status, 204);
    assert!(parent.resident_streams() >= 2, "parent holds handles");
    assert!(parent.ring_resident_bytes() > 0, "parent holds ring bytes");
    let round_before = crate::bootstrap::idle::collect_round_for_tests();
    let want = (records(addr, &low).await, records(addr, &high).await);
    let clock = state.runtime.clock.clone();
    let started = crate::topology::split::start(&state.shards, &parent, "op-quiet-drop", "inst-a")
        .await
        .map_err(|r| r.to_string())
        .expect("split starts");
    target
        .set((state.shards.clone(), Arc::downgrade(&parent)))
        .ok()
        .expect("wire probe");
    // Production (`Parts::start`) drops its local Arc before `finish` runs.
    drop(parent);
    let published = started
        .finish(&*clock)
        .await
        .map_err(|r| r.to_string())
        .expect("split publishes");
    assert_eq!(published.version, 2);
    let views = seen.lock().unwrap().clone();
    assert_eq!(views.len(), 2, "both children observed: {views:?}");
    for view in &views {
        assert!(
            !view.parent_in_dir && !view.parent_alive,
            "parent must be retired and dropped before opening {}: {view:?}",
            view.prefix
        );
    }
    let round_after = crate::bootstrap::idle::collect_round_for_tests();
    assert!(
        round_after > round_before,
        "allocator collection round must advance before child open"
    );
    let slatedb_rounds = crate::bootstrap::idle::storage_worker_rounds_for_tests().await;
    assert!(
        slatedb_rounds.iter().all(|&r| r >= round_after),
        "every slatedb worker must observe the collect round: {slatedb_rounds:?} < {round_after}"
    );
    assert_eq!(
        (records(addr, &low).await, records(addr, &high).await),
        want
    );
    engine_shutdown(&state).await;
}

/// **Even when an in-flight reader still holds an `Arc<ShardEngine>` of the parent during a quiet
/// split, `retire_before_open` closes the parent and empties its caches including the sealed
/// directory before children open.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_quiet_split_with_retained_parent_arc_still_clears_caches_and_directory() {
    let target: OpenProbeTarget = Arc::new(OnceLock::new());
    let seen: Arc<Mutex<Vec<ChildOpenView>>> = Arc::new(Mutex::new(Vec::new()));
    let wrap = observe_before_child_open(target.clone(), seen.clone());
    let Cell {
        state,
        addr,
        low,
        high: _,
        parent,
    } = ring_cell(wrap).await;
    parent.seal_requested().await.expect("initial seal");
    let (status, _) = append(addr, &low, 3).await;
    assert_eq!(status, 204);
    assert!(parent.resident_streams() >= 2);
    assert!(parent.ring_resident_bytes() > 0);
    assert!(parent.seal_directory_bytes_for_test() > 0);
    target
        .set((state.shards.clone(), Arc::downgrade(&parent)))
        .ok()
        .expect("wire probe");
    let clock = state.runtime.clock.clone();
    // Keep `parent` alive across `split`, simulating an in-flight reader holding an Arc.
    let published =
        crate::topology::split::split(&state.shards, &parent, "op-retained-arc", "inst-a", &*clock)
            .await
            .map_err(|r| r.to_string())
            .expect("split publishes");
    assert_eq!(published.version, 2);
    let views = seen.lock().unwrap().clone();
    assert_eq!(views.len(), 2, "both children observed: {views:?}");
    for view in &views {
        assert!(
            !view.parent_in_dir && view.closed,
            "parent must be retired and closed before opening {}: {view:?}",
            view.prefix
        );
        assert_eq!(
            (view.resident_streams, view.ring_bytes),
            (0, 0),
            "parent caches must be cleared even with retained Arc before opening {}: {view:?}",
            view.prefix
        );
    }
    assert_eq!(parent.seal_directory_bytes_for_test(), 0);
    drop(parent);
    engine_shutdown(&state).await;
}

/// **A split whose hold already expired (`splitting == true`) retires, settles and drops its
/// parent before opening children** (Round 7 P0: matches long >2 s splits like `queue one 1M`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_past_hold_closes_and_drops_its_parent_before_opening_children() {
    let target: OpenProbeTarget = Arc::new(OnceLock::new());
    let seen: Arc<Mutex<Vec<ChildOpenView>>> = Arc::new(Mutex::new(Vec::new()));
    let wrap = observe_before_child_open(target.clone(), seen.clone());
    let Cell {
        state,
        addr,
        low,
        high,
        parent,
    } = ring_cell(wrap).await;
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    parent
        .gc_state()
        .gate
        .pause_at_park(crate::topology::gate::PausePoint { reached, go });
    let clock = state.runtime.clock.clone();
    let started = crate::topology::split::start(&state.shards, &parent, "op-hold-drop", "inst-a")
        .await
        .map_err(|r| r.to_string())
        .expect("split starts");
    target
        .set((state.shards.clone(), Arc::downgrade(&parent)))
        .ok()
        .expect("wire probe");
    let weak = Arc::downgrade(&parent);
    drop(parent);
    let split = started.finish(&*clock);
    let control = async {
        reached_rx.await.expect("split parks");
        let parked = weak.upgrade().expect("parent alive at park");
        let send = append(addr, &low, 9);
        let release = async {
            wait_for_queued_op(&parked).await;
            parked.gc_state().gate.set_splitting(true);
            drop(parked);
            assert!(go_tx.send(()).is_ok(), "split waits for go");
        };
        futures_util::future::join(send, release).await.0
    };
    let (published, (status, _)) = futures_util::future::join(split, control).await;
    published
        .map_err(|r| r.to_string())
        .expect("split publishes");
    assert_eq!(status, 503, "parked append fails with retryable 503");
    let views = seen.lock().unwrap().clone();
    assert_eq!(views.len(), 2, "both children observed: {views:?}");
    for view in &views {
        assert!(
            !view.parent_in_dir && !view.parent_alive,
            "parent must be retired and dropped before opening {}: {view:?}",
            view.prefix
        );
    }
    assert!(
        records(addr, &high)
            .await
            .as_array()
            .is_some_and(|a| a.len() == 2)
    );
    engine_shutdown(&state).await;
}

/// **A fast split with held appends clears the parent's resident handles and tail ring before
/// opening children, while keeping the parent open to forward the held appends.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_with_held_appends_clears_parent_caches_before_opening_children() {
    let target: OpenProbeTarget = Arc::new(OnceLock::new());
    let seen: Arc<Mutex<Vec<ChildOpenView>>> = Arc::new(Mutex::new(Vec::new()));
    let wrap = observe_before_child_open(target.clone(), seen.clone());
    let Cell {
        state,
        addr,
        low,
        high: _,
        parent,
    } = ring_cell(wrap).await;
    let (status, _) = append(addr, &low, 10).await;
    assert_eq!(status, 204);
    assert!(parent.resident_streams() >= 2, "parent holds handles");
    assert!(parent.ring_resident_bytes() > 0, "parent holds ring bytes");
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    parent
        .gc_state()
        .gate
        .pause_at_park(crate::topology::gate::PausePoint { reached, go });
    target
        .set((state.shards.clone(), Arc::downgrade(&parent)))
        .ok()
        .expect("wire probe");
    let clock = state.runtime.clock.clone();
    let split =
        crate::topology::split::split(&state.shards, &parent, "op-held-clear", "inst-a", &*clock);
    let control = async {
        reached_rx.await.expect("split parks");
        let send = append(addr, &low, 11);
        let release = async {
            wait_for_queued_op(&parent).await;
            assert!(go_tx.send(()).is_ok(), "split waits for go");
        };
        futures_util::future::join(send, release).await.0
    };
    let (published, (status, _)) = futures_util::future::join(split, control).await;
    published
        .map_err(|r| r.to_string())
        .expect("split publishes");
    assert_eq!(status, 204, "held append still forwards to child");
    let views = seen.lock().unwrap().clone();
    assert_eq!(views.len(), 2, "both children observed: {views:?}");
    for view in &views {
        assert!(
            view.parent_in_dir && view.parent_alive && !view.closed,
            "parent stays open while forwarding held appends: {view:?}"
        );
        assert_eq!(
            (view.resident_streams, view.ring_bytes),
            (0, 0),
            "parent caches must be cleared before opening {}: {view:?}",
            view.prefix
        );
    }
    assert!(parent.is_closed(), "parent retired after drain");
    assert!(state.shards.resident_incarnation("00").is_none());
    let recs = records(addr, &low).await;
    let ns: Vec<u64> = recs
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["n"].as_u64().unwrap())
        .collect();
    assert_eq!(ns, [1, 3, 10, 11], "held append landed in child");
    engine_shutdown(&state).await;
}

struct CacheProbe {
    cache: Arc<crate::runtime::block_cache::BlockCache>,
    registry: Arc<crate::registry::Registry>,
    hot: crate::tenant::TenantStreamRef,
}

#[derive(Clone, Debug)]
struct CacheOpenView {
    prefix: String,
    releases: u64,
    retained: usize,
    hot_present: bool,
}

fn record_cache_open(prefix: &str, probe: &OnceLock<CacheProbe>, seen: &Mutex<Vec<CacheOpenView>>) {
    if prefix != "000" && prefix != "001" {
        return;
    }
    let p = probe.get().expect("probe wired before split");
    seen.lock().unwrap().push(CacheOpenView {
        prefix: prefix.to_string(),
        releases: p.cache.releases(),
        retained: p.registry.retained_bytes(),
        hot_present: p.registry.held_descriptor(&p.hot).is_some(),
    });
}

fn observe_caches_before_child_open(
    probe: Arc<OnceLock<CacheProbe>>,
    seen: Arc<Mutex<Vec<CacheOpenView>>>,
) -> OpenWrap {
    Box::new(move |open| {
        let open = Arc::new(open);
        Box::new(move |prefix: String, path: String, inc| {
            let (open, probe, seen) = (open.clone(), probe.clone(), seen.clone());
            Box::pin(async move {
                record_cache_open(&prefix, &probe, &seen);
                (*open)(prefix, path, inc).await
            })
        })
    })
}

/// **Round 8 (`queue one 1M`): `retire_before_open` releases the shared block
/// cache, sweeps expired descriptor slots, and trims retained descriptors to
/// zero *before* opening split children.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_quiet_split_releases_block_cache_and_retained_descriptors_before_opening_children() {
    let probe: Arc<OnceLock<CacheProbe>> = Arc::new(OnceLock::new());
    let seen: Arc<Mutex<Vec<CacheOpenView>>> = Arc::new(Mutex::new(Vec::new()));
    let wrap = observe_caches_before_child_open(probe.clone(), seen.clone());
    let Cell {
        state,
        addr,
        low,
        high,
        parent,
    } = ring_cell(wrap).await;
    let tasks = crate::tasks::TaskSupervisor::new();
    crate::bootstrap::idle::start(&state, &tasks);

    let ct = [("content-type", "application/json")];
    for i in 0..24 {
        let name = format!("split-ret-{i}");
        let (status, _, _) =
            super::fixture_requests::hreq(addr, "PUT", &format!("/v1/stream/{name}"), &ct, b"")
                .await;
        assert!(status == 200 || status == 201, "create {name}: {status}");
        let sref = state.deployment.raw_adapter_sref(&name);
        state.registry.expire_cache_for_tests(&sref);
    }
    state.registry.sweep_cache();
    assert!(state.registry.retained_bytes() > 0);
    let (status, _, _) =
        super::fixture_requests::hreq(addr, "PUT", "/v1/stream/split-hot-exp", &ct, b"").await;
    assert!(status == 200 || status == 201);
    let hot_exp = state.deployment.raw_adapter_sref("split-hot-exp");
    state.registry.expire_cache_for_tests(&hot_exp);
    assert!(state.registry.held_descriptor(&hot_exp).is_some());

    let releases_before = state.runtime.shared_cache.releases();
    probe
        .set(CacheProbe {
            cache: state.runtime.shared_cache.clone(),
            registry: state.registry.clone(),
            hot: hot_exp,
        })
        .ok()
        .expect("wire probe");

    let want = (records(addr, &low).await, records(addr, &high).await);
    let clock = state.runtime.clock.clone();
    let started = crate::topology::split::start(&state.shards, &parent, "op-cache-drop", "inst-a")
        .await
        .map_err(|r| r.to_string())
        .expect("split starts");
    drop(parent);
    let published = started
        .finish(&*clock)
        .await
        .map_err(|r| r.to_string())
        .expect("split publishes");
    assert_eq!(published.version, 2);

    let views = seen.lock().unwrap().clone();
    assert_eq!(views.len(), 2, "both children observed: {views:?}");
    for view in &views {
        assert_eq!(
            (view.releases, view.retained, view.hot_present),
            (releases_before + 1, 0, false),
            "block cache and retained descriptors must be released before opening {}",
            view.prefix
        );
    }
    assert_eq!(
        (records(addr, &low).await, records(addr, &high).await),
        want
    );
    drop(tasks.shutdown(Duration::from_secs(2)).await);
    engine_shutdown(&state).await;
}
