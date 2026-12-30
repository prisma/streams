#![cfg(test)]
//! Native queues across a split (S4-DESIGN §6, S3b-DESIGN §7.3 F7, part 2):
//! a queue in the leaf `00` of split_k's rig, its messages sealed into the
//! parent's segment objects, then `00` split. The trim pass is the gc's
//! writer of the queue's refcounts: everything it decides it reads from
//! durable rows, so a batch a split waits out is redone by the child from
//! its own cloned rows, and the child's counts end exact.

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::fixture_http::engine_shutdown;
use super::fixture_requests::{PRISMA_KEY, preq};
use super::fixture_split::{Cell, cell};
use crate::spill::object::ObjectId;

type Addr = std::net::SocketAddr;
type Engine = Arc<crate::shard::ShardEngine>;

/// A queue route with the stream key; `Null` sends no body.
async fn q(addr: Addr, method: &str, path: &str, body: Value) -> (u16, Value) {
    let raw = if body.is_null() {
        Vec::new()
    } else {
        body.to_string().into_bytes()
    };
    let key = [("streams-encryption-key", PRISMA_KEY)];
    let (st, _, b) = preq(addr, method, path, &key, &raw).await;
    let v = serde_json::from_slice(&b).unwrap_or(Value::Null);
    (st, v)
}

/// A queue created in the leaf `00`: its name, its hash and its route.
async fn queue_in_00(cell: &Cell) -> (String, [u8; 16], [u8; 16]) {
    for n in 0..400 {
        let name = format!("qs-{n}");
        let (st, v) = q(cell.addr, "PUT", &format!("/v1/queues/{name}"), Value::Null).await;
        assert_eq!(st, 201, "{v}");
        let sref = crate::tenant::ProjectId::new("proj-test")
            .unwrap()
            .stream_ref(&name);
        let desc = cell.state.registry.get(&sref).await.unwrap().unwrap();
        let seg = desc.resolve_segment("");
        if cell.state.shards.prefix_for(&seg.shard_route) == "00" {
            return (name, seg.identity, seg.shard_route);
        }
    }
    panic!("no queue lands in 00");
}

/// Each object's live chunks, by its `'R'` row.
async fn counts(engine: &crate::shard::ShardEngine) -> BTreeMap<ObjectId, u64> {
    let rows = engine.refcount_rows().await.unwrap();
    rows.into_iter()
        .filter_map(|(id, r)| Some((id, r?.live_chunks)))
        .collect()
}

/// Three messages sent, sealed, leased and acked: nothing holds the
/// queue's chunks any more, and hints name them.
async fn three_acked(cell: &Cell, name: &str) {
    for n in 0..3 {
        let path = format!("/v1/queues/{name}/messages");
        let (st, v) = q(cell.addr, "POST", &path, json!({ "body": { "n": n } })).await;
        assert_eq!(st, 201, "{v}");
    }
    cell.parent.seal_requested().await.expect("seal");
    let claim = json!({ "max": 3, "leaseMs": 60_000, "waitMs": 3_000 });
    let path = format!("/v1/queues/{name}/groups/default:claim");
    let (st, v) = q(cell.addr, "POST", &path, claim).await;
    assert_eq!(
        (st, v["messages"].as_array().map(Vec::len)),
        (200, Some(3)),
        "{v}"
    );
    let ops: Vec<Value> = v["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| json!({ "token": m["token"], "op": "ack" }))
        .collect();
    let path = format!("/v1/queues/{name}/groups/default:settle");
    let (st, v) = q(cell.addr, "POST", &path, json!({ "ops": ops })).await;
    assert_eq!(st, 200, "{v}");
}

/// Wait until `engine`'s gc holds `refs` (a pass in progress), at most 5 s.
async fn until_refs_held(engine: &crate::shard::ShardEngine) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while engine.gc_state().refs.try_lock().is_ok() {
        assert!(Instant::now() < deadline, "no pass took refs");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// **A trim batch a split waits out is redone by the child, exactly once.**
/// The split pauses at its park, holding the parent's gate exclusively; a
/// trim pass of the parent then reads its rows and waits at the gate with
/// its batch. Released, the split publishes and retires the parent, and
/// the parked batch lands in the retired parent's log or fails with it:
/// the children never see it. The child that holds the queue trims from
/// its own cloned hints and counts: every object's count falls by exactly
/// the queue's chunks in it, a second pass gives nothing back, and the
/// other child has nothing of the queue to trim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_trim_batch_a_split_waits_out_is_redone_by_the_child_exactly_once() {
    let cell = cell().await;
    let quiet = |e: &Engine| e.gc_state().configure(|s| s.auto = false);
    quiet(&cell.parent);
    let (name, hash, route) = queue_in_00(&cell).await;
    three_acked(&cell, &name).await;
    let chunks = cell.parent.live_chunks(hash).await.unwrap();
    assert!(!chunks.is_empty(), "the queue's pages are sealed");
    let mut queue_chunks: BTreeMap<ObjectId, u64> = BTreeMap::new();
    for c in &chunks {
        *queue_chunks.entry(c.object).or_default() += 1;
    }
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    let point = crate::topology::gate::PausePoint { reached, go };
    cell.parent.gc_state().gate.pause_at_park(point);
    let clock = cell.state.runtime.clock.clone();
    let split =
        crate::topology::split::split(&cell.state.shards, &cell.parent, "op-qs", "inst-a", &*clock);
    let (start_tx, start) = tokio::sync::oneshot::channel::<()>();
    let done = std::sync::atomic::AtomicBool::new(false);
    let trim = async {
        start.await.expect("the control starts the trim");
        let r = cell.parent.trim_pass().await;
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        r
    };
    let control = async {
        reached_rx.await.expect("the split paused at its park");
        assert!(start_tx.send(()).is_ok());
        until_refs_held(&cell.parent).await;
        // Its reads are in memory: it is at the gate well within this.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let waiting = !done.load(std::sync::atomic::Ordering::SeqCst);
        assert!(waiting, "the trim's batch waits at the gate");
        assert!(go_tx.send(()).is_ok(), "the split waits for go");
    };
    let (published, parked, ()) = tokio::join!(split, trim, control);
    let published = published.expect("the split publishes");
    assert!(cell.parent.is_closed(), "the parent is retired");
    let Ok(child) = cell.state.engine_for_quiet(&route).await else {
        panic!("this instance owns the queue's child");
    };
    let other = published
        .children
        .iter()
        .map(|(_, _, e)| e.clone())
        .find(|e| e.prefix != child.prefix)
        .expect("the other child");
    // A trim pass is the collector's, which runs once its engine's sealer
    // opened (`gc_loop`): before, the directory it takes candidates from
    // is empty, and the pass would consume the hints and release nothing.
    for e in [&child, &other] {
        quiet(e);
        e.seal_ready().await.expect("the child's sealer opens");
    }
    let before = counts(&child).await;
    let report = child.trim_pass().await.unwrap();
    assert_eq!(report.released, chunks.len() as u64, "parked: {parked:?}");
    let after = counts(&child).await;
    for (id, n) in &queue_chunks {
        let left = before[id] - n;
        assert_eq!(
            after.get(id).copied().unwrap_or(0),
            left,
            "{id:?}: the queue's {n} chunk(s) given back once"
        );
    }
    assert_eq!(child.trim_pass().await.unwrap().released, 0, "once");
    assert_eq!(
        other.trim_pass().await.unwrap().released,
        0,
        "nothing of the queue"
    );
    let (st, v) = q(cell.addr, "GET", &format!("/v1/queues/{name}"), Value::Null).await;
    assert_eq!((st, &v["stats"]["queuedMessages"]), (200, &json!(0)), "{v}");
    engine_shutdown(&cell.state).await;
}

/// One claim of up to `max` from `name`: each message's body `n`, attempt and token.
async fn claim(cell: &Cell, name: &str, max: u32) -> Vec<(Value, Value, Value)> {
    let body = json!({ "max": max, "leaseMs": 60_000, "waitMs": 3_000 });
    let path = format!("/v1/queues/{name}/groups/default:claim");
    let (st, v) = q(cell.addr, "POST", &path, body).await;
    assert_eq!(st, 200, "{v}");
    v["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["body"]["n"].clone(),
                m["attempt"].clone(),
                m["token"].clone(),
            )
        })
        .collect()
}

/// Claims until `n` messages are leased, four claims at most. A claim that
/// meets a seal landing after it prepared its pages (a merged leaf's open
/// seals what its sources left unsealed) stops at the new sealed boundary,
/// and the next claim, preparing again, takes the rest.
async fn claim_n(cell: &Cell, name: &str, n: usize) -> Vec<(Value, Value, Value)> {
    let mut taken = Vec::new();
    for _ in 0..4 {
        if taken.len() >= n {
            break;
        }
        taken.extend(claim(cell, name, 10).await);
    }
    taken
}

/// Ack `tokens`: each settle's outcome.
async fn ack(cell: &Cell, name: &str, tokens: &[Value]) -> Vec<Value> {
    let ops: Vec<Value> = tokens
        .iter()
        .map(|t| json!({ "token": t, "op": "ack" }))
        .collect();
    let path = format!("/v1/queues/{name}/groups/default:settle");
    let (st, v) = q(cell.addr, "POST", &path, json!({ "ops": ops })).await;
    assert_eq!(st, 200, "{v}");
    v["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["outcome"].clone())
        .collect()
}

/// Send `{"n": n}` for each of `ns` to `name`.
async fn send(cell: &Cell, name: &str, ns: std::ops::Range<u32>) {
    for n in ns {
        let path = format!("/v1/queues/{name}/messages");
        let (st, v) = q(cell.addr, "POST", &path, json!({ "body": { "n": n } })).await;
        assert_eq!(st, 201, "{v}");
    }
}

/// The queue of the split-then-merge DST, before the split: m0-m3 sealed,
/// m0 acked, m1 leased (its token returned), m4 and m5 sent with the
/// sealer paused, so their pages are unsealed.
async fn mixed_queue(cell: &Cell, name: &str) -> Value {
    send(cell, name, 0..4).await;
    cell.parent.seal_requested().await.expect("seal");
    let leased = claim(cell, name, 2).await;
    assert_eq!(
        leased.iter().map(|l| l.0.clone()).collect::<Vec<_>>(),
        [json!(0), json!(1)]
    );
    assert_eq!(ack(cell, name, &[leased[0].2.clone()]).await, [json!("ok")]);
    cell.parent.pause_seal(true);
    send(cell, name, 4..6).await;
    leased[1].2.clone()
}

/// **A queue split, then merged, delivers every message exactly as before,
/// and gives back every chunk once.** Its leaf `00` holds sealed chunks,
/// an open delivery and unsealed pages when it splits into `000` and
/// `001`, which then merge back into a fresh `00`. The merged leaf claims
/// exactly the four untaken messages, in order, each a first attempt (in
/// two claims when its open's seal lands inside the first); the
/// delivery leased before the split settles with its own token; and once
/// everything is acked and sealed, the merged leaf's trim gives back each of
/// the queue's chunks: each object's count falls by exactly its queue
/// chunks, and a second pass gives nothing back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_queue_split_then_merged_delivers_every_message_as_before_and_gives_back_each_chunk_once()
{
    let cell = cell().await;
    let quiet = |e: &Engine| e.gc_state().configure(|s| s.auto = false);
    quiet(&cell.parent);
    let (name, hash, _) = queue_in_00(&cell).await;
    let held = mixed_queue(&cell, &name).await;
    assert!(
        cell.parent.unsealed_page_for_tests(&hash, 4).is_some(),
        "m4 is unsealed at the split"
    );
    super::merge_k::split_00(&cell.state, &cell.parent).await;
    let halves = super::merge_k::halves_of_00(&cell.state).await;
    let clock = cell.state.runtime.clock.clone();
    let merged = crate::topology::merge::merge(
        &cell.state.shards,
        [&halves[0], &halves[1]],
        "op-qm",
        "inst-a",
        &*clock,
    )
    .await
    .expect("the merge publishes");
    let m = merged.merged.2.clone().expect("the merged leaf opened");
    quiet(&m);
    let taken = claim_n(&cell, &name, 4).await;
    let got: Vec<(Value, Value)> = taken.iter().map(|t| (t.0.clone(), t.1.clone())).collect();
    let want: Vec<(Value, Value)> = (2..6).map(|n| (json!(n), json!(1))).collect();
    assert_eq!(
        got, want,
        "the four untaken messages, in order, first attempts"
    );
    assert_eq!(
        ack(&cell, &name, &[held]).await,
        [json!("ok")],
        "m1's lease held"
    );
    let tokens: Vec<Value> = taken.iter().map(|t| t.2.clone()).collect();
    assert_eq!(ack(&cell, &name, &tokens).await, vec![json!("ok"); 4]);
    m.seal_requested().await.expect("seal");
    let chunks = m.live_chunks(hash).await.unwrap();
    let mut queue_chunks: BTreeMap<ObjectId, u64> = BTreeMap::new();
    for c in &chunks {
        *queue_chunks.entry(c.object).or_default() += 1;
    }
    let before = counts(&m).await;
    assert_eq!(m.trim_pass().await.unwrap().released, chunks.len() as u64);
    let after = counts(&m).await;
    for (id, n) in &queue_chunks {
        let left = before[id] - n;
        assert_eq!(after.get(id).copied().unwrap_or(0), left, "{id:?}");
    }
    assert_eq!(m.trim_pass().await.unwrap().released, 0, "once");
    let (st, v) = q(cell.addr, "GET", &format!("/v1/queues/{name}"), Value::Null).await;
    assert_eq!((st, &v["stats"]["queuedMessages"]), (200, &json!(0)), "{v}");
    engine_shutdown(&cell.state).await;
}

/// **A split counts no chunk a trim already gave back** (S3a §2.8's
/// recompute, S3b §7.3): the queue's chunk is folded into a run-index
/// object, then retired and decremented by the trim, and only then is `00`
/// split. The child that holds the queue must count none of the queue's
/// chunks: each object's count in the child is the parent's after the trim,
/// restricted to the child's streams.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_counts_no_chunk_a_trim_already_gave_back() {
    let cell = cell().await;
    let quiet = |e: &Engine| e.gc_state().configure(|s| s.auto = false);
    quiet(&cell.parent);
    let (name, hash, route) = queue_in_00(&cell).await;
    three_acked(&cell, &name).await;
    cell.parent.fold_once().await.expect("fold");
    let chunks = cell.parent.live_chunks(hash).await.unwrap();
    let objects: std::collections::BTreeSet<ObjectId> = chunks.iter().map(|c| c.object).collect();
    let report = cell.parent.trim_pass().await.unwrap();
    assert_eq!(report.released, chunks.len() as u64);
    let trimmed = counts(&cell.parent).await;
    super::merge_k::split_00(&cell.state, &cell.parent).await;
    let Ok(child) = cell.state.engine_for_quiet(&route).await else {
        panic!("this instance owns the queue's child");
    };
    quiet(&child);
    let after = counts(&child).await;
    for id in &objects {
        let parent_left = trimmed.get(id).copied().unwrap_or(0);
        let child_has = after.get(id).copied().unwrap_or(0);
        assert!(
            child_has <= parent_left,
            "{id:?}: the child counts {child_has}, the parent had {parent_left} left after the trim"
        );
    }
    engine_shutdown(&cell.state).await;
}

/// **A split counts no chunk a trim released before a held one** (S3b-DESIGN
/// §7.4, the split's recount row): three messages sealed one by one give
/// three chunks; all three are leased and the first two acked, so the trim
/// releases theirs and stops at the third. After a fold and the trim, `00`
/// splits: the child that holds the queue counts no chunk below `reclaimed`,
/// though the run object the fold wrote still names them, so each object's
/// count in the child is at most the parent's after the trim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_counts_no_chunk_a_trim_released_into_an_interval() {
    let cell = cell().await;
    let quiet = |e: &Engine| e.gc_state().configure(|s| s.auto = false);
    quiet(&cell.parent);
    let (name, hash, route) = queue_in_00(&cell).await;
    for n in 0..3 {
        send(&cell, &name, n..n + 1).await;
        cell.parent.seal_requested().await.expect("seal");
    }
    let chunks = cell.parent.live_chunks(hash).await.unwrap();
    assert_eq!(chunks.len(), 3, "one chunk per seal: {chunks:?}");
    let leased = claim(&cell, &name, 3).await;
    let acked = [leased[0].2.clone(), leased[1].2.clone()];
    assert_eq!(ack(&cell, &name, &acked).await, [json!("ok"), json!("ok")]);
    cell.parent.fold_once().await.expect("fold");
    let report = cell.parent.trim_pass().await.unwrap();
    assert_eq!(report.released, 2, "the first and second chunks");
    let head = cell.parent.head_row(&hash).await.unwrap();
    assert_eq!(head.map(|h| h.reclaimed), Some(2), "at the held chunk");
    let trimmed = counts(&cell.parent).await;
    let objects: std::collections::BTreeSet<ObjectId> = chunks.iter().map(|c| c.object).collect();
    super::merge_k::split_00(&cell.state, &cell.parent).await;
    let Ok(child) = cell.state.engine_for_quiet(&route).await else {
        panic!("this instance owns the queue's child");
    };
    quiet(&child);
    let after = counts(&child).await;
    for id in &objects {
        let parent_left = trimmed.get(id).copied().unwrap_or(0);
        let child_has = after.get(id).copied().unwrap_or(0);
        assert!(
            child_has <= parent_left,
            "{id:?}: the child counts {child_has}, the parent had {parent_left} left after the trim"
        );
    }
    engine_shutdown(&cell.state).await;
}

/// The first `n` queues created that land in the leaf `00`: each one's name
/// and hash.
async fn queues_in_00(cell: &Cell, n: usize) -> Vec<(String, [u8; 16])> {
    let mut out = Vec::new();
    for i in 0..800 {
        let name = format!("qc-{i}");
        let (st, v) = q(cell.addr, "PUT", &format!("/v1/queues/{name}"), Value::Null).await;
        assert_eq!(st, 201, "{v}");
        let sref = crate::tenant::ProjectId::new("proj-test")
            .unwrap()
            .stream_ref(&name);
        let desc = cell.state.registry.get(&sref).await.unwrap().unwrap();
        let seg = desc.resolve_segment("");
        if cell.state.shards.prefix_for(&seg.shard_route) == "00" {
            out.push((name, seg.identity));
            if out.len() == n {
                return out;
            }
        }
    }
    panic!("not {n} queues in 00");
}

/// A test rule: anything less than half live, at any saving.
fn half_dead(object_len: u64, live_bytes: u64, live_chunks: u64, _saving_ms: u64) -> bool {
    live_chunks > 0 && 2 * live_bytes < object_len
}

/// Each object's `'O'` row (the chunks a copy superseded), for `ids`.
async fn orphans(e: &crate::shard::ShardEngine, ids: &[ObjectId]) -> BTreeMap<ObjectId, u64> {
    let mut out = BTreeMap::new();
    for id in ids {
        let raw =
            e.db.get(crate::spill::runindex::orphan_key(*id))
                .await
                .unwrap();
        if let Some(o) = raw
            .as_deref()
            .and_then(crate::spill::runindex::decode_orphans)
        {
            out.insert(*id, o.chunks);
        }
    }
    out
}

/// **A cleaner's copy of a queue chunk survives a trim, a fold, a split and
/// a merge with every count exact** (S3b-DESIGN §7.4; the cleaner ruling of
/// 2026-11-16, T8). In `00`, the kept queue's first message is acked and
/// trimmed (its queue is Trimming); its next four share a seal object with
/// a dying queue's large messages; the dying queue is purged and the
/// cleaner copies the four's chunk, the old object reaching zero. A claim
/// then serves the four from the copy, bodies and first attempts exact;
/// acked, the trim gives the copy back and its object reaches zero. After a
/// fold, `00` splits: each object's count is the parent's summed over the
/// children, and the copy's `'O'` row goes whole to one child. The halves
/// merge back and the queue holds nothing: each message was delivered once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_cleaners_copy_of_a_queue_chunk_keeps_every_count_through_a_split_and_a_merge() {
    let cell = super::fixture_split::cold_cell().await;
    let p = cell.parent.clone();
    p.gc_state().configure(|s| {
        s.auto = false;
        s.purge_delay = Duration::ZERO;
        s.clean_pays = half_dead;
    });
    let queues = queues_in_00(&cell, 2).await;
    let ((name, hash), (dying, dhash)) = (queues[0].clone(), queues[1].clone());
    send(&cell, &name, 0..1).await;
    p.seal_requested().await.expect("seal");
    let first = claim(&cell, &name, 1).await;
    assert_eq!(
        ack(&cell, &name, &[first[0].2.clone()]).await,
        [json!("ok")]
    );
    assert_eq!(p.trim_pass().await.unwrap().released, 1, "m0's chunk");
    send(&cell, &name, 1..5).await;
    for seed in 0..3 {
        let text = super::fixture_storage::noise_text(30 * 1024, seed);
        let path = format!("/v1/queues/{dying}/messages");
        let (st, v) = q(cell.addr, "POST", &path, json!({ "body": text })).await;
        assert_eq!(st, 201, "{v}");
    }
    p.seal_requested().await.expect("seal");
    let four = |e: Vec<crate::spill::directory::DirEntry>| {
        let c = e.into_iter().find(|c| (c.first, c.last) == (1, 4));
        c.expect("the four's chunk").object
    };
    let old = four(p.live_chunks(hash).await.unwrap());
    p.submit_native_queue(dhash, crate::native_queue::NqOp::BeginDelete)
        .await
        .unwrap();
    while !matches!(
        p.submit_native_queue(
            dhash,
            crate::native_queue::NqOp::DeleteStep {
                max_rows: 64,
                seal_stream: false,
            }
        )
        .await
        .unwrap(),
        crate::native_queue::NqOut::DeleteStepped { remaining: false }
    ) {}
    p.request_purge(dhash, 0).await.unwrap();
    p.purge_stream_at(dhash, u64::MAX).await.unwrap();
    let report = p.clean_pass().await.unwrap();
    assert_eq!(
        (report.released, report.copied_chunks),
        (1, 1),
        "{report:?}"
    );
    assert_eq!(counts(&p).await.get(&old).copied().unwrap_or(0), 0);
    let copy = four(p.live_chunks(hash).await.unwrap());
    assert_ne!(copy, old);
    let taken = claim(&cell, &name, 10).await;
    let got: Vec<(Value, Value)> = taken.iter().map(|t| (t.0.clone(), t.1.clone())).collect();
    let want: Vec<(Value, Value)> = (1..5).map(|n| (json!(n), json!(1))).collect();
    assert_eq!(got, want, "served from the copy, first attempts");
    let tokens: Vec<Value> = taken.iter().map(|t| t.2.clone()).collect();
    assert_eq!(ack(&cell, &name, &tokens).await, vec![json!("ok"); 4]);
    assert_eq!(p.trim_pass().await.unwrap().released, 1, "the copy's chunk");
    assert_eq!(counts(&p).await.get(&copy).copied().unwrap_or(0), 0);
    p.fold_once().await.expect("fold");
    let before = counts(&p).await;
    let ids: Vec<ObjectId> = before.keys().copied().chain([copy]).collect();
    let before_o = orphans(&p, &ids).await;
    super::merge_k::split_00(&cell.state, &p).await;
    let halves = super::merge_k::halves_of_00(&cell.state).await;
    let mut summed: BTreeMap<ObjectId, u64> = BTreeMap::new();
    let mut summed_o: BTreeMap<ObjectId, u64> = BTreeMap::new();
    for child in &halves {
        for (id, n) in counts(child).await {
            *summed.entry(id).or_default() += n;
        }
        for (id, n) in orphans(child, &ids).await {
            *summed_o.entry(id).or_default() += n;
        }
    }
    assert_eq!(summed, before, "'R' summed over the children");
    assert_eq!(summed_o, before_o, "'O' whole in one child");
    let clock = cell.state.runtime.clock.clone();
    let merged = crate::topology::merge::merge(
        &cell.state.shards,
        [&halves[0], &halves[1]],
        "op-qc",
        "inst-a",
        &*clock,
    )
    .await
    .expect("the merge publishes");
    assert!(merged.merged.2.is_some(), "the merged leaf opened");
    assert!(claim(&cell, &name, 10).await.is_empty(), "nothing left");
    let (st, v) = q(cell.addr, "GET", &format!("/v1/queues/{name}"), Value::Null).await;
    assert_eq!((st, &v["stats"]["queuedMessages"]), (200, &json!(0)), "{v}");
    engine_shutdown(&cell.state).await;
}

/// A queue in `00` with five chunks (one message sealed per chunk), all five leased: the first and
/// second acked, folded and trimmed once (a Trimming `'H'` row at the held third chunk), then the
/// third and fourth acked, so the next trim pass releases two more.
pub(super) async fn trimmed_once_then_acked(cell: &Cell) -> String {
    cell.parent.gc_state().configure(|s| s.auto = false);
    let (name, hash, _) = queue_in_00(cell).await;
    for n in 0..5 {
        send(cell, &name, n..n + 1).await;
        cell.parent.seal_requested().await.expect("seal");
    }
    let leased = claim(cell, &name, 5).await;
    let tokens = |at: [usize; 2]| at.map(|i| leased[i].2.clone());
    let ok = [json!("ok"), json!("ok")];
    assert_eq!(ack(cell, &name, &tokens([0, 1])).await, ok);
    cell.parent.fold_once().await.expect("fold");
    assert_eq!(
        cell.parent.trim_pass().await.unwrap().released,
        2,
        "the first trim"
    );
    let head = cell.parent.head_row(&hash).await.unwrap();
    assert_eq!(head.map(|h| h.reclaimed), Some(2), "at the held chunk");
    assert_eq!(ack(cell, &name, &tokens([2, 3])).await, ok);
    while cell.parent.fold_once().await.expect("fold").more {}
    name
}

/// The split of `cell`'s `00`, which must reach its park: what `at_park` returns there, the
/// children's `'R'` rows summed per object, and the parent's at the park.
async fn split_parked<F: std::future::Future<Output = ()>>(
    cell: &Cell,
    op_id: &str,
    before_park: F,
) -> (
    BTreeMap<ObjectId, (u64, u64)>,
    BTreeMap<ObjectId, (u64, u64)>,
) {
    use super::split_purged::counted;
    use crate::topology::gate::PausePoint;
    let (reached, mut park) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    cell.parent
        .gc_state()
        .gate
        .pause_at_park(PausePoint { reached, go });
    let clock = cell.state.runtime.clock.clone();
    let split =
        crate::topology::split::split(&cell.state.shards, &cell.parent, op_id, "inst-a", &*clock);
    let mut split = std::pin::pin!(split);
    let ended = |r: Result<crate::topology::split::Published, crate::topology::split::Refused>| {
        panic!(
            "the split ended before its park: {:?}",
            r.err().map(|e| e.to_string())
        )
    };
    let (_, ()) = futures_util::future::join(
        async {
            tokio::select! { r = &mut split => ended(r), Ok(()) = &mut park => {} }
        },
        before_park,
    )
    .await;
    let at_park = counted(&cell.parent).await;
    assert!(go_tx.send(()).is_ok(), "the split waits for go");
    let published = split.await.expect("the split publishes");
    let mut summed: BTreeMap<ObjectId, (u64, u64)> = BTreeMap::new();
    for (_, _, child) in &published.children {
        for (id, (chunks, bytes)) in counted(child).await {
            let at = summed.entry(id).or_default();
            (at.0, at.1) = (at.0 + chunks, at.1 + bytes);
        }
    }
    (summed, at_park)
}

/// **A trim between Preparing's reads does not refuse the split** (GATE-DECISION-f1b-trim-race).
/// A trimmed queue's next trim pass runs to completion right after Preparing read the parent's log,
/// releasing two more chunks. Preparing's plan counts from what it read, at one
/// sequence, so its sum check passes: the split parks once and publishes, and the children's
/// `'R'` rows sum to the parent's at the park, per object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_trim_between_preparings_reads_does_not_refuse_the_split() {
    use crate::topology::gate::PausePoint;
    let cell = cell().await;
    trimmed_once_then_acked(&cell).await;
    let (reached, read) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    cell.parent
        .gc_state()
        .gate
        .pause_after_reads(PausePoint { reached, go });
    let trim_between = async {
        super::split_k::parked(read).await;
        let second = cell.parent.trim_pass().await.unwrap();
        assert_eq!(
            second.released, 2,
            "the second trim, between Preparing's reads"
        );
        assert!(go_tx.send(()).is_ok(), "Preparing waits for go");
    };
    let (summed, at_park) = split_parked(&cell, "op-trim-between", trim_between).await;
    assert_eq!(
        summed, at_park,
        "the children's 'R' rows sum to the parent's"
    );
    engine_shutdown(&cell.state).await;
}

/// Wait until a split waits for `engine`'s gate exclusively (no new shared hold is granted), at
/// most 10 s.
async fn until_a_split_waits(engine: &crate::shard::ShardEngine) {
    let t0 = Instant::now();
    while engine.gc_state().gate.try_shared().is_some() {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "the split waits for the gate"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// **A trim batch not yet durable does not refuse the split** (GATE-DECISION-f1b-trim-race). A
/// trimmed queue's next trim pass writes its batch (its `'R'` decrements and its `'H'` row)
/// and holds before the WAL flush, so the log holds it in memory only, while Preparing reads the
/// log and plans. Preparing reads both at one sequence, so its sum check passes; once the split
/// waits for the gate the hold is released, the trim finishes, and the split parks once and
/// publishes with the children's `'R'` rows summing to the parent's at the park, per object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_trim_batch_not_yet_durable_does_not_refuse_the_split() {
    let cell = cell().await;
    trimmed_once_then_acked(&cell).await;
    let hold = cell.parent.hold_next_written_batch();
    let trim = async {
        let second = cell.parent.trim_pass().await.unwrap();
        assert_eq!(second.released, 2, "the second trim");
    };
    let split = async {
        hold.wait_entered().await;
        let waiting = async {
            until_a_split_waits(&cell.parent).await;
            hold.release();
        };
        split_parked(&cell, "op-trim-written", waiting).await
    };
    let ((), (summed, at_park)) = futures_util::future::join(trim, split).await;
    assert_eq!(
        summed, at_park,
        "the children's 'R' rows sum to the parent's"
    );
    engine_shutdown(&cell.state).await;
}

/// Find a queue in `00` whose route lands in `target_prefix` (`"000"` or `"001"`).
async fn queue_in_half(cell: &Cell, tag: &str, target_prefix: &str) -> (String, [u8; 16]) {
    let range = crate::keyspace::range::Range::of(target_prefix);
    for n in 0..800 {
        let name = format!("qg-{tag}-{n}");
        let (st, v) = q(cell.addr, "PUT", &format!("/v1/queues/{name}"), Value::Null).await;
        assert_eq!(st, 201, "{v}");
        let sref = crate::tenant::ProjectId::new("proj-test")
            .unwrap()
            .stream_ref(&name);
        let desc = cell.state.registry.get(&sref).await.unwrap().unwrap();
        let seg = desc.resolve_segment("");
        if cell.state.shards.prefix_for(&seg.shard_route) == "00"
            && range.holds_route(&seg.shard_route)
        {
            return (name, seg.identity);
        }
    }
    panic!("no queue landed in {target_prefix}");
}

/// Regression test for `Q-2`: splitting and merging a shard holding native
/// queues must recompute and seed `'N'` (`QUEUE_GAUGE`) rows from each child's
/// live queues so `QueueGauges` keeps exact shard/container byte and queue
/// counts across topology transitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn queue_gauges_are_recomputed_and_seeded_across_split_and_merge() {
    let cell = cell().await;
    let (low_name, low_hash) = queue_in_half(&cell, "lo", "000").await;
    let (high_name, high_hash) = queue_in_half(&cell, "hi", "001").await;
    let post = |name: &str, dk: &str| {
        let path = format!("/v1/queues/{name}/messages");
        let body: Value =
            serde_json::from_str(&format!(r#"{{"body":{{"k":"{dk}"}},"dedupKey":"{dk}"}}"#))
                .unwrap();
        let addr = cell.addr;
        async move { q(addr, "POST", &path, body).await }
    };
    assert_eq!(post(&low_name, "k-lo-1").await.0, 201);
    assert_eq!(post(&high_name, "k-hi-0").await.0, 201);
    assert_eq!(post(&high_name, "k-hi-1").await.0, 201);
    let parent_total = cell.parent.queue_gauges_for_tests().shard();
    assert!(parent_total > 0 && parent_total.is_multiple_of(3));
    let w_dedup = parent_total / 3;

    let clock = cell.state.runtime.clock.clone();
    let published = crate::topology::split::split(
        &cell.state.shards,
        &cell.parent,
        "op-q2-s",
        "inst-a",
        &*clock,
    )
    .await
    .expect("split publishes");
    let child_of = |prefix: &str| {
        published
            .children
            .iter()
            .find(|(p, _, _)| p == prefix)
            .map(|(_, _, e)| e.clone())
            .expect(prefix)
    };
    let (low_child, high_child) = (child_of("000"), child_of("001"));
    let pause = || crate::native_queue::NqOp::Pause { paused: false };
    low_child
        .submit_native_queue(low_hash, pause())
        .await
        .unwrap();
    high_child
        .submit_native_queue(high_hash, pause())
        .await
        .unwrap();
    assert_eq!(
        low_child.queue_gauges_for_tests().shard(),
        w_dedup,
        "000 child must inherit low queue's 'N' gauge"
    );
    assert_eq!(
        high_child.queue_gauges_for_tests().shard(),
        2 * w_dedup,
        "001 child must inherit high queue's 'N' gauge"
    );
    let container = crate::native_queue::keys::container_key("proj-test");
    low_child
        .queue_gauges_for_tests()
        .set_bound_for_tests(w_dedup);
    assert!(
        low_child
            .queue_gauges_for_tests()
            .limited(container, w_dedup)
    );
    low_child.queue_gauges_for_tests().set_bound_for_tests(0);

    let merged = crate::topology::merge::merge(
        &cell.state.shards,
        [&low_child, &high_child],
        "op-q2-m",
        "inst-a",
        &*clock,
    )
    .await
    .expect("merge publishes")
    .merged
    .2
    .expect("merged leaf opened");
    merged.submit_native_queue(low_hash, pause()).await.unwrap();
    assert_eq!(
        merged.queue_gauges_for_tests().shard(),
        3 * w_dedup,
        "merged leaf must sum both halves' live queue gauges"
    );
    merged
        .queue_gauges_for_tests()
        .set_bound_for_tests(3 * w_dedup);
    assert!(
        merged
            .queue_gauges_for_tests()
            .limited(container, 2 * w_dedup)
    );
    assert!(!merged.queue_gauges_for_tests().limited(container, w_dedup));
    engine_shutdown(&cell.state).await;
}
