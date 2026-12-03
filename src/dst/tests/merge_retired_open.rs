#![cfg(test)]
//! A shard merged away on an instance that learns of the merge while it opens the shard (the
//! lead's ruling L6; the drain of confirm-94c92b22c, 2026-12-03). `inst-a` merges `000` and `001`
//! back into `00` (version 3). `inst-b`, still at version 2 and holding `001` by its view, opens
//! `001`: it passes the open's leaf check and builds the log; while the build waits on the store,
//! version 3 reaches it, so the open's fence reads `'T'` at version 3 under a snapshot at 3:
//! `Retired`. Before the fix the fence re-read the verdict once a second for `FENCE_WAIT` (60 s)
//! as if a split held the open, and a request waited out `open_wait` (10 s) for a
//! `503 shard_opening`. Now the first retired verdict fails the open, and the open answers
//! `shard_retired` (`shard_directory::retired`).
//!
//! - A request names a key: its resolution (`ShardDirectory::resolve_routed`) resolves it once
//!   more under version 3, to `00`, and is served there or by `00`'s owner.
//! - A split names a leaf: its open (`ShardDirectory::resolve_leaf`) never resolves another, so a
//!   split of `001` refuses and nothing splits `00`.

use super::billing_closure_debts::JSON;
use super::fixture_http::engine_shutdown;
use super::fixture_requests::hreq;
use super::merge_k::{Rig, State, halves_of_00, records, two_instances};
use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
use crate::sharddir::open_reason::OpenReason;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// How long the merged-away shard's request may take from the moment its open could go on: the
/// log's build, one fence read and one forward, within the move hold a request is promised
/// (`HOLD`, 2 s), never `open_wait` (10 s).
const ANSWER_BOUND: Duration = Duration::from_secs(2);

/// The cell after the merge: `inst-a` published `00` at the version returned, `inst-b` still holds
/// version 2 and the view `b_view` (prefix, owner), and `inst-b`'s first manifest read of `001`'s
/// log will be parked (the counter counts it). `before` is `001`'s stream as `inst-a` serves it,
/// read before the hold, so that no read of the test's own reaches the held object.
struct Merged {
    faults: Arc<FaultStore>,
    rig: Rig,
    b: State,
    addr_b: std::net::SocketAddr,
    version: u64,
    parked: Arc<AtomicU64>,
    before: serde_json::Value,
}

async fn merged(b_view: &[(&str, &str)]) -> Merged {
    let faults = FaultStore::uniform(super::fixture_storage::mem(), 0x6a1e, FaultPlan::CLEAN);
    let (rig, b, addr_b, _) = two_instances(&faults).await;
    engine_shutdown(&b).await;
    let active = vec!["inst-a".to_string(), "inst-b".to_string()];
    let owners = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(p, o)| ((*p).to_string(), (*o).to_string()))
            .collect()
    };
    let a = owners(&[("00", "inst-a"), ("000", "inst-a"), ("001", "inst-a")]);
    rig.state.ownership.set_view(active.clone(), a);
    b.ownership.set_view(active, owners(b_view));
    let halves = halves_of_00(&rig.state).await;
    let log = halves[1].log_path();
    let clock = rig.state.runtime.clock.clone();
    let halves_ref = [&halves[0], &halves[1]];
    let published =
        crate::topology::merge::merge(&rig.state.shards, halves_ref, "op-m", "inst-a", &*clock)
            .await
            .expect("the merge publishes");
    drop(halves);
    let before = records(rig.addr, &rig.high).await;
    let parked = faults.hold_class_under(StoreOp::Get, ObjClass::Manifest, &log, 1);
    assert_eq!(parked.load(Ordering::SeqCst), 0, "nothing else reads {log}");
    Merged {
        faults,
        rig,
        b,
        addr_b,
        version: published.version,
        parked,
        before,
    }
}

impl Merged {
    /// Once `inst-b`'s open of `001` is parked at its manifest read with `waiter` waiting on it (the
    /// test's own caller, so it met the open under version 2): install the stored topology (the
    /// merge) on `inst-b` and let the read go on. Answers the instant of the release.
    async fn learn_the_merge_while_parked(&self, waiter: OpenReason) -> Instant {
        let deadline = Instant::now() + Duration::from_secs(10);
        let waiting = || self.b.shards.waiting_on("001").0 == Some(waiter);
        while self.parked.load(Ordering::SeqCst) == 0 || !waiting() {
            assert!(
                Instant::now() < deadline,
                "inst-b's open of 001 reads its manifest for a {waiter:?} caller: {:?}",
                self.b.shards.waiting_on("001")
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (stored, etag) = crate::topology::store::read(&*self.rig.store)
            .await
            .unwrap();
        assert_eq!(stored.version, self.version);
        let now = self.rig.state.runtime.clock.monotonic();
        assert!(self.b.shards.install(stored.shards, Some(etag), now));
        let released = Instant::now();
        self.faults.release_hold();
        released
    }

    async fn shutdown(&self) {
        engine_shutdown(&self.b).await;
        engine_shutdown(&self.rig.state).await;
    }
}

/// `inst-b`'s answer to `method` on `001`'s stream, sent while its open of `001` learns the merge
/// (`Merged::learn_the_merge_while_parked`): status, body, headers, and how long after the release
/// it came.
async fn while_it_opens(
    cell: &Merged,
    method: &str,
    body: &[u8],
) -> (u16, String, String, Duration) {
    let request = async {
        let path = format!("/v1/stream/{}", cell.rig.high);
        let (status, headers, body) = hreq(cell.addr_b, method, &path, &[JSON], body).await;
        let body = String::from_utf8_lossy(&body).into_owned();
        (status, body, format!("{headers:?}"), Instant::now())
    };
    let ((status, body, headers, answered), released) = futures_util::future::join(
        request,
        cell.learn_the_merge_while_parked(OpenReason::Request),
    )
    .await;
    (status, body, headers, answered.duration_since(released))
}

/// **A request for a shard merged away while it opens is served by the merged leaf's owner.**
/// `inst-b`, which forwards to `inst-a` and holds `001` by its view, has its open of `001` parked
/// at its first manifest read, past its leaf check; it installs version 3 (the merge) and the read
/// goes on. The open's fence reads `Retired` and the open fails; within `ANSWER_BOUND` the append
/// answers `204`, never a 503, the record stored once in `inst-a`'s `00`, and `inst-b` publishes
/// no engine of `001`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_request_for_a_shard_merged_away_while_it_opens_is_served_by_the_merged_owner() {
    let cell = merged(&[("00", "inst-a"), ("000", "inst-a"), ("001", "inst-b")]).await;
    let (rig, b) = (&cell.rig, &cell.b);
    b.peer.set_peer("inst-a", &format!("http://{}", rig.addr));
    let before = &cell.before;
    let (status, body, headers, took) = while_it_opens(&cell, "POST", br#"[{"n":5}]"#).await;
    assert!(
        took <= ANSWER_BOUND && (200..300).contains(&status),
        "the append to 001, merged away, is served by 00's owner within {ANSWER_BOUND:?}: \
         {status} {body} {headers} after {took:?}"
    );
    let mut want = before.as_array().unwrap().clone();
    want.push(serde_json::from_str(r#"{"n":5}"#).unwrap());
    assert_eq!(
        records(rig.addr, &rig.high).await,
        serde_json::Value::Array(want),
        "stored once, in inst-a's 00"
    );
    assert!(
        b.shards.open("001").is_none(),
        "inst-b publishes no engine of 001"
    );
    cell.shutdown().await;
}

/// **A read of a shard merged away while it opens is served by the merged leaf's owner.** As
/// above, with a read: within `ANSWER_BOUND` it answers `200` with the stream's records, read from
/// `inst-a`'s `00`, and `inst-b` publishes no engine of `001`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_read_of_a_shard_merged_away_while_it_opens_is_served_by_the_merged_owner() {
    let cell = merged(&[("00", "inst-a"), ("000", "inst-a"), ("001", "inst-b")]).await;
    let (rig, b) = (&cell.rig, &cell.b);
    b.peer.set_peer("inst-a", &format!("http://{}", rig.addr));
    let before = &cell.before;
    let (status, body, headers, took) = while_it_opens(&cell, "GET", b"").await;
    assert!(
        took <= ANSWER_BOUND && status == 200,
        "the read of 001, merged away, is served by 00's owner within {ANSWER_BOUND:?}: \
         {status} {body} {headers} after {took:?}"
    );
    let read: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
    assert_eq!(&read, before, "the records of inst-a's 00");
    assert!(
        b.shards.open("001").is_none(),
        "inst-b publishes no engine of 001"
    );
    cell.shutdown().await;
}

/// **A split of a leaf merged away while it opens refuses, and nothing splits the merged
/// parent.** `inst-b` holds both `001` and `00` by its view, so a resolution of `001`'s route
/// under version 3 would open `00` here. A split of `001` passes its leaf check under version 2
/// and opens its parent by `resolve_leaf`; the open is parked, `inst-b` installs the merge, and the
/// open fails `Retired`. The split route answers `503 topology_unavailable` naming
/// `shard_retired`; the stored topology stays the merge's (`00` a leaf, `000` and `001` none), the
/// cell's intent stays the merge's, and `inst-b` publishes no engine of `00` or `001`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_of_a_leaf_merged_away_while_it_opens_refuses_and_splits_nothing() {
    let cell = merged(&[("00", "inst-b"), ("000", "inst-a"), ("001", "inst-b")]).await;
    let b = &cell.b;
    let tasks = crate::tasks::TaskSupervisor::new();
    let parts = crate::topology::ops::Parts {
        dir: b.shards.clone(),
        fleet: b.fleet.clone(),
        ownership: b.ownership.clone(),
        move_cooldown_ms: 600_000,
        settle_ms: crate::topology::ops::settle_ms(&b.config.cli),
        clock: b.runtime.clock.clone(),
        owner: "inst-b".to_string(),
        shards_max: 7,
    };
    crate::topology::ops::start(parts, &tasks);
    let split = async {
        let body = br#"{"prefix": "001"}"#;
        let json = [("content-type", "application/json")];
        let route = "/operator/topology/split";
        let (status, _, body) = hreq(cell.addr_b, "POST", route, &json, body).await;
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        (status, body)
    };
    let ((status, body), _) = futures_util::future::join(
        split,
        cell.learn_the_merge_while_parked(OpenReason::SplitParent),
    )
    .await;
    let store: &dyn object_store::ObjectStore = &*cell.rig.store;
    let (stored, _) = crate::topology::store::read(store).await.unwrap();
    let leaves = |p: &str| stored.shards.leaves.contains_key(p);
    let children = stored
        .shards
        .leaves
        .keys()
        .filter(|p| p.starts_with("00") && p.len() > 2);
    let intent = crate::topology::intent::read(store).await.unwrap().unwrap();
    // One assertion, so a refusal of another kind still shows whether anything was split.
    let message = body["message"].as_str().unwrap_or_default();
    assert_eq!(
        (
            (
                status,
                body["error"].as_str(),
                message.contains("shard_retired")
            ),
            (stored.version, leaves("00"), children.count()),
            intent.intent.kind.as_str(),
            (
                b.shards.open("00").is_none(),
                b.shards.open("001").is_none()
            ),
        ),
        (
            (503, Some("topology_unavailable"), true),
            (cell.version, true, 0),
            "merge",
            (true, true),
        ),
        "the split refuses; the merge's topology (00 a leaf, no leaf under it, its version) and \
         intent stand; inst-b opens neither 00 nor 001: {body}"
    );
    tasks.cancel();
    cell.shutdown().await;
}
