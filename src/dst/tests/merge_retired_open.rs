#![cfg(test)]
//! A request for a merged-away shard on an instance that learns of the merge while it opens the
//! shard (the lead's ruling L6; the drain of confirm-94c92b22c, 2026-12-03). `inst-a` merges
//! `000` and `001` back into `00` (version 3). `inst-b`, still at version 2 and holding `001` by
//! its view, takes a request for a stream of `001`: it resolves `001`, passes the open's leaf
//! check, and builds the log; while the build waits on the store, version 3 reaches it, so the
//! open's fence reads `'T'` at version 3 under a snapshot at 3: `Retired`. Before the fix the
//! fence re-read the verdict once a second for `FENCE_WAIT` (60 s) as if a split held the open,
//! and the request waited out `open_wait` (10 s) for a `503 shard_opening`. Now the first retired
//! verdict fails the open, and a request whose shard stopped being a leaf while it opened answers
//! the retryable `503 shard_retired` with `Retry-After: 0` at once, so its retry takes the prefix
//! from the topology that retired it.

use super::billing_closure_debts::JSON;
use super::fixture_http::engine_shutdown;
use super::fixture_requests::hreq;
use super::merge_k::{halves_of_00, records, two_instances};
use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// How long the merged-away shard's request may take from the moment its open could go on: the
/// log's build and one fence read, never a second read (`RECHECK`, 1 s) nor `open_wait` (10 s).
const ANSWER_BOUND: Duration = Duration::from_secs(1);

/// The views after the merge: both halves and `00` are `inst-a`'s by its own view; `inst-b`'s
/// view, a version behind, still gives it `001`.
fn views(rig: &super::merge_k::Rig, b: &super::merge_k::State) {
    let active = vec!["inst-a".to_string(), "inst-b".to_string()];
    let owners = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(p, o)| ((*p).to_string(), (*o).to_string()))
            .collect()
    };
    let a = owners(&[("00", "inst-a"), ("000", "inst-a"), ("001", "inst-a")]);
    rig.state.ownership.set_view(active.clone(), a);
    let stale = owners(&[("00", "inst-a"), ("000", "inst-a"), ("001", "inst-b")]);
    b.ownership.set_view(active, stale);
}

/// **A request for a shard merged away while it opens answers `503 shard_retired` at once.**
/// `inst-b`'s open of `001` is parked at its first manifest read, past its leaf check; `inst-b`
/// installs version 3 (the merge) and the read goes on. The open's fence reads `Retired` and the
/// open fails; within `ANSWER_BOUND` the append answers `503 shard_retired` with
/// `Retry-After: 0`, nothing is stored, and `inst-b` publishes no engine of `001`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_request_for_a_shard_merged_away_while_it_opens_answers_shard_retired_at_once() {
    let faults = FaultStore::uniform(super::fixture_storage::mem(), 0x6a1e, FaultPlan::CLEAN);
    let (rig, b, addr_b, _) = two_instances(&faults).await;
    engine_shutdown(&b).await;
    views(&rig, &b);
    let halves = halves_of_00(&rig.state).await;
    let log = halves[1].log_path();
    let clock = rig.state.runtime.clock.clone();
    let published = crate::topology::merge::merge(
        &rig.state.shards,
        [&halves[0], &halves[1]],
        "op-m",
        "inst-a",
        &*clock,
    )
    .await
    .expect("the merge publishes");
    drop(halves);
    let before = records(rig.addr, &rig.high).await;
    let parked = faults.hold_class_under(StoreOp::Get, ObjClass::Manifest, &log, 1);
    assert_eq!(parked.load(Ordering::SeqCst), 0, "nothing else reads {log}");
    let request = async {
        let path = format!("/v1/stream/{}", rig.high);
        let (status, headers, body) = hreq(addr_b, "POST", &path, &[JSON], br#"[{"n":5}]"#).await;
        (
            status,
            headers,
            String::from_utf8_lossy(&body).into_owned(),
            Instant::now(),
        )
    };
    let learnt = async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while parked.load(Ordering::SeqCst) == 0 {
            assert!(
                Instant::now() < deadline,
                "inst-b's open of 001 reads its manifest"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (stored, etag) = crate::topology::store::read(&*rig.store).await.unwrap();
        assert_eq!(stored.version, published.version);
        assert!(
            b.shards
                .install(stored.shards, Some(etag), clock.monotonic())
        );
        let released = Instant::now();
        faults.release_hold();
        released
    };
    let ((status, headers, body, answered), released) =
        futures_util::future::join(request, learnt).await;
    let took = answered.duration_since(released);
    let code =
        serde_json::from_str::<serde_json::Value>(&body).unwrap_or_default()["error"]["code"]
            .as_str()
            .map(str::to_owned);
    let retry = headers.get("retry-after").cloned();
    assert!(
        took <= ANSWER_BOUND,
        "the request for 001, merged away, is answered within {ANSWER_BOUND:?}: {status} {body} \
         after {took:?}"
    );
    assert_eq!(
        (status, code.as_deref(), retry.as_deref()),
        (503, Some("shard_retired"), Some("0")),
        "{body}"
    );
    assert_eq!(records(rig.addr, &rig.high).await, before, "nothing stored");
    assert!(
        b.shards.open("001").is_none(),
        "inst-b publishes no engine of 001"
    );
    engine_shutdown(&b).await;
    engine_shutdown(&rig.state).await;
}
