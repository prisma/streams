#![cfg(test)]
//! Claims that settle earlier leases in the same request (docs/QUEUES-DESIGN.md
//! §6.1-§6.2, edge change #321): the settles commit first, in the claim's own
//! commit group, whatever the claim then finds, and the request meets a
//! settle's gates. Every assertion reads the wire answers beside the queue's
//! stored state.

use serde_json::Value;

use super::fixture_cell::{Cell, CellSpec, error_code, open_cell};
use super::fixture_http::engine_shutdown;

const CLAIM: &str = "/v1/queues/jobs/groups/default:claim";
/// The rig's RSS shed line (MiB).
const LINE_MB: u64 = 500;
/// The in-flight cap the in-flight leg sets.
const CAP: i64 = 8;

type Answer = (u16, Option<String>, Option<String>);

/// One request to the queue `jobs` of the cell's one project: its status, code
/// and Retry-After, and its document.
async fn ask(cell: &Cell, method: &str, path: &str, body: &str) -> (Answer, Value) {
    let (status, headers, raw) = cell.call(0, method, path, body.as_bytes()).await;
    let answer = (
        status,
        error_code(&raw),
        headers.get("retry-after").cloned(),
    );
    (answer, serde_json::from_slice(&raw).unwrap_or_default())
}

async fn served(cell: &Cell, method: &str, path: &str, body: &str) -> Value {
    let ((status, _, _), answer) = ask(cell, method, path, body).await;
    assert!(
        (200..300).contains(&status),
        "{method} {path}: {status} {answer}"
    );
    answer
}

/// A cell of one project whose queue `jobs`, of `config`, holds `n` messages
/// with the bodies 0, 1, ….
async fn jobs(config: &str, n: usize) -> Cell {
    let cell = open_cell(CellSpec::queues(1)).await;
    served(&cell, "PUT", "/v1/queues/jobs", config).await;
    for body in 0..n {
        send(&cell, body).await;
    }
    cell
}

async fn send(cell: &Cell, body: usize) {
    let body = format!(r#"{{"body":{body}}}"#);
    served(cell, "POST", "/v1/queues/jobs/messages", &body).await;
}

/// A claim of up to `max` messages that settles `ops` (JSON) first.
fn settling(max: usize, wait_ms: u64, ops: &str) -> String {
    format!(r#"{{"max":{max},"leaseMs":60000,"waitMs":{wait_ms},"settle":{ops}}}"#)
}

fn op(token: &str, op: &str) -> String {
    format!(r#"{{"token":"{token}","op":"{op}"}}"#)
}

/// The bodies and the tokens a claim answered.
fn taken(answer: &Value) -> (Vec<u64>, Vec<String>) {
    let messages = answer["messages"].as_array().unwrap().iter();
    messages
        .map(|m| (m["body"].as_u64().unwrap(), text(&m["token"])))
        .unzip()
}

fn text(v: &Value) -> String {
    v.as_str().unwrap().to_owned()
}

/// The outcomes of a claim's settles, and their tokens.
fn settled(answer: &Value) -> Vec<(String, String)> {
    let results = answer["settled"].as_array().unwrap().iter();
    results
        .map(|r| (text(&r["token"]), text(&r["outcome"])))
        .collect()
}

/// The queue's leased, queued and acked counts.
async fn counts(cell: &Cell) -> (u64, u64, u64) {
    let answer = served(cell, "GET", "/v1/queues/jobs", "").await;
    let s = &answer["stats"];
    let n = |v: &Value| v.as_u64().unwrap();
    (
        n(&s["leased"]),
        n(&s["queuedMessages"]),
        n(&s["counters"]["acked"]),
    )
}

/// The queue operations the project is billed so far.
fn queue_ops(cell: &Cell) -> u64 {
    let rows = cell.state.billing.reads().snapshot_active();
    rows.iter().map(|(_, delta)| delta.queue_operations).sum()
}

/// **A claim settles first.** At `maxInFlight` 1, a claim that acks the lease
/// it holds takes the next message in the same request, and answers the ack
/// beside it, a token of nothing as `stale`, in request order. An empty
/// `settle` is answered `[]`, and a claim without one has no `settled`. Before:
/// a claim with `settle` was `400 invalid_body`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_claim_settles_first_and_takes_into_the_room_it_made() {
    let cell = jobs(r#"{"group":{"maxInFlight":1}}"#, 2).await;
    let first = served(&cell, "POST", CLAIM, &settling(1, 0, "[]")).await;
    assert_eq!(first["settled"], Value::Array(Vec::new()));
    let (bodies, tokens) = taken(&first);
    assert_eq!(bodies, [0]);
    let ops = format!("[{},{}]", op("lt_garbage", "ack"), op(&tokens[0], "ack"));
    let second = served(&cell, "POST", CLAIM, &settling(1, 0, &ops)).await;
    assert_eq!(taken(&second).0, [1], "{second}");
    let want = [("lt_garbage", "stale"), (tokens[0].as_str(), "ok")];
    let want = want.map(|(token, outcome)| (token.to_owned(), outcome.to_owned()));
    assert_eq!(settled(&second), want);
    assert_eq!(second["settled"][1]["acceptedLate"], false);
    assert_eq!(counts(&cell).await, (1, 1, 1));
    let plain = served(&cell, "POST", CLAIM, "{}").await;
    assert!(plain.get("settled").is_none(), "{plain}");
    engine_shutdown(&cell.state).await;
}

/// A claim that waits has settled already: while it is parked the ack is in
/// the queue's stats, and once a message arrives the answer carries both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_waiting_claim_has_settled_before_it_waits() {
    let cell = jobs("", 1).await;
    let (_, tokens) = taken(&served(&cell, "POST", CLAIM, "{}").await);
    let ops = format!("[{}]", op(&tokens[0], "ack"));
    let body = settling(1, 20_000, &ops);
    let waiting = served(&cell, "POST", CLAIM, &body);
    let meanwhile = async {
        while cell.state.admission.parked() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(counts(&cell).await, (0, 0, 1), "acked while it waits");
        send(&cell, 7).await;
    };
    let (answer, ()) = futures_util::future::join(waiting, meanwhile).await;
    assert_eq!(taken(&answer).0, [7]);
    assert_eq!(settled(&answer), [(tokens[0].clone(), "ok".to_owned())]);
    engine_shutdown(&cell.state).await;
}

/// A settle the server would refuse refuses the claim whole: over 1,000
/// operations, or one with a code no settle takes, is `400 invalid_settle`, and
/// neither the valid settle beside it nor the claim happened. A paused queue
/// settles and answers `paused`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_claim_with_an_invalid_settle_does_nothing_and_a_paused_one_settles() {
    let cell = jobs("", 2).await;
    let (_, tokens) = taken(&served(&cell, "POST", CLAIM, r#"{"max":1}"#).await);
    let ack = op(&tokens[0], "ack");
    let code = format!(
        r#"{{"token":"{}","op":"fail","code":"Not A Code"}}"#,
        tokens[0]
    );
    let many = vec![ack.as_str(); 1_001].join(",");
    for ops in [format!("[{ack},{code}]"), format!("[{many}]")] {
        let (answer, _) = ask(&cell, "POST", CLAIM, &settling(1, 0, &ops)).await;
        assert_eq!(answer, (400, Some("invalid_settle".to_owned()), None));
        assert_eq!(counts(&cell).await, (1, 2, 0), "nothing settled or leased");
    }
    let pause = "/v1/queues/jobs/groups/default:pause";
    served(&cell, "POST", pause, "").await;
    let answer = served(&cell, "POST", CLAIM, &settling(1, 0, &format!("[{ack}]"))).await;
    assert_eq!(answer["paused"], true);
    assert_eq!(settled(&answer), [(tokens[0].clone(), "ok".to_owned())]);
    assert_eq!(counts(&cell).await, (0, 1, 1));
    engine_shutdown(&cell.state).await;
}

/// The settles stand when the claim beside them cannot be served: with no read
/// memory for the message it leased, the claim is refused, retryable, its lease
/// given back, and the ack it carried is done. Sent again, the ack is `stale`,
/// which says it changed nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_refused_claims_settles_stand_and_are_stale_when_sent_again() {
    let cell = jobs("", 2).await;
    let (_, tokens) = taken(&served(&cell, "POST", CLAIM, r#"{"max":1}"#).await);
    let body = settling(1, 0, &format!("[{}]", op(&tokens[0], "ack")));
    let admission = &cell.state.admission;
    admission.set_read_memory_capacity(1);
    let held = crate::admission::read_memory::ReadHold::try_reserve(admission, None, 1, 1);
    let ((status, code, _), answer) = ask(&cell, "POST", CLAIM, &body).await;
    assert_eq!((status, code.as_deref()), (503, Some("read_memory_busy")));
    assert_eq!(answer["error"]["retryable"], true);
    assert_eq!(counts(&cell).await, (0, 1, 1), "acked, and the lease back");
    // Two sends, the claim that was answered, and the ack: billed though the
    // claim it rode was refused, whose message was not returned (#325).
    assert_eq!(queue_ops(&cell), 2 + 1 + 1);
    drop(held);
    admission.set_read_memory_capacity(1 << 30);
    let again = served(&cell, "POST", CLAIM, &body).await;
    assert_eq!(settled(&again), [(tokens[0].clone(), "stale".to_owned())]);
    assert_eq!((taken(&again).0, counts(&cell).await), (vec![1], (1, 1, 1)));
    engine_shutdown(&cell.state).await;
}

/// A claim that settles meets a settle's gates, and one that does not meets a
/// read's: over the RSS shed line the plain claim is served, one that only ends
/// leases until an eighth past the line, and one that extends a lease is refused
/// as an append is; at the in-flight write cap any that settles is refused. A
/// refused one settled nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_claim_that_settles_meets_a_settles_gates() {
    let cell = jobs("", 3).await;
    let (_, tokens) = taken(&served(&cell, "POST", CLAIM, r#"{"max":2}"#).await);
    let ack = settling(1, 0, &format!("[{}]", op(&tokens[0], "ack")));
    let extend = format!(
        r#"[{{"token":"{}","op":"extend","leaseMs":60000}}]"#,
        tokens[1]
    );
    let extend = settling(1, 0, &extend);
    let shed = |retry: &str| (429, Some("rate_limited".to_owned()), Some(retry.to_owned()));
    let admission = &cell.state.admission;
    admission.set_rss_shed_mb(LINE_MB);
    admission.record_rss_mb(LINE_MB * 9 / 8 + 1);
    assert_eq!(ask(&cell, "POST", CLAIM, &ack).await.0, shed("2"));
    assert_eq!(ask(&cell, "POST", CLAIM, &extend).await.0, shed("2"));
    assert_eq!(counts(&cell).await, (2, 3, 0), "nothing settled");
    admission.record_rss_mb(LINE_MB + 1);
    assert_eq!(ask(&cell, "POST", CLAIM, &extend).await.0, shed("2"));
    let empty = settling(1, 0, "[]");
    assert_eq!(taken(&served(&cell, "POST", CLAIM, &empty).await).0, [2]);
    let answer = served(&cell, "POST", CLAIM, &ack).await;
    assert_eq!(settled(&answer), [(tokens[0].clone(), "ok".to_owned())]);
    admission.record_rss_mb(0);

    admission.set_max_inflight(CAP);
    admission.add_inflight_for_test(CAP);
    assert_eq!(ask(&cell, "POST", CLAIM, &extend).await.0, shed("1"));
    served(&cell, "POST", CLAIM, "{}").await;
    admission.add_inflight_for_test(-CAP);
    let answer = served(&cell, "POST", CLAIM, &extend).await;
    assert_eq!(settled(&answer), [(tokens[1].clone(), "ok".to_owned())]);
    engine_shutdown(&cell.state).await;
}

/// `POST /v1/queues/{name}:ops` is gone (edge change #289 withdrawn): a verb a
/// queue does not have is `404 unknown_route`, as one its group does not have
/// already was, and nothing runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_ops_verb_is_gone() {
    let cell = jobs("", 1).await;
    let unknown = (404, Some("unknown_route".to_owned()), None);
    for (path, body) in [
        ("/v1/queues/jobs:ops", r#"{"ops":[{"op":"claim"}]}"#),
        ("/v1/queues/jobs:nope", "{}"),
        ("/v1/queues/jobs/groups/default:nope", "{}"),
    ] {
        assert_eq!(ask(&cell, "POST", path, body).await.0, unknown, "{path}");
    }
    assert_eq!(counts(&cell).await, (0, 1, 0));
    let post = ask(&cell, "POST", "/v1/queues/jobs", "{}").await.0;
    assert_eq!(
        (post.0, post.1.as_deref()),
        (405, Some("method_not_allowed"))
    );
    engine_shutdown(&cell.state).await;
}

/// Guard that releases `DeleteBeforeDecision` on drop so an assertion failure
/// cannot leave the global failpoint parked.
struct ReleaseDelete(&'static str);
impl Drop for ReleaseDelete {
    fn drop(&mut self) {
        crate::failpoints::release_delete_before_decision(self.0);
    }
}

/// Regression test for ASTRA-2: after `QueueDeletion::drain` removes the
/// queue's `StateRow` and before `delete_stream` tombstones `StreamDesc(E)`,
/// `PUT /v1/queues/{name}` must be refused `409 queue_deleting` (never
/// recreating on epoch `E` where `delete_stream` would tombstone acknowledged
/// messages) and `GET /v1/queues/{name}` must keep answering `200 {deleting: true}`
/// until the tombstone lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn deleting_queue_fences_recreation_and_resumes_cleanup_until_tombstoned() {
    let name = "fenced-del";
    let path = "/v1/queues/fenced-del";
    let cell = open_cell(CellSpec::queues(1)).await;
    let sref = crate::tenant::ProjectId::new(&super::fixture_cell::project(0))
        .unwrap()
        .stream_ref(name);
    served(&cell, "PUT", path, "").await;
    let desc1 = cell.state.registry.get(&sref).await.unwrap().unwrap();
    let seg = desc1.resolve_segment("");
    let engine = cell
        .state
        .shards
        .resolve(&seg.shard_route, crate::shard_directory::Adoption::Internal)
        .await
        .unwrap();
    served(
        &cell,
        "POST",
        "/v1/queues/fenced-del/messages",
        r#"{"body":1}"#,
    )
    .await;

    crate::failpoints::park_delete_before_decision(name);
    let release = ReleaseDelete(name);
    let ((st, _, _), del) = ask(&cell, "DELETE", path, "").await;
    assert_eq!(
        (st, &del["deleting"]),
        (202, &serde_json::Value::Bool(true))
    );
    let state_key = crate::native_queue::keys::state(&seg.identity);
    let mut drained = false;
    for _ in 0..100 {
        if engine.db.get(&state_key).await.unwrap().is_none() {
            drained = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(drained, "QueueDeletion::drain should remove StateRow");

    let ((put_st, put_code, _), put_body) = ask(&cell, "PUT", path, "").await;
    assert_eq!(
        (put_st, put_code.as_deref()),
        (409, Some("queue_deleting")),
        "PUT during post-drain deletion window must be refused, got {put_body}"
    );
    let ((get_st, _, _), get_body) = ask(&cell, "GET", path, "").await;
    assert_eq!(
        (get_st, &get_body["deleting"]),
        (200, &serde_json::Value::Bool(true)),
        "GET during post-drain deletion window must report deleting: true, got {get_body}"
    );
    let ((send_st, send_code, _), _) = ask(
        &cell,
        "POST",
        "/v1/queues/fenced-del/messages",
        r#"{"body":2}"#,
    )
    .await;
    assert_eq!(
        (send_st, send_code.as_deref()),
        (409, Some("queue_deleting"))
    );

    drop(release);
    let mut gone = false;
    for _ in 0..100 {
        if ask(&cell, "GET", path, "").await.0.0 == 404 {
            gone = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(gone, "tombstone must complete after release");
    let ((recreate_st, _, _), _) = ask(&cell, "PUT", path, "").await;
    assert_eq!(recreate_st, 201);
    let desc2 = cell.state.registry.get(&sref).await.unwrap().unwrap();
    assert_ne!(desc2.stream_epoch, desc1.stream_epoch, "new incarnation");
    engine_shutdown(&cell.state).await;
}

/// Regression test for ASTRA-6: two concurrent `PATCH /v1/queues/{name}`
/// requests updating disjoint mutable fields must both persist (no read-modify-
/// write lost update), and patching `backoff.maxMs` below `Default.initialMs`
/// (1000 ms) must validate against stored `initialMs` (100 ms), not `Default`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn concurrent_disjoint_patches_preserve_both_fields() {
    let cell = jobs(
        r#"{"group":{"backoff":{"initialMs":100,"maxMs":800,"multiplier":2}}}"#,
        0,
    )
    .await;
    let p1 = ask(
        &cell,
        "PATCH",
        "/v1/queues/jobs",
        r#"{"maxQueuedMessages":42}"#,
    );
    let p2 = ask(
        &cell,
        "PATCH",
        "/v1/queues/jobs",
        r#"{"group":{"leaseMs":45000}}"#,
    );
    let ((a1, b1), (a2, b2)) = futures_util::future::join(p1, p2).await;
    assert_eq!(a1.0, 200, "patch 1: {b1}");
    assert_eq!(a2.0, 200, "patch 2: {b2}");

    let stats = served(&cell, "GET", "/v1/queues/jobs", "").await;
    assert_eq!(
        (
            stats["config"]["maxQueuedMessages"].as_u64(),
            stats["config"]["group"]["leaseMs"].as_i64(),
        ),
        (Some(42), Some(45_000)),
        "both concurrent PATCH fields must survive: {stats}"
    );
    let ((st, _, _), body) = ask(
        &cell,
        "PATCH",
        "/v1/queues/jobs",
        r#"{"group":{"backoff":{"maxMs":500}}}"#,
    )
    .await;
    assert_eq!(
        (st, body["config"]["group"]["backoff"]["maxMs"].as_i64()),
        (200, Some(500)),
        "patch must validate against stored initialMs (100), not default (1000): {body}"
    );
    let ((bad_st, bad_code, _), bad_body) = ask(
        &cell,
        "PATCH",
        "/v1/queues/jobs",
        r#"{"group":{"backoff":{"maxMs":50}}}"#,
    )
    .await;
    assert_eq!(
        (bad_st, bad_code.as_deref()),
        (400, Some("invalid_config")),
        "maxMs < stored initialMs (100) must be rejected: {bad_body}"
    );
    engine_shutdown(&cell.state).await;
}

/// Regression test for CARBON-4: if `QueueService::delete` seals `StreamDesc`
/// and then `BeginDelete` is refused (`503 shard_busy`), the `ResumeCleanup`
/// drop guard must still queue `QueueDeletion` so the queue is drained and
/// tombstoned automatically without requiring a follow-up `GET`/`DELETE`/`PUT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn delete_schedules_cleanup_even_when_begin_delete_hits_busy() {
    let mut spec = CellSpec::queues(1);
    spec.shard.queue_reqs = 2;
    let cell = open_cell(spec).await;
    served(&cell, "PUT", "/v1/queues/busy-del", "").await;
    served(
        &cell,
        "POST",
        "/v1/queues/busy-del/messages",
        r#"{"body":1}"#,
    )
    .await;
    let sref = crate::tenant::ProjectId::new(&super::fixture_cell::project(0))
        .unwrap()
        .stream_ref("busy-del");
    let desc = cell.state.registry.get(&sref).await.unwrap().unwrap();
    let seg = desc.resolve_segment("");
    let engine = cell
        .state
        .shards
        .resolve(&seg.shard_route, crate::shard_directory::Adoption::Internal)
        .await
        .unwrap();

    let held = engine.test_hold_commit().await;
    let fillers = (0..=2).map(|_| {
        engine.submit_native_queue(
            seg.identity,
            crate::native_queue::NqOp::Pause { paused: false },
        )
    });
    let pending = futures_util::future::join_all(fillers);
    let probe = async {
        while engine.committer_slots_free() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let ans = ask(&cell, "DELETE", "/v1/queues/busy-del", "").await;
        drop(held);
        ans
    };
    let (_, ((del_st, del_code, _), del_body)) = futures_util::future::join(pending, probe).await;
    assert_eq!(
        (del_st, del_code.as_deref()),
        (503, Some("shard_busy")),
        "DELETE on full committer must return shard_busy, got {del_body}"
    );

    // Without issuing any follow-up HTTP request, background QueueDeletion must
    // still drain and tombstone the sealed descriptor automatically.
    let mut tombstoned = false;
    for _ in 0..100 {
        if cell
            .state
            .registry
            .get(&sref)
            .await
            .unwrap()
            .is_some_and(|d| d.deleted)
        {
            tombstoned = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        tombstoned,
        "CARBON-4: sealed queue must still be tombstoned by background cleanup after BeginDelete Busy"
    );
    engine_shutdown(&cell.state).await;
}
