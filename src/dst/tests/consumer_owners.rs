#![cfg(test)]
//! Consumer groups across segment owners (A2 and A3,
//! `application::consumer::walk`): a consumer's record lives with its
//! stream's root route, and its home instance walks the consumer's
//! frontier and runs each segment's Receive and Settle where the segment
//! lives. Two instances over one store, as `segment_lanes`: a split's high
//! child is `inst-b`'s and the sealed parent stays `inst-a`'s, the home.

use super::fixture_failpoints::gap_lock;
use super::fixture_http::{engine_shutdown, http_rig};
use super::fixture_requests::{PRISMA_KEY, create_consumer, create_json_stream, post_record, preq};
use super::fixture_storage::mem;
use super::segment_lanes::{Pair, pair, ring, split_key_away, stored};
use crate::registry::StreamDesc;
use serde_json::Value;
use std::time::{Duration, Instant};

type Addr = std::net::SocketAddr;

const KEY: [(&str, &str); 1] = [("prisma-encryption-key", PRISMA_KEY)];

/// A routing key whose point lies below `kh`'s: it stays in the low child
/// of a split at `kh`.
fn low_key() -> String {
    let high = StreamDesc::key_point("kh");
    let found = (0u32..)
        .map(|n| format!("l{n}"))
        .find(|k| StreamDesc::key_point(k) < high);
    found.unwrap()
}

/// A JSON document a test spells as text.
fn js(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

async fn append(addr: Addr, name: &str, key: &str, n: i64) {
    let body = format!("{{\"k\":\"{key}\",\"n\":{n}}}");
    post_record(addr, name, Some(key), body.as_bytes()).await;
}

/// One pull of consumer `w` on `name` at `addr`: its status and answer.
async fn pull(addr: Addr, name: &str, body: &Value) -> (u16, Value) {
    let path = format!("/v1/streams/{name}/consumers/w:pull");
    let (status, _, answer) = preq(addr, "POST", &path, &KEY, body.to_string().as_bytes()).await;
    (
        status,
        serde_json::from_slice(&answer).unwrap_or(Value::Null),
    )
}

/// The `(routing key, n)` of each message of a pull answer, and its tokens.
fn delivered(answer: &Value) -> (Vec<(String, i64)>, Vec<String>) {
    let messages = answer["messages"].as_array().cloned().unwrap_or_default();
    let record = |m: &Value| {
        (
            m["routingKey"].as_str().unwrap().to_string(),
            m["value"]["n"].as_i64().unwrap(),
        )
    };
    let token = |m: &Value| m["leaseToken"].as_str().unwrap().to_string();
    (
        messages.iter().map(record).collect(),
        messages.iter().map(token).collect(),
    )
}

/// Ack `tokens` of consumer `w` on `name` at `addr`: how many were acked.
async fn ack(addr: Addr, name: &str, tokens: &[String]) -> i64 {
    let token = |t: &String| format!("{{\"leaseToken\":\"{t}\"}}");
    let acks: Vec<String> = tokens.iter().map(token).collect();
    let body = format!("{{\"acks\":[{}]}}", acks.join(","));
    let path = format!("/v1/streams/{name}/consumers/w:settle");
    let (status, _, answer) = preq(addr, "POST", &path, &KEY, body.as_bytes()).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&answer));
    let answer: Value = serde_json::from_slice(&answer).unwrap();
    answer["acked"].as_i64().unwrap()
}

/// Pull and ack at `addr` until a pull leases nothing: every record
/// delivered, in delivery order.
async fn drain(addr: Addr, name: &str) -> Vec<(String, i64)> {
    let mut all = Vec::new();
    for _ in 0..40 {
        let (status, answer) = pull(addr, name, &js(r#"{"max":2}"#)).await;
        assert_eq!(status, 200, "{answer}");
        let (records, tokens) = delivered(&answer);
        if records.is_empty() {
            return all;
        }
        assert_eq!(ack(addr, name, &tokens).await, tokens.len() as i64);
        all.extend(records);
    }
    panic!("the consumer never drained: {all:?}");
}

/// A stream `name` on `pair` with consumer `w`, split so that key `kh` is
/// in the high child on `inst-b`; `before` runs between the create and
/// the split.
async fn split_stream<F: Future<Output = ()>>(pair: &Pair, name: &str, before: F) {
    create_json_stream(pair.a.addr, name).await;
    ring(pair, name);
    create_consumer(pair.a.addr, name, "w", b"{}").await;
    before.await;
    split_key_away(pair, name, "kh").await;
}

/// Every record of a stream whose key range split onto two servers is
/// delivered to its consumer exactly once, each key's in order: the
/// parent's first, then each child's from its own owner, pulled and
/// settled at the home instance and through the other one.
///
/// Red before the home ran a foreign segment's Receive at its owner: the
/// child on `inst-b` was never delivered (`kh ... left: [0, 1, 2]`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_consumer_gets_every_record_of_both_children_once_in_key_order() {
    let _l = gap_lock().lock().await;
    let pair = pair().await;
    let (a, b) = (pair.a.addr, pair.b.addr);
    let low = low_key();
    let both = |n: i64, high_at: Addr| {
        let low = low.clone();
        async move {
            append(a, "work", &low, n).await;
            append(high_at, "work", "kh", n).await;
        }
    };
    let before = async {
        for n in 0..3 {
            both(n, a).await;
        }
    };
    split_stream(&pair, "work", before).await;
    for n in 3..6 {
        both(n, b).await;
    }
    // Half through the home, the rest through the other instance, which
    // sends the pull and the settle to the home.
    let (status, first) = pull(a, "work", &js(r#"{"max":4}"#)).await;
    assert_eq!(status, 200, "{first}");
    let (mut all, tokens) = delivered(&first);
    assert_eq!(all.len(), 4, "the sealed parent first: {first}");
    assert_eq!(ack(a, "work", &tokens).await, 4);
    all.extend(drain(b, "work").await);
    for key in [low.as_str(), "kh"] {
        let of_key: Vec<i64> = all
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, n)| *n)
            .collect();
        assert_eq!(
            of_key,
            [0, 1, 2, 3, 4, 5],
            "{key}, exactly once and in order: {all:?}"
        );
    }
    assert_eq!(all.len(), 12);
    assert!(
        drain(a, "work").await.is_empty(),
        "nothing is delivered twice"
    );
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

/// A sealed segment with a lease in flight holds back the segments over
/// its own key range only: the live segment of another range delivers.
///
/// Red under a walk that stops at the first undrained segment: the second
/// pull leased nothing (`left: []`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_undrained_sealed_segment_holds_back_its_own_range_only() {
    let _l = gap_lock().lock().await;
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "sib").await;
    create_consumer(addr, "sib", "w", b"{}").await;
    let sref = state.deployment.raw_adapter_sref("sib");
    let split = |seg_id: u32, at: u64| crate::scaler3::execute_split(&state, &sref, seg_id, at);
    let (low, high) = (low_key(), StreamDesc::key_point("kh"));
    assert!(split(0, high).await, "the root splits before any record");
    for n in 0..2 {
        append(addr, "sib", &low, n).await;
        append(addr, "sib", "kh", n).await;
    }
    // The low child leases its key's first record and keeps it in flight.
    let (_, first) = pull(addr, "sib", &js(r#"{"max":1}"#)).await;
    assert_eq!(delivered(&first).0, [(low.clone(), 0)]);
    // The low child splits: it is sealed, with its lease still out.
    assert!(split(1, StreamDesc::key_point(&low)).await);
    let (status, second) = pull(addr, "sib", &js(r#"{"max":5}"#)).await;
    assert_eq!(status, 200, "{second}");
    assert_eq!(
        delivered(&second).0,
        [("kh".to_string(), 0), ("kh".to_string(), 1)],
        "the high half is not behind the low half's lease"
    );
    engine_shutdown(&state).await;
}

/// A pull waiting at the home instance is woken by a commit on a segment
/// another server owns, and leases the record there: the home waits on
/// the owner's `segment-ready`, it does not walk on a timer.
///
/// Red before: the pull leased nothing by its deadline (`left: []`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_waiting_pull_is_woken_by_a_commit_on_another_server() {
    let _l = gap_lock().lock().await;
    let pair = pair().await;
    let (a, b) = (pair.a.addr, pair.b.addr);
    split_stream(&pair, "wake", async {}).await;
    let (status, idle) = pull(a, "wake", &js(r#"{"waitMs":300}"#)).await;
    assert_eq!((status, delivered(&idle).0.len()), (200, 0), "{idle}");
    let started = Instant::now();
    let long = js(r#"{"waitMs":10000}"#);
    let waiting = pull(a, "wake", &long);
    let appending = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        append(b, "wake", "kh", 7).await;
    };
    let ((status, woken), ()) = futures_util::future::join(waiting, appending).await;
    let took = started.elapsed();
    assert_eq!(status, 200, "{woken}");
    assert_eq!(delivered(&woken).0, [("kh".to_string(), 7)]);
    assert!(took >= Duration::from_millis(400), "it waited: {took:?}");
    assert!(took < Duration::from_secs(3), "woken after {took:?}");
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

/// A `live:wait` group whose stream has a segment on another server is
/// served at the home instance and woken by a commit there.
///
/// Red before: the wait answered no entry (`{"results":[]}`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_live_wait_group_is_woken_by_a_commit_on_another_server() {
    let _l = gap_lock().lock().await;
    let pair = pair().await;
    let (a, b) = (pair.a.addr, pair.b.addr);
    split_stream(&pair, "live", async {}).await;
    let project = pair
        .a
        .state
        .deployment
        .deployment_tenant()
        .as_str()
        .to_string();
    let path = format!("/v1/containers/{project}/live:wait");
    let group =
        format!(r#"{{"id":"g","kind":"group","stream":"live","key":"{PRISMA_KEY}","group":"w"}}"#);
    let body = format!(r#"{{"waitMs":10000,"subs":[{group}]}}"#);
    let started = Instant::now();
    let waiting = preq(a, "POST", &path, &[], body.as_bytes());
    let appending = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        append(b, "live", "kh", 9).await;
    };
    let ((status, _, answer), ()) = futures_util::future::join(waiting, appending).await;
    let took = started.elapsed();
    let answer: Value = serde_json::from_slice(&answer).unwrap_or(Value::Null);
    assert_eq!(status, 200, "{answer}");
    let entry = &answer["results"][0];
    assert_eq!(entry["id"], "g", "{answer}");
    let messages = entry["messages"].as_array().cloned().unwrap_or_default();
    assert_eq!(messages.len(), 1, "{answer}");
    assert_eq!(
        (&messages[0]["routingKey"], &messages[0]["value"]["n"]),
        (&js(r#""kh""#), &js("9"))
    );
    assert!(
        took >= Duration::from_millis(400) && took < Duration::from_secs(3),
        "{took:?}"
    );
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

/// A dead-letter copy reaches a dead-letter stream another server owns:
/// the poisoned record is appended there once and its lease is settled.
///
/// Red before the copy was relayed to the target's owner: the append ran
/// on the consumer's instance, failed, and the lease was retained
/// (`left: 0` dead-letter records).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_dead_letter_copy_reaches_a_stream_another_server_owns() {
    let pair = pair().await;
    let (a, b) = (pair.a.addr, pair.b.addr);
    create_json_stream(a, "src").await;
    ring(&pair, "src");
    // A dead-letter stream whose shard is the other instance's.
    let shards = &pair.a.state.shards;
    let owner = |name: &str| {
        let sref = pair.a.state.deployment.raw_adapter_sref(name);
        let route = crate::crypto::RouteHash::for_stream(&sref).0;
        pair.a
            .state
            .ownership
            .effective_owner(&shards.prefix_for(&route))
    };
    assert_eq!(owner("src").as_deref(), Some("inst-a"));
    let dlq = (0u32..)
        .map(|n| format!("dead{n}"))
        .find(|name| owner(name).as_deref() == Some("inst-b"));
    let dlq = dlq.unwrap();
    create_json_stream(b, &dlq).await;
    let config = format!(r#"{{"maxAttempts":1,"deadLetterStream":"{dlq}"}}"#);
    create_consumer(a, "src", "w", config.as_bytes()).await;
    append(a, "src", "p", 1).await;
    let (status, first) = pull(a, "src", &js(r#"{"visibilityMs":1000}"#)).await;
    assert_eq!((status, delivered(&first).0.len()), (200, 1), "{first}");
    tokio::time::sleep(Duration::from_millis(1200)).await;
    // The next pull finds it poisoned: the copy, then the settle.
    let (status, second) = pull(a, "src", &js(r#"{"waitMs":200}"#)).await;
    assert_eq!((status, delivered(&second).0.len()), (200, 0), "{second}");
    let path = format!("/v1/streams/{dlq}/records");
    let (status, _, copies) = preq(b, "GET", &path, &KEY, b"").await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&copies));
    let copies: Vec<Value> = serde_json::from_slice(&copies).unwrap();
    assert_eq!(copies.len(), 1, "one dead-letter record: {copies:?}");
    assert_eq!(copies[0]["value"], js(r#"{"k":"p","n":1}"#));
    assert_eq!(copies[0]["sourceStream"], "src");
    // The lease is settled: nothing is left to deliver, and a later pass
    // adds no second copy.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let (_, third) = pull(a, "src", &js(r#"{}"#)).await;
    assert_eq!(
        (delivered(&third).0.len(), third["backlog"].as_i64()),
        (0, Some(0)),
        "{third}"
    );
    let (_, _, copies) = preq(b, "GET", &path, &KEY, b"").await;
    let copies: Vec<Value> = serde_json::from_slice(&copies).unwrap();
    assert_eq!(copies.len(), 1);
    let _ = stored(&pair.a.state, "src").await;
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}
