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

/// Build a stream where seg 3/4 (low half) stay live/resident while the high
/// half churns 23 split/merge rounds to produce 1 archive page holding
/// archived seg 5 (with `seg_id > 3`, containing one record on `high`), and
/// one record on `low` in resident seg 3/4.
async fn build_asymmetric_archived(
    state: &std::sync::Arc<crate::http::AppState>,
    addr: Addr,
    name: &str,
    low: &str,
    high: &str,
) -> StreamDesc {
    const MID: u64 = 0x8000_0000_0000_0000;
    create_json_stream(addr, name).await;
    create_consumer(addr, name, "w", b"{}").await;
    let sref = state.deployment.raw_adapter_sref(name);
    assert!(crate::scaler3::execute_split(state, &sref, 0, MID).await);
    // Record in archived seg 2 (seg_id 2 < resident seg 3) for non-durable check.
    append(addr, name, high, 9).await;
    // Split seg 1 once so seg 0's successors (1 and 2) are both sealed once
    // seg 2 splits, leaving resident seg 3/4 ahead of archived high-half segs.
    assert!(crate::scaler3::execute_split(state, &sref, 1, MID / 2).await);
    append(addr, name, low, 0).await;
    for r in 0..23 {
        let desc = stored(state, name).await;
        let high_live = desc
            .segments
            .as_ref()
            .unwrap()
            .live()
            .find(|s| s.lo >= MID)
            .unwrap()
            .seg_id;
        let mid_hi = MID + (MID / 2);
        assert!(crate::scaler3::execute_split(state, &sref, high_live, mid_hi).await);
        if r == 0 {
            // Lands in seg 5 or 6 (archived, with seg_id > resident seg 3/4).
            append(addr, name, high, 1).await;
        }
        let desc = stored(state, name).await;
        let kids: Vec<u32> = desc
            .segments
            .as_ref()
            .unwrap()
            .live()
            .filter(|s| s.lo >= MID)
            .map(|s| s.seg_id)
            .collect();
        assert_eq!(kids.len(), 2);
        assert!(crate::scaler3::execute_merge(state, &sref, kids[0], kids[1]).await);
    }
    let desc = stored(state, name).await;
    assert_eq!(desc.archive_pages().len(), 1);
    desc
}

/// Drain a fresh consumer `w2` through all 3 records, consolidate all live
/// segments onto the `home` shard so no live segment remains on `other`, then
/// verify a walk while `other` has an in-flight group sees `drained_for_good == false`
/// on archived seg 2 (keeping `archive_done == 0`).
async fn verify_non_durable_archive_drain(
    state: &std::sync::Arc<crate::http::AppState>,
    addr: Addr,
    desc: &StreamDesc,
    who_base: &crate::application::consumer::frontier::Consumer,
) {
    let sref = state.deployment.raw_adapter_sref("arcw");
    // Merge seg 3 (home) + seg 4 (other), then merge that with the high live
    // segment (other) so the sole remaining live segment is on `home`.
    assert!(crate::scaler3::execute_merge(state, &sref, 3, 4).await);
    let cur = stored(state, "arcw").await;
    let mut live: Vec<(u64, u32)> = cur
        .segments
        .as_ref()
        .unwrap()
        .live()
        .map(|s| (s.lo, s.seg_id))
        .collect();
    live.sort_by_key(|&(lo, _)| lo);
    assert_eq!(live.len(), 2);
    assert!(crate::scaler3::execute_merge(state, &sref, live[0].1, live[1].1).await);

    create_consumer(addr, "arcw", "w2", b"{}").await;
    let who2 = crate::application::consumer::frontier::Consumer {
        name: "w2".into(),
        ..who_base.clone()
    };
    let pull2 = || async {
        let (st, _, raw) = preq(
            addr,
            "POST",
            "/v1/streams/arcw/consumers/w2:pull",
            &KEY,
            br#"{"max":1}"#,
        )
        .await;
        (st, serde_json::from_slice::<Value>(&raw).unwrap())
    };
    for _ in 0..3 {
        let (st, p) = pull2().await;
        assert_eq!(st, 200);
        let tok = &delivered(&p).1[0];
        let b = format!(r#"{{"acks":[{{"leaseToken":"{tok}"}}]}}"#);
        let (st, _, _) = preq(
            addr,
            "POST",
            "/v1/streams/arcw/consumers/w2:settle",
            &KEY,
            b.as_bytes(),
        )
        .await;
        assert_eq!(st, 200);
    }
    // `seg 2` lives on the `other` shard (distinct from `home`).
    let whole = state.registry.get_whole(&sref).await.unwrap().unwrap();
    let other_route = whole.segment_route_by_id(2).unwrap();
    let home_route = stored(state, "arcw").await.resolve_segment("a").shard_route;
    assert_ne!(
        state.shards.prefix_for(&other_route),
        state.shards.prefix_for(&home_route)
    );
    let engine_other = state
        .shards
        .resolve_routed(&other_route, crate::shard_directory::Adoption::Internal)
        .await
        .unwrap();
    engine_other.test_set_in_flight(true);
    let (st, nd) = pull2().await;
    assert_eq!((st, delivered(&nd).0.len()), (200, 0), "{nd}");
    assert_eq!(
        crate::application::consumer::frontier::memo()
            .known(&who2)
            .1,
        0,
        "non-durable drain of seg 2 keeps archive open"
    );
    engine_other.test_set_in_flight(false);
    let _ = desc;
}

/// Archived lineage drain: an early break on a resident segment before
/// archived segments, a leased archived segment, and a drained-but-not-durable
/// archived segment each keep `archive_done == 0`; once every archived segment
/// is durably drained, `archive_done` advances and later pulls skip the
/// archive object even if it is removed from storage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn consumer_walk_archive_drain_and_memo_skip() {
    let _l = gap_lock().lock().await;
    let store = mem();
    let rig = super::fixture_http::http_rig_build(
        store.clone(),
        super::fixture_runtime::RigRuntime::incarnation(1),
        super::fixture_http::HttpRigOptions {
            prefixes: vec!["0".into(), "1".into()],
            ..Default::default()
        },
    )
    .await;
    let (state, addr) = (rig.state.clone(), rig.addr);
    let low = (0u32..)
        .map(|n| format!("lo{n}"))
        .find(|k| StreamDesc::key_point(k) < 0x4000_0000_0000_0000)
        .unwrap();
    let high = (0u32..)
        .map(|n| format!("hi{n}"))
        .find(|k| {
            let p = StreamDesc::key_point(k);
            (0x8000_0000_0000_0000..0xC000_0000_0000_0000).contains(&p)
        })
        .unwrap();
    let desc = build_asymmetric_archived(&state, addr, "arcw", &low, &high).await;
    let sref = state.deployment.raw_adapter_sref("arcw");
    let who = crate::application::consumer::frontier::Consumer {
        registry: state.registry.instance(),
        epoch: desc.epoch(),
        generation: 1,
        name: "w".into(),
    };
    let done = || crate::application::consumer::frontier::memo().known(&who).1;

    // Drain seg 2 first so Pull 1 enters seg 3 (resident) with archive_open == false.
    let (st, p0) = pull(addr, "arcw", &js(r#"{"max":1}"#)).await;
    assert_eq!((st, delivered(&p0).0), (200, vec![(high.clone(), 9)]));
    assert_eq!(ack(addr, "arcw", &delivered(&p0).1).await, 1);

    // 1. Resident seg 3 delivers (walked.is_some() while archive_open == false):
    // archive_done must stay 0 so archived seg 5/6 is not skipped.
    let (st, p1) = pull(addr, "arcw", &js(r#"{"max":1}"#)).await;
    assert_eq!((st, delivered(&p1).0), (200, vec![(low.clone(), 0)]));
    assert_eq!(
        done(),
        0,
        "early resident delivery must not mark archive done"
    );
    assert_eq!(ack(addr, "arcw", &delivered(&p1).1).await, 1);

    // 2. Archived seg 5/6 delivers (high, 1); leave it leased so the next pull
    // sees archived seg 5/6 idle/undrained (archive_open |= archived(seg)).
    let (st, p2) = pull(addr, "arcw", &js(r#"{"max":1}"#)).await;
    assert_eq!((st, delivered(&p2).0), (200, vec![(high.clone(), 1)]));
    let (st, idle) = pull(addr, "arcw", &js(r#"{"max":1}"#)).await;
    assert_eq!((st, delivered(&idle).0.len()), (200, 0));
    assert_eq!(done(), 0, "leased archived segment keeps archive open");
    assert_eq!(ack(addr, "arcw", &delivered(&p2).1).await, 1);

    // 3. Durable drain completes the archive; non-durable drain via `w2` keeps it open.
    let (st, fin) = pull(addr, "arcw", &js(r#"{"max":1}"#)).await;
    assert_eq!((st, delivered(&fin).0.len()), (200, 0));
    assert_eq!(done(), 1, "durable drain marks archive done");
    verify_non_durable_archive_drain(&state, addr, &desc, &who).await;

    // 4. Delete the archive page from storage and verify `w` skips loading it.
    use futures_util::TryStreamExt;
    use object_store::{ObjectStore, ObjectStoreExt};
    let listed: Vec<_> = store.list(None).try_collect().await.unwrap();
    let page_obj = listed
        .into_iter()
        .find(|m| m.location.as_ref().contains("lineage"))
        .unwrap();
    store.delete(&page_obj.location).await.unwrap();
    state.registry.invalidate(&sref);
    let (st, after_del) = pull(addr, "arcw", &js(r#"{"max":1}"#)).await;
    assert_eq!((st, delivered(&after_del).0.len()), (200, 0));
    rig.shutdown().await;
}

/// Walk accounting and fast paths: idle pulls report exact backlog, a poison
/// settle immediately re-walks to deliver the unblocked record on the same
/// key, and both `sealed_empty` and `known` drained foreign segments are
/// skipped without contacting an unreachable owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn consumer_walk_backlog_poison_rewalk_and_skips() {
    let _l = gap_lock().lock().await;
    let pair = pair().await;
    let (a, b) = (pair.a.addr, pair.b.addr);
    create_json_stream(a, "walkcov").await;
    ring(&pair, "walkcov");
    create_consumer(a, "walkcov", "w", br#"{"maxAttempts":1}"#).await;

    // 1. Two records on key "p": pull record 0, verify idle pull reports
    // backlog == 2 (kills `backlog +=` -> `*=` and deleting `backlog`).
    append(a, "walkcov", "p", 0).await;
    append(a, "walkcov", "p", 1).await;
    let (st, p0) = pull(a, "walkcov", &js(r#"{"max":1,"visibilityMs":1000}"#)).await;
    assert_eq!((st, delivered(&p0).0), (200, vec![("p".to_string(), 0)]));
    let (st, idle) = pull(a, "walkcov", &js(r#"{"max":1}"#)).await;
    assert_eq!((st, idle["backlog"].as_i64()), (200, Some(2)), "{idle}");

    // 2. After lease expiry, next pull settles poisoned record 0 (settled_poison == 1)
    // and immediately re-walks to deliver record 1 in the SAME pull.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let (st, p1) = pull(a, "walkcov", &js(r#"{"max":1}"#)).await;
    assert_eq!(
        (st, delivered(&p1).0),
        (200, vec![("p".to_string(), 1)]),
        "poison settle must re-walk immediately: {p1}"
    );
    assert_eq!(ack(a, "walkcov", &delivered(&p1).1).await, 1);

    // 3. Split seg 0 -> seg 1 (inst-a) + seg 2 (inst-b); append to seg 2;
    // split seg 2 -> seg 3 (inst-b, empty) + seg 4 (inst-a); drain seg 2
    // (now `known` on inst-a); merge seg 1 + seg 3 -> seg 5 on inst-a so
    // inst-b owns only `known` seg 2 and `sealed_empty` seg 3.
    let child = split_key_away(&pair, "walkcov", "kh").await;
    append(b, "walkcov", "kh", 10).await;
    let sref = pair.a.state.deployment.raw_adapter_sref("walkcov");
    let mid = StreamDesc::key_point("kh") + 1;
    assert!(crate::scaler3::execute_split(&pair.b.state, &sref, child.seg_id, mid).await);
    let (st, got) = pull(a, "walkcov", &js(r#"{"max":2}"#)).await;
    assert_eq!((st, delivered(&got).0), (200, vec![("kh".to_string(), 10)]));
    assert_eq!(ack(a, "walkcov", &delivered(&got).1).await, 1);
    let (st, _) = pull(a, "walkcov", &js(r#"{"max":2}"#)).await;
    assert_eq!(st, 200);
    assert!(crate::scaler3::execute_merge(&pair.a.state, &sref, 1, 3).await);

    // Point inst-b to a dead port: pulling must skip both known seg 2 and
    // sealed_empty seg 3 without contacting inst-b.
    pair.a.state.peer.set_peer("inst-b", "http://127.0.0.1:1");
    let (st, skipped) = pull(a, "walkcov", &js(r#"{"max":2}"#)).await;
    assert_eq!((st, delivered(&skipped).0.len()), (200, 0), "{skipped}");
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

/// Foreign `POST /v1/internal/segment-ready` returns JSON on owner and 409 +
/// `Streams-Replay-To` on non-owner; `shown` respects wait timeout and wakes
/// with an incremented digest when an in-flight lease expires.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn pull_wait_shown_endpoint_and_lease_expiry() {
    use crate::application::consumer_remote::{ReadyReply, ReadyRequest};
    use crate::application::read_remote::InternalTarget;

    let _l = gap_lock().lock().await;
    let pair = pair().await;
    let (a, b) = (pair.a.addr, pair.b.addr);
    split_stream(&pair, "pw", async {}).await;
    let desc = stored(&pair.a.state, "pw").await;
    let child = desc.resolve_segment("kh");
    let svc_b = pair.b.state.consumer_service();

    let target = InternalTarget::of(&desc, child.seg_id).unwrap();
    let req_body = serde_json::to_vec(&ReadyRequest {
        consumer: "w".into(),
        generation: 1,
        wait_ms: 0,
        seen: None,
    })
    .unwrap();
    let owned = target.headers();
    let mut hdrs: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
    hdrs.push(("authorization", "Bearer dst-internal-token"));
    hdrs.push(("content-type", "application/json"));
    let (st, _, raw) =
        super::fixture_requests::hreq(b, "POST", "/v1/internal/segment-ready/pw", &hdrs, &req_body)
            .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
    let init: ReadyReply = serde_json::from_slice(&raw).unwrap();

    let (st, rh, _) =
        super::fixture_requests::hreq(a, "POST", "/v1/internal/segment-ready/pw", &hdrs, &req_body)
            .await;
    assert_eq!(st, 409);
    assert_eq!(
        rh.get("streams-replay-to").map(String::as_str),
        Some("inst-b")
    );

    let t0 = Instant::now();
    let waited = svc_b
        .ready_here(
            &desc,
            child.seg_id,
            ReadyRequest {
                consumer: "w".into(),
                generation: 1,
                wait_ms: 250,
                seen: Some(init),
            },
        )
        .await
        .unwrap();
    assert!(
        t0.elapsed() >= Duration::from_millis(200),
        "{:?}",
        t0.elapsed()
    );
    assert_eq!(waited.digest, init.digest);

    append(b, "pw", "kh", 1).await;
    let (st, p) = pull(a, "pw", &js(r#"{"max":1,"visibilityMs":250}"#)).await;
    assert_eq!((st, delivered(&p).0.len()), (200, 1));
    let leased = svc_b
        .ready_here(
            &desc,
            child.seg_id,
            ReadyRequest {
                consumer: "w".into(),
                generation: 1,
                wait_ms: 0,
                seen: None,
            },
        )
        .await
        .unwrap();
    let t1 = Instant::now();
    let expired = svc_b
        .ready_here(
            &desc,
            child.seg_id,
            ReadyRequest {
                consumer: "w".into(),
                generation: 1,
                wait_ms: 5000,
                seen: Some(leased),
            },
        )
        .await
        .unwrap();
    assert!(t1.elapsed() < Duration::from_secs(2));
    assert_eq!(expired.digest, leased.digest.wrapping_add(1));

    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

/// `Waits::ready` queries foreign owners, `PullPark::wait` returns false at a
/// passed deadline and pauses before returning true when a peer is down, and
/// `LineageWatch::of` returns None when a segment's shard fails without naming
/// another owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn pull_wait_ready_pause_and_lineage_watch_error() {
    use crate::application::consumer::frontier::Segment;
    use crate::application::consumer::{LineageWatch, PullInput, Waiting, Waits};

    let _l = gap_lock().lock().await;
    let pair = pair().await;
    split_stream(&pair, "pw2", async {}).await;
    let desc = stored(&pair.a.state, "pw2").await;
    let child = desc.resolve_segment("kh");
    let seg = Segment {
        seg_id: child.seg_id,
        identity: child.identity,
        route: child.shard_route,
        lo: 0,
        hi: u64::MAX,
        sealed_end: None,
    };
    let svc_a = pair.a.state.consumer_service();
    let waiting = [Waiting {
        segment: seg,
        owner: Some("inst-b".into()),
    }];
    let waits = Waits {
        desc: &desc,
        consumer: "w",
        generation: 1,
        segments: &waiting,
    };
    assert!(
        waits
            .ready(&svc_a, &waiting[0], None, Duration::from_millis(100))
            .await
            .is_some()
    );
    let park = PullInput::default().park;
    assert!(!park.wait(&svc_a, &waits, tokio::time::Instant::now()).await);
    pair.a.state.peer.set_peer("inst-b", "http://127.0.0.1:1");
    let tp = Instant::now();
    let paused = park
        .wait(
            &svc_a,
            &waits,
            tokio::time::Instant::now() + Duration::from_millis(300),
        )
        .await;
    assert!(paused, "pause must return true to walk again");
    assert!(
        tp.elapsed() >= Duration::from_millis(40),
        "{:?}",
        tp.elapsed()
    );

    let root_route = desc.segment_route_by_id(0).unwrap();
    let root_engine = pair
        .a
        .state
        .shards
        .resolve_routed(&root_route, crate::shard_directory::Adoption::Internal)
        .await
        .unwrap();
    root_engine.begin_close();
    assert!(LineageWatch::of(&svc_a, &desc).await.is_none());

    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

/// Merge–resplit diamond (Astra #2): segment A (low half) holds an active
/// lease, B (high half) is drained, M (merged A+B) holds an undelivered
/// record for high key `kh`, and M re-splits into L (low) + H (high) where H
/// holds a newer record for `kh`. While A blocks M, M's range MUST propagate
/// into the frontier so H cannot deliver `kh`'s newer record before M does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_blocked_merged_segment_holds_back_its_re_split_high_child_until_drained() {
    let (state, addr) = http_rig(mem()).await;
    let name = "diamond";
    create_json_stream(addr, name).await;
    create_consumer(addr, name, "w", br#"{"maxBatchRecords":2}"#).await;
    let low = low_key();
    let sref = state.deployment.raw_adapter_sref(name);
    let at = StreamDesc::key_point("kh");
    // 0 -> A(1, low) + B(2, high)
    assert!(crate::scaler3::execute_split(&state, &sref, 0, at).await);
    append(addr, name, &low, 1).await;
    let (status, first) = pull(addr, name, &js(r#"{"max":1}"#)).await;
    assert_eq!(status, 200, "{first}");
    let (recs, tokens_a) = delivered(&first);
    assert_eq!(recs, vec![(low.clone(), 1)]);
    // Merge A(1) + B(2) -> M(3, full range), append kh=10 to M
    assert!(crate::scaler3::execute_merge(&state, &sref, 1, 2).await);
    append(addr, name, "kh", 10).await;
    // Re-split M(3) -> L(4, low) + H(5, high), append kh=20 to H
    assert!(crate::scaler3::execute_split(&state, &sref, 3, at).await);
    append(addr, name, "kh", 20).await;

    // While A holds its lease, M is blocked by A and must block H too.
    let (status, blocked) = pull(addr, name, &js(r#"{"max":2}"#)).await;
    assert_eq!(status, 200, "{blocked}");
    let (early, _) = delivered(&blocked);
    assert!(
        early.is_empty(),
        "H must not deliver kh=20 while M(kh=10) is blocked behind A: got {early:?}"
    );

    // Settling A drains A, then M delivers kh=10 strictly before H delivers kh=20.
    assert_eq!(ack(addr, name, &tokens_a).await, 1);
    let rest = drain(addr, name).await;
    assert_eq!(
        rest,
        vec![("kh".to_string(), 10), ("kh".to_string(), 20)],
        "per-key order across merge + re-split"
    );
    engine_shutdown(&state).await;
}

/// `live:wait` group on an archived stream (Astra #6):
/// 1. When every resident segment is loaded and drained while an archived
///    segment still holds undelivered records, `live:wait` must still walk and
///    deliver them instead of treating the group as drained.
/// 2. When a local archived segment holds an in-flight lease blocking a later
///    archived segment, settling that archived segment must wake `live:wait`
///    immediately and deliver the unblocked archived record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn live_wait_group_delivers_archived_backlog_and_wakes_on_local_archived_settle() {
    let _l = gap_lock().lock().await;
    let rig = super::fixture_http::http_rig_build(
        mem(),
        super::fixture_runtime::RigRuntime::incarnation(1),
        super::fixture_http::HttpRigOptions {
            prefixes: vec!["0".into(), "1".into()],
            ..Default::default()
        },
    )
    .await;
    let (state, addr) = (rig.state.clone(), rig.addr);
    let low = (0u32..)
        .map(|n| format!("lo{n}"))
        .find(|k| StreamDesc::key_point(k) < 0x4000_0000_0000_0000)
        .unwrap();
    let high = (0u32..)
        .map(|n| format!("hi{n}"))
        .find(|k| {
            let p = StreamDesc::key_point(k);
            (0x8000_0000_0000_0000..0xC000_0000_0000_0000).contains(&p)
        })
        .unwrap();
    let desc = build_asymmetric_archived(&state, addr, "arclw", &low, &high).await;

    // Drain archived seg 2 and resident seg 3 for `w`, then confirm `LineageWatch`
    // keeps `drained == false` and reserves full coverage while archive pages
    // remain open, and `live:wait` delivers archived seg 5/6's (high, 1).
    let (st, p0) = pull(addr, "arclw", &js(r#"{"max":1}"#)).await;
    assert_eq!((st, delivered(&p0).0), (200, vec![(high.clone(), 9)]));
    assert_eq!(ack(addr, "arclw", &delivered(&p0).1).await, 1);
    let (st, p1) = pull(addr, "arclw", &js(r#"{"max":1}"#)).await;
    assert_eq!((st, delivered(&p1).0), (200, vec![(low.clone(), 0)]));
    assert_eq!(ack(addr, "arclw", &delivered(&p1).1).await, 1);

    let svc = state.consumer_service();
    let watch = crate::application::consumer::LineageWatch::of(&svc, &desc)
        .await
        .unwrap();
    assert!(!watch.drained("w"), "open archive must not appear drained");
    let whole = crate::application::consumer::PULL_COVERAGE_BYTES as u64;
    assert_eq!(watch.coverage("w", whole), whole);

    let project = state.deployment.deployment_tenant().as_str().to_string();
    let path = format!("/v1/containers/{project}/live:wait");
    let group_w = format!(r#"{{"id":"g","kind":"group","stream":"arclw","key":"{PRISMA_KEY}","group":"w"}}"#);
    let body = format!(r#"{{"waitMs":800,"subs":[{group_w}]}}"#);
    let (st, _, raw) = preq(addr, "POST", &path, &[], body.as_bytes()).await;
    assert_eq!(st, 200);
    let ans: Value = serde_json::from_slice(&raw).unwrap();
    let msgs = ans["results"][0]["messages"].as_array().cloned().unwrap_or_default();
    assert_eq!(msgs.len(), 1, "live:wait must deliver archived backlog: {ans}");
    assert_eq!((&msgs[0]["routingKey"], &msgs[0]["value"]["n"]), (&js(&format!(r#""{high}""#)), &js("1")));

    // Part 2: `w3` leases archived seg 2 (holding back archived seg 5/6) and
    // drains resident seg 3. Settling seg 2 must wake `live:wait` promptly.
    create_consumer(addr, "arclw", "w3", b"{}").await;
    let pull3 = || preq(addr, "POST", "/v1/streams/arclw/consumers/w3:pull", &KEY, br#"{"max":1}"#);
    let (st, _, r0) = pull3().await;
    assert_eq!(st, 200);
    let tok_seg2 = delivered(&serde_json::from_slice::<Value>(&r0).unwrap()).1[0].clone();
    let (st, _, r1) = pull3().await;
    assert_eq!(st, 200);
    let tok_seg3 = delivered(&serde_json::from_slice::<Value>(&r1).unwrap()).1[0].clone();
    let b3 = format!(r#"{{"acks":[{{"leaseToken":"{tok_seg3}"}}]}}"#);
    let (st, _, _) = preq(addr, "POST", "/v1/streams/arclw/consumers/w3:settle", &KEY, b3.as_bytes()).await;
    assert_eq!(st, 200);

    let group_w3 = format!(r#"{{"id":"g","kind":"group","stream":"arclw","key":"{PRISMA_KEY}","group":"w3"}}"#);
    let body3 = format!(r#"{{"waitMs":5000,"subs":[{group_w3}]}}"#);
    let started = Instant::now();
    let waiting = preq(addr, "POST", &path, &[], body3.as_bytes());
    let settling = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let b2 = format!(r#"{{"acks":[{{"leaseToken":"{tok_seg2}"}}]}}"#);
        let (st, _, _) = preq(addr, "POST", "/v1/streams/arclw/consumers/w3:settle", &KEY, b2.as_bytes()).await;
        assert_eq!(st, 200);
    };
    let ((st, _, raw3), ()) = futures_util::future::join(waiting, settling).await;
    let took = started.elapsed();
    let ans3: Value = serde_json::from_slice(&raw3).unwrap();
    assert_eq!(st, 200, "{ans3}");
    let msgs3 = ans3["results"][0]["messages"].as_array().cloned().unwrap_or_default();
    assert_eq!(msgs3.len(), 1, "settling local archived seg 2 must wake live:wait: {ans3}");
    assert_eq!((&msgs3[0]["routingKey"], &msgs3[0]["value"]["n"]), (&js(&format!(r#""{high}""#)), &js("1")));
    assert!(took < Duration::from_secs(3), "expected prompt wake on local archived settle, took {took:?}");
    engine_shutdown(&state).await;
}

/// Remote `segment-receive` coverage accounting (Astra #12): an empty walk on a
/// foreign segment must carry its read coverage back to the home request so
/// `pay_coverage` debits the home project's read-byte bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_remote_empty_pull_walk_debits_the_home_project_read_coverage() {
    use crate::application::consumer::{ConsumerAccess, PullInput};
    let _l = gap_lock().lock().await;
    let pair = pair().await;
    split_stream(&pair, "remcov", async {}).await;
    let body = format!(r#"{{"n":1,"p":"{}"}}"#, "x".repeat(4096));
    for _ in 0..2 {
        post_record(pair.b.addr, "remcov", Some("kh"), body.as_bytes()).await;
    }
    let (st, first) = pull(pair.a.addr, "remcov", &js(r#"{"max":1}"#)).await;
    assert_eq!((st, delivered(&first).0.len()), (200, 1));

    let pid = crate::tenant::ProjectId::new("proj-cov".into()).unwrap();
    let quotas = crate::project_policy::ProjectQuotas { read_bytes_per_sec: 512, ..Default::default() };
    let principal = crate::auth::RequestPrincipal {
        project_id: pid.clone(),
        quotas: quotas.clone(),
        kind: crate::project_policy::ContainerKind::Streams,
        credential_id: std::sync::Arc::from("cred"),
        ownership_version: 1,
        grant_version: 1,
        scopes: crate::tenant::ScopeSet::EMPTY,
        grant: crate::tenant::StreamGrant::All,
        expires_at: i64::MAX,
    };
    let sref = pair.a.state.deployment.raw_adapter_sref("remcov");
    let svc = pair.a.state.consumer_service();
    drop(pair.a.state.quotas.admit(&pid, &quotas, crate::shard::now_ms()).unwrap());
    let share = pair.a.state.quotas.park_share(&pid, &quotas).unwrap();
    pair.a.state.admission.enter(true).serve(false, async {
        assert!(crate::admission::park::bind_principal(&pair.a.state.quotas, Some(&principal)));
        let ctx = svc.authorize(&sref, "w".into(), PRISMA_KEY, &ConsumerAccess::Deployment, crate::tenant::Scope::ConsumersPull).await.unwrap();
        let out = crate::application::consumer::pull(
            svc.active(ctx).await.unwrap(),
            PullInput { max: Some(1), wait_ms: Some(0), visibility_ms: None, park: Default::default() },
        ).await.unwrap();
        assert!(out.messages.is_empty());
        axum::response::Response::new(axum::body::Body::empty())
    }).await;
    assert!(share.read_debt(crate::shard::now_ms()).is_some(), "empty remote walk must debit home project read coverage");
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}
