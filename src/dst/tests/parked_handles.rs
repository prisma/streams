//! A parked wait holds no stream handle (Wave 2, W2.1). A read long-poll, a
//! fork's, a multiplexed wait's tails and groups and a consumer pull wait on
//! their streams' waiters (`shard::waiters`), so an idle stream's handle can
//! be evicted while clients wait on it, and the next append, which loads the
//! stream again, and a close of its engine still wake them.

use super::fixture_http::{engine_shutdown, http_rig};
use super::fixture_requests::{PRISMA_KEY, preq};
use super::fixture_storage::mem;
use crate::shard::ShardEngine;
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

type State = Arc<crate::http::AppState>;

const KEY: (&str, &str) = ("prisma-encryption-key", PRISMA_KEY);
const RAW: [(&str, &str); 2] = [
    ("content-type", "application/json"),
    ("stream-encryption-key", PRISMA_KEY),
];

async fn create(addr: SocketAddr, name: &str) {
    let doc = br#"{"format":{"kind":"json"}}"#;
    let (st, _, b) = preq(addr, "PUT", &format!("/v1/streams/{name}"), &[KEY], doc).await;
    assert_eq!(st, 201, "create {name}: {}", String::from_utf8_lossy(&b));
}

async fn append(addr: SocketAddr, name: &str, record: &str) {
    let path = format!("/v1/streams/{name}/records");
    let (st, _, b) = preq(addr, "POST", &path, &[KEY], record.as_bytes()).await;
    assert_eq!(st, 200, "append {name}: {}", String::from_utf8_lossy(&b));
}

/// The engine that serves `name` and the stream's identity there.
async fn placed(state: &State, name: &str) -> (Arc<ShardEngine>, [u8; 16]) {
    let sref = state.deployment.raw_adapter_sref(name);
    let desc = state.registry.get(&sref).await.unwrap().unwrap();
    let segment = desc.resolve_segment("");
    let prefix = state.shards.prefix_for(&segment.shard_route);
    let engine = state.shards.open(&prefix).expect("the stream's engine");
    (engine, segment.identity)
}

/// Once `waits` requests are parked, evict every handle nothing holds until
/// none of `names` is resident, for 5 s at most: how many of them still are.
async fn left_resident(state: &State, waits: i64, names: &[String]) -> usize {
    let deadline = Instant::now() + Duration::from_secs(10);
    while state.admission.parked() < waits {
        assert!(Instant::now() < deadline, "the waits never parked");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut streams = Vec::new();
    for name in names {
        streams.push(placed(state, name).await);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        for engine in state.shards.engines() {
            engine.evict_idle_handles(Duration::from_millis(1), 0);
        }
        let resident =
            |(engine, hash): &&(Arc<ShardEngine>, _)| engine.resident_handle(hash).is_some();
        let left = streams.iter().filter(resident).count();
        if left == 0 || Instant::now() > deadline {
            return left;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// POST a multiplexed wait of 20 s on `subs`: its entries and how long it
/// took.
async fn live_wait(state: &State, addr: SocketAddr, subs: &[Value]) -> (Vec<Value>, Duration) {
    let started = Instant::now();
    let project = state.deployment.deployment_tenant().as_str().to_string();
    let path = format!("/v1/containers/{project}/live:wait");
    let body = json!({"waitMs": 20_000, "subs": subs}).to_string();
    let (st, _, b) = preq(addr, "POST", &path, &[], body.as_bytes()).await;
    let mut answer: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(st, 200, "{answer}");
    let Value::Array(entries) = answer["results"].take() else {
        panic!("no results: {answer}");
    };
    (entries, started.elapsed())
}

fn tail(stream: &str, cursor: &str) -> Value {
    json!({"id": stream, "kind": "tail", "stream": stream, "key": PRISMA_KEY, "cursor": cursor})
}

/// `names`' tails, each at the cursor a wait from `now` pinned.
async fn pinned(state: &State, addr: SocketAddr, names: &[String]) -> Vec<Value> {
    let now: Vec<Value> = names.iter().map(|n| tail(n, "now")).collect();
    let (entries, _) = live_wait(state, addr, &now).await;
    let at = |(name, entry): (&String, &Value)| tail(name, entry["cursor"].as_str().unwrap());
    names.iter().zip(&entries).map(at).collect()
}

/// How soon a woken wait answers, well inside the 20 s it could wait.
const WOKEN: Duration = Duration::from_secs(12);

/// **A multiplexed wait on 256 streams holds none of their handles**, and an
/// append to one of them, evicted, answers exactly its tail with its record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_live_wait_on_256_streams_holds_no_handle_and_an_append_wakes_its_tail() {
    let (state, addr) = http_rig(mem()).await;
    let names: Vec<String> = (0..256).map(|n| format!("lw-{n}")).collect();
    for name in &names {
        create(addr, name).await;
    }
    let subs = pinned(&state, addr, &names).await;
    let waiting = live_wait(&state, addr, &subs);
    let evicting = async {
        let left = left_resident(&state, 1, &names).await;
        append(addr, "lw-77", r#"{"n":7}"#).await;
        left
    };
    let ((entries, took), left) = futures_util::future::join(waiting, evicting).await;
    assert_eq!(left, 0, "handles a parked live:wait holds");
    let answered: Vec<_> = entries.iter().map(|e| (&e["id"], &e["records"])).collect();
    assert_eq!(answered, [(&json!("lw-77"), &json!([{"n": 7}]))]);
    assert!(took < WOKEN, "woken after {took:?}");
    engine_shutdown(&state).await;
}

/// **A long-poll holds no handle**: a durable read, one that delivers at
/// apply, a raw one and a raw fork's each park, their streams are evicted,
/// and an append to each answers its own with its record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_long_poll_holds_no_handle_and_an_append_wakes_it() {
    let (state, addr) = http_rig(mem()).await;
    let names = ["lp-durable", "lp-applied", "lp-raw", "lp-fork"].map(String::from);
    for name in names.iter().take(3).map(String::as_str).chain(["lp-src"]) {
        create(addr, name).await;
    }
    let fork = [RAW[0], RAW[1], ("stream-forked-from", "/v1/stream/lp-src")];
    let (st, _, b) = preq(addr, "PUT", "/v1/stream/lp-fork", &fork, b"").await;
    assert_eq!(st, 201, "the fork: {}", String::from_utf8_lossy(&b));
    let polls = [
        "/v1/streams/lp-durable/records:long-poll?cursor=now&waitMs=20000",
        "/v1/streams/lp-applied/records:long-poll?cursor=now&waitMs=20000&deliver=applied",
        "/v1/stream/lp-raw?offset=now&live=long-poll&timeout=20s",
        "/v1/stream/lp-fork?offset=now&live=long-poll&timeout=20s",
    ];
    let started = Instant::now();
    let poll = |(n, path): (usize, _)| {
        let headers: &[_] = if n < 2 { &[KEY] } else { &RAW };
        preq(addr, "GET", path, headers, b"")
    };
    let waiting = polls.into_iter().enumerate().map(poll);
    let evicting = async {
        let left = left_resident(&state, 4, &names).await;
        for (n, name) in names.iter().take(3).enumerate() {
            append(addr, name, &format!(r#"{{"n":{n}}}"#)).await;
        }
        let forked = preq(addr, "POST", "/v1/stream/lp-fork", &RAW, br#"[{"n":3}]"#).await;
        assert_eq!(forked.0, 204, "{}", String::from_utf8_lossy(&forked.2));
        left
    };
    let waiting = futures_util::future::join_all(waiting);
    let (answers, left) = futures_util::future::join(waiting, evicting).await;
    assert_eq!(left, 0, "handles the parked long-polls hold");
    let took = started.elapsed();
    for (n, (st, _, body)) in answers.iter().enumerate() {
        let body: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
        assert_eq!((*st, &body), (200, &json!([{"n": n}])), "{}", polls[n]);
    }
    assert!(took < WOKEN, "woken after {took:?}");
    engine_shutdown(&state).await;
}

async fn consumer(addr: SocketAddr, name: &str) {
    create(addr, name).await;
    let path = format!("/v1/streams/{name}/consumers/g");
    assert_eq!(preq(addr, "PUT", &path, &[KEY], b"{}").await.0, 201);
}

/// Commands this runtime's shard engines queued for their committers: every
/// walk of a pull or a group is one receive.
fn commits(state: &State) -> u64 {
    let engines = state.shards.engines();
    engines.iter().map(|engine| engine.appends_enqueued()).sum()
}

/// **A waiting pull and a waiting group hold no handle**: their streams are
/// evicted, which walks neither again, and an append to each is leased.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_waiting_pull_and_a_waiting_group_hold_no_handle_and_an_append_is_leased() {
    let (state, addr) = http_rig(mem()).await;
    let names = ["pw-pull", "pw-group"].map(String::from);
    for name in &names {
        consumer(addr, name).await;
    }
    let pull = br#"{"waitMs":20000}"#;
    let pulling = preq(
        addr,
        "POST",
        "/v1/streams/pw-pull/consumers/g:pull",
        &[KEY],
        pull,
    );
    let group = [
        json!({"id": "g", "kind": "group", "stream": "pw-group", "key": PRISMA_KEY, "group": "g"}),
    ];
    let waiting = live_wait(&state, addr, &group);
    let evicting = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let walked = commits(&state);
        let left = left_resident(&state, 2, &names).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let walked = commits(&state) - walked;
        for name in &names {
            append(addr, name, r#"{"n":1}"#).await;
        }
        (left, walked)
    };
    let started = Instant::now();
    let (pulled, waited, evicted) = futures_util::future::join3(pulling, waiting, evicting).await;
    assert_eq!(
        evicted,
        (0, 0),
        "(handles the waits hold, walks an eviction took)"
    );
    let pulled: Value = serde_json::from_slice(&pulled.2).unwrap();
    for answer in [&pulled, &waited.0[0]] {
        let messages = answer["messages"].as_array().unwrap();
        let values: Vec<_> = messages.iter().map(|m| &m["value"]).collect();
        assert_eq!(values, [&json!({"n": 1})], "{answer}");
    }
    assert!(
        started.elapsed() < WOKEN,
        "woken after {:?}",
        started.elapsed()
    );
    engine_shutdown(&state).await;
}

/// **An engine that closes still wakes a wait whose stream it evicted.** The
/// tail answers at once with its read's own retryable refusal, as one whose
/// handle was resident does; a long-poll, which a close does not end, answers
/// its own cursor at its deadline and no error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_close_wakes_the_wait_of_an_evicted_stream() {
    let (state, addr) = http_rig(mem()).await;
    let names = ["cl-tail", "cl-poll"].map(String::from);
    for name in &names {
        create(addr, name).await;
    }
    let subs = pinned(&state, addr, &names[..1]).await;
    let waiting = live_wait(&state, addr, &subs);
    let poll = "/v1/stream/cl-poll?offset=now&live=long-poll&timeout=8s";
    let polling = preq(addr, "GET", poll, &RAW, b"");
    let closing = async {
        let left = left_resident(&state, 2, &names).await;
        let engine = placed(&state, "cl-tail").await.0;
        let closed = Instant::now();
        engine.begin_close();
        engine.begin_close();
        (left, closed)
    };
    let answered = async { (waiting.await, Instant::now()) };
    let (((entries, _), woken), polled, (left, closed)) =
        futures_util::future::join3(answered, polling, closing).await;
    assert_eq!(left, 0, "handles the parked waits hold");
    let refused = (&entries[0]["status"], &entries[0]["error"]["retryable"]);
    assert_eq!(refused, (&json!(503), &json!(true)), "{entries:?}");
    let took = woken.saturating_duration_since(closed);
    assert!(
        took < Duration::from_secs(3),
        "answered {took:?} after the close"
    );
    assert_eq!(polled.0, 204, "{}", String::from_utf8_lossy(&polled.2));
    engine_shutdown(&state).await;
}

/// A stream closing at `start` (`state.0 == start && state.1`) returns its
/// closed tail without taking read memory, even when the instance's read
/// memory budget is full and a wake past `start` would time out.
#[tokio::test(crate = "crate::test_rt")]
async fn a_close_at_start_resumes_without_taking_read_memory() {
    use crate::admission::park::{ReadReservation, park, reserve_read, try_reserve_read};
    use crate::admission::{AdmissionController, AdmissionKnobs, SubscriptionCapacity};
    use axum::response::IntoResponse;

    let ctl = AdmissionController::new(AdmissionKnobs {
        max_inflight: 0,
        per_stream_cap: 0,
        rss_shed_mb: 1,
        project_memory_pressure_bytes: 0,
        project_memory_release_pct: 75,
        subscriptions: SubscriptionCapacity {
            effective: 0,
            configured: 0,
        },
        record_ceiling_bytes: 0,
    });
    let ticket = ctl.enter(true);
    let _ = ticket
        .serve(false, async {
            reserve_read(16 * 1024).await.unwrap();
            let _parked = park();
            let full = try_reserve_read(256 * 1024);
            assert!(matches!(full, ReadReservation::Reserved(_)));
            let now = tokio::time::Instant::now();
            assert_eq!(
                crate::application::resumed_for_test((6, true, 6), 5, now, || Some(4096)).await,
                (5, false, 5),
                "records past start require read memory"
            );
            assert_eq!(
                crate::application::resumed_for_test((5, true, 5), 5, now, || Some(4096)).await,
                (5, true, 5),
                "close at start returns without taking read memory"
            );
            axum::http::StatusCode::OK.into_response()
        })
        .await;
}
