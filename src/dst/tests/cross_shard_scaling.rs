#![cfg(test)]
//! End-to-end cross-shard single-stream scaling (Part A + Part B):
//! 1. Starting from a one-shard cell (`""`), a hot multi-key stream splits via
//!    the autonomous scaler controller (now ungated on a fleet ring), separates
//!    its children across bit 0, clears `Hold::HotEntity` so S4 splits `""`
//!    into `"0"` and `"1"`, and serves across two instances with exact A1
//!    producer-lane dedup + origin cursor, durable-cursor consumers, and
//!    `live:wait` tail ancestor proxying.
//! 2. On two instances over a traced store with Layout 9 checked postings and
//!    entity-scoped run locators, a historic routing-key lookup spans both
//!    servers' sealed runs to return exact matches while an absent routing key
//!    issues zero `hseg/` segment data GETs across both servers.

use super::fixture_failpoints::gap_lock;
use super::fixture_http::{HttpRig, HttpRigOptions, cold_sealer, engine_shutdown, http_rig_build};
use super::fixture_requests::{PRISMA_KEY, create_json_stream, post_record, preq};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::{mem, skey};
use super::topology_policy::{
    On, document, leaves, lines, policy_rig_on, real_split, seeded, store_topology,
};
use crate::dst::StoreOp;
use crate::dst::trace_store::{TraceEventKind, TraceStore};
use crate::registry::StreamDesc;
use crate::scaler3::controller::{Controller, Decision, PassReport};
use object_store::ObjectStore;
use serde_json::Value;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const MID: u64 = 0x8000_0000_0000_0000;
const KEY: [(&str, &str); 1] = [("prisma-encryption-key", PRISMA_KEY)];

fn find_key(prefix: &str, high: bool) -> String {
    (0u32..)
        .map(|n| format!("{prefix}-{n}"))
        .find(|k| (StreamDesc::key_point(k) >= MID) == high)
        .unwrap()
}

async fn stored_desc(state: &Arc<crate::http::AppState>, name: &str) -> StreamDesc {
    let sref = state.deployment.raw_adapter_sref(name);
    state.registry.invalidate(&sref);
    state.registry.get(&sref).await.unwrap().unwrap()
}

async fn controller_pass(state: &Arc<crate::http::AppState>, work: Decision) -> PassReport {
    let mut controller = Controller::new(state.topology_service(), state.runtime.ops.clone(), 0);
    controller.enqueue(work);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let tasks = crate::tasks::TaskSupervisor::new();
    tasks
        .spawn(
            "e2e-scaler-pass",
            crate::tasks::Policy::Critical,
            move |cancel| async move {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                tx.send(controller.pass(&cancel, deadline).await).ok();
                crate::tasks::TaskResult::Done
            },
        )
        .unwrap();
    let report = rx.await.unwrap();
    let stopped = tasks.shutdown(Duration::from_millis(500)).await;
    assert!(stopped.aborted.is_empty(), "{stopped:?}");
    report
}

async fn produce(addr: SocketAddr, name: &str, key: &str, seq: &str, body: &[u8]) -> (u16, Value) {
    let hdrs = [
        ("prisma-encryption-key", PRISMA_KEY),
        ("prisma-routing-key", key),
        ("producer-id", "e2e-prod"),
        ("producer-epoch", "1"),
        ("producer-seq", seq),
    ];
    let path = format!("/v1/streams/{name}/records");
    let (st, _, raw) = preq(addr, "POST", &path, &hdrs, body).await;
    (st, serde_json::from_slice(&raw).unwrap_or(Value::Null))
}

async fn drive_split_load(addr: SocketAddr, low_rk: &str, high_rk: &str, stop: &AtomicBool) {
    let mut turn = 0u64;
    while !stop.load(Ordering::Relaxed) {
        let rk = if turn % 5 < 3 { low_rk } else { high_rk };
        let body = format!(r#"{{"k":"{rk}","n":{}}}"#, turn + 10);
        let hdrs = [
            ("prisma-encryption-key", PRISMA_KEY),
            ("prisma-routing-key", rk),
        ];
        let _ = preq(
            addr,
            "POST",
            "/v1/streams/scale-e2e/records",
            &hdrs,
            body.as_bytes(),
        )
        .await;
        turn += 1;
        tokio::time::sleep(Duration::from_millis(35)).await;
    }
}

async fn wait_s4_split(
    fleet: &Arc<dyn ObjectStore>,
    state: &crate::http::AppState,
    stop: &AtomicBool,
) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    let mut last = Value::Null;
    while tokio::time::Instant::now() < deadline {
        last = document(fleet, "streams-1").await;
        if leaves(state).len() >= 2 || last["topology_decision"] == "hold=hot_entity" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.store(true, Ordering::Relaxed);
    last
}

/// `method` on `consumer` of the split stream, at `addr`: the server that
/// owns the stream's root shard answers, forwarded to when `addr` does not.
async fn on_consumer(addr: SocketAddr, method: &str, consumer: &str, body: &[u8]) -> (u16, Value) {
    let path = format!("/v1/streams/scale-e2e/consumers/{consumer}");
    let (st, _, raw) = preq(addr, method, &path, &KEY, body).await;
    (st, serde_json::from_slice(&raw).unwrap())
}

/// Every record of `rk`, read at `owner` one small page at a time, each page
/// from the cursor its consumer checkpointed there, as `other` returns it.
async fn consumed([owner, other]: [SocketAddr; 2], rk: &str) -> Vec<i64> {
    let start = serde_json::json!({"routingKey": rk}).to_string();
    let (st, mut row) = on_consumer(owner, "PUT", rk, start.as_bytes()).await;
    assert_eq!(st, 201, "{row}");
    let mut got = Vec::new();
    for _ in 0..500 {
        let cursor = row["cursor"].as_str().unwrap();
        let path =
            format!("/v1/streams/scale-e2e/records?routingKey={rk}&cursor={cursor}&maxBytes=4096");
        let (st, h, raw) = preq(owner, "GET", &path, &KEY, b"").await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
        let page: Vec<Value> = serde_json::from_slice(&raw).unwrap();
        got.extend(page.iter().map(|r| r["n"].as_i64().unwrap()));
        let checkpoint = serde_json::json!({"cursor": h["prisma-next-cursor"]}).to_string();
        let put = on_consumer(owner, "PUT", rk, checkpoint.as_bytes()).await;
        assert_eq!(put.0, 200, "{}", put.1);
        let (st, stored) = on_consumer(other, "GET", rk, b"").await;
        assert_eq!((st, &stored), (200, &put.1));
        row = stored;
        if h.get("prisma-up-to-date").map(String::as_str) == Some("true") {
            return got;
        }
    }
    panic!("the consumer never caught up");
}

async fn drain_live_wait_tail(addr: SocketAddr, project: &str, name: &str, rk: &str) -> Vec<i64> {
    let mut cursor = String::from("beginning");
    let mut got = Vec::new();
    for _ in 0..100 {
        let body = format!(
            r#"{{"waitMs":1000,"subs":[{{"id":"t","kind":"tail","stream":"{name}","key":"{PRISMA_KEY}","routingKey":"{rk}","cursor":"{cursor}"}}]}}"#
        );
        let path = format!("/v1/containers/{project}/live:wait");
        let (st, _, raw) = preq(addr, "POST", &path, &[], body.as_bytes()).await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
        let ans: Value = serde_json::from_slice(&raw).unwrap();
        let entry = &ans["results"][0];
        assert_eq!(entry["id"], "t", "{ans}");
        assert!(entry["error"].is_null(), "{ans}");
        got.extend(
            entry["records"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["n"].as_i64().unwrap()),
        );
        cursor = entry["cursor"].as_str().unwrap().to_string();
        if entry["upToDate"] == Value::Bool(true) {
            return got;
        }
    }
    panic!("live:wait tail never caught up");
}

async fn keyed_records(addr: SocketAddr, name: &str, rk: &str) -> Vec<i64> {
    let mut cursor = String::from("beginning");
    let mut got = Vec::new();
    for _ in 0..200 {
        let path = format!("/v1/streams/{name}/records?routingKey={rk}&cursor={cursor}");
        let (st, h, raw) = preq(addr, "GET", &path, &KEY, b"").await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
        let recs: Vec<Value> = serde_json::from_slice(&raw).unwrap();
        got.extend(recs.iter().map(|r| r["n"].as_i64().unwrap()));
        cursor = h.get("prisma-next-cursor").unwrap().clone();
        if h.get("prisma-up-to-date").map(String::as_str) == Some("true") {
            return got;
        }
    }
    panic!("keyed read of {name}/{rk} never caught up");
}

async fn boot_split_pair(
    data: Arc<dyn ObjectStore>,
    low_prefix: &str,
    high_prefix: &str,
) -> (HttpRig, HttpRig) {
    let (stored, etag) = crate::topology::store::read(&*data).await.unwrap();
    assert_eq!(stored.shards.shards, vec!["0".to_owned(), "1".to_owned()]);
    let opts = |name: &str| HttpRigOptions {
        instance: Some(name.to_owned()),
        prefixes: vec!["0".to_owned(), "1".to_owned()],
        ..Default::default()
    };
    let a = http_rig_build(data.clone(), RigRuntime::incarnation(10), opts("inst-a")).await;
    let b = http_rig_build(data, RigRuntime::incarnation(11), opts("inst-b")).await;
    for rig in [&a, &b] {
        assert!(rig.state.shards.install(
            stored.shards.clone(),
            Some(etag.clone()),
            rig.state.runtime.clock.monotonic(),
        ));
        rig.state
            .ownership
            .set_ring_active(vec!["inst-a".to_owned(), "inst-b".to_owned()]);
        rig.state.ownership.set_override(low_prefix, "inst-a");
        rig.state.ownership.set_override(high_prefix, "inst-b");
    }
    a.state
        .peer
        .set_peer("inst-b", &format!("http://{}", b.addr));
    b.state
        .peer
        .set_peer("inst-a", &format!("http://{}", a.addr));
    (a, b)
}

async fn run_one_shard_stream_and_s4_split(
    data: Arc<dyn ObjectStore>,
    low_rk: &str,
    high_rk: &str,
) -> (String, String) {
    let fleet = seeded().await;
    let on = On {
        data,
        instance: "streams-1",
        runtime: RigRuntime::first(),
        split_sustain_ms: 1_000,
        fleet: |_| {},
    };
    let (rig, asked) = policy_rig_on(
        fleet.clone(),
        on,
        |cli| {
            cli.fleet_max = 1;
            lines(cli);
        },
        real_split,
        vec![String::new()],
    )
    .await;
    store_topology(&rig).await;
    create_json_stream(rig.addr, "scale-e2e").await;
    post_record(
        rig.addr,
        "scale-e2e",
        Some(low_rk),
        format!(r#"{{"k":"{low_rk}","n":0}}"#).as_bytes(),
    )
    .await;
    let (st, p0) = produce(
        rig.addr,
        "scale-e2e",
        high_rk,
        "0",
        format!(r#"{{"k":"{high_rk}","n":0}}"#).as_bytes(),
    )
    .await;
    assert_eq!(st, 200, "parent producer append: {p0}");
    let desc0 = stored_desc(&rig.state, "scale-e2e").await;
    let report = controller_pass(
        &rig.state,
        Decision::Split(desc0.sref(), desc0.stream_epoch.clone(), 0, MID),
    )
    .await;
    assert_eq!(
        (report.attempted, report.completed, report.deferred),
        (1, 1, 0),
        "controller splits on a live fleet ring"
    );
    let split_desc = stored_desc(&rig.state, "scale-e2e").await;
    let halves = ["0".to_owned(), "1".to_owned()];
    let low_p =
        crate::registry::shard_for_hash(&halves, &split_desc.resolve_segment(low_rk).shard_route);
    let high_p =
        crate::registry::shard_for_hash(&halves, &split_desc.resolve_segment(high_rk).shard_route);
    assert_ne!(low_p, high_p, "bit-0 placement separates children");
    for rk in [low_rk, high_rk] {
        post_record(
            rig.addr,
            "scale-e2e",
            Some(rk),
            format!(r#"{{"k":"{rk}","n":1}}"#).as_bytes(),
        )
        .await;
    }
    let seeded_ts = document(&fleet, "streams-1").await["ts_ms"]
        .as_i64()
        .unwrap_or(0);
    while document(&fleet, "streams-1").await["ts_ms"]
        .as_i64()
        .unwrap_or(0)
        <= seeded_ts
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let stop = AtomicBool::new(false);
    let ((), beat) = futures_util::future::join(
        drive_split_load(rig.addr, low_rk, high_rk, &stop),
        wait_s4_split(&fleet, &rig.state, &stop),
    )
    .await;
    assert_eq!(
        leaves(&rig.state),
        ["0", "1"],
        "2-segment hot stream clears HotEntity and splits shard through S4: {beat}"
    );
    assert_eq!(*asked.lock().unwrap(), [""]);
    let stopped = rig.tasks.shutdown(Duration::from_secs(3)).await;
    assert!(stopped.aborted.is_empty(), "{stopped:?}");
    engine_shutdown(&rig.state).await;
    (low_p.to_owned(), high_p.to_owned())
}

/// Full stack from one shard (`""`) to two servers: autonomous stream split on
/// a live fleet ring -> bit-0 child separation -> `HotEntity` clears -> S4 root
/// shard splits `"" -> "0", "1"` -> two servers take `"0"` and `"1"` -> A1
/// cross-server producer retry (duplicate returning parent `seg_id` + zero gap
/// on next seq), a durable-cursor consumer, and `live:wait` tail
/// proxy across servers all preserve exact state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn single_stream_on_one_shard_scales_across_two_servers_with_lanes_consumers_and_tails() {
    let _l = gap_lock().lock().await;
    let data = mem();
    let (low_rk, high_rk) = (find_key("low", false), find_key("high", true));
    let (low_p, high_p) = run_one_shard_stream_and_s4_split(data.clone(), &low_rk, &high_rk).await;
    let (a, b) = boot_split_pair(data, &low_p, &high_p).await;
    let desc = stored_desc(&b.state, "scale-e2e").await;

    // A1: producer retry of parent's seq 0 on high child's owner (inst-b).
    let (st, retry) = produce(
        b.addr,
        "scale-e2e",
        &high_rk,
        "0",
        format!(r#"{{"k":"{high_rk}","n":0}}"#).as_bytes(),
    )
    .await;
    assert_eq!(st, 200, "cross-server retry: {retry}");
    assert_eq!(
        (&retry["duplicate"], &retry["count"]),
        (&true.into(), &0.into())
    );
    let decoded = crate::product_cursor::KeyCursor::decode(
        retry["cursor"].as_str().unwrap(),
        b.state.deployment.deployment_tenant(),
        &skey(),
        &desc.epoch(),
        &desc.resolve_segment(&high_rk).key_hash.0,
    )
    .unwrap();
    assert_eq!(decoded.seg_id, 0, "duplicate cursor points to parent seg 0");
    let (st, next) = produce(
        b.addr,
        "scale-e2e",
        &high_rk,
        "1",
        format!(r#"{{"k":"{high_rk}","n":999}}"#).as_bytes(),
    )
    .await;
    assert_eq!(st, 200, "next seq after cross-server retry: {next}");
    assert_eq!(next["duplicate"], Value::Bool(false));

    // Reference ground truth from keyed reads across both servers.
    let want_low = keyed_records(a.addr, "scale-e2e", &low_rk).await;
    let want_high = keyed_records(b.addr, "scale-e2e", &high_rk).await;
    assert_eq!(want_low.first().copied(), Some(0));
    assert_eq!(want_high.first().copied(), Some(0));
    assert_eq!(want_high.last().copied(), Some(999));

    // A consumer of each key resumes from its durable cursor after every page,
    // whichever server owns the key: its row is the root shard's.
    let got_low = consumed([a.addr, b.addr], &low_rk).await;
    assert_eq!(got_low, want_low, "low key consumer order across servers");
    let got_high = consumed([b.addr, a.addr], &high_rk).await;
    let order = "high key consumer order across servers";
    assert_eq!(got_high, want_high, "{order}");

    // live:wait tail on high child's owner proxies sealed parent on inst-a.
    let project = b.state.deployment.deployment_tenant().as_str().to_string();
    let tailed = drain_live_wait_tail(b.addr, &project, "scale-e2e", &high_rk).await;
    assert_eq!(tailed, want_high, "live:wait tail matches full lineage");

    b.shutdown().await;
    a.shutdown().await;
}

fn trace_mark(trace: &TraceStore) -> u64 {
    trace.events().last().map_or(0, |e| e.seq)
}

fn hseg_gets_after(trace: &TraceStore, after: u64) -> usize {
    trace
        .events()
        .into_iter()
        .filter(|e| {
            e.seq > after
                && e.kind == TraceEventKind::Operation
                && e.op == StoreOp::Get
                && e.path.contains("/hseg/")
        })
        .count()
}

async fn seal_and_fold_all(state: &crate::http::AppState) {
    for engine in state.shards.engines() {
        for _ in 0..2 {
            engine
                .seal_once(crate::shard::seal::Trigger::Requested)
                .await
                .expect("seal");
        }
        engine.fold_once().await.expect("fold");
    }
}

async fn append_wal_batch(addr: SocketAddr, name: &str, rk: &str, ns: &[i64]) {
    let items: Vec<String> = ns.iter().map(|n| format!(r#"{{"n":{n}}}"#)).collect();
    let body = format!("[{}]", items.join(","));
    let hdrs = [
        ("prisma-encryption-key", PRISMA_KEY),
        ("prisma-routing-key", rk),
    ];
    let (st, _, raw) = preq(
        addr,
        "POST",
        &format!("/v1/streams/{name}/records:batch"),
        &hdrs,
        body.as_bytes(),
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
}

/// Historic routing-key lookup across two servers with Layout 9 checked
/// postings and entity-scoped run locators:
/// - Writes mixed-key PPG-WAL-style batches on `inst-a`, seals and folds.
/// - Splits the stream via `Controller` onto `inst-b`, writes more mixed-key
///   batches on `inst-b`, seals and folds.
/// - Historic read for `needle` returns exact matches across both servers;
///   historic read for an absent key performs zero `hseg/` segment data GETs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn historic_keyed_read_across_two_servers_with_layout9_postings_skips_absent_keys() {
    let _l = gap_lock().lock().await;
    let trace = TraceStore::verbatim(mem());
    let opts = |name: &str| HttpRigOptions {
        instance: Some(name.to_owned()),
        prefixes: vec!["0".to_owned(), "1".to_owned()],
        seal: Some(cold_sealer),
        cli: |c| c.tail_ring_bytes = 0,
        ..Default::default()
    };
    let a = http_rig_build(trace.clone(), RigRuntime::incarnation(20), opts("inst-a")).await;
    let b = http_rig_build(trace.clone(), RigRuntime::incarnation(21), opts("inst-b")).await;
    a.state
        .peer
        .set_peer("inst-b", &format!("http://{}", b.addr));
    b.state
        .peer
        .set_peer("inst-a", &format!("http://{}", a.addr));
    let sref = a.state.deployment.raw_adapter_sref("ppg-wal");
    let root_route = crate::crypto::RouteHash::for_stream(&sref).0;
    let home = crate::registry::shard_for_hash(&a.state.shards.prefixes(), &root_route);
    let other = if home == "0" { "1" } else { "0" };
    for rig in [&a, &b] {
        rig.state
            .ownership
            .set_ring_active(vec!["inst-a".to_owned(), "inst-b".to_owned()]);
        rig.state.ownership.set_override(&home, "inst-a");
        rig.state.ownership.set_override(other, "inst-b");
    }

    create_json_stream(a.addr, "ppg-wal").await;
    let needle = find_key("pk-needle", true);
    let absent = find_key("pk-absent", true);
    for i in 0..120 {
        let rk = format!("pk-noise-a-{i}");
        append_wal_batch(a.addr, "ppg-wal", &rk, &[1000 + i]).await;
    }
    append_wal_batch(a.addr, "ppg-wal", &needle, &[1, 2]).await;
    for i in 120..200 {
        let rk = format!("pk-noise-a-{i}");
        append_wal_batch(a.addr, "ppg-wal", &rk, &[1000 + i]).await;
    }
    seal_and_fold_all(&a.state).await;

    let desc0 = stored_desc(&a.state, "ppg-wal").await;
    let report = controller_pass(
        &a.state,
        Decision::Split(desc0.sref(), desc0.stream_epoch.clone(), 0, MID),
    )
    .await;
    assert_eq!(
        (report.attempted, report.completed, report.deferred),
        (1, 1, 0),
        "controller splits ppg-wal across inst-a and inst-b"
    );

    for i in 0..120 {
        let rk = find_key(&format!("pk-noise-b-{i}"), true);
        append_wal_batch(b.addr, "ppg-wal", &rk, &[2000 + i]).await;
    }
    append_wal_batch(b.addr, "ppg-wal", &needle, &[3, 4]).await;
    for i in 120..200 {
        let rk = find_key(&format!("pk-noise-b-{i}"), true);
        append_wal_batch(b.addr, "ppg-wal", &rk, &[2000 + i]).await;
    }
    seal_and_fold_all(&b.state).await;

    let found = keyed_records(b.addr, "ppg-wal", &needle).await;
    assert_eq!(
        found,
        vec![1, 2, 3, 4],
        "historic lookup spans both servers' Layout 9 sealed runs"
    );

    let mark = trace_mark(&trace);
    let empty = keyed_records(b.addr, "ppg-wal", &absent).await;
    let data_gets = hseg_gets_after(&trace, mark);
    assert!(empty.is_empty(), "absent key returns no records: {empty:?}");
    assert_eq!(
        data_gets, 0,
        "absent key reads zero hseg/ data objects across both servers"
    );

    b.shutdown().await;
    a.shutdown().await;
}
