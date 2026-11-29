//! `/v1/debug/load`'s requests in flight by kind (GATE-DECISION-s22-join-2026-11-20 Addendum 81):
//! N appends, M reads and K creates held at a hook are reported exactly; a request whose client
//! goes away mid-flight leaves its kind at once; once the rest are released every kind is back to
//! zero with `started` equal to `finished`; and at every read the kinds' `now` sum to the
//! controller's own in-flight count. And its RSS gate members (Addendum 95): the read after a
//! memory shed serves the sample the gate compared as its peak.

use super::fixture_http::{HttpRigOptions, http_rig_build};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use crate::dst::fault_store::{FaultPlan, FaultStore};
use crate::dst::{ObjClass, StoreOp};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

type Addr = std::net::SocketAddr;
const JSON: (&str, &str) = ("content-type", "application/json");
const KINDS: [&str; 4] = ["append", "read", "create", "other"];

#[derive(serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
struct Counts {
    now: i64,
    started: u64,
    finished: u64,
}

#[derive(serde::Deserialize, Debug)]
struct Load {
    inflight_now: i64,
    in_flight: BTreeMap<String, Counts>,
}

/// One read of the report: its kinds (every kind and no other) and the controller's in-flight
/// count. The two are read a moment apart, so they agree only while nothing arrives or leaves.
async fn load_both(addr: Addr) -> (BTreeMap<String, Counts>, i64) {
    let (status, _, body) = hreq(addr, "GET", "/v1/debug/load", &[], b"").await;
    assert_eq!(status, 200);
    let load: Load = serde_json::from_slice(&body).unwrap_or_else(|e| {
        panic!(
            "the report decodes: {e}: {}",
            String::from_utf8_lossy(&body)
        )
    });
    let kinds: Vec<&str> = load.in_flight.keys().map(String::as_str).collect();
    let mut want = KINDS.to_vec();
    want.sort_unstable();
    assert_eq!(kinds, want, "every kind and no other");
    (load.in_flight, load.inflight_now)
}

/// The report's kinds.
async fn load(addr: Addr) -> BTreeMap<String, Counts> {
    load_both(addr).await.0
}

/// The `now` of the held kinds.
async fn held(addr: Addr) -> [i64; 3] {
    let k = load(addr).await;
    [k["append"].now, k["read"].now, k["create"].now]
}

/// Wait, bounded, until the held counts are `want`. Then, with nothing arriving or leaving, they
/// are exactly that and the kinds sum to the controller's in-flight count (the report's own
/// request is one of `other`).
async fn reaches(addr: Addr, want: [i64; 3], what: &str) {
    let t0 = std::time::Instant::now();
    while held(addr).await != want {
        assert!(
            t0.elapsed() < Duration::from_secs(20),
            "{what}: {:?}",
            held(addr).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (kinds, in_flight) = load_both(addr).await;
    let now: Vec<i64> = ["append", "read", "create"]
        .iter()
        .map(|k| kinds[*k].now)
        .collect();
    assert_eq!(now, want, "{what}: held steady");
    let sum: i64 = kinds.values().map(|c| c.now).sum();
    assert_eq!(
        sum, in_flight,
        "{what}: the kinds sum to the requests in flight: {kinds:?}"
    );
}

/// **The report counts requests in flight by kind, exactly** (the pin).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_load_report_counts_requests_in_flight_by_kind() {
    let (appends, reads, creates) = (3usize, 2usize, 2usize);
    let store = FaultStore::uniform(mem(), 0x81, FaultPlan::CLEAN);
    let (state, addr) = http_rig_build(
        store.clone(),
        RigRuntime::first(),
        HttpRigOptions::default(),
    )
    .await
    .parts();
    let (status, _, _) = hreq(addr, "PUT", "/v1/stream/held", &[JSON], b"").await;
    assert_eq!(status, 201);
    let (status, _, _) = hreq(addr, "POST", "/v1/stream/held", &[JSON], br#"[{"n":0}]"#).await;
    assert_eq!(status, 204);
    let quiet = load(addr).await;
    assert_eq!(quiet["other"].now, 1, "only the report itself: {quiet:?}");
    let sref = state.deployment.raw_adapter_sref("held");
    let desc = super::billing_closure_debts::stored(&state, &sref).await;
    let engine = super::billing_closure_debts::engine_of(&state, &desc, 0).await;
    // The dropped append goes to a stream of its own on the same engine, beside the held ones
    // (the per-stream admission cap would refuse a further append to `held` at once).
    let (status, _, _) = hreq(addr, "PUT", "/v1/stream/dropped", &[JSON], b"").await;
    assert_eq!(status, 201);
    let dropped = state.deployment.raw_adapter_sref("dropped");
    let dropped = super::billing_closure_debts::stored(&state, &dropped).await;
    let beside = super::billing_closure_debts::engine_of(&state, &dropped, 0).await;
    assert!(
        std::sync::Arc::ptr_eq(&engine, &beside),
        "both streams on the held engine"
    );
    let commit = engine.test_hold_commit().await;
    let _registry = store.hold_class_under(StoreOp::Put, ObjClass::Other, "registry/", u64::MAX);
    let mut requests: Vec<futures_util::future::BoxFuture<'static, u16>> = Vec::new();
    for n in 0..appends {
        let body = format!(r#"[{{"n":{}}}]"#, n + 1);
        requests.push(Box::pin(async move {
            hreq(addr, "POST", "/v1/stream/held", &[JSON], body.as_bytes())
                .await
                .0
        }));
    }
    for _ in 0..reads {
        requests.push(Box::pin(async move {
            let path = "/v1/stream/held?offset=now&live=long-poll&timeout=20s";
            hreq(addr, "GET", path, &[], b"").await.0
        }));
    }
    for n in 0..creates {
        let path = format!("/v1/stream/made-{n}");
        requests.push(Box::pin(async move {
            hreq(addr, "PUT", &path, &[JSON], b"").await.0
        }));
    }
    let (a, r, c) = (appends as i64, reads as i64, creates as i64);
    let control = async move {
        reaches(addr, [a, r, c], "N appends, M reads and K creates held").await;
        // One append's client goes away mid-flight: its kind leaves at once, the commit still held.
        let mut gone = tokio::net::TcpStream::connect(addr).await.unwrap();
        let request = format!(
            "POST /v1/stream/dropped HTTP/1.1\r\nhost: rig\r\ncontent-type: application/json\r\nstream-encryption-key: {}\r\ncontent-length: 9\r\n\r\n[{{\"n\":9}}]",
            super::fixture_requests::RIG_KEY_B64
        );
        gone.write_all(request.as_bytes()).await.unwrap();
        let mut answer = vec![0u8; 1024];
        let read = tokio::time::timeout(Duration::from_millis(300), gone.read(&mut answer)).await;
        if let Ok(Ok(n)) = read {
            panic!(
                "the extra append was answered, not held: {}",
                String::from_utf8_lossy(&answer[..n])
            );
        }
        reaches(addr, [a + 1, r, c], "the extra append is in flight").await;
        drop(gone);
        reaches(
            addr,
            [a, r, c],
            "the dropped append leaves its kind with the commit still held",
        )
        .await;
        drop(commit);
        store.release_hold();
    };
    let answered = async {
        let all = futures_util::future::join_all(requests);
        tokio::time::timeout(Duration::from_secs(60), all)
            .await
            .expect("every held request is answered")
    };
    let (statuses, ()) = tokio::join!(answered, control);
    for status in statuses {
        assert!(matches!(status, 200 | 201 | 204), "{status}");
    }
    reaches(addr, [0, 0, 0], "every kind back to zero").await;
    let done = load(addr).await;
    for kind in ["append", "read", "create"] {
        let counts = done[kind];
        assert_eq!(counts.started, counts.finished, "{kind}: {counts:?}");
    }
    assert_eq!(
        done["append"].started,
        appends as u64 + 2,
        "the first append, N and the dropped one"
    );
}

#[derive(serde::Deserialize, Debug)]
struct Memory {
    admission_rss_mb: u64,
    admission_rss_peak_mb: u64,
}

/// One read of the report's RSS gate members.
async fn memory(addr: Addr) -> Memory {
    let (status, _, body) = hreq(addr, "GET", "/v1/debug/load", &[], b"").await;
    assert_eq!(status, 200);
    serde_json::from_slice(&body).unwrap_or_else(|e| {
        panic!(
            "the report decodes: {e}: {}",
            String::from_utf8_lossy(&body)
        )
    })
}

/// **The report serves the sample the RSS write gate compared** (Addendum 95). An append the
/// gate sheds over its line is followed by one read whose peak is that sample, at or over the
/// line, though the sample has since fallen back; the next read's peak is the current sample.
/// The line, 100,000 MiB, is far over any real process, so a peak read fresh from /proc could
/// not reach it. The rig's configured line is 0 (the report's `shed_line_mb`); the gate
/// enforces the one the test sets, and the peak is held against that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_load_report_serves_the_rss_gates_own_sample_and_its_peak() {
    let (state, addr) = super::fixture_http::http_rig(mem()).await;
    let path = "/v1/stream/rss-peak";
    let (status, _, _) = hreq(addr, "PUT", path, &[JSON], b"").await;
    assert!(status == 200 || status == 201, "create: {status}");
    let line = 100_000;
    state.admission.set_rss_shed_mb(line);
    memory(addr).await; // the read before the shed: its take restarts the peak
    state.admission.record_rss_mb(line + 1);
    let (status, _, _) = hreq(addr, "POST", path, &[JSON], br#"[{"n":1}]"#).await;
    assert_eq!(status, 429, "the RSS gate sheds the append");
    assert_eq!(
        state.admission.snapshot().shed.rss,
        1,
        "counted as the RSS shed"
    );
    state.admission.record_rss_mb(0);
    let after = memory(addr).await;
    assert!(
        after.admission_rss_peak_mb >= state.admission.rss_shed_mb(),
        "the peak is at or over the gate's line: {after:?}"
    );
    assert_eq!(
        (after.admission_rss_mb, after.admission_rss_peak_mb),
        (0, line + 1),
        "the current sample, and the one the gate compared"
    );
    let next = memory(addr).await;
    assert_eq!(
        (next.admission_rss_mb, next.admission_rss_peak_mb),
        (0, 0),
        "the next read's peak is the current sample"
    );
    super::fixture_http::engine_shutdown(&state).await;
}
