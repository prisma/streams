//! The scan RPC accepts old omissions without accepting malformed present
//! bounds, and every internal receiver tells an unreadable registry apart
//! from an absent stream.
use super::fixture_http::{HttpRig, HttpRigOptions, cold_sealer, engine_shutdown, http_rig_build};
use super::fixture_requests::{PRISMA_KEY, preq};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::{mem, skey};
use crate::application::read_remote::InternalTarget;
use std::time::Duration;

async fn seed(rig: &HttpRig) -> crate::registry::StreamDesc {
    let headers = [("prisma-encryption-key", PRISMA_KEY)];
    assert_eq!(
        preq(
            rig.addr,
            "PUT",
            "/v1/streams/compat",
            &headers,
            br#"{"format":{"kind":"bytes"}}"#
        )
        .await
        .0,
        201
    );
    for payload in [b"x", b"y", b"z"] {
        assert_eq!(
            preq(
                rig.addr,
                "POST",
                "/v1/streams/compat/records",
                &headers,
                payload
            )
            .await
            .0,
            200
        );
    }
    rig.state
        .registry
        .get(&rig.state.deployment.raw_adapter_sref("compat"))
        .await
        .unwrap()
        .unwrap()
}

fn request(rig: &HttpRig, target: &InternalTarget) -> reqwest::RequestBuilder {
    let mut request = crate::peer::client()
        .get(format!(
            "http://{}/v1/internal/segment-scan/compat",
            rig.addr
        ))
        .bearer_auth("dst-internal-token")
        .header("streams-internal-from", "1")
        .header("streams-internal-max-bytes", "1024")
        .header("stream-encryption-key", PRISMA_KEY);
    for (key, value) in target.headers() {
        request = request.header(key, value);
    }
    request
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn o2c_old_scan_headers_preserve_records_progress_and_physical_frontier() {
    let rig = http_rig_build(
        mem(),
        RigRuntime::first(),
        HttpRigOptions {
            seal: Some(cold_sealer),
            ..Default::default()
        },
    )
    .await;
    let desc = seed(&rig).await;
    let target = InternalTarget::of(&desc, 0).unwrap();
    for end in [None, Some("18446744073709551615"), Some("2"), Some("1")] {
        let mut request = request(&rig, &target);
        if let Some(end) = end {
            request = request.header("streams-internal-end", end);
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 200);
        let page: serde_json::Value = response.json().await.unwrap();
        let items = match end {
            Some("1") => serde_json::json!([]),
            Some("2") => serde_json::json!([{"off":1,"rk":"","p":"eQ=="}]),
            _ => serde_json::json!([{"off":1,"rk":"","p":"eQ=="},{"off":2,"rk":"","p":"eg=="}]),
        };
        assert_eq!(page["items"], items);
        assert_eq!(
            page["end"], 3,
            "request clipping cannot shrink the durable frontier"
        );
        assert_eq!(page["completed"], true);
        assert_eq!(
            page["last"],
            match end {
                Some("1") => serde_json::Value::Null,
                Some("2") => serde_json::json!(1),
                _ => serde_json::json!(2),
            }
        );
    }
    for invalid in ["", "no", "-1", "18446744073709551616", "1.5", "é"] {
        let response = request(&rig, &target)
            .header("streams-internal-end", invalid)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400, "present invalid end: {invalid:?}");
        assert_eq!(
            response.json::<serde_json::Value>().await.unwrap()["error"]["code"],
            "invalid_body"
        );
    }
    for name in target.headers().into_iter().map(|(name, _)| name).chain([
        "streams-internal-from",
        "streams-internal-max-bytes",
        "stream-encryption-key",
    ]) {
        let mut raw = request(&rig, &target).build().unwrap();
        raw.headers_mut().remove(name);
        assert!(
            !crate::peer::client()
                .execute(raw)
                .await
                .unwrap()
                .status()
                .is_success(),
            "identity header {name} remains mandatory"
        );
    }
    let mut wrong = request(&rig, &target).build().unwrap();
    wrong.headers_mut().insert(
        "stream-encryption-key",
        "CQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQk"
            .parse()
            .unwrap(),
    );
    let wrong = crate::peer::client().execute(wrong).await.unwrap();
    assert_eq!(wrong.status(), 403);
    engine_shutdown(&rig.state).await;
    rig.tasks.shutdown(Duration::from_secs(5)).await;
}

// A contract fixture for the pre-bound receiver: it ignores the new header and
// executes an open-ended physical scan. This is not an old compiled binary.
async fn legacy_scan(
    state: axum::extract::State<std::sync::Arc<crate::http::AppState>>,
    path: axum::extract::Path<String>,
    mut headers: axum::http::HeaderMap,
) -> axum::response::Response {
    assert_eq!(headers.remove("streams-internal-end").unwrap(), "1");
    crate::product::internal_segment_scan(state, path, headers).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn o2c_new_sender_clips_legacy_pages_across_owner_upgrade_and_rollback() {
    let store = mem();
    let owner = http_rig_build(
        store.clone(),
        RigRuntime::first(),
        HttpRigOptions {
            instance: Some("inst-a".into()),
            seal: Some(cold_sealer),
            ..Default::default()
        },
    )
    .await;
    let desc = seed(&owner).await;
    let reader = http_rig_build(
        store,
        RigRuntime::incarnation(1),
        HttpRigOptions {
            instance: Some("inst-b".into()),
            ..Default::default()
        },
    )
    .await;
    reader
        .state
        .ownership
        .set_ring_active(vec!["inst-a".into(), "inst-b".into()]);
    for prefix in reader.state.shards.prefixes().iter() {
        reader.state.ownership.set_override(prefix, "inst-a");
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let legacy_addr = listener.local_addr().unwrap();
    let app = axum::Router::new()
        .route(
            "/v1/internal/segment-scan/{*name}",
            axum::routing::get(legacy_scan),
        )
        .with_state(owner.state.clone());
    let tasks = owner.tasks.clone();
    let config = owner.state.config.clone();
    let _server = owner.tasks.spawn(
        "legacy-scan-contract",
        crate::tasks::Policy::Critical,
        move |_cancel| async move {
            crate::http::serve_h1(listener, app, &config.http, tasks)
                .await
                .unwrap();
            crate::tasks::TaskResult::Done
        },
    );
    // Begin on the old contract, upgrade, then roll the owner back while the
    // current reader keeps its frozen cursor and peer client.
    for addr in [legacy_addr, owner.addr, legacy_addr] {
        reader
            .state
            .peer
            .set_peer("inst-a", &format!("http://{addr}"));
        let probe = crate::application::read_retention_probe::Probe::default();
        let result = probe
            .scope(reader.state.read_service().execute_scan(
                crate::application::read_scan::ScanCommand {
                    descriptor: desc.clone(),
                    key: skey(),
                    max_bytes: 1024,
                    now_ms: 0,
                    lifetime_ms: 1000,
                    cursor: Some(crate::product_cursor::ScanCursor {
                        epoch: desc.epoch(),
                        frontier_next_seg_id: desc.segments.as_ref().map_or(1, |m| m.next_seg_id),
                        live_ends: vec![(0, 1)],
                        current_seg_id: 0,
                        current_offset: 0,
                        expires_at_ms: i64::MAX,
                    }),
                },
            ))
            .await
            .unwrap();
        assert!(result.continuation.is_none());
        assert_eq!(result.records.len(), 1);
        assert_eq!(result.records[0].off, 0);
        assert_eq!(result.records[0].payload.as_ref(), b"x");
        assert_eq!(
            probe.live(),
            1,
            "discarded legacy suffix does not retain storage"
        );
        drop(result);
        assert_eq!(probe.live(), 0);
    }
    engine_shutdown(&reader.state).await;
    engine_shutdown(&owner.state).await;
    reader.tasks.shutdown(Duration::from_secs(5)).await;
    owner.tasks.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn o2c_unauthorized_scan_does_not_wait_for_request_body() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let rig = http_rig_build(
        mem(),
        RigRuntime::first(),
        HttpRigOptions {
            fleet_auth: Some((Some("fleet-secret".into()), None)),
            ..Default::default()
        },
    )
    .await;
    let mut socket = tokio::net::TcpStream::connect(rig.addr).await.unwrap();
    socket.write_all(b"GET /v1/internal/segment-scan/absent HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\n").await.unwrap();
    let mut socket = tokio::io::BufReader::new(socket);
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(2), socket.read_line(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(
        response.starts_with("HTTP/1.1 401"),
        "reject before the withheld body arrives"
    );
    drop(socket);
    engine_shutdown(&rig.state).await;
    rig.tasks.shutdown(Duration::from_secs(5)).await;
}

/// One request per receiver, all three sharing the registry prelude, so a
/// status that regresses on one route cannot hide behind the others.
fn internal(
    rig: &HttpRig,
    target: &InternalTarget,
    method: reqwest::Method,
    path: &str,
) -> reqwest::RequestBuilder {
    let mut request = crate::peer::client()
        .request(method, format!("http://{}/v1/internal/{path}", rig.addr))
        .bearer_auth("dst-internal-token");
    for (key, value) in target.headers() {
        request = request.header(key, value);
    }
    request
}

async fn answer(request: reqwest::RequestBuilder) -> (u16, String, Option<bool>) {
    let response = tokio::time::timeout(Duration::from_secs(10), request.send())
        .await
        .unwrap()
        .unwrap();
    let status = response.status().as_u16();
    let body: serde_json::Value = response.json().await.unwrap();
    (
        status,
        body["error"]["code"].as_str().unwrap_or("").to_string(),
        body["error"]["retryable"].as_bool(),
    )
}

/// Review item 30: a peer relays on behalf of an incarnation it has already
/// bound, so a receiver that cannot READ its registry must not answer the
/// 404 that means "no descriptor": the sealed-span SSE sender reads 404 as
/// the incarnation being gone and disconnects every subscriber of a feed
/// whose stream still exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn o2c_registry_store_error_on_a_receiver_is_retryable_not_gone() {
    let rig = http_rig_build(
        mem(),
        RigRuntime::first(),
        HttpRigOptions {
            seal: Some(cold_sealer),
            ..Default::default()
        },
    )
    .await;
    let desc = seed(&rig).await;
    let target = InternalTarget::of(&desc, 0).unwrap();
    rig.state.registry.fail_next_get("compat");
    assert_eq!(
        answer(request(&rig, &target)).await,
        (503, "temporarily_unavailable".to_string(), Some(true)),
        "a registry the receiver cannot read is not a stream that is gone"
    );
    // The store error was transient: the same scan then serves its page ...
    let served = tokio::time::timeout(Duration::from_secs(10), request(&rig, &target).send())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        served.status(),
        200,
        "a transient store error is not a state change"
    );
    // ... and a name with no descriptor is still not_found.
    let absent = internal(&rig, &target, reqwest::Method::GET, "segment-scan/absent")
        .header("streams-internal-from", "1")
        .header("streams-internal-max-bytes", "1024")
        .header("stream-encryption-key", PRISMA_KEY);
    assert_eq!(
        answer(absent).await,
        (404, "not_found".to_string(), Some(false)),
        "no descriptor is the one honest 404"
    );
    engine_shutdown(&rig.state).await;
    rig.tasks.shutdown(Duration::from_secs(5)).await;
}

fn segmented_map_two() -> crate::segmap::SegmentMap {
    crate::segmap::SegmentMap {
        archive_pages: Vec::new(),
        version: 2,
        next_seg_id: 2,
        pending: None,
        segments: vec![
            crate::segmap::SegmentDesc {
                seg_id: 0,
                lo: 0,
                hi: crate::segmap::KEYSPACE_END,
                shard_prefix: String::new(),
                route_hash: [0u8; 16],
                created_ms: 1,
                predecessors: Vec::new(),
                successors: vec![1],
                sealed_ms: Some(2),
                sealed_next_offset: Some(1),
            },
            crate::segmap::SegmentDesc {
                seg_id: 1,
                lo: 0,
                hi: crate::segmap::KEYSPACE_END,
                shard_prefix: String::new(),
                route_hash: [0u8; 16],
                created_ms: 2,
                predecessors: vec![0],
                successors: Vec::new(),
                sealed_ms: None,
                sealed_next_offset: None,
            },
        ],
    }
}

async fn assert_internal_receivers_refresh(
    rig: &HttpRig,
    sref: &crate::tenant::TenantStreamRef,
    target: &InternalTarget,
    stale_desc: &crate::registry::StreamDesc,
) {
    rig.state
        .registry
        .test_poison_cache(sref, stale_desc.clone());
    assert_eq!(request(rig, target).send().await.unwrap().status(), 200);
    rig.state.registry.test_poison_cache_absent(sref);
    assert_eq!(request(rig, target).send().await.unwrap().status(), 200);

    rig.state
        .registry
        .test_poison_cache(sref, stale_desc.clone());
    let read_req = internal(
        rig,
        target,
        reqwest::Method::GET,
        "segment-read/compat?offset=-1",
    )
    .header("stream-encryption-key", PRISMA_KEY);
    assert_eq!(read_req.send().await.unwrap().status(), 200);

    rig.state
        .registry
        .test_poison_cache(sref, stale_desc.clone());
    let heat_req = internal(rig, target, reqwest::Method::POST, "segment-heat/compat");
    assert_eq!(heat_req.send().await.unwrap().status(), 200);

    rig.state
        .registry
        .test_poison_cache(sref, stale_desc.clone());
    let close_req = internal(
        rig,
        target,
        reqwest::Method::POST,
        "segment-close/compat?seg_id=0&seal_gen=0",
    );
    assert_eq!(close_req.send().await.unwrap().status(), 200);
}

/// Regression test for `S-7`: internal receivers refresh a stale cached
/// descriptor once; `scan_page` maps `409 stale_target` to `TargetMismatch`;
/// raw `read_inner` refreshes an unsplit cache once on a segmented offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn stale_cache_refreshes_once_on_internal_endpoints_and_raw_read() {
    let rig = http_rig_build(
        mem(),
        RigRuntime::first(),
        HttpRigOptions {
            seal: Some(cold_sealer),
            ..Default::default()
        },
    )
    .await;
    let desc = seed(&rig).await;
    let sref = desc.sref();
    let target = InternalTarget::of(&desc, 0).unwrap();
    let mut stale_p = desc.to_persisted();
    stale_p.stream_epoch = "ffffffffffffffffffffffffffffffff".to_string();
    let stale_desc = crate::registry::StreamDesc::try_from(stale_p).unwrap();

    // 1. All four internal receivers refresh past stale epoch / negative cache.
    assert_internal_receivers_refresh(&rig, &sref, &target, &stale_desc).await;

    // 2. Real epoch mismatch on segment-scan decodes as TargetMismatch.
    rig.state
        .peer
        .set_peer("self", &format!("http://{}", rig.addr));
    let stale_target = InternalTarget::of(&stale_desc, 0).unwrap();
    let scan_err = crate::application::read_remote::remote_span_page(
        &rig.state.peer,
        "self",
        &stale_desc,
        &stale_target,
        crate::application::read::ReadRange::open(0),
        1024,
        PRISMA_KEY,
    )
    .await
    .err()
    .expect("stale target must fail");
    assert!(
        matches!(
            scan_err,
            crate::application::read_remote::RemoteSpanError::TargetMismatch
        ),
        "409 stale_target must decode as TargetMismatch, got: {scan_err:?}"
    );

    // 3. Raw read with segmented offset refreshes past stale unsplit cache.
    let mut seg_p = desc.to_persisted();
    seg_p.segments = Some(segmented_map_two());
    let _ = rig
        .state
        .registry
        .mutate_incarnation(&sref, &desc.stream_epoch, |_| {
            crate::registry::Mutation::Write(seg_p.clone(), ())
        })
        .await
        .unwrap();
    rig.state.registry.test_poison_cache(&sref, desc);
    let seg_offset = crate::offsets::encode(1, 0);
    let raw_resp = crate::peer::client()
        .get(format!(
            "http://{}/v1/stream/compat?offset={seg_offset}",
            rig.addr
        ))
        .header("stream-encryption-key", PRISMA_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(
        raw_resp.status(),
        200,
        "raw read must refresh past stale unsplit cache"
    );

    // 4. Dead stream: segment-close (`CurrentAlive`) answers 404, while
    //    segment-scan (`Whole`) still serves the tombstone's bound incarnation.
    let _ = rig
        .state
        .registry
        .mutate_incarnation(&sref, &target_epoch(&rig, &sref).await, |d| {
            let mut n = d.to_persisted();
            n.deleted = true;
            crate::registry::Mutation::Write(n, ())
        })
        .await
        .unwrap();
    let close_dead = internal(
        &rig,
        &target,
        reqwest::Method::POST,
        "segment-close/compat?seg_id=0&seal_gen=0",
    );
    assert_eq!(
        close_dead.send().await.unwrap().status(),
        404,
        "segment-close requires an alive descriptor"
    );
    assert_eq!(
        request(&rig, &target).send().await.unwrap().status(),
        200,
        "segment-scan still serves a deleted descriptor's bound incarnation"
    );

    engine_shutdown(&rig.state).await;
    rig.tasks.shutdown(Duration::from_secs(5)).await;
}

async fn target_epoch(rig: &HttpRig, sref: &crate::tenant::TenantStreamRef) -> String {
    rig.state
        .registry
        .get(sref)
        .await
        .unwrap()
        .unwrap()
        .stream_epoch
        .clone()
}
