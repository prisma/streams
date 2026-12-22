//! Reads product.

use super::fixture_failpoints::gap_lock;
use super::fixture_http::{engine_shutdown, http_rig};
use super::fixture_requests::{PRISMA_KEY, create_json_stream, post_record, preq};
use super::fixture_storage::{mem, skey};

/// Stage 6: product keyed reads — signed cursors bind stream + key,
/// pagination reassembles exactly, headers speak Prisma (never
/// Stream-*), and state flags (up-to-date, sealed) survive translation.
#[expect(
    clippy::too_many_lines,
    reason = "product paging scenario; signed cursors bound to stream and key, exact reassembly and the response headers form one causal sequence; helper phases would hide which page broke the binding"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn product_read_pages_and_binds_cursors() {
    let store = mem();
    let (state, addr) = http_rig(store).await;
    create_json_stream(addr, "reads").await;
    // 5 fat records on c1 (pagination fodder), 3 small on the default key.
    let fat = format!("{{\"pad\":\"{}\"}}", "x".repeat(3000));
    for _ in 0..5 {
        post_record(addr, "reads", Some("c1"), fat.as_bytes()).await;
    }
    for n in 0..3 {
        let body = format!("{{\"d\":{n}}}");
        post_record(addr, "reads", None, body.as_bytes()).await;
    }

    // Full keyed read.
    let (st, h, b) = preq(
        addr,
        "GET",
        "/v1/streams/reads/records?routingKey=c1",
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let recs: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
    assert_eq!(recs.len(), 5);
    assert_eq!(h.get("prisma-up-to-date").map(String::as_str), Some("true"));
    assert!(h.contains_key("prisma-next-cursor"));
    assert!(!h.contains_key("prisma-sealed"));
    // The product surface never leaks protocol headers.
    assert!(!h.contains_key("stream-next-offset"), "raw header leaked");
    assert!(!h.contains_key("stream-up-to-date"));

    // Paginate with a small budget: exact reassembly, no dupes/gaps.
    let mut got = 0usize;
    let mut cursor = String::from("beginning");
    for _ in 0..12 {
        let path = format!("/v1/streams/reads/records?routingKey=c1&cursor={cursor}&maxBytes=4096");
        let (st, h, b) = preq(
            addr,
            "GET",
            &path,
            &[("prisma-encryption-key", PRISMA_KEY)],
            b"",
        )
        .await;
        assert_eq!(st, 200);
        let recs: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
        got += recs.len();
        cursor = h.get("prisma-next-cursor").unwrap().clone();
        if h.get("prisma-up-to-date").map(String::as_str) == Some("true") {
            break;
        }
    }
    assert_eq!(got, 5, "pagination must reassemble exactly");

    // Default-key read sees ONLY the default key's records.
    let (st, _, b) = preq(
        addr,
        "GET",
        "/v1/streams/reads/records",
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    let recs: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
    assert_eq!(
        recs.len(),
        3,
        "keyed records must not bleed into the default key"
    );

    // A cursor is bound to its routing key: reuse on another key is 400.
    let path = format!("/v1/streams/reads/records?routingKey=other&cursor={cursor}");
    let (st, _, b) = preq(
        addr,
        "GET",
        &path,
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 400, "{}", String::from_utf8_lossy(&b));
    let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(v["error"]["code"], "invalid_cursor");

    // A scan cursor on the key endpoint is a different token class.
    let desc = state
        .registry
        .get(&state.deployment.raw_adapter_sref("reads"))
        .await
        .unwrap()
        .unwrap();
    let epoch = desc.epoch();
    let sc = crate::product_cursor::ScanCursor {
        epoch,
        frontier_next_seg_id: 1,
        live_ends: vec![(0, 10)],
        current_seg_id: 0,
        current_offset: 0,
        expires_at_ms: i64::MAX,
    }
    .encode(state.deployment.deployment_tenant(), &skey());
    let path = format!("/v1/streams/reads/records?routingKey=c1&cursor={sc}");
    let (st, _, _) = preq(
        addr,
        "GET",
        &path,
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 400);

    // cursor=now: empty, up-to-date.
    let (st, h, b) = preq(
        addr,
        "GET",
        "/v1/streams/reads/records?routingKey=c1&cursor=now",
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(h.get("prisma-up-to-date").map(String::as_str), Some("true"));
    let recs: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
    assert!(recs.is_empty());

    // Wrong encryption key: 403.
    let wrong = "CAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAg";
    let (st, _, _) = preq(
        addr,
        "GET",
        "/v1/streams/reads/records?routingKey=c1",
        &[("prisma-encryption-key", wrong)],
        b"",
    )
    .await;
    assert_eq!(st, 403);

    // Seal, then a tail read reports Prisma-Sealed.
    let (st, _, _) = preq(
        addr,
        "POST",
        "/v1/streams/reads:seal",
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"{}",
    )
    .await;
    assert!(st == 200 || st == 204);
    let (st, h, _) = preq(
        addr,
        "GET",
        "/v1/streams/reads/records?routingKey=c1",
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(h.get("prisma-sealed").map(String::as_str), Some("true"));
    engine_shutdown(&state).await;
}

/// Stage 6: product cursors survive a split — pagination hands the
/// cursor across the sealed parent into the successor and reassembles
/// the key's sequence exactly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn product_read_follows_split_lineage() {
    let _l = gap_lock().lock().await;
    let store = mem();
    let (state, addr) = http_rig(store).await;
    create_json_stream(addr, "lin").await;
    for n in 0..5 {
        for k in ["ga", "gb"] {
            let body = format!("{{\"k\":\"{k}\",\"n\":{n}}}");
            post_record(addr, "lin", Some(k), body.as_bytes()).await;
        }
    }
    assert!(
        crate::scaler3::execute_split(
            &state,
            &state.deployment.raw_adapter_sref("lin"),
            0,
            0x8000_0000_0000_0000
        )
        .await
    );
    for n in 5..10 {
        for k in ["ga", "gb"] {
            let body = format!("{{\"k\":\"{k}\",\"n\":{n}}}");
            post_record(addr, "lin", Some(k), body.as_bytes()).await;
        }
    }
    let mut ns: Vec<i64> = Vec::new();
    let mut cursor = String::from("beginning");
    for _ in 0..16 {
        let path = format!("/v1/streams/lin/records?routingKey=ga&cursor={cursor}");
        let (st, h, b) = preq(
            addr,
            "GET",
            &path,
            &[("prisma-encryption-key", PRISMA_KEY)],
            b"",
        )
        .await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
        let recs: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
        for r in &recs {
            assert_eq!(r["k"], "ga");
            ns.push(r["n"].as_i64().unwrap());
        }
        cursor = h.get("prisma-next-cursor").unwrap().clone();
        if h.get("prisma-up-to-date").map(String::as_str) == Some("true") {
            break;
        }
    }
    assert_eq!(
        ns,
        (0..10).collect::<Vec<i64>>(),
        "exact per-key order across the split"
    );
    engine_shutdown(&state).await;
}

/// Stage 6: the long-poll transport — a timeout answers 204 with a
/// rearm cursor; a wake serves the new record.
#[expect(
    clippy::disallowed_methods,
    reason = "product long-poll fixture; the parked poll is joined after the waking append; it must be parked concurrently before the append is issued"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn product_long_poll_times_out_and_wakes() {
    let store = mem();
    let (state, addr) = http_rig(store).await;
    create_json_stream(addr, "lp").await;
    post_record(addr, "lp", Some("w"), b"{\"n\":0}").await;
    let (st, h, _) = preq(
        addr,
        "GET",
        "/v1/streams/lp/records?routingKey=w",
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    let cursor = h.get("prisma-next-cursor").unwrap().clone();

    // Timeout: nothing new within waitMs.
    let path = format!("/v1/streams/lp/records:long-poll?routingKey=w&cursor={cursor}&waitMs=200");
    let (st, h, _) = preq(
        addr,
        "GET",
        &path,
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 204);
    assert!(h.contains_key("prisma-next-cursor"));
    assert!(!h.contains_key("stream-next-offset"));

    // Wake: a concurrent append answers the poll with the record.
    let path = format!("/v1/streams/lp/records:long-poll?routingKey=w&cursor={cursor}&waitMs=5000");
    let poll = tokio::spawn(async move {
        preq(
            addr,
            "GET",
            &path,
            &[("prisma-encryption-key", PRISMA_KEY)],
            b"",
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    post_record(addr, "lp", Some("w"), b"{\"n\":1}").await;
    let (st, h, b) = poll.await.unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let recs: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0]["n"], 1);
    assert!(h.contains_key("prisma-next-cursor"));
    engine_shutdown(&state).await;
}

/// Stage 6: cross-key scan — every record at snapshot creation exactly
/// once, later appends excluded, expiry honored, token classes enforced.
#[expect(
    clippy::too_many_lines,
    reason = "snapshot scan scenario; the records at snapshot creation, later appends and expiry form one causal sequence; helper phases would hide which record leaked into or out of the snapshot"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn product_scan_is_snapshot_exact() {
    let store = mem();
    let (state, addr) = http_rig(store).await;
    create_json_stream(addr, "scn").await;
    for (k, n) in [("a", 0), ("a", 1), ("b", 0), ("", 0)] {
        let body = format!("{{\"k\":\"{k}\",\"n\":{n}}}");
        let mut hdrs = vec![("prisma-encryption-key", PRISMA_KEY)];
        if !k.is_empty() {
            hdrs.push(("prisma-routing-key", k));
        }
        let (st, _, _) = preq(
            addr,
            "POST",
            "/v1/streams/scn/records",
            &hdrs,
            body.as_bytes(),
        )
        .await;
        assert_eq!(st, 200);
    }

    // One-page scan: complete, all four records with their keys.
    let (st, h, b) = preq(
        addr,
        "GET",
        "/v1/streams/scn:scan",
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    assert_eq!(
        h.get("prisma-scan-complete").map(String::as_str),
        Some("true")
    );
    assert!(!h.contains_key("prisma-next-scan-cursor"));
    let items: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
    assert_eq!(items.len(), 4);
    let mut seen: Vec<(String, i64)> = items
        .iter()
        .map(|i| {
            (
                i["routingKey"].as_str().unwrap().to_string(),
                i["value"]["n"].as_i64().unwrap(),
            )
        })
        .collect();
    seen.sort();
    assert_eq!(
        seen,
        vec![
            ("".into(), 0),
            ("a".into(), 0),
            ("a".into(), 1),
            ("b".into(), 0)
        ]
    );

    // Paginated scan with a snapshot bound: fat records force pages; a
    // record appended MID-SCAN must not appear.
    let fat = format!("{{\"pad\":\"{}\"}}", "y".repeat(3000));
    for _ in 0..4 {
        post_record(addr, "scn", Some("fat"), fat.as_bytes()).await;
    }
    let (st, h, b) = preq(
        addr,
        "GET",
        "/v1/streams/scn:scan?maxBytes=4096",
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    let mut total: usize = serde_json::from_slice::<Vec<serde_json::Value>>(&b)
        .unwrap()
        .len();
    let mut cursor = h.get("prisma-next-scan-cursor").cloned();
    assert!(cursor.is_some(), "fat records must not fit one 4 KiB page");
    // Mid-scan append: outside the snapshot.
    post_record(addr, "scn", Some("late"), b"{\"late\":true}").await;
    for _ in 0..24 {
        let Some(c) = cursor.clone() else { break };
        let path = format!("/v1/streams/scn:scan?cursor={c}&maxBytes=4096");
        let (st, h, b) = preq(
            addr,
            "GET",
            &path,
            &[("prisma-encryption-key", PRISMA_KEY)],
            b"",
        )
        .await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
        let items: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
        for i in &items {
            assert_ne!(
                i["routingKey"], "late",
                "snapshot must exclude mid-scan appends"
            );
        }
        total += items.len();
        if h.get("prisma-scan-complete").map(String::as_str) == Some("true") {
            cursor = None;
        } else {
            cursor = Some(h.get("prisma-next-scan-cursor").unwrap().clone());
        }
    }
    assert!(cursor.is_none(), "scan must complete");
    assert_eq!(
        total, 8,
        "4 originals + 4 fat, exactly once, no late record"
    );

    // Expired cursor: 410 scan_expired.
    let desc = state
        .registry
        .get(&state.deployment.raw_adapter_sref("scn"))
        .await
        .unwrap()
        .unwrap();
    let epoch = desc.epoch();
    let expired = crate::product_cursor::ScanCursor {
        epoch,
        frontier_next_seg_id: 1,
        live_ends: vec![(0, 8)],
        current_seg_id: 0,
        current_offset: 0,
        expires_at_ms: 1,
    }
    .encode(state.deployment.deployment_tenant(), &skey());
    let path = format!("/v1/streams/scn:scan?cursor={expired}");
    let (st, _, b) = preq(
        addr,
        "GET",
        &path,
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 410, "{}", String::from_utf8_lossy(&b));
    let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(v["error"]["code"], "scan_expired");

    // A key cursor on the scan endpoint: wrong token class.
    let kc = crate::product_cursor::KeyCursor {
        epoch,
        key_hash: crate::crypto::stream_hash("a"),
        seg_id: 0,
        offset: 0,
    }
    .encode(state.deployment.deployment_tenant(), &skey());
    let path = format!("/v1/streams/scn:scan?cursor={kc}");
    let (st, _, _) = preq(
        addr,
        "GET",
        &path,
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 400);
    engine_shutdown(&state).await;
}

/// Each scan-cursor verdict has its own wire answer, pinned so retyping the
/// decoder's refusals cannot swap two of them: identity is judged before
/// expiry (a foreign, expired cursor is invalid, not gone), another token
/// class is named as such, and only an authentic expired snapshot is 410.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn product_scan_answers_each_cursor_verdict() {
    let (state, addr) = http_rig(mem()).await;
    let key = [("prisma-encryption-key", PRISMA_KEY)];
    create_json_stream(addr, "scv").await;
    let epoch = state
        .registry
        .get(&state.deployment.raw_adapter_sref("scv"))
        .await
        .unwrap()
        .unwrap()
        .epoch();
    let mut foreign = epoch;
    foreign[0] ^= 1;
    let tenant = state.deployment.deployment_tenant();
    let expired_scan = |epoch| {
        crate::product_cursor::ScanCursor {
            epoch,
            frontier_next_seg_id: 1,
            live_ends: vec![(0, 1)],
            current_seg_id: 0,
            current_offset: 0,
            expires_at_ms: 1,
        }
        .encode(tenant, &skey())
    };
    // The class byte is judged before any binding, so the key hash is moot.
    let key_cursor = crate::product_cursor::KeyCursor {
        epoch,
        key_hash: [2; 16],
        seg_id: 0,
        offset: 0,
    }
    .encode(tenant, &skey());
    for (cursor, status, code, message) in [
        (
            expired_scan(foreign),
            400,
            "invalid_cursor",
            "invalid scan cursor",
        ),
        (
            key_cursor,
            400,
            "invalid_cursor",
            "cursor is not a scan cursor",
        ),
        (
            expired_scan(epoch),
            410,
            "scan_expired",
            "scan snapshot expired; start a new scan",
        ),
    ] {
        let path = format!("/v1/streams/scv:scan?cursor={cursor}");
        let (st, _, b) = preq(addr, "GET", &path, &key, b"").await;
        let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(
            (
                st,
                v["error"]["code"].as_str(),
                v["error"]["message"].as_str()
            ),
            (status, Some(code), Some(message)),
            "{message}: {}",
            String::from_utf8_lossy(&b)
        );
    }
    engine_shutdown(&state).await;
}

/// Stage 6: scan traverses split lineage — sealed parent + both
/// children, every record exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn product_scan_traverses_split_lineage() {
    let _l = gap_lock().lock().await;
    let store = mem();
    let (state, addr) = http_rig(store).await;
    create_json_stream(addr, "scnlin").await;
    for n in 0..5 {
        for k in ["ga", "gb"] {
            let body = format!("{{\"k\":\"{k}\",\"n\":{n}}}");
            post_record(addr, "scnlin", Some(k), body.as_bytes()).await;
        }
    }
    assert!(
        crate::scaler3::execute_split(
            &state,
            &state.deployment.raw_adapter_sref("scnlin"),
            0,
            0x8000_0000_0000_0000
        )
        .await
    );
    for n in 5..10 {
        for k in ["ga", "gb"] {
            let body = format!("{{\"k\":\"{k}\",\"n\":{n}}}");
            post_record(addr, "scnlin", Some(k), body.as_bytes()).await;
        }
    }
    let mut seen: Vec<(String, i64)> = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..24 {
        let path = match &cursor {
            None => "/v1/streams/scnlin:scan?maxBytes=4096".to_string(),
            Some(c) => format!("/v1/streams/scnlin:scan?cursor={c}&maxBytes=4096"),
        };
        let (st, h, b) = preq(
            addr,
            "GET",
            &path,
            &[("prisma-encryption-key", PRISMA_KEY)],
            b"",
        )
        .await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
        let items: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
        for i in &items {
            seen.push((
                i["routingKey"].as_str().unwrap().to_string(),
                i["value"]["n"].as_i64().unwrap(),
            ));
        }
        if h.get("prisma-scan-complete").map(String::as_str) == Some("true") {
            cursor = None;
            break;
        }
        cursor = Some(h.get("prisma-next-scan-cursor").unwrap().clone());
    }
    assert!(cursor.is_none(), "scan must complete");
    let mut sorted = seen.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(seen.len(), 20, "10 ga + 10 gb exactly once, got {seen:?}");
    assert_eq!(sorted.len(), 20, "duplicates in scan: {seen:?}");
    engine_shutdown(&state).await;
}

/// Stage 6: bytes-stream scan encodes values as base64.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn product_scan_bytes_stream() {
    let store = mem();
    let (state, addr) = http_rig(store).await;
    let (st, _, _) = preq(
        addr,
        "PUT",
        "/v1/streams/scb",
        &[("prisma-encryption-key", PRISMA_KEY)],
        br#"{"format":{"kind":"bytes"}}"#,
    )
    .await;
    assert_eq!(st, 201);
    post_record(addr, "scb", Some("bin"), b"\x00\x01\xffraw").await;
    let (st, h, b) = preq(
        addr,
        "GET",
        "/v1/streams/scb:scan",
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    assert_eq!(
        h.get("prisma-scan-complete").map(String::as_str),
        Some("true")
    );
    let items: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["routingKey"], "bin");
    use base64::Engine;
    let raw = base64::engine::general_purpose::STANDARD
        .decode(items[0]["valueB64"].as_str().unwrap())
        .unwrap();
    assert_eq!(raw, b"\x00\x01\xffraw");
    engine_shutdown(&state).await;
}

/// Record `n` of the floor-pager fixture: exactly 1,000 bytes of JSON text
/// on routing key `key`.
fn floor_record(key: &str, n: u64) -> String {
    let head = format!(r#"{{"c":"{key}","n":{n},"pad":""#);
    format!("{head}{}\"}}", "x".repeat(1000 - head.len() - 2))
}

/// One `records:batch` append of records `from..to` on routing key `key`.
async fn floor_batch(addr: std::net::SocketAddr, key: &str, from: u64, to: u64) {
    let records: Vec<String> = (from..to).map(|n| floor_record(key, n)).collect();
    let body = format!("[{}]", records.join(","));
    let headers = [
        ("prisma-encryption-key", PRISMA_KEY),
        ("prisma-routing-key", key),
    ];
    let path = "/v1/streams/floorpager/records:batch";
    let (st, _, b) = preq(addr, "POST", path, &headers, body.as_bytes()).await;
    assert_eq!(
        st,
        200,
        "batch {key} {from}..{to}: {}",
        String::from_utf8_lossy(&b)
    );
}

/// A keyed product pager at the byte floor (`maxBytes=1` clamps to 4 KiB,
/// four 1,000-byte records) walks a key whose records share pages, sealed
/// into a segment object and unsealed, with another key's page
/// between them. Every read but the last serves exactly four records, so
/// most reads end inside a page, and the next read resumes at the next
/// record: all 110 records come back once, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_product_pager_at_the_byte_floor_resumes_inside_pages() {
    use super::fixture_http::{HttpRigOptions, cold_sealer, http_rig_build};
    let rig = http_rig_build(
        mem(),
        super::fixture_runtime::RigRuntime::first(),
        HttpRigOptions {
            seal: Some(cold_sealer),
            ..Default::default()
        },
    )
    .await;
    let addr = rig.addr;
    let create = [("prisma-encryption-key", PRISMA_KEY)];
    let (st, _, _) = preq(
        addr,
        "PUT",
        "/v1/streams/floorpager",
        &create,
        br#"{"format":{"kind":"json"}}"#,
    )
    .await;
    assert_eq!(st, 201);
    floor_batch(addr, "c1", 0, 40).await;
    floor_batch(addr, "c2", 0, 10).await;
    let sref = rig.state.deployment.raw_adapter_sref("floorpager");
    let desc = rig.state.registry.get(&sref).await.unwrap().unwrap();
    let engine = rig
        .state
        .engine_for(&desc.segment_route_by_id(0).unwrap())
        .await
        .unwrap();
    engine.seal_requested().await.expect("seal");
    let handle = engine.stream_handle(desc.storage_hash()).await.unwrap();
    let absorbed = handle.state.lock().unwrap().durable.absorbed;
    assert_eq!(absorbed, 50, "c1's first page and c2's page are sealed");
    floor_batch(addr, "c1", 40, 110).await;
    let (mut cursor, mut served, mut reads) = (String::from("beginning"), Vec::new(), 0);
    loop {
        reads += 1;
        assert!(reads <= 40, "the pager did not settle");
        let path =
            format!("/v1/streams/floorpager/records?routingKey=c1&cursor={cursor}&maxBytes=1");
        let (st, h, b) = preq(addr, "GET", &path, &create, b"").await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
        let recs: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
        let done = h.get("prisma-up-to-date").map(String::as_str) == Some("true");
        assert!(
            done || recs.len() == 4,
            "read {reads}: {} records",
            recs.len()
        );
        let records = recs
            .iter()
            .map(|r| (r["c"].as_str().map(str::to_owned), r["n"].as_u64()));
        served.extend(records);
        if done {
            break;
        }
        cursor = h.get("prisma-next-cursor").unwrap().clone();
    }
    let expected: Vec<_> = (0..110).map(|n| (Some("c1".to_owned()), Some(n))).collect();
    assert_eq!(served, expected);
    assert_eq!(reads, 28, "110 records, four per read");
    engine_shutdown(&rig.state).await;
    rig.tasks.shutdown(std::time::Duration::from_secs(5)).await;
}

/// Seed a stream with >1,400 archived segments across 12 real archive pages,
/// one >4 KiB record in archived segment 0, and two live segments holding one
/// record each.
async fn seed_archived_1500_stream(
    state: &std::sync::Arc<crate::http::AppState>,
    addr: std::net::SocketAddr,
    name: &str,
) -> (crate::tenant::TenantStreamRef, u32) {
    const MID: u64 = 0x8000_0000_0000_0000;
    create_json_stream(addr, name).await;
    let rec0 = format!(r#"{{"seq":0,"pad":"{}"}}"#, "x".repeat(4_200));
    post_record(addr, name, Some("k0"), rec0.as_bytes()).await;
    let sref = state.deployment.raw_adapter_sref(name);
    let desc = state.registry.get(&sref).await.unwrap().unwrap();
    let (epoch, route) = (desc.stream_epoch.clone(), desc.route_hash().0);
    let mut map = crate::segmap::SegmentMap::initial("", 1);
    let mut live = 0u32;
    for batch in 0..12u32 {
        for r in 0..43u32 {
            let parent_next = u64::from(batch == 0 && r == 0);
            let (a, b) = map.split(live, MID, parent_next, route, route, 2).unwrap();
            live = map.merge(a, b, 0, 0, route, 2).unwrap();
        }
        let snap = map.clone();
        state
            .registry
            .cas_update(&sref, |d| {
                d.segments = Some(snap.clone());
                true
            })
            .await
            .unwrap();
        state.registry.invalidate(&sref);
        assert!(
            state
                .registry
                .archive_lineage(&sref, &epoch)
                .await
                .unwrap()
                .is_some()
        );
        map = state
            .registry
            .get(&sref)
            .await
            .unwrap()
            .unwrap()
            .segments
            .clone()
            .unwrap();
    }
    let (live_lo, _) = map.split(live, MID, 0, route, route, 2).unwrap();
    state
        .registry
        .cas_update(&sref, |d| {
            d.segments = Some(map.clone());
            true
        })
        .await
        .unwrap();
    state.registry.invalidate(&sref);
    let low_key = (0u32..)
        .map(|n| format!("lo{n}"))
        .find(|k| crate::registry::StreamDesc::key_point(k) < MID)
        .unwrap();
    let high_key = (0u32..)
        .map(|n| format!("hi{n}"))
        .find(|k| crate::registry::StreamDesc::key_point(k) >= MID)
        .unwrap();
    post_record(addr, name, Some(&low_key), br#"{"seq":1}"#).await;
    post_record(addr, name, Some(&high_key), br#"{"seq":2}"#).await;
    (sref, live_lo)
}

/// Astra #7 / edge change #309: a stream with >1,400 archived segments
/// paginates `:scan` cleanly with a bounded V3 cursor and preserves the
/// snapshot's `live_ends` bound even if a live segment seals mid-scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn product_scan_stays_bounded_and_preserves_live_ends_past_1400_segments() {
    const MID: u64 = 0x8000_0000_0000_0000;
    let (state, addr) = http_rig(mem()).await;
    let (sref, live_lo) = seed_archived_1500_stream(&state, addr, "scan-1500").await;
    state.registry.invalidate(&sref);
    let desc = state.registry.get(&sref).await.unwrap().unwrap();
    assert!(
        desc.segments.as_ref().unwrap().next_seg_id > 1_400 && desc.archive_pages().len() >= 12
    );
    let key_hdr = [("prisma-encryption-key", PRISMA_KEY)];
    let (st, hdrs, body) = preq(
        addr,
        "GET",
        "/v1/streams/scan-1500:scan?maxBytes=4096",
        &key_hdr,
        b"",
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
    let parse_seqs = |b: &[u8]| -> Vec<u64> {
        serde_json::from_slice::<Vec<serde_json::Value>>(b)
            .unwrap()
            .iter()
            .map(|r| r["value"]["seq"].as_u64().unwrap())
            .collect()
    };
    let mut seqs = parse_seqs(&body);
    let mut cursor = hdrs
        .get("prisma-next-scan-cursor")
        .expect("page 1 cursor")
        .clone();
    assert!(
        cursor.len() < 4_096,
        "V3 cursor must stay bounded, got {}",
        cursor.len()
    );
    // Append past T0 to live_lo and seal it via split before resuming the scan.
    let low_key = (0u32..)
        .map(|n| format!("lo{n}"))
        .find(|k| crate::registry::StreamDesc::key_point(k) < MID)
        .unwrap();
    post_record(addr, "scan-1500", Some(&low_key), br#"{"seq":99}"#).await;
    assert!(crate::scaler3::execute_split(&state, &sref, live_lo, MID / 2).await);
    let mut completed = false;
    for _ in 0..16 {
        let path = format!("/v1/streams/scan-1500:scan?maxBytes=4096&cursor={cursor}");
        let (st, hdrs, body) = preq(addr, "GET", &path, &key_hdr, b"").await;
        assert_eq!(
            st,
            200,
            "page resume failed: {}",
            String::from_utf8_lossy(&body)
        );
        seqs.extend(parse_seqs(&body));
        if hdrs.get("prisma-scan-complete").map(String::as_str) == Some("true") {
            completed = true;
            break;
        }
        cursor = hdrs
            .get("prisma-next-scan-cursor")
            .expect("next cursor")
            .clone();
        assert!(cursor.len() < 4_096, "bounded cursor, got {}", cursor.len());
    }
    assert!(completed, "scan must complete within 16 pages");
    assert_eq!(
        seqs,
        vec![0, 1, 2],
        "exact T0 snapshot, excluding post-T0 99"
    );
    engine_shutdown(&state).await;
}
