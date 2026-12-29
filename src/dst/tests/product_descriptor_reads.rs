//! A product handler's own descriptor read (NEXT-WORK item 3's remainder,
//! edge change #64): a store failure is retryable, corruption is not.
use super::fixture_http::{engine_shutdown, http_rig};
use super::fixture_requests::{PRISMA_KEY, preq};
use super::fixture_storage::mem;

/// Every product route whose handler reads the descriptor itself: metadata,
/// seal, scan, append and the keyed read.
const ROUTES: [(&str, &str, &[u8]); 5] = [
    ("GET", "/v1/streams/typed-product-read", b""),
    ("POST", "/v1/streams/typed-product-read:seal", b"{}"),
    ("GET", "/v1/streams/typed-product-read:scan", b""),
    (
        "POST",
        "/v1/streams/typed-product-read/records",
        br#"{"n":1}"#,
    ),
    ("GET", "/v1/streams/typed-product-read/records", b""),
];

/// What a route answered: status, error code, retryable, Retry-After.
async fn answer(
    addr: std::net::SocketAddr,
    (method, path, body): (&str, &str, &[u8]),
) -> (u16, String, bool, Option<String>) {
    let (status, headers, bytes) = preq(
        addr,
        method,
        path,
        &[("prisma-encryption-key", PRISMA_KEY)],
        body,
    )
    .await;
    let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    (
        status,
        error["error"]["code"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
        error["error"]["retryable"].as_bool().unwrap_or_default(),
        headers.get("retry-after").cloned(),
    )
}

/// A store failure on a product handler's own descriptor read answers 503
/// `temporarily_unavailable`, retryable, with `Retry-After: 1`: nothing was
/// read or written for the request, so the SDK's retry is right. A stored
/// descriptor that does not decode stays a fail-closed 500 that is not
/// retryable, since a retry reads the same bytes. Red before: both answered
/// 500 `internal` `retryable: true`, which the SDK does not retry, for a
/// store blip, and invited retries of corruption.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_product_descriptor_read_the_store_fails_is_retryable_and_corruption_is_not() {
    use object_store::ObjectStoreExt;
    let (state, addr) = http_rig(mem()).await;
    let name = "typed-product-read";
    let (status, _, _) = preq(
        addr,
        "PUT",
        "/v1/streams/typed-product-read",
        &[("prisma-encryption-key", PRISMA_KEY)],
        br#"{"format":{"kind":"json"}}"#,
    )
    .await;
    assert_eq!(status, 201);
    for route in ROUTES {
        state.registry.fail_next_get(name);
        assert_eq!(
            answer(addr, route).await,
            (
                503,
                "temporarily_unavailable".into(),
                true,
                Some("1".into())
            ),
            "{} {}",
            route.0,
            route.1
        );
    }
    let sref = state.deployment.raw_adapter_sref(name);
    let path = object_store::path::Path::from(format!(
        "registry/v5/containers/{}/streams/{}.json",
        crate::crypto::hex(sref.project_id().as_bytes()),
        crate::crypto::hex(name.as_bytes())
    ));
    state
        .data_store
        .put(&path, bytes::Bytes::from_static(b"{ not json").into())
        .await
        .unwrap();
    state.registry.invalidate(&sref);
    for route in ROUTES {
        let (status, code, retryable, retry_after) = answer(addr, route).await;
        assert_eq!(
            (status, retryable, retry_after),
            (500, false, None),
            "{} {}: {code}",
            route.0,
            route.1
        );
    }
    engine_shutdown(&state).await;
}

/// A tombstoned (`deleted = true`) descriptor in the registry must be
/// rejected by `resolve_live_desc` as `404 not_found` across metadata,
/// append, and seal routes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn product_routes_reject_tombstoned_descriptors_as_not_found() {
    let (state, addr) = http_rig(mem()).await;
    let (status, _, _) = preq(
        addr,
        "PUT",
        "/v1/streams/typed-product-read",
        &[("prisma-encryption-key", PRISMA_KEY)],
        br#"{"format":{"kind":"json"}}"#,
    )
    .await;
    assert_eq!(status, 201);
    let sref = state.deployment.raw_adapter_sref("typed-product-read");
    state
        .registry
        .cas_update(&sref, |d| {
            d.deleted = true;
            true
        })
        .await
        .unwrap();
    state.registry.invalidate(&sref);
    for route in [ROUTES[0], ROUTES[1], ROUTES[3]] {
        assert_eq!(
            answer(addr, route).await,
            (404, "not_found".into(), false, None),
            "{} {}",
            route.0,
            route.1
        );
    }
    engine_shutdown(&state).await;
}

/// Pins `internal_segment_scan` inside the `product` mutation owner's test
/// slice so replacing the handler with `Default::default()` (`200 OK`) is
/// caught.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn internal_segment_scan_refuses_missing_headers() {
    let (state, addr) = http_rig(mem()).await;
    let (status, _, _) = preq(addr, "GET", "/v1/internal/segment-scan/missing", &[], b"").await;
    assert_eq!(status, 401);
    engine_shutdown(&state).await;
}
