//! The product's JSON success answers that no cache may store and no handler
//! module of their own builds, a consumer's (WIRE-MATRIX §2.12) among them. `json_ok`
//! (`src/product.rs`) builds the same 200 without `Cache-Control` for the
//! answers the matrix lists without it: the two usage routes (§2.19, §2.21)
//! and the fleet-internal receivers. `retry_unavailable` gives every product
//! 503 `temporarily_unavailable` and 409 `not_stream_owner` its retry hint.
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};

/// The answer of a browser's preflight on the product surface (WIRE-MATRIX
/// §2.0). Authorization is a forbidden-wildcard request header: a browser does
/// not treat `*` as covering it, so a bearer request fails its preflight unless
/// the list names it.
pub(super) fn preflight() -> Response {
    let headers = [
        ("access-control-allow-origin", "*"),
        (
            "access-control-allow-methods",
            "GET, PUT, POST, DELETE, OPTIONS",
        ),
        (
            "access-control-allow-headers",
            "authorization, content-type, prisma-encryption-key, \
             prisma-routing-key, producer-id, producer-epoch, producer-seq, \
             if-none-match",
        ),
        ("access-control-expose-headers", "*"),
        ("access-control-max-age", "600"),
    ];
    (StatusCode::NO_CONTENT, headers).into_response()
}

/// 200 with `value` as JSON and `Cache-Control: no-store`.
pub(super) fn json_ok_no_store(value: &serde_json::Value) -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        value.to_string(),
    )
        .into_response()
}

/// A product 503 `temporarily_unavailable`, `catalog_unavailable` or
/// `registry_unavailable` asks for a retry after one second unless its answer
/// already states a delay (edge changes #64, #178 and #329): the SDK rides
/// through a restart or store blip only on a 503 that carries `Retry-After`
/// (#177). So does a product 409 `not_stream_owner` (edge change #264): it is
/// decided before any write, and the SDK sends it again within its attempts.
/// Any other answer passes unchanged.
pub(super) fn retry_unavailable(code: &str, mut response: Response) -> Response {
    let asks = match code {
        "temporarily_unavailable" | "catalog_unavailable" | "registry_unavailable" => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        "not_stream_owner" => StatusCode::CONFLICT,
        _ => return response,
    };
    if response.status() == asks {
        let headers = response.headers_mut();
        headers
            .entry(header::RETRY_AFTER)
            .or_insert(HeaderValue::from_static("1"));
    }
    response
}

#[cfg(test)]
mod tests {
    use axum::response::Response;

    use crate::application::append::{AppendCode, AppendFailure, FailureClass};
    use crate::application::read::ReadFailure;
    use crate::application::read_remote::RemoteSpanError;
    use crate::shard_directory::ResolveError;

    async fn wire(response: Response) -> (u16, Option<String>, String) {
        let status = response.status().as_u16();
        let retry = response.headers().get("retry-after");
        let retry = retry.map(|v| v.to_str().unwrap().to_string());
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
        let body: serde_json::Value = serde_json::from_slice(&body.unwrap()).unwrap();
        (
            status,
            retry,
            body["error"]["code"].as_str().unwrap().to_string(),
        )
    }

    /// Edge change #178's header is for a 503 `temporarily_unavailable`,
    /// and #264's for a 409 `not_stream_owner`: a 503 with any other code
    /// (`outcome_unknown` above all, which the SDK must never resend), a 409
    /// with any other code, and either code under any other status pass
    /// unchanged.
    #[test]
    fn only_a_503_temporarily_unavailable_or_a_409_not_stream_owner_gains_retry_after() {
        use axum::http::StatusCode;
        use axum::response::IntoResponse;
        let answer = |status: StatusCode| (status, "{}").into_response();
        let retry = |r: &Response| {
            r.headers()
                .get("retry-after")
                .map(|v| v.to_str().unwrap().to_string())
        };
        let cases = [
            (
                "temporarily_unavailable",
                StatusCode::SERVICE_UNAVAILABLE,
                Some("1"),
            ),
            (
                "catalog_unavailable",
                StatusCode::SERVICE_UNAVAILABLE,
                Some("1"),
            ),
            (
                "registry_unavailable",
                StatusCode::SERVICE_UNAVAILABLE,
                Some("1"),
            ),
            ("outcome_unknown", StatusCode::SERVICE_UNAVAILABLE, None),
            (
                "temporarily_unavailable",
                StatusCode::INTERNAL_SERVER_ERROR,
                None,
            ),
            (
                "catalog_unavailable",
                StatusCode::INTERNAL_SERVER_ERROR,
                None,
            ),
            (
                "registry_unavailable",
                StatusCode::INTERNAL_SERVER_ERROR,
                None,
            ),
            ("outcome_unknown", StatusCode::INTERNAL_SERVER_ERROR, None),
            ("not_stream_owner", StatusCode::CONFLICT, Some("1")),
            ("not_ring_owner", StatusCode::CONFLICT, None),
            ("sealed", StatusCode::CONFLICT, None),
            ("not_stream_owner", StatusCode::SERVICE_UNAVAILABLE, None),
        ];
        for (code, status, want) in cases {
            let got = super::retry_unavailable(code, answer(status));
            assert_eq!(
                (code, status.as_u16(), retry(&got).as_deref()),
                (code, status.as_u16(), want)
            );
        }
    }

    /// Edge change #178: every product read 503 `temporarily_unavailable`
    /// (a shard opening or failing to open here, a peer read that failed)
    /// carries `Retry-After: 1`, so the SDK's restart ride-through (#177)
    /// covers reads as it covers appends.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_read_temporarily_unavailable_asks_for_a_retry_after_one_second() {
        let opening = ResolveError::Opening {
            prefix: "000".into(),
            code: "shard_opening",
            retry_after_secs: 3,
        };
        let open_failed = ResolveError::OpenFailed {
            prefix: "000".into(),
            error: "x".into(),
        };
        let remote = RemoteSpanError::Transport("reset".into());
        for failure in [
            ReadFailure::Resolve(opening),
            ReadFailure::Resolve(open_failed),
            ReadFailure::Remote(remote),
        ] {
            let response = super::super::render_product_read_failure(failure);
            let want = (503, Some("1".to_string()), "temporarily_unavailable".into());
            assert_eq!(wire(response).await, want);
        }
        // Another retryable 503 is not given a delay it never stated.
        let response = super::super::render_product_read_failure(ReadFailure::Creating);
        assert_eq!(wire(response).await, (503, None, "creating".into()));
    }

    /// Edge change #259: a read its shard's engine stopped serving under is
    /// the product's 503 `temporarily_unavailable` with `Retry-After: 1`.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_read_its_engine_stopped_under_asks_for_a_retry_after_one_second() {
        let closed = crate::application::read::StorageFailure::EngineClosed("closed".into());
        let failure = ReadFailure::Storage(closed);
        let response = super::super::render_product_read_failure(failure);
        let want = (503, Some("1".to_string()), "temporarily_unavailable".into());
        assert_eq!(wire(response).await, want);
    }

    /// Edge change #264: every product `409 not_stream_owner` (an append's,
    /// a consumer's, a queue's) asks for a retry after one second beside its
    /// replay target, since it is decided before any write.
    #[tokio::test(crate = "crate::test_rt")]
    async fn every_not_stream_owner_asks_for_a_retry_after_one_second() {
        use crate::application::{consumer, queues};
        let owner = Some("streams-2".to_string());
        let mut append = AppendFailure::new(FailureClass::Conflict, AppendCode::NotOwner, "x");
        append.owner = owner.clone();
        let consumer = consumer::ConsumerFailure {
            class: consumer::FailureClass::Conflict,
            code: "not_stream_owner",
            message: "x".into(),
            retryable: true,
            owner: owner.clone(),
            auth: None,
        };
        let mut queue = queues::fail(queues::FailureClass::Conflict, "not_stream_owner", "x");
        queue.retryable = true;
        queue.owner = owner;
        for response in [
            super::super::render_product_append_error(append),
            super::super::consumers::failed(consumer),
            super::super::queues::failure_response(queue),
        ] {
            let replay = response.headers().get("streams-replay-to").cloned();
            assert_eq!(
                replay.as_ref().map(|v| v.to_str().unwrap()),
                Some("streams-2")
            );
            let want = (409, Some("1".to_string()), "not_stream_owner".into());
            assert_eq!(wire(response).await, want);
        }
    }

    /// Edge change #264, amendment A3: a product read (the record read, its
    /// cursor read and `:scan` share the renderer) of a shard another
    /// instance owns answers the product's `409 not_stream_owner`, retryable,
    /// with its replay target and `Retry-After: 1`, as an append does.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_read_of_another_instances_shard_answers_not_stream_owner_with_retry_after() {
        let not_owner = ResolveError::NotOwner {
            prefix: "000".into(),
            owner: "streams-2".into(),
        };
        let response = super::super::render_product_read_failure(ReadFailure::Resolve(not_owner));
        let replay = response.headers().get("streams-replay-to").cloned();
        assert_eq!(
            replay.as_ref().map(|v| v.to_str().unwrap()),
            Some("streams-2")
        );
        let want = (409, Some("1".to_string()), "not_stream_owner".into());
        assert_eq!(wire(response).await, want);
    }

    /// An append refused `temporarily_unavailable` with no delay of its own
    /// asks for one second; a stated delay is kept.
    #[tokio::test(crate = "crate::test_rt")]
    async fn an_append_temporarily_unavailable_asks_for_a_retry() {
        let bare = || AppendFailure::new(FailureClass::Unavailable, AppendCode::Internal, "x");
        let response = super::super::render_product_append_error(bare());
        let want = (503, Some("1".to_string()), "temporarily_unavailable".into());
        assert_eq!(wire(response).await, want);
        let response = super::super::render_product_append_error(bare().retry(5));
        let want = (503, Some("5".to_string()), "temporarily_unavailable".into());
        assert_eq!(wire(response).await, want);
    }

    #[test]
    fn preflight_answers_no_content_with_cors_headers() {
        let response = super::preflight();
        assert_eq!(response.status(), axum::http::StatusCode::NO_CONTENT);
        let h = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
        };
        assert_eq!(h("access-control-allow-origin"), "*");
        assert!(h("access-control-allow-methods").contains("OPTIONS"));
        assert!(h("access-control-allow-headers").contains("authorization"));
        assert_eq!(h("access-control-expose-headers"), "*");
        assert_eq!(h("access-control-max-age"), "600");
    }
}
