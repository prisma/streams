#![cfg(test)]

use axum::http::Method;

use super::{appends, carries_body, query_on_cell};

/// A shared cell's projects (`CONTAINER_SHARE_K`).
const SHARED: u64 = 8;

#[test]
fn a_shared_cells_records_read_without_max_bytes_is_served_one_mib() {
    let get = &Method::GET;
    assert_eq!(
        query_on_cell(SHARED, get, "orders/records", ""),
        "maxBytes=1048576"
    );
    assert_eq!(
        query_on_cell(SHARED, get, "orders/records:long-poll", "offset=5"),
        "offset=5&maxBytes=1048576"
    );
    assert_eq!(
        query_on_cell(2, get, "orders/records", ""),
        "maxBytes=1048576",
        "two projects make a shared cell"
    );
}

#[test]
fn a_query_is_kept_as_sent_off_a_shared_cells_default_records_read() {
    let get = &Method::GET;
    assert_eq!(
        query_on_cell(1, get, "orders/records", "offset=5"),
        "offset=5",
        "a dedicated cell"
    );
    assert_eq!(
        query_on_cell(SHARED, get, "orders/records", "maxBytes=4096"),
        "maxBytes=4096",
        "a read that names its page"
    );
    assert_eq!(
        query_on_cell(SHARED, &Method::POST, "orders/records", ""),
        "",
        "an append"
    );
    for (path, query) in [
        ("orders/records:sse", "offset=5"),
        ("orders", ""),
        ("orders:scan", ""),
    ] {
        assert_eq!(query_on_cell(SHARED, get, path, query), query, "{path}");
    }
}

#[test]
fn only_a_records_append_single_or_batch_appends() {
    assert!(appends(&Method::POST, "orders/records"));
    assert!(appends(&Method::POST, "orders/records:batch"));
    for (method, path) in [
        (Method::GET, "orders/records"),
        (Method::PUT, "orders"),
        (Method::POST, "orders:seal"),
        (Method::POST, "orders/consumers/c1:pull"),
        (Method::POST, "orders/nowhere"),
    ] {
        assert!(!appends(&method, path), "{method} {path}");
    }
}

/// Only a `POST` or a `PUT` has its body buffered under the project's
/// memory line, and so only they can be shed before their body is read
/// (fair shedding's blame or the RSS write gate); every other method's
/// body is dropped unpolled and the request goes on to its handler.
#[test]
fn only_a_post_or_a_put_carries_a_body() {
    assert!(carries_body(&Method::POST));
    assert!(carries_body(&Method::PUT));
    for method in [
        Method::GET,
        Method::HEAD,
        Method::DELETE,
        Method::PATCH,
        Method::OPTIONS,
    ] {
        assert!(!carries_body(&method), "{method}");
    }
}

/// A read whose first sealed chunk was refused after its wait answers as
/// admission does: the instance's refusal 503 `read_memory_busy`, the
/// project's 429 `container_memory_pressure`, both `retry-after: 1`.
#[tokio::test(crate = "crate::test_rt")]
async fn a_refused_first_chunk_answers_as_admission_does() {
    use crate::admission::read_memory::ReadRefusal;
    for (refusal, status, code) in [
        (ReadRefusal::Instance, 503u16, "read_memory_busy"),
        (ReadRefusal::Project, 429, "container_memory_pressure"),
    ] {
        let response = super::refusal_response(refusal);
        assert_eq!(response.status().as_u16(), status, "{refusal:?}");
        assert_eq!(
            response
                .headers()
                .get("retry-after")
                .map(|v| v.to_str().unwrap()),
            Some("1"),
            "{refusal:?}"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], code, "{refusal:?}");
    }
}

/// Edge change #329: a transient catalog store failure maps to retryable
/// `503 catalog_unavailable` with `Retry-After: 1`, whereas a corrupt
/// descriptor fails closed with non-retryable `500 internal` and no
/// `Retry-After`.
#[tokio::test(crate = "crate::test_rt")]
async fn catalog_error_response_separates_transient_503_from_corrupt_500() {
    let transient = object_store::Error::Generic {
        store: "registry",
        source: "catalog page deadline exceeded".into(),
    };
    let corrupt = object_store::Error::Generic {
        store: "registry",
        source: Box::new(crate::registry::cache::CorruptDescriptor(
            "bad descriptor".into(),
        )),
    };
    for (err, status, retry, code, retryable) in [
        (&transient, 503u16, Some("1"), "catalog_unavailable", true),
        (&corrupt, 500u16, None, "internal", false),
    ] {
        let response = super::catalog_error_response(err);
        assert_eq!(response.status().as_u16(), status);
        assert_eq!(
            response
                .headers()
                .get("retry-after")
                .map(|v| v.to_str().unwrap()),
            retry
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], code);
        assert_eq!(body["error"]["retryable"], retryable);
    }
}
