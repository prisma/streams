//! Unit tests for `product::append_body` under `product::tests::`.
#![cfg(test)]

use std::sync::Arc;

use axum::http::StatusCode;
use bytes::Bytes;

use super::super::append_body::{parse_append_body, strict_query_inner};
use super::desc_with;
use crate::registry::StreamDesc;
use crate::usage::UsageService;

fn desc_with_type(content_type: &str) -> StreamDesc {
    let mut persisted = desc_with("ab", &"11".repeat(16)).to_persisted();
    persisted.content_type = content_type.to_string();
    StreamDesc::try_from(persisted).unwrap()
}

fn usage_with(bytes_per_sec: f64, recs_per_sec: f64) -> UsageService {
    let limits = crate::config::AdmissionConfig {
        limit_bytes_per_sec: bytes_per_sec,
        limit_recs_per_sec: recs_per_sec,
        limit_burst_secs: 1.0,
        ..Default::default()
    };
    UsageService::new(&limits, Arc::new(crate::runtime::ManualClock::at(0)))
}

#[test]
fn parse_append_body_preparses_json_arrays_batches_and_fallbacks() {
    let desc = desc_with_type("application/json");
    let usage = usage_with(1_000.0, 100.0);

    let obj = parse_append_body(
        &usage,
        &desc,
        &Bytes::from_static(b" { \"a\" : 1 } "),
        false,
    )
    .ok()
    .unwrap();
    assert_eq!(obj.wire, Bytes::from_static(br#"{"a":1}"#));
    assert_eq!(obj.count, 1);
    assert_eq!(obj.entries, Some(vec![Bytes::from_static(br#"{"a":1}"#)]));
    assert!(obj.over_capacity.is_none());

    let arr = parse_append_body(&usage, &desc, &Bytes::from_static(b"[1, 2]"), false)
        .ok()
        .unwrap();
    assert_eq!(arr.wire, Bytes::from_static(b"[[1,2]]"));
    assert_eq!(arr.entries, Some(vec![Bytes::from_static(b"[1,2]")]));

    let batch = parse_append_body(
        &usage,
        &desc,
        &Bytes::from_static(b"[ 1 , {\"x\":2} ]"),
        true,
    )
    .ok()
    .unwrap();
    assert_eq!(batch.count, 2);
    assert_eq!(
        batch.entries,
        Some(vec![
            Bytes::from_static(b"1"),
            Bytes::from_static(br#"{"x":2}"#),
        ])
    );

    let raw_desc = desc_with_type("application/octet-stream");
    let raw = parse_append_body(&usage, &raw_desc, &Bytes::from_static(b"abc"), false)
        .ok()
        .unwrap();
    assert_eq!(raw.wire, Bytes::from_static(b"abc"));
    assert_eq!(raw.entries, Some(vec![Bytes::from_static(b"abc")]));

    // Out-of-range float is valid RawValue JSON but rejected by ValidJson -> None fallback.
    let tight = usage_with(4.0, 0.5);
    let fallback = parse_append_body(&tight, &desc, &Bytes::from_static(b"1e400"), false)
        .ok()
        .unwrap();
    assert_eq!(fallback.wire, Bytes::from_static(b"[1e400]"));
    assert_eq!(fallback.entries, None);
    assert!(fallback.over_capacity.is_some());

    // Batch ceiling boundary: 10,000 accepted; 10,001 and 10,002 rejected with 400.
    let batch_of = |n: usize| {
        let mut buf = String::with_capacity(n * 2 + 2);
        buf.push('[');
        for i in 0..n {
            if i > 0 {
                buf.push(',');
            }
            buf.push('1');
        }
        buf.push(']');
        Bytes::from(buf)
    };
    let big_usage = usage_with(100_000.0, 100_000.0);
    let at_max = parse_append_body(&big_usage, &desc, &batch_of(10_000), true)
        .ok()
        .unwrap();
    assert_eq!(at_max.count, 10_000);
    assert_eq!(
        parse_append_body(&big_usage, &desc, &batch_of(10_001), true)
            .err()
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        parse_append_body(&big_usage, &desc, &batch_of(10_002), true)
            .err()
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test(crate = "crate::test_rt")]
async fn strict_query_inner_validates_decodes_and_rejects_duplicates() {
    assert!(strict_query_inner("", &["limit"]).ok().unwrap().is_empty());
    let ok = strict_query_inner(
        "limit=10&=ignored&cursor=a%20b&bare",
        &["limit", "cursor", "bare"],
    )
    .ok()
    .unwrap();
    assert_eq!(ok.get("limit").map(String::as_str), Some("10"));
    assert_eq!(ok.get("cursor").map(String::as_str), Some("a b"));
    assert_eq!(ok.get("bare").map(String::as_str), Some(""));

    let unknown = strict_query_inner("bad=1", &["limit"]).err().unwrap();
    assert_eq!(unknown.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(unknown.into_body(), 1 << 16)
        .await
        .unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("unknown_parameter"), "{text}");

    let dup = strict_query_inner("limit=1&limit=2&limit=3", &["limit"])
        .err()
        .unwrap();
    assert_eq!(dup.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(dup.into_body(), 1 << 16)
        .await
        .unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("duplicate_parameter"), "{text}");
    assert!(text.contains("given 3 times"), "{text}");
}
