#![cfg(test)]

use super::{FailureClass, QueueFailure, StatusCode, failure_response, header};
use crate::application::queues::fail;
use crate::native_queue::NqRefusal;

#[tokio::test(crate = "crate::test_rt")]
async fn a_moved_native_queue_asks_for_one_second() {
    let message = "shard fenced/moved; retry";
    let response = failure_response(NqRefusal::Internal(message.into()).into());
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let (parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, 1024).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"]["code"], "queue_unavailable");
    assert_eq!(body["error"]["retryable"], true);
    assert_eq!(body["error"]["message"], message);
    assert_eq!(
        parts
            .headers
            .get(header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok()),
        Some("1")
    );
}

#[test]
fn only_retryable_native_queue_unavailability_gains_a_default_delay() {
    let unavailable = || fail(FailureClass::Unavailable, "queue_unavailable", "refused");
    for secs in [0, 5] {
        let response = failure_response(QueueFailure {
            retry_after: Some(secs),
            ..unavailable()
        });
        assert_eq!(response.headers()[header::RETRY_AFTER], secs.to_string());
    }
    for failure in [
        QueueFailure {
            retryable: false,
            ..unavailable()
        },
        QueueFailure {
            class: FailureClass::Internal,
            ..unavailable()
        },
        fail(
            FailureClass::Unavailable,
            "queue_timeout",
            "outcome unknown",
        ),
        fail(
            FailureClass::Unavailable,
            "claim_read_failed",
            "read failed",
        ),
    ] {
        let response = failure_response(failure);
        assert_eq!(response.headers().get(header::RETRY_AFTER), None);
    }
}

#[test]
fn a_stream_consumer_with_the_same_error_code_keeps_its_retry_schedule() {
    use crate::application::consumer::{ConsumerFailure, FailureClass};
    let response = super::super::consumer_failure_response(ConsumerFailure {
        class: FailureClass::Unavailable,
        code: "queue_unavailable",
        message: "refused".into(),
        retryable: true,
        details: None,
        version: None,
        owner: None,
        auth: None,
        deletion_debt: None,
    });
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers().get(header::RETRY_AFTER), None);
}
