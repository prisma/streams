//! A consumer's calls on a segment its home instance does not own (A2,
//! `application::consumer::walk`): `POST /v1/internal/segment-receive`,
//! `segment-settle` and `segment-ready`, each under its own operation.
//!
//! The home instance holds the consumer's record and chooses the order; the
//! segment's owner holds the records and the committer, so it runs the
//! Receive (coverage read, leases, dead-letter handoff, message encoding)
//! and the Settle, and holds a waiting pull's readiness request until its
//! segment shows the consumer something new. Each request is bound to an
//! incarnation and a segment like every fleet-internal call, is served
//! strictly from local ownership (a non-owner answers 409 +
//! `Streams-Replay-To` and opens nothing) and never relays again. The
//! consumer's generation is fenced by the segment's own queue state, so a
//! request for a deleted generation is refused there.
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};

use super::super::AppState;
use super::InternalOperation;
use crate::application::consumer_remote::{ReadyRequest, ReceiveRequest, SettleRequest};
use crate::registry::StreamDesc;

/// What every one of these calls resolves first: the incarnation's whole
/// lineage view and the segment the request is bound to.
struct Bound {
    desc: StreamDesc,
    seg_id: u32,
}

/// `addressed` is the stream the request's path and project header name,
/// or the refusal of a malformed address; it is looked at only once the
/// operation is authorized.
async fn bound(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    addressed: Result<crate::tenant::TenantStreamRef, Response>,
    operation: InternalOperation,
) -> Result<Bound, Box<Response>> {
    if !super::super::fleet_operation_authorized(state, headers, operation) {
        return Err(Box::new(super::super::internal_unauthorized()));
    }
    let sref = addressed.map_err(Box::new)?;
    let refused =
        |status, code, message: &str| Box::new(super::super::err_resp(status, code, message));
    let desc = match state.registry.get(&sref).await {
        Ok(Some(desc)) => desc,
        Ok(None) => {
            return Err(refused(
                StatusCode::NOT_FOUND,
                "not_found",
                "stream not found",
            ));
        }
        Err(error) => {
            let unavailable = StatusCode::SERVICE_UNAVAILABLE;
            return Err(refused(
                unavailable,
                "temporarily_unavailable",
                &error.to_string(),
            ));
        }
    };
    let (desc, seg_id) = match super::super::verify_internal_target(&desc, headers) {
        Ok((seg_id, _)) if desc.segment_route_by_id(seg_id).is_some() => (desc, seg_id),
        Ok((seg_id, _)) if !desc.archive_pages().is_empty() => {
            let scope = crate::registry::replaced::lineage_archive::LineageScope::segment(seg_id);
            let view = state
                .registry
                .lineage_view(desc, scope)
                .await
                .map_err(|e| {
                    refused(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "temporarily_unavailable",
                        &e.to_string(),
                    )
                })?;
            (view, seg_id)
        }
        Ok((seg_id, _)) => (desc, seg_id),
        Err(stale)
            if stale.status() == StatusCode::CONFLICT && !desc.archive_pages().is_empty() =>
        {
            let scope = crate::registry::replaced::lineage_archive::LineageScope::ALL;
            let view = state
                .registry
                .lineage_view(desc, scope)
                .await
                .map_err(|e| {
                    refused(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "temporarily_unavailable",
                        &e.to_string(),
                    )
                })?;
            let (seg_id, _) =
                super::super::verify_internal_target(&view, headers).map_err(Box::new)?;
            (view, seg_id)
        }
        Err(stale) => return Err(Box::new(stale)),
    };
    Ok(Bound { desc, seg_id })
}

/// The stream key a call that reads records carries, checked against the
/// incarnation.
fn key_of(
    headers: &HeaderMap,
    desc: &StreamDesc,
) -> Result<crate::crypto::StreamKey, Box<Response>> {
    let raw = headers.get("stream-encryption-key");
    let raw = raw.and_then(|value| value.to_str().ok());
    match super::super::check_key(raw, desc) {
        super::super::KeyCheck::Ok(key, _) => Ok(key),
        _ => {
            let refused = super::super::err_resp(StatusCode::FORBIDDEN, "wrong_key", "key");
            Err(Box::new(refused))
        }
    }
}

/// A consumer failure as a relayed call answers it: its class as the
/// status, its code and message in the error body, and the owner an
/// ownership refusal names in `Streams-Replay-To`, which the caller's one
/// redirect follows.
fn refused(failure: &crate::application::consumer::ConsumerFailure) -> Response {
    use crate::application::consumer::FailureClass as Class;
    let status = match failure.class {
        Class::Invalid => StatusCode::BAD_REQUEST,
        Class::Denied => StatusCode::FORBIDDEN,
        Class::Missing => StatusCode::NOT_FOUND,
        Class::Conflict => StatusCode::CONFLICT,
        Class::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        Class::Internal => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let mut response = super::super::err_resp(status, failure.code, &failure.message);
    let owner = failure.owner.as_deref();
    if let Some(owner) = owner.and_then(|owner| axum::http::HeaderValue::from_str(owner).ok()) {
        response.headers_mut().insert("streams-replay-to", owner);
    }
    response
}

fn answer<T: serde::Serialize>(
    outcome: Result<T, crate::application::consumer::ConsumerFailure>,
) -> Response {
    match outcome {
        Ok(done) => Json(done).into_response(),
        Err(failure) => refused(&failure),
    }
}

pub(super) async fn segment_receive(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ReceiveRequest>,
) -> Response {
    let operation = InternalOperation::SegmentReceive;
    let addressed = super::super::internal_sref(&headers, &name);
    let bound = match bound(&state, &headers, addressed, operation).await {
        Ok(bound) => bound,
        Err(refused) => return *refused,
    };
    let key = match key_of(&headers, &bound.desc) {
        Ok(key) => key,
        Err(refused) => return *refused,
    };
    let service = state.consumer_service();
    answer(
        service
            .receive_here(&bound.desc, &key, bound.seg_id, request)
            .await,
    )
}

pub(super) async fn segment_settle(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(request): Json<SettleRequest>,
) -> Response {
    let operation = InternalOperation::SegmentSettle;
    let addressed = super::super::internal_sref(&headers, &name);
    let bound = match bound(&state, &headers, addressed, operation).await {
        Ok(bound) => bound,
        Err(refused) => return *refused,
    };
    let key = match key_of(&headers, &bound.desc) {
        Ok(key) => key,
        Err(refused) => return *refused,
    };
    let service = state.consumer_service();
    answer(
        service
            .settle_here(&bound.desc, &key, bound.seg_id, request)
            .await,
    )
}

pub(super) async fn segment_ready(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ReadyRequest>,
) -> Response {
    let operation = InternalOperation::SegmentReady;
    let addressed = super::super::internal_sref(&headers, &name);
    let bound = match bound(&state, &headers, addressed, operation).await {
        Ok(bound) => bound,
        Err(refused) => return *refused,
    };
    let service = state.consumer_service();
    answer(service.ready_here(&bound.desc, bound.seg_id, request).await)
}
