//! `POST /v1/internal/segment-append/{*name}`: an append on behalf of an
//! internal caller on another instance (A3,
//! `application::append::relay`), under its own operation `segment-append`.
//!
//! It is the receiver of a consumer's dead-letter copy whose target stream
//! this instance owns. The request is bound to the target's incarnation
//! (project, epoch, segment and identity headers), carries the stream key
//! the copy is written with, and is answered from the local append path: a
//! non-owner answers 409 + `Streams-Replay-To`, and nothing is relayed
//! again. Every other outcome, accepted or refused, is a 200 carrying the
//! append's typed answer, so the caller decides on the outcome and not on a
//! status.
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};

use super::super::AppState;
use super::InternalOperation;
use crate::application::append::{AppendCode, WireAppend, WireAppended};

pub(super) async fn segment_append(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(wire): Json<WireAppend>,
) -> Response {
    let operation = InternalOperation::SegmentAppend;
    if !super::super::fleet_operation_authorized(&state, &headers, operation) {
        return super::super::internal_unauthorized();
    }
    let sref = match super::super::internal_sref(&headers, &name) {
        Ok(sref) => sref,
        Err(refused) => return refused,
    };
    let refused = |status, code, message: &str| super::super::err_resp(status, code, message);
    let desc = match state.registry.get(&sref).await {
        Ok(Some(desc)) => desc,
        Ok(None) => return refused(StatusCode::NOT_FOUND, "not_found", "stream not found"),
        Err(error) => {
            let unavailable = StatusCode::SERVICE_UNAVAILABLE;
            return refused(unavailable, "temporarily_unavailable", &error.to_string());
        }
    };
    if let Err(stale) = super::super::verify_internal_target(&desc, &headers) {
        return stale;
    }
    let raw = headers.get("stream-encryption-key");
    let raw = raw.and_then(|value| value.to_str().ok());
    let super::super::KeyCheck::Ok(key, _) = super::super::check_key(raw, &desc) else {
        return refused(StatusCode::FORBIDDEN, "wrong_key", "key");
    };
    let Some(command) = wire.command(&desc, key) else {
        return refused(
            StatusCode::BAD_REQUEST,
            "invalid_body",
            "malformed relayed append",
        );
    };
    let result = state.append_service().execute(command).await;
    if let Err(failure) = &result
        && failure.code == AppendCode::NotOwner
        && let Some(owner) = &failure.owner
    {
        let mut moved = refused(StatusCode::CONFLICT, "not_ring_owner", &failure.message);
        if let Ok(owner) = axum::http::HeaderValue::from_str(owner) {
            moved.headers_mut().insert("streams-replay-to", owner);
        }
        return moved;
    }
    Json(WireAppended::of(&result)).into_response()
}
