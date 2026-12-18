//! `POST /v1/internal/segment-heat/{*name}`: how hot one segment is at its
//! owner (A5, `scaler3::merge_probe`), under its own operation
//! `segment-heat`.
//!
//! The instance that would propose a merge asks the owner of the pair's
//! other segment. The request is bound to an incarnation's segment like
//! every fleet-internal call, and is answered only by the instance that
//! owns the segment's shard: another one holds no sketch for it, and its
//! "no sketch, so cold" would merge a hot segment. A non-owner answers 409
//! with `Streams-Replay-To`, which the asker's one redirect follows. No
//! engine is opened to answer.
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};

use super::super::AppState;
use super::InternalOperation;

pub(super) async fn segment_heat(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let operation = InternalOperation::SegmentHeat;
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
    let (seg_id, _) = match super::super::verify_internal_target(&desc, &headers) {
        Ok(target) => target,
        Err(stale) => return stale,
    };
    let Some(route) = desc.segment_route_by_id(seg_id) else {
        let message = "segment is not part of this incarnation";
        return refused(StatusCode::BAD_REQUEST, "unknown_segment", message);
    };
    if let Some(owner) = state
        .ownership
        .foreign_owner(&state.shards.prefix_for(&route))
    {
        let message = "the segment's shard is another instance's";
        let mut moved = refused(StatusCode::CONFLICT, "not_ring_owner", message);
        if let Ok(owner) = axum::http::HeaderValue::from_str(&owner) {
            moved.headers_mut().insert("streams-replay-to", owner);
        }
        return moved;
    }
    let heat = state.runtime.scaler.heat(&sref, &desc.stream_epoch, seg_id);
    Json(heat).into_response()
}
