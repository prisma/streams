//! `GET /v1/internal/segment-lanes/{*name}`: a sealed segment's own dedupe
//! lanes for one routing key (A1, `application::append::predecessor`).
//!
//! The owner of a successor segment asks the owner of each predecessor for
//! the rows that predecessor holds: its row of one producer id and its
//! Stream-Seq row. The request is bound to an incarnation like every
//! fleet-internal read (project, epoch, segment and identity headers), is
//! served strictly from local ownership (a non-owner answers 409 +
//! `Streams-Replay-To` and opens nothing) and never relays again.
//!
//! Only a SEALED segment is answered. The caller keeps what it reads as
//! final, which is true of a sealed segment's rows alone: a segment this
//! instance's registry still shows live answers `409 segment_live`, and the
//! caller's append fails retryably rather than keep a row that can change.
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use super::super::AppState;
use super::InternalOperation;
use crate::application::append::WireLanes;
use crate::registry::StreamDesc;

/// `?key=` the routing key's hash (hex, 16 bytes), required; `?producer=`
/// a producer id whose row is wanted; `?seq=1` when the Stream-Seq row is.
#[derive(Deserialize)]
pub(super) struct LaneParams {
    key: String,
    producer: Option<String>,
    seq: Option<String>,
}

fn refusal(status: StatusCode, code: &str, message: &str) -> Response {
    super::super::err_resp(status, code, message)
}

/// The whole-lineage descriptor of `sref`, read again past the cache when
/// the cached one does not show segment `seg_id` sealed: the caller's
/// append resolved a newer map than a cached descriptor may hold.
async fn sealed_view(
    state: &AppState,
    sref: &crate::tenant::TenantStreamRef,
    headers: &HeaderMap,
) -> Result<(StreamDesc, u32, [u8; 16]), Box<Response>> {
    let unavailable = |error: object_store::Error| {
        let message = error.to_string();
        refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            "temporarily_unavailable",
            &message,
        )
    };
    for fresh in [false, true] {
        if fresh {
            state.registry.invalidate(sref);
        }
        let Some(mut desc) = state
            .registry
            .get(sref)
            .await
            .map_err(|error| Box::new(unavailable(error)))?
        else {
            let gone = refusal(StatusCode::NOT_FOUND, "not_found", "stream not found");
            return Err(Box::new(gone));
        };
        let mut target = super::super::verify_internal_target(&desc, headers);
        let needs_archive = !desc.archive_pages().is_empty()
            && match &target {
                Ok((seg_id, _)) => desc.segment_route_by_id(*seg_id).is_none(),
                Err(stale) => stale.status() == StatusCode::CONFLICT,
            };
        if needs_archive {
            let scope = match &target {
                Ok((seg_id, _)) => {
                    crate::registry::replaced::lineage_archive::LineageScope::segment(*seg_id)
                }
                Err(_) => crate::registry::replaced::lineage_archive::LineageScope::ALL,
            };
            desc = state
                .registry
                .lineage_view(desc, scope)
                .await
                .map_err(|error| Box::new(unavailable(error)))?;
            target = super::super::verify_internal_target(&desc, headers);
        }
        let sealed = |seg_id: u32| {
            let map = desc.segments.as_ref();
            map.and_then(|map| map.get(seg_id))
                .is_some_and(|s| !s.is_live())
        };
        match target {
            Ok((seg_id, identity)) if sealed(seg_id) => return Ok((desc, seg_id, identity)),
            Ok(_) | Err(_) if !fresh => {}
            Ok(_) => break,
            Err(stale) => return Err(Box::new(stale)),
        }
    }
    Err(Box::new(refusal(
        StatusCode::CONFLICT,
        "segment_live",
        "the segment is not sealed; its lanes are not final",
    )))
}

pub(super) async fn segment_lanes(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
    Query(params): Query<LaneParams>,
    headers: HeaderMap,
) -> Response {
    if !super::super::fleet_operation_authorized(&state, &headers, InternalOperation::SegmentLanes)
    {
        return super::super::internal_unauthorized();
    }
    let sref = match super::super::internal_sref(&headers, &name) {
        Ok(sref) => sref,
        Err(refused) => return refused,
    };
    let key = crate::crypto::unhex(&params.key).and_then(|raw| <[u8; 16]>::try_from(raw).ok());
    let Some(key_hash) = key else {
        let message = "key must be a routing key hash: 16 hex-encoded bytes";
        return refusal(StatusCode::BAD_REQUEST, "invalid_target", message);
    };
    let (desc, seg_id, identity) = match sealed_view(&state, &sref, &headers).await {
        Ok(view) => view,
        Err(refused) => return *refused,
    };
    let Some(route) = desc.segment_route_by_id(seg_id) else {
        let message = "segment is not part of this incarnation";
        return refusal(StatusCode::BAD_REQUEST, "unknown_segment", message);
    };
    // Not the owner, opening, or failed to open: the directory's answer.
    let engine = match state.engine_for_quiet(&route).await {
        Ok(engine) => engine,
        Err(refused) => return refused,
    };
    let producer = params.producer.as_deref();
    let stored = engine.stored_lanes(&identity, &key_hash, producer, params.seq.is_some());
    match stored.await {
        Ok((producer, seq)) => Json(WireLanes::of(producer, seq)).into_response(),
        Err(error) => {
            let message = error.to_string();
            refusal(
                StatusCode::SERVICE_UNAVAILABLE,
                "temporarily_unavailable",
                &message,
            )
        }
    }
}
