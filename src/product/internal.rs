//! The fleet-internal receivers' registry prelude. A peer relays on behalf
//! of an incarnation it has already bound, so what it hears back must say
//! which of two different things happened: the name has no descriptor (the
//! incarnation is gone; the sender may cut over) or this instance could not
//! read its registry (nothing is known; the sender must try again). One 404
//! for both let a registry blip read as "gone" — the sealed-span SSE sender
//! made it a fatal `IncarnationChanged` cutoff and disconnected every
//! subscriber of a feed whose stream still existed (review item 30).
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;

use super::answers::retry_unavailable;
use super::perr;
use crate::registry::{Registry, StreamDesc};
use crate::tenant::TenantStreamRef;

/// Which descriptor view an internal peer receiver expects.
#[derive(Clone, Copy)]
pub(crate) enum InternalTargetKind {
    /// Whole lineage (including archived segments), live or dead (`segment-read`, `segment-scan`).
    Whole,
    /// Current descriptor, live or dead (`segment-heat`).
    Current,
    /// Current descriptor, must be alive (`segment-close`).
    CurrentAlive,
}

async fn load_internal_desc(
    registry: &Registry,
    sref: &TenantStreamRef,
    kind: InternalTargetKind,
) -> Result<Option<StreamDesc>, Box<Response>> {
    let got = match kind {
        InternalTargetKind::Whole => registry.get_whole(sref).await,
        InternalTargetKind::Current | InternalTargetKind::CurrentAlive => registry.get(sref).await,
    };
    match got {
        Ok(Some(desc))
            if !matches!(kind, InternalTargetKind::CurrentAlive)
                || crate::application::creation::desc_alive(&desc) =>
        {
            Ok(Some(desc))
        }
        Ok(_) => Ok(None),
        Err(error) => Err(Box::new(perr(
            StatusCode::SERVICE_UNAVAILABLE,
            "temporarily_unavailable",
            &error.to_string(),
            None,
            true,
        ))),
    }
}

async fn verify_once(
    registry: &Registry,
    sref: &TenantStreamRef,
    headers: &HeaderMap,
    kind: InternalTargetKind,
) -> Result<(StreamDesc, u32, [u8; 16]), (bool, Box<Response>)> {
    let Some(desc) = load_internal_desc(registry, sref, kind)
        .await
        .map_err(|r| (false, r))?
    else {
        let gone = perr(StatusCode::NOT_FOUND, "not_found", "stream", None, false);
        return Err((true, Box::new(gone)));
    };
    match super::verify_internal_target(&desc, headers) {
        Ok((seg_id, identity)) => Ok((desc, seg_id, identity)),
        Err(refused) => {
            let may_refresh = refused.status() == StatusCode::CONFLICT;
            Err((may_refresh, Box::new(refused)))
        }
    }
}

/// Resolve and verify an internal peer target (`sref` + `headers`).
///
/// 404 only for a positive `None`: an unreadable registry answers 503
/// `temporarily_unavailable`, retryable. If the cached descriptor is absent,
/// dead (under `CurrentAlive`), or rejects the target with `409 Conflict`,
/// invalidate and refresh from the store once before answering (`S-7`).
pub(crate) async fn resolve_internal_target(
    registry: &Registry,
    sref: &TenantStreamRef,
    headers: &HeaderMap,
    kind: InternalTargetKind,
) -> Result<(StreamDesc, u32, [u8; 16]), Box<Response>> {
    match verify_once(registry, sref, headers, kind).await {
        Ok(resolved) => Ok(resolved),
        Err((true, _)) => {
            registry.invalidate(sref);
            verify_once(registry, sref, headers, kind)
                .await
                .map_err(|(_, refused)| refused)
        }
        Err((false, refused)) => Err(refused),
    }
}

/// How a product handler answers its own descriptor read that failed. A
/// stored descriptor that does not decode or validate is corruption and fails
/// closed: 500, not retryable, since a retry reads the same bytes. Any other
/// failure is the store's, before anything was read or written for the
/// request, so the client retries: 503 `temporarily_unavailable` with
/// `Retry-After: 1`, as an append's first read answers (edge changes #58 and
/// #64).
pub(super) trait DescriptorReadAnswer {
    fn descriptor_read_answer(&self) -> Response;
}

impl DescriptorReadAnswer for object_store::Error {
    fn descriptor_read_answer(&self) -> Response {
        if crate::registry::cache::is_corrupt_descriptor(self) {
            return perr(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &self.to_string(),
                None,
                false,
            );
        }
        descriptor_unavailable()
    }
}

/// The product answer to a descriptor that could not be read: 503
/// `temporarily_unavailable`, retryable, `Retry-After: 1`.
pub(super) fn descriptor_unavailable() -> Response {
    let (code, message) = (
        "temporarily_unavailable",
        "stream metadata could not be read; retry",
    );
    retry_unavailable(
        code,
        perr(StatusCode::SERVICE_UNAVAILABLE, code, message, None, true),
    )
}
