//! The ownership a product or queue request meets before its project is
//! admitted (edge changes #241 and #285).
//!
//! A create's stream lives on the shard its stream route maps to, so whether
//! this instance may create it is known from the ring without a store read
//! (`CreationService::foreign_create`). A queue never splits, so any queue
//! request for a foreign shard is refused from the ring alone (`foreign_queue`).
//! A non-create stream request (`Append`, `AppendBatch`, `Read`, `Subscribe`,
//! `Scan`, or one on a consumer, whose row is the root shard's) whose default shard
//! is foreign checks its descriptor once: if the stream is alive, not a queue
//! stream, and no segment of it belongs to this instance, it answers
//! `409 not_stream_owner` with `Streams-Replay-To` and `Retry-After: 1` before
//! project admission. The forwarding layer (`http::forward`) sends it to the
//! owner, so a fleet tracks and debits a project on its owning instance alone.

use std::sync::Arc;

use axum::http::{Method, StatusCode};
use axum::response::Response;

use super::{AppState, ProductOperation, classify_route, perr, project_admission, strip_verb};
use crate::application::creation::CreationError;
use crate::auth::RequestPrincipal;
use crate::quota::{QuotaGuard, QuotaRefusal};

/// Product `503 temporarily_unavailable` with `Retry-After: <secs>` (edge #330, #331).
pub(super) fn unavailable_retry(
    retry_after_secs: u64,
    principal: Option<&RequestPrincipal>,
) -> Response {
    let mut response = perr(
        StatusCode::SERVICE_UNAVAILABLE,
        "temporarily_unavailable",
        "shard not currently serving here; retry",
        None,
        true,
    );
    if let Ok(value) = retry_after_secs.max(1).to_string().parse() {
        response
            .headers_mut()
            .insert(axum::http::header::RETRY_AFTER, value);
    }
    response = super::answers::retry_unavailable("temporarily_unavailable", response);
    if let Some(p) = principal {
        response = crate::audit::tag_project(response, &p.project_id);
    }
    response
}

/// Product `503 temporarily_unavailable` (`Retry-After: 1`) while a fleet node
/// awaits its first published ring view (edge change #330).
pub(super) fn unavailable_no_view(principal: Option<&RequestPrincipal>) -> Response {
    unavailable_retry(1, principal)
}

/// Project admission for a product request on `path`, after a create or a
/// shard-bound operation for another instance's shard is refused without
/// admitting or tracking the project here.
pub(crate) async fn admit(
    state: &Arc<AppState>,
    principal: Option<&RequestPrincipal>,
    method: &Method,
    path: &str,
) -> Result<Option<QuotaGuard>, Box<Response>> {
    if state.ownership.awaits_view()
        && let Ok(route) = classify_route(path)
        && ProductOperation::resolve(&route, strip_verb(path).1, method).is_some()
        && !crate::billing::is_reserved_stream(super::route_stream_name(&route))
    {
        return Err(Box::new(unavailable_no_view(principal)));
    }
    if let Some(refusal) = foreign_create(state, principal, method, path) {
        return Err(Box::new(refusal));
    }
    if let Some(refusal) = foreign_stream_op(state, principal, method, path).await {
        return Err(Box::new(refusal));
    }
    project_admission(state, principal).map_err(Box::new)
}

/// The `409 not_stream_owner` or `503 temporarily_unavailable` for a non-create
/// queue request whose shard the ring gives another instance or is locally
/// unavailable (holdoff/closing/handoff), answered before project admission
/// (edge #285, #330, #331). Queues never split, so the ring and local gate
/// decide ownership with no store read.
// mt-lint: allow(name-param-shared-core): queue ingress name, qualified with the caller's tenant immediately below
pub(crate) fn foreign_queue_tenant(
    state: &AppState,
    tenant: &crate::tenant::ProjectId,
    name: &str,
) -> Option<Response> {
    // mt-lint: allow(stream-ref-construction): ingress — the queue's name qualified with the resolved tenant, as product::queues does
    let sref = tenant.stream_ref(name);
    let prefix = state
        .shards
        .prefix_for(&crate::crypto::RouteHash::for_stream(&sref).0);
    if let Some(owner) = state.ownership.foreign_owner(&prefix) {
        return Some(not_stream_owner(&owner));
    }
    let (_, retry_after) = state.shards.unavailable_here(&prefix)?;
    Some(unavailable_retry(retry_after, None))
}

/// The owning instance when `sref`'s default shard belongs to another member
/// of the active ring; `None` on the owner or on a fleet-off cell.
fn foreign_shard(state: &AppState, sref: &crate::tenant::TenantStreamRef) -> Option<String> {
    let prefix = state
        .shards
        .prefix_for(&crate::crypto::RouteHash::for_stream(sref).0);
    state.ownership.foreign_owner(&prefix)
}

/// The stream name when `(route, op)` is a shard-bound non-create operation
/// that a non-owner should hand to the owning instance before project admission.
fn shard_bound_stream(route: &super::ProductRoute, op: ProductOperation) -> Option<&str> {
    use ProductOperation as Op;
    if !matches!(
        op,
        Op::Append
            | Op::AppendBatch
            | Op::Read
            | Op::Subscribe
            | Op::Scan
            | Op::Seal
            | Op::ConsumerPut
            | Op::ConsumerGet
            | Op::ConsumerDelete
    ) {
        return None;
    }
    match route {
        super::ProductRoute::Collection { name }
        | super::ProductRoute::Records { name }
        | super::ProductRoute::Consumer { name, .. } => Some(name.as_str()),
    }
}

/// Whether this instance owns any explicit segment of a split stream.
fn owns_any_segment(state: &AppState, desc: &crate::registry::StreamDesc) -> bool {
    desc.segments.as_ref().is_some_and(|map| {
        map.segments.iter().any(|seg| {
            let prefix = state.shards.prefix_for(&desc.segment_route(seg));
            state.ownership.foreign_owner(&prefix).is_none()
        })
    })
}

const NOT_STREAM_OWNER_BODY: &[u8] = br#"{"error":{"code":"not_stream_owner","message":"another instance owns the stream's shard; retry through the router","retryable":true}}"#;

/// The canonical `#264` product non-owner refusal: `409 not_stream_owner`,
/// `"retryable": true`, `Streams-Replay-To: <owner>`, `Retry-After: 1`.
fn not_stream_owner(owner: &str) -> Response {
    use axum::http::{HeaderValue, header};
    let mut response = Response::new(axum::body::Body::from(NOT_STREAM_OWNER_BODY));
    *response.status_mut() = StatusCode::CONFLICT;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Ok(value) = owner.parse() {
        headers.insert("streams-replay-to", value);
    }
    super::answers::retry_unavailable("not_stream_owner", response)
}

/// If every locally-assigned segment of a split stream is unavailable here
/// (holdoff/closing/handoff), return the largest `Retry-After` seconds; `None`
/// if at least one local segment is available or none are local.
pub(crate) fn local_segments_unavailable(
    state: &AppState,
    desc: &crate::registry::StreamDesc,
) -> Option<u64> {
    let map = desc.segments.as_ref()?;
    let mut max_retry: Option<u64> = None;
    for seg in map.segments.iter().filter(|s| s.is_live()) {
        let prefix = state.shards.prefix_for(&desc.segment_route(seg));
        if state.ownership.foreign_owner(&prefix).is_some() {
            continue;
        }
        let (_, secs) = state.shards.unavailable_here(&prefix)?;
        max_retry = Some(max_retry.map_or(secs, |m| m.max(secs)));
    }
    max_retry
}

/// Whether a locally-assigned `:seal` should refuse `503` upfront because all
/// locally-owned live segments (or root prefix when uncached/unsplit) are in
/// local holdoff/closing/handoff, while preserving `None` for cached dead or
/// queue descriptors (edge change #331).
pub(crate) fn seal_unavailable_here(
    state: &AppState,
    sref: &crate::tenant::TenantStreamRef,
) -> Option<u64> {
    if let Some(desc) = state.registry.peek_cached_desc(sref) {
        if !crate::application::creation::desc_alive(&desc)
            || crate::native_queue::is_queue_kind(&desc.content_type)
        {
            return None;
        }
        if desc.segments.is_some() {
            return local_segments_unavailable(state, &desc);
        }
    }
    let prefix = state
        .shards
        .prefix_for(&crate::crypto::RouteHash::for_stream(sref).0);
    state.shards.unavailable_here(&prefix).map(|(_, secs)| secs)
}

/// The refusal of a non-create shard-bound product operation whose stream lives
/// entirely on another instance, or a `:seal` whose local shards are in
/// holdoff/closing/handoff, answered before project admission (edge #285, #331).
pub(crate) async fn foreign_stream_op(
    state: &AppState,
    principal: Option<&RequestPrincipal>,
    method: &Method,
    path: &str,
) -> Option<Response> {
    let route = classify_route(path).ok()?;
    let op = ProductOperation::resolve(&route, strip_verb(path).1, method)?;
    let name = shard_bound_stream(&route, op)?;
    let is_seal = op == ProductOperation::Seal;
    let tenant = if is_seal {
        principal
            .map(|p| &p.project_id)
            // mt-lint: allow(state-tenant-read): Off/Shadow single-tenant posture (Stage 5d) — enforce-mode requests always carry a principal
            .unwrap_or_else(|| state.deployment.deployment_tenant())
    } else {
        &principal?.project_id
    };
    // mt-lint: allow(stream-ref-construction): ingress — the stream's name qualified with the request's tenant, as the product entry resolves its path
    let sref = tenant.stream_ref(name);
    let Some(owner) = foreign_shard(state, &sref) else {
        if is_seal
            && !crate::billing::is_reserved_stream(name)
            && let Some(retry_after) = seal_unavailable_here(state, &sref)
        {
            return Some(unavailable_retry(retry_after, principal));
        }
        return None;
    };
    if state.peer.has_peer(&owner)
        && state.registry.cached_unsplit_stream(&sref)
        && crate::peer::record_forward_skip(&sref)
    {
        return Some(not_stream_owner(&owner));
    }
    let desc = state.registry.get(&sref).await.ok().flatten()?;
    // Consumer rows always live on the root shard (`desc.route_hash()`), so
    // owning a child segment does not exempt consumer routes from early
    // foreign-owner refusal before project admission.
    let root_only = matches!(
        op,
        ProductOperation::ConsumerPut
            | ProductOperation::ConsumerGet
            | ProductOperation::ConsumerDelete
    );
    if !crate::application::creation::desc_alive(&desc)
        || crate::native_queue::is_queue_kind(&desc.content_type)
    {
        return None;
    }
    if !root_only && owns_any_segment(state, &desc) {
        if is_seal && let Some(retry_after) = local_segments_unavailable(state, &desc) {
            return Some(unavailable_retry(retry_after, principal));
        }
        return None;
    }
    Some(not_stream_owner(&owner))
}

/// The refusal of a product collection operation (`Create`, `Delete`, or
/// `Metadata` on the collection `path` names) whose root shard the ring gives
/// another instance, rendered as `creation_error` renders it; `None` for every
/// other request (edge change #328). Resolves the deployment tenant when
/// `principal` is `None` (`auth=off`/`shadow`) so product `DELETE` and `GET`
/// metadata answer canonical product `409 not_stream_owner` in all auth modes.
fn foreign_create(
    state: &Arc<AppState>,
    principal: Option<&RequestPrincipal>,
    method: &Method,
    path: &str,
) -> Option<Response> {
    let route = classify_route(path).ok()?;
    let op = ProductOperation::resolve(&route, strip_verb(path).1, method);
    let (
        Some(ProductOperation::Create | ProductOperation::Delete | ProductOperation::Metadata),
        super::ProductRoute::Collection { name },
    ) = (op, route)
    else {
        return None;
    };
    if crate::billing::is_reserved_stream(&name) {
        return None;
    }
    let tenant = principal
        .map(|p| &p.project_id)
        // mt-lint: allow(state-tenant-read): Off/Shadow single-tenant posture (Stage 5d) — enforce-mode requests always carry a principal
        .unwrap_or_else(|| state.deployment.deployment_tenant());
    let error = state
        .creation_service()
        // mt-lint: allow(stream-ref-construction): ingress — the product collection's name qualified with the request's tenant, as the product entry resolves its path
        .foreign_create(&tenant.stream_ref(&name))?;
    Some(creation_error(error, principal))
}

impl AppState {
    /// Project admission of verified principal `p`, under the quotas it
    /// verified against (`project_admission`): its request counted, its
    /// project tracked in a tracker this instance's CONTAINER_TRACKER_MAX
    /// sizes (tuning item 3b).
    pub(super) fn admit_project(&self, p: &RequestPrincipal) -> Result<QuotaGuard, QuotaRefusal> {
        let quotas = self.quotas.sized_to(self.config.cli.project_tracker_max);
        quotas.admit_counted(&p.project_id, &p.quotas, crate::shard::now_ms())
    }
}

/// A creation failure on the product surface: the product error shape, the
/// owner to replay to, and the project tag. Foreign-shard conflicts translate
/// raw `not_ring_owner` into retryable `409 not_stream_owner` with
/// `Retry-After: 1` (edge change #293).
pub(super) fn creation_error(
    error: CreationError,
    principal: Option<&RequestPrincipal>,
) -> Response {
    use crate::application::creation::CreationFailure as F;
    let status = match error.kind {
        F::Invalid => StatusCode::BAD_REQUEST,
        F::Conflict => StatusCode::CONFLICT,
        F::Missing => StatusCode::NOT_FOUND,
        F::Gone => StatusCode::GONE,
        F::WrongKey => StatusCode::FORBIDDEN,
        F::Storage => StatusCode::INTERNAL_SERVER_ERROR,
        F::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        F::Overloaded => StatusCode::TOO_MANY_REQUESTS,
        F::Ambiguous => StatusCode::REQUEST_TIMEOUT,
        F::Opening | F::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
    };
    let (code, is_foreign) = match error.code {
        "not_ring_owner" => ("not_stream_owner", true),
        other if error.kind == F::Opening && other != "catalog_unavailable" => {
            ("temporarily_unavailable", false)
        }
        other => (other, false),
    };
    let retryable = is_foreign
        || matches!(
            error.kind,
            F::Storage | F::Overloaded | F::Ambiguous | F::Opening
        );
    let mut response = if error.kind == F::Unavailable {
        // A failed registry read is answered as the product's own descriptor
        // reads answer it (edge changes #58, #64 and #242).
        super::internal::descriptor_unavailable()
    } else {
        perr(status, code, &error.message, None, retryable)
    };
    if error.kind == F::WrongKey {
        response = crate::audit::tag(response, "wrong_key");
    }
    if let Some(owner) = error.owner.and_then(|v| v.parse().ok()) {
        response.headers_mut().insert("streams-replay-to", owner);
    }
    if let Some(secs) = error.retry_after
        && let Ok(value) = secs.max(1).to_string().parse()
    {
        response
            .headers_mut()
            .insert(axum::http::header::RETRY_AFTER, value);
    }
    response = super::answers::retry_unavailable(code, response);
    if let Some(p) = principal {
        response = crate::audit::tag_project(response, &p.project_id);
    }
    response
}

/// Revalidated live descriptor lookup for `POST /v1/streams/{name}:seal`
/// (edge change #331), checking object storage conditionally (`If-None-Match`)
/// so a cold or skewed node never seals a remotely deleted stream.
pub(crate) async fn resolve_live_reval(
    state: &AppState,
    sref: &crate::tenant::TenantStreamRef,
) -> Result<crate::registry::StreamDesc, Box<Response>> {
    use super::internal::DescriptorReadAnswer;
    match state.registry.get_revalidated_all(sref).await {
        Ok(Some(d)) if crate::application::creation::desc_alive(&d) => {
            if d.init.is_some() {
                return Err(Box::new(perr(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "creating",
                    "stream is still being created; retry",
                    None,
                    true,
                )));
            }
            Ok(d)
        }
        Ok(_) => Err(Box::new(perr(
            StatusCode::NOT_FOUND,
            "not_found",
            "stream not found",
            None,
            false,
        ))),
        Err(e) => Err(Box::new(e.descriptor_read_answer())),
    }
}

/// Map `SealError` to `(status, code, retryable)` (edge change #331): maps
/// concurrent `Missing` to `404 not_found` and `ChangedIncarnation` to
/// retryable `503 seal_incomplete` instead of `500 internal`.
pub(super) fn seal_failure_status(
    error: &crate::application::lifecycle::SealError,
) -> (StatusCode, &'static str, bool) {
    use crate::application::lifecycle::SealError;
    match error {
        SealError::Conflict(_) => (StatusCode::CONFLICT, "sealing", true),
        SealError::Resumable(_) | SealError::ChangedIncarnation => {
            (StatusCode::SERVICE_UNAVAILABLE, "seal_incomplete", true)
        }
        SealError::AlreadySealed | SealError::OtherOperation => {
            (StatusCode::CONFLICT, "sealed", false)
        }
        SealError::Missing => (StatusCode::NOT_FOUND, "not_found", false),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal", true),
    }
}

#[cfg(test)]
mod tests {
    use super::creation_error;
    use crate::application::creation::{CreationError, CreationFailure};

    /// A wrong-key create is tagged `wrong_key` for the audit journal, as
    /// the product create tagged it before its rendering moved here; any
    /// other creation failure is not tagged by this rendering.
    #[test]
    fn only_a_wrong_key_create_is_tagged_wrong_key() {
        let failure = |kind, code| CreationError {
            kind,
            code,
            message: "m".into(),
            owner: None,
            retry_after: None,
        };
        let tag = |r: &axum::response::Response| {
            r.extensions()
                .get::<crate::audit::DenialTag>()
                .map(|t| t.code)
        };
        let wrong = creation_error(failure(CreationFailure::WrongKey, "wrong_key"), None);
        let conflict = creation_error(failure(CreationFailure::Conflict, "config_mismatch"), None);
        assert_eq!(
            (wrong.status().as_u16(), tag(&wrong)),
            (403, Some("wrong_key"))
        );
        assert_eq!((conflict.status().as_u16(), tag(&conflict)), (409, None));
    }

    /// Edge change #242: a product create whose registry read failed answers
    /// 503 `temporarily_unavailable`, retryable, `Retry-After: 1`, tagged
    /// with no project when there is none, as a failed descriptor read.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_failed_registry_read_answers_as_a_failed_descriptor_read() {
        let error = CreationError {
            kind: CreationFailure::Unavailable,
            code: "registry_unavailable",
            message: "store".into(),
            owner: None,
            retry_after: Some(1),
        };
        let response = creation_error(error, None);
        let status = response.status().as_u16();
        let retry = response.headers().get("retry-after").cloned();
        let body = axum::body::to_bytes(response.into_body(), 1 << 16)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let want: serde_json::Value = serde_json::from_str(
            r#"{"error": {"code": "temporarily_unavailable",
                "message": "stream metadata could not be read; retry", "retryable": true}}"#,
        )
        .unwrap();
        assert_eq!(
            (status, retry, body),
            (503, Some("1".parse().unwrap()), want)
        );
    }

    #[test]
    fn shard_bound_stream_matches_only_shard_owned_non_create_ops() {
        use super::super::ProductRoute as R;
        use super::{ProductOperation as Op, shard_bound_stream};
        let col = R::Collection { name: "s".into() };
        let recs = R::Records { name: "s".into() };
        let cons = R::Consumer {
            name: "s".into(),
            consumer: "c".into(),
        };
        for (route, op) in [
            (&recs, Op::Append),
            (&recs, Op::AppendBatch),
            (&recs, Op::Read),
            (&recs, Op::Subscribe),
            (&col, Op::Scan),
            (&col, Op::Seal),
            (&cons, Op::ConsumerPut),
            (&cons, Op::ConsumerGet),
            (&cons, Op::ConsumerDelete),
        ] {
            assert_eq!(shard_bound_stream(route, op), Some("s"), "{op:?}");
        }
        for (route, op) in [(&col, Op::Create), (&col, Op::Metadata), (&col, Op::Delete)] {
            assert_eq!(shard_bound_stream(route, op), None, "{op:?}");
        }
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn not_stream_owner_renders_canonical_409_with_headers() {
        let resp = super::not_stream_owner("streams-2");
        assert_eq!(resp.status().as_u16(), 409);
        assert_eq!(
            resp.headers()
                .get("streams-replay-to")
                .and_then(|v| v.to_str().ok()),
            Some("streams-2")
        );
        assert_eq!(
            resp.headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
        assert_eq!(
            resp.headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(
            resp.headers()
                .get("cache-control")
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["error"]["code"].as_str(), Some("not_stream_owner"));
        assert_eq!(json["error"]["retryable"].as_bool(), Some(true));
    }

    /// Edge change #293: a product create (`PUT /v1/streams/{name}`) refused
    /// because another instance owns the shard answers `409 not_stream_owner`,
    /// `retryable: true`, `Retry-After: 1`, and `Streams-Replay-To: <owner>`,
    /// while other creation conflicts (e.g. `config_mismatch`) stay non-retryable
    /// with no `Retry-After`.
    #[tokio::test(crate = "crate::test_rt")]
    async fn foreign_create_answers_retryable_not_stream_owner_with_retry_after() {
        let error = CreationError {
            kind: CreationFailure::Conflict,
            code: "not_ring_owner",
            message: "shard 0 belongs to streams-2".into(),
            owner: Some("streams-2".into()),
            retry_after: None,
        };
        let resp = creation_error(error, None);
        assert_eq!(resp.status().as_u16(), 409);
        assert_eq!(
            resp.headers()
                .get("streams-replay-to")
                .and_then(|v| v.to_str().ok()),
            Some("streams-2")
        );
        assert_eq!(
            resp.headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
        let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["error"]["code"].as_str(), Some("not_stream_owner"));
        assert_eq!(json["error"]["retryable"].as_bool(), Some(true));

        let mismatch = creation_error(
            CreationError {
                kind: CreationFailure::Conflict,
                code: "config_mismatch",
                message: "mismatch".into(),
                owner: None,
                retry_after: None,
            },
            None,
        );
        assert_eq!(mismatch.status().as_u16(), 409);
        assert_eq!(mismatch.headers().get("retry-after"), None);
        let mbody = axum::body::to_bytes(mismatch.into_body(), 1 << 16)
            .await
            .unwrap();
        let mjson: serde_json::Value = serde_json::from_slice(&mbody).unwrap();
        assert_eq!(mjson["error"]["code"].as_str(), Some("config_mismatch"));
        assert_eq!(mjson["error"]["retryable"].as_bool(), Some(false));
    }

    /// Edge change #330: `unavailable_no_view` answers `503 temporarily_unavailable`
    /// with `Retry-After: 1`, and `creation_error` normalizes shard-opening codes
    /// (`no_ring_view`, `shard_opening`) to `503 temporarily_unavailable` while
    /// preserving `catalog_unavailable` (also with `Retry-After: 1`).
    #[tokio::test(crate = "crate::test_rt")]
    async fn viewless_and_opening_creation_errors_render_503_with_retry_after() {
        let resp = super::unavailable_no_view(None);
        assert_eq!(resp.status().as_u16(), 503);
        assert_eq!(
            resp.headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
        let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json["error"]["code"].as_str(),
            Some("temporarily_unavailable")
        );
        assert_eq!(json["error"]["retryable"].as_bool(), Some(true));

        for (in_code, want_code) in [
            (crate::ownership::NO_VIEW, "temporarily_unavailable"),
            ("catalog_unavailable", "catalog_unavailable"),
        ] {
            let r = creation_error(
                CreationError {
                    kind: CreationFailure::Opening,
                    code: in_code,
                    message: "retry".into(),
                    owner: None,
                    retry_after: Some(1),
                },
                None,
            );
            assert_eq!(r.status().as_u16(), 503);
            assert_eq!(
                r.headers().get("retry-after").and_then(|v| v.to_str().ok()),
                Some("1")
            );
            let b = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
            let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
            assert_eq!(v["error"]["code"].as_str(), Some(want_code));
            assert_eq!(v["error"]["retryable"].as_bool(), Some(true));
        }
    }

    #[test]
    fn creation_error_preserves_retry_after_and_seal_failure_status_maps_missing_and_changed() {
        use crate::application::lifecycle::SealError;
        let r = creation_error(
            CreationError {
                kind: CreationFailure::Opening,
                code: "shard_moving",
                message: "retry".into(),
                owner: None,
                retry_after: Some(4),
            },
            None,
        );
        assert_eq!(r.status().as_u16(), 503);
        assert_eq!(
            r.headers().get("retry-after").and_then(|v| v.to_str().ok()),
            Some("4")
        );
        assert_eq!(
            super::seal_failure_status(&SealError::Missing),
            (axum::http::StatusCode::NOT_FOUND, "not_found", false)
        );
        assert_eq!(
            super::seal_failure_status(&SealError::ChangedIncarnation),
            (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "seal_incomplete",
                true
            )
        );
        assert_eq!(
            super::seal_failure_status(&SealError::Conflict("x".into())),
            (axum::http::StatusCode::CONFLICT, "sealing", true)
        );
        assert_eq!(
            super::seal_failure_status(&SealError::AlreadySealed),
            (axum::http::StatusCode::CONFLICT, "sealed", false)
        );
        assert_eq!(
            super::seal_failure_status(&SealError::Storage("io".into())),
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                true
            )
        );
        assert_eq!(
            super::super::seal_error_response("s", &SealError::Missing).status(),
            axum::http::StatusCode::NOT_FOUND
        );
    }
}
