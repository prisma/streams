//! Queue streams on the stream surfaces (docs/QUEUES-DESIGN.md §4): a
//! queue is reached only through `/v1/queues`, so every `/v1/streams` and
//! raw `/v1/stream` request that names a queue stream is refused 409
//! `queue_via_queue_routes` (edge change #186) before its handler runs.
use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::http::{Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;
use axum::routing::MethodRouter;

use super::super::AppState;
use super::super::internal::DescriptorReadAnswer;

fn queue_via_queue_routes() -> Response {
    super::super::perr(
        StatusCode::CONFLICT,
        "queue_via_queue_routes",
        "this stream is a queue; use the /v1/queues routes",
        None,
        false,
    )
}

/// Whether `sref` names a live stream of the queue kind.
async fn names_a_queue(
    state: &AppState,
    sref: &crate::tenant::TenantStreamRef,
) -> Result<bool, object_store::Error> {
    state.registry.is_live_queue(sref).await
}

/// The product entry's name refusals, after authentication and admission
/// and before the body is read: the system namespace (the leading `_`
/// segment belongs to the telemetry planes and no customer credential
/// reaches it; usage lookups under `{name}/usage` are a customer stream's
/// sub-resource and unaffected), then a queue stream under any route.
// mt-lint: allow(name-param-shared-core): the product entry's route path at ingress, qualified below with the verified principal's project
pub(crate) async fn stream_refusal(
    state: &AppState,
    principal: Option<&crate::auth::RequestPrincipal>,
    method: &Method,
    name: &str,
) -> Option<Response> {
    if crate::billing::is_reserved_stream(name) {
        let mut r = crate::audit::tag(
            super::super::perr(
                StatusCode::FORBIDDEN,
                "reserved_stream",
                "names beginning with '_' are reserved for the system",
                None,
                false,
            ),
            "reserved_stream",
        );
        if let Some(p) = principal {
            r = crate::audit::tag_project(r, &p.project_id);
        }
        return Some(r);
    }
    // A preflight names no tenant here.
    let enforce = state.auth.mode == crate::auth::AuthMode::Enforce;
    if method == Method::OPTIONS || (enforce && principal.is_none()) {
        return None;
    }
    let route = super::super::classify_route(name).ok()?;
    let stream = super::super::route_stream_name(&route);
    // mt-lint: allow(stream-ref-construction): ingress — the product entry's stream qualified with the verified principal's project, as product.rs does
    let sref = super::tenant_of(state, principal).stream_ref(stream);
    // The request's descriptor read: a store failure answers as every
    // product handler's own read does (edge change #64).
    match names_a_queue(state, &sref).await {
        Ok(queue) => queue.then(queue_via_queue_routes),
        Err(e) => Some(e.descriptor_read_answer()),
    }
}

/// `route` (the raw `/v1/stream/{*name}` surface) with queue streams
/// refused for the deployment credential; any other request passes to the
/// route, which answers it as before.
pub(crate) fn guard_raw(
    state: &Arc<AppState>,
    route: MethodRouter<Arc<AppState>>,
) -> MethodRouter<Arc<AppState>> {
    // Built once at boot: the shard sweepers sign wake-up notifications
    // with this deployment's root from the first moment, not from the first
    // queue request after a restart (Fable code review H3).
    if let Some(root) = state.catalog_cursor_key {
        crate::native_queue::wakeup::install_root(root);
    }
    // Bind registry once at router construction so shard open, fence/death, and
    // retirement expire per-prefix cached descriptors (edge change #331).
    state.shards.bind_registry(&state.registry);
    route.layer(axum::middleware::from_fn_with_state(
        state.clone(),
        raw_guard,
    ))
}

/// Whether the raw surface authorizes `method` with `presented` bearer
/// token: in enforce mode, either the inbound static peer bridge or a
/// workload JWT carrying the method's raw operation claim; otherwise the
/// deployment bearer.
fn raw_authorized(state: &AppState, method: &Method, presented: Option<&str>) -> bool {
    if state.auth.mode != crate::auth::AuthMode::Enforce {
        return state.bearer.authorizes(presented, state.auth.mode);
    }
    if state.peer.inbound_static_ok(presented) {
        return true;
    }
    let claim = match *method {
        Method::PUT | Method::DELETE => "raw-lifecycle",
        Method::POST => "raw-append",
        _ => "raw-read",
    };
    presented.is_some_and(|t| {
        state
            .auth
            .verify_internal(t, crate::shard::now_ms() / 1000)
            .ok()
            .is_some_and(|p| p.operations.iter().any(|o| o == claim))
    })
}

fn raw_unavailable(code: &'static str, retry_after_secs: u64) -> Response {
    use axum::http::HeaderValue;
    let body = format!(
        r#"{{"error":{{"code":"{code}","message":"shard not currently serving here; retry"}}}}"#
    );
    let mut resp = Response::new(axum::body::Body::from(body));
    *resp.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let retry = HeaderValue::from_str(&retry_after_secs.max(1).to_string())
        .unwrap_or_else(|_| HeaderValue::from_static("1"));
    headers.insert(header::RETRY_AFTER, retry);
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

async fn raw_guard(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
    req: Request,
    next: Next,
) -> Response {
    let presented = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let authorized = raw_authorized(&state, req.method(), presented);
    let canonical = crate::tenant::CanonicalStreamName::new(&name).is_ok();
    if authorized && canonical && req.method() != Method::OPTIONS {
        let reserved = crate::billing::is_reserved_stream(&name);
        if !reserved
            && matches!(
                *req.method(),
                Method::GET | Method::HEAD | Method::PUT | Method::POST | Method::DELETE
            )
            && state.ownership.awaits_view()
        {
            return raw_unavailable(crate::ownership::NO_VIEW, 1);
        }
        // mt-lint: allow(raw-adapter-sref): the raw surface's own route layer, deriving the identity stream_entry_inner derives for the same path
        let sref = state.deployment.raw_adapter_sref(&name);
        if !reserved && matches!(*req.method(), Method::PUT | Method::DELETE) {
            let prefix = state
                .shards
                .prefix_for(&crate::crypto::RouteHash::for_stream(&sref).0);
            if state.ownership.foreign_owner(&prefix).is_none()
                && let Some((code, retry_after)) = state.shards.unavailable_here(&prefix)
            {
                return raw_unavailable(code, retry_after);
            }
        }
        // An unreadable registry decides nothing here: the raw handler
        // reads the descriptor again and answers.
        if names_a_queue(&state, &sref).await.unwrap_or(false) {
            return queue_via_queue_routes();
        }
    }
    next.run(req).await
}
