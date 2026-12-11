//! The queue routes' handlers: decode the request document, run the
//! workflow, render its answer (the HTTP contract of docs/QUEUES-DESIGN.md
//! §11).
use std::sync::Arc;

use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;

use super::super::AppState;
use super::{Resource, failure_response};
use crate::application::queues::{
    ClaimInput, CreateFailure, FailureClass, IdsInput, OpsInput, PageAt, QueueFailure,
    QueueService, QueueTarget, RedriveInput, SendBatchInput, SendInput, SettleInput, View,
    WakeupInput, decode_key, fail, summarize_ops,
};
use crate::native_queue::QueueConfig;

/// One authenticated, admitted queue request.
pub(super) struct Request {
    sref: crate::tenant::TenantStreamRef,
    resource: Resource,
    method: Method,
    headers: HeaderMap,
    query: String,
    body: Bytes,
}

impl Request {
    pub(super) fn new(
        sref: crate::tenant::TenantStreamRef,
        resource: Resource,
        method: &Method,
        parts: axum::http::request::Parts,
        body: Bytes,
    ) -> Self {
        let query = parts.uri.query().unwrap_or("").to_string();
        Self {
            sref,
            resource,
            method: method.clone(),
            headers: parts.headers,
            query,
            body,
        }
    }
}

/// What a handler sees: the parsed request with its body read.
struct Call<'a> {
    svc: QueueService,
    sref: crate::tenant::TenantStreamRef,
    headers: HeaderMap,
    query: String,
    body: Bytes,
    principal: Option<&'a crate::auth::RequestPrincipal>,
}

type Answer = Result<Response, QueueFailure>;

pub(super) async fn dispatch(
    state: &Arc<AppState>,
    r: Request,
    principal: Option<&crate::auth::RequestPrincipal>,
) -> Response {
    let call = Call {
        svc: state.queue_service(),
        sref: r.sref,
        headers: r.headers,
        query: r.query,
        body: r.body,
        principal,
    };
    let answer = match (r.resource, r.method) {
        (Resource::Queue, m) => queue(&call, &m).await,
        (Resource::Messages, _) => send(state, &call, false).await,
        (Resource::MessagesBatch, _) => send(state, &call, true).await,
        (Resource::Message(id), _) => message(state, &call, &id).await,
        (Resource::GroupVerb("claim"), _) => claim(state, &call).await,
        (Resource::QueueVerb("ops"), _) => ops(state, &call).await,
        (Resource::QueueVerb(verb) | Resource::GroupVerb(verb), _) => {
            verb_call(state, &call, verb).await
        }
        (Resource::GroupView("wakeup"), m) => wakeup(&call, m == Method::PUT).await,
        (Resource::GroupView(view), _) => page(state, &call, view == "failed").await,
    };
    answer.unwrap_or_else(failure_response)
}

pub(super) fn json<T: Serialize>(status: StatusCode, value: &T) -> Response {
    match serde_json::to_vec(value) {
        Ok(body) => (
            status,
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            body,
        )
            .into_response(),
        Err(e) => failure_response(fail(FailureClass::Internal, "internal", e.to_string())),
    }
}

/// The request document; an empty body is the type's default.
fn doc<T: DeserializeOwned + Default>(body: &Bytes) -> Result<T, QueueFailure> {
    if body.is_empty() {
        return Ok(T::default());
    }
    required(body)
}

fn required<T: DeserializeOwned>(body: &Bytes) -> Result<T, QueueFailure> {
    serde_json::from_slice(body).map_err(|e| {
        fail(
            FailureClass::Invalid,
            "invalid_body",
            format!("request document: {e}"),
        )
    })
}

impl Call<'_> {
    fn key_header(&self) -> Option<&str> {
        self.headers
            .get("prisma-encryption-key")
            .and_then(|v| v.to_str().ok())
    }
    async fn target(&self) -> Result<QueueTarget, QueueFailure> {
        self.svc.target(&self.sref).await
    }
    fn name(&self) -> &str {
        self.sref.name().as_str()
    }
}

async fn queue(c: &Call<'_>, method: &Method) -> Answer {
    match *method {
        Method::PUT => create(c).await,
        Method::GET => stats(c).await,
        Method::DELETE => {
            let t = c.target().await?;
            c.svc.delete(&t).await?;
            Ok(json(StatusCode::ACCEPTED, &json!({ "deleting": true })))
        }
        _ => {
            let t = c.target().await?;
            let patch = required::<serde_json::Value>(&c.body)?;
            let cfg = c.svc.update(&t, patch).await?;
            Ok(json(
                StatusCode::OK,
                &json!({ "name": c.name(), "config": cfg }),
            ))
        }
    }
}

async fn create(c: &Call<'_>) -> Answer {
    let key = decode_key(c.key_header())?;
    let cfg: QueueConfig =
        doc(&c.body).map_err(|f| fail(FailureClass::Invalid, "invalid_config", f.message))?;
    match c.svc.create(&c.sref, key, cfg, c.principal).await {
        Ok((created, cfg)) => {
            let status = if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            };
            Ok(json(status, &json!({ "name": c.name(), "config": cfg })))
        }
        Err(CreateFailure::Queue(f)) => Err(f),
        Err(CreateFailure::Quota(r)) => Ok(super::super::quota_refusal_response(&r)),
    }
}

/// `GET /v1/queues/{name}`: configuration and stats. A deleting queue
/// resumes its cleanup.
async fn stats(c: &Call<'_>) -> Answer {
    let t = c.target().await?;
    let s = c.svc.state(&t).await?;
    if s.deleting {
        c.svc.resume_cleanup(&t);
    }
    // Due: queued and not open nor scheduled for later (S3b-DESIGN §14.2).
    let open = s.leased.saturating_add(s.retrying);
    let waiting = open.saturating_add(s.scheduled);
    Ok(json(
        StatusCode::OK,
        &json!({
            "name": c.name(),
            "config": s.cfg,
            "deleting": s.deleting,
            "stats": {
                "due": s.queued_messages.saturating_sub(waiting),
                "scheduled": s.scheduled,
                "leased": s.leased,
                "retrying": s.retrying,
                "failed": s.failed,
                "oldestDueAgeMs": null,
                "nextAvailableAt": null,
                "paused": s.paused,
                "retentionGap": { "count": s.gap_count },
                "queuedBytes": s.queued_bytes,
                "queuedMessages": s.queued_messages,
                "counters": s.counters,
            },
        }),
    ))
}

async fn send(state: &AppState, c: &Call<'_>, batch: bool) -> Answer {
    let body_bytes = u64::try_from(c.body.len()).unwrap_or(u64::MAX);
    let _queued_charge = if let Some(p) = c.principal {
        match state
            .quotas
            .charge_queued(&p.project_id, &p.quotas, body_bytes)
        {
            Ok(g) => g,
            Err(r) => {
                return Ok(crate::audit::tag_project(
                    super::super::quota_refusal_response(&r),
                    &p.project_id,
                ));
            }
        }
    } else {
        None
    };
    let t = c.target().await?;
    let key = QueueService::key(&t, c.key_header())?;
    let inputs = if batch {
        required::<SendBatchInput>(&c.body)?.messages
    } else {
        vec![required::<SendInput>(&c.body)?]
    };
    if let Some(p) = c.principal
        && !inputs.is_empty()
        && let Err(r) = state.quotas.admit_append(
            &p.project_id,
            &p.quotas,
            body_bytes,
            inputs.len() as u64,
            crate::shard::now_ms(),
        )
    {
        return Ok(crate::audit::tag_project(
            super::super::quota_refusal_response(&r),
            &p.project_id,
        ));
    }
    let sent = c.svc.send(&t, &key, inputs).await?;
    if batch {
        #[derive(Serialize)]
        struct BatchOut<T> {
            results: T,
        }
        return Ok(json(StatusCode::CREATED, &BatchOut { results: sent }));
    }
    let status = if sent.iter().any(|s| s.duplicate) {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok(json(status, &sent.first()))
}

/// Render a queue read response, settling its read-memory hold to the
/// exact rendered body size and debiting `read_bytes_per_sec`.
fn json_read<T: Serialize>(state: &AppState, c: &Call<'_>, value: &T) -> Answer {
    let body = serde_json::to_vec(value)
        .map_err(|e| fail(FailureClass::Internal, "internal", e.to_string()))?;
    super::super::debit_read_bytes(state, c.principal, body.len());
    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response())
}

async fn message(state: &AppState, c: &Call<'_>, id: &str) -> Answer {
    if let Some(refusal) = super::super::check_read_quota(state, c.principal) {
        return Ok(refusal);
    }
    let t = c.target().await?;
    let key = QueueService::key(&t, c.key_header())?;
    let msg = c.svc.message(&t, &key, id).await?;
    json_read(state, c, &msg)
}

/// The `:verb` operations of the queue and of its default group.
async fn verb_call(state: &AppState, c: &Call<'_>, verb: &str) -> Answer {
    #[derive(Serialize)]
    struct ResultsOut<T> {
        results: T,
    }
    #[derive(Serialize)]
    struct PausedOut {
        paused: bool,
    }
    let t = c.target().await?;
    match verb {
        "settle" => {
            let input: SettleInput = required(&c.body)?;
            let results = c.svc.settle(&t, input.ops).await?;
            Ok(json(StatusCode::OK, &ResultsOut { results }))
        }
        "pause" | "resume" => {
            let paused = c.svc.pause(&t, verb == "pause").await?;
            Ok(json(StatusCode::OK, &PausedOut { paused }))
        }
        "redrive" => {
            let out = c.svc.redrive(&t, doc::<RedriveInput>(&c.body)?).await?;
            Ok(json(StatusCode::OK, &value(&out)?))
        }
        "discard" | "cancel" => {
            let input: IdsInput = doc(&c.body)?;
            let n = c.svc.count_op(&t, &input.ids, verb == "cancel").await?;
            let field = if verb == "cancel" {
                "cancelled"
            } else {
                "discarded"
            };
            Ok(json(StatusCode::OK, &json!({ field: n })))
        }
        _ => republish(state, c, &t).await,
    }
}

/// `POST /v1/queues/{name}:ops`: run multiple queue operations in one atomic
/// committer turn and one WAL durability barrier (edge change #289).
async fn ops(state: &AppState, c: &Call<'_>) -> Answer {
    #[derive(Serialize)]
    struct OpsOut<T> {
        results: T,
    }
    let input: OpsInput = required(&c.body)?;
    let plan = summarize_ops(&input.ops);
    if plan.has_claim
        && let Some(refusal) = super::super::check_read_quota(state, c.principal)
    {
        return Ok(refusal);
    }
    let body_bytes = u64::try_from(c.body.len()).unwrap_or(u64::MAX);
    let _queued_charge = if plan.send_messages > 0
        && let Some(p) = c.principal
    {
        match state
            .quotas
            .charge_queued(&p.project_id, &p.quotas, body_bytes)
        {
            Ok(g) => g,
            Err(r) => {
                return Ok(crate::audit::tag_project(
                    super::super::quota_refusal_response(&r),
                    &p.project_id,
                ));
            }
        }
    } else {
        None
    };
    let t = c.target().await?;
    let key = if plan.needs_key {
        Some(QueueService::key(&t, c.key_header())?)
    } else {
        None
    };
    if plan.send_messages > 0
        && let Some(p) = c.principal
        && let Err(r) = state.quotas.admit_append(
            &p.project_id,
            &p.quotas,
            body_bytes,
            plan.send_messages,
            crate::shard::now_ms(),
        )
    {
        return Ok(crate::audit::tag_project(
            super::super::quota_refusal_response(&r),
            &p.project_id,
        ));
    }
    let results = c.svc.ops(&t, key.as_ref(), input.ops).await?;
    let out = OpsOut { results };
    if plan.has_claim {
        json_read(state, c, &out)
    } else {
        Ok(json(StatusCode::OK, &out))
    }
}

/// `groups/default:claim`: enforces `read_bytes_per_sec`, claims messages,
/// settles the request's read hold to the rendered page size, and debits
/// the served bytes against the container's read-byte bucket.
async fn claim(state: &AppState, c: &Call<'_>) -> Answer {
    if let Some(refusal) = super::super::check_read_quota(state, c.principal) {
        return Ok(refusal);
    }
    let t = c.target().await?;
    let key = QueueService::key(&t, c.key_header())?;
    let input: ClaimInput = doc(&c.body)?;
    let claimed = c.svc.claim(&t, &key, input).await?;
    json_read(state, c, &claimed)
}

async fn republish(state: &AppState, c: &Call<'_>, t: &QueueTarget) -> Answer {
    if let Some(refusal) = super::super::check_read_quota(state, c.principal) {
        return Ok(refusal);
    }
    if let Err(refusal) =
        crate::admission::park::reserve_read(crate::admission::read_memory::READ_INITIAL_RESERVE)
            .await
    {
        let resp = super::super::read_memory::refusal_response(refusal);
        return Ok(match c.principal {
            Some(p) if refusal == crate::admission::read_memory::ReadRefusal::Project => {
                crate::audit::tag_project(resp, &p.project_id)
            }
            _ => resp,
        });
    }
    let key = QueueService::key(t, c.key_header())?;
    let input: IdsInput = doc(&c.body)?;
    let pairs = c.svc.republish(t, &key, &input.ids).await?;
    let results: Vec<_> = pairs
        .into_iter()
        .map(|(from, id)| json!({ "from": from, "id": id }))
        .collect();
    Ok(json(StatusCode::OK, &json!({ "results": results })))
}

fn value<T: Serialize>(v: &T) -> Result<serde_json::Value, QueueFailure> {
    serde_json::to_value(v).map_err(|e| fail(FailureClass::Internal, "internal", e.to_string()))
}

/// The failed (`failed`) or pending view: `?limit=&cursor=`.
async fn page(state: &AppState, c: &Call<'_>, failed: bool) -> Answer {
    if let Some(refusal) = super::super::check_read_quota(state, c.principal) {
        return Ok(refusal);
    }
    let t = c.target().await?;
    let key = QueueService::key(&t, c.key_header())?;
    let mut q = super::super::parse_query(&c.query);
    let limit = match q.remove("limit") {
        Some(l) => Some(l.parse::<usize>().map_err(|_| {
            fail(
                FailureClass::Invalid,
                "invalid_query",
                "limit is a positive integer",
            )
        })?),
        None => None,
    };
    let view = if failed { View::Failed } else { View::Pending };
    let at = PageAt {
        cursor: q.remove("cursor").filter(|c| !c.is_empty()),
        limit,
    };
    let page = c.svc.page(&t, &key, view, at).await?;
    json_read(state, c, &page)
}

/// `PUT` (set, answering the secret once) or `DELETE` the default group's
/// wake-up subscription.
async fn wakeup(c: &Call<'_>, set: bool) -> Answer {
    let t = c.target().await?;
    if !set {
        c.svc.wakeup(&t, None).await?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    let input: WakeupInput = required(&c.body)?;
    Ok(json(
        StatusCode::OK,
        &c.svc.wakeup(&t, Some(input.url)).await?,
    ))
}
