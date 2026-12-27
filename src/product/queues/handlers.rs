//! The queue routes' handlers: take the request's document, run the workflow,
//! render its answer (the HTTP contract of docs/QUEUES-DESIGN.md §11).
use std::sync::Arc;

use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use super::super::AppState;
use super::document::Document;
use super::{Resource, failure_response};
use crate::application::queues::{
    ClaimInput, CreateFailure, FailureClass, IdsInput, PageAt, QueueFailure, QueueService,
    QueueStatsView, QueueTarget, RedriveInput, SendInput, SettleInput, View, WakeupInput,
    decode_key, fail,
};
use crate::native_queue::QueueConfig;

/// One authenticated, admitted queue request with its document decoded.
pub(super) struct Request {
    sref: crate::tenant::TenantStreamRef,
    resource: Resource,
    method: Method,
    headers: HeaderMap,
    query: String,
    document: Document,
    body_bytes: usize,
}

impl Request {
    pub(super) fn new(
        sref: crate::tenant::TenantStreamRef,
        resource: Resource,
        method: &Method,
        parts: axum::http::request::Parts,
        body: (Document, usize),
    ) -> Self {
        let query = parts.uri.query().unwrap_or("").to_string();
        let (document, body_bytes) = body;
        Self {
            sref,
            resource,
            method: method.clone(),
            headers: parts.headers,
            query,
            document,
            body_bytes,
        }
    }
}

/// What a handler sees of its request beside its document.
struct Call<'a> {
    svc: QueueService,
    sref: crate::tenant::TenantStreamRef,
    headers: HeaderMap,
    query: String,
    body_bytes: usize,
    principal: Option<&'a crate::auth::RequestPrincipal>,
}

/// A document as `Document::decode` left it: a handler that takes one answers
/// its refusal where it needs it, after the queue and the key are checked.
type Decoded<T> = Result<T, QueueFailure>;

type Answer = Result<Response, QueueFailure>;

#[derive(Serialize)]
struct ResultsOut<T> {
    results: T,
}

/// A queue as its create and its update answer it.
#[derive(Serialize)]
struct Configured<'a> {
    name: &'a str,
    config: QueueConfig,
}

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
        body_bytes: r.body_bytes,
        principal,
    };
    let c = &call;
    let answer = match (r.resource, r.document) {
        (_, Document::Create(cfg)) => create(c, cfg).await,
        (_, Document::Update(patch)) => update(c, patch).await,
        (_, Document::Send(input)) => send(state, c, input.map(|m| vec![m]), false).await,
        (_, Document::SendBatch(input)) => send(state, c, input.map(|b| b.messages), true).await,
        (_, Document::Claim(input)) => claim(state, c, input).await,
        (_, Document::Settle(input)) => settle(c, input).await,
        (_, Document::Redrive(input)) => redrive(c, input).await,
        (Resource::QueueVerb("republish"), Document::Ids(input)) => {
            republish(state, c, input).await
        }
        (resource, Document::Ids(input)) => {
            end(c, input, resource == Resource::QueueVerb("cancel")).await
        }
        (_, Document::Wakeup(input)) => set_wakeup(c, input).await,
        (Resource::Queue, Document::None) if r.method == Method::DELETE => delete(c).await,
        (Resource::Queue, Document::None) => stats(c).await,
        (Resource::Message(id), Document::None) => message(state, c, &id).await,
        (Resource::GroupVerb(verb), Document::None) => pause(c, verb == "pause").await,
        (Resource::GroupView("wakeup"), Document::None) => remove_wakeup(c).await,
        (Resource::GroupView(view), Document::None) => page(state, c, view == "failed").await,
        (Resource::QueueVerb(_) | Resource::Messages | Resource::MessagesBatch, _) => {
            Err(fail(FailureClass::Internal, "internal", "no document"))
        }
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
    fn body_bytes(&self) -> u64 {
        u64::try_from(self.body_bytes).unwrap_or(u64::MAX)
    }
    fn charge_queued(
        &self,
        state: &AppState,
        bytes: u64,
    ) -> Result<Option<impl Drop>, Box<Response>> {
        let Some(p) = self.principal else {
            return Ok(None);
        };
        state
            .quotas
            .charge_queued(&p.project_id, &p.quotas, bytes)
            .map_err(|r| {
                Box::new(crate::audit::tag_project(
                    super::super::quota_refusal_response(&r),
                    &p.project_id,
                ))
            })
    }
    fn admit_append(&self, state: &AppState, bytes: u64, messages: u64) -> Option<Response> {
        let p = self.principal?;
        if messages == 0 {
            return None;
        }
        state
            .quotas
            .admit_append(
                &p.project_id,
                &p.quotas,
                bytes,
                messages,
                crate::shard::now_ms(),
            )
            .err()
            .map(|r| {
                crate::audit::tag_project(super::super::quota_refusal_response(&r), &p.project_id)
            })
    }
}

async fn delete(c: &Call<'_>) -> Answer {
    #[derive(Serialize)]
    struct Deleting {
        deleting: bool,
    }
    let t = c.target().await?;
    c.svc.delete(&t).await?;
    Ok(json(StatusCode::ACCEPTED, &Deleting { deleting: true }))
}

async fn update(c: &Call<'_>, patch: Decoded<serde_json::Value>) -> Answer {
    let t = c.target().await?;
    let config = c.svc.update(&t, patch?).await?;
    let name = c.name();
    Ok(json(StatusCode::OK, &Configured { name, config }))
}

async fn create(c: &Call<'_>, cfg: Decoded<QueueConfig>) -> Answer {
    let key = decode_key(c.key_header())?;
    let cfg = cfg?;
    match c.svc.create(&c.sref, key, cfg, c.principal).await {
        Ok((created, config)) => {
            let status = if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            };
            let name = c.name();
            Ok(json(status, &Configured { name, config }))
        }
        Err(CreateFailure::Queue(f)) => Err(f),
        Err(CreateFailure::Quota(r)) => Ok(super::super::quota_refusal_response(&r)),
    }
}

/// `GET /v1/queues/{name}`: configuration and stats. A deleting queue
/// resumes its cleanup.
async fn stats(c: &Call<'_>) -> Answer {
    #[derive(Serialize)]
    struct QueueOut<'a> {
        #[serde(flatten)]
        queue: Configured<'a>,
        deleting: bool,
        stats: QueueStatsView,
    }
    let t = c.target().await?;
    let s = c.svc.state(&t).await?;
    if s.deleting {
        c.svc.resume_cleanup(&t);
    }
    Ok(json(
        StatusCode::OK,
        &QueueOut {
            stats: QueueStatsView::of(&s),
            deleting: s.deleting,
            queue: Configured {
                name: c.name(),
                config: s.cfg,
            },
        },
    ))
}

async fn send(
    state: &AppState,
    c: &Call<'_>,
    inputs: Decoded<Vec<SendInput>>,
    batch: bool,
) -> Answer {
    let body_bytes = c.body_bytes();
    let _queued_charge = match c.charge_queued(state, body_bytes) {
        Ok(g) => g,
        Err(refusal) => return Ok(*refusal),
    };
    let t = c.target().await?;
    let key = QueueService::key(&t, c.key_header())?;
    let inputs = inputs?;
    if let Some(refusal) = c.admit_append(state, body_bytes, inputs.len() as u64) {
        return Ok(refusal);
    }
    let sent = c.svc.send(&t, &key, inputs).await?;
    if batch {
        return Ok(json(StatusCode::CREATED, &ResultsOut { results: sent }));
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

async fn settle(c: &Call<'_>, input: Decoded<SettleInput>) -> Answer {
    let t = c.target().await?;
    let results = c.svc.settle(&t, input?.ops).await?;
    Ok(json(StatusCode::OK, &ResultsOut { results }))
}

async fn pause(c: &Call<'_>, paused: bool) -> Answer {
    #[derive(Serialize)]
    struct PausedOut {
        paused: bool,
    }
    let t = c.target().await?;
    let paused = c.svc.pause(&t, paused).await?;
    Ok(json(StatusCode::OK, &PausedOut { paused }))
}

async fn redrive(c: &Call<'_>, input: Decoded<RedriveInput>) -> Answer {
    let t = c.target().await?;
    let out = c.svc.redrive(&t, input?).await?;
    Ok(json(StatusCode::OK, &out))
}

/// End the messages a request names: cancel them queue-wide, or discard the
/// failed ones.
async fn end(c: &Call<'_>, input: Decoded<IdsInput>, cancel: bool) -> Answer {
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    enum Ended {
        Cancelled(u64),
        Discarded(u64),
    }
    let t = c.target().await?;
    let n = c.svc.count_op(&t, &input?.ids, cancel).await?;
    let ended = if cancel {
        Ended::Cancelled(n)
    } else {
        Ended::Discarded(n)
    };
    Ok(json(StatusCode::OK, &ended))
}

/// `groups/default:claim`: enforces `read_bytes_per_sec`, claims messages,
/// settles the request's read hold to the rendered page size, and debits
/// the served bytes against the container's read-byte bucket.
async fn claim(state: &AppState, c: &Call<'_>, input: Decoded<ClaimInput>) -> Answer {
    if let Some(refusal) = super::super::check_read_quota(state, c.principal) {
        return Ok(refusal);
    }
    let t = c.target().await?;
    let key = QueueService::key(&t, c.key_header())?;
    let claimed = c.svc.claim(&t, &key, input?).await?;
    json_read(state, c, &claimed)
}

async fn republish(state: &AppState, c: &Call<'_>, input: Decoded<IdsInput>) -> Answer {
    #[derive(Serialize)]
    struct Republished {
        from: String,
        id: String,
    }
    let t = c.target().await?;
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
    let key = QueueService::key(&t, c.key_header())?;
    let pairs = c.svc.republish(&t, &key, &input?.ids).await?;
    let results: Vec<_> = pairs
        .into_iter()
        .map(|(from, id)| Republished { from, id })
        .collect();
    Ok(json(StatusCode::OK, &ResultsOut { results }))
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

/// Set the default group's wake-up subscription, answering its secret once.
async fn set_wakeup(c: &Call<'_>, input: Decoded<WakeupInput>) -> Answer {
    let t = c.target().await?;
    let set = c.svc.wakeup(&t, Some(input?.url)).await?;
    Ok(json(StatusCode::OK, &set))
}

async fn remove_wakeup(c: &Call<'_>) -> Answer {
    let t = c.target().await?;
    c.svc.wakeup(&t, None).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}
