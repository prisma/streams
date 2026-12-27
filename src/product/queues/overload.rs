//! Queue requests under the cell's overload gates (layout 6A package 1,
//! DESIGN-6A §4.1): on a cell that streams and queues share, a queue
//! request meets the gates a product request meets, so a queue flood is
//! shed where an append flood is and never sheds its neighbours instead.
//!
//! Fair shedding (`admission::fair_shed`, edge change #184): once its
//! project is admitted, a verified queue request binds its project's share
//! and is judged by the project's share of the cell's recently offered
//! requests, which project admission already counts. Over the RSS shed
//! line or at the in-flight cap a blamed project's every queue request is
//! refused (`read_memory::blamed_refusal`), its body read and dropped
//! first, as a product request's is.
//!
//! The project memory line (round 13 and shared cells H3): a queue write
//! (a `POST`: a send, a claim, a settle or a verb) is refused while its
//! project's estimated pressure is over its line, as an append is, and
//! every queue body is charged to its project's buffered-body pressure
//! while it is buffered and until the queue answers (`admission::body`).
//!
//! The RSS write shed (R25-E, edge changes #183 and #184): over the shed
//! line a send or a settle is refused before its body is read, as an
//! append is; claims, the other verbs and the reads are not. And at the
//! in-flight write cap a send or a settle is refused once its body is
//! buffered, as an append is (`admit_write_inflight`). A claim that carries
//! settles meets a settle's gates, once its body says so (edge change #321).

use axum::http::Method;
use axum::response::Response;

use super::super::append_error::render_product_append_error;
use super::super::read_memory::{SHED_DISCARD_WAIT, blamed_refusal, memory_pressure};
use super::super::{AppState, project_memory_gate};
use super::Resource;
use super::document::Document;
use crate::admission::body::BodyRefusal;
use crate::application::append::{AppendCode, AppendFailure, FailureClass as AppendFailureClass};
use crate::application::queues::{FailureClass, SettleVerb, fail};
use crate::auth::RequestPrincipal;
use crate::quota::BufferedBodyGuard;

/// Bind the served request's project share and judge its load, once its
/// project is admitted.
pub(super) fn judge(state: &AppState, principal: Option<&RequestPrincipal>) {
    crate::admission::park::bind_principal(&state.quotas, principal);
    crate::admission::park::judge_load(state.config.cli.project_share_k);
}

/// A request's body as its handler takes it: its document, its length, and its
/// charge to its project's buffered-body pressure while the guard is held.
pub(super) struct Body {
    pub(super) document: Document,
    pub(super) bytes: usize,
    pub(super) charge: Option<BufferedBodyGuard>,
}

/// The request's body, buffered whole up to the request-body limit and
/// decoded, or the refusal to answer: before the body, a blamed project's, a
/// write (`POST`) of a project over its memory line (429
/// `container_memory_pressure`, as an append's) or a send or settle the RSS
/// write gate sheds (`rss_shed`), each with the body read and dropped first;
/// while buffering, 429 `container_memory_pressure` when the body would take
/// its project past the line, or 413 `too_large`; once decoded, what the gates
/// that depend on it refuse (`settle_shed`) and a send or settle the in-flight
/// write gate refuses (`inflight_refused`).
pub(super) async fn body(
    state: &AppState,
    principal: Option<&RequestPrincipal>,
    method: &Method,
    resource: &Resource,
    incoming: axum::body::Body,
) -> Result<Body, Box<Response>> {
    let limit = state.config.cli.max_request_body_bytes;
    let refusal = blamed_refusal(state, principal).or_else(|| {
        (method == Method::POST)
            .then(|| project_memory_gate(state, principal))
            .flatten()
    });
    let refusal = match refusal {
        Some(refusal) => Some(refusal),
        None => rss_shed(state, resource).await,
    };
    if let Some(refusal) = refusal {
        let bound = u64::try_from(limit).unwrap_or(u64::MAX);
        crate::admission::body::discard_within(incoming, bound, SHED_DISCARD_WAIT).await;
        return Err(Box::new(refusal));
    }
    let buffered = crate::admission::body::buffer_within(
        incoming,
        limit,
        principal.and_then(|p| state.quotas.pressure_handle(&p.project_id)),
        (state.admission).project_memory_line(super::super::read_memory::weight_of(principal)),
    )
    .await
    .map_err(|refusal| {
        Box::new(match refusal {
            BodyRefusal::TooLarge => {
                super::failure_response(fail(FailureClass::TooLarge, "too_large", "body too large"))
            }
            BodyRefusal::MemoryPressure => memory_pressure(principal.map(|p| &p.project_id)),
        })
    })?;
    let (raw, charge) = buffered;
    let document = Document::decode(resource, method, &raw);
    let settles = settles(&document);
    let refusal = match settle_shed(state, resource, settles).await {
        Some(refusal) => Some(refusal),
        None => inflight_refused(state, resource, settles).await,
    };
    match refusal {
        Some(refusal) => Err(Box::new(refusal)),
        None => Ok(Body {
            document,
            bytes: raw.len(),
            charge,
        }),
    }
}

/// What a request's settle operations do to the leases they name.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Settling {
    /// It carries none, or none that decodes (its handler's 400).
    Nothing,
    /// Each ends its lease: they drain the queue.
    Ends,
    /// One extends its lease, which keeps its message in memory.
    Extends,
}

fn settles(document: &Document) -> Settling {
    let ops = match document {
        Document::Settle(Ok(input)) => &input.ops[..],
        Document::Claim(Ok(input)) => input.settle.as_deref().unwrap_or_default(),
        _ => &[],
    };
    if ops.iter().any(|op| op.op == SettleVerb::Extend) {
        Settling::Extends
    } else if ops.is_empty() {
        Settling::Nothing
    } else {
        Settling::Ends
    }
}

/// The in-flight write gate's refusal of a send or a settle, a claim's
/// included, as an append meets it once its body is buffered
/// (`AdmissionController::admit_write_inflight`, edge changes #79 and #185: 429
/// `rate_limited`, Retry-After 1, after a 25 ms tarpit; a spared project passes
/// up to the cap x 5/4).
async fn inflight_refused(
    state: &AppState,
    resource: &Resource,
    settles: Settling,
) -> Option<Response> {
    let writes = writes_like_append(resource) || settles != Settling::Nothing;
    if !writes || state.admission.admit_write_inflight().is_ok() {
        return None;
    }
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    let failure = AppendFailure::new(
        AppendFailureClass::Capacity,
        AppendCode::Overloaded,
        "instance at admission capacity; retry",
    )
    .retry(1);
    Some(render_product_append_error(failure))
}

/// Whether the request writes as an append does whatever its body says: a
/// send (one message or a batch) or a settle.
fn writes_like_append(resource: &Resource) -> bool {
    matches!(
        resource,
        Resource::Messages | Resource::MessagesBatch | Resource::GroupVerb("settle")
    )
}

/// The RSS write gate's refusal before the body, as an append meets it
/// (`application::append::memory_gate`, edge changes #183 and #184: 429
/// `rate_limited`, Retry-After 2, after the gate's tarpit; a spared project
/// passes up to the hard line): of a send, and of a settle only past the hard
/// line (`admit_lease_ending_write`, #191 as ruled), since what it does to its
/// leases is judged once its body is read (`settle_shed`).
async fn rss_shed(state: &AppState, resource: &Resource) -> Option<Response> {
    if matches!(resource, Resource::GroupVerb("settle")) {
        state.admission.admit_lease_ending_write().err()?;
        return Some(memory_refusal().await);
    }
    if !writes_like_append(resource) {
        return None;
    }
    let gate = crate::application::append::memory_gate(&state.admission);
    let failure = gate.await.err()?;
    Some(render_product_append_error(failure))
}

/// The RSS write gate's refusal of what a settle does, once its body is read:
/// one that extends a lease keeps its message in memory and meets the append
/// rule; one that only ends leases drains the queue and passes up to the hard
/// line, which a claim's settles meet here and a settle met before its body.
async fn settle_shed(state: &AppState, resource: &Resource, settles: Settling) -> Option<Response> {
    if settles == Settling::Nothing {
        return None;
    }
    if settles == Settling::Extends {
        let gate = crate::application::append::memory_gate(&state.admission);
        let failure = gate.await.err()?;
        return Some(render_product_append_error(failure));
    }
    if matches!(resource, Resource::GroupVerb("settle")) {
        return None;
    }
    state.admission.admit_lease_ending_write().err()?;
    Some(memory_refusal().await)
}

/// The RSS shed's answer, as `application::append::memory_gate` renders it
/// after its tarpit: 429 `rate_limited`, Retry-After 2.
async fn memory_refusal() -> Response {
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    let failure = AppendFailure::new(
        AppendFailureClass::Capacity,
        AppendCode::Overloaded,
        "instance memory pressure; retry",
    )
    .retry(2);
    render_product_append_error(failure)
}
