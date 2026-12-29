//! Forwarding a stream request to its stream's owner.
//!
//! A request that reaches an instance which does not own its stream's
//! shard is answered `409 not_ring_owner` with `Streams-Replay-To`, and a
//! router or the SDK replays it to the owner. When the fleet has published
//! the owner's URL, this layer sends the request there itself, once, and
//! answers with the owner's response, so a client that reaches any
//! instance of the fleet is served without a replay of its own. Waiting
//! reads and live feeds are forwarded like any other request: the forward
//! holds a connection on both instances while it waits.
//!
//! - **Fleet-off cells pay nothing.** The layer takes part only on stream
//!   routes of an instance whose peer table is not empty ([`engaged`]); a
//!   standalone cell has none, so its requests reach their handlers as they
//!   arrived, at the cost of one read of the empty table.
//! - **At most two hops, each to a newer topology** (S4-DESIGN §3.4, edge
//!   change #250). The forwarded request carries `Streams-Forwarded: v=<n>`,
//!   the forwarder's topology version. An instance forwards a forwarded
//!   request once more only if its own version is strictly greater than `n`
//!   (a split reached the first owner before it reached the forwarder), and
//!   marks that forward `last`; it never forwards a `last` one. So a bounce
//!   between equal topologies is answered with its `409`, and ownership churn
//!   cannot build a relay cycle. A request whose header is anything else (a
//!   client's own, or a bare legacy value) is never forwarded: a client that
//!   sends the header itself still only opts out of forwarding.
//! - **A newer topology is learnt where it is seen.** Every `409
//!   not_ring_owner` carries `Streams-Topology-Version`. A forwarded request
//!   whose `v` exceeds this instance's version, and an owner's `409` whose
//!   version does, make this instance revalidate its topology first,
//!   coalesced to one read in flight.
//! - **The body is not buffered here.** The handler reads the request
//!   body through [`Deferred`], which takes it at the handler's first read.
//!   A handler that answers `409` without reading it leaves it in place,
//!   and the body is then streamed to the owner as it arrives, so
//!   admission, memory lines and the shed before a body is read all apply
//!   at the owner as they would at a first hop. [`Deferred`] keeps the
//!   frames it hands the handler, up to [`KEPT_BYTES`]: a body the handler
//!   read whole within that bound, as an extractor does before the handler
//!   runs, is forwarded from those frames, which share the handler's bytes.
//!   A handler that read a larger body, or part of one, keeps its `409`,
//!   and the client replays it. Every route that takes a body today (raw
//!   and product appends and creates) reads it whole before it resolves
//!   ownership, so a forward sends at most the 64 KiB already read, from
//!   memory: a client's upload is never inside the forward's answer bound.
//! - **What a failure means.** The owner's unreachable socket answers the
//!   original `409`, so the client can still replay, and so does a read
//!   (`GET`, `HEAD`) that fails or times out after it was sent: it has no
//!   side effect. Any other forward that fails after the request was sent
//!   may have been applied by the owner, so it is answered
//!   `503 forward_failed` with `Retry-After: 1`, never with the
//!   `409` a client would replay as new. It is not marked `retryable`: the
//!   SDK then treats a plain append's outcome as unknown, which it is.
//! - **Bounded.** The owner has 1 s to accept the connection
//!   (`peer::FORWARD_CONNECT`, one transport per instance); past it
//!   nothing was sent and the client gets the `409`. Its answer must begin
//!   within its shard-open wait, the request's own wait and 5 s
//!   ([`answer_bound`]); past that, `503 forward_failed`. Forwards waiting
//!   for their owners at once hold at most a quarter of the in-flight cap
//!   (`admission::forwards`); past it the client gets the `409`, so an
//!   owner that never answers cannot take the non-owner's capacity.
//! - **What the client sees.** The owner's status, headers and body, with
//!   `Streams-Forwarded-To` naming the owner, so a client can address it
//!   next time.

use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::Next;
use axum::response::Response;
use hyper::body::Frame;

use super::AppState;

/// Marks a forwarded request: its receiver serves it or answers its
/// `409`, and never forwards it again.
pub(super) const FORWARDED: &str = "streams-forwarded";

/// Names the owner that served a forwarded request.
const FORWARDED_TO: &str = "streams-forwarded-to";

/// The answering instance's topology version, on every `409 not_ring_owner`.
pub(super) const TOPOLOGY_VERSION: &str = "streams-topology-version";

/// The version of the overrides document a forwarder published (F6 step 8, D7; edge change
/// #266): its own header, so `Streams-Forwarded` and a build without it are unchanged. A receiver
/// that holds another version reads the document once before it resolves the forward, so the
/// target of a planned move learns it owns the shard from the move's first forwarded request.
/// The peer client carries it on a peer read page or span page too (the peer read hop).
use crate::peer::OVERRIDES_VERSION;

/// A forward's hop as its header names it: the forwarder's topology version,
/// and whether it is the last hop. `None` for any other value: a client's
/// own header, or a bare legacy one.
fn hop(headers: &HeaderMap) -> Option<(u64, bool)> {
    let value = headers.get(FORWARDED)?.to_str().ok()?;
    let (version, last) = match value.split_once(';') {
        Some((version, "last" | " last")) => (version, true),
        Some(_) => return None,
        None => (value, false),
    };
    Some((version.strip_prefix("v=")?.parse().ok()?, last))
}

/// The header of a forward this instance sends at `version`: the last hop
/// when it forwards a forwarded request.
fn forwarded_value(version: u64, last: bool) -> String {
    if last {
        format!("v={version}; last")
    } else {
        format!("v={version}")
    }
}

/// Revalidate this instance's topology if `seen` is newer than its own:
/// one read in flight, and none once a read already brought `seen`.
async fn catch_up(state: &AppState, seen: u64) {
    if seen <= state.shards.prefixes().shards.version {
        return;
    }
    let _one = state.shards.revalidation().lock().await;
    if seen <= state.shards.prefixes().shards.version {
        return;
    }
    let now = state.runtime.clock.monotonic();
    let refresh = crate::topology::revalidate::Refresh::of(&state.fleet, &state.ownership);
    let read = crate::topology::revalidate::installed(
        &state.registry,
        &state.shards,
        refresh.as_ref(),
        now,
    );
    if let Err(e) = read.await {
        tracing::debug!("topology revalidation on a newer version {seen}: {e}");
    }
}

/// A forward, or an owner's relayed `409`, naming an overrides version this instance does not hold
/// refreshes its mirror, within `fleet::view::refresh_for`'s bounds (D7; R1-R3).
async fn refresh_overrides(state: &AppState, headers: &HeaderMap) {
    let Some(seen) = headers.get(OVERRIDES_VERSION).and_then(|v| v.to_str().ok()) else {
        return;
    };
    crate::fleet::view::refresh_for(state, seen).await;
}

/// A peer read page or span page (`/v1/internal/segment-read`, `/v1/internal/segment-scan`; F6's
/// peer read hop, addendum 2026-11-18 A1): an `authorized` request naming an overrides version
/// this instance does not hold refreshes its mirror before `route` resolves it. The route's
/// `409` naming the owner to replay to carries this instance's versions back to the asker
/// ([`to_owner`], [`peer_page`]).
pub(super) async fn peer_hop(
    state: &AppState,
    headers: &HeaderMap,
    authorized: bool,
    route: impl Future<Output = Response>,
) -> Response {
    if authorized {
        refresh_overrides(state, headers).await;
    }
    route.await
}

/// `answer` with this instance's topology version, if it is a `409
/// not_ring_owner` (it names the owner to replay to) that carries none yet; and with its overrides
/// version for a peer that `forwarded` the request or asked for a peer page, never for a client
/// (R4: stripped, a relayed owner's copy included).
fn with_version(state: &AppState, mut answer: Response, forwarded: bool) -> Response {
    let refusal = answer.status() == StatusCode::CONFLICT
        && answer.headers().contains_key("streams-replay-to");
    if refusal && !answer.headers().contains_key(TOPOLOGY_VERSION) {
        let version = state.shards.prefixes().shards.version;
        answer
            .headers_mut()
            .insert(TOPOLOGY_VERSION, HeaderValue::from(version));
    }
    if !forwarded {
        answer.headers_mut().remove(OVERRIDES_VERSION);
        return answer;
    }
    // The overrides version beside it (F6 step 8): the forwarder that relays this 409 learns a
    // planned move's new owner from it, as it learns a newer topology from the version above.
    let overrides = HeaderValue::from_str(&state.fleet.standing().tags().tag());
    if refusal
        && !answer.headers().contains_key(OVERRIDES_VERSION)
        && let Ok(overrides) = overrides
    {
        answer.headers_mut().insert(OVERRIDES_VERSION, overrides);
    }
    answer
}

/// The most body bytes a request keeps for a forward once its handler has
/// read them: 64 KiB, sharing the handler's bytes; at most 256 MiB at the
/// default 4,096 requests in flight, under the RSS shed line.
const KEPT_BYTES: usize = 64 << 10;

/// How long, past the owner's shard-open wait and the request's own wait, a
/// forward waits for the owner's answer to begin. Past it the owner may
/// have applied the request: `503 forward_failed`.
const ANSWER_MARGIN: Duration = Duration::from_secs(5);

/// The request body, until the handler or a forward takes it, and the
/// frames the handler read. Single-frame bodies stay inline without a `Vec`
/// heap allocation.
#[derive(Default)]
struct Slot {
    body: Option<Body>,
    kept_first: Option<Bytes>,
    kept_more: Vec<Bytes>,
    kept_bytes: usize,
    /// The handler read more than [`KEPT_BYTES`], or a frame that is not
    /// data, so the frames it read cannot be sent again.
    overflowed: bool,
    /// The handler read the body to its end.
    ended: bool,
}

/// Body payload handed to `reqwest` on a forward: fixed-length `Bytes` whenever
/// the body is empty or already buffered within `KEPT_BYTES` (so `hyper` sends
/// `Content-Length` in one write instead of `Transfer-Encoding: chunked`), or a
/// streaming `Body` for unread bodies.
enum ReplayBody {
    Empty,
    Single(Bytes),
    Stream(Body),
}

fn coalesce_frames(first: Option<Bytes>, more: Vec<Bytes>, total: usize) -> ReplayBody {
    let Some(first) = first else {
        return ReplayBody::Empty;
    };
    if more.is_empty() {
        return ReplayBody::Single(first);
    }
    let mut buf = Vec::with_capacity(total);
    buf.extend_from_slice(&first);
    for frame in more {
        buf.extend_from_slice(&frame);
    }
    ReplayBody::Single(Bytes::from(buf))
}

impl Slot {
    /// What a forward can send: the unread body, or the frames of a body
    /// read whole within the bound.
    fn replay(&mut self) -> Option<ReplayBody> {
        if let Some(body) = self.body.take() {
            return Some(ReplayBody::Stream(body));
        }
        if self.ended && !self.overflowed {
            let first = self.kept_first.take();
            let more = std::mem::take(&mut self.kept_more);
            return Some(coalesce_frames(first, more, self.kept_bytes));
        }
        None
    }

    fn keep(&mut self, frame: &Frame<Bytes>) {
        match frame.data_ref() {
            Some(data) if !self.overflowed && self.kept_bytes + data.len() <= KEPT_BYTES => {
                self.kept_bytes += data.len();
                if self.kept_first.is_none() {
                    self.kept_first = Some(data.clone());
                } else {
                    self.kept_more.push(data.clone());
                }
            }
            _ => {
                self.overflowed = true;
                self.kept_first = None;
                self.kept_more = Vec::new();
            }
        }
    }
}

/// A request a forward sends: its method, target, headers, and body.
struct Held {
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: ReplayBody,
}

/// The middleware: run the request here, and forward it once to the owner
/// when this instance answers that another owns its stream without having
/// read its body.
pub(super) async fn to_owner(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Response {
    let forwarded = hop(request.headers());
    if let Some((seen, _)) = forwarded {
        catch_up(&state, seen).await;
        refresh_overrides(&state, request.headers()).await;
    }
    let peer = forwarded.is_some() || peer_page(request.uri());
    let answer = serve(&state, request, next).await;
    with_version(&state, answer, peer)
}

/// Whether `uri` is a peer read page or span page (the peer read hop): fleet-authorized routes
/// whose `409` carries this instance's overrides version back to the asking peer, as a forward's
/// does (R4 strips it from every other answer).
fn peer_page(uri: &Uri) -> bool {
    let path = uri.path();
    path.starts_with("/v1/internal/segment-read/") || path.starts_with("/v1/internal/segment-scan/")
}

fn uses_deferred(method: &Method) -> bool {
    !matches!(*method, Method::GET | Method::HEAD)
}

/// Serve `request` here, or forward it to its owner (see [`to_owner`]).
async fn serve(state: &AppState, request: Request, next: Next) -> Response {
    let version = state.shards.prefixes().shards.version;
    if !engaged(&state.peer, &request, version) {
        return next.run(request).await;
    }
    let last = hop(request.headers()).is_some();
    let (parts, body) = request.into_parts();
    let (method, uri, headers) = (
        parts.method.clone(),
        parts.uri.clone(),
        parts.headers.clone(),
    );
    let (slot, inner) = if !uses_deferred(&method) {
        (None, Request::from_parts(parts, body))
    } else {
        let deferred = Deferred::new(body);
        let slot = Arc::clone(&deferred.slot);
        (Some(slot), Request::from_parts(parts, Body::new(deferred)))
    };
    let (answer, skipped_sref) = if !last {
        crate::peer::scope_forward_eligible(next.run(inner)).await
    } else {
        (next.run(inner).await, None)
    };
    if answer.status() != StatusCode::CONFLICT {
        return answer;
    }
    let Some((owner, base)) = super::replay_peer_url(state, &answer) else {
        return answer;
    };
    let body = match slot {
        None => ReplayBody::Empty,
        Some(slot) => match lock(&slot).replay() {
            Some(body) => body,
            None => return answer,
        },
    };
    // A request released from a planned move's hold waits for a place (Addendum 18).
    let Some(_waiting) = state.admission.forward_place().await else {
        return answer;
    };
    crate::admission::park::forwarding();
    let held = Held {
        method,
        uri,
        headers,
        body,
    };
    let (answer, reforwarded) = forward(state, held, (&owner, &base), last, answer).await;
    if (reforwarded
        || matches!(
            answer.status(),
            StatusCode::CONFLICT | StatusCode::NOT_FOUND | StatusCode::GONE
        ))
        && let Some(sref) = skipped_sref
    {
        state.registry.invalidate(&sref);
    }
    if answer.status() == StatusCode::CONFLICT {
        let seen = answer.headers().get(TOPOLOGY_VERSION);
        if let Some(seen) = seen.and_then(|v| v.to_str().ok()?.parse().ok()) {
            catch_up(state, seen).await;
        }
        // The owner named another owner under overrides this instance does not hold (F6 step 8):
        // read them, so the client's replay of this 409 meets the new owner's own answer here.
        refresh_overrides(state, answer.headers()).await;
    }
    answer
}

/// Whether the layer takes part in serving `request`: a request on a stream
/// or per-queue route (`/v1/stream*`, `/v1/queues/{name}...`; `GET /v1/queues`
/// lists the catalog and the multiplexed wait answers each subscription
/// itself, so neither is forwarded), on an instance the fleet has given
/// peers, and either not forwarded already or forwarded once by an instance
/// whose topology `version` is older than this one's. A fleet-off cell,
/// which has none, passes every request to its handler untouched: no copies
/// of its head, no deferred body, no kept frames.
fn engaged(peers: &crate::peer::PeerClient, request: &Request, version: u64) -> bool {
    let unforwarded = !request.headers().contains_key(FORWARDED);
    let behind = matches!(hop(request.headers()), Some((seen, false)) if seen < version);
    let path = request.uri().path();
    let routed = path.starts_with("/v1/stream") || path.starts_with("/v1/queues/");
    routed && (unforwarded || behind) && peers.has_peers()
}

fn lock(slot: &Mutex<Slot>) -> MutexGuard<'_, Slot> {
    // Each section moves the body or one frame in or out of the slot, and
    // nothing in it panics, so a poisoned slot is as the last section left
    // it.
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The handler's request body: the original, taken from the slot at the
/// first read, so that a handler which answers without reading leaves it
/// for a forward.
struct Deferred {
    slot: Arc<Mutex<Slot>>,
    taken: Option<Body>,
}

impl Deferred {
    fn new(body: Body) -> Self {
        Self {
            slot: Arc::new(Mutex::new(Slot {
                body: Some(body),
                ..Slot::default()
            })),
            taken: None,
        }
    }
}

impl hyper::body::Body for Deferred {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let this = &mut *self;
        if this.taken.is_none() {
            this.taken = lock(&this.slot).body.take();
        }
        let Some(body) = this.taken.as_mut() else {
            return Poll::Ready(None);
        };
        let polled = Pin::new(body).poll_frame(cx);
        match &polled {
            Poll::Ready(Some(Ok(frame))) => lock(&this.slot).keep(frame),
            Poll::Ready(None) => lock(&this.slot).ended = true,
            Poll::Ready(Some(Err(_))) => lock(&this.slot).overflowed = true,
            Poll::Pending => {}
        }
        polled
    }
}

/// Eagerly buffer a small unread body whose declared `Content-Length` fits
/// `KEPT_BYTES` so forwarded queue POSTs (`foreign_queue` returns 409 before
/// reading the body) go out as one fixed-length HTTP/1.1 write instead of
/// `Transfer-Encoding: chunked`. Returns `None` if reading the body fails or
/// exceeds `KEPT_BYTES` (nothing has been sent to the owner yet).
async fn buffer_small_stream(headers: &HeaderMap, body: ReplayBody) -> Option<ReplayBody> {
    let ReplayBody::Stream(stream) = body else {
        return Some(body);
    };
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
    if !declared.is_some_and(|n| n <= KEPT_BYTES as u64) {
        return Some(ReplayBody::Stream(stream));
    }
    match tokio::time::timeout(ANSWER_MARGIN, axum::body::to_bytes(stream, KEPT_BYTES)).await {
        Ok(Ok(bytes)) if bytes.is_empty() => Some(ReplayBody::Empty),
        Ok(Ok(bytes)) => Some(ReplayBody::Single(bytes)),
        Ok(Err(_)) | Err(_) => None,
    }
}

/// Send `held` to the owner `(name, base URL)`, once. `refused` is this
/// instance's own `409`, answered when the owner cannot be reached. The second
/// return value is `true` when the contacted peer itself had to re-forward the
/// request to another owner (`Streams-Forwarded-To` already present).
async fn forward(
    state: &AppState,
    held: Held,
    (owner, base): (&str, &str),
    last: bool,
    refused: Response,
) -> (Response, bool) {
    let Some(client) = state.peer.forward_client() else {
        return (refused, false);
    };
    let Some(body) = buffer_small_stream(&held.headers, held.body).await else {
        return (refused, false);
    };
    let open_wait = Duration::from_millis(state.config.shard.open_wait_ms);
    let bound = answer_bound(&held.uri, open_wait);
    let replayable = is_replayable_forward(&held.method, &held.uri, &body);
    let target = held
        .uri
        .path_and_query()
        .map_or("/", |target| target.as_str());
    let mut request = client.request(held.method, format!("{base}{target}"));
    // The incoming forward's own header is replaced by this hop's.
    // For Empty/Single bodies, omit any stale incoming `content-length` so
    // `reqwest`/`hyper` frames `Empty` with no body (even if a client sent a
    // bogus Content-Length on GET/HEAD) and sets the exact length on `Single`.
    for (name, value) in &held.headers {
        if forward_header(name, &body) {
            request = request.header(name, value);
        }
    }
    let version = state.shards.prefixes().shards.version;
    let request = request
        .header(FORWARDED, forwarded_value(version, last))
        .header(OVERRIDES_VERSION, state.fleet.standing().tags().tag());
    let request = match body {
        ReplayBody::Empty => request,
        ReplayBody::Single(bytes) => request.body(bytes),
        ReplayBody::Stream(body) => {
            request.body(reqwest::Body::wrap_stream(body.into_data_stream()))
        }
    };
    match tokio::time::timeout(bound, request.send()).await {
        Ok(Ok(answer)) => {
            let reforwarded = answer.headers().contains_key(FORWARDED_TO);
            (relayed(answer, owner).await, reforwarded)
        }
        Ok(Err(error)) if error.is_connect() => {
            tracing::warn!(%owner, "forward to the stream's owner could not connect: {error}");
            (refused, false)
        }
        Ok(Err(error)) => {
            tracing::warn!(%owner, "forward to the stream's owner failed: {error}");
            (unanswered(replayable, refused), false)
        }
        Err(_) => {
            tracing::warn!(%owner, "the stream's owner did not answer a forward within {bound:?}");
            (unanswered(replayable, refused), false)
        }
    }
}

/// Whether an unanswered forward is safe to replay via its original `409`:
/// reads (`GET`, `HEAD`) have no side effect, and idempotent creates
/// (`PUT /v1/streams/{name}`, `PUT /v1/queues/{name}`, or empty-body
/// `PUT /v1/stream/{name}`) answer `200 OK` if the first attempt committed
/// (edge change #292).
fn is_replayable_forward(method: &Method, uri: &Uri, body: &ReplayBody) -> bool {
    if matches!(*method, Method::GET | Method::HEAD) {
        return true;
    }
    if *method != Method::PUT {
        return false;
    }
    let single = |prefix: &str| {
        uri.path()
            .strip_prefix(prefix)
            .is_some_and(|rest| !rest.is_empty() && !rest.contains('/'))
    };
    single("/v1/streams/")
        || single("/v1/queues/")
        || (single("/v1/stream/") && matches!(body, ReplayBody::Empty))
}

/// The answer to a forward the owner did not answer after it was sent: a
/// read (`GET`, `HEAD`) or idempotent create (`PUT` stream/queue) is safe to
/// replay via its original `409`; anything else the owner may have applied,
/// so the client is told to retry, never to replay it as new.
fn unanswered(replayable: bool, refused: Response) -> Response {
    if replayable { refused } else { failed() }
}

/// A forward that failed after it was sent: the owner may have applied it,
/// so the client is told to retry, never to replay it as new.
fn failed() -> Response {
    let mut failed = super::err_resp(
        StatusCode::SERVICE_UNAVAILABLE,
        "forward_failed",
        "the stream's owner did not answer the forwarded request; retry",
    );
    failed
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    failed
}

/// How long the owner may take to begin its answer to a request for `uri`:
/// its shard-open wait, the request's own wait, and the margin.
fn answer_bound(uri: &Uri, open_wait: Duration) -> Duration {
    open_wait + requested_wait(uri) + ANSWER_MARGIN
}

/// The wait a request asks of its owner: a long-poll's `timeout` (raw) or
/// `waitMs`, a watch's `timeoutMs`, at most the longest any route grants
/// (25 s), and that longest when a waiting request names none (a consumer
/// pull or queue claim carries its wait in its body). Any other request waits
/// for nothing, a live feed included: its owner answers the head at once.
fn requested_wait(uri: &Uri) -> Duration {
    let path = uri.path();
    let query = uri.query().unwrap_or("");
    let waits = query.split('&').any(|pair| pair == "live=long-poll")
        || path
            .rsplit_once(':')
            .is_some_and(|(_, verb)| matches!(verb, "long-poll" | "pull" | "claim"));
    if !waits {
        return Duration::ZERO;
    }
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find_map(|(name, value)| match name {
            "waitMs" | "timeoutMs" => value.parse().ok().map(Duration::from_millis),
            "timeout" => super::parse_duration(value),
            _ => None,
        })
        .map_or(super::MAX_LONG_POLL, |wait| wait.min(super::MAX_LONG_POLL))
}

/// The owner's answer as this instance's response. Small fixed-length
/// non-streaming answers (appends, small reads, errors) are read eagerly so
/// the peer HTTP/1.1 connection returns to the pool immediately and the reply
/// goes out in one write; larger or streaming answers (SSE, long reads) stream.
async fn relayed(answer: reqwest::Response, owner: &str) -> Response {
    let status = answer.status();
    let mut headers = HeaderMap::with_capacity(answer.headers().len() + 1);
    for (name, value) in answer.headers() {
        if !hop_by_hop(name) {
            headers.append(name.clone(), value.clone());
        }
    }
    if let Ok(owner) = HeaderValue::from_str(owner) {
        headers.insert(FORWARDED_TO, owner);
    }
    let body = if answer
        .content_length()
        .is_some_and(|n| n <= KEPT_BYTES as u64)
    {
        match tokio::time::timeout(ANSWER_MARGIN, answer.bytes()).await {
            Ok(Ok(bytes)) => Body::from(bytes),
            Ok(Err(_)) | Err(_) => return failed(),
        }
    } else {
        Body::from_stream(answer.bytes_stream())
    };
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

fn forward_header(name: &HeaderName, body: &ReplayBody) -> bool {
    !hop_by_hop(name)
        && name.as_str() != FORWARDED
        && !(*name == header::CONTENT_LENGTH
            && matches!(body, ReplayBody::Empty | ReplayBody::Single(_)))
}

/// The headers that describe one connection, not the request (RFC 9110
/// §7.6.1, with the proxy credentials and the host the client addressed):
/// never carried across a forward. `content-length` is carried: the body
/// passes through unchanged, and its declared length is what the receiver
/// checks.
fn hop_by_hop(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "proxy-connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "host"
    )
}

#[cfg(test)]
mod tests {
    use super::{ANSWER_MARGIN, Body, Duration, FORWARDED, HeaderName, Request, answer_bound};
    use super::{engaged, hop_by_hop};

    /// The layer takes part only in a stream request not forwarded already,
    /// and only on an instance the fleet gave peers: a fleet-off
    /// cell passes every request to its handler untouched, with no copies
    /// and no deferred body.
    #[test]
    fn only_stream_requests_on_an_instance_with_peers_engage() {
        let request = |target: &str, forwarded: bool| {
            let mut request = Request::builder().uri(target);
            if forwarded {
                request = request.header(FORWARDED, "inst-c");
            }
            request.body(Body::empty()).expect("a request")
        };
        let targets = [
            ("/v1/stream/s", false),
            ("/v1/streams/a/records", false),
            ("/v1/containers/p/live:wait", false),
            ("/v1/stream/s", true),
            ("/v1/queues/q/messages", false),
            ("/v1/queues", false),
            ("/health", false),
        ];
        let engaging = |peers: &crate::peer::PeerClient| -> Vec<bool> {
            targets
                .iter()
                .map(|(target, forwarded)| engaged(peers, &request(target, *forwarded), 1))
                .collect()
        };
        let peers = crate::peer::PeerClient::new(None, None);
        assert_eq!(engaging(&peers), [false; 7], "a fleet-off cell");
        peers.set_peer("inst-b", "http://inst-b:1");
        assert_eq!(
            engaging(&peers),
            [true, true, false, false, true, false, false],
            "an instance with a peer"
        );
    }

    /// A forward waits for the owner's shard open, the request's own wait
    /// (at most 25 s, all of it when the request names none), and 5 s.
    #[test]
    fn the_answer_bound_adds_the_requests_own_wait() {
        let open = Duration::from_secs(10);
        let bound = |target: &str| answer_bound(&target.parse().expect("a target"), open);
        let secs = |s: u64| open + ANSWER_MARGIN + Duration::from_secs(s);
        let millis = |ms: u64| open + ANSWER_MARGIN + Duration::from_millis(ms);
        let cases = [
            ("/v1/stream/s", secs(0)),
            ("/v1/stream/s?offset=-1&timeout=7s", secs(0)),
            ("/v1/stream/s?offset=-1&live=sse", secs(0)),
            ("/v1/stream/s?offset=-1&live=long-poll&timeout=7s", secs(7)),
            (
                "/v1/stream/s?offset=-1&live=long-poll&timeout=250ms",
                millis(250),
            ),
            ("/v1/stream/s?offset=-1&live=long-poll&timeout=2m", secs(25)),
            ("/v1/stream/s?offset=-1&live=long-poll", secs(25)),
            ("/v1/streams/a/records", secs(0)),
            ("/v1/streams/a/records:sse", secs(0)),
            ("/v1/streams/a/records:long-poll?waitMs=1500", millis(1500)),
            ("/v1/streams/a/records:long-poll?waitMs=99000", secs(25)),
            ("/v1/streams/a/consumers/c:pull", secs(25)),
            ("/v1/queues/q/groups/default:claim", secs(25)),
            ("/v1/queues/q/messages", secs(0)),
            ("/v1/streams/keys/k?timeoutMs=100", secs(0)),
        ];
        for (target, expected) in cases {
            assert_eq!(bound(target), expected, "{target}");
        }
    }

    /// RFC 9110 §7.6.1: the fields that describe one connection, and the
    /// host the client addressed, are never carried across a forward; the
    /// body's length and the request's credentials are.
    #[test]
    fn only_connection_fields_and_the_host_are_hop_by_hop() {
        let dropped = [
            "connection",
            "proxy-connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade",
            "host",
        ];
        let carried = [
            "content-length",
            "content-type",
            "authorization",
            "stream-encryption-key",
            "prisma-encryption-key",
            "streams-replay-to",
            "stream-next-offset",
        ];
        let named = |names: &[&'static str]| -> Vec<(String, bool)> {
            names
                .iter()
                .map(|name| (name.to_string(), hop_by_hop(&HeaderName::from_static(name))))
                .collect()
        };
        assert_eq!(
            named(&dropped),
            dropped.map(|name| (name.to_string(), true)).to_vec()
        );
        assert_eq!(
            named(&carried),
            carried.map(|name| (name.to_string(), false)).to_vec()
        );
    }

    #[test]
    fn slot_replays_empty_single_and_multi_frame_and_skips_deferred_on_bodyless() {
        assert!(!super::uses_deferred(&axum::http::Method::GET));
        assert!(!super::uses_deferred(&axum::http::Method::HEAD));
        assert!(super::uses_deferred(&axum::http::Method::POST));

        assert!(!super::forward_header(
            &axum::http::header::CONTENT_LENGTH,
            &super::ReplayBody::Empty
        ));
        assert!(!super::forward_header(
            &axum::http::header::CONTENT_LENGTH,
            &super::ReplayBody::Single(bytes::Bytes::from_static(b"x"))
        ));
        assert!(super::forward_header(
            &axum::http::header::CONTENT_LENGTH,
            &super::ReplayBody::Stream(axum::body::Body::empty())
        ));
        assert!(super::forward_header(
            &axum::http::header::CONTENT_TYPE,
            &super::ReplayBody::Empty
        ));

        let mut empty = super::Slot {
            ended: true,
            ..super::Slot::default()
        };
        assert!(matches!(empty.replay(), Some(super::ReplayBody::Empty)));

        let mut single = super::Slot {
            ended: true,
            ..super::Slot::default()
        };
        let one = bytes::Bytes::from(vec![b'a', b'b', b'c']);
        let one_ptr = one.as_ptr();
        single.keep(&hyper::body::Frame::data(one));
        assert!(single.kept_more.is_empty());
        match single.replay() {
            Some(super::ReplayBody::Single(b)) => {
                assert_eq!(b.as_ref(), b"abc");
                assert_eq!(b.as_ptr(), one_ptr, "single-frame replay must not copy");
            }
            _ => panic!("expected Single replay"),
        }

        let mut multi = super::Slot {
            ended: true,
            ..super::Slot::default()
        };
        multi.keep(&hyper::body::Frame::data(bytes::Bytes::from_static(b"ab")));
        multi.keep(&hyper::body::Frame::data(bytes::Bytes::from_static(b"cd")));
        assert!(matches!(
            multi.replay(),
            Some(super::ReplayBody::Single(ref b)) if b.as_ref() == b"abcd"
        ));
    }

    async fn serve_once(raw: Vec<u8>) -> reqwest::Response {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 512];
            drop(sock.read(&mut req).await);
            drop(sock.write_all(&raw).await);
            drop(sock.shutdown().await);
        };
        let client = reqwest::Client::new().get(format!("http://{addr}/")).send();
        let (resp, ()) = futures_util::future::join(client, server).await;
        resp.unwrap()
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn relayed_buffers_small_fixed_bodies_and_streams_large_or_chunked() {
        use axum::body::HttpBody;

        let at_cap = super::KEPT_BYTES;
        let mut raw_eq =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {at_cap}\r\n\r\n").into_bytes();
        raw_eq.resize(raw_eq.len() + at_cap, b'x');
        let resp = super::relayed(serve_once(raw_eq).await, "o1").await;
        assert_eq!(resp.into_body().size_hint().exact(), Some(at_cap as u64));

        let over = at_cap + 1;
        let mut raw_gt = format!("HTTP/1.1 200 OK\r\nContent-Length: {over}\r\n\r\n").into_bytes();
        raw_gt.resize(raw_gt.len() + over, b'y');
        let resp = super::relayed(serve_once(raw_gt).await, "o1").await;
        assert_eq!(resp.into_body().size_hint().exact(), None);

        let raw_chunked =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\n".to_vec();
        let resp = super::relayed(serve_once(raw_chunked).await, "o1").await;
        assert_eq!(resp.into_body().size_hint().exact(), None);

        let raw_trunc = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhi".to_vec();
        let resp = super::relayed(serve_once(raw_trunc).await, "o1").await;
        assert_eq!(resp.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn buffer_small_stream_collects_fixed_bodies_within_kept_bytes() {
        let mut h_empty = axum::http::HeaderMap::new();
        h_empty.insert(axum::http::header::CONTENT_LENGTH, "0".parse().unwrap());
        assert!(matches!(
            super::buffer_small_stream(&h_empty, super::ReplayBody::Stream(Body::empty())).await,
            Some(super::ReplayBody::Empty)
        ));

        let at_cap = vec![b'a'; super::KEPT_BYTES];
        let mut h_cap = axum::http::HeaderMap::new();
        h_cap.insert(
            axum::http::header::CONTENT_LENGTH,
            super::KEPT_BYTES.to_string().parse().unwrap(),
        );
        assert!(matches!(
            super::buffer_small_stream(&h_cap, super::ReplayBody::Stream(Body::from(at_cap.clone())))
                .await,
            Some(super::ReplayBody::Single(ref b)) if b.len() == super::KEPT_BYTES
        ));

        let over_cap = vec![b'b'; super::KEPT_BYTES + 1];
        let mut h_over = axum::http::HeaderMap::new();
        h_over.insert(
            axum::http::header::CONTENT_LENGTH,
            (super::KEPT_BYTES + 1).to_string().parse().unwrap(),
        );
        assert!(matches!(
            super::buffer_small_stream(
                &h_over,
                super::ReplayBody::Stream(Body::from(over_cap.clone()))
            )
            .await,
            Some(super::ReplayBody::Stream(_))
        ));

        let h_none = axum::http::HeaderMap::new();
        assert!(matches!(
            super::buffer_small_stream(&h_none, super::ReplayBody::Stream(Body::from("hi"))).await,
            Some(super::ReplayBody::Stream(_))
        ));

        // Declared small but actual body exceeds KEPT_BYTES -> None (refused safely).
        assert!(
            super::buffer_small_stream(&h_cap, super::ReplayBody::Stream(Body::from(over_cap)))
                .await
                .is_none()
        );
    }

    #[test]
    fn replayable_forwards_cover_reads_and_idempotent_creates_only() {
        use axum::http::{Method, Uri};
        let empty = || super::ReplayBody::Empty;
        let nonempty = || super::ReplayBody::Single(axum::body::Bytes::from_static(b"{}"));
        let check = |method: Method, uri: &str, body: super::ReplayBody, want: bool| {
            let parsed: Uri = uri.parse().unwrap();
            assert_eq!(
                super::is_replayable_forward(&method, &parsed, &body),
                want,
                "{method} {uri}"
            );
        };
        check(Method::GET, "/v1/stream/s", empty(), true);
        check(Method::HEAD, "/v1/streams/s", empty(), true);
        check(Method::PUT, "/v1/streams/s", nonempty(), true);
        check(Method::PUT, "/v1/queues/q", nonempty(), true);
        check(Method::PUT, "/v1/stream/s", empty(), true);
        check(Method::PUT, "/v1/stream/s", nonempty(), false);
        check(Method::PUT, "/v1/streams/", empty(), false);
        check(Method::PUT, "/v1/queues/", empty(), false);
        check(Method::PUT, "/v1/stream/", empty(), false);
        check(Method::PUT, "/v1/streams/s/consumers/c", nonempty(), false);
        check(
            Method::PUT,
            "/v1/queues/q/groups/default/wakeup",
            empty(),
            false,
        );
        check(Method::POST, "/v1/streams/s/records", nonempty(), false);
        check(Method::DELETE, "/v1/streams/s", empty(), false);
    }
}
