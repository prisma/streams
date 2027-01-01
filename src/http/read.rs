//! Standards read parsing and rendering. Storage decisions and cursor progress
//! are returned by ReadService as typed data shared with the product adapter.
use super::*;
use crate::application::read::{
    ReadCommand, ReadFailure, ReadMode, ReadOutcome, ReadPosition, ReadResultKind, ReadStart,
    StorageFailure,
};

pub(crate) fn read_failure_response(error: ReadFailure) -> Response {
    use ReadFailure as E;
    match error {
        E::Resolve(error) => resolve_response(error),
        E::Missing => err_resp(StatusCode::NOT_FOUND, "not_found", "stream not found"),
        E::Gone => err_resp(
            StatusCode::GONE,
            "gone",
            "stream deleted; live forks remain",
        ),
        E::Creating => creating_resp(),
        E::MissingKey => err_resp(
            StatusCode::BAD_REQUEST,
            "missing_key",
            "Stream-Encryption-Key required",
        ),
        E::WrongKey => err_resp(StatusCode::FORBIDDEN, "wrong_key", "key mismatch"),
        E::InvalidCursor => err_resp(
            StatusCode::BAD_REQUEST,
            "invalid_offset",
            "offset is outside this lineage's readable range",
        ),
        E::ChangedIncarnation => err_resp(
            StatusCode::CONFLICT,
            "target_mismatch",
            "stream incarnation changed",
        ),
        E::CursorBeyondTail => err_resp(
            StatusCode::CONFLICT,
            "cursor_beyond_tail",
            "cursor is ahead of the stream tail; resume from the durable cursor",
        ),
        E::HistoryReplaced(_) => err_resp(
            StatusCode::CONFLICT,
            "cursor_beyond_tail",
            "the provisional records this offset continues were replaced; resume from stream-durable-offset",
        ),
        E::KeylessLive => err_resp(
            StatusCode::BAD_REQUEST,
            "keyless_live",
            "live reads on a segmented stream require key=",
        ),
        E::AppliedFork => err_resp(
            StatusCode::BAD_REQUEST,
            "deliver_unsupported_fork",
            "deliver=applied is not supported on forked streams",
        ),
        // Edge change #259: the shard's engine stopped serving under the read
        // (a move, a fence or its sealer gone), the directory's own
        // `shard_closing`; the retry reaches the shard's next engine.
        E::Storage(StorageFailure::EngineClosed(_)) => retry_after_1s(
            "shard_closing",
            "the shard's engine closed under the read; retry",
        ),
        E::Storage(message) => match crate::admission::park::read_refused() {
            Some(refusal) => crate::product::read_memory::refusal_response(refusal),
            None => err_resp(StatusCode::INTERNAL_SERVER_ERROR, "internal", &message),
        },
        // Edge change #178: a failed peer read asks for a retry after 1 s.
        E::Remote(error) => retry_after_1s(
            "temporarily_unavailable",
            &format!("peer read failed: {error:?}"),
        ),
    }
}
/// A 503 `code` that asks for a retry after 1 s.
fn retry_after_1s(code: &str, message: &str) -> Response {
    let mut response = err_resp(StatusCode::SERVICE_UNAVAILABLE, code, message);
    response
        .headers_mut()
        .insert("retry-after", axum::http::HeaderValue::from_static("1"));
    response
}
#[expect(
    clippy::unwrap_used,
    reason = "resolve_response; a retry-after delay renders as decimal digits, which are always a valid header value; treating the conversion as fallible would drop the retry hint the client is owed"
)]
fn resolve_response(error: crate::shard_directory::ResolveError) -> Response {
    // Ownership is an application failure with a typed routing hint; only this
    // edge converts it into a gateway header.
    use crate::shard_directory::ResolveError as E;
    match error {
        E::NotOwner { prefix, owner } => {
            let mut response = err_resp(
                StatusCode::CONFLICT,
                "not_ring_owner",
                &format!("shard {prefix} belongs to {owner}"),
            );
            if let Ok(owner) = axum::http::HeaderValue::from_str(&owner) {
                response.headers_mut().insert("streams-replay-to", owner);
            }
            response
        }
        E::Opening {
            code,
            retry_after_secs,
            ..
        } => {
            let mut response = err_resp(
                StatusCode::SERVICE_UNAVAILABLE,
                code,
                "shard is opening; retry",
            );
            response.headers_mut().insert(
                "retry-after",
                axum::http::HeaderValue::from_str(&retry_after_secs.to_string()).unwrap(),
            );
            response
        }
        E::OpenFailed { error, .. } => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            "shard_open_failed",
            &error,
        ),
    }
}
/// Where a lineage feed starts. A continuation is settled into a verified
/// position before SSE (`ReadService::settle_continuation`), so an
/// unverified one never serves.
fn lineage_start(start: ReadStart, source: &crate::sse::source::LineageSource) -> Option<StartPos> {
    use crate::sse::feed::FeedSourceRead;
    match start {
        ReadStart::Now => Some(StartPos::Now),
        ReadStart::Beginning => Some(StartPos::At(0)),
        ReadStart::Position(position) => source
            .logicalize(crate::sse::feed::WirePosition {
                seg_id: position.segment,
                local_after: position.after,
            })
            .map(StartPos::At),
        ReadStart::Continue(..) => None,
    }
}
/// A relayed continuation (`streams-internal-continuation`, fleet-internal
/// only) binds the offset it arrives with; it must fit that offset.
fn raw_start(
    desc: &StreamDesc,
    params: &ReadParams,
    headers: &HeaderMap,
) -> Result<ReadStart, ReadFailure> {
    let start = raw_position_start(desc, params.key.as_deref(), params.offset.as_deref())?;
    let continuation = hdr(headers, "streams-internal-continuation").filter(|_| params.internal);
    let Some(continuation) = continuation.as_deref() else {
        return Ok(start);
    };
    match (
        start,
        crate::application::read::Continuation::from_header(continuation),
    ) {
        (ReadStart::Position(at), Some(continuation)) if continuation.fits(at.after) => {
            Ok(ReadStart::Continue(at, continuation))
        }
        _ => Err(ReadFailure::InvalidCursor),
    }
}
fn raw_position_start(
    desc: &StreamDesc,
    selector: Option<&str>,
    offset: Option<&str>,
) -> Result<ReadStart, ReadFailure> {
    match offset {
        None => Ok(ReadStart::Beginning),
        Some("now") => Ok(ReadStart::Now),
        Some(raw) => {
            if segmented(desc) {
                let (segment, after) =
                    crate::offsets::parse(raw).map_err(|_| ReadFailure::InvalidCursor)?;
                Ok(ReadStart::Position(ReadPosition { segment, after }))
            } else {
                let after =
                    crate::offsets::parse_scalar(raw).map_err(|_| ReadFailure::InvalidCursor)?;
                Ok(ReadStart::Position(ReadPosition {
                    segment: desc.resolve_segment(selector.unwrap_or("")).seg_id,
                    after,
                }))
            }
        }
    }
}
/// Parse the raw read start position, refreshing the descriptor cache once if
/// a segmented offset token arrives while this node still cached an unsplit
/// descriptor (`S-7`).
async fn resolve_raw_start(
    state: &AppState,
    desc: StreamDesc,
    params: &ReadParams,
    headers: &HeaderMap,
    (head_only, may_refresh): (bool, bool),
) -> Result<(StreamDesc, ReadStart), ReadFailure> {
    if head_only && !segmented(&desc) {
        return Ok((desc, ReadStart::Beginning));
    }
    match raw_start(&desc, params, headers) {
        Ok(start) => Ok((desc, start)),
        Err(ReadFailure::InvalidCursor) if may_refresh && !segmented(&desc) => {
            let sref = desc.sref();
            state.registry.invalidate(&sref);
            let fresh = state
                .registry
                .get(&sref)
                .await
                .map_err(|e| ReadFailure::Storage(e.into()))?
                .ok_or(ReadFailure::Missing)?;
            let start = raw_start(&fresh, params, headers)?;
            Ok((fresh, start))
        }
        Err(error) => Err(error),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "read_inner; the handler receives the request's typed context parts separately as the router extracted them; a bundle struct would exist for this single call site"
)]
#[expect(
    clippy::fn_params_excessive_bools,
    reason = "read_inner; the raw, filtered and wait switches are independent request options each parsed from its own query parameter; an enum would force one axis onto independent flags"
)]
pub(crate) async fn read_inner(
    state: Arc<AppState>,
    sref: crate::tenant::TenantStreamRef,
    params: ReadParams,
    headers: HeaderMap,
    head_only: bool,
    may_refresh: bool,
    surface: SseSurface,
) -> Response {
    let desc = match state.registry.get(&sref).await {
        Ok(Some(desc)) => desc,
        Ok(None) => return read_failure_response(ReadFailure::Missing),
        Err(error) => return read_failure_response(ReadFailure::Storage(error.into())),
    };
    let live = match params.live.as_deref() {
        None => None,
        Some("long-poll" | "true") => Some("long-poll"),
        Some("sse") => Some("sse"),
        _ => return err_resp(StatusCode::BAD_REQUEST, "invalid_live", "invalid live mode"),
    };
    if live.is_some() && params.offset.is_none() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "missing_offset",
            "live reads require offset",
        );
    }
    let key = match raw_key(&headers, &state) {
        Some(raw) => match StreamKey::from_b64(raw) {
            Ok(key) => Some(key),
            Err(_) => return read_failure_response(ReadFailure::WrongKey),
        },
        None => None,
    };
    let (desc, start) =
        match resolve_raw_start(&state, desc, &params, &headers, (head_only, may_refresh)).await {
            Ok(resolved) => resolved,
            Err(error) => return read_failure_response(error),
        };
    let command = ReadCommand {
        descriptor: desc,
        key: key.clone(),
        start,
        selector: params.key.clone(),
        mode: if head_only {
            ReadMode::Head
        } else if live == Some("long-poll") {
            ReadMode::LongPoll(
                params
                    .timeout
                    .as_deref()
                    .and_then(parse_duration)
                    .unwrap_or(Duration::from_secs(3))
                    .min(MAX_LONG_POLL),
            )
        } else {
            ReadMode::Replay
        },
        visibility: params.deliver,
        max_bytes: params.max_bytes.unwrap_or(MAX_READ_BYTES),
        tail_max_bytes: tail_max_bytes(&state.config.http),
        allow_remote: !params.no_fanout,
        refresh: may_refresh,
    };
    if let Err(error) = crate::application::read::ReadService::authorize_read(&command) {
        return read_failure_response(error);
    }
    if !head_only
        && let Err(error) = state
            .creation_service()
            .renew_ttl(&command.descriptor)
            .await
    {
        let mut response = err_resp(
            StatusCode::SERVICE_UNAVAILABLE,
            "ttl_renewal_unavailable",
            &error.to_string(),
        );
        response
            .headers_mut()
            .insert("retry-after", axum::http::HeaderValue::from_static("1"));
        return response;
    }
    if live == Some("sse") {
        return serve_read_sse(state, command, params, surface).await;
    }
    respond_read(&state, command, &params, &headers, key.as_ref()).await
}

/// The page route answers in the coordinator's vocabulary — a typed page,
/// and a typed refusal where the read service decided a verdict — so the
/// relaying instance carries the owner's decision instead of rebuilding one
/// from a status. Everything else, and every public read, keeps the raw
/// rendering and the public error envelope.
async fn respond_read(
    state: &Arc<AppState>,
    command: ReadCommand,
    params: &ReadParams,
    headers: &HeaderMap,
    key: Option<&StreamKey>,
) -> Response {
    let page = params.internal
        && headers
            .get("streams-internal-read-page")
            .and_then(|v| v.to_str().ok())
            == Some("1");
    let segmented = segmented(&command.descriptor);
    match state.read_service().read(command).await {
        Ok(out) if page => axum::Json(crate::application::read_remote::WireReadPage::from_outcome(
            &out,
        ))
        .into_response(),
        Ok(out) => {
            let continuation = out.continuation;
            let mut response = render_raw_read(state, params, headers, key, out);
            if let Some(value) =
                continuation.and_then(|c| axum::http::HeaderValue::from_str(&c.to_header()).ok())
            {
                response.headers_mut().insert("stream-continuation", value);
            }
            response
        }
        Err(error) if page => typed_refusal(error),
        Err(ReadFailure::HistoryReplaced(recover)) => {
            let mut response = read_failure_response(ReadFailure::HistoryReplaced(recover));
            if let Ok(value) = axum::http::HeaderValue::from_str(&raw_position(recover, segmented))
            {
                response
                    .headers_mut()
                    .insert("stream-durable-offset", value);
            }
            response
        }
        Err(error) => read_failure_response(error),
    }
}

/// A decided verdict swaps the envelope for its typed body; the status the
/// public renderer chose is kept so an older coordinator is unaffected.
fn typed_refusal(error: ReadFailure) -> Response {
    let refused = crate::application::read_remote::WireRefusedPage::of(&error);
    let mut response = read_failure_response(error);
    if let Some(refused) = refused {
        *response.body_mut() = axum::Json(refused).into_response().into_body();
    }
    response
}

/// The response body of a read. With `frames`, each record is re-encrypted
/// as its own uncompressed frame under the selector's subkey
/// (`reencrypt_frames`), so wire frames are version 4 and no response
/// length tells an observer how well a record compresses (edge #128).
pub(crate) fn read_payload(
    out: &ReadOutcome,
    frames: bool,
    key: Option<&StreamKey>,
    selector: Option<&str>,
) -> Bytes {
    if !frames
        && !out.descriptor.is_json()
        && !out.segmented
        && let Some(owner) = out.records.contiguous()
    {
        return owner;
    }
    let payload_len: usize = out.records.iter().map(|r| r.payload.len()).sum();
    let capacity = if frames {
        0
    } else if out.descriptor.is_json() {
        payload_len + out.records.len().saturating_sub(1) + 2
    } else {
        payload_len + if out.segmented { out.records.len() } else { 0 }
    };
    let mut body = BytesMut::with_capacity(capacity);
    if out.descriptor.is_json() && !frames {
        body.extend_from_slice(b"[");
        for (index, record) in out.records.iter().enumerate() {
            if index > 0 {
                body.extend_from_slice(b",");
            }
            body.extend_from_slice(&record.payload);
        }
        body.extend_from_slice(b"]");
    } else if frames {
        if let Some(key) = key {
            reencrypt_frames(&mut body, out, key, selector.unwrap_or(""));
        }
    } else {
        for record in &out.records {
            body.extend_from_slice(&record.payload);
            if out.segmented {
                body.extend_from_slice(b"\n");
            }
        }
    }
    body.freeze()
}

/// Appends each record of `out` to `body` as its own frame, re-encrypted
/// under the selector's subkey at the record's offset: always version 4,
/// never compressed.
fn reencrypt_frames(body: &mut BytesMut, out: &ReadOutcome, key: &StreamKey, selector: &str) {
    let subkey = derive_subkey(key, &out.descriptor.epoch(), selector, 0);
    for record in &out.records {
        body.extend_from_slice(&encrypt_frame(
            &subkey,
            &out.identity,
            &FrameHeader {
                offset: record.off,
                ts_ms: 0,
                key_version: 0,
                routing_key: selector.to_string(),
            },
            &record.payload,
            crate::crypto::FrameCompression::Disabled,
        ));
    }
}

/// Whether the stream has split or is splitting, so its raw offsets name a
/// segment: one rule for parsing a client's offset and rendering ours.
fn segmented(desc: &StreamDesc) -> bool {
    desc.segments
        .as_ref()
        .is_some_and(|m| m.segments.len() > 1 || m.pending.is_some())
}

/// An unsplit stream answers the scalar (epoch 0) token whatever its
/// resolved segment id: that surface never shows a segment lane.
fn raw_position(position: ReadPosition, segmented: bool) -> String {
    let epoch = if segmented { position.segment } else { 0 };
    crate::offsets::encode(epoch, position.after)
}
pub(crate) fn meter_read_outcome(state: &AppState, out: &ReadOutcome) {
    crate::billing::meter_read(
        state,
        &out.descriptor,
        out.records
            .iter()
            .map(|record| record.payload.len() as u64)
            .sum(),
        out.records.len() as u64,
    );
}
#[expect(
    clippy::too_many_lines,
    reason = "render_raw_read; the raw read renders its headers, expiry, timing and payload in the order the wire contract promises; splitting it would hide which header each outcome field feeds"
)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "render_raw_read; the remaining lifetime is a small positive number of seconds computed from a future expiry; a checked conversion would only restate the clock arithmetic"
)]
#[expect(
    clippy::unwrap_used,
    reason = "render_raw_read; the response builder holds a fixed status and header values validated when the descriptor and cursor were produced, so building it cannot fail; mapping a builder error into a substitute response would report a wire status the handler never decided"
)]
#[expect(
    clippy::needless_pass_by_value,
    reason = "render_raw_read; the read outcome is handed to the render once and never reused by its caller, so passing it by value keeps the read path free of a borrow; borrowing it would edit the render body and its caller, whose branch mutants no read scenario bounds"
)]
fn render_raw_read(
    state: &AppState,
    params: &ReadParams,
    headers: &HeaderMap,
    key: Option<&StreamKey>,
    out: ReadOutcome,
) -> Response {
    let etag = read_etag(&out.descriptor, out.scan_from, out.end, out.closed);
    if out.kind == ReadResultKind::Data
        && !out.segmented
        && hdr(headers, "if-none-match").is_some_and(|value| value == etag)
    {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header("etag", etag)
            .body(Body::empty())
            .unwrap();
    }
    let empty = matches!(out.kind, ReadResultKind::Head | ReadResultKind::Timeout);
    let frames = params.format.as_deref() == Some("frames")
        && !out.segmented
        && out.descriptor.forked_from.is_none();
    let payload = if empty {
        Bytes::new()
    } else {
        read_payload(&out, frames, key, params.key.as_deref())
    };
    if !params.internal {
        meter_read_outcome(state, &out);
    }
    state
        .runtime
        .usage
        .counters(&crate::crypto::RouteHash::for_stream(&out.descriptor.sref()).0)
        .bytes_out
        .fetch_add(payload.len() as u64, std::sync::atomic::Ordering::Relaxed);
    let mut response = Response::builder()
        .status(if out.kind == ReadResultKind::Timeout {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::OK
        })
        .header("stream-next-offset", raw_position(out.next, out.segmented));
    if out.kind != ReadResultKind::Timeout {
        response = response.header(
            header::CONTENT_TYPE,
            if frames {
                "application/x-durable-stream-frames"
            } else {
                &out.descriptor.content_type
            },
        );
    }
    if out.kind == ReadResultKind::Data && !out.segmented && out.descriptor.forked_from.is_none() {
        response = response.header("etag", etag);
    }
    if !matches!(out.kind, ReadResultKind::Head | ReadResultKind::Timeout) {
        response = response.header("cross-origin-resource-policy", "cross-origin");
    }
    if out.up_to_date {
        response = response.header("stream-up-to-date", "true");
    }
    if out.closed {
        response = response.header("stream-closed", "true");
    }
    if let Some(durable) = out.durable {
        response = response.header(
            "stream-durable-offset",
            raw_position(durable, out.segmented),
        );
    }
    if let Some(index) = out.pending_from {
        response = response.header("stream-pending-from", index.to_string());
    }
    if params
        .live
        .as_deref()
        .is_some_and(|value| value == "long-poll" || value == "true")
        && !out.segmented
    {
        response = response.header("stream-cursor", interval_cursor(params.cursor.as_deref()));
    }
    if params.live.is_some()
        || out.segmented
        || out.kind != ReadResultKind::Data
        || out.descriptor.forked_from.is_some()
    {
        response = response.header(header::CACHE_CONTROL, "no-store");
    }
    if out.kind == ReadResultKind::Head
        && let Some(expiry) = out.descriptor.expires_at_ms
        && out.descriptor.ttl_secs.is_some()
    {
        let remaining = ((expiry - now_ms()) as f64 / 1000.0).ceil() as i64;
        if remaining > 0 {
            response = response.header("stream-ttl", remaining.to_string());
        }
    }
    if debug_timing(&state.config.http) && out.kind == ReadResultKind::Data && !out.segmented {
        response = response.header(
            "streams-debug-wait",
            format!(
                "waited={} arm_us={} read_us={}",
                out.waited as u8, out.wait_micros, out.read_micros
            ),
        );
    }
    response.body(Body::from(payload)).unwrap()
}

/// Resolve a single-segment SSE target and verify post-open descriptor
/// freshness so a pre-fence cached descriptor cannot attach to a deleted,
/// recreated, or split stream (edge change #331).
async fn resolve_sse_segment(
    state: &AppState,
    desc: crate::registry::StreamDesc,
    selector: Option<&str>,
) -> Result<
    (
        crate::registry::StreamDesc,
        crate::registry::SegRoute,
        Arc<crate::shard::ShardEngine>,
    ),
    ReadFailure,
> {
    let route = desc.resolve_segment(selector.unwrap_or(""));
    let engine = state
        .shards
        .resolve_routed(
            &route.shard_route,
            crate::shard_directory::Adoption::External,
        )
        .await
        .map_err(ReadFailure::Resolve)?;
    if state.registry.is_fresh_match(&desc) {
        return Ok((desc, route, engine));
    }
    let fresh = state
        .registry
        .get_revalidated_all(&desc.sref())
        .await
        .map_err(|e| ReadFailure::Storage(e.into()))?
        .ok_or(ReadFailure::Missing)?;
    if !crate::application::creation::desc_alive(&fresh) {
        return Err(if fresh.soft_deleted {
            ReadFailure::Gone
        } else {
            ReadFailure::Missing
        });
    }
    if fresh.epoch() != desc.epoch() {
        return Err(ReadFailure::ChangedIncarnation);
    }
    if segmented(&fresh) {
        return Err(ReadFailure::Resolve(
            crate::shard_directory::ResolveError::Opening {
                prefix: String::new(),
                code: "segment_transition",
                retry_after_secs: 1,
            },
        ));
    }
    Ok((fresh, route, engine))
}

#[expect(
    clippy::too_many_lines,
    reason = "serve_read_sse; the SSE read opens, drains and streams in the order the wire contract promises; splitting it would hide which step each event comes from"
)]
#[expect(
    clippy::let_underscore_must_use,
    reason = "serve_read_sse; a topology schedule the rebalancer cannot take is re-driven by the next read of the same stream; a handled result would only restate that the schedule is advisory"
)]
pub(crate) async fn serve_read_sse(
    state: Arc<AppState>,
    command: ReadCommand,
    params: ReadParams,
    surface: SseSurface,
) -> Response {
    let failure = |error| {
        if surface == SseSurface::Product {
            crate::product::render_product_read_failure(error)
        } else {
            read_failure_response(error)
        }
    };
    if let Err(error) = crate::application::read::ReadService::authorize_read(&command) {
        return failure(error);
    }
    let desc = command.descriptor;
    let key = match command.key {
        Some(key) => key,
        None => return failure(ReadFailure::MissingKey),
    };
    let epoch = desc.epoch();
    if !segmented(&desc) {
        let (desc, route, engine) =
            match resolve_sse_segment(&state, desc, command.selector.as_deref()).await {
                Ok(resolved) => resolved,
                Err(error) => return failure(error),
            };
        let handle = match engine.stream_handle(route.identity).await {
            Ok(handle) => handle,
            Err(error) => return failure(ReadFailure::Storage(error.into())),
        };
        let start = match command.start {
            ReadStart::Beginning => StartPos::At(0),
            ReadStart::Now => StartPos::Now,
            ReadStart::Position(position) if position.segment == route.seg_id => {
                StartPos::At(position.after)
            }
            _ => return failure(ReadFailure::InvalidCursor),
        };
        // Boxed, here and below: a paged read's future holds room for this
        // one, a parked long-poll's included.
        return Box::pin(sse_response(
            state, desc, key, epoch, engine, handle, start, params, surface,
        ))
        .await;
    }
    if command.selector.is_none() {
        return failure(ReadFailure::KeylessLive);
    }
    #[cfg(test)]
    crate::failpoints::pause_sse_before_lease_gate(&desc.name).await;
    if desc
        .segments
        .as_ref()
        .is_some_and(|map| map.pending.is_some())
    {
        let service = state.read_service();
        let _ = service.topology.schedule(&desc);
        return err_resp(
            StatusCode::SERVICE_UNAVAILABLE,
            "segment_transition",
            "a segment transition is in flight; retry",
        );
    }
    let selector = command.selector;
    let source = match crate::sse::source::LineageSource::build(
        state.read_service(),
        desc.clone(),
        key.clone(),
        epoch,
        selector.clone(),
    )
    .await
    {
        Ok(source) => source,
        Err(error) => {
            use crate::sse::source::LineageBuildError as E;
            return match error {
                E::WrongOwner {
                    msg: _,
                    owner: Some(owner),
                } => {
                    crate::sse::auth::sse_stats::FEED_CUTOFF_WRONG_OWNER
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    crate::sse::auth::sse_stats::FEED_TOPOLOGY_DISCONNECTS
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    failure(ReadFailure::Resolve(
                        crate::shard_directory::ResolveError::NotOwner {
                            prefix: String::new(),
                            owner,
                        },
                    ))
                }
                E::WrongOwner { msg, .. } | E::Transient(msg) => failure(ReadFailure::Remote(
                    crate::application::read_remote::RemoteSpanError::Transport(msg),
                )),
                E::IncompatibleTopology(_) => failure(ReadFailure::InvalidCursor),
            };
        }
    };
    let Some(start) = lineage_start(command.start, &source) else {
        return failure(ReadFailure::InvalidCursor);
    };
    let slot = match sse_acquire(&state) {
        Ok(slot) => slot,
        Err(response) => return *response,
    };
    Box::pin(crate::sse::session::serve(
        state, desc, key, epoch, source, start, params, selector, surface, slot,
    ))
    .await
}

#[cfg(test)]
mod tests {
    /// Edge change #178: the raw read's 503 `temporarily_unavailable` (a
    /// peer read that failed) carries `Retry-After: 1`, as the raw read's
    /// shard-opening 503 carries its delay.
    #[test]
    fn a_failed_peer_read_asks_for_a_retry_after_one_second() {
        let remote = crate::application::read_remote::RemoteSpanError::Transport("reset".into());
        let response = super::read_failure_response(super::ReadFailure::Remote(remote));
        assert_eq!(response.status().as_u16(), 503);
        let retry = response.headers().get("retry-after");
        assert_eq!(retry.map(|v| v.as_bytes()), Some(b"1".as_slice()));
    }

    /// Edge change #259: a read its shard's engine stopped serving under
    /// answers the directory's own refusal for a closing shard, 503
    /// `shard_closing` with `Retry-After: 1`.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_read_its_engine_stopped_under_answers_shard_closing() {
        let closed = super::StorageFailure::EngineClosed("closed".into());
        let failure = super::ReadFailure::Storage(closed);
        let response = super::read_failure_response(failure);
        let status = response.status().as_u16();
        let retry = response.headers().get("retry-after").cloned();
        let body = axum::body::to_bytes(response.into_body(), 1 << 16)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            (
                status,
                retry.as_ref().map(axum::http::HeaderValue::as_bytes),
                &body["error"]["code"]
            ),
            (
                503,
                Some(b"1".as_slice()),
                &serde_json::Value::from("shard_closing")
            )
        );
    }
}
