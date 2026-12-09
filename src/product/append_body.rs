//! The product append body contract (external review §5): the committer
//! wire body, the record count the core will find in it and its permanent
//! capacity verdict are decided here, before the project's append-volume
//! debit and any lifecycle write, as is the handler's refusal of a sealed
//! or sealing collection.

use super::perr;
use crate::registry::StreamDesc;
use crate::usage::{CapacityRefusal, UsageService};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use bytes::Bytes;

const MAX_BATCH_RECORDS: usize = 10_000;

/// A well-formed product append body, measured exactly as the append core
/// will measure it.
pub(super) struct AppendBody {
    /// The committer wire body: a single JSON value travels as `[value]`
    /// unless `entries` already holds the validated, minified records.
    pub(super) wire: Bytes,
    /// The records the core counts in `wire`.
    pub(super) count: usize,
    /// Pre-validated, minified records when parsed cleanly in one pass.
    pub(super) entries: Option<Vec<Bytes>>,
    /// The core's own permanent verdict on `wire` and `count`: no fresh
    /// per-stream bucket admits them.
    pub(super) over_capacity: Option<CapacityRefusal>,
}

pub(super) struct ProductAppendSubmit<'a> {
    pub(super) state: std::sync::Arc<super::AppState>,
    pub(super) sref: &'a crate::tenant::TenantStreamRef,
    pub(super) desc: StreamDesc,
    pub(super) key_b64: &'a str,
    pub(super) routing_key: &'a str,
    pub(super) headers: &'a HeaderMap,
    pub(super) body: &'a Bytes,
    pub(super) parsed: AppendBody,
    pub(super) batch: bool,
    pub(super) seal_after: bool,
    pub(super) seal_auth: Option<crate::application::lifecycle::SealAuthz>,
}

async fn execute_product_append_with_key(
    input: ProductAppendSubmit<'_>,
    key: crate::crypto::StreamKey,
) -> crate::application::append::AppendResult {
    use crate::application::append::{AppendCode, AppendCommand, AppendFailure, FailureClass};
    let has_producer = input.headers.contains_key("producer-id");
    // Stage 5 §7: product request hash over the PRODUCT body, only when a producer is named.
    let request_hash = has_producer.then(|| {
        crate::application::append::product_request_hash(
            input.batch,
            input.routing_key,
            &input.desc.content_type,
            input.body,
            input.seal_after,
        )
    });
    let expected_epoch = Some(input.desc.epoch());
    let content_type = Some(input.desc.content_type.clone());
    let service = input.state.append_service();
    let prepared = service
        .authorize(
            Some(input.desc),
            crate::application::append::AppendKey::Provided(key.clone()),
        )
        .await?;
    let producer = crate::application::append::parse_producer(
        input
            .headers
            .get("producer-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
        input
            .headers
            .get("producer-epoch")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
        input
            .headers
            .get("producer-seq")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
    )
    .map_err(|message| {
        AppendFailure::new(FailureClass::Invalid, AppendCode::InvalidProducer, message)
    })?;
    service.check_memory().await?;
    let command = AppendCommand {
        sref: input.sref.clone(),
        expected_epoch,
        key,
        body: input.parsed.wire,
        producer,
        content_type,
        routing_key: input.routing_key.to_string(),
        close: input.seal_after,
        seal_auth: input.seal_auth,
        request_hash,
        sequence: None,
        ts_hint_ms: None,
        key_version: 0,
        close_identity: None,
        body_charge: None,
    };
    crate::application::append::with_preparsed(
        input.parsed.entries,
        service.execute_prepared(prepared, command),
    )
    .await
}

pub(super) async fn execute_and_render_product_append(input: ProductAppendSubmit<'_>) -> Response {
    let state = input.state.clone();
    let routing_key = input.routing_key;
    let count = input.parsed.count;
    let key = match crate::crypto::StreamKey::from_b64(input.key_b64) {
        Ok(key) => key,
        Err(_) => {
            return super::render_product_append_error(
                crate::application::append::AppendFailure::new(
                    crate::application::append::FailureClass::Denied,
                    crate::application::append::AppendCode::WrongKey,
                    "key mismatch",
                ),
            );
        }
    };
    let result = execute_product_append_with_key(input, key.clone()).await;
    super::render_product_append(&state, &key, routing_key, count, result)
}

/// Whether the request names a producer. Its duplicate is recognized before
/// any later validation refusal (Stage 4 §5), so the core, not the handler,
/// refuses it over capacity; one header of the trio is enough, since a
/// partial trio is the core's 400 `invalid_producer`.
pub(super) fn names_a_producer(headers: &HeaderMap) -> bool {
    ["producer-id", "producer-epoch", "producer-seq"]
        .iter()
        .any(|h| headers.contains_key(*h))
}

/// Strict query validation for a public route (`product::strict_query`),
/// returning `Box<Response>` so callers stay compact.
pub(super) fn strict_query_inner(
    query: &str,
    allowed: &[&str],
) -> Result<std::collections::HashMap<String, String>, Box<Response>> {
    let mut out = std::collections::HashMap::new();
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if key.is_empty() {
            continue;
        }
        if !allowed.contains(&key) {
            return Err(Box::new(perr(
                StatusCode::BAD_REQUEST,
                "unknown_parameter",
                &format!(
                    "unknown query parameter \"{key}\"; this route accepts: {}",
                    allowed.join(", ")
                ),
                None,
                false,
            )));
        }
        if out.contains_key(key) {
            let count = query
                .split('&')
                .filter(|p| p.split('=').next() == Some(key))
                .count();
            return Err(Box::new(perr(
                StatusCode::BAD_REQUEST,
                "duplicate_parameter",
                &format!("query parameter \"{key}\" given {count} times"),
                None,
                false,
            )));
        }
        let decoded = if value.as_bytes().contains(&b'%') {
            super::parse_query(pair).remove(key).unwrap_or_default()
        } else {
            value.to_string()
        };
        out.insert(key.to_string(), decoded);
    }
    Ok(out)
}

type ParsedJsonBody = (Bytes, usize, Option<Vec<Bytes>>);

fn parse_json_body(body: &Bytes, batch: bool) -> Result<ParsedJsonBody, Box<Response>> {
    if batch {
        let elems: Vec<&serde_json::value::RawValue> = match serde_json::from_slice(body) {
            Ok(v) => v,
            Err(e) => {
                return Err(Box::new(perr(
                    StatusCode::BAD_REQUEST,
                    "invalid_body",
                    &format!("batch must be a JSON array: {e}"),
                    None,
                    false,
                )));
            }
        };
        if elems.is_empty() {
            return Err(Box::new(perr(
                StatusCode::BAD_REQUEST,
                "empty_batch",
                "appendMany requires at least one record",
                None,
                false,
            )));
        }
        if elems.len() > MAX_BATCH_RECORDS {
            return Err(Box::new(perr(
                StatusCode::BAD_REQUEST,
                "batch_too_large",
                "appendMany accepts at most 10,000 records",
                None,
                false,
            )));
        }
        let preparsed = elems
            .iter()
            .map(|elem| crate::application::creation::json_record(elem.get().as_bytes()))
            .collect::<Result<Vec<_>, _>>()
            .ok();
        return Ok((body.clone(), elems.len(), preparsed));
    }
    if let Ok(record) = crate::application::creation::json_record_bytes(body.clone()) {
        let wire = if record.first() == Some(&b'[') {
            let mut w = Vec::with_capacity(record.len() + 2);
            w.push(b'[');
            w.extend_from_slice(&record);
            w.push(b']');
            Bytes::from(w)
        } else {
            record.clone()
        };
        return Ok((wire, 1, Some(vec![record])));
    }
    if serde_json::from_slice::<&serde_json::value::RawValue>(body).is_err() {
        return Err(Box::new(perr(
            StatusCode::BAD_REQUEST,
            "invalid_body",
            "append requires one JSON value",
            None,
            false,
        )));
    }
    // [value]: fallback for raw-valid values that ValidJson rejects
    // (e.g. out-of-range floats or lone surrogates) so the append core
    // produces its exact refusal or deferred producer error.
    let mut w = Vec::with_capacity(body.len() + 2);
    w.push(b'[');
    w.extend_from_slice(body);
    w.push(b']');
    Ok((Bytes::from(w), 1, None))
}

/// The body's shape (Stage 4 §2.3, §5) and its capacity verdict, from the
/// same `usage` owner the core consults.
pub(super) fn parse_append_body(
    usage: &UsageService,
    desc: &StreamDesc,
    body: &Bytes,
    batch: bool,
) -> Result<AppendBody, Box<Response>> {
    let is_json = desc.is_json();
    if batch && !is_json {
        // Spec Stage 4 §2.3: no framed byte-batch format is standardized.
        return Err(Box::new(perr(
            StatusCode::METHOD_NOT_ALLOWED,
            "batch_unsupported_format",
            "records:batch requires a JSON stream",
            None,
            false,
        )));
    }
    // Validation order (Stage 4 §5): JSON syntax and batch shape are
    // checked BEFORE enqueue; the shared path handles producer
    // duplicate recognition ahead of later-validation rejections.
    let (wire, count, entries) = if is_json {
        parse_json_body(body, batch)?
    } else if body.is_empty() {
        return Err(Box::new(perr(
            StatusCode::BAD_REQUEST,
            "empty_body",
            "append requires a non-empty body",
            None,
            false,
        )));
    } else {
        (body.clone(), 1, Some(vec![body.clone()]))
    };
    // Capacity measures the bytes stored, as the core and its bucket do. When
    // `entries` is already minified, check its exact length directly; otherwise
    // only a body over capacity on the wire is measured by `stored_records`.
    let over_capacity = match &entries {
        Some(records) => {
            let stored = records.iter().map(|record| record.len() as u64).sum();
            usage.permanently_unadmittable(stored, count as u64)
        }
        None => usage
            .permanently_unadmittable(wire.len() as u64, count as u64)
            .and_then(|_| {
                let (records, _) =
                    crate::application::append::stored_records(desc, &wire, usize::MAX);
                let stored = records.iter().map(|record| record.len() as u64).sum();
                usage.permanently_unadmittable(stored, count as u64)
            }),
    };
    Ok(AppendBody {
        wire,
        count,
        entries,
        over_capacity,
    })
}

/// The ONE product spelling of the permanent per-stream capacity refusal:
/// 413 `payload_too_large` with its limit as `details {dimension, capacity,
/// requested}`, not retryable and with no `retry-after`, for append, batch
/// and the seal's final record alike. `body_too_large` stays the transport
/// body ceiling's code.
pub(super) fn capacity_refused(refusal: &CapacityRefusal) -> Response {
    let details = serde_json::json!({
        "dimension": refusal.dimension,
        "capacity": refusal.capacity,
        "requested": refusal.requested,
    });
    perr(
        StatusCode::PAYLOAD_TOO_LARGE,
        "payload_too_large",
        &refusal.to_string(),
        Some(details),
        false,
    )
}

/// Appends refuse a collection that is sealed OR sealing — only the
/// seal operation's own final record may write during Sealing, and it
/// goes through submit_product_append with seal_after set (audit P0).
pub(super) fn refuse_if_sealed(desc: &StreamDesc, is_seal_final: bool) -> Option<Response> {
    if desc.sealed {
        return Some(perr(
            StatusCode::CONFLICT,
            "sealed",
            "collection is sealed",
            None,
            false,
        ));
    }
    if desc.sealing.is_some() && !is_seal_final {
        return Some(perr(
            StatusCode::CONFLICT,
            "sealed",
            "collection is being sealed",
            None,
            false,
        ));
    }
    None
}
