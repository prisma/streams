use super::{AppendCode, AppendCommand, AppendFailure, FailureClass, fail};
use crate::registry::StreamDesc;
use bytes::Bytes;
use std::future::Future;

tokio::task_local! {
    /// Records already validated and minified by the product append body
    /// contract (`product::append_body::parse_append_body`) for the current
    /// append task, so `parse_content` does not re-parse JSON a second and
    /// third time while still enforcing `record_ceiling` and capacity.
    static PREPARSED_ENTRIES: Vec<Bytes>;
}

/// Run `fut` with pre-validated, minified records scoped to the current task.
pub(crate) async fn with_preparsed<F, R>(entries: Option<Vec<Bytes>>, fut: F) -> R
where
    F: Future<Output = R>,
{
    match entries {
        Some(entries) => PREPARSED_ENTRIES.scope(entries, fut).await,
        None => fut.await,
    }
}

pub(super) struct ContentPlan {
    pub(super) entries: Vec<Bytes>,
    pub(super) deferred: Option<crate::shard::DeferredErr>,
}

#[expect(
    clippy::excessive_nesting,
    reason = "parse_content; the parser nests the deferred-versus-immediate verdict inside each content-type and body check so a producer's duplicate decision can still be recorded, and measures capacity on the records that check stored; flattening it would separate the verdict from the check that produced it"
)]
pub(super) fn parse_content(
    usage: &crate::usage::UsageService,
    desc: &StreamDesc,
    command: &AppendCommand,
    record_ceiling: usize,
    has_producer: bool,
) -> Result<ContentPlan, AppendFailure> {
    let body = &command.body;
    let close = command.close;
    let close_only = close && body.is_empty();
    // Content-Type: required on POST with a body; must match the stream's
    // configured media type (case-insensitive; parameters ignored). A
    // close-only POST ignores content type entirely. With producer headers
    // the mismatch is deferred so duplicates still return 204.
    let ct = &command.content_type;
    let mut deferred: Option<crate::shard::DeferredErr> = None;
    if !close_only {
        match ct {
            None => {
                if has_producer {
                    deferred = Some(crate::shard::DeferredErr::BadBody(
                        "missing Content-Type".into(),
                    ));
                } else {
                    return fail(
                        FailureClass::Invalid,
                        AppendCode::MissingContentType,
                        "Content-Type required",
                    );
                }
            }
            Some(c) => {
                if crate::registry::media_type(c) != crate::registry::media_type(&desc.content_type)
                {
                    if has_producer {
                        deferred = Some(crate::shard::DeferredErr::CtMismatch);
                    } else {
                        return fail(
                            FailureClass::Conflict,
                            AppendCode::ContentTypeMismatch,
                            "content type mismatch",
                        );
                    }
                }
            }
        }
    }

    // Body -> entries (batching rules); errors deferred with producers.
    let mut entries: Vec<Bytes> = Vec::new();
    if !close_only && deferred.is_none() {
        let refusal;
        (entries, refusal) = resolved_records(desc, body, record_ceiling);
        if let Some(refusal) = refusal {
            if !has_producer {
                return Err(refusal);
            }
            deferred = Some(crate::shard::DeferredErr::BadBody(refusal.message));
        }
    }

    // Anything larger than a FRESH bucket can never be admitted, so it is a
    // permanent 413 for every content append — a 429 would name a wait no
    // wait can honour — and it is decided BEFORE the lifecycle intent, or a
    // close would leave the collection sealing forever, owing a record the
    // limiter will always refuse. A deferred verdict outranks it: the shard
    // still answers a duplicate producer request 204. Ingest capacity
    // measures the bytes stored, as the record ceiling and billing do.
    let stored: u64 = entries.iter().map(|entry| entry.len() as u64).sum();
    if deferred.is_none()
        && let Some(refusal) = usage.permanently_unadmittable(stored, entries.len() as u64)
    {
        return Err(AppendFailure::from_capacity(refusal));
    }
    Ok(ContentPlan { entries, deferred })
}

fn check_record_ceiling(
    records: Vec<Bytes>,
    record_ceiling: usize,
) -> (Vec<Bytes>, Option<AppendFailure>) {
    let over = crate::application::creation::over_record_ceiling(record_ceiling, &records);
    let refusal = over.map(|over| {
        let message = format!(
            "record of {over} bytes exceeds the per-record ceiling \
             (MAX_RECORD_PAYLOAD_BYTES)"
        );
        AppendFailure::new(FailureClass::Invalid, AppendCode::RecordTooLarge, message)
    });
    (records, refusal)
}

fn resolved_records(
    desc: &StreamDesc,
    body: &Bytes,
    record_ceiling: usize,
) -> (Vec<Bytes>, Option<AppendFailure>) {
    if let Ok(records) = PREPARSED_ENTRIES.try_with(Clone::clone) {
        return check_record_ceiling(records, record_ceiling);
    }
    stored_records(desc, body, record_ceiling)
}

/// The records a content append of `body` stores in `desc`, and the append's
/// refusal of them: a JSON collection stores each array element as the
/// client's validated text without insignificant whitespace
/// (`creation::json_entries`), any other collection the body itself, and no
/// stored record may exceed the per-record ceiling. Records over the ceiling
/// are still returned, since a producer's deferred refusal carries them to
/// the committer. A product seal checks its final record's wire body here
/// before publishing its intent.
pub(crate) fn stored_records(
    desc: &StreamDesc,
    body: &Bytes,
    record_ceiling: usize,
) -> (Vec<Bytes>, Option<AppendFailure>) {
    let invalid = |code, message: String| AppendFailure::new(FailureClass::Invalid, code, message);
    let records = if body.is_empty() {
        Err(invalid(AppendCode::EmptyBody, "empty body".into()))
    } else if desc.is_json() {
        crate::application::creation::json_entries(body, false)
            .map_err(|message| invalid(AppendCode::InvalidJson, message))
    } else {
        Ok(vec![body.clone()])
    };
    match records {
        Err(refusal) => (Vec::new(), Some(refusal)),
        Ok(records) => check_record_ceiling(records, record_ceiling),
    }
}

#[cfg(test)]
mod tests {
    use super::super::AppendCode;
    use super::stored_records;
    use bytes::Bytes;

    /// The per-record ceiling measures the record's stored text, the client's
    /// own text less its insignificant whitespace: exactly the ceiling is
    /// admitted however the client spaced it, one byte over is refused, and
    /// literals a re-encoding expanded (`3e23` to `2.9999999999999997e+23`,
    /// `1e15` to `1000000000000000.0`) are measured as written.
    #[test]
    fn the_record_ceiling_measures_the_stored_client_text() {
        let desc = crate::sse::feed::tests::test_desc("ceiling");
        let record = r#"{"f":1.7802719962921167e-19}"#;
        let body = Bytes::from_static(b"[ { \"f\" :\n  1.7802719962921167e-19 }\r\n]");
        let (records, refusal) = stored_records(&desc, &body, record.len());
        assert!(refusal.is_none());
        assert_eq!(records, [record.as_bytes()]);
        let (_, refusal) = stored_records(&desc, &body, record.len() - 1);
        assert_eq!(refusal.map(|r| r.code), Some(AppendCode::RecordTooLarge));
        for literal in ["3e23", "1e15"] {
            let record = format!("[{}]", vec![literal; 100].join(","));
            let body = Bytes::from(format!("[{record}]"));
            let (records, refusal) = stored_records(&desc, &body, record.len());
            assert!(refusal.is_none(), "{literal}");
            assert_eq!(records, [record.as_bytes()]);
        }
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn preparsed_entries_bypass_reparse_and_still_enforce_record_ceiling() {
        let desc = crate::sse::feed::tests::test_desc("preparsed");
        let invalid_body = Bytes::from_static(b"not-valid-json");
        let pre = vec![Bytes::from_static(br#"{"a":1}"#)];
        let (records, refusal) = super::with_preparsed(Some(pre.clone()), async {
            super::resolved_records(&desc, &invalid_body, 7)
        })
        .await;
        assert!(refusal.is_none());
        assert_eq!(records, pre);

        let (records, refusal) = super::with_preparsed(Some(pre.clone()), async {
            super::resolved_records(&desc, &invalid_body, 6)
        })
        .await;
        assert_eq!(refusal.map(|r| r.code), Some(AppendCode::RecordTooLarge));
        assert_eq!(records, pre);

        let (records, refusal) = super::with_preparsed(None, async {
            super::resolved_records(&desc, &Bytes::from_static(br#"[{"b":2}]"#), 64)
        })
        .await;
        assert!(refusal.is_none());
        assert_eq!(records, vec![Bytes::from_static(br#"{"b":2}"#)]);
    }
}
