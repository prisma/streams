//! The customer usage API (docs/OBSERVABILITY-BILLING.md §10): a container's
//! usage, read from the rollup with a point read.
use super::*;

// ---- customer usage API (docs/OBSERVABILITY-BILLING.md §10) ----------

/// The rollup is the only source of usage answers: when it is absent or
/// fails, the request is retryable, never a client error.
fn usage_unavailable(error: &dyn std::fmt::Display) -> Response {
    perr(
        StatusCode::SERVICE_UNAVAILABLE,
        "usage_unavailable",
        &error.to_string(),
        None,
        true,
    )
}

impl crate::auth::RequestPrincipal {
    /// Project usage totals (`GET /v1/containers/{project}/usage`) answer for
    /// every stream of the project, so they need `streams.usage.read` AND an
    /// unrestricted effective stream grant: a credential limited to some
    /// names would otherwise read the usage of every other (owner decision,
    /// second external review). A
    /// restricted credential is refused 403 `prefix_denied`, the refusal a
    /// stream outside its grant gets.
    pub(crate) fn require_project_usage(&self) -> Result<(), crate::auth::AuthError> {
        self.require(crate::tenant::Scope::UsageRead)?;
        match self.grant {
            crate::tenant::StreamGrant::All => Ok(()),
            crate::tenant::StreamGrant::Prefixes(_) => Err(crate::auth::AuthError::PrefixDenied),
        }
    }
}

/// GET /v1/containers/{project}/usage[?month=YYYY-MM] (round-22 doc
/// item D3): the project-level rollup answer — aggregate totals,
/// correction sums, and effective values, plus the bytes the project
/// stores now as admission's stored cap reads them (stored-cap B4;
/// whatever the month). Bearer-authenticated like
/// every product control-plane read. Under the one-project-per-cell
/// deployment contract the {project} segment must match this cell's
/// configured project.
pub(crate) async fn project_usage(
    state: Arc<AppState>,
    authority: &crate::tenant::ProjectId,
    project: String,
    query: &str,
) -> Response {
    let q = match strict_query(query, &["month"]) {
        Ok(q) => q,
        Err(r) => return r,
    };

    // Stage 5d: the path must name the AUTHORITATIVE project for this
    // request — the verified principal's in enforce, the deployment
    // tenant otherwise. Grammar-invalid and foreign ids get the same
    // not-found answer (no grammar oracle), and the check precedes the
    // availability probe: a wrong path is the client's error whatever
    // this instance's rollup posture.
    let names_authority = crate::tenant::ProjectId::new(&project)
        .map(|p| p == *authority)
        .unwrap_or(false);
    if !names_authority {
        // Journaled (§10.4): a verified principal probing FOREIGN
        // project usage is the single most review-relevant denial
        // class, deliberately shaped as 404 on the wire.
        return crate::audit::tag_project(
            crate::audit::tag(
                perr(
                    StatusCode::NOT_FOUND,
                    "unknown_container",
                    "the path does not name this request's container",
                    None,
                    false,
                ),
                "unknown_container",
            ),
            authority,
        );
    }
    let Some(rollup) = state.rollup.get() else {
        return usage_unavailable(&"the usage rollup is not running on this instance");
    };
    let now = crate::shard::now_ms();
    let (cy, cm) = crate::billing::utc_year_month(now);
    let current = crate::billing::month_str(cy, cm);
    let month = q.get("month").cloned().unwrap_or_else(|| current.clone());
    if crate::billing::parse_month(&month).is_none() {
        return perr(
            StatusCode::BAD_REQUEST,
            "invalid_month",
            "month must be YYYY-MM",
            None,
            false,
        );
    }
    let agg = match rollup.container_row(&month, &project).await {
        Ok(row) => row.unwrap_or_default(),
        Err(error) => return usage_unavailable(&error),
    };
    let byte_ms: u128 = agg.storage_byte_ms.parse().unwrap_or(0);
    json_ok(&json!({
        "containerId": project,
        "month": month,
        "ingestPayloadBytes": agg.ingest_bytes,
        "ingestRecords": agg.ingest_records,
        "readPayloadBytes": agg.read_payload_bytes,
        "readRecords": agg.read_records,
        "readOperations": agg.read_operations,
        "queueOperations": agg.queue_operations,
        "appendRequests": agg.append_requests,
        "storageByteSeconds": (byte_ms / 1000).to_string(),
        "ownedStoredBytesNow": state.quotas.stored_table().bytes(authority),
        "correctionTotals": agg.corr,
        "effective": {
            "ingestPayloadBytes": crate::rollup::eff_u64(agg.ingest_bytes, agg.corr.ingest_payload_bytes_delta),
            "ingestRecords": crate::rollup::eff_u64(agg.ingest_records, agg.corr.ingest_records_delta),
            "readPayloadBytes": crate::rollup::eff_u64(agg.read_payload_bytes, agg.corr.read_payload_bytes_delta),
            "readRecords": crate::rollup::eff_u64(agg.read_records, agg.corr.read_records_delta),
            "readOperations": crate::rollup::eff_u64(agg.read_operations, agg.corr.read_operations_delta),
            "queueOperations": crate::rollup::eff_u64(agg.queue_operations, agg.corr.queue_operations_delta),
            "appendRequests": crate::rollup::eff_u64(agg.append_requests, agg.corr.append_requests_delta),
            "storageByteSeconds": (crate::rollup::eff_u128(byte_ms, &agg.corr.storage_byte_ms_delta) / 1000).to_string(),
        },
    }))
}
