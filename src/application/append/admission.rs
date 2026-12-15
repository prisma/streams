use super::{AppendCode, AppendFailure, FailureClass, fail};
use crate::registry::StreamDesc;
use std::sync::Arc;

fn enforces_stream_rate_limit(desc: &StreamDesc, has_payload: bool) -> bool {
    has_payload && !crate::billing::is_reserved_stream(&desc.name)
}

fn rate_limit_refusal(
    usage: &crate::usage::UsageService,
    hit: &crate::usage::LimitHit,
) -> Result<Arc<crate::usage::Counters>, AppendFailure> {
    // Every refusal here is transient: parse_content has already
    // answered 413 for anything larger than a fresh bucket, so
    // the wait this names is one the bucket will honour.
    crate::usage::note_limit_refusal(hit);
    fail(
        FailureClass::Capacity,
        AppendCode::RateLimited(hit.code()),
        &hit.message(usage.limits()),
    )
    .map_err(|e| e.retry(hit.retry_ms().div_ceil(1000).max(1)))
}

#[expect(
    clippy::fn_params_excessive_bools,
    clippy::too_many_arguments,
    reason = "admit_usage; admission takes the request's parts and its two independent flags as the handler resolved them; a request struct or an enum would restate the request"
)]
pub(super) fn admit_usage(
    usage: &crate::usage::UsageService,
    desc: &StreamDesc,
    close_only: bool,
    valid_content: bool,
    stored_bytes: usize,
    record_count: usize,
) -> Result<Arc<crate::usage::Counters>, AppendFailure> {
    let name_hash = desc.route_hash().0;
    let counters = if enforces_stream_rate_limit(desc, !close_only && valid_content) {
        match usage.admit_append(&name_hash, stored_bytes as u64, record_count as u64) {
            Err(hit) => return rate_limit_refusal(usage, &hit),
            Ok(c) => {
                c.requests
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                c.records
                    .fetch_add(record_count as u64, std::sync::atomic::Ordering::Relaxed);
                c.bytes_in
                    .fetch_add(stored_bytes as u64, std::sync::atomic::Ordering::Relaxed);
                c
            }
        }
    } else {
        // Close-only / deferred-error requests skip admission; a single
        // resolve here still beats the old two-site double resolve.
        usage.counters(&name_hash)
    };

    Ok(counters)
}

#[cfg(test)]
mod tests {
    use super::admit_usage;
    use crate::config::AdmissionConfig;
    use crate::runtime::SystemClock;
    use crate::usage::UsageService;
    use std::sync::Arc;

    #[test]
    fn reserved_streams_bypass_per_stream_rate_limit_while_customer_streams_enforce_it() {
        let cfg = AdmissionConfig {
            limit_bytes_per_sec: 1_000.0,
            ..Default::default()
        };
        let usage = UsageService::new(&cfg, Arc::new(SystemClock::default()));

        let reserved = crate::sse::feed::tests::test_desc("_usage");
        for i in 0..4 {
            assert!(
                admit_usage(&usage, &reserved, false, true, 1_000, 1).is_ok(),
                "reserved _usage append #{i} must bypass per-stream token bucket"
            );
        }

        let customer = crate::sse::feed::tests::test_desc("customer-stream");
        assert!(admit_usage(&usage, &customer, false, true, 1_000, 1).is_ok());
        assert!(admit_usage(&usage, &customer, false, true, 1_000, 1).is_ok());
        assert!(
            admit_usage(&usage, &customer, false, true, 1_000, 1).is_err(),
            "customer stream must still enforce per-stream token bucket"
        );
        // Close-only and invalid-content customer requests still skip admission.
        assert!(admit_usage(&usage, &customer, true, true, 1_000, 1).is_ok());
        assert!(admit_usage(&usage, &customer, false, false, 1_000, 1).is_ok());
    }
}
