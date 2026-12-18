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

pub(super) struct UsageTarget<'a> {
    pub(super) desc: &'a StreamDesc,
    pub(super) identity: [u8; 16],
    pub(super) close_only: bool,
    pub(super) valid_content: bool,
    pub(super) stored_bytes: usize,
    pub(super) record_count: usize,
}

pub(super) fn admit_usage(
    usage: &crate::usage::UsageService,
    target: &UsageTarget<'_>,
) -> Result<Arc<crate::usage::Counters>, AppendFailure> {
    let has_payload = !target.close_only && target.valid_content;
    let counters = if enforces_stream_rate_limit(target.desc, has_payload) {
        match usage.admit_append(
            &target.identity,
            target.stored_bytes as u64,
            target.record_count as u64,
        ) {
            Err(hit) => return rate_limit_refusal(usage, &hit),
            Ok(c) => {
                c.requests
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                c.records.fetch_add(
                    target.record_count as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                c.bytes_in.fetch_add(
                    target.stored_bytes as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                c
            }
        }
    } else {
        // Close-only / deferred-error requests skip admission; a single
        // resolve here still beats the old two-site double resolve.
        usage.counters(&target.identity)
    };

    Ok(counters)
}

#[cfg(test)]
mod tests {
    use super::{UsageTarget, admit_usage};
    use crate::config::AdmissionConfig;
    use crate::registry::StreamDesc;
    use crate::runtime::SystemClock;
    use crate::usage::UsageService;
    use std::sync::Arc;

    fn target(desc: &StreamDesc) -> UsageTarget<'_> {
        UsageTarget {
            desc,
            identity: desc.resolve_segment("").identity,
            close_only: false,
            valid_content: true,
            stored_bytes: 1_000,
            record_count: 1,
        }
    }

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
                admit_usage(&usage, &target(&reserved)).is_ok(),
                "reserved _usage append #{i} must bypass per-stream token bucket"
            );
        }

        let customer = crate::sse::feed::tests::test_desc("customer-stream");
        assert!(admit_usage(&usage, &target(&customer)).is_ok());
        assert!(admit_usage(&usage, &target(&customer)).is_ok());
        assert!(
            admit_usage(&usage, &target(&customer)).is_err(),
            "customer stream must still enforce per-stream token bucket"
        );
        // Close-only and invalid-content customer requests still skip admission.
        let close_only = UsageTarget {
            close_only: true,
            ..target(&customer)
        };
        let invalid = UsageTarget {
            valid_content: false,
            ..target(&customer)
        };
        assert!(admit_usage(&usage, &close_only).is_ok());
        assert!(admit_usage(&usage, &invalid).is_ok());
    }
}
