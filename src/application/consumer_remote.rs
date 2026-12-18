//! Bounded consumer peer operations. Incarnation coordinates cross every hop.
use super::consumer::ConsumerService;
use crate::application::read_remote::InternalTarget;
use serde_json::json;
use std::sync::Arc;

#[expect(
    clippy::too_many_arguments,
    reason = "relay_sweep_segment; the relay takes the owner, stream, consumer, generation and segment parts separately as the sweep resolved them; a relay struct would exist only for this signature"
)]
#[expect(
    clippy::expect_used,
    reason = "relay_sweep_segment; a fleet sweep request carries no streaming body, so it is clonable; a fallible clone would add a branch no fleet request reaches"
)]
pub(super) async fn relay_sweep_segment(
    state: &Arc<ConsumerService>,
    base: &str,
    sref: &crate::tenant::TenantStreamRef,
    target: &InternalTarget,
    cname: &str,
    fence_below: u64,
    steps_left: &std::sync::Arc<std::sync::atomic::AtomicI64>,
) -> Result<(), (&'static str, String)> {
    let seg_id = target.seg_id;
    /// Per-relay chunk. Reserved ATOMICALLY before the request goes out
    /// (round-19): eight concurrent sweeps that each merely READ
    /// steps_left could each ask for a full chunk and collectively blow
    /// past the per-request step budget.
    const RELAY_CHUNK: i64 = 128;
    loop {
        // Reserve first, refund the unused remainder after the reply —
        // a load-then-send left the budget shared, not partitioned.
        let mut reserved = 0i64;
        loop {
            let cur = steps_left.load(std::sync::atomic::Ordering::SeqCst);
            if cur <= 0 {
                break;
            }
            let take = cur.min(RELAY_CHUNK);
            if steps_left
                .compare_exchange(
                    cur,
                    cur - take,
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                )
                .is_ok()
            {
                reserved = take;
                break;
            }
        }
        if reserved <= 0 {
            return Err((
                "segment_cleanup_incomplete",
                format!(
                    "segment {seg_id} still has rows after this request's \
                     cleanup budget; progress is durable — retry to resume"
                ),
            ));
        }
        let mut req = crate::peer::client()
            .post(format!(
                "{base}/v1/internal/sweep-segment/{}",
                crate::peer::encode_stream_name_path(sref.name().as_str())
            ))
            .timeout(std::time::Duration::from_secs(30))
            .json(&json!({
                "consumer": cname,
                "segId": seg_id,
                "fenceBelow": fence_below,
                "maxSteps": reserved,
            }));
        for (k, v) in target.headers() {
            req = req.header(k, v);
        }
        let mk = |bearer: Option<&str>| {
            let mut req = req.try_clone().expect("fleet sweep request is clonable");
            if let Some(t) = bearer {
                req = req.header("authorization", format!("Bearer {t}"));
            }
            req
        };
        let reply: Option<serde_json::Value> = match state.peer.send(mk).await {
            Ok(r) if r.status().is_success() => r.json().await.ok(),
            _ => None,
        };
        let Some(v) = reply else {
            // Refund: the peer may have used nothing at all.
            steps_left.fetch_add(reserved, std::sync::atomic::Ordering::SeqCst);
            return Err((
                "segment_unavailable",
                format!(
                    "segment {seg_id}'s owner did not complete the relayed \
                     sweep; the deletion is incomplete — retry"
                ),
            ));
        };
        let used = v["steps"].as_i64().unwrap_or(reserved).clamp(0, reserved);
        steps_left.fetch_add(reserved - used, std::sync::atomic::Ordering::SeqCst);
        if v["complete"].as_bool() == Some(true) {
            return Ok(());
        }
    }
}

// ---------------------------------------------------------------------
// A consumer's Receive, Settle and readiness on a segment another
// instance owns (A2, `consumer::walk`).
// ---------------------------------------------------------------------

use super::consumer::delivery::{Lease, Received, SegmentCall, SettleOps, SettledPart};
use super::consumer::frontier::Segment;
use super::consumer::{ConsumerFailure, FailureClass};
use crate::registry::StreamDesc;

/// A relayed call could not be completed at the segment's owner: nothing
/// is known, and the caller retries.
pub(super) fn unavailable(message: &str) -> ConsumerFailure {
    super::consumer::failure(
        FailureClass::Unavailable,
        "queue_unavailable",
        message,
        None,
        true,
    )
}

/// The consumer a relayed call acts for, as the home instance read it from
/// the consumer's record: the owner holds no record of its own.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct ConsumerRef {
    pub consumer: String,
    pub generation: u64,
    pub config: crate::queue::ConsumerConfig,
}

impl ConsumerRef {
    fn of(call: &SegmentCall<'_>) -> Self {
        ConsumerRef {
            consumer: call.consumer.to_string(),
            generation: call.generation,
            config: call.config.clone(),
        }
    }

    /// This consumer's call on a segment of `desc` at its owner.
    pub(crate) fn call<'a>(
        &'a self,
        state: &'a Arc<ConsumerService>,
        desc: &'a StreamDesc,
        key: &'a crate::crypto::StreamKey,
    ) -> SegmentCall<'a> {
        SegmentCall {
            state,
            desc,
            key,
            epoch: desc.epoch(),
            consumer: &self.consumer,
            generation: self.generation,
            config: &self.config,
        }
    }
}

/// `segment-receive`'s body.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct ReceiveRequest {
    pub who: ConsumerRef,
    pub lease: Lease,
}

/// `segment-settle`'s body.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct SettleRequest {
    pub who: ConsumerRef,
    pub ops: SettleOps,
}

/// `segment-ready`'s body: answer once the segment shows the consumer
/// something other than `seen` (at once when `seen` is absent), or after
/// `wait_ms`.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct ReadyRequest {
    pub consumer: String,
    pub generation: u64,
    pub wait_ms: u64,
    pub seen: Option<ReadyReply>,
}

/// What a segment shows a waiting consumer: its durable tail and a digest
/// of the consumer's queue state there.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct ReadyReply {
    pub durable: u64,
    pub digest: u64,
}

/// One relayed call: where it goes and what it is bound to.
struct Hop<'a> {
    state: &'a ConsumerService,
    desc: &'a StreamDesc,
    /// The stream's key, for a call that reads records.
    key: Option<&'a crate::crypto::StreamKey>,
    owner: &'a str,
    segment: &'a Segment,
    route: &'static str,
    timeout: std::time::Duration,
}

/// The failure a segment owner's refusal is at the home instance: a fenced
/// or unknown consumer keeps its meaning, everything else is retryable.
fn refusal(status: u16, body: &[u8]) -> ConsumerFailure {
    let code = serde_json::from_slice::<serde_json::Value>(body).ok();
    let code = code.as_ref().and_then(|v| v["error"]["code"].as_str());
    let failure = super::consumer::failure;
    match code {
        Some("consumer_deleted") => {
            let message = "the consumer generation is fenced on a segment";
            failure(
                FailureClass::Conflict,
                "consumer_deleted",
                message,
                None,
                false,
            )
        }
        Some("consumer_not_found") => {
            let message = "the consumer is unknown on a segment";
            failure(
                FailureClass::Missing,
                "consumer_not_found",
                message,
                None,
                false,
            )
        }
        other => unavailable(&format!(
            "a segment's owner answered {status} {}",
            other.unwrap_or("")
        )),
    }
}

impl Hop<'_> {
    /// POST `body` to the segment's owner and decode its answer.
    async fn post<Q, R>(&self, body: &Q) -> Result<R, ConsumerFailure>
    where
        Q: serde::Serialize + Sync,
        R: serde::de::DeserializeOwned,
    {
        let target = InternalTarget {
            project_id: self.desc.project_id.clone(),
            stream_epoch: self.desc.epoch(),
            seg_id: self.segment.seg_id,
            identity: self.segment.identity,
        };
        let call = super::peer_call::PeerCall {
            peer: &self.state.peer,
            target: &target,
            key: self.key.map(super::peer_call::key_header),
            timeout: self.timeout,
        };
        let name = crate::peer::encode_stream_name_path(&self.desc.name);
        let path = format!("{}/{name}", self.route);
        let answered = call.post(self.owner, &path, body).await;
        let (status, body) = answered.map_err(|why| unavailable(&why))?;
        if status != 200 {
            return Err(refusal(status, &body));
        }
        serde_json::from_slice(&body).map_err(|error| unavailable(&error.to_string()))
    }
}

/// A Receive of `call`'s consumer on `segment` at its `owner`.
pub(super) async fn relay_receive(
    call: &SegmentCall<'_>,
    owner: &str,
    segment: &Segment,
    lease: Lease,
) -> Result<Received, ConsumerFailure> {
    let hop = Hop {
        state: call.state,
        desc: call.desc,
        key: Some(call.key),
        owner,
        segment,
        route: "segment-receive",
        timeout: std::time::Duration::from_secs(20),
    };
    let request = ReceiveRequest {
        who: ConsumerRef::of(call),
        lease,
    };
    hop.post(&request).await
}

/// A settle of `call`'s consumer on `segment` at its `owner`.
pub(super) async fn relay_settle(
    call: &SegmentCall<'_>,
    owner: &str,
    segment: &Segment,
    ops: SettleOps,
) -> Result<SettledPart, ConsumerFailure> {
    let hop = Hop {
        state: call.state,
        desc: call.desc,
        key: Some(call.key),
        owner,
        segment,
        route: "segment-settle",
        timeout: std::time::Duration::from_secs(20),
    };
    let request = SettleRequest {
        who: ConsumerRef::of(call),
        ops,
    };
    hop.post(&request).await
}

/// What `segment` shows the consumer at its `owner`, once it differs from
/// `request.seen` or the request's wait passes. `None`: the owner did not
/// answer, and nothing is known.
pub(super) async fn relay_ready(
    state: &ConsumerService,
    desc: &StreamDesc,
    owner: &str,
    segment: &Segment,
    request: &ReadyRequest,
) -> Option<ReadyReply> {
    let hop = Hop {
        state,
        desc,
        key: None,
        owner,
        segment,
        route: "segment-ready",
        timeout: std::time::Duration::from_millis(request.wait_ms.saturating_add(5_000)),
    };
    hop.post(request).await.ok()
}
