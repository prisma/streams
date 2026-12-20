//! Active consumer delivery, lease settlement and durable dead-letter handoff.
use super::{
    AuthorizedConsumerContext, AuthorizedStreamContext, ConsumerFailure, ConsumerService,
    DeliveryMessage, FailureClass, SettleInput, SettleOutcome, failure,
};
use crate::admission::park::ReadReservation;
use crate::admission::read_memory::ReadHold;
use crate::application::append::AppendCode;
use crate::registry::StreamDesc;
use bytes::Bytes;
use serde_json::value::RawValue;
use std::sync::Arc;

/// One consumer's call on one segment, as the segment's owner runs it: the
/// stream's incarnation and key, and the consumer's name, generation and
/// configuration, which the home instance read from the consumer's record.
pub(crate) struct SegmentCall<'a> {
    pub state: &'a Arc<ConsumerService>,
    pub desc: &'a StreamDesc,
    pub key: &'a crate::crypto::StreamKey,
    pub epoch: [u8; 16],
    pub consumer: &'a str,
    pub generation: u64,
    pub config: &'a crate::queue::ConsumerConfig,
}

impl SegmentCall<'_> {
    fn read(&self) -> DeliveryRead<'_> {
        DeliveryRead {
            state: self.state,
            key: self.key,
            epoch: self.epoch,
            consumer: self.consumer,
            generation: self.generation,
        }
    }
}

/// How many messages a Receive may lease, and for how long.
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Lease {
    pub max: usize,
    pub visibility_ms: u32,
}

/// What a Receive on one segment did.
#[derive(Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Received {
    pub messages: Vec<DeliveryMessage>,
    /// Records past the cursor the Receive could not lease now.
    pub backlog: u64,
    pub payload_bytes: u64,
    /// Poisoned leases the dead-letter handoff settled: keys they blocked
    /// may deliver on the next walk.
    pub settled_poison: usize,
    /// The segment is sealed and the consumer's cursor is at its end.
    pub drained: bool,
    /// And the cursor that says so is durable: the segment stays drained
    /// for this consumer generation, whatever happens to its engine.
    pub drained_for_good: bool,
    /// Payload bytes materialized by `read_coverage` on the segment owner,
    /// credited to the caller's request coverage scope.
    #[serde(default)]
    pub coverage_bytes: u64,
}

/// One Receive of `call`'s consumer on `segment`, which `engine` serves:
/// the coverage read from the consumer's cursor, the durable Receive, the
/// dead-letter handoff of what it found poisoned, and the messages of the
/// leases it granted. A sealed segment the consumer has drained answers
/// `drained` and leases nothing.
pub(crate) async fn receive_local(
    call: &SegmentCall<'_>,
    engine: &Arc<crate::shard::ShardEngine>,
    segment: &super::frontier::Segment,
    lease: Lease,
) -> Result<Received, ConsumerFailure> {
    let identity = segment.identity;
    if let Some(end) = segment.sealed_end {
        let cursor = engine.queue_cursor(identity, call.consumer, call.generation);
        let cursor = cursor
            .await
            .map_err(|error| unavailable(&error.to_string()))?;
        if cursor >= end {
            return Ok(Received {
                drained: true,
                drained_for_good: engine.applied_is_durable(),
                ..Default::default()
            });
        }
    }
    let coverage = read_coverage(call.read(), engine, identity).await?;
    #[cfg(test)]
    crate::failpoints::pause_pull_before_receive(&call.desc.name).await;
    let op = crate::queue::QueueOp::Receive {
        consumer: call.consumer.to_string(),
        cgen: call.generation,
        max: lease.max,
        visibility_ms: lease.visibility_ms,
        max_deliveries: call.config.max_attempts,
        keys: coverage.keys_map,
        covered_to: coverage.covered_to,
    };
    let (leased, backlog, poisoned) = match engine.submit_queue(identity, op).await {
        Ok(crate::queue::QueueOut::Received {
            leased,
            backlog,
            poisoned,
        }) => (leased, backlog, poisoned),
        Ok(_) => unreachable!("receive answers Received"),
        Err(m) => return Err(queue_op_failure(&m)),
    };
    let by_off = coverage.by_off;
    // Poison blocks only its own key: the leases this Receive granted are
    // delivered whether or not the handoff settled anything.
    let handoff = dlq_and_settle(
        call.state,
        call.desc,
        call.config,
        call.generation,
        call.consumer,
        call.key,
        &call.epoch,
        identity,
        engine,
        segment.seg_id,
        &poisoned,
        &by_off,
    )
    .await;
    let context = MessageContext {
        desc: call.desc,
        key: call.key,
        epoch: call.epoch,
        segment: segment.seg_id,
        generation: call.generation,
        deadline_ms: crate::shard::now_ms() + i64::from(lease.visibility_ms),
    };
    let payload =
        |(off, ..): &(u64, u32, u32, [u8; 16])| by_off.get(off).map(|(_, p)| p.len() as u64);
    Ok(Received {
        messages: delivery_messages(context, &leased, &by_off)?,
        backlog,
        payload_bytes: leased.iter().filter_map(payload).sum(),
        settled_poison: handoff.settled,
        drained: false,
        drained_for_good: false,
        coverage_bytes: coverage.read_bytes,
    })
}

fn unavailable(message: &str) -> ConsumerFailure {
    failure(
        FailureClass::Unavailable,
        "queue_unavailable",
        message,
        None,
        true,
    )
}

/// Encode only leases granted by the committer, with the same key, stream
/// epoch, segment and consumer generation used for the durable Receive.
#[derive(Clone, Copy)]
struct MessageContext<'a> {
    desc: &'a StreamDesc,
    key: &'a crate::crypto::StreamKey,
    epoch: [u8; 16],
    segment: u32,
    generation: u64,
    deadline_ms: i64,
}
fn delivery_messages(
    context: MessageContext<'_>,
    leased: &[(u64, u32, u32, [u8; 16])],
    by_off: &DeliveryRecords,
) -> Result<Vec<DeliveryMessage>, ConsumerFailure> {
    let MessageContext {
        desc,
        key: skey,
        epoch,
        segment: seg_id,
        generation: cgen,
        deadline_ms,
    } = context;
    let mut messages = Vec::with_capacity(leased.len());
    for (off, lease_gen, attempts, kh) in leased {
        let Some((rkey, payload)) = by_off.get(off) else {
            continue;
        };
        let msg = crate::product_cursor::MessageId {
            epoch,
            key_hash: *kh,
            seg_id,
            offset: *off,
        };
        let lease = crate::product_cursor::LeaseToken {
            msg: msg.clone(),
            lease_gen: *lease_gen,
            consumer_gen: cgen,
            deadline_ms,
        };
        let value = served_value(desc, payload).map_err(|error| {
            let message = format!("the record at offset {off} cannot be served: {error}");
            failure(FailureClass::Internal, "internal", &message, None, false)
        })?;
        messages.push(DeliveryMessage {
            id: msg.encode(&desc.project_id, skey),
            routing_key: rkey.to_owned(),
            attempts: *attempts,
            lease_token: lease.encode(&desc.project_id, skey),
            value,
        });
    }
    Ok(messages)
}

/// Map a shard queue-op refusal string onto the consumer HTTP failure class.
fn queue_op_failure(m: &str) -> ConsumerFailure {
    if m.starts_with("consumer_not_found") {
        failure(FailureClass::Missing, "consumer_not_found", m, None, false)
    } else if m.starts_with("consumer_generation_fenced") {
        failure(FailureClass::Conflict, "consumer_deleted", m, None, false)
    } else {
        failure(FailureClass::Internal, "internal", m, None, true)
    }
}

/// The value a consumer surface serves for a stored payload: a JSON
/// collection's stored record text unchanged (validated when it was
/// stored), any other collection's bytes as a base64 string. Stored bytes
/// that are not JSON are an explicit error, never a `null`.
fn served_value(desc: &StreamDesc, payload: &[u8]) -> serde_json::Result<Box<RawValue>> {
    if desc.is_json() {
        serde_json::from_slice(payload)
    } else {
        use base64::Engine;
        serde_json::value::to_raw_value(&base64::engine::general_purpose::STANDARD.encode(payload))
    }
}

/// The dead-letter copy of one message. The fields are in the order the
/// envelope has always had (serde_json's sorted map), and `value` is the
/// source's stored text embedded unparsed, so the copy's value is
/// byte-identical to the source record and the request hash over this body
/// depends on stored bytes alone, never on a parser or formatter.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct DeadLetterCopy<'a> {
    attempts: u32,
    consumer: &'a str,
    message_id: &'a str,
    routing_key: &'a str,
    source_stream: &'a str,
    value: Box<RawValue>,
}

/// A durable read pins the stream key/epoch and consumer generation used by Receive.
struct DeliveryRead<'a> {
    state: &'a ConsumerService,
    key: &'a crate::crypto::StreamKey,
    epoch: [u8; 16],
    consumer: &'a str,
    generation: u64,
}
#[derive(Default)]
struct DeliveryRecords {
    batch: crate::application::read::PlainBatch,
    positions: std::collections::HashMap<u64, usize>,
}
impl DeliveryRecords {
    fn new(batch: crate::application::read::PlainBatch) -> Self {
        let positions = batch
            .iter()
            .enumerate()
            .map(|(index, record)| (record.off, index))
            .collect();
        Self { batch, positions }
    }
    fn get(&self, off: &u64) -> Option<(&str, &[u8])> {
        let record = &self.batch[*self.positions.get(off)?];
        Some((&record.rkey, &record.payload))
    }
}

/// The records one walk of one lineage segment reads from the consumer's
/// cursor before it leases: what a pull's admission reserves for it
/// (`product::read_memory`), held while the walk runs.
pub(crate) const PULL_COVERAGE_BYTES: usize = 2 << 20;

struct DeliveryCoverage {
    keys_map: std::collections::HashMap<u64, [u8; 16]>,
    by_off: DeliveryRecords,
    covered_to: u64,
    read_bytes: u64,
}
/// One walk's coverage from the consumer's cursor. The bytes it read are
/// noted in the served request, which pays them if the walk leases nothing
/// (`admission::park::pay_coverage`, phase B C7).
async fn read_coverage(
    input: DeliveryRead<'_>,
    engine: &Arc<crate::shard::ShardEngine>,
    identity: [u8; 16],
) -> Result<DeliveryCoverage, ConsumerFailure> {
    let DeliveryRead {
        state,
        key: skey,
        epoch,
        consumer: cname,
        generation: cgen,
    } = input;
    let handle = match engine.stream_handle(identity).await {
        Ok(h) => h,
        Err(e) => {
            return Err(failure(
                FailureClass::Internal,
                "internal",
                &e.to_string(),
                None,
                true,
            ));
        }
    };
    state.keys.put(identity, skey.clone(), epoch);
    let cursor = engine
        .queue_cursor(identity, cname, cgen)
        .await
        .map_err(|m| {
            failure(
                FailureClass::Unavailable,
                "queue_unavailable",
                &m.to_string(),
                None,
                true,
            )
        })?;
    let out = match crate::application::read::read_merged(
        skey,
        &epoch,
        &handle,
        engine,
        cursor,
        None,
        PULL_COVERAGE_BYTES,
        crate::shard::Deliver::Durable,
    )
    .await
    {
        Ok(o) => o,
        Err(m) => {
            return Err(failure(FailureClass::Internal, "internal", &m, None, true));
        }
    };
    let mut keys_map: std::collections::HashMap<u64, [u8; 16]> = Default::default();
    let mut covered_to = cursor;
    let mut read = 0u64;
    for r in &out.recs {
        keys_map.insert(r.off, crate::crypto::stream_hash(&r.rkey));
        covered_to = covered_to.max(r.off + 1);
        read += r.payload.len() as u64;
    }
    Ok(DeliveryCoverage {
        keys_map,
        by_off: DeliveryRecords::new(out.recs),
        covered_to,
        read_bytes: read,
    })
}

/// One segment's lease settlements: `(offset, lease generation)`, with a
/// retry's delay or an extend's visibility window.
#[derive(Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct SettleOps {
    pub acks: Vec<(u64, u32)>,
    pub retries: Vec<(u64, u32, u32)>,
    pub extends: Vec<(u64, u32, u32)>,
}

/// What a settle did on one segment.
#[derive(Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct SettledPart {
    pub acked: usize,
    pub retried: usize,
    pub extended: usize,
    pub dlq: usize,
    pub backlog: u64,
    pub stale: usize,
    pub dlq_blocked: usize,
}

/// One settle of `call`'s consumer on `segment`, which `engine` serves: the
/// durable Settle and the dead-letter handoff of what it found poisoned.
pub(crate) async fn settle_local(
    call: &SegmentCall<'_>,
    engine: &Arc<crate::shard::ShardEngine>,
    segment: &super::frontier::Segment,
    ops: SettleOps,
) -> Result<SettledPart, ConsumerFailure> {
    let identity = segment.identity;
    let op = crate::queue::QueueOp::Settle {
        consumer: call.consumer.to_string(),
        cgen: call.generation,
        acks: ops.acks,
        retries: ops.retries,
        extends: ops.extends,
        max_deliveries: call.config.max_attempts,
    };
    let settled = engine.submit_queue(identity, op).await;
    let crate::queue::QueueOut::Settled {
        acked,
        retried,
        extended,
        dlq,
        backlog,
        stale,
        poisoned,
    } = settled.map_err(|m| queue_op_failure(&m))?
    else {
        unreachable!("settle answers Settled");
    };
    let mut part = SettledPart {
        acked,
        retried,
        extended,
        dlq,
        backlog,
        stale,
        dlq_blocked: 0,
    };
    if poisoned.is_empty() {
        return Ok(part);
    }
    let (_hold, by_off) =
        handoff_records(call.read(), call.config, engine, identity, &poisoned).await?;
    let handoff = dlq_and_settle(
        call.state,
        call.desc,
        call.config,
        call.generation,
        call.consumer,
        call.key,
        &call.epoch,
        identity,
        engine,
        segment.seg_id,
        &poisoned,
        &by_off,
    )
    .await;
    part.dlq = handoff.settled;
    part.dlq_blocked = handoff.blocked;
    Ok(part)
}

pub(crate) async fn settle(
    context: AuthorizedConsumerContext,
    doc: SettleInput,
) -> Result<SettleOutcome, ConsumerFailure> {
    let AuthorizedConsumerContext {
        stream:
            AuthorizedStreamContext {
                service: state,
                desc,
                key: skey,
                epoch,
                consumer: cname,
            },
        record,
    } = context;
    let cgen = record.generation;
    let cfg = record.config;
    // Tokens name their segment: group per segment, one committer
    // settle each. Invalid or foreign tokens are counted, never errors
    // (spec §2.5).
    let lineage = super::walk::settle_lineage(&state, &desc, &doc, &skey, (&epoch, cgen)).await?;
    let mut stale_local = 0usize;
    type SegOps = (Vec<(u64, u32)>, Vec<(u64, u32, u32)>, Vec<(u64, u32, u32)>);
    let mut per_seg: std::collections::HashMap<u32, SegOps> = Default::default();
    let mut tok = |t: &str| -> Option<(u32, u64, u32)> {
        match crate::product_cursor::LeaseToken::decode(t, &desc.project_id, &skey, &epoch) {
            // A token from a DELETED consumer generation is stale by
            // definition — even if the name has since been recreated,
            // this lease belongs to a dead incarnation (round 16).
            Ok(lt)
                if lt.consumer_gen == cgen
                    && lineage
                        .iter()
                        .any(|segment| segment.seg_id == lt.msg.seg_id) =>
            {
                Some((lt.msg.seg_id, lt.msg.offset, lt.lease_gen))
            }
            _ => {
                stale_local += 1;
                None
            }
        }
    };
    for i in &doc.acks {
        if let Some((sid, o, g)) = tok(&i.lease_token) {
            per_seg.entry(sid).or_default().0.push((o, g));
        }
    }
    for i in &doc.retries {
        if let Some((sid, o, g)) = tok(&i.lease_token) {
            per_seg.entry(sid).or_default().1.push((
                o,
                g,
                crate::queue::retry_delay_ms(i.delay_ms),
            ));
        }
    }
    for i in &doc.extends {
        if let Some((sid, o, g)) = tok(&i.lease_token) {
            per_seg.entry(sid).or_default().2.push((
                o,
                g,
                crate::queue::visibility_window_ms(i.visibility_ms, &cfg),
            ));
        }
    }
    let (mut acked, mut retried, mut extended, mut dlq, mut backlog, mut stale) =
        (0usize, 0usize, 0usize, 0usize, 0u64, 0usize);
    let mut dlq_blocked = 0usize;
    let call = SegmentCall {
        state: &state,
        desc: &desc,
        key: &skey,
        epoch,
        consumer: &cname,
        generation: cgen,
        config: &cfg,
    };
    for (sid, (acks, retries, extends)) in per_seg {
        let Some(segment) = lineage.iter().find(|segment| segment.seg_id == sid) else {
            continue;
        };
        let ops = SettleOps {
            acks,
            retries,
            extends,
        };
        // On the segment's owner: here, or over `segment-settle`.
        let part = super::walk::settle_segment(&call, segment, ops).await?;
        acked += part.acked;
        retried += part.retried;
        extended += part.extended;
        backlog += part.backlog;
        stale += part.stale;
        dlq += part.dlq;
        dlq_blocked += part.dlq_blocked;
    }
    Ok(SettleOutcome {
        acked,
        retried,
        extended,
        dlq,
        stale: stale + stale_local,
        backlog,
        dlq_blocked,
    })
}

/// The stored records a settle's dead-letter handoff embeds: up to
/// `PULL_COVERAGE_BYTES` from the lowest poisoned offset, the window a
/// pull's walk reads. They are read only under a reservation of that many
/// bytes in the request's project read bytes and the instance's read
/// memory, taken without waiting and returned with them, so it holds while
/// the handoff runs (public-beta phase B item B7). Nothing is read for a
/// consumer with no dead-letter stream, whose handoff settles without the
/// records, nor without room: the handoff then skips the poisoned records,
/// their leases stay held, and the first pull after they expire hands them
/// off under its own coverage. Outside a served request they are read
/// unreserved, as before.
async fn handoff_records(
    input: DeliveryRead<'_>,
    cfg: &crate::queue::ConsumerConfig,
    engine: &Arc<crate::shard::ShardEngine>,
    identity: [u8; 16],
    poisoned: &[(u64, u32, u32, [u8; 16])],
) -> Result<(Option<ReadHold>, DeliveryRecords), ConsumerFailure> {
    let DeliveryRead {
        state,
        key: skey,
        epoch,
        ..
    } = input;
    let mut by_off = DeliveryRecords::default();
    if cfg.dead_letter_stream.is_none() {
        return Ok((None, by_off));
    }
    let coverage = u64::try_from(PULL_COVERAGE_BYTES).unwrap_or(u64::MAX);
    let hold = match crate::admission::park::try_reserve_read(coverage) {
        ReadReservation::Reserved(hold) => Some(hold),
        ReadReservation::Unscoped => None,
        ReadReservation::NoRoom => return Ok((None, by_off)),
    };
    let handle = engine.stream_handle(identity).await.map_err(|e| {
        failure(
            FailureClass::Internal,
            "internal",
            &e.to_string(),
            None,
            true,
        )
    })?;
    state.keys.put(identity, skey.clone(), epoch);
    let lo = poisoned.iter().map(|(o, ..)| *o).min().unwrap_or(0);
    if let Ok(out) = crate::application::read::read_merged(
        skey,
        &epoch,
        &handle,
        engine,
        lo,
        None,
        PULL_COVERAGE_BYTES,
        crate::shard::Deliver::Durable,
    )
    .await
    {
        by_off = DeliveryRecords::new(out.recs);
    }
    Ok((hold, by_off))
}

/// What one dead-letter pass did with the poisoned leases it was handed. A
/// lease it did not settle is still held by the source, so its key stays
/// blocked and a later pass retries it.
#[must_use]
#[derive(Default)]
struct DeadLetterPass {
    settled: usize,
    /// Leases retained because the target refused them or could not be confirmed.
    blocked: usize,
}

// Preserve the explicit source incarnation and one bounded poisoned segment.
#[expect(
    clippy::too_many_arguments,
    reason = "dlq_and_settle; the dead-letter path takes the stream, consumer, key, epoch, identity, engine and segment separately as settlement resolved them, with the stored records its copies embed; a context struct would exist only for this signature"
)]
#[expect(
    clippy::too_many_lines,
    reason = "dlq_and_settle; the dead-letter copies of the stored records, their appends (an own-sequence reuse proving an earlier copy) and the settlement of the poisoned leases are one bounded sequence over the same leases; splitting it would separate the appends from the leases they release"
)]
async fn dlq_and_settle(
    state: &Arc<ConsumerService>,
    desc: &StreamDesc,
    cfg: &crate::queue::ConsumerConfig,
    cgen: u64,
    cname: &str,
    skey: &crate::crypto::StreamKey,
    epoch: &[u8; 16],
    identity: [u8; 16],
    engine: &Arc<crate::shard::ShardEngine>,
    seg_id: u32,
    poisoned: &[(u64, u32, u32, [u8; 16])],
    by_off: &DeliveryRecords,
) -> DeadLetterPass {
    let mut pass = DeadLetterPass::default();
    if poisoned.is_empty() {
        return pass;
    }
    // The target must still be the incarnation that was configured. One that
    // is not blocks every lease of this pass alike, so it is decided once.
    let target = match &cfg.dead_letter_stream {
        Some(dlq) => match state.registry.get(&desc.ref_in_project(dlq)).await {
            Ok(Some(t)) if Some(&t.stream_epoch) == cfg.dead_letter_epoch.as_ref() => {
                Some((dlq, t))
            }
            lookup => {
                tracing::warn!(
                    stream = %desc.name,
                    consumer = %cname,
                    dead_letter_stream = %dlq,
                    lookup_error = ?lookup.as_ref().err(),
                    "dead-letter target is unreadable or a different incarnation \
                     than the one configured; source leases retained"
                );
                pass.blocked = poisoned.len();
                return pass;
            }
        },
        None => None,
    };
    for (off, lgen, attempts, kh) in poisoned {
        if let Some((dlq, target)) = &target {
            let Some((rkey, payload)) = by_off.get(off) else {
                // Outside this pass's read window; a later pull retries.
                continue;
            };
            let msg_id = crate::product_cursor::MessageId {
                epoch: *epoch,
                key_hash: *kh,
                seg_id,
                offset: *off,
            }
            .encode(&desc.project_id, skey);
            let copy = served_value(desc, payload).and_then(|value| {
                serde_json::to_string(&DeadLetterCopy {
                    attempts: *attempts,
                    consumer: cname,
                    message_id: &msg_id,
                    routing_key: rkey,
                    source_stream: &desc.name,
                    value,
                })
            });
            let body = match copy {
                Ok(body) => body,
                Err(error) => {
                    pass.blocked += 1;
                    tracing::warn!(stream=%desc.name,consumer=%cname,offset=off,error=%error,"dead-letter copy cannot embed the stored record; source lease retained");
                    continue;
                }
            };
            let request_hash = crate::application::append::product_request_hash(
                false,
                "",
                &target.content_type,
                body.as_bytes(),
                false,
            );
            let wire_body = if target.is_json() {
                Bytes::from(format!("[{body}]"))
            } else {
                Bytes::from(body)
            };
            let pid = format!("dlq:{cname}:{}", &msg_id[..msg_id.len().min(200)]);
            let command = crate::application::append::AppendCommand {
                sref: desc.ref_in_project(dlq),
                key: skey.clone(),
                producer: Some(crate::shard::ProducerReq {
                    id: pid,
                    epoch: 1,
                    seq: 0,
                    request_hash: Some(request_hash),
                }),
                content_type: Some(target.content_type.clone()),
                routing_key: String::new(),
                body: wire_body,
                close: false,
                seal_auth: None,
                request_hash: Some(request_hash),
                expected_epoch: Some(target.epoch()),
                body_charge: None,
                close_identity: None,
                sequence: None,
                ts_hint_ms: None,
                key_version: 0,
            };
            match state.append.execute(command).await {
                Ok(_) => {}
                // The producer names this one message, so a committed
                // sequence 0 IS its delivery, even when the copy that
                // committed differs from this one (built by an earlier
                // release before a crash kept its settle from running).
                Err(error) if error.code == AppendCode::ProducerSequenceReused => {
                    tracing::info!(stream=%desc.name,consumer=%cname,dead_letter_stream=%dlq,"dead-letter copy already committed under this message's producer; settling the source lease");
                }
                Err(error) => {
                    pass.blocked += usize::from(error.definitively_rejected());
                    tracing::warn!(stream=%desc.name,consumer=%cname,dead_letter_stream=%dlq,error=%error,"dead-letter delivery failed; source lease retained");
                    continue;
                }
            }
        }
        if let Ok(crate::queue::QueueOut::Settled { acked, .. }) = engine
            .submit_queue(
                identity,
                crate::queue::QueueOp::Settle {
                    consumer: cname.to_string(),
                    cgen,
                    acks: vec![(*off, *lgen)],
                    retries: Vec::new(),
                    extends: Vec::new(),
                    max_deliveries: cfg.max_attempts,
                },
            )
            .await
        {
            pass.settled += acked;
        }
    }
    pass
}

#[cfg(test)]
mod tests {
    use super::{DeadLetterCopy, served_value};

    /// A dead-letter copy embeds the source's stored text unparsed, so its
    /// value is byte-identical to the source record, and its producer hash
    /// is fixed by stored bytes alone (golden): no parser or formatter
    /// change can turn a retried handoff into a sequence conflict.
    #[test]
    fn dead_letter_copies_embed_the_stored_record_and_hash_golden() {
        let desc = crate::sse::feed::tests::test_desc("src");
        let stored = br#"{"f":1.7802719962921167e-19,"b":1E+2,"a":1,"a":2}"#;
        let value = served_value(&desc, stored).unwrap();
        assert_eq!(value.get().as_bytes(), stored);
        let copy = |value| DeadLetterCopy {
            attempts: 3,
            consumer: "work",
            message_id: "m1",
            routing_key: "k",
            source_stream: "src",
            value,
        };
        let record = br#"{"f":1.7802719962921167e-19}"#;
        let body = serde_json::to_string(&copy(served_value(&desc, record).unwrap())).unwrap();
        assert_eq!(
            body,
            r#"{"attempts":3,"consumer":"work","messageId":"m1","routingKey":"k","sourceStream":"src","value":{"f":1.7802719962921167e-19}}"#
        );
        let hash = crate::application::append::product_request_hash(
            false,
            "",
            "application/json",
            body.as_bytes(),
            false,
        );
        assert_eq!(
            crate::crypto::hex(&hash),
            "39b34621c0efb3a17c2f7969b86f8072"
        );
        assert!(served_value(&desc, b"{\"a\":").is_err(), "never a null");
    }
}
