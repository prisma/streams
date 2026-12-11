//! Multi-operation queue batches (`POST /v1/queues/{name}:ops`, edge #289).
//!
//! Runs a sequence of up to [`MAX_BATCH_OPS`] queue operations (`send`,
//! `settle`, `claim`, `stats`) against one queue in a single committer turn
//! and one WAL durability barrier, cutting worker HTTP and WAL round-trips from
//! two (`settle` + `claim`) to one.
//!
//! Semantics:
//! - Validated upfront before touching the shard: 1..=16 ops, at most one
//!   `claim`, `waitMs > 0` allowed only on the final op, total `send` messages
//!   <= 1,000, total `settle` items <= 1,000.
//! - Turn 1 commits every op atomically on one `NativeStage`. Any `send` or
//!   lease-ending `settle` (`!Extend`) wakes parked long-poll claims on the
//!   queue immediately after commit.
//! - If a trailing `claim` with `waitMs > 0` (or a raced seal) returns empty
//!   and the queue is not paused, preceding writes are already durable and only
//!   the trailing `claim` parks/retries until messages arrive or `waitMs`
//!   elapses.
//! - If the first op refuses, the request answers that refusal directly; if a
//!   later op refuses after earlier ops already staged writes, that refusal is
//!   returned as `{ "op": "error", "error": { code, message, retryable } }` and
//!   later ops stop.
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;

use super::delivery::{
    ClaimOp, Claimed, MAX_SETTLE_OPS, MAX_WAIT_MS, RESEAL_RETRIES, Sent, Settled, prepare_lane,
    sent, settle_item,
};
use super::envelope;
use super::wire::{QueueOpInput, SendInput, SettleOp};
use super::{FailureClass, QueueFailure, QueueKey, QueueService, QueueTarget, fail, unexpected};
use crate::native_queue::rows::{Counters, StateRow};
use crate::native_queue::{
    DeliveryView, MAX_BATCH, NqOp, NqOut, NqRefusal, SettleKind, SettleOutcome,
};

/// Maximum operations in one `POST /v1/queues/{name}:ops` request.
pub(crate) const MAX_BATCH_OPS: usize = 16;

type Woken = Pin<Box<tokio::sync::futures::OwnedNotified>>;
type RawResults = std::vec::IntoIter<Result<NqOut, NqRefusal>>;

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RetentionGapView {
    pub(crate) count: u64,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QueueStatsView {
    pub(crate) due: u64,
    pub(crate) scheduled: u64,
    pub(crate) leased: u64,
    pub(crate) retrying: u64,
    pub(crate) failed: u64,
    pub(crate) oldest_due_age_ms: Option<i64>,
    pub(crate) next_available_at: Option<i64>,
    pub(crate) paused: bool,
    pub(crate) retention_gap: RetentionGapView,
    pub(crate) queued_bytes: u64,
    pub(crate) queued_messages: u64,
    pub(crate) counters: Counters,
}

impl QueueStatsView {
    pub(crate) fn of(s: &StateRow) -> Self {
        let open = s.leased.saturating_add(s.retrying);
        let waiting = open.saturating_add(s.scheduled);
        Self {
            due: s.queued_messages.saturating_sub(waiting),
            scheduled: s.scheduled,
            leased: s.leased,
            retrying: s.retrying,
            failed: s.failed,
            oldest_due_age_ms: None,
            next_available_at: None,
            paused: s.paused,
            retention_gap: RetentionGapView { count: s.gap_count },
            queued_bytes: s.queued_bytes,
            queued_messages: s.queued_messages,
            counters: s.counters.clone(),
        }
    }
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OpErrorView {
    pub(crate) code: &'static str,
    pub(crate) message: String,
    pub(crate) retryable: bool,
}

#[derive(Serialize, Debug)]
#[serde(tag = "op", rename_all = "lowercase")]
pub(crate) enum QueueOpOutput {
    Send { results: Vec<Sent> },
    Settle { results: Vec<Settled> },
    Claim(Claimed),
    Stats { stats: QueueStatsView },
    Error { error: OpErrorView },
}

/// What one request's ops need at the HTTP layer before calling `QueueService::ops`.
pub(crate) struct OpsPlanSummary {
    pub(crate) needs_key: bool,
    pub(crate) has_claim: bool,
    pub(crate) send_messages: u64,
}

pub(crate) fn summarize_ops(ops: &[QueueOpInput]) -> OpsPlanSummary {
    let mut summary = OpsPlanSummary {
        needs_key: false,
        has_claim: false,
        send_messages: 0,
    };
    for op in ops {
        match op {
            QueueOpInput::Send { messages } => {
                summary.needs_key = true;
                summary.send_messages = summary.send_messages.saturating_add(messages.len() as u64);
            }
            QueueOpInput::Claim(_) => {
                summary.needs_key = true;
                summary.has_claim = true;
            }
            QueueOpInput::Settle { ops } => {
                if ops.iter().any(|s| s.error.is_some()) {
                    summary.needs_key = true;
                }
            }
            QueueOpInput::Stats => {}
        }
    }
    summary
}

enum PreparedStep {
    Send,
    Settle {
        tokens: Vec<String>,
        parsed: Vec<bool>,
        wakes: bool,
    },
    Claim(ClaimState),
    Stats,
}

struct ClaimState {
    claim: ClaimOp,
    wait_ms: i64,
    deadline: tokio::time::Instant,
    through: u64,
    waiter: Option<Arc<tokio::sync::Notify>>,
}

struct PreparedBatch {
    nq_ops: Vec<NqOp>,
    steps: Vec<PreparedStep>,
    has_send: bool,
    hold: Option<crate::admission::read_memory::ReadHold>,
}

struct FinishState<'a> {
    t: &'a QueueTarget,
    key: Option<&'a QueueKey>,
    raw: RawResults,
    first_woken: Option<Woken>,
    wake_queue: bool,
}

struct FirstClaim {
    deliveries: Vec<DeliveryView>,
    paused: bool,
    limited: bool,
}

fn invalid_ops(msg: impl Into<String>) -> QueueFailure {
    fail(FailureClass::Invalid, "invalid_ops", msg)
}

fn require_key(key: Option<&QueueKey>) -> Result<&QueueKey, QueueFailure> {
    key.ok_or_else(|| {
        fail(
            FailureClass::Invalid,
            "missing_key",
            "encryption key required",
        )
    })
}

fn check_op_limits(ops: &[QueueOpInput]) -> Result<(), QueueFailure> {
    if ops.is_empty() || ops.len() > MAX_BATCH_OPS {
        return Err(invalid_ops("ops carries 1 to 16 operations"));
    }
    let (mut claims, mut sends, mut settles) = (0usize, 0usize, 0usize);
    for (idx, op) in ops.iter().enumerate() {
        match op {
            QueueOpInput::Send { messages } => {
                if messages.is_empty() {
                    return Err(fail(
                        FailureClass::Invalid,
                        "invalid_message",
                        "a batch carries 1 to 1,000 messages",
                    ));
                }
                sends = sends.saturating_add(messages.len());
            }
            QueueOpInput::Settle { ops } => settles = settles.saturating_add(ops.len()),
            QueueOpInput::Claim(input) => {
                claims += 1;
                if input.wait_ms.is_some_and(|w| w > 0) && idx + 1 != ops.len() {
                    return Err(invalid_ops(
                        "only the last operation in a batch may wait with waitMs > 0",
                    ));
                }
            }
            QueueOpInput::Stats => {}
        }
    }
    if claims > 1 {
        return Err(invalid_ops("ops carries at most one claim operation"));
    }
    if sends > MAX_BATCH {
        return Err(fail(
            FailureClass::Invalid,
            "invalid_message",
            "a batch carries at most 1,000 messages in total",
        ));
    }
    if settles > MAX_SETTLE_OPS {
        return Err(fail(
            FailureClass::Invalid,
            "invalid_settle",
            "a batch carries at most 1,000 settle operations in total",
        ));
    }
    Ok(())
}

fn seal_send_op(
    key: Option<&QueueKey>,
    messages: Vec<SendInput>,
    now: i64,
) -> Result<NqOp, QueueFailure> {
    let k = require_key(key)?;
    let mut sealed = Vec::with_capacity(messages.len());
    for input in messages {
        let env = envelope::envelope_of(input, now)?;
        sealed.push(envelope::sealable(k, &env, true)?);
    }
    Ok(NqOp::Send {
        messages: sealed,
        subkey: k.subkey,
        key_version: 0,
    })
}

pub(super) struct ParsedSettle {
    pub(super) items: Vec<crate::native_queue::SettleItem>,
    pub(super) tokens: Vec<String>,
    pub(super) parsed: Vec<bool>,
    pub(super) wakes: bool,
}

pub(super) fn parse_settle_ops(
    t: &QueueTarget,
    ops: Vec<SettleOp>,
) -> Result<ParsedSettle, QueueFailure> {
    let mut items = Vec::new();
    let mut tokens = Vec::with_capacity(ops.len());
    let mut parsed = Vec::with_capacity(ops.len());
    for op in ops {
        let token = crate::native_queue::keys::parse_lease_token(&t.hash, &op.token);
        if let Some(tok) = token {
            items.push(settle_item(tok, &op)?);
        }
        parsed.push(token.is_some());
        tokens.push(op.token);
    }
    let wakes = items
        .iter()
        .any(|item| !matches!(item.kind, SettleKind::Extend { .. }));
    Ok(ParsedSettle {
        items,
        tokens,
        parsed,
        wakes,
    })
}

fn prepare_settle(
    t: &QueueTarget,
    ops: Vec<SettleOp>,
) -> Result<(Option<NqOp>, PreparedStep), QueueFailure> {
    let s = parse_settle_ops(t, ops)?;
    let nq_op = (!s.items.is_empty()).then_some(NqOp::Settle { items: s.items });
    Ok((
        nq_op,
        PreparedStep::Settle {
            tokens: s.tokens,
            parsed: s.parsed,
            wakes: s.wakes,
        },
    ))
}

struct StepOut {
    output: QueueOpOutput,
    /// True only when Turn 1 (`nq_batch`) stopped on a refusal and executed no
    /// subsequent operations.
    stop: bool,
}

impl QueueService {
    /// Execute a multi-operation batch against one queue (`POST /v1/queues/{name}:ops`).
    pub(crate) async fn ops(
        &self,
        t: &QueueTarget,
        key: Option<&QueueKey>,
        ops: Vec<QueueOpInput>,
    ) -> Result<Vec<QueueOpOutput>, QueueFailure> {
        check_op_limits(&ops)?;
        let prepared = self.prepare_ops(t, key, ops).await?;
        if prepared.has_send
            && let Some(retry) = t.engine.shed_l0_write()
        {
            return Err(QueueFailure {
                retry_after: Some(retry),
                ..fail(
                    FailureClass::Unavailable,
                    "shard_l0_backpressure",
                    "the shard's log is at its L0 watermark; retry after compaction drains it",
                )
            });
        }
        if prepared.nq_ops.is_empty() {
            return Ok(render_empty_settles(prepared.steps));
        }
        let mut first_woken = prepared
            .steps
            .iter()
            .find_map(|s| match s {
                PreparedStep::Claim(c) => c.waiter.clone(),
                _ => None,
            })
            .map(|w| Box::pin(w.notified_owned()));
        if let Some(n) = first_woken.as_mut() {
            n.as_mut().enable();
        }
        let raw = match self.op(t, NqOp::Batch(prepared.nq_ops)).await? {
            NqOut::Batch(results) => results.into_iter(),
            other => return Err(unexpected(&other)),
        };
        drop(prepared.hold);
        let mut state = FinishState {
            t,
            key,
            raw,
            first_woken,
            wake_queue: false,
        };
        self.finish_ops(prepared.steps, &mut state).await
    }

    async fn prepare_ops(
        &self,
        t: &QueueTarget,
        key: Option<&QueueKey>,
        ops: Vec<QueueOpInput>,
    ) -> Result<PreparedBatch, QueueFailure> {
        let now = crate::shard::now_ms();
        let mut nq_ops = Vec::with_capacity(ops.len());
        let mut steps = Vec::with_capacity(ops.len());
        let mut has_send = false;
        let mut hold = None;
        for op in ops {
            match op {
                QueueOpInput::Send { messages } => {
                    nq_ops.push(seal_send_op(key, messages, now)?);
                    has_send = true;
                    steps.push(PreparedStep::Send);
                }
                QueueOpInput::Settle { ops } => {
                    let (nq_op, step) = prepare_settle(t, ops)?;
                    nq_ops.extend(nq_op);
                    steps.push(step);
                }
                QueueOpInput::Claim(input) => {
                    let _ = require_key(key)?;
                    let claim = self.claim_op(&input)?;
                    let wait_ms = input.wait_ms.unwrap_or(0).clamp(0, MAX_WAIT_MS);
                    let deadline =
                        tokio::time::Instant::now() + Duration::from_millis(wait_ms.unsigned_abs());
                    let waiter = (wait_ms > 0).then(|| crate::native_queue::waiter(&t.hash));
                    let (pages, through, h) = prepare_lane(t, claim.max_bytes, deadline).await?;
                    hold = h;
                    nq_ops.push(claim.clone_claim(pages));
                    steps.push(PreparedStep::Claim(ClaimState {
                        claim,
                        wait_ms,
                        deadline,
                        through,
                        waiter,
                    }));
                }
                QueueOpInput::Stats => {
                    nq_ops.push(NqOp::Get);
                    steps.push(PreparedStep::Stats);
                }
            }
        }
        Ok(PreparedBatch {
            nq_ops,
            steps,
            has_send,
            hold,
        })
    }

    async fn finish_ops(
        &self,
        steps: Vec<PreparedStep>,
        st: &mut FinishState<'_>,
    ) -> Result<Vec<QueueOpOutput>, QueueFailure> {
        let total = steps.len();
        let mut outputs = Vec::with_capacity(total);
        for (idx, step) in steps.into_iter().enumerate() {
            let is_last = idx + 1 == total;
            let Some(done) = self
                .finish_step(step, st, (!outputs.is_empty(), is_last))
                .await?
            else {
                break;
            };
            outputs.push(done.output);
            if done.stop {
                break;
            }
        }
        if st.wake_queue {
            crate::native_queue::wake(&st.t.hash);
        }
        Ok(outputs)
    }

    async fn finish_step(
        &self,
        step: PreparedStep,
        st: &mut FinishState<'_>,
        pos: (bool, bool),
    ) -> Result<Option<StepOut>, QueueFailure> {
        match step {
            PreparedStep::Settle {
                tokens,
                parsed,
                wakes,
            } => finish_settle(tokens, parsed, wakes, st),
            PreparedStep::Send => finish_send(st),
            PreparedStep::Stats => finish_stats(st),
            PreparedStep::Claim(claim) => self.finish_claim_step(claim, st, pos).await,
        }
    }

    async fn finish_claim_step(
        &self,
        claim: ClaimState,
        st: &mut FinishState<'_>,
        pos: (bool, bool),
    ) -> Result<Option<StepOut>, QueueFailure> {
        let (has_prior, is_last) = pos;
        match st.raw.next() {
            Some(Ok(NqOut::Claimed {
                deliveries,
                paused,
                limited,
            })) => {
                // Only wake other waiters when Turn 1 did not drain the queue
                // ahead of parking on `first_woken`, avoiding a self-wakeup
                // that would immediately trigger a redundant second Claim turn.
                let should_wake = std::mem::take(&mut st.wake_queue)
                    && (!deliveries.is_empty() || claim.wait_ms == 0 || paused);
                if should_wake {
                    crate::native_queue::wake(&st.t.hash);
                }
                let has_other_committed = has_prior || st.raw.as_slice().iter().any(Result::is_ok);
                let first = FirstClaim {
                    deliveries,
                    paused,
                    limited,
                };
                match self
                    .finish_batch_claim(
                        st.t,
                        require_key(st.key)?,
                        first,
                        (claim, st.first_woken.take(), is_last),
                    )
                    .await
                {
                    Ok(claimed) => Ok(Some(StepOut {
                        output: QueueOpOutput::Claim(claimed),
                        stop: false,
                    })),
                    Err(f) if has_other_committed => Ok(Some(StepOut {
                        output: failure_view(f),
                        stop: false,
                    })),
                    Err(f) => Err(f),
                }
            }
            Some(Err(refusal)) => Ok(Some(StepOut {
                output: op_error(refusal),
                stop: true,
            })),
            Some(Ok(other)) => Err(unexpected(&other)),
            None => Ok(None),
        }
    }

    async fn finish_batch_claim(
        &self,
        t: &QueueTarget,
        key: &QueueKey,
        first: FirstClaim,
        tail: (ClaimState, Option<Woken>, bool),
    ) -> Result<Claimed, QueueFailure> {
        let (tail, mut first_woken, is_last) = tail;
        let (mut deliveries, mut paused, mut limited) =
            (first.deliveries, first.paused, first.limited);
        let (mut through, mut resealed) = (tail.through, 0);
        loop {
            let raced = is_last && deliveries.is_empty() && !paused && resealed < RESEAL_RETRIES;
            let now = tokio::time::Instant::now();
            if raced && self.resealed_past(t, through).await? {
                resealed += 1;
                let _ = first_woken.take();
            } else if !deliveries.is_empty()
                || paused
                || !is_last
                || tail.wait_ms == 0
                || now >= tail.deadline
            {
                self.reserve_leased(t, &deliveries).await?;
                let messages = self.leased_messages(t, key, &deliveries).await?;
                return Ok(Claimed {
                    messages,
                    paused,
                    limited: limited.then_some("shard_queue_state"),
                });
            } else if let Some(n) = first_woken.take() {
                park_until(Duration::from_secs(5).min(tail.deadline - now), n).await;
            }
            let mut next_woken = tail.waiter.clone().map(|w| Box::pin(w.notified_owned()));
            if let Some(n) = next_woken.as_mut() {
                n.as_mut().enable();
            }
            let (d, p, l, next_through) = self.run_tail_claim(t, &tail).await?;
            (deliveries, paused, limited, through) = (d, p, l, next_through);
            let now = tokio::time::Instant::now();
            let done =
                !deliveries.is_empty() || paused || tail.wait_ms == 0 || now >= tail.deadline;
            let again = deliveries.is_empty() && !paused && resealed < RESEAL_RETRIES;
            if !done
                && !(again && self.resealed_past(t, through).await?)
                && let Some(n) = next_woken
            {
                park_until(Duration::from_secs(5).min(tail.deadline - now), n).await;
            }
        }
    }

    async fn run_tail_claim(
        &self,
        t: &QueueTarget,
        tail: &ClaimState,
    ) -> Result<(Vec<DeliveryView>, bool, bool, u64), QueueFailure> {
        let (prepared, through, hold) =
            prepare_lane(t, tail.claim.max_bytes, tail.deadline).await?;
        let answer = self.op(t, tail.claim.clone_claim(prepared)).await;
        drop(hold);
        match answer? {
            NqOut::Claimed {
                deliveries,
                paused,
                limited,
            } => Ok((deliveries, paused, limited, through)),
            other => Err(unexpected(&other)),
        }
    }
}

fn finish_settle(
    tokens: Vec<String>,
    parsed: Vec<bool>,
    wakes: bool,
    st: &mut FinishState<'_>,
) -> Result<Option<StepOut>, QueueFailure> {
    let settled = if !parsed.iter().any(|&ok| ok) {
        Vec::new()
    } else {
        match st.raw.next() {
            Some(Ok(NqOut::Settled(r))) => {
                st.wake_queue |= wakes;
                r
            }
            Some(Err(refusal)) => {
                return Ok(Some(StepOut {
                    output: op_error(refusal),
                    stop: true,
                }));
            }
            Some(Ok(other)) => return Err(unexpected(&other)),
            None => return Ok(None),
        }
    };
    Ok(Some(StepOut {
        output: QueueOpOutput::Settle {
            results: render_settled(tokens, parsed, settled),
        },
        stop: false,
    }))
}

fn finish_send(st: &mut FinishState<'_>) -> Result<Option<StepOut>, QueueFailure> {
    match st.raw.next() {
        Some(Ok(NqOut::Sent(r))) => {
            st.wake_queue = true;
            Ok(Some(StepOut {
                output: QueueOpOutput::Send {
                    results: r.iter().map(|s| sent(st.t, s)).collect(),
                },
                stop: false,
            }))
        }
        Some(Err(refusal)) => Ok(Some(StepOut {
            output: op_error(refusal),
            stop: true,
        })),
        Some(Ok(other)) => Err(unexpected(&other)),
        None => Ok(None),
    }
}

fn finish_stats(st: &mut FinishState<'_>) -> Result<Option<StepOut>, QueueFailure> {
    match st.raw.next() {
        Some(Ok(NqOut::Stats(row))) => Ok(Some(StepOut {
            output: QueueOpOutput::Stats {
                stats: QueueStatsView::of(&row),
            },
            stop: false,
        })),
        Some(Err(refusal)) => Ok(Some(StepOut {
            output: op_error(refusal),
            stop: true,
        })),
        Some(Ok(other)) => Err(unexpected(&other)),
        None => Ok(None),
    }
}

async fn park_until(nap: Duration, woken: Woken) {
    let _parked = crate::admission::park::park();
    if tokio::time::timeout(nap, woken).await.is_ok() {
        tokio::task::yield_now().await;
    }
}

pub(super) fn render_settled(
    tokens: Vec<String>,
    parsed: Vec<bool>,
    results: Vec<crate::native_queue::SettleResult>,
) -> Vec<Settled> {
    let mut results = results.into_iter();
    tokens
        .into_iter()
        .zip(parsed)
        .map(|(token, ok)| {
            let r = ok.then(|| results.next()).flatten();
            Settled {
                token,
                outcome: r.as_ref().map_or(SettleOutcome::Stale, |r| r.outcome),
                accepted_late: r.is_some_and(|r| r.accepted_late),
            }
        })
        .collect()
}

fn render_empty_settles(steps: Vec<PreparedStep>) -> Vec<QueueOpOutput> {
    steps
        .into_iter()
        .map(|step| match step {
            PreparedStep::Settle { tokens, parsed, .. } => QueueOpOutput::Settle {
                results: render_settled(tokens, parsed, Vec::new()),
            },
            _ => unreachable!("non-empty nq_ops when any non-settle step exists"),
        })
        .collect()
}

fn op_error(refusal: NqRefusal) -> QueueOpOutput {
    failure_view(QueueFailure::from(refusal))
}

fn failure_view(f: QueueFailure) -> QueueOpOutput {
    QueueOpOutput::Error {
        error: OpErrorView {
            code: f.code,
            message: f.message,
            retryable: f.retryable,
        },
    }
}
