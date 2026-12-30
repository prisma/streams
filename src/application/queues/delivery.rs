//! Send, claim and settle (docs/QUEUES-DESIGN.md §5.1, §6.1-§6.2, §7.3).
use std::collections::BTreeMap;
use std::time::Duration;

use serde::Serialize;

use super::envelope::{self, Shown};
use super::wire::{ClaimInput, SendInput, SettleOp, SettleVerb};
use super::{
    FailureClass, Message, QueueFailure, QueueKey, QueueService, QueueTarget, fail, unexpected,
};
use crate::native_queue::keys::INLINE_BIT;
use crate::native_queue::{
    DeliveryView, MAX_BATCH, MAX_LEASE_MS, MIN_LEASE_MS, NqOp, NqOut, SendResult, SettleItem,
    SettleKind, SettleOutcome, SettleResult, Token, queue_ops_for_bytes,
};

/// The longest a claim parks for work (§6.1, under the edge's 30 s).
const MAX_WAIT_MS: i64 = 25_000;
const DEFAULT_MAX_BYTES: i64 = 1 << 20;
const MAX_CLAIM_BYTES: i64 = 8 << 20;
/// Settle operations in one request.
const MAX_SETTLE_OPS: usize = 1_000;
const MAX_ERROR_TEXT: usize = 1_024;
/// How often a claim the shard's queue state holds back looks again.
const LIMITED_NAP: Duration = Duration::from_secs(5);
/// How soon a claim looks again for a message that is due already.
const DUE_NAP: Duration = Duration::from_millis(20);

/// One send's answer.
#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Sent {
    pub(crate) id: String,
    pub(crate) enqueued_at: i64,
    pub(crate) available_at: i64,
    pub(crate) duplicate: bool,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Settled {
    pub(super) token: String,
    pub(super) outcome: SettleOutcome,
    pub(super) accepted_late: bool,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Claimed {
    pub(super) messages: Vec<Message>,
    pub(super) paused: bool,
    /// `"shard_queue_state"` when the shard's queue state bound leased
    /// nothing new (edge change #246); absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) limited: Option<&'static str>,
    /// The claim's own settles, in their order; absent when it carried no
    /// `settle` (edge change #321).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) settled: Option<Vec<Settled>>,
}

impl QueueService {
    /// Send `inputs` atomically (§6.6): every message or none.
    pub(crate) async fn send(
        &self,
        t: &QueueTarget,
        key: &QueueKey,
        inputs: Vec<SendInput>,
    ) -> Result<Vec<Sent>, QueueFailure> {
        if inputs.is_empty() || inputs.len() > MAX_BATCH {
            return Err(fail(
                FailureClass::Invalid,
                "invalid_message",
                "a batch carries 1 to 1,000 messages",
            ));
        }
        let now = crate::shard::now_ms();
        let mut messages = Vec::with_capacity(inputs.len());
        for input in inputs {
            let env = envelope::envelope_of(input, now)?;
            messages.push(envelope::sealable(key, &env, true)?);
        }
        let results = self.send_sealed(t, key, messages).await?;
        self.meter(t, results.iter().map(|r| r.ops).sum());
        Ok(results.iter().map(|r| sent(t, r)).collect())
    }

    async fn send_sealed(
        &self,
        t: &QueueTarget,
        key: &QueueKey,
        messages: Vec<crate::native_queue::SendMessage>,
    ) -> Result<Vec<SendResult>, QueueFailure> {
        // The L0 watermark (`shard::layout::l0_watermark`), as for appends:
        // a send waits while the shard's log nears SlateDB's L0 stall; the
        // consumers' claims and settles, which drain it, stay admitted.
        if let Some(retry) = t.engine.shed_l0_write() {
            return Err(QueueFailure {
                retry_after: Some(retry),
                ..fail(
                    FailureClass::Unavailable,
                    "shard_l0_backpressure",
                    "the shard's log is at its L0 watermark; retry after compaction drains it",
                )
            });
        }
        let op = NqOp::Send {
            messages,
            subkey: key.subkey,
            key_version: 0,
        };
        match self.op(t, op).await? {
            NqOut::Sent(results) => Ok(results),
            other => Err(unexpected(&other)),
        }
    }

    /// Claim from the default group. With nothing due, park until an
    /// operation on the queue leaves something for a claim to find, until the
    /// next scheduled or retrying message falls due, or until `waitMs` is over
    /// (an empty claim writes nothing, so a parked claim costs no store
    /// writes). While it waits the request is parked (`admission::park`), as a
    /// read's wait is.
    ///
    /// Its own settles run first, with its first look at the queue, in one
    /// commit group: they are durable before the claim waits, and stand
    /// whatever it then finds. Sent again after a refusal, they are `stale`.
    pub(crate) async fn claim(
        &self,
        t: &QueueTarget,
        key: &QueueKey,
        mut input: ClaimInput,
    ) -> Result<Claimed, QueueFailure> {
        let settles = input.settle.take().map(|ops| Settles::parse(t, ops));
        let (mut settles, mut settled) = (settles.transpose()?, None);
        let op = self.claim_op(&input)?;
        let wait = input.wait_ms.unwrap_or(0).clamp(0, MAX_WAIT_MS);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(wait.unsigned_abs());
        // Declared first, so handed on last: this claim no longer counts among
        // the parked ones then.
        let mut turn = Turn { t, owed: false };
        let parked = (wait > 0).then(|| t.engine.parked_claims(t.hash));
        let mut resealed = 0;
        loop {
            // Registered before the claim when long-polling, so what a group
            // leaves between the claim and the wait is not missed.
            let mut woken = std::pin::pin!(parked.as_deref().map(tokio::sync::Notify::notified));
            if let Some(n) = woken.as_mut().as_pin_mut() {
                n.enable();
            }
            let (prepared, through, hold) = prepare_lane(t, op.max_bytes, deadline).await?;
            let settle = settles.as_mut().map(Settles::take_items);
            let answer = self.op(t, op.look(prepared, settle)).await;
            // The prepared pages are the committer's now: their hold ends
            // here, before the reply's own reservation and before a park
            // (S3b-DESIGN §6.4).
            drop(hold);
            let (deliveries, paused, limited, next_due_at) = match answer? {
                NqOut::Claimed {
                    deliveries,
                    paused,
                    limited,
                    next_due_at,
                    settled: results,
                    ended_ops,
                } => {
                    self.meter(t, ended_ops);
                    let first = settles.take().map(|s| s.render(results));
                    settled = first.or(settled);
                    (deliveries, paused, limited, next_due_at)
                }
                other => return Err(unexpected(&other)),
            };
            turn.owed = parked.is_some() && next_due_at.is_some();
            // A seal that committed after the preparation moved the lane's
            // head out of the committer's memory before it was prepared:
            // prepare again at once.
            let raced = deliveries.is_empty() && !paused && resealed < RESEAL_RETRIES;
            if raced && self.resealed_past(t, through).await? {
                resealed += 1;
                continue;
            }
            let now = tokio::time::Instant::now();
            if !deliveries.is_empty() || paused || now >= deadline {
                self.reserve_leased(t, &deliveries).await?;
                let messages = self.leased_messages(t, key, &deliveries).await?;
                return Ok(Claimed {
                    messages,
                    paused,
                    limited: limited.then_some("shard_queue_state"),
                    settled,
                });
            }
            let nap = nap(limited, next_due_at).min(deadline - now);
            // Parked while it waits (shared cells M1, layout 6A package 1):
            // out of the write gate's active count, in the live pool and its
            // project's share; a wait that finds no place waits active.
            let _parked = crate::admission::park::park();
            if let Some(n) = woken.as_pin_mut()
                && tokio::time::timeout(nap, n).await.is_ok()
            {
                turn.owed = true;
            }
        }
    }

    async fn resealed_past(&self, t: &QueueTarget, through: u64) -> Result<bool, QueueFailure> {
        let sealed = t
            .engine
            .queue_sealed_boundary(t.hash)
            .await
            .map_err(|e| fail(FailureClass::Unavailable, "claim_read_failed", e))?;
        Ok(sealed > through)
    }

    fn claim_op(&self, input: &ClaimInput) -> Result<ClaimOp, QueueFailure> {
        let negative = [input.max, input.max_bytes, input.lease_ms, input.wait_ms]
            .iter()
            .any(|v| v.is_some_and(|v| v < 0));
        if negative {
            return Err(fail(
                FailureClass::Invalid,
                "invalid_claim",
                "claim fields are non-negative",
            ));
        }
        let lease_ms = input
            .lease_ms
            .map(|ms| ms.clamp(MIN_LEASE_MS, MAX_LEASE_MS));
        let max = input.max.unwrap_or(10).clamp(1, MAX_BATCH as i64);
        Ok(ClaimOp {
            max: usize::try_from(max).unwrap_or(1),
            max_bytes: input
                .max_bytes
                .unwrap_or(DEFAULT_MAX_BYTES)
                .clamp(1, MAX_CLAIM_BYTES)
                .unsigned_abs(),
            lease_ms,
        })
    }

    /// Reserve the read memory a claim's leased messages take before their
    /// pages are read (`admission::park::reserve_read`): exactly their bytes,
    /// never the claim's budget, so a claim holds memory only for what it
    /// returns. Without room after the reservation's wait every lease of the
    /// claim is released with its attempt given back and the claim is
    /// refused: 429 `container_memory_pressure` at its project's line, 503
    /// `read_memory_busy` for the instance's read memory, both retryable
    /// after 1 s.
    async fn reserve_leased(
        &self,
        t: &QueueTarget,
        deliveries: &[DeliveryView],
    ) -> Result<(), QueueFailure> {
        let bytes = deliveries.iter().map(|d| u64::from(d.bytes)).sum::<u64>();
        if bytes == 0 {
            return Ok(());
        }
        let Err(refusal) = crate::admission::park::reserve_read(bytes).await else {
            return Ok(());
        };
        let items = deliveries
            .iter()
            .map(|d| internal(d, SettleKind::Unlease))
            .collect();
        give_back(t, items).await?;
        Err(memory_refused(refusal))
    }

    /// The messages of a claim's leases (S3b-DESIGN §6.5). A message whose
    /// envelope will not open fails alone as `unreadable` and the others
    /// are answered. A read the store does not answer gives every lease
    /// back without spending an attempt or a release and answers 503 (§6.1).
    async fn leased_messages(
        &self,
        t: &QueueTarget,
        key: &QueueKey,
        deliveries: &[DeliveryView],
    ) -> Result<Vec<Message>, QueueFailure> {
        let shown = Shown {
            token: true,
            ..Shown::default()
        };
        let mut messages = Vec::with_capacity(deliveries.len());
        let (mut ops, mut unreadable) = (0, Vec::new());
        for view in deliveries {
            let read = match &view.page {
                Some(raw) => envelope::open(t, key, view.offset, raw.clone())
                    .map(|(env, plain)| {
                        Some((env, plain, queue_ops_for_bytes(u64::from(view.bytes))))
                    })
                    .map_err(envelope::ReadFailure::Unreadable),
                None => envelope::read(t, key, view.offset).await,
            };
            let (env, plain_len, read_ops) = match read {
                Ok(Some(item)) => item,
                Ok(None) => continue,
                Err(envelope::ReadFailure::Unreadable(why)) => {
                    tracing::warn!(offset = view.offset, "queue message unreadable: {why}");
                    unreadable.push(view.offset);
                    continue;
                }
                Err(envelope::ReadFailure::Store(error)) => {
                    give_back(t, unserved(deliveries, &unreadable)).await?;
                    return Err(fail(FailureClass::Unavailable, "claim_read_failed", error));
                }
            };
            if let Err(err) = claim_decoded_or_refuse(plain_len).await {
                give_back(t, unserved(deliveries, &unreadable)).await?;
                return Err(err);
            }
            ops += read_ops;
            messages.push(envelope::message(t, view, env, shown));
        }
        if !unreadable.is_empty() {
            let items = deliveries
                .iter()
                .filter(|d| unreadable.contains(&d.offset))
                .map(|d| internal(d, SettleKind::Unreadable))
                .collect();
            give_back(t, items).await?;
        }
        self.meter(t, ops);
        Ok(messages)
    }

    /// Settle by lease token, answering in request order. A token of
    /// another queue or incarnation, or none at all, is `stale`.
    pub(crate) async fn settle(
        &self,
        t: &QueueTarget,
        ops: Vec<SettleOp>,
    ) -> Result<Vec<Settled>, QueueFailure> {
        let mut settles = Settles::parse(t, ops)?;
        let items = settles.take_items();
        if items.is_empty() {
            return Ok(settles.render(Vec::new()));
        }
        match self.op(t, NqOp::Settle { items }).await? {
            NqOut::Settled { results, ended_ops } => {
                self.meter(t, ended_ops);
                Ok(settles.render(results))
            }
            other => Err(unexpected(&other)),
        }
    }

    /// The pages of the messages among `ids` that no stream holds: their queue
    /// rows carry them, until the message ends. One snapshot answers them all.
    async fn carried_pages(
        &self,
        t: &QueueTarget,
        ids: &[u64],
    ) -> Result<BTreeMap<u64, bytes::Bytes>, QueueFailure> {
        let carried = ids.iter().copied().filter(|id| *id >= INLINE_BIT);
        let carried: Vec<u64> = carried.collect();
        if carried.is_empty() {
            return Ok(BTreeMap::new());
        }
        let read = async {
            let snapshot = t.engine.queue_snapshot(t.hash).await?;
            snapshot.carried_pages(&carried).await
        };
        self.read_for(t, read).await
    }

    /// Republish (§7.3): each named message's envelope, read with the
    /// key, sent again as a new message with its lineage; the dedup index
    /// is neither checked nor written, and the new message is due now.
    pub(crate) async fn republish(
        &self,
        t: &QueueTarget,
        key: &QueueKey,
        ids: &[String],
    ) -> Result<Vec<(String, String)>, QueueFailure> {
        super::admin::check_ids(ids)?;
        let mut from = Vec::new();
        let (mut ops, mut messages) = (0, Vec::new());
        let offsets = t.offsets(ids);
        let carried = self.carried_pages(t, &offsets).await?;
        for offset in offsets {
            let read = match carried.get(&offset) {
                Some(raw) => {
                    let read_ops = queue_ops_for_bytes(raw.len() as u64);
                    envelope::open(t, key, offset, raw.clone())
                        .map(|(env, plain)| Some((env, plain, read_ops)))
                        .map_err(envelope::ReadFailure::Unreadable)
                }
                None => envelope::read(t, key, offset).await,
            };
            // A message whose envelope will not open cannot be republished:
            // it is left out of the answer, as a reclaimed one is.
            let env = match read {
                Ok(env) => env,
                Err(envelope::ReadFailure::Unreadable(_)) => None,
                Err(e @ envelope::ReadFailure::Store(_)) => {
                    return Err(fail(
                        FailureClass::Unavailable,
                        "read_failed",
                        e.to_string(),
                    ));
                }
            };
            let Some((mut env, plain_len, read_ops)) = env else {
                continue;
            };
            claim_decoded_or_refuse(plain_len).await?;
            ops += read_ops;
            let id = t.id(offset);
            env.lineage.origin_id =
                Some(env.lineage.origin_id.take().unwrap_or_else(|| id.clone()));
            env.lineage.republished_from = Some(id.clone());
            env.deliver_at = None;
            messages.push(envelope::sealable(key, &env, false)?);
            from.push(id);
        }
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        let results = self.send_sealed(t, key, messages).await?;
        self.meter(t, ops + results.iter().map(|r| r.ops).sum::<u64>());
        Ok(from
            .into_iter()
            .zip(results.iter().map(|r| t.id(r.offset)))
            .collect())
    }
}

fn sent(t: &QueueTarget, r: &SendResult) -> Sent {
    Sent {
        id: t.id(r.offset),
        enqueued_at: r.enqueued_at,
        available_at: r.available_at,
        duplicate: r.duplicate,
    }
}

/// A parked claim's turn at its queue: owed while the claim was woken and has
/// not asked the committer since, or is the one that knows when the next
/// message falls due. A claim that leaves its turn owed (its wait is over, its
/// request went away, its claim was refused) hands it to another parked one,
/// which nothing else would wake.
struct Turn<'a> {
    t: &'a QueueTarget,
    owed: bool,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if self.owed {
            self.t.engine.wake_a_claim(&self.t.hash);
        }
    }
}

/// How long a claim that found nothing waits before it looks again without a
/// wake: until the next message falls due by the queue's clock. One the
/// shard's queue state holds back looks again after `LIMITED_NAP`, since the
/// queues that release that state are not its own and wake no claim of it.
fn nap(limited: bool, next_due_at: Option<i64>) -> Duration {
    let cap = if limited { LIMITED_NAP } else { Duration::MAX };
    let Some(at) = next_due_at else {
        return cap;
    };
    let ahead = at.saturating_sub(crate::shard::now_ms());
    let due = match u64::try_from(ahead) {
        // The clock rounds down: a millisecond more is never early.
        Ok(ms) if ms > 0 => Duration::from_millis(ms.saturating_add(1)),
        // Due, and yet not leased: a seal took its page, or the claim passed
        // only what had expired. It goes on after a breath.
        _ => DUE_NAP,
    };
    due.min(cap)
}

/// A claim's committer arguments, reissued on each long-poll round.
struct ClaimOp {
    max: usize,
    max_bytes: u64,
    lease_ms: Option<i64>,
}

impl ClaimOp {
    /// One look at the queue: with the lane's pages `prepared` for it and, on
    /// the claim's first, the leases it settles.
    fn look(
        &self,
        prepared: Vec<crate::native_queue::PreparedPage>,
        settle: Option<Vec<SettleItem>>,
    ) -> NqOp {
        NqOp::Claim {
            settle: settle.unwrap_or_default(),
            max: self.max,
            max_bytes: self.max_bytes,
            lease_ms: self.lease_ms,
            prepared,
        }
    }
}

/// A request's settle operations, checked: what the committer takes, and which
/// answer each of the request's tokens gets.
struct Settles {
    items: Vec<SettleItem>,
    /// Each operation's token, and whether it names a lease of this queue.
    tokens: Vec<(String, bool)>,
}

impl Settles {
    /// `invalid_settle` when any operation could never be taken: the request
    /// is refused whole, before it settles or claims anything.
    fn parse(t: &QueueTarget, ops: Vec<SettleOp>) -> Result<Self, QueueFailure> {
        if ops.len() > MAX_SETTLE_OPS {
            return Err(fail(
                FailureClass::Invalid,
                "invalid_settle",
                "a settle carries at most 1,000 operations",
            ));
        }
        let mut items = Vec::with_capacity(ops.len());
        let mut tokens = Vec::with_capacity(ops.len());
        for op in ops {
            let lease = crate::native_queue::keys::parse_lease_token(&t.hash, &op.token);
            if let Some(lease) = lease {
                items.push(settle_item(lease, &op)?);
            }
            tokens.push((op.token, lease.is_some()));
        }
        Ok(Self { items, tokens })
    }

    fn take_items(&mut self) -> Vec<SettleItem> {
        std::mem::take(&mut self.items)
    }

    /// The answers in request order; a token that names no lease here is
    /// `stale`.
    fn render(self, results: Vec<SettleResult>) -> Vec<Settled> {
        let mut results = results.into_iter();
        let answer = |(token, ours): (String, bool)| {
            let r = ours.then(|| results.next()).flatten();
            Settled {
                token,
                outcome: r.as_ref().map_or(SettleOutcome::Stale, |r| r.outcome),
                accepted_late: r.is_some_and(|r| r.accepted_late),
            }
        };
        self.tokens.into_iter().map(answer).collect()
    }
}

/// The times one claim prepares again after a seal raced its preparation.
const RESEAL_RETRIES: u32 = 3;

/// The lane's sealed pages a claim may lease (S3b-DESIGN §6.2), from the
/// queue's frontier on, at most `max_bytes` of them; the sealed boundary they
/// were read up to; and the read hold of exactly their bytes (§6.4, F3),
/// never the claim's budget. Room for them is waited for until `deadline`;
/// with none by then the claim is refused as one whose leased messages find
/// no room is (`503 read_memory_busy`), before it leases anything.
async fn prepare_lane(
    t: &QueueTarget,
    max_bytes: u64,
    deadline: tokio::time::Instant,
) -> Result<
    (
        Vec<crate::native_queue::PreparedPage>,
        u64,
        Option<crate::admission::read_memory::ReadHold>,
    ),
    QueueFailure,
> {
    use crate::admission::park::ReadReservation;
    let budget = usize::try_from(max_bytes).unwrap_or(usize::MAX);
    let (pages, sealed) = t
        .engine
        .prepare_queue_pages(t.hash, budget)
        .await
        .map_err(|e| fail(FailureClass::Unavailable, "claim_read_failed", e))?;
    let bytes: u64 = pages.iter().map(|(_, raw)| raw.len() as u64).sum();
    if bytes == 0 {
        return Ok((pages, sealed, None));
    }
    match crate::admission::park::reserve_read_until(bytes, deadline).await {
        ReadReservation::Reserved(hold) => Ok((pages, sealed, Some(hold))),
        ReadReservation::Unscoped => Ok((pages, sealed, None)),
        ReadReservation::NoRoom => Err(memory_refused(
            crate::admission::read_memory::ReadRefusal::Instance,
        )),
    }
}

/// Claim `plain_len` decoded envelope bytes against the request's read hold,
/// refusing with the read-memory refusal when no room arrives in time.
pub(super) async fn claim_decoded_or_refuse(plain_len: usize) -> Result<(), QueueFailure> {
    if crate::admission::park::claim_read_until(
        crate::admission::read_memory::Claim::Decoded,
        plain_len as u64,
    )
    .await
    {
        return Ok(());
    }
    let refusal = crate::admission::park::read_refused()
        .unwrap_or(crate::admission::read_memory::ReadRefusal::Instance);
    Err(memory_refused(refusal))
}

/// A claim or admin read refused for read memory, as a page read is refused.
fn memory_refused(refusal: crate::admission::read_memory::ReadRefusal) -> QueueFailure {
    use crate::admission::read_memory::ReadRefusal;
    let failure = match refusal {
        ReadRefusal::Project => fail(
            FailureClass::Exhausted,
            "container_memory_pressure",
            "the container's estimated memory pressure is over its per-container backstop; retry",
        ),
        ReadRefusal::Instance => fail(
            FailureClass::Unavailable,
            "read_memory_busy",
            "the instance's read memory is held by other reads; retry",
        ),
    };
    QueueFailure {
        retry_after: Some(1),
        ..failure
    }
}

/// Settle a claim's leases the server could not serve, waiting for room in
/// the committer's queue (`ShardEngine::submit_native_queue`): the claim's
/// last act before it answers, which must not be refused `Busy` after its
/// claim was committed, or the leases would stay held until they expire
/// under an answer that says nothing was written.
async fn give_back(t: &QueueTarget, items: Vec<SettleItem>) -> Result<(), QueueFailure> {
    t.engine
        .submit_native_queue(t.hash, NqOp::Settle { items })
        .await?;
    Ok(())
}

/// Every lease of a claim the server could not finish serving: those whose
/// envelope would not open fail, the rest are given back.
fn unserved(deliveries: &[DeliveryView], unreadable: &[u64]) -> Vec<SettleItem> {
    let kind = |d: &DeliveryView| {
        if unreadable.contains(&d.offset) {
            SettleKind::Unreadable
        } else {
            SettleKind::Unlease
        }
    };
    deliveries.iter().map(|d| internal(d, kind(d))).collect()
}

/// An internal settle of a lease the server could not serve: `Unlease`
/// after a transient failure of its own, `Unreadable` for an envelope that
/// will not open. Neither spends the customer's attempts or releases.
fn internal(view: &DeliveryView, kind: SettleKind) -> SettleItem {
    SettleItem {
        token: view.token(),
        kind,
        code: None,
    }
}

/// One operation for the committer: `code` is at most 64 characters of
/// `[a-z0-9_.-]`, `error` text at most 1 KiB (§6.2).
fn settle_item(token: Token, op: &SettleOp) -> Result<SettleItem, QueueFailure> {
    let invalid = |m: &str| fail(FailureClass::Invalid, "invalid_settle", m);
    if op.code.as_deref().is_some_and(|c| !valid_code(c)) {
        return Err(invalid("code is at most 64 characters of [a-z0-9_.-]"));
    }
    if op.error.as_ref().is_some_and(|e| e.len() > MAX_ERROR_TEXT) {
        return Err(invalid("error text is at most 1 KiB"));
    }
    if op.delay_ms.is_some_and(|d| d < 0) {
        return Err(invalid("delayMs must not be negative"));
    }
    let kind = match op.op {
        SettleVerb::Ack => SettleKind::Ack,
        SettleVerb::Retry => SettleKind::Retry {
            delay_ms: op.delay_ms,
        },
        SettleVerb::Extend => {
            let Some(lease_ms) = op.lease_ms else {
                return Err(invalid("extend carries leaseMs"));
            };
            SettleKind::Extend {
                lease_ms: lease_ms.clamp(MIN_LEASE_MS, MAX_LEASE_MS),
            }
        }
        SettleVerb::Fail => SettleKind::Fail,
        SettleVerb::Discard => SettleKind::Discard,
        SettleVerb::Release => SettleKind::Release,
    };
    Ok(SettleItem {
        token,
        kind,
        code: op.code.clone(),
    })
}

fn valid_code(code: &str) -> bool {
    !code.is_empty()
        && code.len() <= 64
        && code.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
        })
}

#[cfg(test)]
mod nap_tests {
    use std::time::Duration;

    use super::nap;

    /// A parked claim that knows of nothing to come waits out its wait; one that
    /// knows the next due time wakes just past it; one due already goes on after
    /// a breath, never at once in a loop.
    #[test]
    fn a_parked_claim_naps_until_the_next_message_falls_due() {
        assert_eq!(nap(false, None), Duration::MAX);
        assert_eq!(nap(true, None), Duration::from_secs(5));
        let now = crate::shard::now_ms();
        let until = nap(false, Some(now + 60_000));
        let near = Duration::from_secs(55)..=Duration::from_millis(60_001);
        assert!(near.contains(&until), "{until:?}");
        for at in [now, now - 60_000, 0] {
            assert_eq!(nap(false, Some(at)), Duration::from_millis(20));
        }
        assert!(
            nap(true, Some(now + 400)) <= Duration::from_millis(405),
            "a limited claim still wakes on time for a soon due retry or scheduled message"
        );
        assert_eq!(nap(true, Some(now + 60_000)), Duration::from_secs(5));
    }
}
