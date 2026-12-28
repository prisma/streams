//! Delivery transitions shared by claim, settle and the sweep (§6-§8): each
//! takes a delivery out of the rows its state owns and puts it into the next
//! one's, with the queue's counts in step, in the batch of its operation. A
//! lease is its one row in `'l'`, a retrying or failed delivery its row in
//! `'d'` and its index entries, and an ended one has none (layout 11).
use super::stage::NativeStage;
use super::*;
use crate::native_queue::delivery::{Cause, DState, Delivery, DeliveryRow, encode_extended};
use crate::native_queue::queue_ops_for_bytes;
use crate::native_queue::rows::{MessageFacts, decode_scheduled};

/// A scheduled message as its entry holds it: its facts, and its page when the
/// stream does not hold it (else empty).
pub(super) type Scheduled = (MessageFacts, bytes::Bytes);

impl CommitTransaction<'_> {
    /// What the message `id`'s `'d'` row says, if it has one.
    pub(super) async fn nq_delivery(
        &self,
        hash: &[u8; 16],
        st: &NativeStage,
        id: u64,
    ) -> Result<Option<DeliveryRow>, NqRefusal> {
        let raw = self
            .nq_get(st, &keys::by_offset(hash, keys::DELIVERY, id))
            .await
            .map_err(NqRefusal::Internal)?;
        raw.map(|raw| DeliveryRow::decode(&raw).map_err(NqRefusal::Internal))
            .transpose()
    }

    /// The lease of the message `id` that ends at `deadline`, if it is open.
    pub(super) async fn nq_leased(
        &self,
        hash: &[u8; 16],
        st: &NativeStage,
        lease: (u64, i64),
    ) -> Result<Option<Delivery>, NqRefusal> {
        let (id, deadline) = lease;
        let raw = self
            .nq_get(st, &keys::by_time(hash, keys::LEASES, deadline, id))
            .await
            .map_err(NqRefusal::Internal)?;
        raw.map(|raw| Delivery::decode_lease(deadline, &raw).map_err(NqRefusal::Internal))
            .transpose()
    }

    /// The untaken scheduled message `id`, found through its `SCHEDULED_AT`
    /// row.
    pub(super) async fn nq_scheduled(
        &self,
        hash: &[u8; 16],
        st: &NativeStage,
        id: u64,
    ) -> Result<Option<Scheduled>, NqRefusal> {
        let at = self
            .nq_get(st, &keys::by_offset(hash, keys::SCHEDULED_AT, id))
            .await
            .map_err(NqRefusal::Internal)?;
        let Some(at) = at else { return Ok(None) };
        let at = i64::from_le_bytes(
            at.as_slice()
                .try_into()
                .map_err(|_| NqRefusal::Internal("queue scheduled offset row".into()))?,
        );
        let entry = self
            .nq_get(st, &keys::by_time(hash, keys::AVAIL, at, id))
            .await
            .map_err(NqRefusal::Internal)?
            .ok_or_else(|| NqRefusal::Internal(format!("scheduled entry {id} missing")))?;
        let (facts, page) = decode_scheduled(at, &entry).map_err(NqRefusal::Internal)?;
        Ok(Some((facts, bytes::Bytes::copy_from_slice(page))))
    }

    /// Delete the rows the delivery's state owns, and take it off that state's
    /// count: what follows, a lease, a retry, a failure or the end, starts
    /// from a delivery no row holds.
    pub(super) fn nq_unindex(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        id: u64,
        d: &Delivery,
    ) {
        let by_id = keys::by_offset(hash, keys::DELIVERY, id);
        match d.state {
            DState::Leased { extended } => {
                self.nq_delete(st, keys::by_time(hash, keys::LEASES, d.lease_deadline, id));
                if extended {
                    self.nq_delete(st, by_id);
                }
                st.state.leased = st.state.leased.saturating_sub(1);
            }
            DState::Retrying { due_at } => {
                self.nq_delete(st, keys::by_time(hash, keys::RETRIES, due_at, id));
                self.nq_delete(st, by_id);
                st.state.retrying = st.state.retrying.saturating_sub(1);
            }
            DState::Failed {
                failed_at,
                expires_at,
                ..
            } => {
                self.nq_delete(st, keys::by_time(hash, keys::FAILED, failed_at, id));
                self.nq_delete(st, keys::by_time(hash, keys::FAIL_EXPIRY, expires_at, id));
                self.nq_delete(st, by_id);
                st.state.failed = st.state.failed.saturating_sub(1);
            }
        }
    }

    /// Lease the delivery `d` until `until` (never past the message's hard
    /// lifetime; the caller clamps): attempts and the lease generation rise.
    pub(super) fn nq_lease(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        target: (u64, &mut Delivery),
        until: i64,
    ) {
        let (id, d) = target;
        d.attempts += 1;
        d.lease_gen = d.lease_gen.wrapping_add(1);
        d.code = None;
        d.lease_deadline = until;
        d.state = DState::Leased { extended: false };
        self.nq_put(st, keys::by_time(hash, keys::LEASES, until, id), d.encode());
        st.state.leased += 1;
        st.state.counters.delivered += 1;
    }

    /// Move an open lease to end at `until`: the client's token still names
    /// its first deadline, so a row under its id says the new one.
    pub(super) fn nq_extend(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        target: (u64, &mut Delivery),
        until: i64,
    ) {
        let (id, d) = target;
        self.nq_delete(st, keys::by_time(hash, keys::LEASES, d.lease_deadline, id));
        d.lease_deadline = until;
        d.state = DState::Leased { extended: true };
        self.nq_put(st, keys::by_time(hash, keys::LEASES, until, id), d.encode());
        self.nq_put(
            st,
            keys::by_offset(hash, keys::DELIVERY, id),
            encode_extended(d.lease_gen, until),
        );
    }

    /// Schedule the delivery again at `due` (already clamped by the caller).
    pub(super) fn nq_retry_at(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        target: (u64, &mut Delivery),
        due: i64,
    ) {
        let (id, d) = target;
        d.lease_gen = d.lease_gen.wrapping_add(1);
        d.state = DState::Retrying { due_at: due };
        st.state.floors.retry_cycle = st.state.floors.retry_cycle.min(d.cycle_deadline);
        st.became_due = st.became_due.saturating_add(u32::from(due <= st.now));
        st.state_dirty = true;
        self.nq_put(st, keys::by_time(hash, keys::RETRIES, due, id), Vec::new());
        self.nq_put(st, keys::by_offset(hash, keys::DELIVERY, id), d.encode());
        st.state.retrying += 1;
    }

    /// Move the delivery to failed (§7.1): keyless, in place, out of the
    /// admission budget, kept until its failure expiry.
    pub(super) fn nq_fail(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        target: (u64, &mut Delivery),
        failure: (Cause, Option<String>, i64),
    ) {
        let (id, d) = target;
        let (cause, code, t) = failure;
        let hard = d.facts().hard_expires_at(&st.state.cfg);
        let expires_at = (t + st.state.cfg.failure_retention_ms).min(hard);
        d.lease_gen = d.lease_gen.wrapping_add(1);
        d.code = code;
        d.state = DState::Failed {
            failed_at: t,
            expires_at,
            cause,
        };
        self.nq_put(st, keys::by_time(hash, keys::FAILED, t, id), Vec::new());
        self.nq_put(
            st,
            keys::by_time(hash, keys::FAIL_EXPIRY, expires_at, id),
            Vec::new(),
        );
        self.nq_put(st, keys::by_offset(hash, keys::DELIVERY, id), d.encode());
        st.state.failed += 1;
        st.state.counters.failed += 1;
        st.state.queued_messages = st.state.queued_messages.saturating_sub(1);
        st.state.queued_bytes = st.state.queued_bytes.saturating_sub(u64::from(d.bytes));
    }

    /// End a message someone took, its rows deleted already
    /// ([`Self::nq_unindex`]). `undone` says whether it still counted in the
    /// admission budget. A page of the stream stays there until its chunk is
    /// retired (S3b-DESIGN §7.3).
    pub(super) fn nq_end_message(st: &mut NativeStage, id: u64, d: &Delivery, undone: bool) {
        st.hints.add(id, id + 1);
        if d.scheduled {
            Self::nq_uncount_scheduled(st, d.page.len());
        }
        if undone {
            st.state.queued_messages = st.state.queued_messages.saturating_sub(1);
            st.state.queued_bytes = st.state.queued_bytes.saturating_sub(u64::from(d.bytes));
        }
        st.ended_ops += queue_ops_for_bytes(u64::from(d.bytes));
    }

    /// End a scheduled message nobody took (expired, or cancelled).
    pub(super) fn nq_end_scheduled(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        message: (u64, &MessageFacts, usize),
    ) {
        let (id, facts, inline) = message;
        st.hints.add(id, id + 1);
        self.nq_unschedule(hash, st, (facts.available_at, id));
        Self::nq_uncount_scheduled(st, inline);
        st.state.queued_messages = st.state.queued_messages.saturating_sub(1);
        st.state.queued_bytes = st.state.queued_bytes.saturating_sub(u64::from(facts.bytes));
        st.ended_ops += queue_ops_for_bytes(u64::from(facts.bytes));
    }

    /// Delete a scheduled message's entry and the row that finds it: someone
    /// took the message, or nobody will.
    pub(super) fn nq_unschedule(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        entry: (i64, u64),
    ) {
        let (available_at, id) = entry;
        self.nq_delete(st, keys::by_time(hash, keys::AVAIL, available_at, id));
        self.nq_delete(st, keys::by_offset(hash, keys::SCHEDULED_AT, id));
    }

    /// A message sent for later has ended, and the `inline` bytes of its page
    /// that the queue's rows carried with it.
    fn nq_uncount_scheduled(st: &mut NativeStage, inline: usize) {
        let inline = u64::try_from(inline).unwrap_or(0);
        st.state.scheduled = st.state.scheduled.saturating_sub(1);
        st.state.inline_bytes = st.state.inline_bytes.saturating_sub(inline);
    }

    /// The next retry time for a delivery that failed an attempt: the
    /// policy's backoff clamped to the cycle deadline, or `None` when the
    /// attempts are spent (§6.3).
    pub(super) fn nq_policy_retry(st: &mut NativeStage, d: &Delivery, t: i64) -> Option<i64> {
        if d.attempts >= st.state.cfg.group.max_attempts || t >= d.cycle_deadline {
            return None;
        }
        let jitter = st.state.next_jitter();
        let delay =
            crate::native_queue::backoff_ms(&st.state.cfg.group.backoff, d.attempts, jitter);
        Some((t + delay).min(d.cycle_deadline))
    }
}
