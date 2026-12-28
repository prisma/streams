//! Settle (docs/QUEUES-DESIGN.md §6.2-§6.3): every operation but `extend`
//! ends the lease (the lease generation rises), so a replayed settle finds
//! a different generation and is `stale`. A settle after the deadline is
//! accepted while the sweep has not yet moved the lease, marked late; an
//! extend after the deadline is refused `expired`. A claim's own settles run
//! here too, before it leases.
use super::stage::NativeStage;
use super::*;
use crate::native_queue::delivery::{Cause, Delivery, DeliveryRow};
use crate::native_queue::{
    FREE_RELEASES, INTERNAL_UNLEASES, SettleItem, SettleKind, SettleOutcome, SettleResult, Token,
};

impl CommitTransaction<'_> {
    pub(super) async fn nq_settle(
        &mut self,
        hash: [u8; 16],
        st: &mut NativeStage,
        items: Vec<SettleItem>,
        t: i64,
    ) -> Result<Vec<SettleResult>, NqRefusal> {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(self.nq_settle_one(&hash, st, item, t).await?);
        }
        if !out.is_empty() {
            Self::nq_tick(st, t);
        }
        Ok(out)
    }

    /// The open lease `token` names. Its row is at the deadline the token
    /// carries, one read; only an extended lease's is elsewhere, where the row
    /// under the message's id says.
    async fn nq_lease_of(
        &self,
        hash: &[u8; 16],
        st: &NativeStage,
        token: Token,
    ) -> Result<Option<Delivery>, NqRefusal> {
        let ours = |lease: &Delivery| lease.lease_gen == token.lease_gen;
        let first = (token.offset, token.initial_deadline);
        if let Some(lease) = self.nq_leased(hash, st, first).await?.filter(ours) {
            return Ok(Some(lease));
        }
        let Some(DeliveryRow::Extended { deadline, .. }) =
            self.nq_delivery(hash, st, token.offset).await?
        else {
            return Ok(None);
        };
        let moved = self.nq_leased(hash, st, (token.offset, deadline)).await?;
        Ok(moved.filter(ours))
    }

    async fn nq_settle_one(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        item: SettleItem,
        t: i64,
    ) -> Result<SettleResult, NqRefusal> {
        let answer = |outcome, accepted_late| {
            Ok(SettleResult {
                outcome,
                accepted_late,
            })
        };
        let id = item.token.offset;
        let Some(mut lease) = self.nq_lease_of(hash, st, item.token).await? else {
            st.state.counters.stale += 1;
            return answer(SettleOutcome::Stale, false);
        };
        let late = t > lease.lease_deadline;
        if let SettleKind::Extend { lease_ms } = item.kind {
            if late {
                return answer(SettleOutcome::Expired, false);
            }
            let hard = lease.facts().hard_expires_at(&st.state.cfg);
            self.nq_extend(hash, st, (id, &mut lease), (t + lease_ms).min(hard));
            return answer(SettleOutcome::Ok, false);
        }
        self.nq_unindex(hash, st, id, &lease);
        self.nq_end_lease(hash, st, (id, &mut lease), (item, t));
        answer(SettleOutcome::Ok, late)
    }

    /// Apply a lease-ending settle to a delivery already out of `L`.
    fn nq_end_lease(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        target: (u64, &mut Delivery),
        settle: (SettleItem, i64),
    ) {
        let (offset, row) = target;
        let (item, t) = settle;
        match item.kind {
            SettleKind::Ack | SettleKind::Discard => {
                if item.kind == SettleKind::Ack {
                    st.state.counters.acked += 1;
                } else {
                    st.state.counters.discarded += 1;
                }
                Self::nq_end_message(st, offset, row, true);
            }
            SettleKind::Fail => {
                self.nq_fail(hash, st, (offset, row), (Cause::Explicit, item.code, t));
            }
            SettleKind::Release if row.releases < FREE_RELEASES => {
                row.attempts = row.attempts.saturating_sub(1);
                row.releases += 1;
                let due = (t + 1_000).min(row.cycle_deadline);
                self.nq_retry_at(hash, st, (offset, row), due);
            }
            SettleKind::Retry {
                delay_ms: Some(delay),
            } => {
                row.releases = 0;
                st.state.counters.retried += 1;
                if row.attempts >= st.state.cfg.group.max_attempts {
                    self.nq_fail(hash, st, (offset, row), (Cause::Exhausted, item.code, t));
                } else if t + delay > row.cycle_deadline {
                    self.nq_fail(hash, st, (offset, row), (Cause::Retention, item.code, t));
                } else {
                    self.nq_retry_at(hash, st, (offset, row), t + delay);
                }
            }
            SettleKind::Unlease => self.nq_unlease(hash, st, (offset, row), t),
            SettleKind::Unreadable => {
                st.state.counters.unreadable += 1;
                let code = Some("unreadable".to_owned());
                self.nq_fail(hash, st, (offset, row), (Cause::Unreadable, code, t));
            }
            SettleKind::Retry { delay_ms: None } | SettleKind::Release => {
                row.releases = 0;
                st.state.counters.retried += 1;
                self.nq_retry_or_fail(hash, st, (offset, row), (item.code, t));
            }
            SettleKind::Extend { .. } => unreachable!("extend keeps the lease"),
        }
    }

    /// The server gives a lease back after a transient failure of its own
    /// (S3b-DESIGN §6.5): due again at once with its attempt back and its
    /// releases untouched; the `INTERNAL_UNLEASES`th time it fails as
    /// unreadable instead, so no message holds the queue's claims.
    fn nq_unlease(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        target: (u64, &mut Delivery),
        t: i64,
    ) {
        let (offset, row) = target;
        st.state.counters.internal_unleases += 1;
        row.internal_unleases = row.internal_unleases.saturating_add(1);
        if row.internal_unleases >= INTERNAL_UNLEASES {
            st.state.counters.unreadable += 1;
            let code = Some("internal_unlease_limit".to_owned());
            self.nq_fail(hash, st, (offset, row), (Cause::Unreadable, code, t));
            return;
        }
        row.attempts = row.attempts.saturating_sub(1);
        self.nq_retry_at(hash, st, (offset, row), t);
    }

    /// Policy retry, or failure when the attempts or the cycle are spent.
    pub(super) fn nq_retry_or_fail(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        target: (u64, &mut Delivery),
        failure: (Option<String>, i64),
    ) {
        let (offset, row) = target;
        let (code, t) = failure;
        match Self::nq_policy_retry(st, row, t) {
            Some(due) => self.nq_retry_at(hash, st, (offset, row), due),
            None => {
                let cause = if t >= row.cycle_deadline {
                    Cause::Retention
                } else {
                    Cause::Exhausted
                };
                self.nq_fail(hash, st, (offset, row), (cause, code, t));
            }
        }
    }
}
