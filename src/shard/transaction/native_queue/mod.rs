//! The committer side of native queues (docs/QUEUES-DESIGN.md §5-§8): every
//! queue operation reads the queue's rows through the group's stage and
//! writes them into the group's single batch, so it is durable on the
//! group's watermark and its reply is released only then (G1).
use super::*;
use crate::native_queue::{NqOp, NqOut, NqRefusal, NqResult, keys};

mod admin;
mod claim;
mod deliveries;
mod gauges;
mod hints;
mod lane;
mod send;
mod settle;
pub(super) mod stage;
mod sweep;
mod wakes;
pub(super) mod warm;

use stage::NativeStage;

pub(super) type NativeReply = oneshot::Sender<NqResult>;

/// Who sets the roster: a sweep, with the deadline it computed, or any
/// other operation, which only brings it forward or takes it off.
#[derive(Clone, Copy)]
enum RosterBy {
    Op,
    Sweep(Option<i64>),
}

/// Answer for a standalone `NqOp::Settle` on a deleting or closed queue
/// (docs/QUEUES-DESIGN.md §8.2): every open lease is fenced as `stale`
/// without mutating rows or billing ended ops.
fn fenced_settle(count: usize) -> NqOut {
    NqOut::Settled {
        results: vec![
            crate::native_queue::SettleResult {
                outcome: crate::native_queue::SettleOutcome::Stale,
                accepted_late: false,
            };
            count
        ],
        ended_ops: 0,
    }
}

impl CommitTransaction<'_> {
    pub(super) async fn native_queue(
        &mut self,
        local: &mut StreamOverlay,
        hash: [u8; 16],
        op: NqOp,
        resp: NativeReply,
    ) {
        local.handle.native_queue.store(true, Ordering::Relaxed);
        if let Err(refusal) = self.nq_load_gauges(local).await {
            self.effects.native_acks.push((resp, Err(refusal)));
            return;
        }
        if let Err(e) = self.seed_trim_seq().await {
            let refusal = crate::native_queue::NqRefusal::Internal(e);
            self.effects.native_acks.push((resp, Err(refusal)));
            return;
        }
        let mut st = match local.queue.native.take() {
            Some(st) => st,
            None => match self.nq_load(&hash).await {
                Ok(st) => st,
                Err(refusal) => {
                    self.effects.native_acks.push((resp, Err(refusal)));
                    return;
                }
            },
        };
        let t = now_ms().max(st.state.clock);
        st.now = t;
        if st.found.is_none() {
            st.found = Some(self.nq_claimable(local, &st));
        }
        let out = self.nq_dispatch(local, hash, &mut st, op).await;
        // The stream's tail says it is a queue's from its first page on; a
        // queue that never held one has no tail row (layout 11).
        local.fields.is_queue = local.fields.next != 0;
        if st.exists {
            let by = match &out {
                Ok(NqOut::Swept { next_deadline, .. }) => RosterBy::Sweep(*next_deadline),
                _ => RosterBy::Op,
            };
            self.nq_roster(&hash, &mut st, by, t);
        }
        self.nq_flush_state(&hash, &mut st);
        self.nq_flush_hints(&hash, &mut st, local.fields.absorbed);
        let left = self.nq_claimable(local, &st);
        st.wake = st.found.unwrap_or(left).wakes(left, st.became_due);
        local.queue.native = Some(st);
        self.effects.native_acks.push((resp, out));
    }

    async fn nq_dispatch(
        &mut self,
        local: &mut StreamOverlay,
        hash: [u8; 16],
        st: &mut NativeStage,
        op: NqOp,
    ) -> NqResult {
        if let NqOp::Create { cfg, project } = op {
            return self.nq_create(local, hash, st, (cfg, project));
        }
        if !st.exists {
            match op {
                NqOp::DeleteStep {
                    seal_stream: true, ..
                } => {
                    local.fields.closed = true;
                    return Ok(NqOut::DeleteStepped { remaining: false });
                }
                NqOp::BeginDelete => {
                    local.fields.closed = true;
                    return Ok(NqOut::Deleting);
                }
                _ => {}
            }
            if !local.fields.closed {
                return Err(NqRefusal::NotFound);
            }
            return match op {
                NqOp::Settle { items } => Ok(fenced_settle(items.len())),
                _ => Err(NqRefusal::Deleting),
            };
        }
        let t = now_ms().max(st.state.clock);
        st.now = t;
        st.ended_ops = 0;
        if st.state.deleting {
            match op {
                NqOp::DeleteStep { .. } | NqOp::BeginDelete => {}
                NqOp::Settle { items } => return Ok(fenced_settle(items.len())),
                _ => return Err(NqRefusal::Deleting),
            }
        }
        // Forgetting expired dedup keys precedes send refusal checks and
        // flushes `'N'` gauges immediately so `nq_limited` sees the freed
        // bytes and refused sends still persist the updated count (`Q-8B`).
        if matches!(op, NqOp::Send { .. }) {
            Self::nq_forget_dedup(st, t);
            self.nq_flush_gauges(st);
        }
        let checkpoint = st.checkpoint();
        let out = self.nq_dispatch_live(local, hash, st, op).await;
        if out.is_ok() {
            self.nq_commit_op_writes(hash, st);
        } else {
            st.restore(checkpoint);
        }
        out
    }

    async fn nq_dispatch_live(
        &mut self,
        local: &mut StreamOverlay,
        hash: [u8; 16],
        st: &mut NativeStage,
        op: NqOp,
    ) -> NqResult {
        let t = st.now;
        match op {
            NqOp::Create { .. } => unreachable!("handled above"),
            NqOp::Update { patch } => self.nq_update(st, &patch),
            NqOp::BeginDelete => Ok(Self::nq_begin_delete(st, t)),
            NqOp::DeleteStep {
                max_rows,
                seal_stream,
            } => {
                self.nq_delete_step(local, hash, st, (max_rows, seal_stream))
                    .await
            }
            NqOp::Send {
                messages,
                subkey,
                key_version,
            } => {
                self.nq_send(local, hash, st, (messages, subkey, key_version, t))
                    .await
            }
            NqOp::Claim {
                settle,
                max,
                max_bytes,
                lease_ms,
                prepared,
            } => {
                // First, so the claim leases into the room they make.
                let done = self.nq_settle(hash, st, settle, t).await?;
                let mut out = self
                    .nq_claim(local, st, (max, max_bytes, lease_ms, prepared), t)
                    .await;
                if let Ok(NqOut::Claimed {
                    settled, ended_ops, ..
                }) = &mut out
                {
                    *settled = done;
                    *ended_ops = st.ended_ops;
                }
                out
            }
            NqOp::Settle { items } => {
                let results = self.nq_settle(hash, st, items, t).await?;
                let ended_ops = st.ended_ops;
                Ok(NqOut::Settled { results, ended_ops })
            }
            NqOp::Pause { paused } => {
                st.state.paused = paused;
                st.state_dirty = true;
                Ok(NqOut::Paused(paused))
            }
            NqOp::Cancel { offsets } => {
                self.nq_cancel(hash, st, offsets, (t, local.fields.next))
                    .await
            }
            NqOp::Redrive {
                offsets,
                all,
                limit,
            } => self.nq_redrive(hash, st, (offsets, all, limit), t).await,
            NqOp::Discard { offsets } => self.nq_discard(hash, st, offsets, t).await,
            NqOp::Sweep { prepared } => self.nq_sweep(local, st, &prepared, t).await,
            NqOp::SetWakeup { url, name } => {
                st.state.wakeup_version = st.state.wakeup_version.wrapping_add(1);
                st.state.wakeup_url = url.clone();
                st.state.wakeup_name = name;
                st.state_dirty = true;
                Ok(NqOut::Wakeup {
                    url,
                    version: st.state.wakeup_version,
                })
            }
        }
    }

    /// Advance the queue clock to `t` (§5.5); called by every operation
    /// that changes queue state, never by one that only reads.
    pub(super) fn nq_tick(st: &mut NativeStage, t: i64) {
        st.state.clock = st.state.clock.max(t);
        st.state_dirty = true;
    }

    /// The queue's roster row (§6.8): present while it has work that time
    /// alone moves on, so the sweep finds it after a restart or move. Its
    /// key carries when the sweep should look next. A sweep sets it to the deadline it computed; any
    /// other operation only brings it forward (a new earlier deadline),
    /// takes the queue off when nothing is pending, or puts it on. The state
    /// row records the deadline (`roster_at`) in the same batch, so a move
    /// deletes the row at the old deadline without reading it.
    fn nq_roster(&mut self, hash: &[u8; 16], st: &mut NativeStage, by: RosterBy, t: i64) {
        let stored = st.state.roster_at;
        let desired = match by {
            RosterBy::Sweep(target) => target,
            RosterBy::Op => {
                Self::nq_roster_target(st, t, None).map(|new| stored.map_or(new, |at| at.min(new)))
            }
        };
        if desired == stored {
            return;
        }
        if let Some(at) = stored {
            self.batch.delete(keys::roster(at, hash));
        }
        if let Some(at) = desired {
            self.batch.put(keys::roster(at, hash), []);
        }
        st.state.roster_at = desired;
        st.state_dirty = true;
        self.extra_writes = true;
    }

    /// When the sweep should look next, from the state row alone (no
    /// scans): the earliest of the deadline floors (lease expiry, a retry's
    /// cycle deadline, failure expiry), when the queue's dedup keys stop
    /// counting, the first untaken
    /// message's retention end and the next wake-up, or an hour out when
    /// none applies (counts no floor accounts for); `None` when the queue
    /// has nothing pending. `sweep` is set when a sweep computes it: `Some(true)` when a
    /// step filled its budget (look again in a second), and a term already
    /// due that only a claim moves (due retries past the sweep's page, a
    /// wake-up with nothing claimable) waits a minute rather than a second.
    pub(super) fn nq_roster_target(st: &NativeStage, t: i64, sweep: Option<bool>) -> Option<i64> {
        let s = &st.state;
        let pending = s.queued_messages > 0
            || s.queued_bytes > 0
            || s.cleanup_markers > 0
            || s.leased > 0
            || s.retrying > 0
            || s.failed > 0
            || s.dedup.live() != 0
            || s.deleting;
        if !pending {
            return None;
        }
        if sweep == Some(true) {
            return Some(t + 1_000);
        }
        let f = &s.floors;
        let untaken = (f.avail != i64::MAX).then(|| {
            let from = if s.cursor_started {
                f.avail.max(s.cursor_at)
            } else {
                f.avail
            };
            from.saturating_add(s.cfg.retention_ms)
        });
        let lane = (s.lane_expire_at != 0).then_some(s.lane_expire_at);
        let parked = |at: i64| {
            if sweep.is_some() && at <= t {
                t + 60_000
            } else {
                at
            }
        };
        let terms = [
            Some(f.leases),
            Some(parked(f.retry_cycle)),
            Some(f.fail_expiry),
            s.dedup.clears_at(s.cfg.dedup_window_ms),
            untaken,
            lane,
            Self::nq_next_notify(st).map(parked),
        ];
        let next = terms
            .into_iter()
            .flatten()
            .filter(|at| *at != i64::MAX)
            .min();
        Some(next.unwrap_or(t + crate::native_queue::HOUR_MS))
    }
}
