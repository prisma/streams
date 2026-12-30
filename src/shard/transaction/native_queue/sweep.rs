//! The maintenance sweep (docs/QUEUES-DESIGN.md §6.8): keyless, bounded
//! steps that move a queue forward on time alone — expired leases back to
//! retry, retries past their cycle into failure, untaken scheduled messages
//! past retention into the gap, the lane's untaken messages past retention
//! into the gap (the frontier passing them, S3b-DESIGN §5.5), failed
//! messages past their failure expiry deleted, and dedup keys past their
//! window counted no more. It writes only when something moved.
use super::stage::{NativeStage, key_time};
use super::*;
use crate::native_queue::SWEEP_STEP;
use crate::native_queue::delivery::{Cause, Delivery, DeliveryRow};
use crate::native_queue::frontier::{AtFrontier, at_frontier};
use crate::native_queue::rows::decode_scheduled;

impl CommitTransaction<'_> {
    pub(super) async fn nq_sweep(
        &mut self,
        local: &StreamOverlay,
        st: &mut NativeStage,
        prepared: &[(u64, bytes::Bytes)],
        t: i64,
    ) -> NqResult {
        let hash = local.handle.hash;
        let (retries_moved, retries_more) = self.nq_sweep_retries(&hash, st, t).await?;
        let steps = [
            self.nq_sweep_leases(&hash, st, t).await?,
            retries_moved,
            self.nq_sweep_untaken(&hash, st, t).await?,
            self.nq_sweep_lane(local, st, (prepared, t)).await?,
            self.nq_sweep_failures(&hash, st, t).await?,
        ];
        let moved: usize = steps.iter().sum();
        Self::nq_forget_dedup(st, t);
        // A step that filled its budget has more due now: look again in a
        // second rather than at the next deadline.
        let more_due = retries_more || steps.iter().any(|n| *n >= SWEEP_STEP);
        if moved > 0 {
            Self::nq_tick(st, t);
        }
        self.nq_refresh_floors(&hash, st).await?;
        let wake = self.nq_wake(&hash, st, t).await?;
        let due = st.state.lane_expire_at;
        Ok(NqOut::Swept {
            next_deadline: Self::nq_roster_target(st, t, Some(more_due)),
            wake,
            lane_sealed: due != 0 && due <= t && st.state.frontier < local.fields.absorbed,
            project: st.state.project_id.clone(),
            ended_ops: st.ended_ops,
        })
    }

    /// Heads of a time-ordered family due at `t`, with their values.
    async fn nq_due(
        &self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        fam: u8,
        t: i64,
    ) -> Result<Vec<(i64, u64, Vec<u8>)>, NqRefusal> {
        let prefix = keys::family(hash, fam).len();
        let rows = self
            .nq_index_scan(hash, st, fam, SWEEP_STEP)
            .await
            .map_err(NqRefusal::Internal)?;
        Ok(rows
            .into_iter()
            .filter_map(|(k, v)| {
                let (at, id) = keys::decode_time_key(prefix, &k)?;
                Some((at, id, v))
            })
            .take_while(|(at, ..)| *at <= t)
            .collect())
    }

    /// An expired lease is a failed attempt (`lease_expired`, §6.1). Its row
    /// holds the delivery whole: no other is read.
    async fn nq_sweep_leases(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        t: i64,
    ) -> Result<usize, NqRefusal> {
        let due = self.nq_due(hash, st, keys::LEASES, t).await?;
        for (at, id, raw) in &due {
            let mut lease = Delivery::decode_lease(*at, raw).map_err(NqRefusal::Internal)?;
            self.nq_unindex(hash, st, *id, &lease);
            let expired = Some("lease_expired".to_owned());
            lease.releases = 0;
            lease.code.clone_from(&expired);
            self.nq_retry_or_fail(hash, st, (*id, &mut lease), (expired, t));
        }
        Ok(due.len())
    }

    /// A retry still waiting at its cycle deadline fails (§6.3). The
    /// step runs only once the earliest cycle deadline has come, and then
    /// recomputes that floor from what it inspected: every due retry it
    /// read, and a lower bound for the rest (a retry's cycle deadline is
    /// never before its due time). When `SWEEP_STEP` due retries fill a page
    /// without reaching future entries, an in-memory cursor lets the next
    /// sweep continue past them instead of starving expired retries behind
    /// them (`Q-8A`).
    async fn nq_sweep_retries(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        t: i64,
    ) -> Result<(usize, bool), NqRefusal> {
        if st.state.floors.retry_cycle > t {
            st.retry_cursor = super::stage::RetryCursorUpdate::Clear;
            return Ok((0, false));
        }
        let cursor = self.engine.layout.take_retry_sweep_cursor(hash);
        if let Some(c) = cursor {
            self.engine.layout.set_retry_sweep_cursor(*hash, c);
        }
        let prefix = keys::family(hash, keys::RETRIES).len();
        let rows = match cursor {
            Some(c) => {
                let mut start = keys::by_time(hash, keys::RETRIES, c.after.0, c.after.1);
                start.push(0);
                let end = super::stage::family_range(hash, keys::RETRIES).1;
                self.nq_scan(st, (start, end), SWEEP_STEP)
                    .await
                    .map_err(NqRefusal::Internal)?
            }
            None => self
                .nq_index_scan(hash, st, keys::RETRIES, SWEEP_STEP)
                .await
                .map_err(NqRefusal::Internal)?,
        };
        let full = rows.len() == SWEEP_STEP;
        let mut floor = cursor.map_or(i64::MAX, |c| c.min_floor);
        let mut moved = 0;
        let mut last_due = None;
        let mut reached_future = false;
        for (at, off) in rows
            .iter()
            .filter_map(|(k, _)| keys::decode_time_key(prefix, k))
        {
            if at > t {
                floor = floor.min(at);
                reached_future = true;
                break;
            }
            last_due = Some((at, off));
            let Some(DeliveryRow::Unleased(mut row)) = self.nq_delivery(hash, st, off).await?
            else {
                continue;
            };
            if t >= row.cycle_deadline {
                self.nq_unindex(hash, st, off, &row);
                self.nq_fail(hash, st, (off, &mut row), (Cause::Retention, None, t));
                moved += 1;
            } else {
                floor = floor.min(row.cycle_deadline);
            }
        }
        if full
            && !reached_future
            && let Some(after) = last_due
        {
            st.retry_cursor =
                super::stage::RetryCursorUpdate::Set(crate::shard::layout::RetrySweepCursor {
                    after,
                    min_floor: floor,
                });
            return Ok((moved, true));
        }
        st.retry_cursor = super::stage::RetryCursorUpdate::Clear;
        st.state.floors.retry_cycle = floor;
        Ok((moved, false))
    }

    /// Untaken scheduled messages past retention: the cursor skips them
    /// into the gap and they end (§8.1). Retention is fixed per queue, so
    /// the scheduled order past the cursor is the expiry order.
    async fn nq_sweep_untaken(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        t: i64,
    ) -> Result<usize, NqRefusal> {
        let horizon = t - st.state.cfg.retention_ms;
        let prefix = keys::family(hash, keys::AVAIL).len();
        let rows = self
            .nq_index_scan(hash, st, keys::AVAIL, SWEEP_STEP)
            .await
            .map_err(NqRefusal::Internal)?;
        let mut moved = 0;
        for (k, v) in rows {
            let Some((at, off)) = keys::decode_time_key(prefix, &k) else {
                break;
            };
            if at > horizon {
                break;
            }
            st.state.cursor_at = at;
            st.state.cursor_off = off;
            st.state.cursor_started = true;
            let (facts, page) = decode_scheduled(at, &v).map_err(NqRefusal::Internal)?;
            st.state.gap_count += 1;
            st.state.counters.expired += 1;
            self.nq_end_scheduled(hash, st, (off, &facts, page.len()));
            moved += 1;
        }
        Ok(moved)
    }

    /// The lane's untaken messages past retention (§8.1): when the lane's
    /// expiry is due, the frontier walks on from where it stands, at most
    /// `SWEEP_STEP` pages, passing scheduled and cancelled offsets and
    /// expiring every untaken message whose own time says so, and stops at
    /// the first live one, whose expiry it records.
    async fn nq_sweep_lane(
        &mut self,
        local: &StreamOverlay,
        st: &mut NativeStage,
        lane: (&[(u64, bytes::Bytes)], i64),
    ) -> Result<usize, NqRefusal> {
        let (prepared, t) = lane;
        let (hash, next) = (&local.handle.hash, local.fields.next);
        let due = st.state.lane_expire_at;
        if due == 0 || due > t {
            return Ok(0);
        }
        let pages = self.nq_lane(local, st, prepared, SWEEP_STEP).await?;
        if pages.is_empty() {
            // Empty only when the frontier reached the end: below the sealed
            // boundary the pages are elsewhere, and the expiry stays due.
            if st.state.frontier >= next {
                st.state.lane_expire_at = 0;
                st.state_dirty = true;
            }
            return Ok(0);
        }
        let mut moved = 0;
        for page in &pages {
            if page.offset != st.state.frontier {
                // The frontier stands below the stream's sealed boundary:
                // its pages are not here, and a claim's prepared pages
                // carry the lane past them (S3b-DESIGN §6.2).
                return Ok(moved);
            }
            let step = at_frontier(page.marks, page.ts, st.state.cfg.retention_ms, t);
            if step == AtFrontier::Live {
                st.state.lane_expire_at = page.ts.saturating_add(st.state.cfg.retention_ms);
                st.state_dirty = true;
                return Ok(moved);
            }
            self.nq_frontier_step(hash, st, page, step);
            // The next page's time is this walk's next step to set, or
            // this page's (a lower bound) at the walk's end.
            Self::nq_advance(st, page, None, next);
            moved += 1;
        }
        Ok(moved)
    }

    /// Failed deliveries past their failure expiry are discarded (§7.1).
    async fn nq_sweep_failures(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        t: i64,
    ) -> Result<usize, NqRefusal> {
        let due = self.nq_due(hash, st, keys::FAIL_EXPIRY, t).await?;
        for (_, off, _) in &due {
            if let Some(DeliveryRow::Unleased(row)) = self.nq_delivery(hash, st, *off).await? {
                self.nq_unindex(hash, st, *off, &row);
                Self::nq_end_message(st, *off, &row, false);
                st.state.counters.discarded += 1;
            }
        }
        Ok(due.len())
    }

    /// The wake-up predicate (§9.2): claimable work remains and nobody
    /// claimed usefully for a backoff interval since the later of the last
    /// useful claim and the last notification. A notification followed by
    /// no useful claim doubles the backoff (1 s to 60 s).
    async fn nq_wake(
        &self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        t: i64,
    ) -> Result<Option<crate::native_queue::WakeRequest>, NqRefusal> {
        let Some(url) = st.state.wakeup_url.clone() else {
            return Ok(None);
        };
        if st.state.paused || st.state.leased >= u64::from(st.state.cfg.group.max_in_flight) {
            return Ok(None);
        }
        let s = &st.state;
        if t < s.last_useful_claim_at.max(s.last_notified_at) + s.notify_backoff_ms {
            return Ok(None);
        }
        let Some(oldest) = self.nq_oldest_due(hash, st, t).await? else {
            return Ok(None);
        };
        let unanswered = st.state.last_notified_at > st.state.last_useful_claim_at;
        st.state.notify_backoff_ms = if unanswered {
            (st.state.notify_backoff_ms.max(500) * 2).min(60_000)
        } else {
            1_000
        };
        st.state.last_notified_at = t;
        st.state_dirty = true;
        Ok(Some(crate::native_queue::WakeRequest {
            url,
            name: st.state.wakeup_name.clone(),
            version: st.state.wakeup_version,
            due: st.state.queued_messages,
            oldest_due_age_ms: t - oldest,
        }))
    }

    /// When the next notification may go, if a subscription exists.
    pub(super) fn nq_next_notify(st: &NativeStage) -> Option<i64> {
        let s = &st.state;
        (s.wakeup_url.is_some() && s.queued_messages > 0).then(|| {
            s.last_useful_claim_at.max(s.last_notified_at) + s.notify_backoff_ms.max(1_000)
        })
    }

    /// The due time of the oldest claimable entry, if any is due.
    async fn nq_oldest_due(
        &self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        t: i64,
    ) -> Result<Option<i64>, NqRefusal> {
        // The lane's oldest untaken message is no older than its expiry
        // bound says (S3b-DESIGN §5.5): an upper bound on its age.
        let lane = st.state.lane_expire_at;
        let mut oldest: Option<i64> = (lane != 0)
            .then(|| lane.saturating_sub(st.state.cfg.retention_ms))
            .filter(|at| *at <= t);
        for fam in [keys::AVAIL, keys::RETRIES] {
            let head = self
                .nq_index_scan(hash, st, fam, 1)
                .await
                .map_err(NqRefusal::Internal)?;
            if let Some(at) = head.first().and_then(|(k, _)| key_time(k))
                && at <= t
            {
                oldest = Some(oldest.map_or(at, |o| o.min(at)));
            }
        }
        Ok(oldest)
    }

    /// Raise every deadline family's floor to its first live entry, past
    /// what this sweep deleted, so the roster parks at the true next
    /// deadline (`CommitTransaction::nq_roster_target`).
    async fn nq_refresh_floors(
        &self,
        hash: &[u8; 16],
        st: &mut NativeStage,
    ) -> Result<(), NqRefusal> {
        for fam in [keys::LEASES, keys::FAIL_EXPIRY, keys::AVAIL] {
            self.nq_index_scan(hash, st, fam, 1)
                .await
                .map_err(NqRefusal::Internal)?;
        }
        Ok(())
    }
}
