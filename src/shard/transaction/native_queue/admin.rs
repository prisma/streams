//! Queue lifecycle and operator actions (docs/QUEUES-DESIGN.md §6.6-§6.7,
//! §7.3, §8.2 "Queue delete"). What an operator only reads is not the
//! committer's (`native_queue_submit::reads`).
use super::stage::{NativeStage, family_range};
use super::*;
use crate::native_queue::rows::{DState, StateRow};
use crate::native_queue::{GroupConfig, QueueConfig};
use crate::tenant::ProjectId;

/// Every row family a queue owns, deleted family by family (§8.2), its
/// state row last. Its pages are its stream's, not rows of these families.
const FAMILIES: [u8; 11] = [
    keys::SCHEDULED_AT,
    keys::AVAIL,
    keys::DELIVERY,
    keys::LEASES,
    keys::RETRIES,
    keys::FAILED,
    keys::FAIL_EXPIRY,
    keys::RANGE,
    keys::DEDUP,
    keys::DEDUP_EXPIRY,
    keys::STATE,
];

impl CommitTransaction<'_> {
    pub(super) fn nq_create(
        &mut self,
        local: &mut StreamOverlay,
        hash: [u8; 16],
        st: &mut NativeStage,
        create: (QueueConfig, ProjectId),
    ) -> NqResult {
        let (cfg, project) = create;
        cfg.validate().map_err(NqRefusal::InvalidConfig)?;
        if st.exists {
            if st.state.deleting {
                return Err(NqRefusal::Deleting);
            }
            return if st.state.cfg.fixed_fields_match(&cfg) {
                Ok(NqOut::Config {
                    cfg: st.state.cfg.clone(),
                    created: false,
                })
            } else {
                Err(NqRefusal::ConfigConflict)
            };
        }
        st.state = StateRow {
            cfg: cfg.clone(),
            jitter: keys::jitter_seed(&hash),
            frontier: local.fields.next,
            project_id: Some(project),
            ..StateRow::default()
        };
        st.container = st.state.container();
        st.exists = true;
        Self::nq_tick(st, now_ms());
        Ok(NqOut::Config { cfg, created: true })
    }

    pub(super) fn nq_update(
        &mut self,
        st: &mut NativeStage,
        group: GroupConfig,
        max_queued_bytes: Option<u64>,
        max_queued_messages: Option<u64>,
    ) -> NqResult {
        let mut cfg = st.state.cfg.clone();
        cfg.group = group;
        cfg.max_queued_bytes = max_queued_bytes;
        cfg.max_queued_messages = max_queued_messages;
        cfg.validate().map_err(NqRefusal::InvalidConfig)?;
        st.state.cfg = cfg.clone();
        st.state_dirty = true;
        Ok(NqOut::Config {
            cfg,
            created: false,
        })
    }

    pub(super) fn nq_begin_delete(st: &mut NativeStage, t: i64) -> NqOut {
        st.state.deleting = true;
        Self::nq_tick(st, t);
        NqOut::Deleting
    }

    /// One bounded step of a queue delete: every family, the state row
    /// last, then the stream's unsealed pages at once (its pending row).
    /// `remaining` is false once nothing is left.
    pub(super) async fn nq_delete_step(
        &mut self,
        local: &mut StreamOverlay,
        hash: [u8; 16],
        st: &mut NativeStage,
        max_rows: usize,
    ) -> NqResult {
        let mut budget = max_rows.max(1);
        for fam in FAMILIES {
            let rows = self
                .nq_scan(st, family_range(&hash, fam), budget)
                .await
                .map_err(NqRefusal::Internal)?;
            let n = rows.len();
            for (k, _) in rows {
                self.nq_delete(st, k);
            }
            budget -= n;
            if budget == 0 {
                return Ok(NqOut::DeleteStepped { remaining: true });
            }
        }
        st.exists = false;
        st.state_dirty = false;
        // The stream's unsealed pages go with its pending row, retired from
        // the shard's unsealed ledger.
        let unsealed = local.fields.unabsorbed_bytes;
        self.batch.delete(crate::spill::pending::pending_key(&hash));
        local.frames.retired_bytes += unsealed;
        local.fields.unabsorbed_bytes = 0;
        local.fields.absorbed = local.fields.next;
        if let Some(at) = st.state.roster_at {
            self.batch.delete(keys::roster(at, &hash));
        }
        Ok(NqOut::DeleteStepped { remaining: false })
    }

    /// Cancel queue-wide (§6.7; S3b-DESIGN §5.6): a held message ends, its
    /// holder seeing `stale`; an unresolved scheduled one ends; an untaken
    /// immediate one is marked for the frontier, which passes it and takes
    /// its bytes off the queued gauge then (a cancel reads no page).
    pub(super) async fn nq_cancel(
        &mut self,
        hash: [u8; 16],
        st: &mut NativeStage,
        offsets: Vec<u64>,
        clock: (i64, u64),
    ) -> NqResult {
        let (t, next) = clock;
        let mut n = 0u64;
        for off in offsets {
            if self.nq_cancel_one(&hash, st, off, (t, next)).await? {
                st.state.counters.cancelled += 1;
                n += 1;
            }
        }
        Self::nq_tick(st, t);
        Ok(NqOut::Ended {
            messages: n,
            ended_ops: st.ended_ops,
        })
    }

    async fn nq_cancel_one(
        &mut self,
        hash: &[u8; 16],
        st: &mut NativeStage,
        off: u64,
        clock: (i64, u64),
    ) -> Result<bool, NqRefusal> {
        let (t, next) = clock;
        if let Some(row) = self.nq_delivery(hash, st, off).await? {
            self.nq_unindex(hash, st, off, &row);
            let undone = row.state != DState::Failed;
            self.nq_end_message(hash, st, (off, &row), (undone, t))
                .await?;
            return Ok(true);
        }
        if let Some(sched) = self.nq_scheduled(hash, st, off).await? {
            self.nq_end_scheduled(hash, st, (off, &sched.facts, sched.inline), t)
                .await?;
            return Ok(true);
        }
        if off < st.state.frontier || off >= next {
            return Ok(false);
        }
        let mut range = self.nq_range(hash, st, off).await?;
        if range.skip.contains(off) || range.cancel.contains(off) {
            return Ok(false);
        }
        range.cancel.set(off);
        Self::nq_set_range(st, off, range);
        st.state.queued_messages = st.state.queued_messages.saturating_sub(1);
        Ok(true)
    }

    /// Redrive failed deliveries into a new cycle (§7.3), each reserving
    /// its place in the admission budget first (§6.6).
    pub(super) async fn nq_redrive(
        &mut self,
        hash: [u8; 16],
        st: &mut NativeStage,
        args: (Vec<u64>, bool, usize),
        t: i64,
    ) -> NqResult {
        let (offsets, all, limit) = args;
        let offsets = if all {
            self.nq_failed_offsets(&hash, st, limit.max(1)).await?
        } else {
            offsets
        };
        let (mut redriven, mut capacity) = (0u64, false);
        for off in offsets {
            let Some(mut row) = self.nq_delivery(&hash, st, off).await? else {
                continue;
            };
            if row.state != DState::Failed {
                continue;
            }
            let cfg = st.state.cfg.clone();
            if st.state.queued_messages + 1 > cfg.max_queued_messages.unwrap_or(u64::MAX)
                || st.state.queued_bytes + u64::from(row.bytes)
                    > cfg.max_queued_bytes.unwrap_or(u64::MAX)
            {
                capacity = true;
                break;
            }
            self.nq_unindex(&hash, st, off, &row);
            row.cycle += 1;
            row.cycle_deadline = row.facts().hard_expires_at(&cfg);
            row.attempts = 0;
            row.releases = 0;
            row.cause = None;
            row.code = None;
            row.failure_expires_at = 0;
            self.nq_retry_at(&hash, st, (off, &mut row), t);
            st.state.queued_messages += 1;
            st.state.queued_bytes += u64::from(row.bytes);
            st.state.counters.redriven += 1;
            redriven += 1;
        }
        Self::nq_tick(st, t);
        Ok(NqOut::Redriven {
            redriven,
            remaining: st.state.failed,
            capacity,
        })
    }

    pub(super) async fn nq_discard(
        &mut self,
        hash: [u8; 16],
        st: &mut NativeStage,
        offsets: Vec<u64>,
        t: i64,
    ) -> NqResult {
        let mut n = 0u64;
        for off in offsets {
            let Some(row) = self.nq_delivery(&hash, st, off).await? else {
                continue;
            };
            if row.state != DState::Failed {
                continue;
            }
            self.nq_unindex(&hash, st, off, &row);
            self.nq_end_message(&hash, st, (off, &row), (false, t))
                .await?;
            st.state.counters.discarded += 1;
            n += 1;
        }
        Self::nq_tick(st, t);
        Ok(NqOut::Ended {
            messages: n,
            ended_ops: st.ended_ops,
        })
    }

    /// The `limit` oldest failed deliveries.
    async fn nq_failed_offsets(
        &self,
        hash: &[u8; 16],
        st: &NativeStage,
        limit: usize,
    ) -> Result<Vec<u64>, NqRefusal> {
        let prefix = keys::family(hash, keys::FAILED).len();
        let rows = self
            .nq_scan(st, family_range(hash, keys::FAILED), limit)
            .await
            .map_err(NqRefusal::Internal)?;
        Ok(rows
            .iter()
            .filter_map(|(k, _)| keys::decode_time_key(prefix, k).map(|x| x.1))
            .collect())
    }
}
