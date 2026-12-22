//! One bounded scaler turn. Volatile hints rotate fairly; a transition's
//! persisted `pending` intent is the recovery authority once phase A commits.
use crate::application::topology::{self, TopologyService};
use crate::tasks::Cancellation;
use crate::tenant::TenantStreamRef;
use futures_util::stream::{self, StreamExt};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

const WORK_PER_PASS: usize = 16;
const MERGE_PROBE_CONCURRENCY: usize = 4;
const DECISION_DEADLINE: Duration = Duration::from_secs(45);
pub(super) const PASS_DEADLINE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(crate) enum Decision {
    Split(TenantStreamRef, String, u32, u64),
    Merge(TenantStreamRef, String),
}
impl Decision {
    fn key(&self) -> (TenantStreamRef, String) {
        match self {
            Self::Split(name, epoch, ..) | Self::Merge(name, epoch) => {
                (name.clone(), epoch.clone())
            }
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct PassReport {
    pub attempted: usize,
    pub completed: usize,
    pub deferred: usize,
    pub cancelled: bool,
}

pub(crate) struct Controller {
    topology: TopologyService,
    ops: Arc<crate::ops::OpsService>,
    cooldown_secs: i64,
    pending: VecDeque<Decision>,
    queued: HashSet<(TenantStreamRef, String)>,
    /// Bounded per-incarnation rotation cursor (`<= SKETCH_MAX`) so merge
    /// probing advances past lower pairs that did not merge.
    merge_cursor: HashMap<(TenantStreamRef, String), u64>,
}
impl Controller {
    pub(crate) fn new(
        topology: TopologyService,
        ops: Arc<crate::ops::OpsService>,
        cooldown_secs: i64,
    ) -> Self {
        Self {
            topology,
            ops,
            cooldown_secs,
            pending: VecDeque::new(),
            queued: HashSet::new(),
            merge_cursor: HashMap::new(),
        }
    }

    /// At most one pending hint per incarnation; an urgent `Split` supersedes
    /// an already-queued `Merge` for the same incarnation. Stale or refused
    /// hints can be recomputed by the next evaluation.
    pub(crate) fn enqueue(&mut self, work: Decision) {
        let key = work.key();
        if self.queued.contains(&key) {
            if matches!(work, Decision::Split(..))
                && let Some(slot) = self
                    .pending
                    .iter_mut()
                    .find(|d| matches!(d, Decision::Merge(..)) && d.key() == key)
            {
                *slot = work;
            }
            return;
        }
        if self.pending.len() < super::SKETCH_MAX {
            self.queued.insert(key);
            self.pending.push_back(work);
        }
    }

    pub(crate) async fn pass(
        &mut self,
        cancel: &Cancellation,
        deadline: tokio::time::Instant,
    ) -> PassReport {
        let mut report = PassReport::default();
        let count = self.pending.len().min(WORK_PER_PASS);
        for _ in 0..count {
            if cancel.is_cancelled() {
                report.cancelled = true;
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            let Some(work) = self.pending.pop_front() else {
                break;
            };
            report.attempted += 1;
            // After phase A, cancelling the operation leaves descriptor intent
            // and idempotent parent closure intact. No destructive work runs
            // before that intent. Unknown completion stays queued for retry.
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled() => None,
                result = tokio::time::timeout_at(
                    deadline.min(tokio::time::Instant::now() + DECISION_DEADLINE),
                    self.execute(&work),
                ) => Some(result),
            };
            let Some(result) = result else {
                self.pending.push_front(work);
                report.cancelled = true;
                break;
            };
            match result {
                Ok(Some(completed)) => {
                    self.queued.remove(&work.key());
                    report.completed += usize::from(completed);
                }
                Ok(None) | Err(_) => self.pending.push_back(work),
            }
        }
        report.deferred = self.pending.len();
        report
    }

    /// Some(false) means a confirmed stale/inapplicable hint; None is debt.
    async fn execute(&mut self, work: &Decision) -> Option<bool> {
        let (name, epoch) = work.key();
        let desc = match self.topology.registry.get(&name).await {
            Ok(Some(desc)) if desc.stream_epoch == epoch => desc,
            Ok(_) => {
                self.topology.scaler.clear_converging(&name, &epoch);
                return Some(false);
            }
            Err(_) => return None,
        };
        let has_pending = desc
            .segments
            .as_ref()
            .is_some_and(|map| map.pending.is_some());
        let completed = match work {
            _ if has_pending => topology::resume_fenced(&self.topology, &name, &epoch).await,
            Decision::Split(_, _, seg_id, split_at) => {
                let done = topology::execute_split_fenced(
                    &self.topology,
                    &name,
                    &epoch,
                    *seg_id,
                    *split_at,
                )
                .await;
                if done {
                    self.ops.emit(
                        crate::ops::OpsEvent::new(
                            "split_committed",
                            format!("split/{epoch}/{seg_id}"),
                        )
                        .stream(&name, &epoch)
                        .fields(serde_json::json!({"segId":seg_id,"splitAt":split_at,"containerId":name.project_id().as_str()})),
                    );
                }
                done
            }
            Decision::Merge(..) => self.merge(&desc).await?,
        };
        if completed {
            return Some(true);
        }
        self.topology.registry.invalidate(&name);
        match self.topology.registry.get(&name).await {
            Ok(Some(desc))
                if desc.stream_epoch == epoch
                    && desc
                        .segments
                        .as_ref()
                        .is_some_and(|map| map.pending.is_some()) =>
            {
                None
            }
            Ok(_) => Some(false),
            Err(_) => None,
        }
    }

    fn record_merge_cursor(&mut self, key: (TenantStreamRef, String), lo: u64) {
        if !self.merge_cursor.contains_key(&key) && self.merge_cursor.len() >= super::SKETCH_MAX {
            self.merge_cursor.clear();
        }
        self.merge_cursor.insert(key, lo);
    }

    async fn merge(&mut self, desc: &crate::registry::StreamDesc) -> Option<bool> {
        let Some(map) = &desc.segments else {
            self.topology
                .scaler
                .clear_converging(&desc.sref(), &desc.stream_epoch);
            return Some(false);
        };
        let mut live: Vec<_> = map
            .segments
            .iter()
            .filter(|segment| segment.is_live())
            .collect();
        if live.len() <= 1 {
            self.topology
                .scaler
                .clear_converging(&desc.sref(), &desc.stream_epoch);
            return Some(false);
        }
        live.sort_by_key(|segment| segment.lo);
        let adjacent_total = live
            .windows(2)
            .filter(|pair| pair[0].hi == pair[1].lo)
            .count();
        let min_age = self.cooldown_secs.saturating_mul(1000);
        let now = self.topology.scaler.clock.now().ms();
        let old_enough = |segment: &crate::segmap::SegmentDesc| now - segment.created_ms >= min_age;
        let mut pairs: Vec<(crate::segmap::SegmentDesc, crate::segmap::SegmentDesc)> = live
            .windows(2)
            .filter(|pair| pair[0].hi == pair[1].lo && old_enough(pair[0]) && old_enough(pair[1]))
            .map(|pair| (pair[0].clone(), pair[1].clone()))
            .collect();
        let all_probed = !pairs.is_empty() && pairs.len() == adjacent_total;
        let key = (desc.sref(), desc.stream_epoch.clone());
        if let Some(&last_lo) = self.merge_cursor.get(&key)
            && let Some(start) = pairs.iter().position(|(a, _)| a.lo > last_lo)
        {
            pairs.rotate_left(start);
        }
        // Probe up to MERGE_PROBE_CONCURRENCY adjacent pairs concurrently so a
        // slow or unreachable lower pair does not starve higher cold pairs.
        let topology = self.topology.clone();
        let desc_owned = desc.clone();
        let mut probes = stream::iter(pairs)
            .map(move |(a, b)| {
                let topology = topology.clone();
                let desc_owned = desc_owned.clone();
                async move {
                    let verdict = super::merge_probe::probe(&topology, &desc_owned, &a, &b).await;
                    (a.lo, a.seg_id, b.seg_id, verdict)
                }
            })
            .buffer_unordered(MERGE_PROBE_CONCURRENCY);
        let mut chosen = None;
        let mut last_seen_lo = None;
        let mut all_not_ours = all_probed;
        while let Some((lo, a, b, verdict)) = probes.next().await {
            last_seen_lo = Some(lo);
            all_not_ours &= verdict == super::merge_probe::Verdict::NotOurs;
            if verdict == super::merge_probe::Verdict::Merge {
                chosen = Some((a, b));
                break;
            }
        }
        drop(probes);
        if let Some(lo) = last_seen_lo {
            self.record_merge_cursor(key, lo);
        }
        let Some((a, b)) = chosen else {
            if all_not_ours {
                self.topology
                    .scaler
                    .clear_converging(&desc.sref(), &desc.stream_epoch);
            }
            return Some(false);
        };
        let done =
            topology::execute_merge_fenced(&self.topology, &desc.sref(), &desc.stream_epoch, a, b)
                .await;
        if done {
            self.ops.emit(
                crate::ops::OpsEvent::new(
                    "merge_committed",
                    format!("merge/{}/{a}/{b}", desc.stream_epoch),
                )
                .stream(&desc.sref(), &desc.stream_epoch)
                .fields(
                    serde_json::json!({"a":a,"b":b,"containerId":desc.sref().project_id().as_str()}),
                ),
            );
        }
        Some(done)
    }
}
