//! The shard's native-queue maintenance (docs/QUEUES-DESIGN.md §6.8): a
//! sweeper that serves every queue whose roster deadline has come. The space
//! of deleted queue rows is the shard log's own compactor's to free: queue
//! and stream rows share one tree, and nothing here compacts it (layout 11).
use super::*;
use crate::native_queue::{NqOp, keys};
use futures_util::StreamExt;

/// How often the sweeper reads the roster.
const SWEEP_TICK: std::time::Duration = std::time::Duration::from_secs(1);
/// The sealed lane pages one sweep reads at most (one segment chunk).
const SWEEP_PREPARE_BYTES: usize = 1 << 20;
/// Roster entries read per tick.
const ROSTER_PAGE: usize = 4_096;
/// Due queues a tick sweeps at once. Each sweep waits for its group's
/// durable write, so one after another a shard swept about one queue per
/// commit window; at once they share groups, which read their cold queues
/// together (`prepare`, as many at once).
const SWEEPS_AT_ONCE: usize = 64;
/// Wake-up notifications a tick posts at once, so one receiver that takes
/// its whole timeout holds back no other queue's notification.
const NOTICES_AT_ONCE: usize = 16;

impl ShardEngine {
    pub(super) fn spawn_queue_maintenance(self: &Arc<Self>) {
        let sweeper = self.clone();
        self.spawn_required("queue-sweeper", async move { sweeper.sweeper_loop().await });
        let sealer = self.clone();
        self.spawn_required("sealer", async move { sealer.seal_loop().await });
        let deadlines = self.clone();
        self.spawn_required(
            "seal-deadlines",
            async move { deadlines.deadline_loop().await },
        );
        let folder = self.clone();
        self.spawn_required("seal-fold", async move { folder.fold_loop().await });
        let collector = self.clone();
        self.spawn_required("seal-gc", async move { collector.gc_loop().await });
        let watch = self.clone();
        self.spawn_required("l0-watch", async move { watch.l0_watch_loop().await });
    }

    /// Waits for the next tick; false once the engine closes.
    pub(super) async fn queue_tick(
        &self,
        interval: &mut tokio::time::Interval,
        closed: &mut tokio::sync::watch::Receiver<bool>,
    ) -> bool {
        tokio::select! {
            _ = closed.changed() => {}
            _ = interval.tick() => {}
        }
        !*closed.borrow() && !self.is_closed()
    }

    /// Each tick sweeps the due queues of one roster page, the page after
    /// the one the tick before read, from the start again once a page
    /// reaches the roster's end.
    async fn sweeper_loop(self: Arc<Self>) {
        let mut interval = tokio::time::interval(SWEEP_TICK);
        let mut closed = self.close_tx.subscribe();
        let mut after = None;
        while self.queue_tick(&mut interval, &mut closed).await {
            after = self.sweep_due_queues(after).await;
        }
    }

    /// One page of the roster: at most `ROSTER_PAGE` rows in deadline
    /// order after the row whose key suffix (deadline ‖ hash) is `after`
    /// (from the start when `None`), and the suffix the next page starts
    /// after: `None` once this page reached the roster's end. Paging, a sweeper examines every rostered queue within
    /// ceil(rows / `ROSTER_PAGE`) + 1 ticks however many the roster holds,
    /// where the first page alone left every queue past it unswept.
    async fn roster_page(
        &self,
        after: Option<Vec<u8>>,
    ) -> Result<(Vec<([u8; 16], i64)>, Option<Vec<u8>>), String> {
        use std::ops::Bound;
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut it = self
            .db
            .scan_prefix_with_options(
                &keys::roster_prefix()[..],
                (start, Bound::Unbounded),
                &crate::native_queue::scan_options(),
            )
            .await
            .map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        let mut last = None;
        while out.len() < ROSTER_PAGE {
            let Some(kv) = it.next().await.map_err(|e| e.to_string())? else {
                return Ok((out, None));
            };
            let Some((at, hash)) = keys::decode_roster(&kv.key) else {
                continue;
            };
            // The scan's bounds are suffixes after the prefix: deadline ‖ hash.
            last = kv
                .key
                .get(keys::roster_prefix().len()..)
                .map(<[u8]>::to_vec);
            out.push((hash, at));
        }
        Ok((out, last))
    }

    /// Sweep the due queues of the roster page after `after`; where the
    /// next tick's page starts: from the front again once this page holds a
    /// queue not yet due, since every row after it falls due later.
    async fn sweep_due_queues(&self, after: Option<Vec<u8>>) -> Option<Vec<u8>> {
        let (roster, next) = match self.roster_page(after).await {
            Ok(page) => page,
            Err(error) => {
                tracing::warn!(shard = %self.prefix, "queue roster unreadable: {error}");
                return None;
            }
        };
        let now = now_ms();
        let next = next.filter(|_| roster.iter().all(|(_, at)| *at <= now));
        let due = roster.into_iter().filter(|(_, at)| *at <= now);
        let wakes: Vec<_> = futures_util::stream::iter(due)
            .map(|(hash, _)| async move { (hash, self.sweep_queue(hash).await) })
            .buffer_unordered(SWEEPS_AT_ONCE)
            .filter_map(|(hash, swept)| async move {
                self.note_ended(&swept);
                self.wake_of(hash, swept)
            })
            .collect()
            .await;
        futures_util::stream::iter(wakes)
            .for_each_concurrent(NOTICES_AT_ONCE, |(hash, wake)| self.notify(hash, wake))
            .await;
        next
    }

    /// Sweep one queue; when the sweep finds its lane's expiry due at
    /// sealed pages, read them and sweep again with them (S3b-DESIGN §6.2):
    /// the committer reads no queue page from the store, and a sweep with
    /// nothing sealed due costs one trip as before. The first sweep's
    /// wake-up stands unless the second asks its own; a page that cannot be
    /// read leaves the lane for the queue's next turn.
    pub(super) async fn sweep_queue(&self, hash: [u8; 16]) -> crate::native_queue::NqResult {
        use crate::native_queue::NqOut;
        let swept = self
            .submit_native_queue(
                hash,
                NqOp::Sweep {
                    prepared: Vec::new(),
                },
            )
            .await;
        let Ok(NqOut::Swept {
            lane_sealed: true,
            wake: first,
            ended_ops: ended,
            ..
        }) = &swept
        else {
            return swept;
        };
        let (first, ended) = (first.clone(), *ended);
        let prepared = match self.prepare_queue_pages(hash, SWEEP_PREPARE_BYTES).await {
            Ok((pages, _)) => pages,
            Err(error) => {
                tracing::warn!(shard = %self.prefix, "queue lane unreadable: {error}");
                return swept;
            }
        };
        match self
            .submit_native_queue(hash, NqOp::Sweep { prepared })
            .await
        {
            Ok(NqOut::Swept {
                next_deadline,
                wake,
                lane_sealed,
                project,
                ended_ops,
            }) => Ok(NqOut::Swept {
                next_deadline,
                wake: wake.or(first),
                lane_sealed,
                project,
                ended_ops: ended.saturating_add(ended_ops),
            }),
            Ok(_) | Err(_) => swept,
        }
    }

    /// The messages a sweep ended are its queue's project's to pay for (edge
    /// change #325): the next usage drain does.
    fn note_ended(&self, swept: &crate::native_queue::NqResult) {
        if let Ok(crate::native_queue::NqOut::Swept {
            project: Some(project),
            ended_ops: ended @ 1..,
            ..
        }) = swept
        {
            self.swept_ops().note(project, *ended);
        }
    }

    /// The wake-up a sweep asks for, if any; a refused sweep is retried at
    /// the queue's next roster turn.
    pub(super) fn wake_of(
        &self,
        hash: [u8; 16],
        swept: crate::native_queue::NqResult,
    ) -> Option<([u8; 16], crate::native_queue::WakeRequest)> {
        match swept {
            Ok(crate::native_queue::NqOut::Swept {
                wake: Some(wake), ..
            }) => Some((hash, wake)),
            Ok(_) => None,
            Err(refusal) => {
                tracing::debug!(shard = %self.prefix, "queue sweep refused: {refusal:?}");
                None
            }
        }
    }

    /// Post a wake-up notification off the sweeper's path (§9.2): a hint,
    /// never a delivery, so a failure costs latency only; the backoff the
    /// sweep recorded paces the next one.
    async fn notify(&self, hash: [u8; 16], wake: crate::native_queue::WakeRequest) {
        let Some(root) = crate::native_queue::wakeup::root() else {
            return;
        };
        let secret = crate::native_queue::wakeup::wakeup_secret(&root, &hash, wake.version);
        let note = crate::native_queue::wakeup::Notification {
            queue: wake.name,
            group: "default",
            due: wake.due,
            oldest_due_age_ms: wake.oldest_due_age_ms,
            nonce: crate::crypto::hex(&rand::random::<[u8; 12]>()),
            sent_at: now_ms(),
        };
        match crate::native_queue::wakeup::deliver(&wake.url, &secret, &note).await {
            Ok(true) => {}
            Ok(false) => {
                tracing::debug!(shard = %self.prefix, "wake-up notification refused by its receiver")
            }
            Err(error) => {
                tracing::debug!(shard = %self.prefix, "wake-up notification failed: {error}")
            }
        }
    }
}
