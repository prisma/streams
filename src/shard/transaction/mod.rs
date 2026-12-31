//! One atomic commit transaction and its provisional state.
//!
//! Required accounting reads finish before staging. Stream overlays and all
//! batch-dependent replies belong to this owner until the single batch write.
//! Applied publication follows successful local write; DurableEffects move to
//! the existing remote-WAL/dispatch barrier. Dropping or rejecting this owner
//! cannot publish provisional successes. Conservative generation fences may
//! ratchet before the write, as in the actor's existing fail-closed protocol;
//! a rejected group drops its streams' cached seal fences for a row re-read.
use super::*;
mod append;
pub(in crate::shard) mod barrier;
mod consumer_cursor;
mod finalize;
mod hot;
mod ledger_check;
mod maintenance;
mod native_queue;
mod overlay;
mod pace;
mod prepare;
mod publish;
mod seal;
use overlay::StreamOverlay;
#[derive(Default)]
struct GroupStats {
    records: u64,
    appended_bytes: u64,
}
pub(super) struct CommitTransaction<'a> {
    engine: &'a ShardEngine,
    batch: WriteBatch,
    effects: DurableEffects,
    streams: HashMap<[u8; 16], StreamOverlay>,
    rows: prepare::GroupRows,
    stats: GroupStats,
    extra_writes: bool,
    changed: bool,
    accounting_diverged: Option<String>,
    maintenance_added: u64,
    maintenance_retired: u64,
    started: std::time::Instant,
    queue_wait_us: u32,
    /// The operations that staged a write (`stage`).
    reqs: u32,
    #[cfg(test)]
    client_append_hashes: std::collections::HashSet<[u8; 16]>,
}
impl<'a> CommitTransaction<'a> {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "CommitTransaction::run; the queue wait is clamped to u32::MAX and the request count is bounded by the group the committer drained; checked conversions would only restate those bounds"
    )]
    pub(super) async fn run(engine: &'a ShardEngine, ops: Vec<CommitOp>) {
        if engine.is_closed() {
            for op in ops {
                Self::reject_op(op, AppendErr::Moved);
            }
            return;
        }
        let rows = match Self::group_rows(engine, &ops).await {
            Ok(rows) => rows,
            Err(error) => {
                tracing::error!(shard = %engine.prefix, "accounting group read failed: {error}");
                for op in ops {
                    Self::reject_op(op, AppendErr::Internal(error.clone()));
                }
                return;
            }
        };
        let started = std::time::Instant::now();
        let oldest = ops
            .iter()
            .filter_map(|op| match op {
                CommitOp::Append(req) => Some(req.enqueued_at),
                _ => None,
            })
            .min();
        let queue_wait_us = oldest
            .map(|at| started.duration_since(at).as_micros().min(u32::MAX as u128) as u32)
            .unwrap_or(0);
        let mut transaction = Self {
            engine,
            batch: WriteBatch::new(),
            effects: DurableEffects::default(),
            streams: HashMap::new(),
            rows,
            stats: GroupStats::default(),
            extra_writes: false,
            changed: false,
            accounting_diverged: None,
            maintenance_added: 0,
            maintenance_retired: 0,
            started,
            queue_wait_us,
            reqs: 0,
            #[cfg(test)]
            client_append_hashes: Default::default(),
        };
        for op in ops {
            transaction.stage(op).await;
        }
        transaction.finish().await;
    }
    pub(super) fn reject_op(op: CommitOp, error: AppendErr) {
        match op {
            CommitOp::Append(req) => drop(req.resp.send(Err(error))),
            CommitOp::Close(CloseReq { resp, .. })
            | CommitOp::SealFence(SealFenceReq { resp, .. }) => drop(resp.send(Err(error))),
            CommitOp::Cursor(CursorReq { resp, .. }) => drop(resp.send(Err(error))),
            CommitOp::NativeQueue { resp, .. } => drop(resp.send(Err(nq_rejected(error)))),
            CommitOp::Seal(_) => {}
        }
    }
    /// Stage one operation, and count it among the group's requests if it
    /// staged a write. The pump takes 32 requests waiting for a WAL PUT to have
    /// paid for it (`pump::WAL_SELF_FUND_REQS`), and one that wrote nothing (an
    /// empty claim, a duplicate append, a refusal) needs none: it is answered
    /// with whatever its group or an earlier one makes durable.
    async fn stage(&mut self, op: CommitOp) {
        let wrote = std::mem::take(&mut self.extra_writes);
        let advanced = self.stage_op(op).await;
        self.reqs += u32::from(advanced || self.extra_writes);
        if wrote {
            self.extra_writes = true;
        }
    }
    /// Stage one operation; whether it moved its stream's tail, a write
    /// `extra_writes` does not say.
    async fn stage_op(&mut self, op: CommitOp) -> bool {
        let op = match op {
            CommitOp::Seal(seal) => {
                self.stage_seal(*seal).await;
                return false;
            }
            CommitOp::Cursor(req) => {
                self.cursor(req);
                return false;
            }
            op => op,
        };
        let hash = match &op {
            CommitOp::Append(r) => r.hash,
            CommitOp::Close(r) => r.hash,
            CommitOp::SealFence(r) => r.hash,
            CommitOp::NativeQueue { hash, .. } => *hash,
            CommitOp::Seal(_) | CommitOp::Cursor(_) => return false,
        };

        // Temporarily take one overlay to stage through the owner without
        // aliases to its map. It returns before the next ordered operation.
        let mut local = match self.streams.remove(&hash) {
            Some(local) => local,
            None => match self.engine.stream_handle(hash).await {
                Ok(handle) => StreamOverlay::new(handle),
                Err(error) => {
                    Self::reject_op(op, AppendErr::Internal(error.to_string()));
                    return false;
                }
            },
        };
        let tail = (local.fields.next, local.fields.closed);
        match op {
            CommitOp::Append(req) => self.append(&mut local, hash, req).await,
            CommitOp::Close(req) => self.close(&mut local, hash, req).await,
            CommitOp::SealFence(req) => self.fence(&mut local, hash, req).await,
            CommitOp::NativeQueue { op, resp, .. } => {
                self.native_queue(&mut local, hash, op, resp).await
            }
            CommitOp::Seal(_) | CommitOp::Cursor(_) => {}
        }
        local.frames.seal_only = false;
        let advanced = tail != (local.fields.next, local.fields.closed);
        self.streams.insert(hash, local);
        advanced
    }
    /// A rejected group backs no fence it staged (a failed write retires the
    /// engine first), so the seal fences cached for its streams go with it: a
    /// later consult re-reads the row, which holds every fence a written group
    /// staged, and no `SealSuperseded` rests on a fence nothing durable backs
    /// (TLA-002-F2).
    #[expect(
        clippy::unwrap_used,
        reason = "CommitTransaction::reject; a poisoned seal-fence map may hold a half-raised generation; recovering it could admit a close the fence already superseded"
    )]
    fn reject(self, message: &str) {
        let mut fences = self.engine.seal_fences.lock().unwrap();
        for hash in self.streams.keys() {
            fences.remove(hash);
        }
        drop(fences);
        self.effects.reject(AppendErr::Internal(message.to_owned()));
    }
}

impl ShardEngine {
    /// One commit group, then, if the group carried a split's barrier, the park
    /// (`barrier`). While a split holds the
    /// engine past its pause, every group is answered `Splitting` instead, never committed.
    pub(in crate::shard) async fn commit_and_park(&self, ops: Vec<CommitOp>) {
        let gate = &self.gc_state().gate;
        if gate.splitting() {
            let reroute = gate.reroute();
            for op in ops {
                held(self, op, reroute.as_ref()).await;
            }
            return;
        }
        barrier::commit_and_park(self, ops).await;
    }
}

/// Answer every operation still queued when `engine` closed: `first`, taken before the close was
/// seen, then what remains in `rx`. None was ever offered to a group (an operation is in a queue
/// or in a group, never both, and nothing staged re-enters a queue), so none is written. Under a
/// retired gate (a split's or a merge's source, or a planned move's giver) each is answered as the
/// hold answers it, `Splitting`, which the append path re-resolves to the new owner; otherwise
/// `Moved`, as a fenced or failed engine has always answered it.
pub(in crate::shard) fn drain_closed(
    engine: &ShardEngine,
    first: Option<CommitOp>,
    rx: &mut mpsc::Receiver<CommitOp>,
) {
    let retired = engine.gc_state().gate.reroute().is_some();
    let queued = first
        .into_iter()
        .chain(std::iter::from_fn(|| rx.try_recv().ok()));
    for op in queued {
        let error = if retired {
            AppendErr::Splitting
        } else {
            AppendErr::Moved
        };
        CommitTransaction::reject_op(op, error);
    }
}

/// Translate a pre-staging `AppendErr` into a `NativeQueue` refusal matching
/// `DurableEffects::reject`.
fn nq_rejected(error: AppendErr) -> crate::native_queue::NqRefusal {
    let msg = match error {
        AppendErr::Moved => "shard fenced/moved; retry".to_owned(),
        AppendErr::Splitting => "shard splitting; retry".to_owned(),
        AppendErr::Internal(msg) => msg,
        other => format!("{other:?}"),
    };
    crate::native_queue::NqRefusal::Internal(msg)
}

/// An operation a split holds past its pause: an append (or single-step native
/// queue op) of a retired parent goes to the child engine its route names,
/// unchanged, through the child's paced release while one runs (`pace`); every
/// other one is answered `Splitting`.
async fn held(
    source: &ShardEngine,
    op: CommitOp,
    reroute: Option<&crate::topology::gate::Reroute>,
) {
    let route = match (&op, reroute) {
        (CommitOp::Append(req), Some(reroute)) => Some(reroute(req.route)),
        (CommitOp::NativeQueue { hash, op, .. }, Some(reroute))
            if !matches!(
                op,
                crate::native_queue::NqOp::Claim { .. } | crate::native_queue::NqOp::Sweep { .. }
            ) =>
        {
            Some(reroute(*hash))
        }
        _ => None,
    };
    let child = match route {
        Some(child) => child.await,
        None => None,
    };
    let Some(child) = child else {
        return CommitTransaction::reject_op(op, AppendErr::Splitting);
    };
    let Some(op) = pace::held(source, &child, op) else {
        return;
    };
    if let Err(mpsc::error::SendError(op)) = child.tx.send(op).await {
        CommitTransaction::reject_op(op, AppendErr::Splitting);
    }
}

#[cfg(test)]
mod tests {
    use super::{AppendErr, CommitOp, CommitTransaction, ShardEngine, oneshot};
    use crate::native_queue::{NqOp, NqOut, NqRefusal, QueueConfig};
    use crate::shard::ShardConfig;

    /// Regression test for CARBON-3 (reject_op): `CommitTransaction::reject_op`
    /// must deliver explicit `NqRefusal::Internal` replies for
    /// `CommitOp::NativeQueue` instead of dropping the oneshot channel.
    #[test]
    fn reject_op_delivers_native_queue_errors_instead_of_dropping_reply() {
        let cases = [
            (AppendErr::Moved, "shard fenced/moved; retry"),
            (AppendErr::Splitting, "shard splitting; retry"),
            (
                AppendErr::Internal("corrupt tail row".into()),
                "corrupt tail row",
            ),
            (AppendErr::CtMismatch, "CtMismatch"),
        ];
        for (err, want) in cases {
            let (tx, mut rx) = oneshot::channel();
            CommitTransaction::reject_op(
                CommitOp::NativeQueue {
                    hash: [1u8; 16],
                    op: NqOp::Pause { paused: true },
                    resp: tx,
                },
                err,
            );
            let got = rx.try_recv();
            assert!(
                matches!(got, Ok(Err(NqRefusal::Internal(ref msg))) if msg == want),
                "CARBON-3: reject_op must reply {want:?} instead of dropping resp, got {got:?}"
            );
        }
    }

    async fn start_engine(
        store: std::sync::Arc<dyn object_store::ObjectStore>,
        name: &str,
    ) -> std::sync::Arc<ShardEngine> {
        let db = std::sync::Arc::new(
            crate::keyspace::db_builder(name, store.clone())
                .build()
                .await
                .unwrap(),
        );
        ShardEngine::start(
            name.to_owned(),
            db,
            store,
            ShardConfig::default(),
            None,
            Default::default(),
        )
    }

    fn const_reroute(target: std::sync::Arc<ShardEngine>) -> crate::topology::gate::Reroute {
        std::sync::Arc::new(move |_| {
            let target = target.clone();
            Box::pin(async move { Some(target) })
        })
    }

    /// Regression test for CARBON-3 (held reroute): when a split/merge source
    /// holds operations with a local `reroute` target, single-step
    /// `CommitOp::NativeQueue` ops (`!Claim`) must reroute to the local child
    /// engine, whereas `NqOp::Claim` must be rejected with `Splitting` so
    /// post-claim reads and unleases do not run against the retired source.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn held_reroutes_non_claim_native_queue_ops_and_rejects_claim() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let source = start_engine(store.clone(), "test-held-src").await;
        let child = start_engine(store, "test-held-child").await;
        let hash = [0x42u8; 16];
        child
            .submit_native_queue(
                hash,
                NqOp::Create {
                    cfg: QueueConfig::default(),
                    project: crate::tenant::ProjectId::new("proj-test").unwrap(),
                },
            )
            .await
            .unwrap();

        source
            .gc_state()
            .gate
            .set_retired(const_reroute(child.clone()));
        source.gc_state().gate.set_splitting(true);

        let (pause_tx, pause_rx) = oneshot::channel();
        let (claim_tx, claim_rx) = oneshot::channel();
        source
            .commit_and_park(vec![
                CommitOp::NativeQueue {
                    hash,
                    op: NqOp::Pause { paused: true },
                    resp: pause_tx,
                },
                CommitOp::NativeQueue {
                    hash,
                    op: NqOp::Claim {
                        settle: vec![],
                        max: 1,
                        max_bytes: 1 << 20,
                        lease_ms: None,
                        prepared: vec![],
                    },
                    resp: claim_tx,
                },
            ])
            .await;

        let pause_res = pause_rx.await;
        assert!(
            matches!(pause_res, Ok(Ok(NqOut::Paused(true)))),
            "CARBON-3: non-Claim NativeQueue op must reroute to local child, got {pause_res:?}"
        );
        let claim_res = claim_rx.await;
        assert!(
            matches!(
                claim_res,
                Ok(Err(NqRefusal::Internal(ref msg))) if msg == "shard splitting; retry"
            ),
            "CARBON-3: Claim must not reroute inside held(), got {claim_res:?}"
        );
        let state = child.queue_state(hash).await.unwrap();
        assert!(state.paused, "child engine must hold the rerouted Pause");
        source.begin_close();
        child.begin_close();
    }

    /// Regression test for FABLE-2: a retired source engine's `NqOp::Sweep` must
    /// not reroute to the successor (which would note `ended_ops` on the retiring
    /// source and lose the billing); instead `held()` rejects `Sweep` with
    /// `Splitting` so the child engine's own sweeper expires and bills the ops.
    #[tokio::test(start_paused = true, crate = "crate::test_rt")]
    async fn held_rejects_retired_source_sweep_so_child_sweeper_bills_ended_ops() {
        use crate::native_queue::{SendMessage, keys, rows::StateRow};
        use std::time::Duration;

        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let source = start_engine(store.clone(), "test-sweep-src").await;
        let child = start_engine(store, "test-sweep-child").await;
        let hash = [0x53u8; 16];
        let proj = crate::tenant::ProjectId::new("proj-test").unwrap();

        child
            .submit_native_queue(
                hash,
                NqOp::Create {
                    cfg: QueueConfig::default(),
                    project: proj.clone(),
                },
            )
            .await
            .unwrap();
        child
            .submit_native_queue(
                hash,
                NqOp::Send {
                    messages: vec![SendMessage {
                        envelope: bytes::Bytes::from_static(b"hello"),
                        deliver_at: None,
                        dedup_tag: None,
                    }],
                    subkey: [3u8; 32],
                    key_version: 1,
                },
            )
            .await
            .unwrap();

        let raw = child.db.get(keys::state(&hash)).await.unwrap().unwrap();
        let mut st = StateRow::decode(&raw).unwrap();
        let (now, days) = (crate::shard::now_ms(), 40 * 86_400_000);
        let mut batch = slatedb::WriteBatch::new();
        if let Some(at) = st.roster_at.replace(now) {
            batch.delete(keys::roster(at, &hash));
        }
        st.clock = now + days;
        st.lane_expire_at = now;
        batch.put(keys::roster(now, &hash), []);
        batch.put(keys::state(&hash), st.encode());
        child.db.write(batch).await.unwrap();

        source
            .gc_state()
            .gate
            .set_retired(const_reroute(child.clone()));

        let src_res = source.sweep_queue(hash).await;
        assert!(
            matches!(
                src_res,
                Err(NqRefusal::Internal(ref msg)) if msg == "shard splitting; retry"
            ),
            "FABLE-2: retired source sweep must be rejected with Splitting, got {src_res:?}"
        );
        assert_eq!(
            child.queue_state(hash).await.unwrap().counters.expired,
            0,
            "FABLE-2: retired source sweep must not mutate child queue"
        );

        tokio::time::advance(Duration::from_millis(1_100)).await;
        let mut tries = 0usize;
        while tries < 50 && child.queue_state(hash).await.unwrap().counters.expired == 0 {
            tries += 1;
            tokio::time::advance(Duration::from_millis(50)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(child.queue_state(hash).await.unwrap().counters.expired, 1);
        assert!(
            source.swept_ops().take().is_empty(),
            "retired source must not note swept ops"
        );
        assert_eq!(
            child.swept_ops().take(),
            std::collections::HashMap::from([(proj, 1)]),
            "child sweeper must bill the ended sweep op"
        );
        source.begin_close();
        child.begin_close();
    }
}
