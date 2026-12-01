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
mod billing;
mod finalize;
mod hot;
mod ledger_check;
mod maintenance;
mod native_queue;
mod overlay;
mod pace;
mod prepare;
mod publish;
mod queue;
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
    billing_rows: HashMap<[u8; 16], Option<crate::billing::SegmentBillingMetaV1>>,
    stats: GroupStats,
    extra_writes: bool,
    changed: bool,
    accounting_diverged: Option<String>,
    maintenance_added: u64,
    maintenance_retired: u64,
    started: std::time::Instant,
    queue_wait_us: u32,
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
        let billing_rows = match Self::billing_rows(engine, &ops).await {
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
            billing_rows,
            stats: GroupStats::default(),
            extra_writes: false,
            changed: false,
            accounting_diverged: None,
            maintenance_added: 0,
            maintenance_retired: 0,
            started,
            queue_wait_us,
            reqs: ops.len() as u32,
            #[cfg(test)]
            client_append_hashes: Default::default(),
        };
        for op in ops {
            transaction.stage(op).await;
        }
        transaction.finish().await;
    }
    #[expect(
        clippy::let_underscore_must_use,
        reason = "CommitTransaction::reject_op; a reply is a oneshot whose send fails only when the requester already went away; a handled result would only restate that nobody waits"
    )]
    pub(super) fn reject_op(op: CommitOp, error: AppendErr) {
        match op {
            CommitOp::Append(req) => {
                let _ = req.resp.send(Err(error));
            }
            CommitOp::Close(CloseReq { resp, .. })
            | CommitOp::SealFence(SealFenceReq { resp, .. }) => {
                let _ = resp.send(Err(error));
            }
            CommitOp::Queue { resp, .. } => {
                let message = match error {
                    AppendErr::Internal(message) => message,
                    AppendErr::Moved => "shard fenced/moved; retry".into(),
                    other => format!("{other:?}"),
                };
                let _ = resp.send(Err(message));
            }
            // A billing op answers its own refusal as it drops here
            // (`BillingReply`); the other ops carry no reply.
            _ => {}
        }
    }
    #[expect(
        clippy::match_same_arms,
        reason = "CommitTransaction::stage; the hash arms stay separate so the mutation harness never selects the whole stage as one mutant, whose blank form hangs every waiting reply instead of failing a test; folding the arms would put the dispatch under a mutant the harness cannot bound"
    )]
    async fn stage(&mut self, op: CommitOp) {
        let op = match op {
            CommitOp::Seal(seal) => return self.stage_seal(*seal).await,
            op => op,
        };
        let hash = match &op {
            CommitOp::Append(r) => r.hash,
            CommitOp::Close(r) => r.hash,
            CommitOp::SealFence(r) => r.hash,
            CommitOp::Queue { hash, .. } => *hash,
            CommitOp::NativeQueue { hash, .. } => *hash,
            CommitOp::UsageAck { hash, .. } => *hash,
            CommitOp::BillingClose { hash, .. } => *hash,
            CommitOp::BillingRetained { hash, .. } => *hash,
            CommitOp::Seal(_) => return,
        };

        // Temporarily take one overlay to stage through the owner without
        // aliases to its map. It returns before the next ordered operation.
        let mut local = match self.streams.remove(&hash) {
            Some(local) => local,
            None => match self.engine.stream_handle(hash).await {
                Ok(handle) => StreamOverlay::new(handle, self.billing_rows.remove(&hash).flatten()),
                Err(error) => {
                    Self::reject_op(op, AppendErr::Internal(error.to_string()));
                    return;
                }
            },
        };
        match op {
            CommitOp::Append(req) => self.append(&mut local, hash, req).await,
            CommitOp::Close(req) => self.close(&mut local, hash, req).await,
            CommitOp::SealFence(req) => self.fence(&mut local, hash, req).await,
            CommitOp::Queue { op, resp, .. } => self.queue(&mut local, hash, op, resp).await,
            CommitOp::NativeQueue { op, resp, .. } => {
                self.native_queue(&mut local, hash, op, resp).await
            }
            CommitOp::UsageAck {
                scope,
                month_final_keys: keys,
                ..
            } => self.usage_ack(&mut local, hash, scope, keys).await,
            CommitOp::BillingClose { close_ms, resp, .. } => {
                self.billing_close_answered(&mut local, close_ms, resp)
            }
            CommitOp::BillingRetained { retained, resp, .. } => {
                self.billing_retained_answered(&mut local, retained, resp)
            }
            CommitOp::Seal(_) => {}
        }
        local.frames.seal_only = false;
        self.streams.insert(hash, local);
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

/// An operation a split holds past its pause: an append of a retired parent goes to the child
/// engine its route names, unchanged (it was never offered to a group, so its child acks it with
/// the child's offset), through the child's paced release while one runs (`pace`); every other
/// one is answered `Splitting`.
async fn held(
    source: &ShardEngine,
    op: CommitOp,
    reroute: Option<&crate::topology::gate::Reroute>,
) {
    let route = match (&op, reroute) {
        (CommitOp::Append(req), Some(reroute)) => Some(reroute(req.route)),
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
