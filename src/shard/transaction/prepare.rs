use super::*;
use crate::shard::resident::HotRow;
use futures_util::StreamExt;

/// At most this many cold streams of a group load at once. A cell of tiny
/// queues touched once an hour holds every queue's rows cold, so its
/// groups are wide.
const COLD_LOADS: usize = 64;

/// What a group needs of one stream before it stages.
#[derive(Default)]
struct Cold {
    billed: bool,
    queue: bool,
    // mt-lint: allow(name-keyed-map): consumer names of the one tenant-qualified stream hash this entry is keyed by
    consumers: std::collections::BTreeSet<String>,
    /// What the group's native-queue operations on the stream read.
    native: Option<super::native_queue::warm::NativeReads>,
}

/// The consumer a queue op names.
fn queue_consumer(op: &crate::queue::QueueOp) -> &str {
    use crate::queue::QueueOp;
    match op {
        QueueOp::Receive { consumer, .. }
        | QueueOp::Settle { consumer, .. }
        | QueueOp::ConfigPut { consumer, .. }
        | QueueOp::ConfigGet { consumer }
        | QueueOp::ConfigLifecycle { consumer, .. }
        | QueueOp::ConfigDeleteStep { consumer, .. } => consumer,
    }
}
impl CommitTransaction<'_> {
    /// The group's billing rows, with every stream the group stages made
    /// resident first. A cold stream's handle (its tail), queue state,
    /// consumer records and billing row are store reads on the shard's one
    /// serial commit path, and after a restart, a placement or an eviction
    /// the first groups' streams are all cold, so the group issues those
    /// reads together, at most `COLD_LOADS` streams at once, instead of one
    /// after another as its ops stage. A handle, queue state or record that
    /// fails to load here loads again, and refuses its own op, when the op
    /// stages; a billing row that fails refuses the group.
    pub(super) async fn billing_rows(
        engine: &ShardEngine,
        ops: &[CommitOp],
    ) -> Result<HashMap<[u8; 16], Option<crate::billing::SegmentBillingMetaV1>>, String> {
        let mut streams: HashMap<[u8; 16], Cold> = HashMap::new();
        for op in ops {
            Self::needs(op, &mut streams);
        }
        let mut loads = futures_util::stream::iter(streams)
            .map(|(hash, cold)| Self::warm(engine, hash, cold))
            .buffer_unordered(COLD_LOADS);
        let mut billing_rows = HashMap::new();
        while let Some(load) = loads.next().await {
            if let Some((hash, row)) = load {
                billing_rows.insert(hash, row.map_err(|error| error.to_string())?);
            }
        }
        Ok(billing_rows)
    }

    /// What `op` needs of the stream it stages, added to `streams`.
    fn needs(op: &CommitOp, streams: &mut HashMap<[u8; 16], Cold>) {
        let (hash, billed, queue) = match op {
            CommitOp::Append(r) => (r.hash, r.billing.is_some(), None),
            CommitOp::UsageAck { hash, .. }
            | CommitOp::BillingClose { hash, .. }
            | CommitOp::BillingRetained { hash, .. } => (*hash, true, None),
            CommitOp::Queue { hash, op, .. } => (*hash, false, Some(queue_consumer(op))),
            CommitOp::Close(r) => (r.hash, false, None),
            CommitOp::SealFence(r) => (r.hash, false, None),
            CommitOp::NativeQueue { hash, op, .. } => {
                let cold = streams.entry(*hash).or_default();
                cold.native.get_or_insert_default().add(op);
                return;
            }
            // A seal's streams hold unsealed pages, so their handles are
            // resident (`LayoutState::hold_unsealed`).
            CommitOp::Seal(_) => return,
        };
        let cold = streams.entry(hash).or_default();
        cold.billed |= billed;
        if let Some(consumer) = queue {
            cold.queue = true;
            cold.consumers.insert(consumer.to_owned());
        }
    }

    /// Make `hash`'s handle resident, with its queue state and named
    /// consumers' records when the group has queue ops on it, and read what
    /// its native-queue ops will read, and its billing row when the group
    /// bills it, beside the handle.
    async fn warm(
        engine: &ShardEngine,
        hash: [u8; 16],
        cold: Cold,
    ) -> Option<(
        [u8; 16],
        anyhow::Result<Option<crate::billing::SegmentBillingMetaV1>>,
    )> {
        let resident = engine.resident_handle(&hash);
        let (handle, billing_read) = if let Some(handle) = resident {
            if let Some(reads) = &cold.native
                && let HotRow::Hit(seeded) =
                    Self::warm_native(engine, &hash, Some(&handle), reads).await
            {
                handle.hot(|hot| hot.seed_native_if_absent(seeded));
            }
            (Ok(handle), Ok(()))
        } else {
            let native = async {
                match &cold.native {
                    Some(reads) => Self::warm_native(engine, &hash, None, reads).await,
                    None => HotRow::Miss,
                }
            };
            let load = load_cold(engine, hash, &cold);
            let ((handle, billing_read), seeded) = futures_util::future::join(load, native).await;
            if let (Ok(handle), HotRow::Hit(seeded)) = (&handle, seeded) {
                handle.hot(|hot| hot.seed_native_if_absent(seeded));
            }
            (handle, billing_read)
        };
        if cold.queue
            && let Ok(handle) = &handle
        {
            Self::warm_queue(engine, handle, &cold.consumers).await;
        }
        if cold.billed {
            let billing = match billing_read {
                Ok(()) => engine.billing_for_commit(hash).await,
                Err(error) => Err(error),
            };
            Some((hash, billing))
        } else {
            None
        }
    }
}

/// A cold stream's handle and, when its group bills it, whether the row it
/// bills on was read beside it (`ShardEngine::load_billed`).
async fn load_cold(
    engine: &ShardEngine,
    hash: [u8; 16],
    cold: &Cold,
) -> (
    Result<Arc<StreamHandle>, slatedb::Error>,
    anyhow::Result<()>,
) {
    let load = load_handle(engine, hash, cold.native.is_some());
    if cold.billed {
        engine.load_billed(hash, load).await
    } else {
        (load.await, Ok(()))
    }
}

async fn load_handle(
    engine: &ShardEngine,
    hash: [u8; 16],
    prefer_queue: bool,
) -> Result<Arc<StreamHandle>, slatedb::Error> {
    if prefer_queue {
        engine.queue_stream_handle(hash).await
    } else {
        engine.stream_handle(hash).await
    }
}
