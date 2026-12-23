use super::consumer_cursor::CursorRows;
use super::*;
use crate::shard::resident::HotRow;
use futures_util::StreamExt;

/// At most this many cold streams of a group load at once. A cell of tiny
/// queues touched once an hour holds every queue's rows cold, so its
/// groups are wide.
const COLD_LOADS: usize = 64;

/// The rows a group stages on: those of the consumers it checkpoints or
/// deletes, and those of the projects' usage it changes.
pub(super) struct GroupRows {
    pub(super) cursors: CursorRows,
    pub(super) usage: crate::shard::project_usage::GroupUsage,
}

/// What a group needs of one stream before it stages.
#[derive(Default)]
struct Cold {
    /// What the group's native-queue operations on the stream read.
    native: Option<super::native_queue::warm::NativeReads>,
}

impl CommitTransaction<'_> {
    /// Everything a group reads before it stages, read together: its streams'
    /// handles, its native queues' rows and the shard's usage rows, each left
    /// where it lives, and the rows of the consumers it checkpoints or deletes.
    /// Usage rows that cannot be read refuse the group.
    pub(super) async fn group_rows(
        engine: &ShardEngine,
        ops: &[CommitOp],
    ) -> Result<GroupRows, String> {
        let cursors = CursorRows::read(engine, ops, COLD_LOADS);
        let usage = async {
            if ops.iter().any(changes_usage) {
                engine.read_usage().await.map_err(|error| error.to_string())
            } else {
                Ok(())
            }
        };
        let warm = Self::warm_streams(engine, ops);
        let (cursors, usage, ()) = futures_util::future::join3(cursors, usage, warm).await;
        usage.map(|()| GroupRows {
            cursors,
            usage: Default::default(),
        })
    }

    /// Make every stream the group stages resident first. A cold stream's
    /// handle (its tail) is a store read on the shard's one serial commit
    /// path, and after a restart, a placement or an eviction the first
    /// groups' streams are all cold, so the group issues those reads
    /// together, at most `COLD_LOADS` streams at once, instead of one after
    /// another as its ops stage. A handle that fails to load here loads
    /// again, and refuses its own op, when the op stages.
    async fn warm_streams(engine: &ShardEngine, ops: &[CommitOp]) {
        let mut streams: HashMap<[u8; 16], Cold> = HashMap::new();
        for op in ops {
            Self::needs(op, &mut streams);
        }
        futures_util::stream::iter(streams)
            .map(|(hash, cold)| Self::warm(engine, hash, cold))
            .buffer_unordered(COLD_LOADS)
            .collect::<()>()
            .await;
    }

    /// What `op` needs of the stream it stages, added to `streams`.
    fn needs(op: &CommitOp, streams: &mut HashMap<[u8; 16], Cold>) {
        let hash = match op {
            CommitOp::Append(r) => r.hash,
            CommitOp::Close(r) => r.hash,
            CommitOp::SealFence(r) => r.hash,
            CommitOp::NativeQueue { hash, op, .. } => {
                let cold = streams.entry(*hash).or_default();
                cold.native.get_or_insert_default().add(op);
                return;
            }
            // A seal's streams hold unsealed pages, so their handles are
            // resident (`LayoutState::hold_unsealed`), and a consumer
            // operation stages no stream.
            CommitOp::Seal(_) | CommitOp::Cursor(_) => return,
        };
        streams.entry(hash).or_default();
    }

    /// Make `hash`'s handle resident, and read what its native-queue ops
    /// will read beside it.
    async fn warm(engine: &ShardEngine, hash: [u8; 16], cold: Cold) {
        let resident = engine.resident_handle(&hash);
        let native = async {
            match &cold.native {
                Some(reads) => Self::warm_native(engine, &hash, resident.as_ref(), reads).await,
                None => HotRow::Miss,
            }
        };
        let load = async {
            match &resident {
                Some(handle) => Ok(handle.clone()),
                None => load_handle(engine, hash, cold.native.is_some()).await,
            }
        };
        let (handle, seeded) = futures_util::future::join(load, native).await;
        if let (Ok(handle), HotRow::Hit(seeded)) = (handle, seeded) {
            handle.hot(|hot| hot.seed_native_if_absent(seeded));
        }
    }
}

/// Whether staging `op` changes a project's usage: a billed append, a purge
/// or a count of the shard's streams.
fn changes_usage(op: &CommitOp) -> bool {
    use crate::shard::seal::SealCommit;
    match op {
        CommitOp::Append(r) => r.billing.is_some(),
        CommitOp::Seal(seal) => matches!(**seal, SealCommit::Purge(_) | SealCommit::Count(_)),
        _ => false,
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
