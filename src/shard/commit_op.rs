//! The committer's operations: every write a shard serializes.
use super::*;

#[expect(
    clippy::large_enum_variant,
    reason = "CommitOp; the append variant carries the request body and reply inline so the committer queue moves one allocation per op; boxing it would add a heap hop to the hottest path"
)]
pub(crate) enum CommitOp {
    Append(AppendReq),
    /// Close without payload, encryption key, producer lane, or billing placeholders.
    Close(CloseReq),
    /// Queue-ordered takeover barrier without meaningless append fields.
    SealFence(SealFenceReq),
    /// A stream consumer's checkpoint or deletion (`consumer_cursor`):
    /// serialized with appends, durable at the watermark like everything else.
    Cursor(CursorReq),
    /// Native queue operation (docs/QUEUES-DESIGN.md): serialized with
    /// appends, durable at the watermark like everything else.
    NativeQueue {
        hash: [u8; 16],
        op: crate::native_queue::NqOp,
        resp: oneshot::Sender<crate::native_queue::NqResult>,
    },
    /// A seal's commit (layout 6, `shard::seal`): several streams'
    /// boundary moves, their pending rows' remainders and the seal's
    /// directory and refcount rows, staged against the live tails or
    /// refused whole.
    Seal(Box<crate::shard::seal::SealCommit>),
}
