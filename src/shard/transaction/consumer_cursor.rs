//! Consumer cursors in the commit path: a checkpoint reads the consumer's
//! row, applies itself to it and stages the row it leaves, so racing
//! checkpoints of one consumer serialize here and exactly one creates it.
//! An operation touches no stream handle: it moves nothing a reader waits on.
use super::{AppendErr, CommitOp, CommitTransaction, CursorReq, ShardEngine};
use crate::consumer_cursor::{ConsumerCursor, CursorOp, CursorOut, key};
use futures_util::StreamExt;
use std::collections::{HashMap, HashSet};

/// The consumer rows a group reads, by stored key: each as the operation
/// before left it. A row that failed to load refuses its operations alone.
#[derive(Default)]
pub(super) struct CursorRows(HashMap<Vec<u8>, StoredRow>);

type StoredRow = Result<Option<ConsumerCursor>, AppendErr>;

impl CursorRows {
    /// The row of every consumer `ops` name, as the groups before this one
    /// left it, read together: the shard's one serial commit path waits for
    /// the slowest read, not for their sum.
    pub(super) async fn read(engine: &ShardEngine, ops: &[CommitOp], at_once: usize) -> Self {
        let keys: HashSet<Vec<u8>> = ops
            .iter()
            .filter_map(|op| match op {
                CommitOp::Cursor(r) => Some(key(&r.hash, &r.consumer)),
                _ => None,
            })
            .collect();
        let reads = futures_util::stream::iter(keys).map(|key| async move {
            let row = stored_row(engine, &key).await;
            (key, row)
        });
        Self(reads.buffer_unordered(at_once).collect().await)
    }
}

async fn stored_row(engine: &ShardEngine, key: &[u8]) -> StoredRow {
    #[cfg(test)]
    crate::shard::test_support::held_consumer_read(&engine.prefix).await;
    let failed = |e: slatedb::Error| AppendErr::Internal(e.to_string());
    let Some(raw) = engine.db.get(key).await.map_err(failed)? else {
        return Ok(None);
    };
    let corrupt = || AppendErr::Internal("corrupt consumer row".to_owned());
    ConsumerCursor::decode(&raw).ok_or_else(corrupt).map(Some)
}

impl CommitTransaction<'_> {
    /// Stage one consumer operation on its row, which the group read.
    pub(super) fn cursor(&mut self, req: CursorReq) {
        #[cfg(test)]
        self.client_append_hashes.insert(req.hash);
        let key = key(&req.hash, &req.consumer);
        let unread = || Err(AppendErr::Internal("consumer row not read".to_owned()));
        let stored = self.rows.cursors.0.remove(&key).unwrap_or_else(unread);
        let staged = stored.map(|row| self.stage_cursor(&key, row, req.op));
        let (left, out) = match staged {
            Ok((left, out)) => (Ok(left), Ok(out)),
            Err(e) => (Err(e.clone()), Err(e)),
        };
        self.rows.cursors.0.insert(key, left);
        self.effects.cursor_acks.push((req.resp, out));
    }

    /// The row `op` leaves, and its answer. A row of another incarnation is
    /// absent: a delete leaves it, and a checkpoint replaces it as a creation.
    fn stage_cursor(
        &mut self,
        key: &[u8],
        stored: Option<ConsumerCursor>,
        op: CursorOp,
    ) -> (Option<ConsumerCursor>, CursorOut) {
        let epoch = op.epoch();
        let live = stored.filter(|row| row.epoch == epoch);
        let created = live.is_none();
        match op {
            CursorOp::Delete { .. } if created => (None, CursorOut::Missing),
            CursorOp::Delete { .. } => {
                self.batch.delete(key);
                self.extra_writes = true;
                (None, CursorOut::Deleted)
            }
            CursorOp::Put(checkpoint) => {
                let Some(row) = ConsumerCursor::checkpointed(live.clone(), checkpoint) else {
                    return (live, CursorOut::WrongKey);
                };
                self.batch.put(key, row.encode());
                self.extra_writes = true;
                (Some(row.clone()), CursorOut::Written { row, created })
            }
        }
    }
}
