//! A native queue's sealed pages, read outside the committer (S3b-DESIGN
//! §6.2). Once a seal takes a queue's pages the committer holds none of
//! them, and no store read for a queue body runs in the committer: a
//! claim's handler and the sweeper read the pages they may need through the
//! stream read path (the one production read path, G2) and pass them in
//! their operation. The committer serves those
//! at or past its own frontier, which only moves on, and drops the rest.
use bytes::Bytes;

use super::super::{Deliver, RingScan, ShardEngine};
use crate::native_queue::keys;
use crate::native_queue::rows::StateRow;

impl ShardEngine {
    /// The queue stream's sealed boundary as the committer applies it.
    pub(crate) async fn queue_sealed_boundary(&self, hash: [u8; 16]) -> Result<u64, String> {
        let handle = self.stream_handle(hash).await.map_err(|e| e.to_string())?;
        let st = handle
            .state
            .lock()
            .map_err(|_| "a queue stream's state is poisoned".to_owned())?;
        Ok(st.applied.absorbed)
    }

    /// The sealed pages of the queue `hash` from its frontier up to its
    /// stream's sealed boundary, at most `max_bytes` of them (the page that
    /// reaches them is kept), as `(offset, page)`, and that boundary. Nothing
    /// is read while the frontier is unsealed: the committer holds those pages.
    pub(crate) async fn prepare_queue_pages(
        &self,
        hash: [u8; 16],
        max_bytes: usize,
    ) -> Result<(Vec<(u64, Bytes)>, u64), String> {
        let sealed = self.queue_sealed_boundary(hash).await?;
        if sealed == 0 {
            return Ok((Vec::new(), 0));
        }
        let handle = self.stream_handle(hash).await.map_err(|e| e.to_string())?;
        let start = match handle.native_frontier() {
            Some(frontier) => Some(frontier),
            None => self.queue_frontier(hash).await?,
        };
        let Some(start) = start else {
            return Ok((Vec::new(), sealed));
        };
        if start >= sealed {
            return Ok((Vec::new(), sealed));
        }
        let window = RingScan {
            from: start,
            to: sealed,
            max_bytes,
        };
        let read = self
            .read_stream_window(&handle, window, None, Deliver::Durable)
            .await
            .map_err(|e| format!("{e:?}"))?;
        let pages = read
            .frames
            .iter()
            .map(|slice| (slice.first(), slice.page().raw().clone()))
            .collect();
        Ok((pages, sealed))
    }

    /// The queue's frontier as its state row has it, `None` for a queue
    /// without one. It only moves on, so an older row's starts a preparation no
    /// later than the committer's own and the committer drops what it has
    /// passed.
    async fn queue_frontier(&self, hash: [u8; 16]) -> Result<Option<u64>, String> {
        let raw = self.db.get(keys::state(&hash)).await;
        let raw = raw.map_err(|e| e.to_string())?;
        raw.map(|raw| StateRow::decode(&raw).map(|state| state.frontier))
            .transpose()
    }
}
