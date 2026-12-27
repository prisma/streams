//! What the shard's sweeps owe the bill (edge change #325): the queue
//! operations of the messages they ended, by the container of the queue's
//! rows, until the usage drain meters them (`billing::queue_ops`). Kept in
//! memory only, as a request's own metering is until the drain spools it.
use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

#[derive(Default)]
pub(crate) struct SweptOps {
    /// By `native_queue::keys::container_key`. Each change is one entry's, so
    /// a poisoned map is whole.
    ops: Mutex<BTreeMap<[u8; 16], u64>>,
}

impl SweptOps {
    fn ops(&self) -> MutexGuard<'_, BTreeMap<[u8; 16], u64>> {
        self.ops.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Count `ops` queue operations for `container`.
    pub(crate) fn note(&self, container: [u8; 16], ops: u64) {
        let mut noted = self.ops();
        let of_container = noted.entry(container).or_default();
        *of_container = of_container.saturating_add(ops);
    }

    /// The containers something is noted for.
    pub(crate) fn containers(&self) -> Vec<[u8; 16]> {
        self.ops().keys().copied().collect()
    }

    /// Take everything noted.
    pub(crate) fn take(&self) -> BTreeMap<[u8; 16], u64> {
        std::mem::take(&mut *self.ops())
    }
}

impl crate::shard::ShardEngine {
    pub(crate) fn swept_ops(&self) -> &SweptOps {
        &self.layout.swept_ops
    }
}
