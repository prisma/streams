//! What the shard's sweeps owe the bill (edge change #325): the queue
//! operations of the messages they ended, by the project their queue's state
//! row names, until the usage drain meters them (`billing::queue_ops`). Kept
//! in memory only, as a request's own metering is until the drain spools it.
use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use crate::tenant::ProjectId;

#[derive(Default)]
pub(crate) struct SweptOps {
    /// Each change is one entry's, so a poisoned map is whole.
    ops: Mutex<HashMap<ProjectId, u64>>,
}

impl SweptOps {
    /// Count `ops` queue operations for `project`.
    pub(crate) fn note(&self, project: &ProjectId, ops: u64) {
        let mut noted = self.ops.lock().unwrap_or_else(PoisonError::into_inner);
        let of_project = noted.entry(project.clone()).or_default();
        *of_project = of_project.saturating_add(ops);
    }

    /// Take everything noted.
    pub(crate) fn take(&self) -> HashMap<ProjectId, u64> {
        std::mem::take(&mut *self.ops.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl crate::shard::ShardEngine {
    pub(crate) fn swept_ops(&self) -> &SweptOps {
        &self.layout.swept_ops
    }
}
