//! Queue operations (docs/OBSERVABILITY-BILLING.md §4.6, edge change #325):
//! all a project is billed for its native queues. A request's are metered as
//! its operation answers (`QueueMeter`). A message that expires unread ends in
//! the shard's sweep, which no request asks for: the sweeper notes what it
//! ended for the project the queue's state row names, in its engine
//! (`shard::layout::swept_ops`), and each usage drain meters it
//! (`meter_swept`).
use std::sync::Arc;

use super::{AppState, BillingIdentity, RowDelta};
use crate::billing_service::BillingService;
use crate::registry::StreamDesc;

fn delta(ops: u64) -> RowDelta {
    RowDelta {
        queue_operations: ops,
        ..RowDelta::default()
    }
}

/// Meters the queue operations of a queue's requests to its project.
#[derive(Clone)]
pub(crate) struct QueueMeter {
    auth: Arc<crate::auth::AuthService>,
    billing: BillingService,
}

impl QueueMeter {
    pub(crate) fn new(state: &AppState) -> Self {
        Self {
            auth: state.auth.clone(),
            billing: state.billing.clone(),
        }
    }

    /// Meter `ops` queue operations of the queue `desc` describes.
    pub(crate) fn meter(&self, desc: &StreamDesc, ops: u64) {
        if ops == 0 {
            return;
        }
        if let Some(project) = super::billed_to(&self.auth, desc) {
            self.billing.meter_read(&project, delta(ops));
        }
    }
}

/// Meter what the open shards' sweeps did since the last drain. With no wait
/// between the take and the metering, a drain that is cut loses none.
pub(super) fn meter_swept(state: &AppState) {
    for engine in state.shards.engines() {
        for (project, ops) in engine.swept_ops().take() {
            let container_id = project.as_str().to_owned();
            let project = BillingIdentity { container_id };
            state.billing.meter_read(&project, delta(ops));
        }
    }
}
