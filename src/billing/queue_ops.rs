//! Queue operations (docs/OBSERVABILITY-BILLING.md §4.6, edge change #325):
//! all a project is billed for its native queues. A request's are metered as
//! its operation answers (`QueueMeter`). A message that expires unread ends in
//! the shard's sweep, which no request asks for and whose rows name the
//! project only by a digest: the sweeper notes what it ended in its engine
//! (`shard::layout::swept_ops`), and each usage drain finds the
//! project and meters it (`meter_swept`).
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use super::{AppState, BillingIdentity, RowDelta};
use crate::billing_service::BillingService;
use crate::native_queue::keys::container_key;
use crate::registry::StreamDesc;
use crate::tenant::ProjectId;

/// The projects named at once. Past it all are forgotten, and the next sweep
/// of a forgotten one costs a listing.
const MAX_NAMES: usize = 65_536;

/// The projects this instance metered queue operations of, by the key their
/// queues' rows hold: where a sweep's container is found without the store.
#[derive(Default)]
pub(crate) struct ContainerNames {
    names: Mutex<HashMap<[u8; 16], ProjectId>>,
}

impl ContainerNames {
    fn learn(&self, container: [u8; 16], project: &ProjectId) {
        let mut names = self.names.lock().unwrap_or_else(PoisonError::into_inner);
        if names.contains_key(&container) {
            return;
        }
        if names.len() >= MAX_NAMES {
            names.clear();
        }
        names.insert(container, project.clone());
    }

    fn name(&self, container: &[u8; 16]) -> Option<ProjectId> {
        let names = self.names.lock().unwrap_or_else(PoisonError::into_inner);
        names.get(container).cloned()
    }
}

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
        let Some(project) = super::billed_to(&self.auth, desc) else {
            return;
        };
        let container = container_key(desc.project_id.as_str());
        self.billing.containers().learn(container, &desc.project_id);
        self.billing.meter_read(&project, delta(ops));
    }
}

/// Meter what the open shards' sweeps did since the last drain. A container no
/// request named yet is looked up in the catalog, all of them in one listing;
/// when the store fails, its operations stay noted for the next drain. The
/// notes are taken only once their projects are known, with no wait between, so
/// a drain that is cut loses none.
pub(super) async fn meter_swept(state: &AppState) {
    let names = state.billing.containers();
    let engines = state.shards.engines();
    let swept = engines.iter().flat_map(|e| e.swept_ops().containers());
    let unknown: BTreeSet<_> = swept.filter(|c| names.name(c).is_none()).collect();
    let mut listed = false;
    if !unknown.is_empty() {
        match state.registry.projects_of(&unknown).await {
            Ok(found) => {
                listed = true;
                for (container, project) in &found {
                    names.learn(*container, project);
                }
            }
            Err(error) => {
                tracing::warn!("swept queue operations wait for their projects' names: {error}");
            }
        }
    }
    for engine in engines {
        for (container, ops) in engine.swept_ops().take() {
            if let Some(project) = names.name(&container) {
                let container_id = project.as_str().to_owned();
                let project = BillingIdentity { container_id };
                state.billing.meter_read(&project, delta(ops));
            } else if listed && unknown.contains(&container) {
                tracing::warn!(shard = %engine.prefix, ops, "a queue swept of no project in the catalog");
            } else {
                engine.swept_ops().note(container, ops);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ContainerNames, MAX_NAMES};
    use crate::tenant::ProjectId;

    /// Names are bounded: the one past the bound starts them over, and one
    /// known already never does.
    #[test]
    fn at_most_the_bound_of_names_is_remembered() {
        let names = ContainerNames::default();
        let project = ProjectId::new("proj-a").unwrap();
        let key = |n: usize| u128::try_from(n).unwrap().to_be_bytes();
        for n in 0..MAX_NAMES {
            names.learn(key(n), &project);
        }
        names.learn(key(0), &project);
        let known = |n: usize| names.name(&key(n)).is_some();
        assert_eq!((known(0), known(MAX_NAMES - 1)), (true, true));
        names.learn(key(MAX_NAMES), &project);
        assert_eq!((known(0), known(MAX_NAMES)), (false, true));
    }
}
