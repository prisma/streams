//! Parent teardown and child opening during split publish.
//!
//! Under a 1 GiB cell, keeping the ~300 MiB frozen parent open while a child
//! opens spikes RSS past the admission shed line. When no held appends need
//! forwarding (`splitting || queued_ops == 0`), we release the barrier with a
//! non-opening reroute, retire and settle the parent, clear its caches, drop
//! its [`Arc<ShardEngine>`] and reclaim allocator pages *before* installing the
//! new topology and opening the children. When held appends are parked behind
//! the barrier (`!splitting && queued_ops > 0`), we still clear the parent's
//! resident handles and tail ring and collect allocator pages before opening
//! children, keeping the parent open until the held appends drain.

use std::sync::Arc;
use std::time::Duration;

use crate::shard::ShardEngine;
use crate::shard_directory::{Adoption, RetirementReason, ShardDirectory};

/// How long split publish waits for the retired parent's workers and SlateDB
/// close to settle before opening the children.
const PARENT_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Whether the parent can be retired, closed and dropped before installing the
/// new topology and opening the children: either the barrier hold already
/// expired (`splitting`, so held appends were/are rejected) or no operations
/// are queued behind the barrier.
pub(super) fn early_retire_eligible(parent: &ShardEngine) -> bool {
    parent.gc_state().gate.splitting() || parent.queued_ops() == 0
}

/// Request a mimalloc collection round and run it on every worker of both the
/// service and SlateDB runtimes so freed parent pages return to the OS before
/// child opens allocate.
pub(super) async fn collect_allocator_pages() {
    crate::bootstrap::idle::collect_allocator_pages().await;
}

/// Release the barrier with a non-opening reroute, retire and settle `parent`,
/// clear its caches, drop `parent`, and reclaim allocator pages before the
/// children open.
pub(super) async fn retire_before_open(
    dir: &ShardDirectory,
    parent: Arc<ShardEngine>,
    op_id: &str,
    retire: impl FnOnce(super::super::gate::Reroute),
) {
    let nowhere: super::super::gate::Reroute =
        Arc::new(|_| Box::pin(futures_util::future::ready(None)));
    retire(nowhere);
    dir.retire(&parent.prefix, RetirementReason::Split, |_, _| true);
    let settled = parent.shutdown_handle().settle(PARENT_CLOSE_TIMEOUT).await;
    if let None | Some(Err(_)) = settled {
        tracing::warn!(
            op_id,
            shard = %parent.prefix,
            "split parent close did not settle cleanly before child open"
        );
    }
    parent.release_split_memory(settled.is_some());
    drop(parent);
    dir.topology_ops().release_split_caches(op_id).await;
    collect_allocator_pages().await;
}

/// Open the children this instance owns in parallel, recording each open's
/// duration in `phases`. A child that fails to open opens on its next request.
pub(super) async fn open_children(
    dir: &ShardDirectory,
    children: &[super::Child],
    birth: Option<&super::Birth>,
    op_id: &str,
    phases: &super::Phases,
) -> Vec<(String, u32, Arc<ShardEngine>)> {
    let opens = children
        .iter()
        .filter(|child| birth.is_none_or(|b| b.is_mine(&child.prefix)))
        .map(|child| async move {
            let _reason = dir.open_reason(
                &child.prefix,
                crate::sharddir::open_reason::OpenReason::SplitChild,
            );
            let opening = std::time::Instant::now();
            let engine = dir.resolve_leaf(&child.prefix, Adoption::Internal).await;
            phases.record(&format!("open {}", child.prefix), opening.elapsed());
            let engine = engine.map_err(|e| format!("open {}: {e:?}", child.prefix))?;
            Ok::<_, String>((child.prefix.clone(), child.home, engine))
        });
    let mut opened = Vec::with_capacity(children.len());
    for open in futures_util::future::join_all(opens).await {
        match open {
            Ok(child) => opened.push(child),
            Err(error) => tracing::warn!(op_id, "a published split's child did not open: {error}"),
        }
    }
    opened
}
