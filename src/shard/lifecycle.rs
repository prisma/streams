//! Required engine workers share the runtime supervisor's join authority.
use super::ShardEngine;
use crate::tasks::{Policy, TaskOutcome, TaskResult, TaskState, TaskSupervisor};
use std::{
    future::Future,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

const WORKER_GRACE: Duration = Duration::from_secs(5);
#[derive(Default)]
pub(super) struct EngineTasks {
    supervisor: TaskSupervisor,
    failure: Mutex<Option<&'static str>>,
}
impl EngineTasks {
    #[expect(
        clippy::let_underscore_must_use,
        reason = "EngineTasks::required; the supervisor rejects a spawn only while it is stopping, when no required role is owed; a rejected role has nothing left to run"
    )]
    pub(super) fn required(
        &self,
        engine: &Arc<ShardEngine>,
        role: &'static str,
        future: impl Future<Output = ()> + Send + 'static,
    ) {
        let guard = RequiredExit {
            engine: Arc::downgrade(engine),
            role,
        };
        let _ = self
            .supervisor
            .spawn(role, Policy::Critical, |_| async move {
                let _guard = guard;
                future.await;
                TaskResult::Done
            });
    }
    #[expect(
        clippy::unwrap_used,
        reason = "EngineTasks::failure; a poisoned failure slot may hold a half-recorded role; recovering it could report a role that never failed or hide one that did"
    )]
    pub(super) fn failure(&self) -> Option<&'static str> {
        *self.failure.lock().unwrap()
    }
    /// Whether a task of `role` is registered and still running.
    /// A worker that ends on its own (a split child's paced release, `transaction::pace`):
    /// whether it started (the supervisor refuses one while it stops).
    pub(super) fn transient(
        &self,
        role: &'static str,
        future: impl Future<Output = ()> + Send + 'static,
    ) -> bool {
        self.supervisor
            .spawn(role, Policy::Noncritical, |_| async move {
                future.await;
                TaskResult::Done
            })
            .is_ok()
    }
    pub(super) fn running(&self, role: &str) -> bool {
        self.supervisor
            .monitor()
            .snapshot()
            .iter()
            .any(|t| t.name == role && t.state == TaskState::Running)
    }
    #[expect(
        clippy::unwrap_used,
        reason = "EngineTasks::failed; a poisoned failure slot may hold a half-recorded role; recovering it could report a role that never failed or hide one that did"
    )]
    pub(super) fn failed(&self, role: &'static str) {
        self.failure.lock().unwrap().get_or_insert(role);
    }
    pub(super) fn begin_close(&self, db: Arc<slatedb::Db>, prefix: String) {
        let began = std::time::Instant::now();
        self.supervisor
            .begin_shutdown_with(WORKER_GRACE, "storage-close", async move {
                match super::storage_close::close_db(&db).await {
                    Ok(()) => {
                        late_close(&prefix, began.elapsed());
                        tracing::info!(shard = %prefix, "engine workers and store terminated");
                        TaskResult::Done
                    }
                    Err(shard) => TaskResult::Failed(format!("{prefix}: shard={shard}")),
                }
            });
    }
    pub(super) fn handle(&self) -> EngineShutdown {
        EngineShutdown(self.supervisor.clone())
    }
    #[cfg(test)]
    pub(super) async fn workers(&self, timeout: Duration) -> Result<(), String> {
        tokio::time::timeout(timeout, self.supervisor.workers_terminated())
            .await
            .map(|_| ())
            .map_err(|_| "engine workers still running; join authority retained".into())
    }
    #[cfg(test)]
    pub(super) fn task_handle_for_test(&self, role: &str) -> tokio::task::AbortHandle {
        self.supervisor.task_handle_for_test(role)
    }
    #[cfg(test)]
    pub(super) fn abort(&self, role: &str) -> tokio::task::AbortHandle {
        self.supervisor.abort_named(role)
    }
    /// Tests only: the engine's storage close FAILS. No store fault produces
    /// this (SlateDB retries its faults, and `close_db` settles Clean, Fenced
    /// and the refused close of a Db that had already failed), so the proof
    /// of what a failed close means installs one. The roles are aborted and
    /// joined as a real close would; the database stays open for the test.
    #[cfg(test)]
    pub(super) fn begin_failed_close_for_test(&self, error: &'static str) {
        self.supervisor
            .begin_shutdown_with(Duration::ZERO, "storage-close", async move {
                TaskResult::Failed(error.into())
            });
    }
}
/// A close that took `took`, past `EngineShutdown::LATE`, logs once when it lands (A78 (a),
/// GATE-DECISION-s22-join-2026-11-20 Addendum 155): its total and the bound. What it waited on is
/// `unknown`: the close cannot see SlateDB's GC pass or compactor (`DbStatus` exposes neither), so
/// a leg's store access log names the cause.
fn late_close(prefix: &str, took: Duration) {
    if took.saturating_sub(EngineShutdown::LATE).is_zero() {
        return;
    }
    let (total_ms, close_bound_ms) = (took.as_millis(), EngineShutdown::LATE.as_millis());
    let waited_on = "unknown";
    tracing::info!(shard = %prefix, total_ms, close_bound_ms, waited_on, "a late close landed");
}
/// Retains join authority and its report, without retaining engine caches.
#[derive(Clone)]
pub(crate) struct EngineShutdown(TaskSupervisor);
impl EngineShutdown {
    /// A close past this is late: the bound a planned move's close is held to (`fleet::handoff`'s
    /// step 5), past which the move is a takeover by fence.
    pub(crate) const LATE: Duration = Duration::from_millis(300);
    pub(crate) fn failure(&self) -> Option<String> {
        self.0.incomplete_shutdown_failure()
    }
    pub(crate) fn terminated(&self) -> bool {
        self.0.monitor().phase() == Some(crate::tasks::Phase::Stopped)
    }
    pub(crate) async fn wait(&self, timeout: Duration) -> Result<(), String> {
        self.settle(timeout).await.unwrap_or_else(|| {
            Err("engine shutdown still running; join authority retained".to_string())
        })
    }
    /// The close's joined report within `timeout`, or `None` while it is
    /// still closing. A report means the close is over: termination proved
    /// (`Ok`), or a close that failed for good (`Err` naming the roles). A
    /// failed close is final (item 38): its owner keeps the replacement fence
    /// and the readiness failure, and no later wait turns it into a close.
    /// Whether it settled and what it reported come from this one
    /// observation, never from two readings that a close can fall between.
    pub(crate) async fn settle(&self, timeout: Duration) -> Option<Result<(), String>> {
        let report = tokio::time::timeout(timeout, self.0.observe_shutdown())
            .await
            .ok()?;
        let failures: Vec<_> = report
            .outcomes
            .iter()
            .filter(|(_, outcome)| !matches!(outcome, TaskOutcome::Finished))
            .map(|(role, outcome)| format!("{role}: {outcome:?}"))
            .collect();
        Some(if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("; "))
        })
    }
}
struct RequiredExit {
    engine: Weak<ShardEngine>,
    role: &'static str,
}
impl Drop for RequiredExit {
    fn drop(&mut self) {
        if let Some(engine) = self.engine.upgrade()
            && !engine.is_closed()
        {
            engine.tasks.failed(self.role);
            engine.begin_close();
        }
    }
}
