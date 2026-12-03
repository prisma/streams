//! The shard directory (WP-02 / PR 6-A): the topology prefixes, the
//! serving map, the single-flight open gate and the ownership policy
//! behind narrow methods — extracted from `http::AppState`, which had
//! been the service locator for shard state. Resolution policy lives
//! here, transport-neutral; the HTTP adapter maps `ResolveError` in one
//! place.

use std::collections::HashMap;
use std::sync::{Arc, RwLock, Weak};
use std::time::Duration;

use crate::shard::ShardEngine;
#[cfg(test)]
#[cfg(test)]
use crate::sharddir::OpenFn;
use crate::sharddir::open_reason::{OpenReason, OpenWaiters, Waiting};
use crate::sharddir::supersede::Supersession;
use crate::sharddir::{EngineIncarnation, OpenGate, OpenOutcome};

/// How a resolution counts for sweep custody (R29).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Adoption {
    /// Customer traffic: stamps the adoption sequence, revoking any
    /// sweep custody so the scheduler cannot close the engine under it.
    External,
    /// Internal maintenance (scaler, tombstone walk): never stamps — an
    /// internal touch must not leak the engine out of the rotation.
    Internal,
}

/// Why a shard could not be resolved here. Transport-neutral: the HTTP
/// adapter maps these to 409/503/500 in exactly one place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResolveError {
    /// The ring assigns the shard to `owner`; the caller redirects there
    /// (a stale router must correct itself, never fence the owner).
    NotOwner {
        prefix: String,
        owner: String,
    },
    /// An open is in flight or held off; retry after `retry_after_secs`.
    Opening {
        prefix: String,
        code: &'static str,
        retry_after_secs: u64,
    },
    OpenFailed {
        prefix: String,
        error: String,
    },
}

/// Why a shard is being retired. Recorded on the retirement so the reason a
/// prefix went cold is visible where the decision was made, and judged by
/// the gate's anti-flap ledger: an engine moved or evicted while young is a
/// strike; a sweep release or a shutdown is not (`sharddir::holdoff`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RetirementReason {
    /// The ring moved the shard to another instance.
    OwnershipMoved,
    /// The fleet loop is handing the shard over.
    FleetEviction,
    /// The billing sweep is releasing an engine it opened.
    SweepEviction,
    /// A newer topology no longer has the shard's prefix as a leaf (S4-DESIGN §3.2).
    Split,
    /// The runtime (or a test rig) is going away. Production shutdown
    /// closes engines through the supervisor today; the rigs retire
    /// explicitly, which is the same protocol.
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "Shutdown; production closes engines through the supervisor and only the rigs retire explicitly; the variant stays so both protocols are one enum"
        )
    )]
    Shutdown,
    /// An operator asked for the shard's open indexes to be repaired: the next open recomputes
    /// them from every tail (edge change #245).
    IndexRepair,
    /// A planned move handed the shard off giver first (F6): no holdoff, no strike.
    PlannedMove,
}

impl RetirementReason {
    fn as_str(self) -> &'static str {
        match self {
            RetirementReason::OwnershipMoved => "ownership moved",
            RetirementReason::FleetEviction => "fleet eviction",
            RetirementReason::SweepEviction => "sweep eviction",
            RetirementReason::Split => "split",
            RetirementReason::Shutdown => "shutdown",
            RetirementReason::IndexRepair => "index repair",
            RetirementReason::PlannedMove => "planned move",
        }
    }
}

pub(crate) enum RetireOutcome {
    /// Removed from the serving map, the holdoff armed and the engine
    /// closed. The engine is returned only so the caller can OBSERVE
    /// it — its lifecycle is already settled — which is why production
    /// callers ignore it and the proofs assert on it.
    Retired(
        #[cfg_attr(
            not(test),
            allow(
                dead_code,
                reason = "Retired; production callers ignore the retired engine because its lifecycle is settled; the proofs assert on it"
            )
        )]
        Arc<ShardEngine>,
    ),
    /// The decision declined: the SAME engine was reinstated under the
    /// same guard — no observable empty-slot window existed.
    Kept,
    /// Nothing was resident under that prefix.
    Absent,
}

/// The shard directory: the topology prefixes, the serving map, the
/// single-flight open gate and the ownership policy, behind narrow
/// methods. Resolution policy (possession yields to the ring, external
/// adoption stamps under the READ guard or at the open's publication,
/// single-flight bounded opens) lives here; no caller reaches the map.
#[derive(Clone)]
pub(crate) struct ShardDirectory {
    inner: Arc<DirInner>,
}

struct DirInner {
    /// The topology as this instance routes by, swapped whole (`install`).
    topology: RwLock<Arc<crate::topology::model::Snapshot>>,
    /// One on-demand topology revalidation at a time (`forward::catch_up`).
    revalidation: tokio::sync::Mutex<()>,
    /// Serving map. Created HERE, together with the gate that inserts
    /// into it (PR 6.1-B): no constructor can give the directory and its
    /// gate different maps.
    shards: crate::sharddir::ServingMap,
    gate: OpenGate,
    /// Whether a newer boot superseded this process, and its checker's wake
    /// (#179, `sharddir::supersede`).
    supersession: Arc<Supersession>,
    ownership: crate::ownership::OwnershipService,
    /// How long a request waits on an in-flight open before a retryable
    /// refusal.
    open_wait: Duration,
    /// The way to this instance's topology loop (`topology::ops`).
    topology_ops: crate::topology::ops::Handle,
    /// The prefixes a planned move holds (F6, `sharddir::handoff`).
    handoffs: Arc<crate::sharddir::handoff::Handoffs>,
    /// The reasons of the callers waiting on each open (A120, `sharddir::open_reason`).
    waiters: Arc<OpenWaiters>,
}

/// The two open timings the directory's gate applies: the ceiling on
/// one open attempt, and how long a request waits on an in-flight open
/// before a retryable refusal.
#[derive(Clone, Copy, Debug)]
pub(crate) struct OpenTiming {
    pub open_deadline: Duration,
    pub open_wait: Duration,
}

/// PR 6.1-B: the ONE capability an opener gets from the directory — to
/// report that the engine of a given incarnation closed. It reaches the
/// directory's internals weakly and nothing else: an opener cannot see
/// the runtime, only tell its directory that a resident is gone.
#[derive(Clone)]
pub(crate) struct ShardCloseNotifier {
    inner: Weak<DirInner>,
}

impl ShardCloseNotifier {
    /// The engine of `incarnation` closed. Evicts it from the serving
    /// map and arms the anti-flap holdoff — only if it is still the
    /// resident; a late notification for a replaced engine is ignored.
    /// An eviction is an engine death (a fence or a fatal fault), so it also
    /// wakes the supersession checker; a retirement never reaches here.
    /// Returns whether it evicted.
    pub(crate) fn closed(&self, prefix: &str, incarnation: EngineIncarnation) -> bool {
        let Some(dir) = self.inner.upgrade() else {
            return false;
        };
        handoff::judge_fence(&dir, prefix, incarnation);
        let evicted = dir.gate.notify_closed(prefix, incarnation);
        if evicted {
            dir.supersession.engine_died();
        }
        evicted
    }
}

impl ShardDirectory {
    /// Why this runtime's shards cannot serve: a supersession first, then
    /// the gate's own reasons.
    pub(crate) fn unready_reason(&self) -> Option<String> {
        self.inner
            .supersession
            .unready_reason()
            .or_else(|| self.inner.gate.unready_reason())
    }

    /// This directory's supersession (#179): its checker's wake and its yield.
    pub(crate) fn supersession(&self) -> Arc<Supersession> {
        self.inner.supersession.clone()
    }

    /// Build the directory, its serving map and its open gate together.
    /// `opener` receives the close notifier it must wire into every
    /// engine it produces; it captures nothing else of the runtime.
    #[cfg(test)]
    pub(crate) fn new(
        shards: impl Into<crate::topology::model::ShardSet>,
        ownership: crate::ownership::OwnershipService,
        timing: OpenTiming,
        opener: impl FnOnce(ShardCloseNotifier) -> OpenFn,
    ) -> Self {
        let opener = |notifier| crate::sharddir::LogOpener::from(opener(notifier)).0;
        Self::new_at(shards, ownership, timing, opener)
    }

    /// `new`, with an opener handed each log's path in the topology (production's, S4 route A).
    pub(crate) fn new_at(
        shards: impl Into<crate::topology::model::ShardSet>,
        ownership: crate::ownership::OwnershipService,
        timing: OpenTiming,
        opener: impl FnOnce(ShardCloseNotifier) -> crate::sharddir::OpenAt,
    ) -> Self {
        let topology = RwLock::new(Arc::new(crate::topology::model::Snapshot {
            shards: shards.into(),
            etag: None,
            installed_at: None,
        }));
        let inner = Arc::new_cyclic(|weak: &Weak<DirInner>| {
            let shards: crate::sharddir::ServingMap = Arc::new(RwLock::new(HashMap::new()));
            let notifier = ShardCloseNotifier {
                inner: weak.clone(),
            };
            let topology_of = weak.clone();
            let snapshot: crate::topology::fence::SnapshotFn = Arc::new(move || {
                let inner = topology_of.upgrade()?;
                let snapshot = inner
                    .topology
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                Some(snapshot.clone())
            });
            let waiters = Arc::new(OpenWaiters::default());
            let opener =
                crate::topology::fence::fenced(opener(notifier).into(), snapshot, waiters.clone());
            let gate = OpenGate::new(shards.clone(), opener, timing.open_deadline);
            DirInner {
                topology,
                revalidation: tokio::sync::Mutex::new(()),
                shards,
                supersession: Arc::new(Supersession::new(gate.clone())),
                gate,
                ownership,
                open_wait: timing.open_wait,
                topology_ops: crate::topology::ops::Handle::default(),
                handoffs: Arc::default(),
                waiters,
            }
        });
        Self { inner }
    }

    /// The close capability for engines opened outside the opener
    /// (tests, adoption paths).
    #[cfg(test)]
    pub(crate) fn close_notifier(&self) -> ShardCloseNotifier {
        ShardCloseNotifier {
            inner: Arc::downgrade(&self.inner),
        }
    }

    /// Tests only: the resident's incarnation and a holdoff reset.
    #[cfg(test)]
    pub(crate) fn resident_incarnation(&self, prefix: &str) -> Option<EngineIncarnation> {
        self.inner.gate.resident_incarnation(prefix)
    }

    #[cfg(test)]
    pub(crate) fn clear_holdoff(&self, prefix: &str) {
        self.inner.gate.clear_holdoff(prefix)
    }

    /// Tests only: one prefix's gate and resident, for a stall report.
    #[cfg(test)]
    pub(crate) fn describe_for_test(&self, prefix: &str) -> String {
        self.inner.gate.describe_for_test(prefix)
    }

    /// Tests only: this directory's open gate, so the lock-order proof
    /// can reach the forced-interleaving park.
    #[cfg(test)]
    pub(crate) fn gate_for_tests(&self) -> crate::sharddir::OpenGate {
        self.inner.gate.clone()
    }

    /// The way to this instance's topology loop (`topology::ops`): splits start through it.
    pub(crate) fn topology_ops(&self) -> &crate::topology::ops::Handle {
        &self.inner.topology_ops
    }

    /// The topology this instance routes by: its shard prefixes, homes and version, and the
    /// ETag it was read under. A later `install` swaps it whole; a holder keeps its own.
    pub(crate) fn prefixes(&self) -> Arc<crate::topology::model::Snapshot> {
        // A poisoned lock still holds a whole snapshot: the swap is one assignment.
        let held = self.inner.topology.read();
        held.unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The lock that coalesces on-demand revalidations to one read in flight.
    pub(crate) fn revalidation(&self) -> &tokio::sync::Mutex<()> {
        &self.inner.revalidation
    }

    /// The prefix a route hash lands in.
    pub(crate) fn prefix_for(&self, hash: &[u8; 16]) -> String {
        crate::registry::shard_for_hash(&self.prefixes(), hash)
    }

    /// Install `shards`, read under `etag` at `now`, unless it is older than the snapshot held
    /// (a version never goes back). The version's install instant is kept across a re-read of
    /// the same version and set by a newer one. The engines of prefixes that are no longer
    /// leaves are retired (`RetirementReason::Split`). Returns whether it installed.
    pub(crate) fn install(
        &self,
        shards: crate::topology::model::ShardSet,
        etag: Option<String>,
        now: crate::runtime::MonotonicNow,
    ) -> bool {
        let gone: Vec<String> = {
            let mut held = self
                .inner
                .topology
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if shards.version < held.shards.version {
                return false;
            }
            let gone = held
                .shards
                .leaves
                .keys()
                .filter(|p| !shards.leaves.contains_key(*p))
                .cloned()
                .collect();
            let installed_at = match held.installed_at {
                Some(at) if held.shards.version == shards.version => Some(at),
                _ => Some(now),
            };
            *held = Arc::new(crate::topology::model::Snapshot {
                shards,
                etag,
                installed_at,
            });
            gone
        };
        // A parent its split holds parked is retired by the split, after its release re-routes the
        // operations it holds.
        let unparked = |engine: &Arc<ShardEngine>, _| !engine.gc_state().gate.parked();
        for prefix in gone {
            self.retire(&prefix, RetirementReason::Split, unparked);
        }
        true
    }

    /// Whether the fleet loop has published a ring, of any size: this
    /// server coordinates with a fleet, so a route the topology mints may
    /// land on a shard another server owns, now or once the ring grows.
    /// Fleet off (and a fleet server before its first complete pass)
    /// publishes none.
    pub(crate) fn ring_published(&self) -> bool {
        !self.inner.ownership.ring_active().is_empty()
    }

    /// Shard engine for `hash`, opening the shard log on first use (which
    /// fences any previous owner). Possession yields to the ring: an
    /// engine this instance still holds for a shard the ring moved away
    /// is closed and the caller redirected, never served from a view
    /// frozen at the fence point. A shard that was just fenced away is
    /// held off (anti-flap while the router converges).
    #[expect(
        clippy::unwrap_used,
        reason = "ShardDirectory::resolve; a poisoned serving map may hold a partially inserted or removed resident; recovering it could route requests to an engine that was never installed or was already retired"
    )]
    pub(crate) async fn resolve(
        &self,
        hash: &[u8; 16],
        adoption: Adoption,
    ) -> Result<Arc<ShardEngine>, ResolveError> {
        let prefix = self.prefix_for(hash);
        let foreign = self.owner_after_handoff(&prefix).await;
        let external = adoption == Adoption::External;
        if let Some(e) = {
            let guard = self.inner.shards.read().unwrap();
            let e = guard.get(&prefix).map(|r| r.engine.clone());
            // R29 custody: EXTERNAL resolution stamps the adoption
            // sequence and revokes any sweep custody, INSIDE the read
            // guard — the scheduler's close takes the write lock
            // first, so every resolution that could still hold this
            // engine is visible to the close's re-check.
            if external && let Some(ref e) = e {
                crate::billing::stamp_external(e);
            }
            e
        } {
            if foreign.is_none() {
                return Ok(e);
            }
            // Possession must yield to the ring (fleet2 leg C: a scan
            // snapshot froze a live segment at 252 of 510 records).
            self.retire(&prefix, RetirementReason::OwnershipMoved, |_, _| true);
        }
        // R2/R3: only the ring owner may claim a shard.
        if let Some(owner) = foreign {
            return Err(ResolveError::NotOwner { prefix, owner });
        }
        // Single-flight open with a bounded wait. A slow WAL replay
        // continues in its own task regardless of what this request does
        // — the caller only ever gets a retryable refusal, never the
        // power to abandon or duplicate an open (the eu-central-1 storm).
        // R29: a customer who joins (or races) an open the sweep started is
        // adopted at its publication (`sharddir::adoption`).
        match self
            .open_viewed(&prefix, self.inner.open_wait, external)
            .await
        {
            OpenOutcome::Ready(engine) => Ok(engine),
            OpenOutcome::Wait {
                code,
                retry_after_secs,
            } => Err(ResolveError::Opening {
                prefix,
                code,
                retry_after_secs,
            }),
            OpenOutcome::Failed(error) => Err(ResolveError::OpenFailed { prefix, error }),
        }
    }

    /// Open (or join the single-flight open of) `prefix` with an explicit
    /// patience — the fleet's eager move-in, the sweep's discovery and the
    /// beat's open of a live intent's source, which honor the same holdoffs
    /// as the request path. A prefix that is no leaf of the installed
    /// topology is never opened here (#251 amendment R3-d): it answers
    /// `not_a_leaf` at once, starting no open, arming no holdoff and taking no
    /// strike, and opens on a later call once an install makes it a leaf. A
    /// fleet instance whose view names no member opens nothing either (edge
    /// change #263): it answers `no_ring_view` the same way.
    pub(crate) async fn open_or_wait(&self, prefix: &str, wait: Duration) -> OpenOutcome {
        if !self.prefixes().shards.leaves.contains_key(prefix) {
            return OpenOutcome::Wait {
                code: "not_a_leaf",
                retry_after_secs: 1,
            };
        }
        let _eager = self.open_reason(prefix, OpenReason::Eager);
        self.open_viewed(prefix, wait, false).await
    }

    /// Register `reason` as a reason to open `prefix` while the returned guard lives: an open that
    /// starts meanwhile names the most specific reason waiting (A120, `sharddir::open_reason`).
    pub(crate) fn open_reason(&self, prefix: &str, reason: OpenReason) -> Waiting {
        self.inner.waiters.waiting(prefix, reason)
    }

    /// The one way this directory starts or joins an open. A fleet instance whose view names
    /// no member opens nothing (edge change #263).
    async fn open_viewed(&self, prefix: &str, wait: Duration, external: bool) -> OpenOutcome {
        if self.inner.ownership.awaits_view() {
            return OpenOutcome::Wait {
                code: crate::ownership::NO_VIEW,
                retry_after_secs: 1,
            };
        }
        // A planned move still holds the prefix past its hold (F6 H3): answered at once.
        if self.inner.handoffs.holds(prefix) {
            return OpenOutcome::Wait {
                code: "shard_moving",
                retry_after_secs: 1,
            };
        }
        let adopted = if external {
            OpenReason::Request
        } else {
            OpenReason::Internal
        };
        let _waiting = self.open_reason(prefix, adopted);
        let outcome = self.inner.gate.get_or_open_as(prefix, wait, external).await;
        self.unless_retired(prefix, outcome)
    }

    /// The directory hides its gate; the operator surfaces need exactly one
    /// read of it, this runtime's reopen-storm counters (`shard_opens`).
    pub(crate) fn open_stats(&self) -> serde_json::Value {
        self.inner.gate.stats_json()
    }

    /// The resident engine for `prefix`, if open (no adoption stamp).
    #[expect(
        clippy::unwrap_used,
        reason = "ShardDirectory::open; a poisoned serving map may hold a partially inserted or removed resident; recovering it could route requests to an engine that was never installed or was already retired"
    )]
    pub(crate) fn open(&self, prefix: &str) -> Option<Arc<ShardEngine>> {
        self.inner
            .shards
            .read()
            .unwrap()
            .get(prefix)
            .map(|r| r.engine.clone())
    }

    #[expect(
        clippy::unwrap_used,
        reason = "ShardDirectory::is_open; a poisoned serving map may hold a partially inserted or removed resident; recovering it could route requests to an engine that was never installed or was already retired"
    )]
    pub(crate) fn is_open(&self, prefix: &str) -> bool {
        self.inner.shards.read().unwrap().contains_key(prefix)
    }

    #[expect(
        clippy::unwrap_used,
        reason = "ShardDirectory::open_count; a poisoned serving map may hold a partially inserted or removed resident; recovering it could route requests to an engine that was never installed or was already retired"
    )]
    pub(crate) fn open_count(&self) -> usize {
        self.inner.shards.read().unwrap().len()
    }

    /// Every open engine — the instance's memory and pipelines. An
    /// owned-but-cold shard is absent BY DESIGN.
    #[expect(
        clippy::unwrap_used,
        reason = "ShardDirectory::engines; a poisoned serving map may hold a partially inserted or removed resident; recovering it could route requests to an engine that was never installed or was already retired"
    )]
    pub(crate) fn engines(&self) -> Vec<Arc<ShardEngine>> {
        self.inner
            .shards
            .read()
            .unwrap()
            .values()
            .map(|r| r.engine.clone())
            .collect()
    }

    /// Each serving engine's maintenance stall (layout 6): seconds since
    /// its sealer last retired unsealed bytes while some are held, by shard
    /// prefix. The rebalancer moves the most stalled shard first.
    pub(crate) fn shard_stalls(&self) -> Vec<(String, u64)> {
        let now = crate::shard::now_ms();
        self.engines_by_prefix()
            .into_iter()
            .map(|(prefix, engine)| (prefix, engine.maintenance_snapshot().no_progress_secs(now)))
            .collect()
    }

    /// The largest maintenance stall of the serving engines.
    pub(crate) fn stall_max_secs(&self) -> u64 {
        self.shard_stalls()
            .into_iter()
            .map(|(_, secs)| secs)
            .max()
            .unwrap_or(0)
    }

    #[expect(
        clippy::unwrap_used,
        reason = "ShardDirectory::engines_by_prefix; a poisoned serving map may hold a partially inserted or removed resident; recovering it could route requests to an engine that was never installed or was already retired"
    )]
    pub(crate) fn engines_by_prefix(&self) -> Vec<(String, Arc<ShardEngine>)> {
        self.inner
            .shards
            .read()
            .unwrap()
            .iter()
            .map(|(p, r)| (p.clone(), r.engine.clone()))
            .collect()
    }

    #[expect(
        clippy::unwrap_used,
        reason = "ShardDirectory::held_prefixes; a poisoned serving map may hold a partially inserted or removed resident; recovering it could route requests to an engine that was never installed or was already retired"
    )]
    pub(crate) fn held_prefixes(&self) -> Vec<String> {
        self.inner.shards.read().unwrap().keys().cloned().collect()
    }

    /// What this directory still owes a stop, as its gate sees it in one
    /// observation: every engine whose close the gate still holds (settled
    /// or not) and how many opens are still running, reaping ones included.
    /// A planned drain waits on it (`fleet::drain`).
    pub(crate) fn pending_work(&self) -> (Vec<crate::shard::EngineShutdown>, usize) {
        self.inner.gate.shutdown_pending()
    }

    /// Stops admission and observes the same retirement owners on every call.
    /// A deadline cancels observers only; late opens and database closes remain
    /// fenced in the gate until their owners establish termination. A close
    /// that failed is settled, not pending (item 38): its owner keeps the fence
    /// and the readiness failure, no wait turns it into a close, and the stop
    /// answers with the joined reports that name it, also at the deadline.
    /// Pending engines and reports come from one observation (`settle_engines`).
    #[expect(
        clippy::excessive_nesting,
        reason = "ShardDirectory::shutdown; the drain nests the joined-report verdict inside the no-pending branch of the wait loop; flattening it would separate the verdict from the drain it concludes"
    )]
    pub(crate) async fn shutdown(&self, grace: Duration) -> Result<(), String> {
        self.inner.gate.stop();
        for prefix in self.held_prefixes() {
            self.retire(&prefix, RetirementReason::Shutdown, |_, _| true);
        }
        let deadline = tokio::time::Instant::now() + grace;
        loop {
            let (engines, opens) = self.inner.gate.shutdown_pending();
            let (pending, failures) = settle_engines(&engines, deadline).await;
            if opens == 0 && pending == 0 {
                return if failures.is_empty() {
                    Ok(())
                } else {
                    Err(failures.join("; "))
                };
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "shutdown ongoing or failed: {opens} opens, {pending} engines; owners retained; joined reports: {failures:?}"
                ));
            }
            tokio::time::sleep_until(
                deadline.min(tokio::time::Instant::now() + Duration::from_millis(10)),
            )
            .await;
        }
    }

    /// PR 6.1.1-B: the ONE retirement protocol. Every explicit removal
    /// — ownership yield, fleet eviction, sweep eviction, teardown —
    /// goes through here, because retiring a shard is three steps that
    /// must not come apart: remove exactly the resident the decision
    /// was made about, arm the anti-flap holdoff, and close the engine.
    /// Callers used to remove the engine and then close it themselves,
    /// which meant the close callback found an empty slot and never
    /// armed the holdoff — a prefix could be reopened the instant it
    /// was evicted.
    ///
    /// `decide` runs under the SAME write guard that removed the
    /// resident and receives its incarnation: an unconditional
    /// retirement passes `|_, _| true`, an incarnation-fenced one
    /// compares, and the R30 sweep does its custody CAS there. A
    /// declining decision reinstates the very same engine under that
    /// guard, so no empty-slot window is ever observable. The engine's
    /// own close callback then arrives with its incarnation and finds
    /// nothing to do: retirement is idempotent, and a late callback
    /// from a retired incarnation can never touch a replacement.
    pub(crate) fn retire(
        &self,
        prefix: &str,
        reason: RetirementReason,
        decide: impl FnOnce(&Arc<ShardEngine>, EngineIncarnation) -> bool,
    ) -> RetireOutcome {
        // PR 6.1.2-A: the protocol lives in the gate, which owns BOTH
        // the gate state and the serving map and so can take them in the
        // one permitted order (gate state, then serving map — see
        // `crate::sharddir::ServingMap`). Doing it here meant holding the
        // serving map and then reaching for the gate state, which
        // deadlocked against a concurrent open of an UNRELATED prefix.
        let engine = match self.inner.gate.retire_resident(prefix, reason, decide) {
            crate::sharddir::Retirement::Retired(engine) => engine,
            crate::sharddir::Retirement::Kept => return RetireOutcome::Kept,
            crate::sharddir::Retirement::Absent => return RetireOutcome::Absent,
        };
        // Both guards are released: closing an engine must never happen
        // under a lock that a request path can be waiting on.
        tracing::info!(shard = %prefix, reason = reason.as_str(), "shard retired");
        if matches!(reason, RetirementReason::OwnershipMoved) {
            self.inner.handoffs.note_yielded();
        }
        engine.begin_close();
        RetireOutcome::Retired(engine)
    }
}

/// Observes each retiring engine once, until it settles or `deadline`
/// passes: how many are still closing, and the failures the settled ones
/// reported. Both come from that one observation per engine, so a close that
/// ends just after its observation timed out still counts as closing, never
/// as settled with a report taken before it ended (item 38).
async fn settle_engines(
    engines: &[crate::shard::EngineShutdown],
    deadline: tokio::time::Instant,
) -> (usize, Vec<String>) {
    let reports = futures_util::future::join_all(engines.iter().map(|engine| {
        engine.settle(deadline.saturating_duration_since(tokio::time::Instant::now()))
    }))
    .await;
    let pending = reports.iter().filter(|report| report.is_none()).count();
    let failures = reports.into_iter().flatten().filter_map(Result::err);
    (pending, failures.collect())
}

/// A planned move's hold and its resident's departure (F6).
mod handoff;
#[cfg(test)]
mod install_tests;
mod retired;
mod routed;
#[cfg(test)]
mod view_tests;

#[cfg(test)]
mod directory_tests {
    use super::*;
    use crate::ownership::OwnershipService;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A directory over an empty serving map whose opener is scripted:
    /// `calls` counts opens, `behave` decides each one's fate.
    pub(super) fn directory(
        instance: &str,
        behave: impl Fn() -> anyhow::Result<Arc<ShardEngine>> + Send + Sync + 'static,
    ) -> (ShardDirectory, OwnershipService, Arc<AtomicUsize>) {
        directory_of(OwnershipService::new(instance), behave)
    }

    /// `directory` over a given ownership service.
    pub(super) fn directory_of(
        ownership: OwnershipService,
        behave: impl Fn() -> anyhow::Result<Arc<ShardEngine>> + Send + Sync + 'static,
    ) -> (ShardDirectory, OwnershipService, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let opener: OpenFn = Box::new(move |_prefix: String, _inc: EngineIncarnation| {
            c.fetch_add(1, Ordering::Relaxed);
            let r = behave();
            Box::pin(async move { r })
        });
        let dir = ShardDirectory::new(
            ["00", "01", "10", "11"].map(str::to_string).to_vec(),
            ownership.clone(),
            OpenTiming {
                open_deadline: Duration::from_secs(60),
                open_wait: Duration::from_millis(50),
            },
            |_notifier| opener,
        );
        (dir, ownership, calls)
    }

    pub(super) fn hash_in(dir: &ShardDirectory, prefix: &str) -> [u8; 16] {
        // Brute-force a route hash that lands in `prefix`.
        for b in 0u8..=255 {
            let mut h = [0u8; 16];
            h[0] = b;
            if dir.prefix_for(&h) == prefix {
                return h;
            }
        }
        panic!("no hash lands in {prefix}");
    }

    /// **The opener is handed the log path the topology gives the shard's home, and its bare
    /// prefix** (S4 route A). After a split of `1` into `10` (home 2) and `11` (home 3), a resolve in
    /// `10` opens `shards/10-2` for prefix `10`; one in `0` opens its initial `shards/0`.
    #[tokio::test]
    async fn the_opener_is_handed_the_path_the_topology_gives_the_home() {
        let topology = crate::config::validation::InitialShards::new(2)
            .unwrap()
            .topology(1 << 20);
        let (reserved, homes) = topology.reserve_homes();
        let split = reserved.split("1", homes, "op").unwrap();
        let handed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = handed.clone();
        let opener: crate::sharddir::OpenAt = Box::new(
            move |prefix: String, path: String, _inc: EngineIncarnation| {
                seen.lock().unwrap().push((prefix, path));
                Box::pin(std::future::ready(Err(anyhow::anyhow!("recorded"))))
            },
        );
        let dir = ShardDirectory::new_at(
            split.shards,
            OwnershipService::new(""),
            OpenTiming {
                open_deadline: Duration::from_secs(60),
                open_wait: Duration::from_millis(500),
            },
            |_notifier| opener,
        );
        for prefix in ["10", "0"] {
            let refused = dir
                .resolve(&hash_in(&dir, prefix), Adoption::Internal)
                .await;
            assert!(refused.is_err(), "{prefix}");
        }
        let handed = handed.lock().unwrap().clone();
        let want = [("10", "shards/10-2"), ("0", "shards/0")]
            .map(|(p, path)| (p.to_string(), path.to_string()));
        assert_eq!(handed, want);
    }

    /// **The by-prefix door opens only leaves** (#251 amendment R3-d): over the leaves `0` and `1`,
    /// `open_or_wait("10")` answers `Wait { not_a_leaf, 1 }`; no open starts (the opener, which
    /// creates the log, is never called), nothing is published, and no open is counted.
    #[tokio::test]
    async fn a_prefix_that_is_no_leaf_is_never_opened() {
        let topology = crate::config::validation::InitialShards::new(2)
            .unwrap()
            .topology(1 << 20);
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let opener: crate::sharddir::OpenAt = Box::new(
            move |_prefix: String, _path: String, _inc: EngineIncarnation| {
                c.fetch_add(1, Ordering::Relaxed);
                Box::pin(std::future::ready(Err(anyhow::anyhow!("must not open"))))
            },
        );
        let dir = ShardDirectory::new_at(
            topology.shards,
            OwnershipService::new(""),
            OpenTiming {
                open_deadline: Duration::from_secs(60),
                open_wait: Duration::from_millis(500),
            },
            |_notifier| opener,
        );
        let outcome = dir.open_or_wait("10", Duration::from_secs(1)).await;
        let OpenOutcome::Wait {
            code,
            retry_after_secs,
        } = outcome
        else {
            panic!("a prefix that is no leaf must wait, not open or fail");
        };
        assert_eq!((code, retry_after_secs), ("not_a_leaf", 1));
        assert_eq!(
            calls.load(Ordering::Relaxed),
            0,
            "the opener is never called"
        );
        assert_eq!(dir.open_count(), 0);
        assert_eq!(dir.open_stats()["started"], 0, "{}", dir.open_stats());
    }

    /// A shard the ring assigns elsewhere is refused with the owner's
    /// name — and the opener is never consulted (a stale router must
    /// not fence the rightful owner).
    #[tokio::test]
    async fn foreign_shard_is_refused_with_its_owner_and_never_opened() {
        let (dir, ownership, calls) = directory("a", || anyhow::bail!("must not open"));
        ownership.set_ring_active(["a", "b"].map(str::to_string).to_vec());
        let prefix = "01".to_string();
        ownership.set_override(&prefix, "b");
        let Err(err) = dir
            .resolve(&hash_in(&dir, &prefix), Adoption::External)
            .await
        else {
            panic!("a foreign shard must be refused");
        };
        assert_eq!(
            err,
            ResolveError::NotOwner {
                prefix: prefix.clone(),
                owner: "b".into()
            }
        );
        assert_eq!(
            calls.load(Ordering::Relaxed),
            0,
            "no open for a foreign shard"
        );
        assert!(!dir.is_open(&prefix));
    }

    /// An open failure is a typed error carrying the prefix and cause.
    #[tokio::test]
    async fn open_failure_is_typed() {
        let (dir, _o, calls) = directory("", || anyhow::bail!("scripted open failure"));
        let Err(err) = dir.resolve(&hash_in(&dir, "10"), Adoption::Internal).await else {
            panic!("a failed open must be refused");
        };
        match err {
            ResolveError::OpenFailed { prefix, error } => {
                assert_eq!(prefix, "10");
                assert!(error.contains("scripted open failure"), "{error}");
            }
            other => panic!("expected OpenFailed, got {other:?}"),
        }
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let opens = dir.open_stats();
        assert_eq!(
            opens["started"], 1,
            "the directory reports its own gate: {opens}"
        );
        assert_eq!(opens["failed"], 1, "{opens}");
    }

    /// An open slower than the caller's patience is a retryable,
    /// typed refusal — never an abandoned or duplicated open.
    #[expect(
        clippy::let_underscore_must_use,
        reason = "slow_open_is_reported_as_retryable; the fixture issues a second resolve only to join the in-flight open; its outcome is not the claim"
    )]
    #[tokio::test]
    async fn slow_open_is_reported_as_retryable() {
        let (dir, _o, calls) = directory("", || anyhow::bail!("unreachable"));
        // Replace the scripted opener's behaviour by racing the gate:
        // a directory whose opener PENDS is built inline here.
        let calls_pending = Arc::new(AtomicUsize::new(0));
        let c = calls_pending.clone();
        let opener: OpenFn = Box::new(move |_p: String, _inc: EngineIncarnation| {
            c.fetch_add(1, Ordering::Relaxed);
            Box::pin(std::future::pending())
        });
        let slow = ShardDirectory::new(
            dir.prefixes().to_vec(),
            OwnershipService::new(""),
            OpenTiming {
                open_deadline: Duration::from_secs(60),
                open_wait: Duration::from_millis(30),
            },
            |_notifier| opener,
        );
        let Err(err) = slow
            .resolve(&hash_in(&slow, "11"), Adoption::External)
            .await
        else {
            panic!("a slow open must be refused, not awaited");
        };
        match err {
            ResolveError::Opening {
                prefix,
                code,
                retry_after_secs,
            } => {
                assert_eq!(prefix, "11");
                assert_eq!(code, "shard_opening");
                assert!(retry_after_secs >= 1);
            }
            other => panic!("expected Opening, got {other:?}"),
        }
        assert_eq!(
            calls_pending.load(Ordering::Relaxed),
            1,
            "one single-flight open"
        );
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        // A second caller joins the same in-flight open: still one.
        let _ = slow
            .resolve(&hash_in(&slow, "11"), Adoption::External)
            .await;
        assert_eq!(calls_pending.load(Ordering::Relaxed), 1);
    }

    /// Retiring an empty slot reports Absent and the decision closure
    /// is never consulted.
    #[test]
    fn retiring_an_absent_prefix_is_absent() {
        let (dir, _o, _c) = directory("", || anyhow::bail!("unused"));
        let consulted = std::cell::Cell::new(false);
        match dir.retire("00", RetirementReason::SweepEviction, |_, _| {
            consulted.set(true);
            true
        }) {
            RetireOutcome::Absent => {}
            _ => panic!("nothing was resident"),
        }
        assert!(!consulted.get());
        assert_eq!(dir.open_count(), 0);
        assert!(dir.held_prefixes().is_empty());
    }

    /// Routing is the topology's bit-prefix hash, exposed once.
    #[test]
    fn prefix_for_is_the_topology_hash() {
        let (dir, _o, _c) = directory("", || anyhow::bail!("unused"));
        assert_eq!(dir.prefixes().len(), 4);
        for prefix in ["00", "01", "10", "11"] {
            let h = hash_in(&dir, prefix);
            assert_eq!(
                dir.prefix_for(&h),
                crate::registry::shard_for_hash(&dir.prefixes(), &h)
            );
        }
    }

    /// A ring is published once the fleet names one active member or more;
    /// with no published ring (fleet off) there is none.
    #[test]
    fn the_ring_is_published_once_the_fleet_names_a_member() {
        let (dir, ownership, _c) = directory("a", || anyhow::bail!("unused"));
        let mut published = vec![dir.ring_published()];
        for members in [&["a"][..], &["a", "b"], &["a", "b", "c"]] {
            ownership.set_ring_active(members.iter().map(|m| (*m).to_owned()).collect());
            published.push(dir.ring_published());
        }
        assert_eq!(published, [false, true, true, true]);
    }
}
