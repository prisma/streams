//! The engine's layout 6 state (DESIGN-6A): what the shard log's
//! segmented layout keeps in memory beside the store. Every engine-level
//! state layout 6 adds lives here, in `LayoutState` (the owner's decision,
//! by the lead under delegation, 2026-10-27), so `ShardEngine::start`
//! builds it with one field and never changes for it again.
//!
//! - **The projects' usage** (`shard::project_usage`): one row of counters a
//!   project, as the committer's groups left them.
//! - **The unsealed set**: every stream whose handle holds unsealed pages.
//! - **The sealer's state** (`shard::seal`): its directory, triggers and
//!   counters.
//! - **The L0 watermark** (`l0_watermark`): the shard log's L0 count and the
//!   write shed it decides.
//! - **The waiters** (`shard::waiters`): what each stream's parked readers
//!   wait on, whether or not its handle is resident.
//! - **The sweeps' queue operations** (`swept_ops`): what the messages the
//!   sweeper ended count, by project, until the usage drain bills them.

use std::collections::BTreeMap;
use std::sync::Mutex;

pub(crate) mod l0_watermark;
pub(crate) mod queue_gauges;
pub(crate) mod swept_ops;

/// In-memory cursor for a multi-step retry cycle-expiry sweep (`Q-8A`).
/// Resets on restart, which is safe because `floors.retry_cycle` stays `<= t`
/// until a sweep finishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RetrySweepCursor {
    pub after: (i64, u64),
    pub min_floor: i64,
}

/// The engine's layout 6 state.
#[derive(Default)]
pub(crate) struct LayoutState {
    /// The projects' usage (`shard::project_usage`).
    pub(super) usage: super::project_usage::ShardUsage,
    /// Every stream whose handle holds unsealed pages, held by its handle:
    /// the sealer's work list, and what keeps those handles from eviction
    /// (an evictable handle is referenced by the engine's map alone).
    unsealed: Mutex<BTreeMap<[u8; 16], std::sync::Arc<super::StreamHandle>>>,
    /// The sealer's state (`shard::seal`).
    pub(crate) seal: super::seal::SealState,
    /// The L0 watermark (`l0_watermark`).
    pub(crate) l0: l0_watermark::L0Watermark,
    /// The shard's queue-state gauges (`queue_gauges`).
    pub(crate) queue_gauges: queue_gauges::QueueGauges,
    /// What each stream took since the last heartbeat (`resident::growth`).
    pub(crate) append_growth: super::resident::growth::AppendGrowth,
    /// What each stream's waiting readers wait on (`shard::waiters`).
    pub(super) waiters: std::sync::Arc<super::waiters::StreamWaiters>,
    /// The next trim hint's sequence (`native_queue::hints`); 0 until the
    /// committer seeds it from the shard log.
    pub(crate) trim_seq: std::sync::atomic::AtomicU64,
    /// What the sweeps owe the bill (`swept_ops`).
    swept_ops: swept_ops::SweptOps,
    /// In-memory cursors for multi-step retry cycle-expiry sweeps (`Q-8A`).
    retry_sweep_cursors: Mutex<BTreeMap<[u8; 16], RetrySweepCursor>>,
    /// Where the log lives in the cell's topology, and the topology (S4 route A).
    place: Place,
}

/// Where an engine's log lives (its home's path in the cell's topology) and the topology it was
/// opened under, for the roots of its ancestors' objects: part of the engine's construction, so no
/// task of the engine ever sees it unset. The directory's fenced open (`topology::fence::fenced`)
/// builds its engine inside [`super::ShardEngine::placed`], which gives it both; an engine built
/// outside one (a test's) has neither, and keeps S3a's static layout.
#[derive(Clone)]
struct Place {
    log: Option<String>,
    topology: Option<crate::topology::fence::SnapshotFn>,
}

tokio::task_local! {
    /// The placement of the engine the current fenced open builds (`ShardEngine::placed`).
    static PLACEMENT: Place;
}

impl Default for Place {
    /// The placement of the fenced open building this engine, if one is; else none.
    fn default() -> Self {
        PLACEMENT.try_with(Self::clone).unwrap_or(Self {
            log: None,
            topology: None,
        })
    }
}

impl super::ShardEngine {
    /// Run `open` with every engine it builds placed at `log` under `topology`: the one way to
    /// place an engine (the fenced open's). The placement holds on whatever task polls `open`.
    pub(crate) async fn placed<T>(
        log: String,
        topology: crate::topology::fence::SnapshotFn,
        open: impl std::future::Future<Output = T>,
    ) -> T {
        let place = Place {
            log: Some(log),
            topology: Some(topology),
        };
        PLACEMENT.scope(place, open).await
    }

    /// This engine's log path: its home's in the topology, else S3a's static path of its prefix.
    pub(crate) fn log_path(&self) -> String {
        self.layout
            .place
            .log
            .clone()
            .unwrap_or_else(|| crate::sharddir::shard_db_path(&self.prefix))
    }

    /// `home`'s root in the topology this engine was opened under, if it names that home.
    pub(crate) fn home_root(&self, home: u32) -> Option<String> {
        let snapshot = (self.layout.place.topology.as_ref()?)()?;
        Some(snapshot.shards.homes.get(&home)?.path.clone())
    }

    /// Release this engine's in-memory caches after a split wrote `'T'` so its
    /// resident handles, tail ring and auxiliary maps do not overlap with the
    /// opening child shards under 1 GiB RAM. Pass `clear_directory = true` only
    /// after the store has closed so no live reader can observe an empty sealed
    /// directory against an open log.
    pub(crate) fn release_split_memory(&self, clear_directory: bool) {
        self.clear_tail_ring();
        self.layout.clear_split_caches(clear_directory);
        *self
            .seal_fences
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = std::collections::HashMap::new();
        self.streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear_all();
    }

    #[cfg(test)]
    pub(crate) fn seal_directory_bytes_for_test(&self) -> u64 {
        self.layout
            .seal
            .directory
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bytes()
    }
}

impl LayoutState {
    /// Hold `handle`'s stream for the sealer (it holds unsealed pages).
    #[expect(
        clippy::unwrap_used,
        reason = "LayoutState::hold_unsealed; a poisoned unsealed set may hold a half-applied hold or release; recovering it could let a handle holding unsealed pages be evicted, whereas panicking stops its caller instead of acting on a half-applied set: the committer's or the sealer's exit retires the engine and the next open rebuilds the set from the tails, and a failed drain round retries"
    )]
    pub(crate) fn hold_unsealed(&self, handle: &std::sync::Arc<super::StreamHandle>) {
        self.unsealed
            .lock()
            .unwrap()
            .entry(handle.hash)
            .or_insert_with(|| handle.clone());
    }

    /// The streams holding unsealed pages.
    #[expect(
        clippy::unwrap_used,
        reason = "LayoutState::unsealed; a poisoned unsealed set may hold a half-applied hold or release; recovering it could let a handle holding unsealed pages be evicted, whereas panicking stops its caller instead of acting on a half-applied set: the committer's or the sealer's exit retires the engine and the next open rebuilds the set from the tails, and a failed drain round retries"
    )]
    pub(crate) fn unsealed(&self) -> Vec<std::sync::Arc<super::StreamHandle>> {
        self.unsealed.lock().unwrap().values().cloned().collect()
    }

    /// Release `hash` once its handle holds no unsealed page and no group with
    /// one is in flight (Addendum 89).
    #[expect(
        clippy::unwrap_used,
        reason = "LayoutState::release_sealed; a poisoned unsealed set or stream state may hold a half-applied release; recovering it could let a handle holding unsealed pages be evicted, whereas panicking stops its caller instead of acting on a half-applied set: the committer's or the sealer's exit retires the engine and the next open rebuilds the set from the tails, and a failed drain round retries"
    )]
    pub(crate) fn release_sealed(&self, hash: &[u8; 16]) {
        let mut set = self.unsealed.lock().unwrap();
        if set
            .get(hash)
            .is_some_and(|h| h.state.lock().unwrap().pending.holds_nothing())
        {
            set.remove(hash);
        }
    }

    /// Forget a purged stream's hold (its pending pages are deleted with
    /// it). A poisoned set is left as it is: the hold then keeps a handle
    /// nothing loads again until the engine retires.
    pub(crate) fn forget_unsealed(&self, hash: &[u8; 16]) {
        if let Ok(mut set) = self.unsealed.lock() {
            set.remove(hash);
        }
    }

    /// Take and remove the in-memory retry sweep cursor for `hash` (`Q-8A`).
    pub(crate) fn take_retry_sweep_cursor(&self, hash: &[u8; 16]) -> Option<RetrySweepCursor> {
        self.retry_sweep_cursors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(hash)
    }

    /// Save an in-memory retry sweep cursor for `hash` (`Q-8A`).
    pub(crate) fn set_retry_sweep_cursor(&self, hash: [u8; 16], cursor: RetrySweepCursor) {
        self.retry_sweep_cursors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(hash, cursor);
    }

    /// Drop in-memory caches held by a split parent whose log is final (`'T'`
    /// flushed): the unsealed set, retry sweep cursors, append-growth scratch
    /// map, and (once the store is closed) the sealed chunk directory.
    fn clear_split_caches(&self, clear_directory: bool) {
        *self
            .unsealed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = BTreeMap::new();
        *self
            .retry_sweep_cursors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = BTreeMap::new();
        let _ = self.append_growth.take();
        if clear_directory {
            *self
                .seal
                .directory
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                crate::spill::directory::Directory::default();
        }
    }
}
