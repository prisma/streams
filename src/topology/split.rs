//! The split (S4-DESIGN §6): one shard log becomes two, each a projected clone of the parent's
//! checkpoint seeded at its initialization with the sentinel rows its range needs
//! (`topology::sentinel`; C4), published by a CAS of the topology.
//!
//! The pieces the steps share:
//! - [`key_bounds`]: a child's range of keys in the log, which its clone projects.
//! - [`seed_rows`]: what a child is seeded with: its routed rows, its recomputed `'R'` and `'O'` rows
//!   and a fresh `'Y'` naming its home.
//! - [`stream`]: the children's counts from the parent's run index, streamed by stream hash, one
//!   stream's entries at a time, from run boundaries kept since Preparing.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use object_store::ObjectStore;
use slatedb::config::{CheckpointOptions, CheckpointScope};

use super::actor::Actor;
use super::sentinel::{Counts, Row};
use super::{fence, intent, recover, sentinel, store};
use crate::keyspace::SENTINEL;
use crate::keyspace::range::Range;
#[cfg(test)]
use crate::keyspace::tag;
use crate::shard::ShardEngine;
use crate::shard_directory::{Adoption, RetirementReason, ShardDirectory};
#[cfg(test)]
use crate::spill::directory::DirEntry;
#[cfg(test)]
use crate::spill::object::ObjectId;
use crate::spill::{gc, lineage, runindex};

/// The pause's quiesce deadline: the gate exclusive within it, or the split rolls back.
const QUIESCE: Duration = Duration::from_secs(5);
/// How long the retired parent's held operations may take to drain to the children.
const DRAIN: Duration = Duration::from_secs(2);
/// At most this many folds before Preparing plans (S4-DESIGN §6.2 step 0.3).
const PREPARING_FOLDS: usize = 8;
/// The pause's checkpoint lifetime (deleted at the end; it expires if the split dies).
const CHECKPOINT_LIFETIME: Duration = Duration::from_secs(3600);

/// The keys of the child of `prefix`: from the first key of its entity range to the first key past
/// it, never reaching the sentinel (whose rows a child gets by seed, not by projection).
pub(crate) fn key_bounds(prefix: &str) -> (Bound<Bytes>, Bound<Bytes>) {
    let range = crate::keyspace::range::Range::of(prefix);
    let len = u32::try_from(prefix.len()).unwrap_or(128).min(128);
    let bits = u128::from_str_radix(prefix, 2).unwrap_or(0);
    let lo = if len == 0 { 0 } else { bits << (128 - len) };
    let width = if len == 0 {
        None
    } else {
        1u128.checked_shl(128 - len)
    };
    let hi = width.and_then(|w| lo.checked_add(w));
    debug_assert!(len == 0 || range.holds_route(&lo.to_be_bytes()));
    let start = if lo == 0 {
        Bound::Unbounded
    } else {
        Bound::Included(Bytes::copy_from_slice(&lo.to_be_bytes()))
    };
    let end = hi.map_or(SENTINEL, u128::to_be_bytes);
    (start, Bound::Excluded(Bytes::copy_from_slice(&end)))
}

/// A child's seed: its routed rows, its recomputed `'R'` and `'O'` rows, and a fresh `'Y'` naming
/// `home`, one row per key, in key order.
pub(crate) fn seed_rows(routed: &[Row], counts: &Counts, home: u32) -> Vec<Row> {
    let mut seed: BTreeMap<Vec<u8>, Vec<u8>> = routed.iter().cloned().collect();
    for (id, r) in &counts.refcounts {
        seed.insert(gc::refcount_key(*id), gc::encode_refcount(r));
    }
    for (id, o) in &counts.orphans {
        seed.insert(runindex::orphan_key(*id), runindex::encode_orphans(*o));
    }
    let (key, value) = crate::shard::open_index::identity_row(home);
    seed.insert(key, value);
    seed.into_iter().collect()
}

/// The run-index objects a plan read, by id, each as its `(hash, entry)` pairs. A run-index object
/// is immutable, so the pause reuses what Preparing read and reads only the objects new since
/// (S4-DESIGN §9.2: the pause's delta and checks cost no store read of what Preparing read).
#[cfg(test)]
pub(crate) type Runs = BTreeMap<ObjectId, Vec<([u8; 16], DirEntry)>>;

/// At most this many run-index objects are read at once.
#[cfg(test)]
const RUN_READS: usize = 16;

/// The `(hash, entry)` pairs of the run-index objects the source's `'I'` rows name, by object: those
/// `known` holds moved over as they are (never copied: GATE-DECISION-s22-join-2026-11-20 Addendum
/// 116), every other one read whole from `root_of(its home)` and checked against its pointer row,
/// at most [`RUN_READS`] at once. What `known` holds that the rows no longer name is dropped.
#[cfg(test)]
pub(crate) async fn run_entries(
    store: &dyn ObjectStore,
    root_of: impl Fn(u32) -> String,
    rows: &[Row],
    mut known: Runs,
) -> Result<Runs, String> {
    use futures_util::StreamExt;
    let mut out = Runs::new();
    let mut unread = Vec::new();
    for (key, value) in rows {
        if key.get(SENTINEL.len()) != Some(&tag::POINTER) {
            continue;
        }
        let id = runindex::parse_sentinel_key(tag::POINTER, key)
            .ok_or_else(|| "a corrupt 'I' key".to_string())?;
        if let Some(entries) = known.remove(&id) {
            out.insert(id, entries);
            continue;
        }
        let pointer = runindex::decode_pointer(id, value)
            .ok_or_else(|| format!("a corrupt 'I' row of {id:?}"))?;
        unread.push((
            id,
            runindex::run_index_path(&root_of(id.home), id),
            pointer.len,
        ));
    }
    let reads = futures_util::stream::iter(unread).map(|(id, path, len)| async move {
        read_run(store, &path, len)
            .await
            .map(|entries| (id, entries))
    });
    let mut reads = reads.buffer_unordered(RUN_READS);
    while let Some(read) = reads.next().await {
        let (id, entries) = read?;
        out.insert(id, entries);
    }
    Ok(out)
}

/// The `(hash, entry)` pairs of the run-index object at `path`, read whole and checked to be `len`
/// bytes long.
#[cfg(test)]
async fn read_run(
    store: &dyn ObjectStore,
    path: &str,
    len: u64,
) -> Result<Vec<([u8; 16], DirEntry)>, String> {
    let at = object_store::path::Path::from(path);
    let got = object_store::ObjectStoreExt::get(store, &at)
        .await
        .map_err(|e| format!("{path}: {e}"))?;
    let body = got.bytes().await.map_err(|e| format!("{path}: {e}"))?;
    if body.len() as u64 != len {
        return Err(format!("{path}: length differs from its 'I' row"));
    }
    let (_, runs) =
        runindex::whole::decode_object(&body).ok_or_else(|| format!("{path}: does not decode"))?;
    let pairs = runs
        .into_iter()
        .flat_map(|(footer, entries)| entries.into_iter().map(move |e| (footer.hash, e)));
    Ok(pairs.collect())
}

/// Why a split did not happen (the route's refusal codes, S4-DESIGN §6.2 step 0.1).
#[derive(Debug, Clone)]
pub(crate) enum Refused {
    /// `topology_busy`: a live intent holds the cell (`intent`), or the fleet has not settled
    /// (`fleet`). An override is no refusal of its own (#251 amendment R3).
    Busy(&'static str),
    /// `not_ring_owner`: another instance (named) holds the parent.
    NotOwner(String),
    /// `instance_full`: at its peak (the parent and both children) the split would have this
    /// instance hold `resident` shards, past its `max` (`SHARDS_PER_INSTANCE_MAX`, S4-DESIGN §10).
    InstanceFull { resident: usize, max: u32 },
    /// `topology_unavailable`: no topology loop runs here, or the parent could not be opened.
    Unavailable(String),
    /// `not_splittable`: the prefix is at the routing width, or its log holds `'T'`.
    NotSplittable(String),
    /// `unknown_prefix`: no leaf of the installed topology.
    UnknownPrefix,
    /// The split started and rolled back before `'T'`.
    RolledBack(String),
    /// The split attempted its `'T'` write, and the write or the publish after it failed: it only
    /// rolls forward, so its intent stays live for the next opener of the parent to claim, which
    /// rolls forward from `'T'`, or back if no `'T'` landed (S4-DESIGN §6.4).
    Unfinished(String),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Busy(reason) => write!(f, "topology_busy: {reason}"),
            Self::NotOwner(owner) => write!(f, "not_ring_owner: {owner} holds the parent"),
            Self::InstanceFull { resident, max } => {
                write!(
                    f,
                    "instance_full: {resident} resident shards at the split's peak, past {max}"
                )
            }
            Self::Unavailable(why) => write!(f, "topology_unavailable: {why}"),
            Self::NotSplittable(why) => write!(f, "not_splittable: {why}"),
            Self::UnknownPrefix => f.write_str("unknown_prefix"),
            Self::RolledBack(why) => write!(f, "rolled back: {why}"),
            Self::Unfinished(why) => {
                write!(
                    f,
                    "past 'T', unpublished: {why}; the next open of the parent decides it"
                )
            }
        }
    }
}

/// What a split published: the topology version, and each child's prefix, home and engine (opened
/// here, this instance owning both halves of the parent it held).
pub(crate) struct Published {
    pub version: u64,
    pub children: Vec<(String, u32, Arc<ShardEngine>)>,
    /// The pause: from the barrier's park to its release to the children (S4-DESIGN §9).
    pub pause: Duration,
    /// The phases the split timed, in the order they ended (`phases`): the pause's, then each
    /// child's open (as each finished) and the drain.
    pub phases: Vec<phases::Phase>,
    /// What the pause's log reads counted (`reads`): the sentinel rows and the queues read.
    pub notes: Vec<phases::Phase>,
}

/// A published split's phases then its counts, `name=ms ... name=count ...` (`phases`).
pub(crate) fn shown_phases(published: &Published) -> String {
    let (timed, counted) = (
        phases::shown(&published.phases),
        phases::shown(&published.notes),
    );
    format!("{timed} {counted}")
}

/// The operation's parts every step reads.
struct Op<'a> {
    dir: &'a ShardDirectory,
    store: &'a dyn ObjectStore,
    parent: &'a Arc<ShardEngine>,
    children: &'a [Child],
    op_id: &'a str,
    /// The topology version the split started from.
    version: u64,
    /// How its children are born on this instance, if they are (`birth`).
    birth: Option<&'a Birth>,
    /// Its timings by phase (`phases`).
    phases: &'a Phases,
    /// Preparing's, from the refusals to the park (`phases::log_preparing`).
    preparing: &'a Phases,
}

/// One child: its prefix, home and range.
struct Child {
    prefix: String,
    home: u32,
    range: Range,
}

/// A split that started (S4-DESIGN §6.2 steps 0.1 and 0.2): its refusals passed, its homes are
/// reserved and its intent written. The rest of it runs in `finish`, as its own task.
pub(crate) struct Started {
    dir: ShardDirectory,
    parent: Arc<ShardEngine>,
    op_id: String,
    version: u64,
    children: Vec<Child>,
    held: intent::Held,
    birth: Option<Birth>,
    preparing: Phases,
}

/// Start the split of `parent`'s shard into its two halves as operation `op_id` of `owner`: the
/// refusals, the home CAS and the intent.
pub(crate) async fn start(
    dir: &ShardDirectory,
    parent: &Arc<ShardEngine>,
    op_id: &str,
    owner: &str,
) -> Result<Started, Refused> {
    let (store, preparing) = (parent.data_store().clone(), Phases::new());
    let home = refuse(dir, parent).await?;
    preparing.mark("refuse");
    let (version, children, held) = begin(&*store, parent, home, op_id, owner).await?;
    preparing.mark("begin");
    Ok(Started {
        dir: dir.clone(),
        parent: parent.clone(),
        op_id: op_id.to_string(),
        version,
        children,
        held,
        birth: None,
        preparing,
    })
}

/// Split `parent`'s shard, start to finish (`start`, then `Started::finish`).
#[cfg(test)]
pub(crate) async fn split(
    dir: &ShardDirectory,
    parent: &Arc<ShardEngine>,
    op_id: &str,
    owner: &str,
    clock: &dyn crate::runtime::Clock,
) -> Result<Published, Refused> {
    start(dir, parent, op_id, owner).await?.finish(clock).await
}

impl Started {
    /// The operation's id.
    pub(crate) fn op_id(&self) -> &str {
        &self.op_id
    }

    /// The topology version the split started from.
    pub(crate) fn version(&self) -> u64 {
        self.version
    }

    /// The split, its children born on this instance at publish ([`Birth`]).
    pub(crate) fn born_by(self, birth: Birth) -> Self {
        Self {
            birth: Some(birth),
            ..self
        }
    }

    /// The rest of the split (S4-DESIGN §6.2 from step 0.3). Before `'T'` any failure, and a lost
    /// lease, rolls back; from an attempted `'T'` the split only rolls forward. The actor renews
    /// its intent while the steps run, and ends it once they are done.
    pub(crate) async fn finish(
        self,
        clock: &dyn crate::runtime::Clock,
    ) -> Result<Published, Refused> {
        self.preparing.mark("queued");
        let store = self.parent.data_store().clone();
        let actor = Actor::new(&*store, clock, self.held);
        let phases = Phases::new();
        let op = Op {
            dir: &self.dir,
            store: &*store,
            parent: &self.parent,
            children: &self.children,
            op_id: &self.op_id,
            version: self.version,
            birth: self.birth.as_ref(),
            phases: &phases,
            preparing: &self.preparing,
        };
        let steps = std::pin::pin!(run(&op, &actor));
        let renewals = std::pin::pin!(actor.renew());
        let ran = match futures_util::future::select(steps, renewals).await {
            futures_util::future::Either::Left((ran, _)) => ran,
            futures_util::future::Either::Right((never, _)) => match never {},
        };
        if let Ok(published) = &ran {
            let (op_id, pause_ms) = (&self.op_id, published.pause.as_millis());
            let phases = shown_phases(published);
            tracing::info!(%op_id, pause_ms, phases, "the split published, by phase");
        }
        match &ran {
            Ok(_) => {
                actor.end(intent::State::Reclaimed, "published").await;
                recover::drop_checkpoint(&self.parent, &self.op_id).await;
            }
            Err(Refused::RolledBack(why)) => actor.end(intent::State::RolledBack, why).await,
            // Past an attempted 'T' (Unfinished) the split only rolls forward: its intent stays
            // live, and lapses for the next opener of the parent to claim and decide from its log.
            Err(_) => {}
        }
        ran
    }
}

/// The split's steps from Preparing to its publish (S4-DESIGN §6.2), the actor's ownership checked
/// at each step before `'T'` and around the clones; a failure before `'T'` is rolled back here.
async fn run(op: &Op<'_>, actor: &Actor<'_>) -> Result<Published, Refused> {
    let parent = op.parent;
    let gate = &parent.gc_state().gate;
    let prepared = prepare(op.store, parent, op.children, op.preparing).await;
    let prepared = match prepared {
        Ok(put) => actor.still_owned("the pause").await.map(|()| put),
        Err(e) => Err(e),
    };
    op.preparing.mark("owned");
    let hold = match prepared {
        Ok(_) => gate.exclusive(QUIESCE).await,
        Err(_) => None,
    };
    op.preparing.mark("quiesce");
    let barrier = match hold {
        Some(_) => parent.barrier().await.ok(),
        None => None,
    };
    op.preparing.mark("barrier");
    phases::log_preparing(op.op_id, op.preparing);
    // Tests only: the park is reached only once the barrier parked; a test that went away is no
    // reason to stop the split.
    #[cfg(test)]
    if let Some(point) = barrier.as_ref().and_then(|_| gate.take_pause())
        && point.reached.send(()).is_ok()
    {
        drop(point.go.await);
    }
    let paused_at = std::time::Instant::now();
    op.phases.start();
    let copied = match (prepared, &barrier) {
        (Ok(put), Some(_)) => copy(op, actor, put).await,
        (Err(e), _) => Err(e),
        (_, None) => Err("the quiesce did not complete within its deadline".to_string()),
    };
    let retired = match copied {
        Ok(()) => write_retired(op, actor).await,
        Err(e) => Err(Retiring::Before(e)),
    };
    op.phases.mark("'T'");
    if !matches!(retired, Err(Retiring::Before(_))) {
        // From an attempted `'T'` the parent's log is final; the hold is still exclusive (see
        // `gate`).
        gate.set_final();
    }
    let barrier = match (retired, barrier) {
        (Ok(()), Some(barrier)) => barrier,
        (Err(Retiring::After(why)), barrier) => {
            // A `'T'` write was attempted, so the split only rolls forward (S4-DESIGN §6.4): the
            // barrier drops unreleased, which closes the parent before the hold drops, and its
            // reopen holds in its fence until the next opener decides from what the log holds.
            drop(barrier);
            drop(hold);
            return Err(Refused::Unfinished(why));
        }
        (retired, barrier) => {
            if let Some(barrier) = barrier {
                barrier.resume();
            }
            drop(hold);
            let why = match retired {
                Err(Retiring::Before(why) | Retiring::After(why)) => why,
                Ok(()) => "the barrier was lost".to_string(),
            };
            return Err(roll_back(op.dir, parent, &actor.held(), why).await);
        }
    };
    let released = std::sync::OnceLock::new();
    let retire = |reroute| {
        released.get_or_init(|| paused_at.elapsed());
        barrier.retire(reroute);
    };
    let published = publish(op, actor.clock().monotonic(), retire)
        .await
        .map(|mut published| {
            published.pause = released.get().copied().unwrap_or_default();
            published
        });
    drop(hold);
    published.map_err(Refused::Unfinished)
}

/// Why the parent's `'T'` was not written: before any write was attempted (the actor no longer
/// owns its intent, or a step before it failed), or after one was (its put or flush failed, and
/// `'T'` may be durable or become so, so the split only rolls forward).
enum Retiring {
    Before(String),
    After(String),
}

/// The parent's `'T'` (S4-DESIGN §6.2 step 3.1), written and flushed while the actor still owns its
/// intent: from the attempt the split only rolls forward.
async fn write_retired(op: &Op<'_>, actor: &Actor<'_>) -> Result<(), Retiring> {
    actor.still_owned("'T'").await.map_err(Retiring::Before)?;
    let retired = fence::Retired {
        version: op.version + 1,
        op_id: op.op_id.to_string(),
        children: op
            .children
            .iter()
            .map(|c| (c.prefix.clone(), c.home))
            .collect(),
    };
    let row = serde_json::to_vec(&retired).unwrap_or_default();
    let after = |e: slatedb::Error| Retiring::After(format!("'T': {e}"));
    #[cfg(test)]
    let fault = op.parent.gc_state().gate.take_t_fault();
    #[cfg(test)]
    if fault == Some(super::gate::TFault::BeforePut) {
        return Err(Retiring::After("'T': injected: the put failed".to_string()));
    }
    op.parent
        .db
        .put(fence::retired_key(), row)
        .await
        .map_err(after)?;
    #[cfg(test)]
    if fault == Some(super::gate::TFault::AfterPut) {
        return Err(Retiring::After(
            "'T': injected: the flush failed".to_string(),
        ));
    }
    op.parent.db.flush().await.map_err(after)
}

/// The refusals (S4-DESIGN §6.2 step 0.1): the parent's home, or why it cannot split now.
async fn refuse(dir: &ShardDirectory, parent: &ShardEngine) -> Result<u32, Refused> {
    let snapshot = dir.prefixes();
    let home = *snapshot
        .shards
        .leaves
        .get(&parent.prefix)
        .ok_or(Refused::UnknownPrefix)?;
    if parent.prefix.len() >= crate::keyspace::ROUTE_PREFIX_BITS {
        return Err(Refused::NotSplittable("at the routing width".to_string()));
    }
    if parent.gc_state().gate.moving() {
        return Err(Refused::Busy("move"));
    }
    match parent.db.get(fence::retired_key()).await {
        Ok(None) => {}
        Ok(Some(_)) => return Err(Refused::NotSplittable("a retired parent".to_string())),
        Err(e) => return Err(Refused::RolledBack(format!("'T': {e}"))),
    }
    match super::reclaim::read(&**parent.data_store()).await {
        Ok(Some(held)) if !held.intent.is_terminal() => Err(Refused::Busy("intent")),
        Ok(_) => Ok(home),
        Err(e) => Err(Refused::RolledBack(e.to_string())),
    }
}

/// The home CAS, then the intent (S4-DESIGN §6.2 step 0.2): the version split from, the children
/// and the intent written.
async fn begin(
    store: &dyn ObjectStore,
    parent: &ShardEngine,
    home: u32,
    op_id: &str,
    owner: &str,
) -> Result<(u64, Vec<Child>, intent::Held), Refused> {
    let failed = |e: store::WriteError| Refused::RolledBack(format!("{e:?}"));
    let (topology, etag) = store::read(store).await.map_err(failed)?;
    let (reserved, homes) = topology.reserve_homes();
    store::replace(store, &etag, &reserved)
        .await
        .map_err(failed)?;
    let children: Vec<Child> = ["0", "1"]
        .into_iter()
        .zip(homes)
        .map(|(half, home)| {
            let prefix = format!("{}{half}", parent.prefix);
            Child {
                range: Range::of(&prefix),
                prefix,
                home,
            }
        })
        .collect();
    let preparing = intent::Intent {
        kind: "split".to_string(),
        op_id: op_id.to_string(),
        sources: vec![(parent.prefix.clone(), home)],
        children: homes.to_vec(),
        version_seen: topology.version,
        state: intent::State::Preparing,
        lease_owner: owner.to_string(),
        lease_epoch: 1,
        lease_until_ms: 0,
        started_ms: 0,
        outcome: None,
    };
    let held = intent::create(store, &preparing)
        .await
        .map_err(|e| match e {
            intent::IntentError::Busy(_) => Refused::Busy("intent"),
            other => Refused::RolledBack(other.to_string()),
        })?;
    Ok((topology.version, children, held))
}

/// Preparing (S4-DESIGN §6.2 steps 0.3 to 0.5), unpaused: the parent's log settles (`settle`),
/// the parent folds what it can, its collection stands down and the touched-queue mark starts; the
/// plan is made from its sentinel, its sums are checked (a refusal here rolls back before the gate
/// and the barrier park anything), its lists are PUT, and a warm check reads the log again if a
/// compaction landed since its read. What it PUT, and the run-index objects it read for the pause
/// to reuse.
async fn prepare(
    store: &dyn ObjectStore,
    parent: &Arc<ShardEngine>,
    children: &[Child],
    stages: &Phases,
) -> Result<Prepared, String> {
    let settled = super::settle::settled(parent).await?;
    stages.mark("settle");
    fold_ahead(
        || async { parent.fold_once().await.is_ok_and(|report| report.more) },
        PREPARING_FOLDS,
    )
    .await;
    stages.mark("fold");
    super::usage::count(parent).await?;
    let gate = &parent.gc_state().gate;
    gate.set_collection_off(true);
    // A planned move that claimed the parent after the refusals ran (F6, step 1): it set
    // `moving` before it read `collection_off`, so one of the two sees the other.
    if gate.moving() {
        return Err("a planned move holds the parent".to_string());
    }
    let seen = warm::compacted_views(parent);
    let log = log_reads(parent, None).await?;
    stages.mark("reads");
    let rows = &log.rows;
    // Tests only: a point after Preparing read the parent's log.
    #[cfg(test)]
    if let Some(point) = gate.take_after_reads()
        && point.reached.send(()).is_ok()
    {
        drop(point.go.await);
    }
    let Planned {
        plan, boundaries, ..
    } = plan(store, parent, children, &log, stream::Boundaries::default()).await?;
    check_sums(rows, &plan)?;
    stages.mark("plan");
    let mut put = Vec::with_capacity(children.len());
    let mut puts = Vec::new();
    let root_of = |home: u32| Ok(parent.object_root(home));
    for (child, (_, counts)) in children.iter().zip(&plan) {
        let lists = sentinel::child_lists(rows, counts).map_err(|e| e.to_string())?;
        let reference = lineage::reference_list_path;
        super::lists::add(&mut puts, child.home, &lists, root_of, reference)?;
        put.push(lists);
    }
    super::lists::put(store, puts).await?;
    stages.mark("lists");
    let settled = warm::warmed(parent, settled, seen).await?;
    stages.mark("warm");
    Ok(Prepared {
        lists: put,
        boundaries,
        settled,
    })
}

/// What Preparing leaves the pause: each child's lists as it PUT them, and the run boundaries of
/// the run-index objects it read. No run index: the pause's plan streams it again from those
/// boundaries, reading only the runs of an object Preparing read (GATE-DECISION-s22-join-2026-11-20
/// Addenda 133 and 135, P1).
struct Prepared {
    lists: Vec<Lists>,
    boundaries: stream::Boundaries,
    /// How Preparing's wait for a settled log ended (`settle`).
    settled: super::settle::Settled,
}

/// Preparing's fold ahead (S4-DESIGN §6.2 step 0.3): `fold` runs while it answers that rows are
/// left for the next fold, at most `max` times, and stops at its first `false` (nothing left, or a
/// failed fold). Whatever it leaves, the plan copies as `'K'` rows.
async fn fold_ahead<F, Fut>(mut fold: F, max: usize)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..max {
        if !fold().await {
            return;
        }
    }
}

/// The retired parent's held operations drained to the children (`queued` counts those still in
/// its committer's channel), or `within` passed: a parent retired with operations queued would
/// answer them `shard_moving` instead of rerouting them.
async fn drained(queued: impl Fn() -> usize, within: Duration) {
    let drain = async {
        while queued() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    if tokio::time::timeout(within, drain).await.is_err() {
        tracing::warn!(
            "a retired parent still queued {} operations after {within:?}",
            queued()
        );
    }
}

/// Quiesced (S4-DESIGN §6.2 steps 1.3 to 2.5): the WAL flushed and a checkpoint of everything, the
/// plan made again from the quiesced sentinel (reading only the run-index objects Preparing did not)
/// and its sums checked, then each child cloned from the checkpoint into its range and seeded.
async fn copy(op: &Op<'_>, actor: &Actor<'_>, prepared: Prepared) -> Result<(), String> {
    let (store, parent, children, op_id) = (op.store, op.parent, op.children, op.op_id);
    let Prepared {
        lists: prepared_lists,
        boundaries,
        settled,
    } = prepared;
    op.phases.note(
        "settle_ms",
        usize::try_from(settled.ms).unwrap_or(usize::MAX),
    );
    op.phases.note("l0", settled.l0);
    op.phases.note("l0_max", parent.l0_max_seen());
    op.phases.note("warm_reads", settled.warm_reads);
    parent.db.flush().await.map_err(|e| format!("flush: {e}"))?;
    op.phases.mark("flush");
    let options = CheckpointOptions {
        lifetime: Some(CHECKPOINT_LIFETIME),
        source: None,
        name: Some(format!("topo-{op_id}")),
    };
    let checkpoint = parent
        .db
        .create_checkpoint(CheckpointScope::All, &options)
        .await
        .map_err(|e| format!("checkpoint: {e}"))?;
    op.phases.mark("checkpoint");
    // Tests only: a point after the pause created its checkpoint.
    #[cfg(test)]
    if let Some(point) = parent.gc_state().gate.take_after_checkpoint()
        && point.reached.send(()).is_ok()
    {
        drop(point.go.await);
    }
    let log = log_reads(parent, Some(op.phases)).await?;
    let rows = &log.rows;
    let planned = plan(store, parent, children, &log, boundaries).await?;
    let Planned {
        mut plan,
        read,
        held,
        objects,
        new_objects,
        ..
    } = planned;
    check_sums(rows, &plan)?;
    op.phases.mark("plan");
    op.phases.note("run_entries", read);
    op.phases.note("entries_held", held);
    // The run-index objects the pause streamed, and those it read whole, its other objects'
    // boundaries kept since Preparing (Addenda 135 and 136).
    op.phases.note("run_objects", objects);
    op.phases.note("run_objects_new", new_objects);
    let mut puts = Vec::new();
    let root_of = |home: u32| Ok(parent.object_root(home));
    for ((child, (_, counts)), put) in children.iter().zip(&plan).zip(&prepared_lists) {
        let now = sentinel::child_lists(rows, counts).map_err(|e| e.to_string())?;
        let (first, more) = pause_lists(put, supplements(put, &now));
        let (home, reference) = (child.home, lineage::reference_list_path);
        super::lists::add(&mut puts, home, &first, root_of, reference)?;
        super::lists::add(
            &mut puts,
            home,
            &more,
            root_of,
            lineage::supplementary_list_path,
        )?;
    }
    super::lists::put(store, puts).await?;
    op.phases.mark("lists");
    // A clone CASes its final checkpoint onto the parent's manifest, which no writer epoch fences
    // (S4-REVIEW-rev2 N1): ownership is checked right before and right after them.
    actor.still_owned("the clones").await?;
    super::usage::seed(&mut plan, rows, parent.home())?;
    parent.seed_split_queue_gauges(&mut plan).await?;
    let clones = children.iter().zip(&plan).map(|(child, (routed, counts))| {
        let seed = seed_rows(routed, counts, child.home);
        clone_child(parent, &checkpoint, child, seed)
    });
    for cloned in futures_util::future::join_all(clones).await {
        cloned?;
    }
    let owned = actor.still_owned("'T', after the clones").await;
    op.phases.mark("clones");
    owned
}

/// Whether the children's counts in `plan` sum to the parent's in `rows` (`sentinel::check_sums`).
fn check_sums(rows: &[Row], plan: &[(Vec<Row>, Counts)]) -> Result<(), String> {
    let counts: Vec<Counts> = plan.iter().map(|(_, c)| c.clone()).collect();
    sentinel::check_sums(rows, &counts).map_err(|e| e.to_string())
}

/// Each child's routed rows and counts from what `log_reads` read of the parent's log and the
/// run-index objects its `'I'` rows name, streamed (`stream::counts`: no run index held decoded,
/// GATE-DECISION-s22-join-2026-11-20 Addenda 132 and 133), reading only the runs of an object
/// whose boundaries `known` holds (Addendum 135). It reads nothing more from the log.
async fn plan(
    store: &dyn ObjectStore,
    parent: &ShardEngine,
    children: &[Child],
    log: &LogReads,
    known: stream::Boundaries,
) -> Result<Planned, String> {
    let rows = &log.rows;
    let ranges: Vec<Range> = children.iter().map(|c| c.range).collect();
    let routed = sentinel::route(rows, &ranges).map_err(|e| e.to_string())?;
    let root_of = |home| parent.object_root(home);
    let released = (&ranges[..], &log.released);
    let streamed = stream::counts(store, root_of, rows, released, known).await?;
    Ok(Planned {
        plan: routed.into_iter().zip(streamed.counts).collect(),
        read: streamed.read,
        held: streamed.peak,
        objects: streamed.boundaries.objects(),
        new_objects: streamed.footers_read,
        boundaries: streamed.boundaries,
    })
}

/// What `plan` made: each child's routed rows and counts, the run-index entries it read, and the
/// most entries it held decoded at once (one stream's, `stream::Streamed::peak`); the run-index
/// objects it streamed, those it read whole, and their boundaries.
struct Planned {
    plan: Vec<(Vec<Row>, Counts)>,
    read: usize,
    held: usize,
    objects: usize,
    new_objects: usize,
    boundaries: stream::Boundaries,
}

/// A child's lists: per ancestor home, the objects of that home it holds (`sentinel::child_lists`).
pub(super) type Lists = BTreeMap<u32, Vec<sentinel::ListEntry>>;

/// Per ancestor home, the holdings `now` lists that `put` lacks (S4-DESIGN §7.3): what the pause
/// lists (`pause_lists`). A home with none has no list from the pause.
pub(super) fn supplements(put: &Lists, now: &Lists) -> Lists {
    let mut added = Lists::new();
    for (home, entries) in now {
        let had = put.get(home).map_or(&[][..], Vec::as_slice);
        let new: Vec<_> = entries
            .iter()
            .filter(|entry| had.binary_search(entry).is_err())
            .copied()
            .collect();
        if !new.is_empty() {
            added.insert(*home, new);
        }
    }
    added
}

/// The pause's lists from `added` (`supplements`), split by whether Preparing listed the home:
/// the homes it did not (the child's first holding of the home landed after Preparing's plan) get
/// their reference list now, the others a `-d` list beside theirs. S6's readers (the open-time
/// detector, the lineage sweep's `held_by`) require a reference list for every ancestor home a
/// child holds, and the parent is a live leaf until the publish, so no sweep has yet decided on
/// one's absence.
pub(super) fn pause_lists(put: &Lists, added: Lists) -> (Lists, Lists) {
    added
        .into_iter()
        .partition(|(home, _)| !put.contains_key(home))
}

/// C4 (S4-DESIGN §6.2 step 2.4, the fork's `CloneBuilder::with_initial_rows`): `child`'s log is
/// cloned from the parent's checkpoint into its range and holds its seed (its `'Y'` included) as its
/// own L0 table from the moment it is initialized, so the child needs no open to be complete: a
/// clone that fails before it is initialized has no `'Y'` and cannot be opened.
async fn clone_child(
    parent: &ShardEngine,
    checkpoint: &slatedb::CheckpointCreateResult,
    child: &Child,
    seed: Vec<Row>,
) -> Result<(), String> {
    let path = super::model::born_home_path(&child.prefix, child.home);
    let rows: Vec<(Bytes, Bytes)> = seed
        .into_iter()
        .map(|(key, value)| (Bytes::from(key), Bytes::from(value)))
        .collect();
    // A clock-skew refusal is built again (`topology::clone`), adding at most its budget to the
    // pause.
    super::clone::seeded(&**parent.data_store(), &path, |clock| {
        let source = slatedb::CloneSourceSpec::with_checkpoint(parent.log_path(), checkpoint.id)
            .with_projection_range(key_bounds(&child.prefix));
        slatedb::admin::AdminBuilder::new(path.as_str(), parent.data_store().clone())
            .with_system_clock(clock)
            .build()
            .create_clone_builder_from_source(source)
            .with_initial_rows(rows.clone())
            .with_initial_filter_policies(crate::keyspace::filter::policies())
            .build()
    })
    .await
}

/// Published (S4-DESIGN §6.2 step 4): the children born on this instance (`birth`, when the split
/// carries one), the topology CAS and its install, then at once the barrier retired to the children
/// (each held append waits for its child's open), the children opened here, and once the parent's
/// held operations drained, the parent retired.
async fn publish(
    op: &Op<'_>,
    now: crate::runtime::MonotonicNow,
    retire: impl FnOnce(super::gate::Reroute),
) -> Result<Published, String> {
    let Op {
        dir,
        store,
        parent,
        children,
        op_id,
        birth,
        phases,
        ..
    } = *op;
    if let Some(birth) = birth {
        let prefixes: Vec<&str> = children.iter().map(|c| c.prefix.as_str()).collect();
        birth.born(dir, &prefixes, op_id).await;
    }
    phases.mark("births");
    let failed = |e: store::WriteError| format!("{e:?}");
    let (topology, etag) = store::read(store).await.map_err(failed)?;
    let homes = [children[0].home, children[1].home];
    let next = topology.split(&parent.prefix, homes, op_id)?;
    let etag = store::replace(store, &etag, &next).await.map_err(failed)?;
    let mut shards = next.shards.clone();
    shards.version = next.version;
    dir.install(shards, Some(etag), now);
    phases.mark("cas");
    let ranges: Vec<Range> = children.iter().map(|c| c.range).collect();
    let resolver = dir.clone();
    let reroute: super::gate::Reroute = Arc::new(move |route: [u8; 16]| {
        let (dir, ours) = (
            resolver.clone(),
            ranges.iter().any(|r| r.holds_route(&route)),
        );
        Box::pin(async move {
            if !ours {
                return None;
            }
            dir.resolve_routed(&route, Adoption::Internal).await.ok()
        })
    });
    retire(reroute);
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
    // The split is published: a child that fails to open here opens on its next request, and the
    // split goes on to retire its parent.
    let mut opened = Vec::with_capacity(children.len());
    for open in futures_util::future::join_all(opens).await {
        match open {
            Ok(child) => opened.push(child),
            Err(error) => tracing::warn!(op_id, "a published split's child did not open: {error}"),
        }
    }
    let draining = std::time::Instant::now();
    drained(|| parent.queued_ops(), DRAIN).await;
    phases.record("drain", draining.elapsed());
    dir.retire(&parent.prefix, RetirementReason::Split, |_, _| true);
    Ok(Published {
        version: next.version,
        children: opened,
        pause: Duration::ZERO,
        phases: phases.taken(),
        notes: phases.noted(),
    })
}

/// Roll back before `'T'` (S4-DESIGN §6.4's first rows): collection resumes, then the claimant's
/// deletions run on the split's own intent (`recover::clear`); the actor ends the intent once its
/// renewals stop.
async fn roll_back(
    dir: &ShardDirectory,
    parent: &ShardEngine,
    held: &intent::Held,
    why: String,
) -> Refused {
    parent.gc_state().gate.set_collection_off(false);
    let shards = dir.prefixes().shards.clone();
    let roots = shards
        .leaves
        .get(&parent.prefix)
        .map(|home| recover::lineage_of(&shards, *home))
        .unwrap_or_default();
    recover::clear(parent, &roots, &held.intent).await;
    Refused::RolledBack(why)
}

mod birth;
pub(crate) use birth::Birth;
mod phases;
use phases::Phases;
mod reads;
/// The streamed plan (Addenda 132 and 133).
mod stream;
mod warm;
use reads::{LogReads, log_reads};

#[cfg(test)]
mod tests;
