//! The merge (S6-DESIGN rev 6 §7): two sibling leaves become one, a union clone of both sources'
//! checkpoints, each projected onto its own range, seeded with the merged sentinel rows
//! (`spill::gc::merge`) and published by a CAS of the topology. The shape is S4's split
//! (`topology::split`), run backwards: one intent naming both sources, collection off on both,
//! both gates exclusive, both barriers, `'T'` into both, and the sources closed only after the
//! barrier's `Retired` release re-routes their held operations to `M` (S4-DESIGN §14.1).
//!
//! `M`'s reference lists are written under every ancestor root it holds objects of (the sources'
//! own homes included: their objects become ancestor objects), before the CAS that makes it a leaf
//! (L5). Before `'T'` any failure rolls back; from `'T'` the merge only rolls forward.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use object_store::{ObjectStore, ObjectStoreExt};
use slatedb::config::{CheckpointOptions, CheckpointScope};

use super::model::born_home_path;
use super::sentinel::{Counts, Row};
use super::split::{Lists, key_bounds};
use super::{fence, intent, sentinel, store};
use crate::keyspace::SENTINEL;
use crate::keyspace::range::Range;
use crate::shard::ShardEngine;
use crate::shard::seal::fold::FoldReport;
use crate::shard_directory::{Adoption, RetirementReason, ShardDirectory};
use crate::spill::gc::merge::{Rows, merged_sentinel};
use crate::spill::{gc, lineage, runindex};

/// The pause's quiesce deadline: both gates exclusive within it, or the merge rolls back.
const QUIESCE: Duration = Duration::from_secs(5);
/// How long the retired sources' held operations may take to drain to `M`.
pub(crate) const DRAIN: Duration = Duration::from_secs(2);
/// How long `M`'s open may be held off while its prefix's previous incarnation closes.
pub(crate) const OPEN_WAIT: Duration = Duration::from_secs(5);
/// The pause's checkpoint lifetime (it expires if the merge dies).
const CHECKPOINT_LIFETIME: Duration = Duration::from_secs(3600);

/// Why a merge did not happen (the route's refusal codes, edge change #251).
#[derive(Debug)]
pub(crate) enum Refused {
    /// `unknown_prefix`: the prefix's two halves are not both leaves.
    UnknownPrefix,
    /// `topology_busy`: a live intent holds the cell, or the fleet has not settled. An override is
    /// no refusal of its own (#251 B4).
    Busy(&'static str),
    /// `not_ring_owner`: another instance holds a half.
    NotOwner(String),
    /// `not_mergeable`: the two are not sibling leaves, or one holds `'T'`.
    NotMergeable(String),
    /// `topology_unavailable`: no topology loop here, or the fleet or the store could not be read.
    Unavailable(String),
    /// The merge started and rolled back before `'T'`.
    RolledBack(String),
    /// The merge attempted a `'T'` write but did not publish: it only rolls forward, so its intent
    /// stays live for the next opener of a source to claim and decide from both sources (S6 §7.4).
    Unfinished(String),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownPrefix => f.write_str("unknown_prefix"),
            Self::Busy(reason) => write!(f, "topology_busy: {reason}"),
            Self::NotOwner(owner) => write!(f, "not_ring_owner: {owner}"),
            Self::NotMergeable(why) => write!(f, "not_mergeable: {why}"),
            Self::Unavailable(why) => write!(f, "topology_unavailable: {why}"),
            Self::RolledBack(why) => write!(f, "rolled back: {why}"),
            Self::Unfinished(why) => {
                write!(
                    f,
                    "past 'T', unpublished: {why}; the next open of a source decides it"
                )
            }
        }
    }
}

/// What a merge published: the topology version, and `M`'s prefix, home and engine.
pub(crate) struct Published {
    pub version: u64,
    /// `M`'s engine is `None` when it did not open after the publish: it opens on its next request.
    pub merged: (String, u32, Option<Arc<ShardEngine>>),
    /// The pause: from both barriers' park to their release to `M` (as a split's, S4-DESIGN §9).
    pub pause: Duration,
    /// The phases the merge timed, in the order they ended (`Phases`): Preparing, the quiesce and
    /// the park, then the pause's steps, `M`'s open and the sources' drain.
    pub phases: Vec<(String, Duration)>,
    /// The counts it noted, in order: Preparing's settle wait (`settle_ms`) and each source's L0
    /// when it settled (`l0 <source>`, GATE-DECISION-s22-join-2026-11-20 Addendum 17).
    pub notes: Vec<(String, u64)>,
}

/// A merge's timings by phase (GATE-DECISION-s22-join-2026-11-20 Addendum 9 (1)), with the split's
/// names where the steps match (`split::phases`): `prepare`, `quiesce` and `park`, then from the
/// park `flush <source>`, `checkpoint <source>`, `lists`, `clones`, `'T'`, `births` and `cas`, then
/// `open <M>` and `drain`; and the pause, from the park to the release.
struct Phases(std::sync::Mutex<Timing>);

/// What `Phases` hands the publish: the pause, the phases timed in order, and the counts noted.
type Taken = (Duration, Vec<(String, Duration)>, Vec<(String, u64)>);

/// When the current phase started, when both sources parked, the pause, the phases so far and
/// the counts noted.
struct Timing {
    since: std::time::Instant,
    parked: Option<std::time::Instant>,
    pause: Duration,
    taken: Vec<(String, Duration)>,
    notes: Vec<(String, u64)>,
}

impl Phases {
    fn new() -> Self {
        let since = std::time::Instant::now();
        let timing = Timing {
            since,
            parked: None,
            pause: Duration::ZERO,
            taken: Vec::new(),
            notes: Vec::new(),
        };
        Self(std::sync::Mutex::new(timing))
    }

    /// The phase `phase` ended now: it took the time since the last mark or start.
    fn mark(&self, phase: &str) {
        if let Ok(mut timing) = self.0.lock() {
            let now = std::time::Instant::now();
            let took = now.duration_since(timing.since);
            timing.since = now;
            timing.taken.push((phase.to_string(), took));
        }
    }

    /// Both sources parked now: the phase `park` ends and the pause begins.
    fn parked(&self) {
        self.mark("park");
        if let Ok(mut timing) = self.0.lock() {
            timing.parked = Some(timing.since);
        }
    }

    /// The barriers were released to `M` now: the pause ends.
    fn released(&self) {
        if let Ok(mut timing) = self.0.lock() {
            timing.pause = timing.parked.map(|at| at.elapsed()).unwrap_or_default();
        }
    }

    /// The phase `phase` took `took`, measured on its own.
    fn record(&self, phase: &str, took: Duration) {
        if let Ok(mut timing) = self.0.lock() {
            timing.taken.push((phase.to_string(), took));
        }
    }

    /// Phases that ran beside each other ended now: each with its own time, in the order given;
    /// the next phase starts now.
    fn joined(&self, timed: Vec<(String, Duration)>) {
        if let Ok(mut timing) = self.0.lock() {
            timing.since = std::time::Instant::now();
            timing.taken.extend(timed);
        }
    }

    /// The count `label` is `count`, for the phase line after the phases.
    fn note(&self, label: &str, count: u64) {
        if let Ok(mut timing) = self.0.lock() {
            timing.notes.push((label.to_string(), count));
        }
    }

    /// The pause, the phases recorded so far, in order, and the counts noted.
    fn taken(&self) -> Taken {
        self.0
            .lock()
            .map(|timing| (timing.pause, timing.taken.clone(), timing.notes.clone()))
            .unwrap_or_default()
    }
}

/// A published merge's phases, `name=ms`, then its counts, `label=count`, space-separated, in
/// order: its log line's `phases`.
pub(crate) fn shown_phases(published: &Published) -> String {
    let phases = published
        .phases
        .iter()
        .map(|(name, took)| format!("{name}={}", took.as_millis()));
    let notes = published
        .notes
        .iter()
        .map(|(label, count)| format!("{label}={count}"));
    phases.chain(notes).collect::<Vec<_>>().join(" ")
}

/// The two sources, in prefix order (`…0`, `…1`), with their homes, and the merged leaf's.
struct Pair {
    sources: [(Arc<ShardEngine>, u32); 2],
    prefix: String,
    home: u32,
}

/// The parts every publishing step reads.
struct Op<'a> {
    dir: &'a ShardDirectory,
    store: &'a dyn ObjectStore,
    pair: &'a Pair,
    op_id: &'a str,
    /// How its product is born on this instance, if it is (`birth`).
    birth: Option<&'a super::split::Birth>,
    /// Its timings by phase (`Phases`).
    phases: &'a Phases,
}

/// Merge the sibling leaves `sources` (`…0`, then `…1`) into their parent prefix (S6 §7.2), as
/// operation `op_id` of `owner`: `start`, then `Started::finish`.
#[cfg(test)]
pub(crate) async fn merge(
    dir: &ShardDirectory,
    sources: [&Arc<ShardEngine>; 2],
    op_id: &str,
    owner: &str,
    clock: &dyn crate::runtime::Clock,
) -> Result<Published, Refused> {
    start(dir, sources, op_id, owner).await?.finish(clock).await
}

/// A started merge: its sources, `M`, and the intent it holds. `finish` runs the rest.
pub(crate) struct Started {
    dir: ShardDirectory,
    pair: Pair,
    op_id: String,
    version: u64,
    held: intent::Held,
    birth: Option<super::split::Birth>,
}

/// Start the merge of `sources` (S6 §7.2 step 0): the refusals, `M`'s home reserved and the intent
/// written, answered at once; the rest runs in `Started::finish`.
pub(crate) async fn start(
    dir: &ShardDirectory,
    sources: [&Arc<ShardEngine>; 2],
    op_id: &str,
    owner: &str,
) -> Result<Started, Refused> {
    let [left, right] = sources;
    let store = left.data_store().clone();
    let (prefix, homes) = refuse(dir, left, right).await?;
    let (version, home, held) = begin(&*store, &prefix, homes, op_id, owner).await?;
    Ok(Started {
        dir: dir.clone(),
        pair: Pair {
            sources: [(left.clone(), homes[0]), (right.clone(), homes[1])],
            prefix,
            home,
        },
        op_id: op_id.to_string(),
        version,
        held,
        birth: None,
    })
}

impl Started {
    /// The operation's id.
    pub(crate) fn op_id(&self) -> &str {
        &self.op_id
    }

    /// The topology version the merge started from.
    pub(crate) fn version(&self) -> u64 {
        self.version
    }

    /// The merge, its product born on this instance at publish (§22 C19, as a split's children
    /// are: [`super::split::Birth`]).
    pub(crate) fn born_by(self, birth: super::split::Birth) -> Self {
        Self {
            birth: Some(birth),
            ..self
        }
    }

    /// The rest of the merge (S6 §7.2 from Preparing), under the actor's lease: renewed while the
    /// steps run, ended only after they return, so a renewal never beats the terminal CAS. Before
    /// `'T'` any failure, and a lost lease, rolls back; from `'T'` the merge only rolls forward.
    pub(crate) async fn finish(
        self,
        clock: &dyn crate::runtime::Clock,
    ) -> Result<Published, Refused> {
        let store = self.pair.sources[0].0.data_store().clone();
        let actor = super::actor::Actor::new(&*store, clock, self.held);
        let phases = Phases::new();
        let op = Op {
            dir: &self.dir,
            store: &*store,
            pair: &self.pair,
            op_id: &self.op_id,
            birth: self.birth.as_ref(),
            phases: &phases,
        };
        let steps = std::pin::pin!(run(&op, &actor, self.version));
        let renewals = std::pin::pin!(actor.renew());
        let ran = match futures_util::future::select(steps, renewals).await {
            futures_util::future::Either::Left((ran, _)) => ran,
            futures_util::future::Either::Right((never, _)) => match never {},
        };
        if let Ok(published) = &ran {
            let (op_id, pause_ms) = (&self.op_id, published.pause.as_millis());
            let phases = shown_phases(published);
            tracing::info!(%op_id, pause_ms, phases, "the merge published, by phase");
        }
        match &ran {
            Ok(_) => actor.end(intent::State::Reclaimed, "published").await,
            Err(Refused::RolledBack(why)) => actor.end(intent::State::RolledBack, why).await,
            Err(_) => {}
        }
        ran
    }
}

/// The merge's steps from Preparing to its publish, the actor's ownership checked at the pause and
/// before `'T'` (`still_owned`: a lease only its own clock saw lapse is re-claimed, S4 §4.3); a
/// failure before `'T'` is rolled back here (its terminal CAS is the `finish`'s).
async fn run(
    op: &Op<'_>,
    actor: &super::actor::Actor<'_>,
    version: u64,
) -> Result<Published, Refused> {
    let Op {
        dir, store, pair, ..
    } = *op;
    let [(left, _), (right, _)] = &pair.sources;
    let prepared = prepare(dir, store, pair, op.phases).await;
    let prepared = match prepared {
        Ok(lists) => actor.still_owned("the pause").await.map(|()| lists),
        Err(e) => Err(e),
    };
    op.phases.mark("prepare");
    let holds = match &prepared {
        Ok(_) => {
            let first = left.gc_state().gate.exclusive(QUIESCE).await;
            let second = match first {
                Some(_) => right.gc_state().gate.exclusive(QUIESCE).await,
                None => None,
            };
            first.zip(second)
        }
        Err(_) => None,
    };
    op.phases.mark("quiesce");
    let barriers = match holds {
        Some(_) => match futures_util::future::join(left.barrier(), right.barrier()).await {
            (Ok(a), Ok(b)) => Some((a, b)),
            (Ok(a), Err(_)) | (Err(_), Ok(a)) => {
                a.resume();
                None
            }
            (Err(_), Err(_)) => None,
        },
        None => None,
    };
    op.phases.parked();
    // Tests only: the park is reached only once both barriers parked, as the split's; a test that
    // went away is no reason to stop the merge.
    #[cfg(test)]
    if let Some(point) = barriers
        .as_ref()
        .and_then(|_| left.gc_state().gate.take_pause())
        && point.reached.send(()).is_ok()
    {
        drop(point.go.await);
    }
    let copied = match (&prepared, &barriers) {
        (Ok(lists), Some(_)) => copy(op, lists).await,
        (Err(e), _) => Err(e.clone()),
        (_, None) => Err("the quiesce did not complete within its deadline".to_string()),
    };
    let copied = match copied {
        Ok(()) => actor.still_owned("'T'").await,
        Err(e) => Err(e),
    };
    let retired = match copied {
        Ok(()) => retire_sources(op, version).await,
        Err(e) => Err(Retiring::Before(e)),
    };
    if matches!(retired, Ok(()) | Err(Retiring::After(_))) {
        // A `'T'` was written or attempted: both logs are final, under both holds (see `gate`).
        for (source, _) in &pair.sources {
            source.gc_state().gate.set_final();
        }
    }
    let (a, b) = match (retired, barriers) {
        (Ok(()), Some(barriers)) => barriers,
        (Err(Retiring::After(why)), _) => {
            // A `'T'` write was attempted, so the merge only rolls forward (S6 §7.4): the dropped
            // barriers close both sources, whose reopens hold in their fence until a claimant
            // decides from what both show.
            drop(holds);
            return Err(Refused::Unfinished(why));
        }
        (retired, barriers) => {
            if let Some((a, b)) = barriers {
                a.resume();
                b.resume();
            }
            drop(holds);
            undo(dir, store, pair, prepared.as_ref().ok()).await;
            let why = match retired {
                Err(Retiring::Before(why) | Retiring::After(why)) => why,
                Ok(()) => "the barriers were lost".to_string(),
            };
            return Err(Refused::RolledBack(why));
        }
    };
    // Unreleased (a publish that fails before its release), the barriers close both sources.
    let retire = move |reroute: super::gate::Reroute| {
        a.retire(reroute.clone());
        b.retire(reroute);
    };
    let published = publish(op, actor.clock().monotonic(), retire).await;
    drop(holds);
    // A publish always follows the `'T'`s: it only rolls forward.
    published.map_err(Refused::Unfinished)
}

/// The refusals: the parent prefix and the two sources' homes, or why they cannot merge now.
async fn refuse(
    dir: &ShardDirectory,
    left: &ShardEngine,
    right: &ShardEngine,
) -> Result<(String, [u32; 2]), Refused> {
    let not = |why: &str| Refused::NotMergeable(why.to_string());
    let prefix = left
        .prefix
        .strip_suffix('0')
        .filter(|p| right.prefix.strip_suffix('1') == Some(*p))
        .ok_or_else(|| not("the two are not sibling halves"))?
        .to_string();
    let snapshot = dir.prefixes();
    let home_of = |p: &str| snapshot.shards.leaves.get(p).copied();
    let homes = [
        home_of(&left.prefix).ok_or_else(|| not("the left half is no leaf"))?,
        home_of(&right.prefix).ok_or_else(|| not("the right half is no leaf"))?,
    ];
    for source in [left, right] {
        if source.gc_state().gate.moving() {
            return Err(Refused::Busy("move"));
        }
        match source.db.get(fence::retired_key()).await {
            Ok(None) => {}
            Ok(Some(_)) => return Err(not("a retired source")),
            Err(e) => return Err(Refused::RolledBack(format!("'T': {e}"))),
        }
    }
    match super::reclaim::read(&**left.data_store()).await {
        Ok(Some(held)) if !held.intent.is_terminal() => Err(Refused::Busy("intent")),
        Ok(_) => Ok((prefix, homes)),
        Err(e) => Err(Refused::RolledBack(e.to_string())),
    }
}

/// The home CAS, then the intent naming both sources and `M`: the version merged from, `M`'s home
/// and the intent written.
async fn begin(
    store: &dyn ObjectStore,
    prefix: &str,
    homes: [u32; 2],
    op_id: &str,
    owner: &str,
) -> Result<(u64, u32, intent::Held), Refused> {
    let failed = |e: store::WriteError| Refused::RolledBack(format!("{e:?}"));
    let (topology, etag) = store::read(store).await.map_err(failed)?;
    let (reserved, home) = topology.reserve_home().map_err(Refused::RolledBack)?;
    store::replace(store, &etag, &reserved)
        .await
        .map_err(failed)?;
    let preparing = intent::Intent {
        kind: "merge".to_string(),
        op_id: op_id.to_string(),
        sources: vec![
            (format!("{prefix}0"), homes[0]),
            (format!("{prefix}1"), homes[1]),
        ],
        children: vec![home],
        version_seen: topology.version,
        state: intent::State::Preparing,
        lease_owner: owner.to_string(),
        lease_epoch: 1,
        lease_until_ms: 0,
        started_ms: 0,
        outcome: None,
    };
    let held = intent::create_verified(store, &preparing)
        .await
        .map_err(|e| match e {
            intent::IntentError::Busy(_) => Refused::Busy("intent"),
            other => Refused::RolledBack(other.to_string()),
        })?;
    Ok((topology.version, home, held))
}

/// Preparing, unpaused: both sources' logs settle first (`settle`, as a split's parent does:
/// GATE-DECISION-s22-join-2026-11-20 Addendum 17), so the pause's checkpoint does not wait for a
/// compaction, and past its bound the merge rolls back before the park; then each source folds
/// what it can, its collection stands down and its touched-queue mark starts; `M`'s reference lists
/// are made from the merged sentinel and PUT (S6-DESIGN §7 step 2), and handed to the pause.
async fn prepare(
    dir: &ShardDirectory,
    store: &dyn ObjectStore,
    pair: &Pair,
    phases: &Phases,
) -> Result<Lists, String> {
    let settling = std::time::Instant::now();
    for (source, _) in &pair.sources {
        let settled = super::settle::settled(source)
            .await
            .map_err(|why| format!("{}: {why}", source.prefix))?;
        super::usage::count(source).await?;
        let l0 = u64::try_from(settled.l0).unwrap_or(u64::MAX);
        phases.note(&format!("l0 {}", source.prefix), l0);
    }
    phases.note("settle_ms", super::settle::elapsed_ms(settling));
    for (source, _) in &pair.sources {
        for _ in 0..8 {
            let Ok(FoldReport { more: true, .. }) = source.fold_once().await else {
                break;
            };
        }
        source.gc_state().gate.set_collection_off(true);
        if source.gc_state().gate.moving() {
            return Err("a planned move holds a merge source".to_string());
        }
    }
    let lists = lists_of(&merged_rows(pair).await?)?;
    let reference: super::lists::PathOf = lineage::reference_list_path;
    put_lists(dir, store, pair.home, &[(&lists, reference)]).await?;
    Ok(lists)
}

/// `M`'s sentinel rows: the merge rules over both sources' sentinel rows, read now, and their
/// usage rows closed (`topology::usage`).
async fn merged_rows(pair: &Pair) -> Result<Vec<Row>, String> {
    let (left, right) = futures_util::future::join(
        sentinel_rows(&pair.sources[0].0),
        sentinel_rows(&pair.sources[1].0),
    )
    .await;
    let (left, right) = (left?, right?);
    let merged = merged_sentinel(&left, &right).map_err(|e| format!("merge rules: {e:?}"))?;
    let homes = [0, 1].map(|i: usize| pair.sources[i].0.home());
    let usage = super::usage::rows(left.iter().chain(&right), &homes)?;
    Ok(merged.into_iter().chain(usage).collect())
}

/// A source's sentinel rows, read now, with the sentinel's scan options
/// (`open_index::sentinel_scan_opts`, as the split's, the open's and the trim's): 1 MiB ahead,
/// sixteen fetches at once, cached, so `prepare`'s read leaves the blocks cached and the pause's
/// `lists` fetches only the tables its flush wrote. SlateDB's defaults fetch one block a GET,
/// uncached: a lived-in half's sentinel tables, its sealed streams' index tombstones among them,
/// took 24 and 40 s a scan pair at the scout's drain (Addendum 14 of GATE-DECISION-s22-join).
async fn sentinel_rows(source: &ShardEngine) -> Result<Rows, String> {
    let options = crate::shard::open_index::sentinel_scan_opts();
    let mut scan = source
        .db
        .scan_prefix_with_options(&SENTINEL[..], .., &options)
        .await
        .map_err(|e| format!("sentinel scan: {e}"))?;
    let mut rows = Rows::new();
    while let Some(kv) = scan
        .next()
        .await
        .map_err(|e| format!("sentinel scan: {e}"))?
    {
        rows.insert(kv.key.to_vec(), kv.value.to_vec());
    }
    Ok(rows)
}

/// `M`'s counts, from its merged `'R'` and `'O'` rows.
fn counts_of(merged: &[Row]) -> Result<Counts, String> {
    let mut counts = Counts::default();
    for (key, value) in merged {
        match key.get(SENTINEL.len()) {
            Some(&crate::keyspace::tag::REFCOUNT) => {
                let id = runindex::parse_sentinel_key(crate::keyspace::tag::REFCOUNT, key)
                    .ok_or("a corrupt 'R' key")?;
                let r = gc::decode_refcount(value).ok_or("a corrupt 'R' row")?;
                counts.refcounts.push((id, r));
            }
            Some(&crate::keyspace::tag::ORPHAN) => {
                let id = runindex::parse_sentinel_key(crate::keyspace::tag::ORPHAN, key)
                    .ok_or("a corrupt 'O' key")?;
                let o = runindex::decode_orphans(value).ok_or("a corrupt 'O' row")?;
                counts.orphans.push((id, o));
            }
            _ => {}
        }
    }
    Ok(counts)
}

/// `M`'s lists by ancestor home (`sentinel::child_lists`): per home, the objects of that home it
/// holds in the merged rows `merged`.
fn lists_of(merged: &[Row]) -> Result<Lists, String> {
    let counts = counts_of(merged)?;
    sentinel::child_lists(merged, &counts).map_err(|e| e.to_string())
}

/// `holder`'s lists, each set of `sets` at its own path (`lists::PathOf`) under each home's root in
/// the topology, PUT sixteen at a time (`super::lists`): its reference lists in Preparing, and the
/// pause's (`pause_lists_of`).
async fn put_lists(
    dir: &ShardDirectory,
    store: &dyn ObjectStore,
    holder: u32,
    sets: &[(&Lists, super::lists::PathOf)],
) -> Result<(), String> {
    let snapshot = dir.prefixes();
    let root_of = |home: u32| {
        let at = snapshot.shards.homes.get(&home);
        at.map(|h| h.path.clone())
            .ok_or_else(|| format!("home {home} is not in the topology"))
    };
    let mut puts = Vec::new();
    for (lists, path_of) in sets {
        super::lists::add(&mut puts, holder, lists, root_of, *path_of)?;
    }
    super::lists::put(store, puts).await
}

/// The pause's lists (S6-DESIGN §7 step 2, S4-DESIGN §7.3, as the split's pause), from the
/// quiesced rows `merged` against `prepared`, the lists Preparing PUT: a reference list for each
/// home Preparing did not list and a `-d` list of the holdings added since under each home it did
/// (`super::split::pause_lists`); every other list stands as Preparing wrote it. A `-d` list only
/// adds, so a holding Preparing listed that the quiesced rows lack fails the merge (it rolls back)
/// rather than leave a diff that cannot say so. None is expected: collection is off on both
/// sources from Preparing, and with it the fold's merge, the steps that drop
/// a holding.
fn pause_lists_of(prepared: &Lists, merged: &[Row]) -> Result<(Lists, Lists), String> {
    let now = lists_of(merged)?;
    if let Some((home, entry)) = lost(prepared, &now) {
        return Err(format!(
            "home {home}'s object {entry:?}, listed in Preparing, is no holding at the park"
        ));
    }
    let added = super::split::supplements(prepared, &now);
    Ok(super::split::pause_lists(prepared, added))
}

/// A holding `prepared` lists under a home that `now` does not: the home and the object.
fn lost(prepared: &Lists, now: &Lists) -> Option<(u32, sentinel::ListEntry)> {
    prepared.iter().find_map(|(home, entries)| {
        let held = now.get(home).map_or(&[][..], Vec::as_slice);
        let gone = entries.iter().find(|e| held.binary_search(e).is_err());
        gone.map(|entry| (*home, *entry))
    })
}

/// Quiesced: both WALs flushed and checkpointed, the pause's lists PUT (`pause_lists_of`), then
/// `M` cloned as the union of both checkpoints, each projected onto its range, and seeded (its
/// `'Y'` last).
async fn copy(op: &Op<'_>, prepared: &Lists) -> Result<(), String> {
    let Op {
        dir,
        store,
        pair,
        op_id,
        phases,
        ..
    } = *op;
    // GATE-DECISION-s22-join-2026-11-20 Addendum 115 (a): both sources' flush-then-checkpoint run
    // at once, and both are driven to their end before the step returns (`join`, never
    // `try_join`, which would drop the other's checkpoint in flight on the first error: it could
    // still land after the rollback resumed the barriers). TLA-048's `Checkpoint` is one action
    // over both sources, after `Park`, setting `ckpt` for both; this step returns only once both
    // landed, and nothing reads one source's checkpoint alone.
    let [(left, _), (right, _)] = &pair.sources;
    let both = futures_util::future::join(checkpointed(left, op_id), checkpointed(right, op_id));
    let (left_done, right_done) = both.await;
    let mut checkpoints = Vec::with_capacity(2);
    let mut timed = Vec::with_capacity(4);
    for ((source, _), done) in pair.sources.iter().zip([left_done, right_done]) {
        let (checkpoint, [flushed, took]) = done?;
        timed.push((format!("flush {}", source.prefix), flushed));
        timed.push((format!("checkpoint {}", source.prefix), took));
        checkpoints.push(checkpoint);
    }
    phases.joined(timed);
    let mut merged = merged_rows(pair).await?;
    let (first, more) = pause_lists_of(prepared, &merged)?;
    phases.mark("lists scan");
    phases.note(
        "lists",
        u64::try_from(first.len() + more.len()).unwrap_or(u64::MAX),
    );
    phases.note("rows", u64::try_from(merged.len()).unwrap_or(u64::MAX));
    let sets: [(&Lists, super::lists::PathOf); 2] = [
        (&first, lineage::reference_list_path),
        (&more, lineage::supplementary_list_path),
    ];
    put_lists(dir, store, pair.home, &sets).await?;
    phases.mark("lists put");
    let srcs = [&*pair.sources[0].0, &*pair.sources[1].0];
    ShardEngine::seed_merge_queue_gauges(&srcs, &mut merged).await?;
    let cloned = clone_merged(pair, &checkpoints, merged).await;
    phases.mark("clones");
    cloned
}

/// `source`'s WAL flushed, then its `topo-<op_id>` checkpoint: the checkpoint and the two steps'
/// times.
async fn checkpointed(
    source: &ShardEngine,
    op_id: &str,
) -> Result<(slatedb::CheckpointCreateResult, [Duration; 2]), String> {
    let began = std::time::Instant::now();
    source.db.flush().await.map_err(|e| format!("flush: {e}"))?;
    let flushed = began.elapsed();
    let options = CheckpointOptions {
        lifetime: Some(CHECKPOINT_LIFETIME),
        source: None,
        name: Some(format!("topo-{op_id}")),
    };
    let checkpoint = source
        .db
        .create_checkpoint(CheckpointScope::All, &options)
        .await
        .map_err(|e| format!("checkpoint: {e}"))?;
    Ok((
        checkpoint,
        [flushed, began.elapsed().saturating_sub(flushed)],
    ))
}

/// `M`'s log cloned from both checkpoints, each source projected onto its own range, and seeded
/// with its sentinel rows in the same step (C4's seeded clone, `with_initial_rows`): `M` is
/// initialized together with its rows, its fresh `'Y'` among them.
async fn clone_merged(
    pair: &Pair,
    checkpoints: &[slatedb::CheckpointCreateResult],
    seed: Vec<Row>,
) -> Result<(), String> {
    let path = born_home_path(&pair.prefix, pair.home);
    let (identity, value) = crate::shard::open_index::identity_row(pair.home);
    let mut rows: BTreeMap<Vec<u8>, Vec<u8>> = seed.into_iter().collect();
    rows.insert(identity, value);
    let rows: Vec<(bytes::Bytes, bytes::Bytes)> = rows
        .into_iter()
        .map(|(key, value)| (bytes::Bytes::from(key), bytes::Bytes::from(value)))
        .collect();
    let store = pair.sources[0].0.data_store().clone();
    let sources: Vec<_> = pair
        .sources
        .iter()
        .zip(checkpoints)
        .map(|((source, _), checkpoint)| (source.log_path(), checkpoint.id, source.prefix.clone()))
        .collect();
    let [first, second] = <[_; 2]>::try_from(sources).map_err(|_| "a merge has two sources")?;
    let spec = |(log, id, prefix): &(String, _, String)| {
        slatedb::CloneSourceSpec::with_checkpoint(log.clone(), *id)
            .with_projection_range(key_bounds(prefix))
    };
    // A clock-skew refusal is built again (`topology::clone`), adding at most its budget to the
    // pause.
    super::clone::seeded(&*store, &path, |clock| {
        slatedb::admin::AdminBuilder::new(path.as_str(), store.clone())
            .with_system_clock(clock)
            .build()
            .create_clone_builder_from_source(spec(&first))
            .with_source(spec(&second))
            .with_initial_rows(rows.clone())
            .with_initial_filter_policies(crate::keyspace::filter::policies())
            .build()
    })
    .await
}

/// SourcesRetired: one `'T'` into each source, naming `M`, and flushed. The sources stay open,
/// their barriers held, until the release.
/// Why the sources were not retired: before any `'T'` write, or after one was attempted (it may
/// be durable, so the merge only rolls forward).
enum Retiring {
    Before(String),
    After(String),
}

async fn retire_sources(op: &Op<'_>, version: u64) -> Result<(), Retiring> {
    let (pair, op_id) = (op.pair, op.op_id);
    let retired = fence::Retired {
        version: version + 1,
        op_id: op_id.to_string(),
        children: vec![(pair.prefix.clone(), pair.home)],
    };
    let row = serde_json::to_vec(&retired).map_err(|e| Retiring::Before(format!("'T': {e}")))?;
    let after = |e: slatedb::Error| Retiring::After(format!("'T': {e}"));
    for (source, _) in &pair.sources {
        source
            .db
            .put(fence::retired_key(), row.clone())
            .await
            .map_err(after)?;
        source.db.flush().await.map_err(after)?;
    }
    op.phases.mark("'T'");
    Ok(())
}

/// Published: the product born on this instance (`birth`, when the merge carries one), the
/// topology CAS and its install, `M` opened here, both barriers retired to it, and
/// once the sources' held operations drained, the sources retired (after the release, so a held
/// operation is re-routed, never drained as `shard_moving`).
async fn publish(
    op: &Op<'_>,
    now: crate::runtime::MonotonicNow,
    retire: impl FnOnce(super::gate::Reroute),
) -> Result<Published, String> {
    let Op {
        dir,
        store,
        pair,
        op_id,
        birth,
        phases,
    } = *op;
    // The product is born on this instance, as a split's children are (§22 C19): its prefix's
    // ring home need not be the actor, and with no entry the ring's pick would open it elsewhere.
    if let Some(birth) = birth {
        birth
            .born_off_ring(dir, &[pair.prefix.as_str()], op_id)
            .await;
    }
    phases.mark("births");
    let failed = |e: store::WriteError| format!("{e:?}");
    let (topology, etag) = store::read(store).await.map_err(failed)?;
    let next = topology.merged(&pair.prefix, pair.home, op_id)?;
    let etag = store::replace(store, &etag, &next).await.map_err(failed)?;
    let mut shards = next.shards.clone();
    shards.version = next.version;
    dir.install(shards, Some(etag), now);
    phases.mark("cas");
    // The release first: each held operation waits for `M`'s open, then goes to it.
    let range = Range::of(&pair.prefix);
    let (resolver, merged_prefix) = (dir.clone(), pair.prefix.clone());
    let reroute: super::gate::Reroute = Arc::new(move |route: [u8; 16]| {
        let (dir, prefix, ours) = (
            resolver.clone(),
            merged_prefix.clone(),
            range.holds_route(&route),
        );
        Box::pin(async move {
            if !ours {
                return None;
            }
            open_merged(&dir, &prefix).await.ok()
        })
    });
    retire(reroute);
    phases.released();
    let opening = std::time::Instant::now();
    // The merge is published: `M` failing to open here opens on its next request, and the merge
    // goes on to retire its sources.
    let engine = match open_merged(dir, &pair.prefix).await {
        Ok(engine) => Some(engine),
        Err(error) => {
            tracing::warn!(op_id, "a published merge's leaf did not open: {error}");
            None
        }
    };
    phases.record(&format!("open {}", pair.prefix), opening.elapsed());
    if let Some(engine) = &engine {
        phases.note("clone_externals", visited_externals(engine));
        phases.note("tables", named_tables(engine));
    }
    let draining = std::time::Instant::now();
    drain(pair, DRAIN).await;
    phases.record("drain", draining.elapsed());
    for (source, _) in &pair.sources {
        // A newer topology no longer has the source's prefix as a leaf (the variant's meaning).
        dir.retire(&source.prefix, RetirementReason::Split, |_, _| true);
    }
    let (pause, phases, notes) = phases.taken();
    Ok(Published {
        version: next.version,
        merged: (pair.prefix.clone(), pair.home, engine),
        pause,
        phases,
        notes,
    })
}

/// The external databases `M`'s clone visited (Addendum 98), read from open `M`'s manifest with no
/// store read: the clone copies no table; it names each source owning tables and each of their
/// still-referenced ancestors, and loads and checkpoints every one in turn, so its time follows
/// this count.
fn visited_externals(merged: &ShardEngine) -> u64 {
    u64::try_from(merged.db.manifest().external_dbs().len()).unwrap_or(u64::MAX)
}

/// The tables open `M`'s manifest names (Addendum 107, A104 §1), read with no store read: every
/// tree's L0 tables and the tables of its sorted runs, the default tree's and each segment's. `M`'s
/// open resolves each one's path, so an open that grows with them shows here.
fn named_tables(merged: &ShardEngine) -> u64 {
    let manifest = merged.db.manifest();
    let segments = manifest.segments().iter();
    let l0 = (segments.clone().map(|segment| segment.l0().len())).chain([manifest.l0().len()]);
    let runs = segments
        .flat_map(|segment| segment.compacted().iter())
        .chain(manifest.compacted().iter());
    let tables: usize = l0.chain(runs.map(|run| run.sst_views().len())).sum();
    u64::try_from(tables).unwrap_or(u64::MAX)
}

/// Wait, at most `wait`, until neither source holds a queued operation: what the release
/// re-routed is answered before the sources retire.
async fn drain(pair: &Pair, wait: Duration) {
    let drained = async {
        while pair.sources.iter().any(|(s, _)| s.queued_ops() > 0) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    drop(tokio::time::timeout(wait, drained).await);
}

/// `M` opened here. Its prefix is the one the split retired, so the directory may still be
/// closing that incarnation: an open it holds off (`Opening`) is retried within `OPEN_WAIT`. It
/// opens the leaf `M` names and no other (`ShardDirectory::resolve_leaf`).
async fn open_merged(dir: &ShardDirectory, prefix: &str) -> Result<Arc<ShardEngine>, String> {
    let _reason = dir.open_reason(
        prefix,
        crate::sharddir::open_reason::OpenReason::MergeProduct,
    );
    let opening = async {
        loop {
            match dir.resolve_leaf(prefix, Adoption::Internal).await {
                Ok(engine) => return Ok(engine),
                Err(crate::shard_directory::ResolveError::Opening { .. }) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => return Err(format!("open {prefix}: {e:?}")),
            }
        }
    };
    tokio::time::timeout(OPEN_WAIT, opening)
        .await
        .unwrap_or_else(|_| Err(format!("open {prefix}: still opening after {OPEN_WAIT:?}")))
}

/// Undo a merge before `'T'`: collection resumes on both sources and `M`'s lists are deleted, under
/// every home `prepared` (Preparing's lists, if it PUT them) names and every home the sources' rows
/// name now. `M`'s path, if a clone began, is left for the never-leaf sweeper, and the intent's
/// `RolledBack` is the actor's (`Started::finish`).
async fn undo(
    dir: &ShardDirectory,
    store: &dyn ObjectStore,
    pair: &Pair,
    prepared: Option<&Lists>,
) {
    for (source, _) in &pair.sources {
        source.gc_state().gate.set_collection_off(false);
    }
    let now = match merged_rows(pair).await {
        Ok(merged) => lists_of(&merged).unwrap_or_default(),
        Err(_) => Lists::new(),
    };
    let lists: std::collections::BTreeSet<u32> = now
        .keys()
        .chain(prepared.into_iter().flat_map(Lists::keys))
        .copied()
        .collect();
    let snapshot = dir.prefixes();
    let roots: BTreeMap<u32, String> = snapshot
        .shards
        .homes
        .iter()
        .map(|(h, home)| (*h, home.path.clone()))
        .collect();
    for ancestor in &lists {
        if let Some(root) = roots.get(ancestor) {
            for path in [
                lineage::reference_list_path(root, pair.home),
                lineage::supplementary_list_path(root, pair.home),
            ] {
                drop(store.delete(&object_store::path::Path::from(path)).await);
            }
        }
    }
}

#[cfg(test)]
mod tests;
