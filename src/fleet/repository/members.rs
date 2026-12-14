//! The fleet tick's member reads, without a listing at every pass (E7). The
//! tick used to list `fleet/` and `routers/` at every pass: two Class A
//! requests every two seconds on every server, each priced as ten GETs
//! (`docs/TIGRIS-404-COST.md` §3), and 89% of an idle server's LISTs.
//!
//! One read GETs, by name: the desired document, then the heartbeats of the
//! ordinals its count names (`streams-1..=count`), of every member a read
//! found before, and of this runtime (`Members::join`). An ordinal within the
//! count that boots is read by the first pass that starts after its first
//! beat lands, as when the tick listed, and so is an ordinal a count rise
//! names, in the pass that reads the rise. A member no count names (above the
//! count, or not an ordinal) is found by a listing of `fleet/` on the first
//! read and on every `LIST_EVERY`th read after it, and is read at every read
//! from then on, a later listing that misses it included (§22 C15: a listing
//! adds members, and a held beat goes only when its own GET answers that it is
//! absent). An absent ordinal within the count answers a billed 404 at
//! every read; when more than `MAX_PROBES` of them are absent the read lists
//! instead, so the members that do not exist never cost more than the
//! listing the tick made before. A read that would name more documents than
//! the namespace may hold (`MAX_OBJECTS`) lists it instead too, so a read
//! fails on that bound only when its listing finds the namespace over it.
//! Router reports carry names the servers are not configured with
//! (`ROUTER_NAME`): a listing on the same cadence discovers them, and the
//! reads between GET the reports it found.
//!
//! Every GET of a document read before carries the ETag of that copy: one
//! that has not changed answers 304 Not Modified, which the store does not
//! bill, and the copy is read again. Each reader judges a heartbeat's age on
//! its own clock, so a member that stops beating ages out of the ring
//! exactly as before. A drain's poll and the operator view still list the
//! heartbeats (`read_population`): they are rare, and they must see every
//! beat in the namespace.
//!
//! The members a read finds are read again on one read in `PEER_READ_TICKS`
//! (item 8): a heartbeat is rewritten at every beat, so each such GET is a
//! billed 200, while liveness is judged at 30 s and every scale decision
//! sustains 20 s. The reads between GET the desired document, this runtime's
//! own beat, every counted ordinal not yet held (so a count rise, a booting
//! ordinal and a joining instance are read as soon as before), every counted
//! ordinal whose held beat is draining or not live (so an ordinal stopped at a
//! scale-in that boots again is read within a tick, not at the next peer read:
//! GATE-DECISION-meas-full-forward-wedge Addendum 20 (a)) and the drain
//! marker (`drains`), and keep every other copy. A runtime the marker names
//! as draining is read at every read until a draining beat of the named boot
//! is held, so a planned drain's peers read it within a tick, as before.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use object_store::{GetOptions, ObjectStore, path::Path as ObjPath};

use super::drains::Drains;
use super::{
    DESIRED_DOC, DOCUMENT_DEADLINE, DRAINS_DOC, Desired, Heartbeat, MAX_DOCUMENT_BYTES,
    MAX_MEMBERS, MAX_OBJECT_BYTES, MAX_TOTAL_BYTES, OVERRIDES_DOC, URLS_DOC, validate_desired,
};

/// A listing rediscovers a population on this many reads: once a minute at
/// the tick's period.
const LIST_EVERY: u32 = 30;
/// The absent ordinals one read asks for by name. Each answers a billed 404
/// and a listing is priced as ten GETs, so from ten on a listing finds the
/// members that exist at no greater cost.
const MAX_PROBES: usize = 9;
/// The heartbeat namespace's objects: its members and the four
/// coordination documents beside them. A listing past it fails, and a read
/// that would name more by name lists instead.
pub(super) const MAX_OBJECTS: usize = MAX_MEMBERS + 4;
/// The members a read found are read again on one read in this many: every
/// 6 s at the tick's period.
pub(super) const PEER_READ_TICKS: u32 = 3;
/// Member documents read at once.
const READS_AT_ONCE: usize = 8;

/// A document as last read: its body, and the ETag naming that body.
#[derive(Clone)]
struct Held {
    e_tag: Option<String>,
    body: Bytes,
}

/// The documents one read found present, by path.
type Copies = BTreeMap<ObjPath, Held>;

/// Whom the tick reads, and the copies it revalidates.
pub(super) struct Members {
    /// This runtime's own heartbeat, once it has joined.
    own: Mutex<Option<ObjPath>>,
    /// The desired document as last read: its count names the ordinals.
    desired: Mutex<Option<Held>>,
    /// The drain marker as last read: the draining runtimes read at every
    /// read.
    drains: Mutex<Option<Held>>,
    heartbeats: Mutex<Found>,
    routers: Mutex<Found>,
    /// Every member is read on one read in this many: `PEER_READ_TICKS`.
    peer_read_ticks: u32,
    /// The reader's clock, on which a held beat's age is judged.
    clock: fn() -> i64,
}

impl Default for Members {
    fn default() -> Self {
        Members {
            own: Mutex::default(),
            desired: Mutex::default(),
            drains: Mutex::default(),
            heartbeats: Mutex::default(),
            routers: Mutex::default(),
            peer_read_ticks: PEER_READ_TICKS,
            clock: crate::shard::now_ms,
        }
    }
}

/// Which members a read read: a listing's (and so every member), every
/// member by name, or only those a read between every-member reads names.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pass {
    Listed,
    Every,
    Between,
}

/// What a population's reads found, and when it was last listed.
#[derive(Default)]
struct Found {
    copies: Copies,
    /// Reads since the last listing; `None` until a listing has succeeded.
    since_listing: Option<u32>,
    /// Reads since every member was last read; `None` until one has.
    since_peers: Option<u32>,
}

impl Found {
    /// Whether the next read lists: the first does, and so does every
    /// `LIST_EVERY`th after the last listing.
    fn listing_due(&self) -> bool {
        self.since_listing
            .is_none_or(|reads| reads + 1 >= LIST_EVERY)
    }

    /// Whether the next read reads every member: the first does, and so
    /// does every `every`th after the last that did.
    fn peers_due(&self, every: u32) -> bool {
        self.since_peers.is_none_or(|reads| reads + 1 >= every)
    }

    /// A read of `pass` found `copies`.
    fn found(&mut self, copies: Copies, pass: Pass) {
        self.copies = copies;
        self.since_listing = if pass == Pass::Listed {
            Some(0)
        } else {
            self.since_listing.map(|reads| reads + 1)
        };
        self.since_peers = if pass == Pass::Between {
            self.since_peers.map(|reads| reads + 1)
        } else {
            Some(0)
        };
    }
}

impl Members {
    /// The tick reads `instance`'s heartbeat, this runtime's own, at every
    /// read.
    pub(super) fn join(&self, instance: &str) {
        if let Ok(mut own) = self.own.lock() {
            *own = Some(heartbeat_path(instance));
        }
    }

    /// Seed this runtime's own freshly published heartbeat so the next tick
    /// revalidates it with `If-None-Match` (`304`) instead of a billed `200`.
    pub(super) fn seed_heartbeat(&self, path: ObjPath, body: Bytes, e_tag: Option<String>) {
        if e_tag.is_none() {
            return;
        }
        let is_own = self
            .own
            .lock()
            .ok()
            .is_some_and(|own| own.as_ref() == Some(&path));
        if !is_own {
            return;
        }
        if let Ok(mut heartbeats) = self.heartbeats.lock() {
            heartbeats.copies.insert(path, Held { e_tag, body });
        }
    }

    /// Seed a coordination document written by this runtime so the next tick
    /// revalidates it with `If-None-Match` (`304`).
    pub(super) fn seed_document(
        &self,
        doc: super::FleetDocument,
        body: Bytes,
        e_tag: Option<String>,
    ) {
        if e_tag.is_none() {
            return;
        }
        let target = match doc {
            super::FleetDocument::Desired => &self.desired,
            super::FleetDocument::Drains => &self.drains,
            super::FleetDocument::Overrides => return,
        };
        if let Ok(mut held) = target.lock() {
            *held = Some(Held { e_tag, body });
        }
    }

    /// Every member heartbeat present, in path order.
    pub(super) async fn heartbeats(
        &self,
        store: &dyn ObjectStore,
    ) -> anyhow::Result<Vec<Heartbeat>> {
        let own = self.own.lock().map(|own| own.clone()).unwrap_or_default();
        let desired = held_copy(&self.desired);
        let drains = held_copy(&self.drains);
        let (held, due, peers_due) = snapshot(&self.heartbeats, self.peer_read_ticks);
        let now_ms = (self.clock)();
        let (desired, drains, read, pass) = within_deadline(async {
            let desired = read_one(
                store,
                ObjPath::from(DESIRED_DOC),
                desired,
                MAX_DOCUMENT_BYTES,
            )
            .await?
            .map(|(_, copy)| copy);
            let drains = read_one(store, ObjPath::from(DRAINS_DOC), drains, MAX_DOCUMENT_BYTES)
                .await?
                .map(|(_, copy)| copy);
            let named = named(counted(desired.as_ref()), own.clone());
            let absent = named.iter().filter(|path| !held.contains_key(*path));
            let probes = absent.count();
            let by_name: BTreeSet<ObjPath> = held.keys().cloned().chain(named.clone()).collect();
            let pass = if due || probes > MAX_PROBES || by_name.len() > MAX_OBJECTS {
                Pass::Listed
            } else if peers_due {
                Pass::Every
            } else {
                Pass::Between
            };
            let read = match pass {
                Pass::Listed => {
                    let listed = list(store, "fleet", MAX_OBJECTS, is_heartbeat).await?;
                    read_each(store, listed_and_held(listed, &held), &held).await?
                }
                Pass::Every => read_each(store, by_name, &held).await?,
                Pass::Between => {
                    let paths = between(&named, own, &held, drains.as_ref(), now_ms);
                    let read = read_each(store, paths.clone(), &held).await?;
                    kept(held.clone(), &paths, read)
                }
            };
            Ok((desired, drains, read, pass))
        })
        .await?;
        let beats = parsed(&read)?;
        for (population, copy) in [(&self.desired, desired), (&self.drains, drains)] {
            if let Ok(mut held) = population.lock() {
                *held = copy;
            }
        }
        found(&self.heartbeats, read, pass);
        Ok(beats)
    }

    /// Every router report present, in path order: those a listing
    /// discovered, listed again on every `LIST_EVERY`th read.
    pub(super) async fn router_reports(
        &self,
        store: &dyn ObjectStore,
    ) -> anyhow::Result<Vec<serde_json::Value>> {
        let (held, listed, _) = snapshot(&self.routers, 1);
        let read = within_deadline(async {
            let paths = if listed {
                list(store, "routers", MAX_MEMBERS, |_| true).await?
            } else {
                held.keys().cloned().collect()
            };
            read_each(store, paths, &held).await
        })
        .await?;
        let reports = parsed(&read)?;
        let pass = if listed { Pass::Listed } else { Pass::Every };
        found(&self.routers, read, pass);
        Ok(reports)
    }
}

/// The copies a population holds, whether its next read lists, and whether
/// it reads every member.
fn snapshot(population: &Mutex<Found>, every: u32) -> (Copies, bool, bool) {
    population
        .lock()
        .map(|found| {
            let copies = found.copies.clone();
            (copies, found.listing_due(), found.peers_due(every))
        })
        .unwrap_or_else(|_| (Copies::new(), true, true))
}

/// A population's read of `pass` found `copies`.
fn found(population: &Mutex<Found>, copies: Copies, pass: Pass) {
    if let Ok(mut population) = population.lock() {
        population.found(copies, pass);
    }
}

/// A single document's copy as last read.
fn held_copy(document: &Mutex<Option<Held>>) -> Option<Held> {
    document.lock().map(|copy| copy.clone()).unwrap_or_default()
}

/// What a read between the reads of every member names: this runtime's own
/// beat, every counted ordinal not held or held under a beat that is draining
/// or not live at `now_ms` (one the ring does not count: Addendum 20 (a)),
/// and every runtime the drain marker
/// names whose held beat is of the named boot and not yet draining. A marker
/// entry for a boot the held beat does not carry is stale and names nothing;
/// one for a member not held names nothing either (a counted ordinal is read
/// as one not held, any other by the next listing).
fn between(
    named: &BTreeSet<ObjPath>,
    own: Option<ObjPath>,
    held: &Copies,
    drains: Option<&Held>,
    now_ms: i64,
) -> BTreeSet<ObjPath> {
    let marker = drains
        .and_then(|copy| serde_json::from_slice::<Drains>(&copy.body).ok())
        .unwrap_or_default();
    let draining = marker.entries.iter().filter_map(|entry| {
        let path = heartbeat_path(&entry.instance);
        let beat = held
            .get(&path)
            .and_then(|copy| serde_json::from_slice::<Heartbeat>(&copy.body).ok())?;
        (beat.boot_id == entry.boot_id && !beat.draining).then_some(path)
    });
    let uncounted = |path: &&ObjPath| {
        held.get(*path)
            .and_then(|copy| serde_json::from_slice::<Heartbeat>(&copy.body).ok())
            .is_none_or(|beat| beat.draining || !beat.candidacy(now_ms).live())
    };
    named
        .iter()
        .filter(uncounted)
        .cloned()
        .chain(own)
        .chain(draining)
        .collect()
}

/// What a listing's read names: every document `listed`, and every one `held` by name (§22
/// C15). A listing adds members and never removes one: a held beat it missed is read again,
/// and goes only when its own GET answers that it is absent.
fn listed_and_held(listed: BTreeSet<ObjPath>, held: &Copies) -> BTreeSet<ObjPath> {
    listed.into_iter().chain(held.keys().cloned()).collect()
}

/// `held` with each of `asked` replaced by what `read` found of it: one the
/// read found absent is gone.
fn kept(mut held: Copies, asked: &BTreeSet<ObjPath>, read: Copies) -> Copies {
    held.retain(|path, _| !asked.contains(path));
    held.extend(read);
    held
}

/// `instance`'s heartbeat document.
fn heartbeat_path(instance: &str) -> ObjPath {
    ObjPath::from(format!("fleet/{instance}.json"))
}

/// The ordinals the desired document counts: its count when it is present
/// and valid, else the first, which every ring holds. The tick refuses an
/// invalid document itself before it publishes a view
/// (`read_desired_state`), so naming fewer members then changes nothing.
fn counted(desired: Option<&Held>) -> u64 {
    desired
        .and_then(|copy| serde_json::from_slice::<Desired>(&copy.body).ok())
        .filter(|doc| validate_desired(doc).is_ok())
        .map_or(1, |doc| doc.count)
}

/// The heartbeats a read names: `streams-1..=count`, and `own`.
fn named(count: u64, own: Option<ObjPath>) -> BTreeSet<ObjPath> {
    (1..=count)
        .map(|ordinal| heartbeat_path(&format!("streams-{ordinal}")))
        .chain(own)
        .collect()
}

/// Whether a document under `fleet/` is a member's heartbeat: a JSON
/// document other than the four coordination documents.
pub(super) fn is_heartbeat(path: &ObjPath) -> bool {
    let path = path.as_ref();
    path.ends_with(".json") && ![DESIRED_DOC, OVERRIDES_DOC, URLS_DOC, DRAINS_DOC].contains(&path)
}

async fn within_deadline<T>(read: impl Future<Output = anyhow::Result<T>>) -> anyhow::Result<T> {
    tokio::time::timeout(DOCUMENT_DEADLINE, read)
        .await
        .map_err(|_| anyhow::anyhow!("fleet population read timed out"))?
}

/// The documents under `prefix` that `keep` names, each within the member
/// ceiling; a listing of more than `max_objects` objects fails.
async fn list(
    store: &dyn ObjectStore,
    prefix: &str,
    max_objects: usize,
    keep: fn(&ObjPath) -> bool,
) -> anyhow::Result<BTreeSet<ObjPath>> {
    let (mut paths, mut listed) = (BTreeSet::new(), 0usize);
    let mut listing = store.list(Some(&ObjPath::from(prefix)));
    while let Some(meta) = listing.try_next().await? {
        listed += 1;
        anyhow::ensure!(
            listed <= max_objects,
            "fleet population exceeds {max_objects} objects"
        );
        if keep(&meta.location) {
            anyhow::ensure!(
                meta.size <= MAX_OBJECT_BYTES as u64,
                "fleet document too large: {}",
                meta.location
            );
            paths.insert(meta.location);
        }
    }
    Ok(paths)
}

/// Each of `paths` present (one absent is left out), revalidating each copy
/// `held` names. An incomplete read is an error: the controller then keeps
/// its prior ownership view. `paths` is a listing's, or names no more than
/// `MAX_OBJECTS` documents.
async fn read_each(
    store: &dyn ObjectStore,
    paths: BTreeSet<ObjPath>,
    held: &Copies,
) -> anyhow::Result<Copies> {
    let mut reads = futures_util::stream::iter(paths)
        .map(|path| {
            let copy = held.get(&path).cloned();
            read_one(store, path, copy, MAX_OBJECT_BYTES)
        })
        .buffered(READS_AT_ONCE);
    let (mut read, mut bytes) = (Copies::new(), 0usize);
    while let Some(found) = reads.try_next().await? {
        let Some((path, copy)) = found else {
            continue;
        };
        bytes += copy.body.len();
        anyhow::ensure!(
            bytes <= MAX_TOTAL_BYTES,
            "fleet population exceeds byte budget"
        );
        read.insert(path, copy);
    }
    Ok(read)
}

/// One document of at most `max_bytes`: `held` again when the store answers
/// that it has not changed, `None` when it is absent.
async fn read_one(
    store: &dyn ObjectStore,
    path: ObjPath,
    held: Option<Held>,
    max_bytes: usize,
) -> anyhow::Result<Option<(ObjPath, Held)>> {
    let options = GetOptions {
        if_none_match: held.as_ref().and_then(|copy| copy.e_tag.clone()),
        ..GetOptions::default()
    };
    let got = match store.get_opts(&path, options).await {
        Ok(got) => got,
        Err(object_store::Error::NotModified { .. }) => {
            let copy = held.ok_or_else(|| anyhow::anyhow!("fleet document {path} never read"))?;
            return Ok(Some((path, copy)));
        }
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    anyhow::ensure!(
        got.meta.size <= max_bytes as u64,
        "fleet document too large: {path}"
    );
    let e_tag = got.meta.e_tag.clone();
    let mut chunks = got.into_stream();
    let mut body = Vec::new();
    while let Some(chunk) = chunks.try_next().await? {
        anyhow::ensure!(
            body.len().saturating_add(chunk.len()) <= max_bytes,
            "fleet document exceeds byte budget: {path}"
        );
        body.extend_from_slice(&chunk);
    }
    let body = Bytes::from(body);
    Ok(Some((path, Held { e_tag, body })))
}

/// Every copy's document; one that does not parse fails the read, so a
/// corrupt member never reads as an absent one.
fn parsed<T: serde::de::DeserializeOwned>(read: &Copies) -> anyhow::Result<Vec<T>> {
    read.iter()
        .map(|(path, copy)| {
            serde_json::from_slice(&copy.body)
                .map_err(|error| anyhow::anyhow!("invalid fleet member {path}: {error}"))
        })
        .collect()
}

#[cfg(test)]
impl Members {
    /// Members that read every member at every read: the reads the tests of
    /// listing, probing and ceilings describe, apart from the cadence.
    fn reading_every_member() -> Self {
        Members {
            peer_read_ticks: 1,
            ..Members::default()
        }
    }

    /// Members on the cadence whose clock reads zero: the cadence tests' beats, published at
    /// small times, are live.
    fn on_the_cadence() -> Self {
        Members {
            clock: || 0,
            ..Members::default()
        }
    }
}

#[cfg(test)]
mod tests;
