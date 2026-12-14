//! The fleet coordination repository (PR 6.1-D, completed by 6.1.1-C):
//! ONE per-runtime owner of the cell's coordination documents — this
//! instance's heartbeat, the live heartbeat set, router reports, the
//! desired-count and overrides documents with their CAS versions, the
//! published URL map, and the event outboxes the telemetry drainer
//! clears. The fleet loop, the drainer and the operator surface all go
//! through it, so a runtime cannot end up reading one store while
//! writing another: the store handle itself never leaves this module.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use object_store::{
    GetOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion,
    path::Path as ObjPath,
};
use tokio::time::Instant;

use super::{Desired, Heartbeat, Overrides};

// A leaf this runtime bore is held on it a move cooldown, not the return window (Addendum 154).
pub(crate) mod bearer;
mod drains;
mod members;

/// Coordination documents this instance may address. Naming them here
/// keeps the layout in one place instead of spelling paths at every
/// call site.
const DESIRED_DOC: &str = "fleet/desired.json";
const OVERRIDES_DOC: &str = "fleet/overrides.json";
const URLS_DOC: &str = "fleet/urls.json";
/// The drain marker (`drains`): the runtimes that began a planned drain.
const DRAINS_DOC: &str = "fleet/drains.json";
// Single coordination documents are read sequentially. The same ceiling applies
// to streamed bodies and writes, independent of provider metadata accuracy.
const MAX_DOCUMENT_BYTES: usize = 8 * 1024 * 1024;
/// A population's ceilings: each member document's bytes, and all of them.
const MAX_OBJECT_BYTES: usize = 128 * 1024;
const MAX_TOTAL_BYTES: usize = 8 * 1024 * 1024;
#[expect(
    clippy::cast_possible_truncation,
    reason = "MAX_MEMBERS; the member cap is a small u32 constant and usize is at least 32 bits on every supported target; a checked conversion is not available in a const"
)]
pub(super) const MAX_MEMBERS: usize = crate::config::FleetConfig::MAX_MEMBERS as usize;
pub(super) const DOCUMENT_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);
/// Operator `/status` reuses the tick's latest heartbeat and desired snapshots while fresh.
const OPERATOR_CACHE_TTL: Duration = Duration::from_secs(10);
/// CAS attempts a drain's announcement makes against concurrent ones.
const ANNOUNCE_ATTEMPTS: u32 = 3;

#[derive(Clone)]
struct CachedDoc {
    body: Bytes,
    version: UpdateVersion,
}

#[derive(Clone)]
struct CachedDesired {
    body: Option<Bytes>,
    refreshed_at: Instant,
}

#[derive(Clone)]
struct CachedBeats {
    beats: Arc<[Heartbeat]>,
    refreshed_at: Instant,
}

#[derive(Default)]
struct DocCache {
    docs: HashMap<&'static str, CachedDoc>,
    desired: Option<CachedDesired>,
    beats: Option<CachedBeats>,
}

enum OperatorDesiredCache {
    Miss,
    Hit(Option<serde_json::Value>),
}

fn coordination_doc_key(path: &str) -> Option<&'static str> {
    match path {
        DESIRED_DOC => Some(DESIRED_DOC),
        OVERRIDES_DOC => Some(OVERRIDES_DOC),
        URLS_DOC => Some(URLS_DOC),
        DRAINS_DOC => Some(DRAINS_DOC),
        _ => None,
    }
}

#[derive(Clone, Default)]
pub(crate) struct FleetRepository {
    store: Option<Arc<dyn ObjectStore>>,
    /// What this runtime's heartbeat states beyond liveness. It lives with
    /// the repository the heartbeat is published through, so each runtime
    /// has its own.
    standing: Arc<super::standing::Standing>,
    /// Whom the fleet tick reads, and the copies it revalidates.
    members: Arc<members::Members>,
    /// The leaves this runtime bore (Addendum 154 (a)).
    bearer: Arc<bearer::Bearer>,
    /// ETag revalidation cache for coordination documents and operator desired snapshot.
    docs: Arc<Mutex<DocCache>>,
}

impl FleetRepository {
    pub(crate) fn new(store: Option<Arc<dyn ObjectStore>>) -> Self {
        Self {
            store,
            standing: Arc::default(),
            members: Arc::default(),
            bearer: Arc::default(),
            docs: Arc::default(),
        }
    }

    /// This runtime takes part in its fleet as `instance`: its tick reads
    /// that heartbeat beside the members it names (`read_heartbeat_set`).
    pub(crate) fn join(&self, instance: &str) {
        self.members.join(instance);
    }

    pub(crate) fn standing(&self) -> &super::standing::Standing {
        &self.standing
    }

    /// The leaves this runtime bore, and the window each entry holds its leaf for.
    pub(crate) fn bearer(&self) -> &bearer::Bearer {
        &self.bearer
    }

    /// Whether this runtime participates in fleet coordination.
    pub(crate) fn enabled(&self) -> bool {
        self.store.is_some()
    }

    /// The ownership service of `instance` in this runtime: a fleet's when this repository has a
    /// coordination store, so in fleet mode it opens no shard before its first ring view (edge
    /// change #263). The object that holds the store states whether there is one, as for every
    /// other reader of the fleet (PR 6.1.1-C).
    pub(crate) fn ownership(&self, instance: String) -> crate::ownership::OwnershipService {
        crate::ownership::OwnershipService::of_fleet(instance, self.enabled())
    }

    // -- this instance's own heartbeat ---------------------------------

    pub(crate) async fn publish_heartbeat(
        &self,
        instance: &str,
        hb: &Heartbeat,
    ) -> anyhow::Result<()> {
        let Some(store) = self.store.as_ref() else {
            return Ok(());
        };
        let path = ObjPath::from(format!("fleet/{instance}.json"));
        let body = Bytes::from(serde_json::to_vec(hb)?);
        anyhow::ensure!(body.len() <= 128 * 1024, "heartbeat exceeds byte budget");
        let written = tokio::time::timeout(
            DOCUMENT_DEADLINE,
            store.put(&path, PutPayload::from(body.clone())),
        )
        .await
        .map_err(|_| anyhow::anyhow!("heartbeat publication timed out"))??;
        self.members.seed_heartbeat(path, body, written.e_tag);
        Ok(())
    }

    /// This instance's previous beat, one GET before its first beat (§22 C13): `None` when absent,
    /// unreadable or not a beat (a joiner, by C13's table).
    pub(crate) async fn read_previous_beat(&self, instance: &str) -> Option<Heartbeat> {
        let read = self.read_bytes(&format!("fleet/{instance}.json")).await;
        let (body, _) = read.ok().flatten()?;
        serde_json::from_slice(&body).ok()
    }

    /// The members' heartbeats, each read by name and revalidated, and
    /// listed only to find the members no desired count names (`members`).
    /// An incomplete/invalid snapshot is an error, so the controller retains
    /// its prior ownership view.
    /// The fleet tick's read, and only the tick's: the live draining beats it
    /// finds are recorded as those its next published view read
    /// (`Standing::mark_progress`). Every other reader peeks.
    pub(crate) async fn read_heartbeat_set(&self) -> anyhow::Result<Vec<Heartbeat>> {
        let Some(store) = self.store.as_ref() else {
            return Ok(Vec::new());
        };
        // C14's R1c watch counts on every read answering (`fleet::dead`).
        self.standing.dead().note_read();
        let beats = self.members.heartbeats(store.as_ref()).await?;
        self.standing.dead().note_answered();
        self.standing.read(
            beats
                .iter()
                .filter(|beat| beat.draining && beat.candidacy(crate::shard::now_ms()).live())
                .map(|beat| {
                    let viewed = super::standing::ViewedBeat {
                        boot_id: beat.boot_id.clone(),
                        seq: beat.seq,
                    };
                    (beat.instance.clone(), viewed)
                })
                .collect(),
        );
        self.standing.cache_beats(&beats);
        if let Ok(mut cache) = self.docs.lock() {
            cache.beats = Some(CachedBeats {
                beats: Arc::from(beats.as_slice()),
                refreshed_at: Instant::now(),
            });
        }
        Ok(beats)
    }

    /// The heartbeat set for any reader but the tick (a drain's poll, the
    /// operator view), listed so that every beat in the namespace is seen:
    /// it is not recorded as what a view read.
    pub(crate) async fn peek_heartbeat_set(&self) -> anyhow::Result<Vec<Heartbeat>> {
        self.read_population().await
    }

    /// The router reports, discovered by a listing and revalidated between
    /// listings (`members`).
    pub(crate) async fn read_router_reports(&self) -> anyhow::Result<Vec<serde_json::Value>> {
        let Some(store) = self.store.as_ref() else {
            return Ok(Vec::new());
        };
        self.members.router_reports(store.as_ref()).await
    }

    #[expect(
        clippy::excessive_nesting,
        reason = "FleetRepository::read_population; the population read nests the per-document byte guard inside the chunk stream of each fetched path; flattening it would separate the guard from the document it bounds"
    )]
    async fn read_population(&self) -> anyhow::Result<Vec<Heartbeat>> {
        // The heartbeat namespace also contains the coordination documents.
        // They consume provider work, not member capacity.
        let max_objects = members::MAX_OBJECTS;
        let Some(store) = self.store.as_ref() else {
            return Ok(Vec::new());
        };
        let pass = async {
            let mut paths = Vec::new();
            let mut listed = 0usize;
            let mut listing = store.list(Some(&ObjPath::from("fleet")));
            while let Some(meta) = listing.try_next().await? {
                listed += 1;
                anyhow::ensure!(
                    listed <= max_objects,
                    "fleet population exceeds {max_objects} objects"
                );
                let loc = meta.location.as_ref();
                if !members::is_heartbeat(&meta.location) {
                    continue;
                }
                anyhow::ensure!(
                    meta.size <= MAX_OBJECT_BYTES as u64,
                    "fleet document too large: {loc}"
                );
                paths.push(meta.location);
            }
            paths.sort();
            let mut reads = futures_util::stream::iter(paths)
                .map(|path| async move {
                    let result = store.get(&path).await?;
                    let mut chunks = result.into_stream();
                    let mut raw = Vec::new();
                    while let Some(chunk) = chunks.try_next().await? {
                        anyhow::ensure!(
                            raw.len().saturating_add(chunk.len()) <= MAX_OBJECT_BYTES,
                            "fleet document exceeds byte budget: {path}"
                        );
                        raw.extend_from_slice(&chunk);
                    }
                    Ok::<_, anyhow::Error>(raw)
                })
                .buffered(8);
            let mut bytes = 0usize;
            let mut out = Vec::new();
            while let Some(raw) = reads.try_next().await? {
                bytes += raw.len();
                anyhow::ensure!(
                    bytes <= MAX_TOTAL_BYTES,
                    "fleet population exceeds byte budget"
                );
                out.push(serde_json::from_slice(&raw)?);
            }
            Ok(out)
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), pass)
            .await
            .map_err(|_| anyhow::anyhow!("fleet population read timed out"))?
    }

    // -- coordination documents ----------------------------------------

    /// Absence is distinct from unavailable or corrupt state: only a confirmed
    /// NotFound may bootstrap a count or clear the local override mirror.
    pub(crate) async fn read_desired_state(
        &self,
    ) -> anyhow::Result<(Option<Desired>, Option<UpdateVersion>)> {
        match self.read_bytes(DESIRED_DOC).await? {
            Some((raw, version)) => {
                let doc = serde_json::from_slice::<Desired>(&raw).map_err(|error| {
                    anyhow::anyhow!("invalid fleet document {DESIRED_DOC}: {error}")
                })?;
                validate_desired(&doc)?;
                self.standing.note_desired(Some(doc.computed_at_ms));
                self.note_operator_desired(Some(raw));
                Ok((Some(doc), Some(version)))
            }
            None => {
                self.standing.note_desired(None);
                self.note_operator_desired(None);
                Ok((None, None))
            }
        }
    }

    pub(crate) async fn read_overrides(
        &self,
    ) -> anyhow::Result<(Overrides, Option<UpdateVersion>)> {
        match self.read_typed::<Overrides>(OVERRIDES_DOC).await? {
            Some((doc, version)) => {
                validate_overrides(&doc)?;
                let youngest = doc.entries.values().map(|entry| entry.ms).max();
                self.standing.note_overrides(youngest);
                Ok((doc, Some(version)))
            }
            None => {
                self.standing.note_overrides(None);
                Ok((Overrides::default(), None))
            }
        }
    }

    /// The caller validates each URL's authority before publishing the view.
    pub(crate) async fn read_published_urls(
        &self,
    ) -> anyhow::Result<Option<std::collections::HashMap<String, String>>> {
        let Some((doc, _)) = self
            .read_typed::<std::collections::HashMap<String, String>>(URLS_DOC)
            .await?
        else {
            return Ok(None);
        };
        anyhow::ensure!(doc.len() <= MAX_MEMBERS, "URL map exceeds item budget");
        Ok(Some(doc))
    }

    /// CAS-replace a coordination document: `Some(version)` updates that
    /// exact version, `None` creates. Returns whether it committed.
    pub(crate) async fn replace_document(
        &self,
        doc: FleetDocument,
        body: Vec<u8>,
        version: Option<UpdateVersion>,
    ) -> bool {
        self.replaced_document(doc, body, version).await.is_some()
    }

    /// [`Self::replace_document`], answering the version it wrote when it committed: a writer that
    /// must publish what it wrote needs no read of it (§22: `join::pass`).
    pub(crate) async fn replaced_document(
        &self,
        doc: FleetDocument,
        body: Vec<u8>,
        version: Option<UpdateVersion>,
    ) -> Option<UpdateVersion> {
        let store = self.store.as_ref()?;
        let mode = match version {
            Some(v) => PutMode::Update(v),
            None => PutMode::Create,
        };
        if let Err(error) = validate_write(doc, &body) {
            tracing::warn!(document = doc.path(), %error, "fleet write refused; prior authority retained");
            return None;
        }
        let body = Bytes::from(body);
        // An uncertain PUT is retried from the next authoritative version;
        // callers never erase its durable pending events on timeout.
        let written = tokio::time::timeout(
            DOCUMENT_DEADLINE,
            store.put_opts(
                &ObjPath::from(doc.path()),
                PutPayload::from(body.clone()),
                PutOptions::from(mode),
            ),
        )
        .await
        .ok()?
        .ok()?;
        let next_version = UpdateVersion {
            e_tag: written.e_tag,
            version: written.version,
        };
        if let Ok(mut cache) = self.docs.lock() {
            if next_version.e_tag.is_some() {
                cache.docs.insert(
                    doc.path(),
                    CachedDoc {
                        body: body.clone(),
                        version: next_version.clone(),
                    },
                );
            }
            if doc == FleetDocument::Desired {
                cache.desired = Some(CachedDesired {
                    body: Some(body.clone()),
                    refreshed_at: Instant::now(),
                });
            }
        }
        self.members
            .seed_document(doc, body, next_version.e_tag.clone());
        Some(next_version)
    }

    /// Create the drain marker empty when it is absent, so the tick's
    /// revalidation of it never answers a billed 404 (`drains`). One
    /// conditional PUT as the runtime starts; one that finds it present is
    /// refused by the store, which is the expected answer.
    pub(crate) async fn create_drain_marker(&self) {
        let created = self
            .replace_document(FleetDocument::Drains, b"{\"entries\":[]}".to_vec(), None)
            .await;
        tracing::debug!(created, "fleet drain marker ensured");
    }

    /// Name this runtime (`instance`, `boot_id`) in the drain marker as its
    /// planned drain begins, so every peer's tick reads its draining beat
    /// at the next tick (`drains`). A CAS replace from the version read,
    /// retried on a lost race within the drain's announcement deadline.
    /// Returns whether it committed.
    pub(crate) async fn announce_drain(&self, instance: &str, boot_id: &str) -> bool {
        let entry = drains::Announced {
            instance: instance.to_string(),
            boot_id: boot_id.to_string(),
            at_ms: crate::shard::now_ms(),
        };
        for _ in 0..ANNOUNCE_ATTEMPTS {
            let read = match self.read_bytes(DRAINS_DOC).await {
                Ok(read) => read,
                Err(error) => {
                    tracing::warn!(%error, "fleet drain marker unreadable");
                    continue;
                }
            };
            let (marker, version) = match read {
                Some((body, version)) => (
                    serde_json::from_slice::<drains::Drains>(&body).unwrap_or_default(),
                    Some(version),
                ),
                None => (drains::Drains::default(), None),
            };
            let marker = marker.announcing(entry.clone(), entry.at_ms);
            let Ok(body) = serde_json::to_vec(&marker) else {
                return false;
            };
            if self
                .replace_document(FleetDocument::Drains, body, version)
                .await
            {
                return true;
            }
        }
        false
    }

    /// One document's bytes with the version a CAS clear needs — the
    /// event drainer's read.
    pub(crate) async fn read_doc(
        &self,
        doc: FleetDocument,
    ) -> anyhow::Result<Option<(Bytes, UpdateVersion)>> {
        self.read_bytes(doc.path()).await
    }

    async fn read_bytes(&self, path: &str) -> anyhow::Result<Option<(Bytes, UpdateVersion)>> {
        let Some(store) = self.store.as_ref() else {
            return Ok(None);
        };
        let doc_key = coordination_doc_key(path);
        let cached = doc_key.and_then(|key| self.cached_doc(key));
        let options = GetOptions {
            if_none_match: cached.as_ref().and_then(|hit| hit.version.e_tag.clone()),
            ..GetOptions::default()
        };
        let read = async {
            let got = match store.get_opts(&ObjPath::from(path), options).await {
                Ok(result) => result,
                Err(object_store::Error::NotModified { .. }) => {
                    let hit = cached
                        .ok_or_else(|| anyhow::anyhow!("fleet document {path} never read"))?;
                    return Ok(Some((hit.body, hit.version)));
                }
                Err(object_store::Error::NotFound { .. }) => {
                    self.remove_cached_doc(doc_key);
                    return Ok(None);
                }
                Err(error) => return Err(error.into()),
            };
            anyhow::ensure!(
                got.meta.size <= MAX_DOCUMENT_BYTES as u64,
                "fleet document exceeds byte budget: {path}"
            );
            let version = UpdateVersion {
                e_tag: got.meta.e_tag.clone(),
                version: got.meta.version.clone(),
            };
            let mut chunks = got.into_stream();
            let mut body = Vec::new();
            while let Some(chunk) = chunks.try_next().await? {
                anyhow::ensure!(
                    body.len().saturating_add(chunk.len()) <= MAX_DOCUMENT_BYTES,
                    "fleet body exceeds byte budget: {path}"
                );
                body.extend_from_slice(&chunk);
            }
            let body = Bytes::from(body);
            self.store_cached_doc(doc_key, body.clone(), version.clone());
            Ok(Some((body, version)))
        };
        tokio::time::timeout(DOCUMENT_DEADLINE, read)
            .await
            .map_err(|_| anyhow::anyhow!("fleet document read timed out: {path}"))?
    }

    fn cached_doc(&self, key: &'static str) -> Option<CachedDoc> {
        self.docs.lock().ok()?.docs.get(key).cloned()
    }

    fn remove_cached_doc(&self, doc_key: Option<&'static str>) {
        if let Some(key) = doc_key
            && let Ok(mut cache) = self.docs.lock()
        {
            cache.docs.remove(key);
        }
    }

    fn store_cached_doc(&self, doc_key: Option<&'static str>, body: Bytes, version: UpdateVersion) {
        if let Some(key) = doc_key
            && version.e_tag.is_some()
            && let Ok(mut cache) = self.docs.lock()
        {
            cache.docs.insert(key, CachedDoc { body, version });
        }
    }

    fn note_operator_desired(&self, body: Option<Bytes>) {
        if let Ok(mut cache) = self.docs.lock() {
            cache.desired = Some(CachedDesired {
                body,
                refreshed_at: Instant::now(),
            });
        }
    }

    fn cached_operator_beats(&self) -> Option<Arc<[Heartbeat]>> {
        let cached = self.docs.lock().ok()?.beats.clone()?;
        (cached.refreshed_at.elapsed() <= OPERATOR_CACHE_TTL).then_some(cached.beats)
    }

    fn cached_operator_desired(&self) -> OperatorDesiredCache {
        let Some(desired) = self.docs.lock().ok().and_then(|c| c.desired.clone()) else {
            return OperatorDesiredCache::Miss;
        };
        if desired.refreshed_at.elapsed() > OPERATOR_CACHE_TTL {
            return OperatorDesiredCache::Miss;
        }
        match desired.body {
            Some(raw) => OperatorDesiredCache::Hit(serde_json::from_slice(&raw).ok()),
            None => OperatorDesiredCache::Hit(None),
        }
    }

    /// What the operator surface shows about the cell: the live
    /// heartbeat set and the desired-count document. Reuses the fleet
    /// tick's fresh snapshots when available, falling back to a store
    /// read when cold or stale.
    pub(crate) async fn operator_snapshot(
        &self,
    ) -> (Option<Vec<serde_json::Value>>, Option<serde_json::Value>) {
        if !self.enabled() {
            return (None, None);
        }
        let heartbeats = match self.cached_operator_beats() {
            Some(items) => Some(
                items
                    .iter()
                    .filter_map(|hb| serde_json::to_value(hb).ok())
                    .collect(),
            ),
            None => self.peek_heartbeat_set().await.ok().map(|items| {
                items
                    .into_iter()
                    .filter_map(|hb| serde_json::to_value(hb).ok())
                    .collect()
            }),
        };
        let desired = match self.cached_operator_desired() {
            OperatorDesiredCache::Hit(cached) => cached,
            OperatorDesiredCache::Miss => self
                .read_typed::<serde_json::Value>(DESIRED_DOC)
                .await
                .inspect_err(|error| tracing::warn!(%error, "fleet operator document unavailable"))
                .ok()
                .flatten()
                .map(|(doc, _)| doc),
        };
        (heartbeats, desired)
    }

    async fn read_typed<T: serde::de::DeserializeOwned>(
        &self,
        doc: &str,
    ) -> anyhow::Result<Option<(T, UpdateVersion)>> {
        let Some((raw, version)) = self.read_bytes(doc).await? else {
            return Ok(None);
        };
        let value = serde_json::from_slice::<T>(&raw)
            .map_err(|error| anyhow::anyhow!("invalid fleet document {doc}: {error}"))?;
        Ok(Some((value, version)))
    }
}

fn validate_desired(doc: &Desired) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=MAX_MEMBERS as u64).contains(&doc.count),
        "desired count exceeds fleet budget"
    );
    anyhow::ensure!(doc.epoch < u64::MAX, "desired epoch exhausted");
    anyhow::ensure!(
        doc.pending_events.len() <= 64,
        "desired outbox exceeds item budget"
    );
    Ok(())
}

pub(super) fn validate_overrides(doc: &Overrides) -> anyhow::Result<()> {
    anyhow::ensure!(
        doc.entries.len() <= MAX_MEMBERS,
        "override map exceeds item budget"
    );
    anyhow::ensure!(
        doc.pending_events.len() <= 64,
        "override outbox exceeds item budget"
    );
    anyhow::ensure!(
        doc.members
            .as_ref()
            .is_none_or(|members| members.len() <= MAX_MEMBERS),
        "override members exceed item budget"
    );
    Ok(())
}

/// Every CAS publication must remain readable by the same owner. Byte and
/// semantic ceilings are checked before storage, including outbox-clear writes.
fn validate_write(doc: FleetDocument, body: &[u8]) -> anyhow::Result<()> {
    anyhow::ensure!(
        body.len() <= MAX_DOCUMENT_BYTES,
        "fleet write exceeds byte budget"
    );
    match doc {
        FleetDocument::Desired => validate_desired(&serde_json::from_slice(body)?),
        FleetDocument::Overrides => validate_overrides(&serde_json::from_slice(body)?),
        FleetDocument::Drains => Ok(serde_json::from_slice::<drains::Drains>(body).map(drop)?),
    }
}

/// The coordination documents a runtime may write. A closed set, so a
/// caller cannot invent a path the repository does not own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FleetDocument {
    Desired,
    Overrides,
    Drains,
}

impl FleetDocument {
    pub(crate) fn path(self) -> &'static str {
        match self {
            FleetDocument::Desired => DESIRED_DOC,
            FleetDocument::Overrides => OVERRIDES_DOC,
            FleetDocument::Drains => DRAINS_DOC,
        }
    }
}

#[cfg(test)]
mod population_tests {
    use super::*;

    #[tokio::test(crate = "crate::test_rt")]
    async fn population_reads_are_ordered_and_corruption_is_not_empty_membership() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let repository = FleetRepository::new(Some(store.clone()));
        for n in [3, 1, 2] {
            store
                .put(
                    &ObjPath::from(format!("routers/{n}.json")),
                    PutPayload::from(format!("{{\"n\":{n}}}")),
                )
                .await
                .unwrap();
        }
        let rows = repository.read_router_reports().await.unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| r["n"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        store
            .put(
                &ObjPath::from("routers/2.json"),
                PutPayload::from("invalid".to_string()),
            )
            .await
            .unwrap();
        assert!(repository.read_router_reports().await.is_err());
    }

    /// C13's previous beat (one GET before the first beat): the stored beat when there is one,
    /// and none when the beat is absent or not a beat, which C13 reads as a joiner (#183's
    /// survivor `read_previous_beat` as `None`).
    #[tokio::test(crate = "crate::test_rt")]
    async fn the_previous_beat_is_the_stored_one_and_none_when_absent_or_not_a_beat() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let repository = FleetRepository::new(Some(store.clone()));
        assert!(
            repository.read_previous_beat("streams-1").await.is_none(),
            "absent"
        );
        let beat = r#"{"instance":"streams-1","ts_ms":1795000000123,"rps":0.0,"owned_shards":[],"draining":false,"url":"https://streams-1.invalid"}"#;
        let path = ObjPath::from("fleet/streams-1.json");
        store.put(&path, PutPayload::from(beat)).await.unwrap();
        let read = repository.read_previous_beat("streams-1").await;
        let seen = read.map(|beat| (beat.instance, beat.ts_ms));
        assert_eq!(seen, Some(("streams-1".to_string(), 1_795_000_000_123)));
        store
            .put(&path, PutPayload::from("not a beat"))
            .await
            .unwrap();
        assert!(
            repository.read_previous_beat("streams-1").await.is_none(),
            "not a beat"
        );
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn population_object_and_byte_budgets_fail_closed() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let repository = FleetRepository::new(Some(store.clone()));
        store
            .put(
                &ObjPath::from("routers/large"),
                PutPayload::from(vec![b' '; 128 * 1024 + 1]),
            )
            .await
            .unwrap();
        assert!(
            repository
                .read_router_reports()
                .await
                .unwrap_err()
                .to_string()
                .contains("large")
        );
        store.delete(&ObjPath::from("routers/large")).await.unwrap();
        for n in 0..4097 {
            store
                .put(
                    &ObjPath::from(format!("routers/{n:04}")),
                    PutPayload::from("{}".to_string()),
                )
                .await
                .unwrap();
        }
        assert!(
            repository
                .read_router_reports()
                .await
                .unwrap_err()
                .to_string()
                .contains("4096")
        );
    }

    /// The heartbeat namespace holds at most MAX_MEMBERS beats and the
    /// four coordination documents: a full fleet reads all its beats,
    /// and one object more fails the pass.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_full_fleet_reads_and_one_object_more_fails() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let repository = FleetRepository::new(Some(store.clone()));
        for doc in ["desired", "overrides", "urls", "drains"] {
            store
                .put(
                    &ObjPath::from(format!("fleet/{doc}.json")),
                    PutPayload::from("{}".to_string()),
                )
                .await
                .unwrap();
        }
        for n in 0..MAX_MEMBERS {
            let beat = format!(
                r#"{{"instance":"m{n:04}","ts_ms":0,"rps":0,"owned_shards":[],"draining":false}}"#
            );
            store
                .put(
                    &ObjPath::from(format!("fleet/m{n:04}.json")),
                    PutPayload::from(beat),
                )
                .await
                .unwrap();
        }
        let beats = repository.peek_heartbeat_set().await.unwrap();
        assert_eq!(beats.len(), MAX_MEMBERS);
        store
            .put(
                &ObjPath::from("fleet/extra"),
                PutPayload::from("{}".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(
            repository
                .peek_heartbeat_set()
                .await
                .unwrap_err()
                .to_string(),
            "fleet population exceeds 4100 objects"
        );
    }
}

#[cfg(test)]
#[path = "repository/document_tests.rs"]
mod document_tests;

#[cfg(test)]
mod ownership_tests {
    use super::FleetRepository;

    /// A repository with a coordination store mints a fleet's ownership service, which awaits
    /// its first view; one without mints a fleet-off service, which never does.
    #[test]
    fn a_repository_with_a_store_mints_a_fleets_ownership() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let fleet = FleetRepository::new(Some(store)).ownership("streams-1".to_string());
        let single = FleetRepository::new(None).ownership("streams".to_string());
        assert_eq!((fleet.instance(), fleet.awaits_view()), ("streams-1", true));
        assert_eq!(
            (single.instance(), single.awaits_view()),
            ("streams", false)
        );
    }
}

#[cfg(test)]
mod viewed_tests {
    use super::FleetRepository;
    use object_store::{ObjectStoreExt, PutPayload, memory::InMemory, path::Path};
    use std::sync::Arc;

    /// A drain's completion rests on `viewed` naming the beats the published
    /// view read, so only the tick's read may record them, and only live
    /// draining beats are recorded (a stopped instance's last document stays
    /// behind, draining, for good).
    #[tokio::test(crate = "crate::test_rt")]
    async fn only_the_ticks_read_records_the_draining_beats_its_view_read() {
        let store = Arc::new(InMemory::new());
        let now = crate::shard::now_ms();
        for (instance, draining, ts_ms) in [
            ("streams-1", true, now),
            ("streams-2", false, now),
            ("streams-3", true, now - 60_000),
        ] {
            let document = format!(
                r#"{{"instance":"{instance}","ts_ms":{ts_ms},"rps":0.0,"owned_shards":[],"draining":{draining},"boot_id":"b","seq":7}}"#
            );
            store
                .put(
                    &Path::from(format!("fleet/{instance}.json")),
                    PutPayload::from(document),
                )
                .await
                .unwrap();
        }
        let repository = FleetRepository::new(Some(store));
        let (listed, _) = repository.operator_snapshot().await;
        assert_eq!(listed.map(|beats| beats.len()), Some(3));
        repository.standing().mark_progress();
        assert!(
            repository.standing().viewed().is_empty(),
            "the operator's read is not what the tick's view read"
        );
        assert_eq!(repository.read_heartbeat_set().await.unwrap().len(), 3);
        repository.standing().mark_progress();
        let viewed = repository.standing().viewed();
        assert_eq!(viewed.keys().collect::<Vec<_>>(), ["streams-1"]);
        assert_eq!(
            (
                viewed["streams-1"].boot_id.as_str(),
                viewed["streams-1"].seq
            ),
            ("b", 7)
        );
    }
}
