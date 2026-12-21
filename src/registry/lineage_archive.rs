//! Immutable lineage archive pages (`segmap::archive`).
//!
//! A sealed segment keeps its records for the life of its incarnation, so
//! the descriptor's segment map grew with every split and merge and an
//! incarnation ran out of map after 63 splits. Sealed segments that no live
//! segment descends from directly now leave the map in batches. Each batch
//! is one immutable object beside the descriptors, written create-if-absent
//! BEFORE the descriptor write that drops its segments and names the page:
//!
//! - a crash between the two leaves a page the descriptor does not name.
//!   The next batch finds it under the same page id and applies exactly
//!   what it holds, so a page is never orphaned or rewritten;
//! - the descriptor names a page only after the page is stored, so every
//!   named page exists and holds exactly the segments the map let go.
//!
//! A page is authenticated by the descriptor that names it: the object key
//! carries the project, the stream and the incarnation, the reference
//! carries the page's id, its id range and its segment count, and a loaded
//! page that disagrees with any of them is refused. Nothing a peer or a
//! client sends selects a page.
//!
//! Readers that need archived history get a *lineage view*: the serving
//! descriptor with the archived segments it asks for attached again, so
//! every routine that resolves a segment's route or identity from a
//! descriptor works on archived segments unchanged. A view is never
//! written back: it exists for the request that asked for it.
use super::super::{Registry, StreamDesc};
use crate::segmap::{ArchivePageRef, SegmentDesc};
use crate::tenant::TenantStreamRef;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStoreExt, PutMode, PutOptions, PutPayload};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// The root every archive page lives under, apart from the descriptors
/// the catalog scans.
const LINEAGE_ROOT: &str = "registry/v5/lineage/";

/// What the page cache holds at most, by its own estimate: about sixty
/// full pages. A page is immutable, so a cached one is never stale.
const PAGE_CACHE_BYTES: usize = 1 << 20;

/// One archive page as stored.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct ArchivePage {
    /// The incarnation the page belongs to.
    pub stream_epoch: String,
    pub page_id: u32,
    /// The archived segments, in ascending id order, exactly as the map
    /// held them.
    pub segments: Vec<SegmentDesc>,
}

impl ArchivePage {
    fn bytes(&self) -> usize {
        let ids = |v: &Vec<u32>| v.capacity() * std::mem::size_of::<u32>();
        let lineage: usize = self
            .segments
            .iter()
            .map(|s| ids(&s.predecessors) + ids(&s.successors))
            .sum();
        self.segments.capacity() * std::mem::size_of::<SegmentDesc>() + lineage
    }

    /// Whether the page is the one `named` names for `epoch`.
    fn is(&self, epoch: &str, named: &ArchivePageRef) -> bool {
        let ids = || self.segments.iter().map(|s| s.seg_id);
        self.stream_epoch == epoch
            && self.page_id == named.page_id
            && u32::try_from(self.segments.len()).ok() == Some(named.record_count)
            && ids().min() == Some(named.lo_seg_id)
            && ids().max() == Some(named.hi_seg_id)
            && self.segments.iter().all(|s| !s.is_live())
    }
}

/// Which archived segments a lineage view attaches.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct LineageScope {
    /// Segments below this id are left archived: a reader positioned in a
    /// segment needs nothing older.
    pub from_seg_id: u32,
    /// Segments above this id are left archived when bounded (`Some`).
    pub to_seg_id: Option<u32>,
    /// Only segments whose range holds this key point (a keyed reader's
    /// chain), or every segment.
    pub point: Option<u64>,
}

impl LineageScope {
    /// Every archived segment: a whole-incarnation walk.
    pub(crate) const ALL: Self = Self {
        from_seg_id: 0,
        to_seg_id: None,
        point: None,
    };

    /// The whole chain of the key at `point`.
    pub(crate) const fn key(point: u64) -> Self {
        Self {
            from_seg_id: 0,
            to_seg_id: None,
            point: Some(point),
        }
    }

    /// Archived segments whose id lies in `[from_seg_id, to_seg_id]`.
    pub(crate) const fn range(from_seg_id: u32, to_seg_id: u32) -> Self {
        Self {
            from_seg_id,
            to_seg_id: Some(to_seg_id),
            point: None,
        }
    }

    /// One archived segment by id (`[seg_id, seg_id]`).
    pub(crate) const fn segment(seg_id: u32) -> Self {
        Self::range(seg_id, seg_id)
    }

    fn takes(&self, segment: &SegmentDesc) -> bool {
        segment.seg_id >= self.from_seg_id
            && self.to_seg_id.is_none_or(|to| segment.seg_id <= to)
            && self.point.is_none_or(|point| segment.contains(point))
    }
}

/// The registry's bounded cache of loaded pages, least recently used out
/// first.
pub(in crate::registry) struct PageCache {
    pages: Mutex<Pages>,
    /// This registry's number among the process's registries.
    instance: u64,
}

impl Default for PageCache {
    fn default() -> Self {
        static INSTANCES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self {
            pages: Mutex::default(),
            instance: INSTANCES.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        }
    }
}

/// A cached page's identity: the stream, its incarnation and the page.
#[derive(Clone, PartialEq, Eq, Hash)]
struct PageKey {
    stream: TenantStreamRef,
    epoch: String,
    page_id: u32,
}

impl PageKey {
    fn of(desc: &StreamDesc, page_id: u32) -> Self {
        PageKey {
            stream: desc.sref(),
            epoch: desc.stream_epoch.clone(),
            page_id,
        }
    }
}

#[derive(Default)]
struct Pages {
    by_page: HashMap<PageKey, (Arc<ArchivePage>, u64)>,
    bytes: usize,
    clock: u64,
}

impl PageCache {
    /// A poisoned cache is emptied rather than trusted: its pages are
    /// immutable objects the next reader loads again.
    fn pages(&self) -> std::sync::MutexGuard<'_, Pages> {
        self.pages.lock().unwrap_or_else(|poisoned| {
            let mut pages = poisoned.into_inner();
            *pages = Pages::default();
            pages
        })
    }

    fn get(&self, key: &PageKey) -> Option<Arc<ArchivePage>> {
        let mut pages = self.pages();
        pages.clock += 1;
        let now = pages.clock;
        let (page, used) = pages.by_page.get_mut(key)?;
        *used = now;
        Some(page.clone())
    }

    fn put(&self, key: PageKey, page: &Arc<ArchivePage>) {
        let mut pages = self.pages();
        pages.clock += 1;
        let now = pages.clock;
        if pages.by_page.insert(key, (page.clone(), now)).is_none() {
            pages.bytes += page.bytes();
        }
        while pages.bytes > PAGE_CACHE_BYTES && pages.by_page.len() > 1 {
            let oldest = pages.by_page.iter().min_by_key(|(_, (_, used))| *used);
            let Some(oldest) = oldest.map(|(key, _)| key.clone()) else {
                break;
            };
            if let Some((gone, _)) = pages.by_page.remove(&oldest) {
                pages.bytes -= gone.bytes();
            }
        }
    }

    fn forget(&self, key: &PageKey) {
        let mut pages = self.pages();
        if let Some((gone, _)) = pages.by_page.remove(key) {
            pages.bytes -= gone.bytes();
        }
    }

    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, usize) {
        let pages = self.pages();
        (pages.by_page.len(), pages.bytes)
    }
}

fn page_path(sref: &TenantStreamRef, epoch: &str, page_id: u32) -> ObjPath {
    ObjPath::from(format!(
        "{LINEAGE_ROOT}{}/{}/{}/{page_id:010}.json",
        crate::crypto::hex(sref.project_id().as_bytes()),
        crate::crypto::hex(sref.name().as_str().as_bytes()),
        crate::crypto::hex(epoch.as_bytes()),
    ))
}

fn archive_error(reason: String) -> object_store::Error {
    object_store::Error::Generic {
        store: "registry",
        source: reason.into(),
    }
}

impl StreamDesc {
    /// The id of every segment this descriptor holds: the implicit segment
    /// 0 without a map, else the map's segments (a lineage view's attached
    /// ones included).
    pub(crate) fn segment_ids(&self) -> Vec<u32> {
        self.segments.as_ref().map_or_else(
            || vec![0],
            |map| map.segments.iter().map(|s| s.seg_id).collect(),
        )
    }

    /// The archive pages this incarnation's map names, oldest first.
    pub(crate) fn archive_pages(&self) -> &[ArchivePageRef] {
        self.segments
            .as_ref()
            .map_or(&[], |map| map.archive_pages.as_slice())
    }
}

impl Registry {
    /// The stored page at `path`, or `None` when there is none.
    async fn stored_page(
        &self,
        path: &ObjPath,
    ) -> Result<Option<ArchivePage>, object_store::Error> {
        let got = match self.store.get(path).await {
            Ok(got) => got,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error),
        };
        serde_json::from_slice(&got.bytes().await?)
            .map(Some)
            .map_err(|error| archive_error(format!("undecodable lineage archive page: {error}")))
    }

    /// Archive page `named` of `desc`'s incarnation, from the cache or the
    /// store. A named page always exists (it is written before the
    /// descriptor names it), so its absence, like a page that is not the
    /// one named, is refused as corruption: serving the lineage without it
    /// would silently skip history.
    pub(crate) async fn lineage_page(
        &self,
        desc: &StreamDesc,
        named: &ArchivePageRef,
    ) -> Result<Arc<ArchivePage>, object_store::Error> {
        let path = page_path(&desc.sref(), &desc.stream_epoch, named.page_id);
        let key = PageKey::of(desc, named.page_id);
        if let Some(page) = self.cache.lineage.get(&key) {
            return Ok(page);
        }
        let page = self.stored_page(&path).await?.ok_or_else(|| {
            archive_error(format!(
                "lineage archive page {} of '{}' is missing",
                named.page_id, desc.name
            ))
        })?;
        if !page.is(&desc.stream_epoch, named) {
            return Err(archive_error(format!(
                "lineage archive page {} of '{}' is not the page its descriptor names",
                named.page_id, desc.name
            )));
        }
        let page = Arc::new(page);
        self.cache.lineage.put(key, &page);
        Ok(page)
    }

    /// Cut one archive batch of incarnation `epoch` of `sref`, when one is
    /// due: store the page, then drop its segments from the map and name
    /// it. `Ok(None)` when no batch is due, the incarnation is gone, or a
    /// concurrent writer got there first; the caller's next transition
    /// tries again.
    pub(crate) async fn archive_lineage(
        &self,
        sref: &TenantStreamRef,
        epoch: &str,
    ) -> Result<Option<ArchivePageRef>, object_store::Error> {
        let Some(desc) = self.get(sref).await? else {
            return Ok(None);
        };
        let Some(map) = desc.segments.as_ref() else {
            return Ok(None);
        };
        if desc.stream_epoch != epoch || desc.deleted {
            return Ok(None);
        }
        let Some(segments) = map.archive_batch() else {
            return Ok(None);
        };
        let Ok(page_id) = u32::try_from(map.archive_pages.len()) else {
            return Ok(None);
        };
        let path = page_path(sref, epoch, page_id);
        let cut = ArchivePage {
            stream_epoch: epoch.to_string(),
            page_id,
            segments,
        };
        let body = serde_json::to_vec(&cut)
            .map_err(|error| archive_error(format!("lineage archive page encoding: {error}")))?;
        let create = PutOptions::from(PutMode::Create);
        let page = match self
            .store
            .put_opts(&path, PutPayload::from(body), create)
            .await
        {
            Ok(_) => cut,
            // A batch that stored its page and never named it: the page is
            // immutable, so this batch is that one.
            Err(object_store::Error::AlreadyExists { .. }) => {
                let stored = self.stored_page(&path).await?;
                stored
                    .filter(|page| page.stream_epoch == epoch && page.page_id == page_id)
                    .ok_or_else(|| {
                        archive_error(format!(
                            "lineage archive page {page_id} of '{}' belongs to another page",
                            desc.name
                        ))
                    })?
            }
            Err(error) => return Err(error),
        };
        let named = self
            .mutate_incarnation(sref, epoch, |current| {
                use super::super::Mutation;
                if current.deleted {
                    return Mutation::Decline(None);
                }
                let mut next = current.to_persisted();
                let evicted = next
                    .segments
                    .as_mut()
                    .map(|map| map.evict(page_id, &page.segments));
                match evicted {
                    Some(Ok(named)) => Mutation::Write(next, Some(named)),
                    Some(Err(refusal)) => {
                        tracing::info!(
                            stream = %current.name,
                            page_id,
                            ?refusal,
                            "lineage archive page not applied"
                        );
                        Mutation::Decline(None)
                    }
                    None => Mutation::Decline(None),
                }
            })
            .await
            .map_err(|error| archive_error(format!("lineage archive publication: {error}")))?;
        Ok(match named {
            super::super::MutationResult::Applied(named) => named,
            _ => None,
        })
    }

    /// `desc` with the archived segments `scope` takes attached again (the
    /// module's lineage view). A descriptor without an archive, or one the
    /// scope takes nothing from, is returned as it came.
    pub(crate) async fn lineage_view(
        &self,
        desc: StreamDesc,
        scope: LineageScope,
    ) -> Result<StreamDesc, object_store::Error> {
        if scope.to_seg_id == Some(scope.from_seg_id)
            && desc
                .segments
                .as_ref()
                .is_none_or(|map| map.get(scope.from_seg_id).is_some())
        {
            return Ok(desc);
        }
        let mut attached: Vec<SegmentDesc> = Vec::new();
        for named in desc.archive_pages() {
            if named.hi_seg_id < scope.from_seg_id
                || scope.to_seg_id.is_some_and(|to| named.lo_seg_id > to)
            {
                continue;
            }
            let page = self.lineage_page(&desc, named).await?;
            attached.extend(page.segments.iter().filter(|s| scope.takes(s)).cloned());
        }
        if attached.is_empty() {
            return Ok(desc);
        }
        let StreamDesc {
            mut persisted,
            epoch,
            identity,
        } = desc;
        if let Some(map) = persisted.segments.as_mut() {
            attached.retain(|segment| map.get(segment.seg_id).is_none());
            map.segments.append(&mut attached);
        }
        Ok(StreamDesc {
            persisted,
            epoch,
            identity,
        })
    }

    /// This registry's number among the process's registries: what scopes a
    /// process-wide memo of facts about its incarnations, so two registries
    /// in one process (two instances in a test) never share one.
    pub(crate) fn instance(&self) -> u64 {
        self.cache.lineage.instance
    }

    /// The serving descriptor of `sref` as its whole lineage view: every
    /// segment the incarnation ever had. For a caller that is handed a
    /// segment by someone else (a peer's target) and so cannot know ahead
    /// whether the map still holds it.
    pub(crate) async fn get_whole(
        &self,
        sref: &TenantStreamRef,
    ) -> Result<Option<StreamDesc>, object_store::Error> {
        match self.get(sref).await? {
            Some(desc) => self.lineage_view(desc, LineageScope::ALL).await.map(Some),
            None => Ok(None),
        }
    }

    /// Remove every archive page `dead` names, once nothing can need the
    /// incarnation's lineage again (its closure debt is settled). Deleting
    /// an absent page succeeds, so a repeated settle is idempotent.
    pub(crate) async fn delete_lineage(
        &self,
        dead: &StreamDesc,
    ) -> Result<(), object_store::Error> {
        for named in dead.archive_pages() {
            let path = page_path(&dead.sref(), &dead.stream_epoch, named.page_id);
            self.cache.lineage.forget(&PageKey::of(dead, named.page_id));
            match self.store.delete(&path).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// The archive pages cached and their estimated bytes.
    #[cfg(test)]
    pub(crate) fn lineage_pages_held(&self) -> (usize, usize) {
        self.cache.lineage.held()
    }
}

/// Lineage archive fixtures: batches against an in-memory store.
#[cfg(test)]
mod tests {
    use super::{ArchivePage, LineageScope, PAGE_CACHE_BYTES, PageCache, PageKey, page_path};
    use crate::registry::{Registry, StreamDesc};
    use crate::segmap::{ArchivePageRef, KEYSPACE_END, SegmentDesc, SegmentMap};
    use crate::tenant::TenantStreamRef;
    use object_store::path::Path as ObjPath;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
    use std::sync::Arc;

    const EPOCH: &str = "00112233445566778899aabbccddeeff";

    /// `cycles` rounds of "split the live segment, merge its children back".
    fn churned(cycles: i64) -> SegmentMap {
        let mut map = SegmentMap::initial("", 1);
        let mut live = 0;
        for round in 0..cycles {
            let (a, b) = map
                .split(live, KEYSPACE_END / 2, 3, [1; 16], [2; 16], round + 2)
                .unwrap();
            live = map.merge(a, b, 5, 0, [1; 16], round + 2).unwrap();
        }
        map
    }

    async fn rig(name: &str, cycles: i64) -> (Arc<dyn ObjectStore>, Registry, TenantStreamRef) {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let registry = Registry::new(
            store.clone(),
            &crate::tenant::CellId::new("test-cell").unwrap(),
        );
        let mut desc = crate::registry::tests::desc(name, EPOCH, false);
        desc.segments = Some(churned(cycles));
        let (created, desc) = registry.create(desc).await.unwrap();
        assert!(created);
        (store, registry, desc.sref())
    }

    async fn stored(registry: &Registry, sref: &TenantStreamRef) -> StreamDesc {
        registry.invalidate(sref);
        registry.get(sref).await.unwrap().unwrap()
    }

    fn ids(desc: &StreamDesc) -> Vec<u32> {
        let mut ids = desc.segment_ids();
        ids.sort_unstable();
        ids
    }

    /// The ids of `desc` as a view over `scope` holds them.
    async fn viewed(registry: &Registry, desc: &StreamDesc, scope: LineageScope) -> Vec<u32> {
        ids(&registry.lineage_view(desc.clone(), scope).await.unwrap())
    }

    /// Why `registry` refuses page `named` of `desc`.
    async fn refused(registry: Registry, desc: &StreamDesc, named: &ArchivePageRef) -> String {
        let error = registry.lineage_page(desc, named).await.unwrap_err();
        error.to_string()
    }

    async fn put_page(store: &Arc<dyn ObjectStore>, path: &ObjPath, page: &ArchivePage) {
        let body = PutPayload::from(serde_json::to_vec(page).unwrap());
        store.put(path, body).await.unwrap();
    }

    /// A due batch leaves the descriptor as one stored page the descriptor
    /// names; below a batch nothing is written.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_due_batch_is_stored_and_named_by_the_descriptor() {
        let (_, registry, sref) = rig("short", 21).await;
        assert_eq!(registry.archive_lineage(&sref, EPOCH).await.unwrap(), None);
        assert_eq!(stored(&registry, &sref).await.archive_pages(), []);

        let (_, registry, sref) = rig("due", 22).await;
        let before = stored(&registry, &sref).await;
        let named = registry
            .archive_lineage(&sref, EPOCH)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((named.page_id, named.record_count), (0, 64));
        let after = stored(&registry, &sref).await;
        assert_eq!(after.archive_pages(), std::slice::from_ref(&named));
        assert_eq!(ids(&after), [64, 65, 66]);
        let page = registry.lineage_page(&after, &named).await.unwrap();
        assert_eq!(page.stream_epoch, EPOCH);
        assert_eq!(
            page.segments.iter().map(|s| s.seg_id).collect::<Vec<_>>(),
            (0..64).collect::<Vec<_>>()
        );
        // Nothing more is due, and another incarnation's batch is never cut.
        assert_eq!(registry.archive_lineage(&sref, EPOCH).await.unwrap(), None);
        let other = "ffeeddccbbaa99887766554433221100";
        assert_eq!(registry.archive_lineage(&sref, other).await.unwrap(), None);
        // The whole view is the map as it was before the batch left.
        let whole = registry
            .lineage_view(after, LineageScope::ALL)
            .await
            .unwrap();
        assert_eq!(ids(&whole), ids(&before));
        for seg_id in ids(&before) {
            assert_eq!(
                whole.dynamic_segment_identity(seg_id),
                before.dynamic_segment_identity(seg_id),
                "segment {seg_id} keeps its identity in the archive"
            );
            assert_eq!(
                whole.segment_route_by_id(seg_id),
                before.segment_route_by_id(seg_id)
            );
        }
    }

    /// A batch that stored its page and crashed before naming it is finished
    /// by the next batch from the stored page, even though more segments are
    /// archivable by then.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_stored_page_the_descriptor_never_named_is_adopted() {
        let (store, registry, sref) = rig("orphan", 22).await;
        let before = stored(&registry, &sref).await;
        let cut = ArchivePage {
            stream_epoch: EPOCH.into(),
            page_id: 0,
            segments: before.segments.as_ref().unwrap().archive_batch().unwrap(),
        };
        let path = page_path(&sref, EPOCH, 0);
        store
            .put(&path, PutPayload::from(serde_json::to_vec(&cut).unwrap()))
            .await
            .unwrap();
        // The map moves on: three more segments become archivable.
        registry
            .cas_update(&sref, |d| {
                d.segments = Some(churned(23));
                true
            })
            .await
            .unwrap();
        let named = registry
            .archive_lineage(&sref, EPOCH)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(named.record_count, 64, "the stored page, not a new cut");
        let after = stored(&registry, &sref).await;
        assert_eq!(ids(&after), [64, 65, 66, 67, 68, 69]);
        assert_eq!(*registry.lineage_page(&after, &named).await.unwrap(), cut);
    }

    /// A view attaches only what its scope takes.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_view_attaches_the_archived_segments_its_scope_takes() {
        let (_, registry, sref) = rig("scoped", 22).await;
        registry
            .archive_lineage(&sref, EPOCH)
            .await
            .unwrap()
            .unwrap();
        let desc = stored(&registry, &sref).await;
        let view = |scope| viewed(&registry, &desc, scope);
        let from_60 = LineageScope {
            from_seg_id: 60,
            to_seg_id: None,
            point: None,
        };
        assert_eq!(view(from_60).await, [60, 61, 62, 63, 64, 65, 66]);
        // A key in the low half: every round's parent and low child.
        let low = LineageScope::key(1);
        let chain = view(low).await;
        // The root, each round's low child and merge child, and the resident
        // high child 65 the map holds whatever the scope.
        assert_eq!(chain.len(), 1 + 22 * 2 + 1);
        assert!(chain.contains(&0) && chain.contains(&1) && !chain.contains(&2));
        let beyond = LineageScope {
            from_seg_id: 64,
            to_seg_id: None,
            point: None,
        };
        assert_eq!(view(beyond).await, [64, 65, 66], "nothing archived from 64");
    }

    /// A named page that is missing, or is not the page the descriptor names,
    /// is refused: the lineage is never served without it.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_missing_or_foreign_page_is_refused() {
        let (store, registry, sref) = rig("tamper", 22).await;
        let named = registry
            .archive_lineage(&sref, EPOCH)
            .await
            .unwrap()
            .unwrap();
        let desc = stored(&registry, &sref).await;
        let path = page_path(&sref, EPOCH, 0);
        let fresh = || {
            Registry::new(
                store.clone(),
                &crate::tenant::CellId::new("test-cell").unwrap(),
            )
        };
        let refusal = |registry: Registry| refused(registry, &desc, &named);
        let good = registry.lineage_page(&desc, &named).await.unwrap();
        let mut short = ArchivePage {
            stream_epoch: EPOCH.into(),
            page_id: 0,
            segments: good.segments.clone(),
        };
        short.segments.pop();
        put_page(&store, &path, &short).await;
        assert!(
            refusal(fresh())
                .await
                .contains("is not the page its descriptor names")
        );
        let foreign = ArchivePage {
            stream_epoch: "ffeeddccbbaa99887766554433221100".into(),
            page_id: 0,
            segments: good.segments.clone(),
        };
        put_page(&store, &path, &foreign).await;
        assert!(
            refusal(fresh())
                .await
                .contains("is not the page its descriptor names")
        );
        store.delete(&path).await.unwrap();
        assert!(refusal(fresh()).await.contains("is missing"));
        let view = fresh().lineage_view(desc.clone(), LineageScope::ALL).await;
        assert!(view.is_err(), "no view without the page");
    }

    /// Deleting an incarnation's lineage removes every page it names and is
    /// idempotent.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_settled_incarnations_pages_are_deleted() {
        let (store, registry, sref) = rig("gone", 22).await;
        registry
            .archive_lineage(&sref, EPOCH)
            .await
            .unwrap()
            .unwrap();
        let desc = stored(&registry, &sref).await;
        let path = page_path(&sref, EPOCH, 0);
        assert!(store.head(&path).await.is_ok());
        assert_eq!(registry.lineage_pages_held().0, 0);
        registry
            .lineage_view(desc.clone(), LineageScope::ALL)
            .await
            .unwrap();
        assert_eq!(registry.lineage_pages_held().0, 1);
        for _ in 0..2 {
            registry.delete_lineage(&desc).await.unwrap();
            assert!(matches!(
                store.head(&path).await,
                Err(object_store::Error::NotFound { .. })
            ));
            assert_eq!(registry.lineage_pages_held(), (0, 0));
        }
    }

    /// The page cache holds its byte bound, least recently used out first.
    #[test]
    fn the_page_cache_is_bounded() {
        let cache = PageCache::default();
        let page = Arc::new(ArchivePage {
            stream_epoch: EPOCH.into(),
            page_id: 0,
            segments: churned(40).segments,
        });
        let key = |n: usize| PageKey {
            stream: crate::registry::tests::desc("cached", EPOCH, false).sref(),
            epoch: EPOCH.into(),
            page_id: u32::try_from(n).unwrap(),
        };
        let each = page.bytes();
        let fit = PAGE_CACHE_BYTES / each;
        for n in 0..fit + 5 {
            cache.put(key(n), &page);
            // Keep the first page the most recently used.
            assert!(cache.get(&key(0)).is_some());
        }
        let (held, bytes) = cache.held();
        assert_eq!(held, fit);
        assert_eq!(bytes, fit * each);
        assert!(bytes <= PAGE_CACHE_BYTES);
        assert!(cache.get(&key(1)).is_none(), "the least recently used left");
        assert!(cache.get(&key(fit + 4)).is_some());
        cache.forget(&key(0));
        assert_eq!(cache.held(), (fit - 1, (fit - 1) * each));
    }

    #[test]
    fn archive_page_bytes_and_cache_boundaries_and_instance_ids() {
        let mut s1 = churned(2).segments.remove(0);
        s1.predecessors = Vec::with_capacity(3);
        s1.successors = Vec::with_capacity(5);
        let mut s2 = churned(2).segments.remove(0);
        s2.predecessors = Vec::with_capacity(2);
        s2.successors = Vec::with_capacity(4);
        let segs = vec![s1, s2];
        let expected = segs.capacity() * std::mem::size_of::<SegmentDesc>()
            + (3 + 5 + 2 + 4) * std::mem::size_of::<u32>();
        let page = ArchivePage {
            stream_epoch: EPOCH.into(),
            page_id: 0,
            segments: segs,
        };
        assert_eq!(page.bytes(), expected);

        // Verify PageCache clock strictly advances on both put and get, and
        // retains a single oversized page (len == 1) as well as exact-fit pages.
        let cache = PageCache::default();
        let k = |n: u32| PageKey {
            stream: crate::registry::tests::desc("clock", EPOCH, false).sref(),
            epoch: EPOCH.into(),
            page_id: n,
        };
        let p = Arc::new(page);
        cache.put(k(0), &p);
        assert_eq!(cache.pages().clock, 1);
        assert!(cache.get(&k(0)).is_some());
        assert_eq!(cache.pages().clock, 2);
        let huge = Arc::new(ArchivePage {
            stream_epoch: EPOCH.into(),
            page_id: 99,
            segments: Vec::with_capacity(PAGE_CACHE_BYTES / std::mem::size_of::<SegmentDesc>() + 2),
        });
        assert!(huge.bytes() > PAGE_CACHE_BYTES);
        let single = PageCache::default();
        single.put(k(99), &huge);
        assert_eq!(single.held().0, 1, "single oversized page is kept");

        let exact_cap = PAGE_CACHE_BYTES / std::mem::size_of::<SegmentDesc>();
        let exact = Arc::new(ArchivePage {
            stream_epoch: EPOCH.into(),
            page_id: 1,
            segments: Vec::with_capacity(exact_cap),
        });
        let rem = PAGE_CACHE_BYTES - exact.bytes();
        let mut filler_seg = churned(1).segments.remove(0);
        filler_seg.predecessors = Vec::with_capacity(0);
        filler_seg.successors = Vec::with_capacity(rem / 4);
        let mut filler_segs = Vec::with_capacity(0);
        if rem >= std::mem::size_of::<SegmentDesc>() {
            filler_segs = Vec::with_capacity(1);
            filler_seg.successors =
                Vec::with_capacity((rem - std::mem::size_of::<SegmentDesc>()) / 4);
            filler_segs.push(filler_seg);
        }
        let filler = Arc::new(ArchivePage {
            stream_epoch: EPOCH.into(),
            page_id: 2,
            segments: filler_segs,
        });
        if exact.bytes() + filler.bytes() == PAGE_CACHE_BYTES {
            let exact_cache = PageCache::default();
            exact_cache.put(k(1), &exact);
            exact_cache.put(k(2), &filler);
            assert_eq!(exact_cache.held().0, 2, "exact budget keeps both pages");
        }

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("cell-inst").unwrap();
        let r1 = Registry::new(store.clone(), &cell);
        let r2 = Registry::new(store.clone(), &cell);
        let r3 = Registry::new(store, &cell);
        assert!(r1.instance() != r2.instance() && r2.instance() != r3.instance());
        assert!(r1.instance() > 0 && r3.instance() > 1);
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn archive_lineage_guards_epoch_deleted_and_existing_page_id() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("cell-guard").unwrap();
        let registry = Registry::new(store.clone(), &cell);
        let mut d = crate::registry::tests::desc("guard-arch", EPOCH, false);
        d.segments = Some(churned(22));
        let sref = d.project_id.stream_ref(&d.name);
        registry.create(d.clone()).await.unwrap();
        // Wrong epoch returns Ok(None).
        assert_eq!(
            registry
                .archive_lineage(&sref, "ffffffffffffffffffffffffffffffff")
                .await
                .unwrap(),
            None
        );
        // Existing object at page 0 with same epoch but mismatched page_id fails.
        let path = page_path(&sref, EPOCH, 0);
        let bad = ArchivePage {
            stream_epoch: EPOCH.into(),
            page_id: 7,
            segments: Vec::new(),
        };
        store
            .put(&path, PutPayload::from(serde_json::to_vec(&bad).unwrap()))
            .await
            .unwrap();
        assert!(registry.archive_lineage(&sref, EPOCH).await.is_err());

        // Deleted stream with matching epoch returns Ok(None).
        let mut del = crate::registry::tests::desc("guard-del", EPOCH, true);
        del.segments = Some(churned(22));
        let del_ref = del.project_id.stream_ref(&del.name);
        registry.create(del).await.unwrap();
        assert_eq!(
            registry.archive_lineage(&del_ref, EPOCH).await.unwrap(),
            None
        );
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn lineage_view_respects_range_bounds_and_single_segment_fast_path() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("cell-scope").unwrap();
        let reg = Registry::new(store.clone(), &cell);
        let mut d = crate::registry::tests::desc("scope-arch", EPOCH, false);
        d.segments = Some(churned(70));
        let sref = d.project_id.stream_ref(&d.name);
        reg.create(d).await.unwrap();
        let p0 = reg.archive_lineage(&sref, EPOCH).await.unwrap().unwrap();
        let p1 = reg.archive_lineage(&sref, EPOCH).await.unwrap().unwrap();
        assert!(p0.hi_seg_id < p1.lo_seg_id);
        let desc = reg.get(&sref).await.unwrap().unwrap();

        // Scope::takes upper bound (<= vs >).
        let live_seg = desc.segments.as_ref().unwrap().live().next().unwrap();
        assert!(LineageScope::range(0, live_seg.seg_id).takes(live_seg));
        assert!(!LineageScope::range(0, live_seg.seg_id - 1).takes(live_seg));

        // 1. Querying seg 0 loads ONLY page 0 (skips page 1 where lo_seg_id > 0).
        let r_p0 = Registry::new(store.clone(), &cell);
        let v0 = r_p0
            .lineage_view(desc.clone(), LineageScope::segment(p0.lo_seg_id))
            .await
            .unwrap();
        assert_eq!(r_p0.lineage_pages_held().0, 1, "must skip later page");
        assert!(v0.segments.as_ref().unwrap().get(p0.lo_seg_id).is_some());
        assert!(v0.segments.as_ref().unwrap().get(p1.lo_seg_id).is_none());

        // 2. Querying exact p1.lo_seg_id loads ONLY page 1 (kills > -> >= and && -> ||).
        let r_p1 = Registry::new(store.clone(), &cell);
        let v1 = r_p1
            .lineage_view(desc.clone(), LineageScope::segment(p1.lo_seg_id))
            .await
            .unwrap();
        assert_eq!(
            r_p1.lineage_pages_held().0,
            1,
            "must load exact lo_seg_id page"
        );
        assert!(v1.segments.as_ref().unwrap().get(p1.lo_seg_id).is_some());

        // 3. Asymmetric range where from_seg_id is already attached (resident in v0)
        // and to_seg_id is archived in page 1: must NOT take the single-segment
        // resident fast path (kills == -> !=).
        let r_asym = Registry::new(store, &cell);
        let va = r_asym
            .lineage_view(v0, LineageScope::range(p0.lo_seg_id, p1.lo_seg_id))
            .await
            .unwrap();
        assert!(
            va.segments.as_ref().unwrap().get(p1.lo_seg_id).is_some(),
            "range starting at a resident segment must still load archived upper segment"
        );
    }
}
