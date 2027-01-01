//! Conditional revalidation for descriptor-cache reads and topology-change
//! cache expiry (Jepsen Incident 1).
#[cfg(test)]
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(test)]
use super::Fetched;
use super::{DescriptorCache, Registry, SlotEntry, StreamDesc, desc_path, within};

impl SlotEntry {
    pub(super) fn fresh(&self, now: Instant, ttl: Duration) -> bool {
        self.at.is_some_and(|at| within(at, now, ttl))
    }
}

/// Which fresh hot-cache entries `DescriptorCache::lookup` may serve without
/// contacting object storage.
#[derive(Clone, Copy)]
pub(super) enum LookupPolicy {
    /// Serve any fresh entry (present or absent).
    Cached,
    /// Serve fresh absent entries (`desc: None`), but conditionally revalidate
    /// cached present descriptors (`If-None-Match`). Sound for creates/recreates
    /// because `Registry::create` uses `If-None-Match: *` (edge #253).
    RevalidatePresent,
    /// Revalidate every entry (present via `If-None-Match`, absent via GET).
    /// Required for `DELETE`, which issues no store write when `existing` is `None`.
    RevalidateAll,
}

impl LookupPolicy {
    pub(super) fn accepts(self, entry: &SlotEntry) -> bool {
        match self {
            Self::Cached => true,
            Self::RevalidatePresent => entry.desc.is_none(),
            Self::RevalidateAll => false,
        }
    }
}

impl DescriptorCache {
    #[cfg(test)]
    pub(super) async fn fill_arc<E>(
        &self,
        sref: &crate::tenant::TenantStreamRef,
        fetch: impl AsyncFnOnce(Option<String>) -> Result<Option<Fetched>, E>,
    ) -> Result<Option<Arc<StreamDesc>>, E> {
        self.fill_arc_with(sref, LookupPolicy::Cached, fetch).await
    }

    /// Age every currently cached entry past the TTL while preserving its ETag,
    /// and advance each slot's generation so any pre-transition fetch in flight
    /// cannot settle a stale descriptor as `Fresh` after the transition.
    pub(super) fn expire_entries(&self) {
        self.expire_matching(|_, _| true);
    }

    /// Age every cached entry matching `predicate` past the TTL while keeping
    /// its ETag, and bump each matched slot's generation + clear `in_flight`
    /// so no pre-transition fetch can settle `Fresh`.
    pub(super) fn expire_matching(
        &self,
        predicate: impl Fn(&crate::tenant::TenantStreamRef, Option<&SlotEntry>) -> bool,
    ) {
        let mut slots = self.slots();
        let mut next_gen = slots.last_generation;
        let mut old_gens = Vec::new();
        for (sref, slot) in slots.by_ref.iter_mut() {
            if !predicate(sref, slot.entry.as_ref()) {
                continue;
            }
            if let Some(entry) = slot.entry.as_mut() {
                entry.at = None;
            }
            old_gens.push(slot.generation);
            next_gen = next_gen.wrapping_add(1);
            slot.generation = next_gen;
        }
        slots.last_generation = next_gen;
        for old in old_gens {
            slots.in_flight.remove(&old);
        }
    }
}

impl Registry {
    async fn get_with_policy(
        &self,
        sref: &crate::tenant::TenantStreamRef,
        policy: LookupPolicy,
    ) -> Result<Option<StreamDesc>, object_store::Error> {
        #[cfg(test)]
        if self.take_fail_next_get(sref) {
            return Err(object_store::Error::Generic {
                store: "registry",
                source: "injected registry get failure".into(),
            });
        }
        self.cache
            .fill_arc_with(sref, policy, async |if_none_match| {
                let path = desc_path(&self.cell, sref);
                self.fetch_descriptor(&path, sref, if_none_match).await
            })
            .await
            .map(|o| o.map(|d| (*d).clone()))
    }

    /// Look up `sref`'s descriptor, forcing a conditional store revalidation
    /// (`If-None-Match`) when a present descriptor is cached so creates and
    /// recreates never trust a stale cached incarnation (Jepsen Incident 1).
    pub(crate) async fn get_revalidated(
        &self,
        sref: &crate::tenant::TenantStreamRef,
    ) -> Result<Option<StreamDesc>, object_store::Error> {
        self.get_with_policy(sref, LookupPolicy::RevalidatePresent)
            .await
    }

    /// Look up `sref`'s descriptor, revalidating both cached present
    /// descriptors (`If-None-Match`) and cached absences (`desc: None`) so
    /// `DELETE` never answers false `404` from a stale negative cache entry.
    pub(crate) async fn get_revalidated_all(
        &self,
        sref: &crate::tenant::TenantStreamRef,
    ) -> Result<Option<StreamDesc>, object_store::Error> {
        self.get_with_policy(sref, LookupPolicy::RevalidateAll)
            .await
    }

    /// Age every cached descriptor entry past the TTL while keeping its ETag,
    /// so subsequent reads revalidate with `If-None-Match` (`304` if unchanged).
    pub(crate) fn expire_entries(&self) {
        self.cache.expire_entries();
    }

    /// Age every cached descriptor slot whose root route or any explicit split
    /// segment falls within shard `prefix` (edge change #331), leaving slots on
    /// unrelated shards `Fresh`.
    pub(crate) fn expire_shard_prefix(&self, prefix: &str) {
        let Some(range) = crate::keyspace::range::Range::parse(prefix) else {
            self.cache.expire_entries();
            return;
        };
        self.cache
            .expire_matching(|sref, entry| slot_touches_range(sref, entry, &range));
    }

    /// Non-mutating peek of any cached present descriptor for `sref` without
    /// touching S3 or claiming a cache slot (edge change #331).
    pub(crate) fn peek_cached_desc(
        &self,
        sref: &crate::tenant::TenantStreamRef,
    ) -> Option<StreamDesc> {
        let slots = self.cache.slots();
        let entry = slots.by_ref.get(sref).and_then(|s| s.entry.as_ref())?;
        entry.desc.as_deref().cloned()
    }

    /// Whether `view` has the same persisted segment map as `stored`, ignoring
    /// trailing archived segments attached in-memory by `Registry::lineage_view`
    /// (edge change #331).
    pub(crate) fn same_persisted_segments(
        stored: Option<&crate::segmap::SegmentMap>,
        view: Option<&crate::segmap::SegmentMap>,
    ) -> bool {
        match (stored, view) {
            (None, None) => true,
            (Some(s), Some(v)) => {
                (
                    s.version,
                    s.next_seg_id,
                    &s.pending,
                    &s.archive_pages,
                    Some(s.segments.as_slice()),
                ) == (
                    v.version,
                    v.next_seg_id,
                    &v.pending,
                    &v.archive_pages,
                    v.segments.get(..s.segments.len()),
                )
            }
            _ => false,
        }
    }

    /// O(1) in-memory freshness check after `resolve_routed` (edge change #331):
    /// returns `true` iff `desc`'s slot is still `Fresh` in `DescriptorCache`
    /// and matches `desc` on all lifecycle/routing fields (ignoring trailing
    /// `lineage_view`-attached archived segments).
    pub(crate) fn is_fresh_match(&self, desc: &StreamDesc) -> bool {
        let slots = self.cache.slots();
        let Some(entry) = slots
            .by_ref
            .get(&desc.sref())
            .and_then(|s| s.entry.as_ref())
        else {
            return false;
        };
        if !entry.fresh(Instant::now(), slots.ttl) {
            return false;
        }
        entry.desc.as_deref().is_some_and(|cached| {
            cached.stream_epoch == desc.stream_epoch
                && cached.deleted == desc.deleted
                && cached.soft_deleted == desc.soft_deleted
                && cached.sealed == desc.sealed
                && cached.sealing == desc.sealing
                && Self::same_persisted_segments(cached.segments.as_ref(), desc.segments.as_ref())
        })
    }
}

fn slot_touches_range(
    sref: &crate::tenant::TenantStreamRef,
    entry: Option<&SlotEntry>,
    range: &crate::keyspace::range::Range,
) -> bool {
    let root =
        crate::keyspace::EntityHash::from_stored(crate::crypto::RouteHash::for_stream(sref).0);
    if range.contains(root) {
        return true;
    }
    let Some(desc) = entry.and_then(|e| e.desc.as_deref()) else {
        return false;
    };
    let Some(map) = desc.segments.as_ref() else {
        return false;
    };
    map.segments.iter().any(|seg| {
        range.contains(crate::keyspace::EntityHash::from_stored(
            desc.segment_route(seg),
        ))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use object_store::ObjectStore;
    use object_store::path::Path as ObjPath;

    use crate::registry::Registry;
    use crate::registry::tests::{desc, ts};

    const EPOCH: &str = "00000000000000000000000000000001";

    #[derive(Debug)]
    struct CountingGetStore {
        inner: Arc<dyn ObjectStore>,
        gets: AtomicUsize,
        conditional_gets: AtomicUsize,
        not_modified: AtomicUsize,
    }

    impl CountingGetStore {
        fn new(inner: Arc<dyn ObjectStore>) -> Arc<Self> {
            Arc::new(Self {
                inner,
                gets: AtomicUsize::new(0),
                conditional_gets: AtomicUsize::new(0),
                not_modified: AtomicUsize::new(0),
            })
        }

        fn counts(&self) -> (usize, usize, usize) {
            (
                self.gets.load(Ordering::Relaxed),
                self.conditional_gets.load(Ordering::Relaxed),
                self.not_modified.load(Ordering::Relaxed),
            )
        }
    }

    impl std::fmt::Display for CountingGetStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("CountingGetStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingGetStore {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.gets.fetch_add(1, Ordering::Relaxed);
            if options.if_none_match.is_some() {
                self.conditional_gets.fetch_add(1, Ordering::Relaxed);
            }
            let res = self.inner.get_opts(location, options).await;
            if matches!(res, Err(object_store::Error::NotModified { .. })) {
                self.not_modified.fetch_add(1, Ordering::Relaxed);
            }
            res
        }

        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn get_revalidated_checks_present_entries_conditionally_and_trusts_fresh_absence() {
        let backing: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let store_a = CountingGetStore::new(backing.clone());
        let store_b = CountingGetStore::new(backing);
        let cell = crate::tenant::CellId::new("reval-cell").unwrap();
        let reg_a = Registry::new(store_a.clone(), &cell);
        let reg_b = Registry::new(store_b, &cell);

        let missing = ts("absent-stream");
        assert!(reg_a.get(&missing).await.unwrap().is_none());
        assert_eq!(store_a.counts(), (1, 0, 0));
        // Fresh negative cache is trusted by `get_revalidated` (creates use
        // `If-None-Match: *`), whereas `get_revalidated_all` re-checks the
        // store so `DELETE` sees a remotely created stream immediately.
        let (created_remote, _) = reg_b
            .create(desc("absent-stream", EPOCH, false))
            .await
            .unwrap();
        assert!(created_remote);
        assert!(reg_a.get_revalidated(&missing).await.unwrap().is_none());
        assert_eq!(store_a.counts(), (1, 0, 0));
        let found = reg_a.get_revalidated_all(&missing).await.unwrap().unwrap();
        assert!(!found.deleted);
        assert_eq!(store_a.counts(), (2, 0, 0));

        let present = ts("live-stream");
        let (created, d) = reg_a
            .create(desc("live-stream", EPOCH, false))
            .await
            .unwrap();
        assert!(created);
        assert!(!d.deleted);

        // Unchanged remote object: get_revalidated sends If-None-Match and
        // accepts 304 NotModified without a body read.
        let again = reg_a.get_revalidated(&present).await.unwrap().unwrap();
        assert!(!again.deleted);
        assert_eq!(store_a.counts(), (3, 1, 1));

        // Remote instance tombstones the descriptor directly in the store.
        let updated = reg_b
            .cas_update(&present, |cur| {
                cur.deleted = true;
                true
            })
            .await
            .unwrap();
        assert!(updated);

        // Plain get still sees the fresh cached live descriptor, while
        // get_revalidated sees the remote tombstone via conditional GET.
        assert!(!reg_a.get(&present).await.unwrap().unwrap().deleted);
        let refreshed = reg_a.get_revalidated(&present).await.unwrap().unwrap();
        assert!(refreshed.deleted);
        assert_eq!(store_a.counts(), (4, 2, 1));
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn expire_entries_ages_all_cached_slots_while_preserving_etag_for_304() {
        let backing: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let store = CountingGetStore::new(backing);
        let cell = crate::tenant::CellId::new("exp-cell").unwrap();
        let reg = Registry::new(store.clone(), &cell);

        let present = ts("exp-present");
        let absent = ts("exp-absent");
        let (created, _) = reg.create(desc("exp-present", EPOCH, false)).await.unwrap();
        assert!(created);
        assert!(reg.get(&absent).await.unwrap().is_none());
        assert_eq!(reg.held_descriptor(&present).map(|(_, f)| f), Some(true));
        assert_eq!(reg.held_descriptor(&absent).map(|(_, f)| f), Some(true));

        reg.expire_entries();
        assert_eq!(reg.held_descriptor(&present).map(|(_, f)| f), Some(false));
        assert_eq!(reg.held_descriptor(&absent).map(|(_, f)| f), Some(false));

        // Next read of the present stream revalidates with its preserved ETag
        // (304) and restores freshness.
        let before = store.counts();
        let got = reg.get(&present).await.unwrap().unwrap();
        assert!(!got.deleted);
        assert_eq!(
            store.counts(),
            (before.0 + 1, before.1 + 1, before.2 + 1),
            "expired present slot must send If-None-Match and renew on 304"
        );
        assert_eq!(reg.held_descriptor(&present).map(|(_, f)| f), Some(true));
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn in_flight_fetch_before_expire_entries_cannot_settle_fresh() {
        let cache = super::DescriptorCache::new(std::time::Duration::from_secs(30));
        let sref = ts("race-expire");
        let started = tokio::sync::Notify::new();
        let release = tokio::sync::Notify::new();
        let fetched = super::Fetched {
            desc: Some(super::StreamDesc::try_from(desc("race-expire", EPOCH, false)).unwrap()),
            etag: Some("e1".into()),
        };
        let fetch = cache.fill_arc(&sref, async |_| {
            started.notify_one();
            release.notified().await;
            Ok::<_, ()>(Some(fetched))
        });
        let expire = async {
            started.notified().await;
            // View change expires entries while the pre-transition fetch is in flight.
            cache.expire_entries();
            release.notify_one();
        };
        let (res, ()) = futures_util::future::join(fetch, expire).await;
        let returned = res.unwrap().unwrap();
        assert!(!returned.sealed);
        // The pre-transition fetch must NOT have settled as Fresh in the cache.
        assert!(
            cache.peek(&sref).is_none_or(|(_, fresh)| !fresh),
            "in-flight fetch started before expire_entries must not settle as Fresh"
        );
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn expire_shard_prefix_and_is_fresh_match_scope_by_prefix_and_fields() {
        let raw_store = Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("cell-test").unwrap();
        let reg = crate::registry::Registry::new(raw_store, &cell);
        let proj = crate::tenant::ProjectId::new("proj-test").unwrap();
        let r0 = crate::keyspace::range::Range::parse("0").unwrap();
        let r1 = crate::keyspace::range::Range::parse("1").unwrap();
        let s0 = (0..64)
            .map(|i| proj.stream_ref(&format!("p0-{i}")))
            .find(|s| {
                r0.contains(crate::keyspace::EntityHash::from_stored(
                    crate::crypto::RouteHash::for_stream(s).0,
                ))
            })
            .unwrap();
        let s1 = (0..64)
            .map(|i| proj.stream_ref(&format!("p1-{i}")))
            .find(|s| {
                r1.contains(crate::keyspace::EntityHash::from_stored(
                    crate::crypto::RouteHash::for_stream(s).0,
                ))
            })
            .unwrap();
        let _ = reg
            .create(desc(s0.name().as_str(), EPOCH, false))
            .await
            .unwrap();
        let _ = reg
            .create(desc(s1.name().as_str(), EPOCH, false))
            .await
            .unwrap();
        let d0 = reg.get(&s0).await.unwrap().unwrap();
        let d1 = reg.get(&s1).await.unwrap().unwrap();
        assert!(reg.is_fresh_match(&d0));
        assert!(reg.is_fresh_match(&d1));
        assert_eq!(
            reg.peek_cached_desc(&s0).map(|d| d.stream_epoch.clone()),
            Some(d0.stream_epoch.clone())
        );

        // Mutating any of the 6 lifecycle/routing fields must fail `is_fresh_match`.
        let mut diff_epoch = d0.to_persisted();
        diff_epoch.stream_epoch = "00000000000000000000000000000002".into();
        assert!(!reg.is_fresh_match(&super::StreamDesc::try_from(diff_epoch).unwrap()));
        let mut deleted = d0.to_persisted();
        deleted.deleted = true;
        assert!(!reg.is_fresh_match(&super::StreamDesc::try_from(deleted).unwrap()));
        let mut soft_deleted = d0.to_persisted();
        soft_deleted.soft_deleted = true;
        assert!(!reg.is_fresh_match(&super::StreamDesc::try_from(soft_deleted).unwrap()));
        let mut sealed = d0.to_persisted();
        sealed.sealed = true;
        assert!(!reg.is_fresh_match(&super::StreamDesc::try_from(sealed).unwrap()));
        let mut sealing = d0.to_persisted();
        sealing.seal_gen_counter = 1;
        sealing.sealing = Some(crate::registry::SealState {
            operation_id: "op-1".into(),
            intent: crate::registry::SealIntent::default(),
            claimed_ms: 1,
            claim_generation: 1,
        });
        assert!(!reg.is_fresh_match(&super::StreamDesc::try_from(sealing).unwrap()));
        let mut segments = d0.to_persisted();
        let stored_map = crate::segmap::SegmentMap::initial("", 1);
        segments.segments = Some(stored_map.clone());
        assert!(!reg.is_fresh_match(&super::StreamDesc::try_from(segments).unwrap()));
        // same_persisted_segments ignores trailing lineage_view-attached segments.
        assert!(Registry::same_persisted_segments(None, None));
        assert!(!Registry::same_persisted_segments(Some(&stored_map), None));
        let mut attached = stored_map.clone();
        attached.segments.push(stored_map.segments[0].clone());
        assert!(Registry::same_persisted_segments(
            Some(&stored_map),
            Some(&attached)
        ));
        let mut bumped = stored_map.clone();
        bumped.version += 1;
        assert!(!Registry::same_persisted_segments(
            Some(&stored_map),
            Some(&bumped)
        ));

        // Expiring shard "0" expires s0 without touching s1.
        reg.expire_shard_prefix("0");
        assert!(!reg.is_fresh_match(&d0));
        assert!(
            reg.is_fresh_match(&d1),
            "unrelated shard 1 must remain Fresh"
        );
    }
}
