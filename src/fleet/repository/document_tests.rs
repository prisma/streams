use super::*;
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Debug)]
struct BodyFault {
    inner: Arc<dyn ObjectStore>,
    mode: AtomicU8,
}
impl std::fmt::Display for BodyFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "fleet-body-fault")
    }
}
#[async_trait::async_trait]
impl ObjectStore for BodyFault {
    async fn put_opts(
        &self,
        path: &ObjPath,
        body: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(path, body, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &ObjPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(
        &self,
        path: &ObjPath,
        mut opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let mode = self.mode.load(Ordering::SeqCst);
        if mode != 0 {
            // Simulate a 200 body read carrying the injected stream fault even when the
            // repository sends If-None-Match from the prior read.
            opts.if_none_match = None;
        }
        let mut got = self.inner.get_opts(path, opts).await?;
        let chunk = match mode {
            1 => Err(object_store::Error::Generic {
                store: "fleet-test",
                source: "entered body failed".into(),
            }),
            2 => Ok(Bytes::from(vec![b' '; MAX_DOCUMENT_BYTES + 1])),
            _ => return Ok(got),
        };
        // Metadata cannot be trusted as the sole byte bound.
        got.meta.size = 0;
        got.payload = object_store::GetResultPayload::Stream(
            futures_util::stream::once(async move { chunk }).boxed(),
        );
        Ok(got)
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>> {
        self.inner.delete_stream(paths)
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
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

#[tokio::test(crate = "crate::test_rt")]
async fn r09_fleet_document_body_failures_and_sizes_preserve_authority() {
    let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let fault = Arc::new(BodyFault {
        inner: inner.clone(),
        mode: AtomicU8::new(0),
    });
    let repository = FleetRepository::new(Some(fault.clone()));
    inner
        .put(
            &ObjPath::from(OVERRIDES_DOC),
            PutPayload::from(r#"{"entries":{"00":{"to":"streams-2","ms":1}}}"#),
        )
        .await
        .unwrap();
    let (prior, version) = repository.read_overrides().await.unwrap();
    assert_eq!(prior.entries["00"].to, "streams-2");
    for mode in [1, 2] {
        fault.mode.store(mode, Ordering::SeqCst);
        let error = repository
            .read_overrides()
            .await
            .err()
            .expect("body failure must not become an empty map");
        assert!(error.to_string().contains(if mode == 1 {
            "entered body failed"
        } else {
            "byte budget"
        }));
    }
    fault.mode.store(0, Ordering::SeqCst);
    let (after, after_version) = repository.read_overrides().await.unwrap();
    assert_eq!(after.entries["00"].to, "streams-2");
    assert_eq!(after_version, version);
    inner
        .put(&ObjPath::from(OVERRIDES_DOC), PutPayload::from("corrupt"))
        .await
        .unwrap();
    assert!(repository.read_overrides().await.is_err());
    inner
        .put(
            &ObjPath::from(DESIRED_DOC),
            PutPayload::from(format!(
                r#"{{"count":{},"epoch":1,"reason":"x","computed_at_ms":0}}"#,
                u64::MAX
            )),
        )
        .await
        .unwrap();
    assert!(
        repository.read_desired_state().await.is_err(),
        "one unbounded integer must not allocate an unbounded ring"
    );
    inner.delete(&ObjPath::from(OVERRIDES_DOC)).await.unwrap();
    let (missing, version) = repository.read_overrides().await.unwrap();
    assert!(missing.entries.is_empty());
    assert!(
        version.is_none(),
        "only actual absence supplies the empty bootstrap view"
    );
}

#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn r09_fleet_document_deadlines_leave_cas_source_retryable() {
    use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
    let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let fault = FaultStore::uniform(inner.clone(), 9094, FaultPlan::CLEAN);
    let repository = FleetRepository::new(Some(fault.clone()));
    let before = r#"{"count":2,"epoch":1,"reason":"prior","computed_at_ms":0}"#;
    inner
        .put(&ObjPath::from(DESIRED_DOC), PutPayload::from(before))
        .await
        .unwrap();
    let (_, version) = repository.read_desired_state().await.unwrap();
    let entered = fault.hold_class(StoreOp::Get, ObjClass::Fleet, u64::MAX);
    let started = tokio::time::Instant::now();
    assert!(
        repository
            .read_desired_state()
            .await
            .unwrap_err()
            .to_string()
            .contains("timed out")
    );
    assert_eq!(entered.load(Ordering::SeqCst), 1, "actual GET entered");
    assert_eq!(started.elapsed(), DOCUMENT_DEADLINE);
    fault.release_hold();
    let replacement = br#"{"count":3,"epoch":2,"reason":"next","computed_at_ms":0}"#.to_vec();
    let entered = fault.hold_class(StoreOp::Put, ObjClass::Fleet, u64::MAX);
    assert!(
        !repository
            .replace_document(FleetDocument::Desired, replacement.clone(), version.clone())
            .await
    );
    assert_eq!(entered.load(Ordering::SeqCst), 1, "actual CAS PUT entered");
    assert_eq!(
        inner
            .get(&ObjPath::from(DESIRED_DOC))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        before.as_bytes()
    );
    fault.release_hold();
    assert!(
        repository
            .replace_document(FleetDocument::Desired, replacement, version)
            .await
    );
    assert_eq!(
        repository
            .read_desired_state()
            .await
            .unwrap()
            .0
            .unwrap()
            .count,
        3
    );
}

#[test]
fn r09_fleet_configuration_cannot_publish_an_unreadable_population() {
    for (max, min) in [(0, 1), (u64::MAX, 1), (1, 4097)] {
        let mut cli = crate::config::CliArgs::deterministic();
        cli.fleet_max = max;
        let mut config =
            crate::config::ServerConfig::load(cli, &crate::config::MapEnvironment::default());
        config.fleet.fleet_min = min;
        let error = config
            .validate()
            .err()
            .expect("invalid fleet bounds must fail before startup");
        assert!(error.to_string().contains("4096-member fleet work budget"));
    }
    let mut cli = crate::config::CliArgs::deterministic();
    cli.fleet_max = 4096;
    let config = crate::config::ServerConfig::load(cli, &crate::config::MapEnvironment::default());
    assert!(
        config.validate().is_ok(),
        "supported bounded configuration remains valid"
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "r09_fleet_write_caps_preserve_readable_document_and_exact_cas_version; the fixture stages the oversized, exact-cap and versioned writes against one repository so the CAS version is judged across them; splitting it would separate the writes from the version they share"
)]
#[tokio::test(crate = "crate::test_rt")]
async fn r09_fleet_write_caps_preserve_readable_document_and_exact_cas_version() {
    let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let repository = FleetRepository::new(Some(inner.clone()));
    let mut at_cap = Overrides::default();
    for index in 0..MAX_MEMBERS {
        at_cap.entries.insert(
            format!("{index:04x}"),
            super::super::OverrideEntry {
                to: "streams-1".into(),
                ms: 1,
            },
        );
    }
    let original = serde_json::to_vec(&at_cap).unwrap();
    assert!(
        repository
            .replace_document(FleetDocument::Overrides, original.clone(), None)
            .await
    );
    let (_, version) = repository.read_overrides().await.unwrap();
    at_cap.entries.insert(
        "beyond-cap".into(),
        super::super::OverrideEntry {
            to: "streams-2".into(),
            ms: 2,
        },
    );
    assert!(
        !repository
            .replace_document(
                FleetDocument::Overrides,
                serde_json::to_vec(&at_cap).unwrap(),
                version.clone()
            )
            .await
    );
    let (after, after_version) = repository.read_overrides().await.unwrap();
    assert_eq!(after.entries.len(), MAX_MEMBERS);
    assert_eq!(
        after_version, version,
        "rejected publication must not change the CAS source version"
    );
    assert_eq!(
        inner
            .get(&ObjPath::from(OVERRIDES_DOC))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        original
    );
    at_cap.entries.remove("beyond-cap");
    at_cap.entries.get_mut("0000").unwrap().to = "streams-2".into();
    assert!(
        repository
            .replace_document(
                FleetDocument::Overrides,
                serde_json::to_vec(&at_cap).unwrap(),
                version
            )
            .await,
        "same-version bounded retry must remain possible"
    );
    assert_eq!(
        repository.read_overrides().await.unwrap().0.entries["0000"].to,
        "streams-2"
    );
    let desired = Desired {
        count: MAX_MEMBERS as u64,
        epoch: 1,
        reason: "at cap".into(),
        computed_at_ms: 0,
        pending_events: vec![],
    };
    assert!(
        repository
            .replace_document(
                FleetDocument::Desired,
                serde_json::to_vec(&desired).unwrap(),
                None
            )
            .await
    );
    let (_, version) = repository.read_desired_state().await.unwrap();
    for invalid in [
        Desired {
            count: MAX_MEMBERS as u64 + 1,
            ..desired.clone()
        },
        Desired {
            epoch: u64::MAX,
            ..desired.clone()
        },
        Desired {
            pending_events: vec![crate::ops::OpsEvent::new("test", "fixed".into()); 65],
            ..desired.clone()
        },
    ] {
        assert!(
            !repository
                .replace_document(
                    FleetDocument::Desired,
                    serde_json::to_vec(&invalid).unwrap(),
                    version.clone()
                )
                .await
        );
        assert_eq!(repository.read_desired_state().await.unwrap().1, version);
    }
    let (_, version) = repository.read_overrides().await.unwrap();
    at_cap.pending_events = vec![crate::ops::OpsEvent::new("test", "fixed".into()); 65];
    for invalid in [
        serde_json::to_vec(&at_cap).unwrap(),
        b"malformed".to_vec(),
        vec![b' '; MAX_DOCUMENT_BYTES + 1],
    ] {
        assert!(
            !repository
                .replace_document(FleetDocument::Overrides, invalid, version.clone())
                .await
        );
        assert_eq!(repository.read_overrides().await.unwrap().1, version);
    }
}

#[tokio::test(crate = "crate::test_rt")]
async fn r09_fleet_population_budget_includes_its_coordination_documents() {
    let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let repository = FleetRepository::new(Some(inner.clone()));
    for path in [DESIRED_DOC, OVERRIDES_DOC, URLS_DOC] {
        inner
            .put(&ObjPath::from(path), PutPayload::from("{}"))
            .await
            .unwrap();
    }
    for index in 1..=MAX_MEMBERS {
        let heartbeat: Heartbeat = serde_json::from_value(serde_json::json!({"instance":format!("streams-{index}"),"ts_ms":0,"rps":0.0,"owned_shards":[],"draining":false})).unwrap();
        repository
            .publish_heartbeat(&heartbeat.instance, &heartbeat)
            .await
            .unwrap();
    }
    for read in [
        repository.read_heartbeat_set().await,
        repository.peek_heartbeat_set().await,
    ] {
        assert_eq!(
            read.unwrap().len(),
            MAX_MEMBERS,
            "three owner documents must not consume configured member slots"
        );
    }
    inner
        .put(&ObjPath::from("fleet/extra.json"), PutPayload::from("{}"))
        .await
        .unwrap();
    assert_eq!(
        repository.read_heartbeat_set().await.unwrap().len(),
        MAX_MEMBERS,
        "between its listings the tick reads the members it holds and names: an object beyond them is no provider work"
    );
    for read in [
        FleetRepository::new(Some(inner.clone()))
            .read_heartbeat_set()
            .await,
        repository.peek_heartbeat_set().await,
    ] {
        assert!(
            read.is_err(),
            "provider work beyond the declared cap must still fail closed"
        );
    }
}

/// The drain marker is created empty once, a second create leaves what it
/// holds, an announcement names the runtime and its boot, and a repository
/// with no store announces nothing.
#[tokio::test(crate = "crate::test_rt")]
async fn the_drain_marker_is_created_once_and_names_each_announcement() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let repository = FleetRepository::new(Some(store.clone()));
    let stored = || {
        let store = store.clone();
        async move {
            let got = store.get(&ObjPath::from(DRAINS_DOC)).await.unwrap();
            got.bytes().await.unwrap()
        }
    };
    repository.create_drain_marker().await;
    assert_eq!(&stored().await[..], b"{\"entries\":[]}");
    assert!(repository.announce_drain("streams-2", "boot-a").await);
    let named = stored().await;
    let marker: drains::Drains = serde_json::from_slice(&named).unwrap();
    let names: Vec<_> = marker
        .entries
        .iter()
        .map(|entry| (entry.instance.as_str(), entry.boot_id.as_str()))
        .collect();
    assert_eq!(names, [("streams-2", "boot-a")]);
    repository.create_drain_marker().await;
    assert_eq!(stored().await, named, "a second create changes nothing");
    let storeless = FleetRepository::new(None);
    assert!(!storeless.announce_drain("streams-2", "boot-a").await);
}

#[derive(Debug, Default)]
struct OpCounter {
    inner: object_store::memory::InMemory,
    lists: std::sync::atomic::AtomicUsize,
    get_200: std::sync::atomic::AtomicUsize,
    get_304: std::sync::atomic::AtomicUsize,
    get_404: std::sync::atomic::AtomicUsize,
    conditional_gets: std::sync::atomic::AtomicUsize,
    paths_200: std::sync::Mutex<Vec<String>>,
    paths_304: std::sync::Mutex<Vec<String>>,
}

impl OpCounter {
    fn reset(&self) {
        self.lists.store(0, Ordering::SeqCst);
        self.get_200.store(0, Ordering::SeqCst);
        self.get_304.store(0, Ordering::SeqCst);
        self.get_404.store(0, Ordering::SeqCst);
        self.conditional_gets.store(0, Ordering::SeqCst);
        self.paths_200.lock().unwrap().clear();
        self.paths_304.lock().unwrap().clear();
    }

    fn counts(&self) -> (usize, usize, usize, usize) {
        (
            self.lists.load(Ordering::SeqCst),
            self.get_200.load(Ordering::SeqCst),
            self.get_304.load(Ordering::SeqCst),
            self.get_404.load(Ordering::SeqCst),
        )
    }
}

impl std::fmt::Display for OpCounter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "op-counter")
    }
}

#[async_trait::async_trait]
impl ObjectStore for OpCounter {
    async fn put_opts(
        &self,
        path: &ObjPath,
        body: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(path, body, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &ObjPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(
        &self,
        path: &ObjPath,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if opts.if_none_match.is_some() {
            self.conditional_gets.fetch_add(1, Ordering::SeqCst);
        }
        let res = self.inner.get_opts(path, opts).await;
        match &res {
            Ok(_) => {
                self.get_200.fetch_add(1, Ordering::SeqCst);
                self.paths_200.lock().unwrap().push(path.to_string());
            }
            Err(object_store::Error::NotModified { .. }) => {
                self.get_304.fetch_add(1, Ordering::SeqCst);
                self.paths_304.lock().unwrap().push(path.to_string());
            }
            Err(object_store::Error::NotFound { .. }) => {
                self.get_404.fetch_add(1, Ordering::SeqCst);
            }
            Err(_) => {}
        }
        res
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>> {
        self.inner.delete_stream(paths)
    }
    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn operator_snapshot_reuses_fresh_tick_cache_without_store_ops() {
    let counter = Arc::new(OpCounter::default());
    let store: Arc<dyn ObjectStore> = counter.clone();
    let repository = FleetRepository::new(Some(store.clone()));
    for instance in ["streams-1", "streams-2"] {
        let body = format!(
            r#"{{"instance":"{instance}","ts_ms":1000,"rps":0.0,"owned_shards":[],"draining":false}}"#
        );
        store
            .put(
                &ObjPath::from(format!("fleet/{instance}.json")),
                PutPayload::from(body),
            )
            .await
            .unwrap();
    }
    let desired = r#"{"count":2,"epoch":1,"reason":"steady","computed_at_ms":1000}"#;
    store
        .put(&ObjPath::from(DESIRED_DOC), PutPayload::from(desired))
        .await
        .unwrap();
    assert_eq!(repository.read_heartbeat_set().await.unwrap().len(), 2);
    let (_, version) = repository.read_desired_state().await.unwrap();
    counter.reset();

    // Exact boundary at OPERATOR_CACHE_TTL still reuses cache.
    tokio::time::advance(OPERATOR_CACHE_TTL).await;
    let (beats, snap_desired) = repository.operator_snapshot().await;
    assert_eq!(beats.as_ref().map(Vec::len), Some(2));
    assert_eq!(
        snap_desired.as_ref().and_then(|v| v["count"].as_u64()),
        Some(2)
    );
    assert_eq!(
        counter.counts(),
        (0, 0, 0, 0),
        "warm operator_snapshot must issue zero S3 ops"
    );

    // 1 ms past TTL falls back to S3 for both heartbeats and desired.
    tokio::time::advance(Duration::from_millis(1)).await;
    let (beats, snap_desired) = repository.operator_snapshot().await;
    assert_eq!(beats.as_ref().map(Vec::len), Some(2));
    assert_eq!(
        snap_desired.as_ref().and_then(|v| v["count"].as_u64()),
        Some(2)
    );
    assert_eq!(
        counter.counts(),
        (1, 2, 1, 0),
        "stale operator_snapshot must fall back to store (desired revalidates with 304)"
    );

    // Re-warm beats, then CAS-update desired and verify 0 ops.
    assert_eq!(repository.read_heartbeat_set().await.unwrap().len(), 2);
    let updated = br#"{"count":3,"epoch":2,"reason":"grow","computed_at_ms":2000}"#.to_vec();
    assert!(
        repository
            .replaced_document(FleetDocument::Desired, updated, version)
            .await
            .is_some()
    );
    counter.reset();
    let (_, snap_desired) = repository.operator_snapshot().await;
    assert_eq!(
        snap_desired.as_ref().and_then(|v| v["count"].as_u64()),
        Some(3)
    );
    assert_eq!(
        counter.counts(),
        (0, 0, 0, 0),
        "replaced_document must refresh operator desired cache"
    );

    store.delete(&ObjPath::from(DESIRED_DOC)).await.unwrap();
    assert!(repository.read_desired_state().await.unwrap().0.is_none());
    counter.reset();
    let (beats, snap_desired) = repository.operator_snapshot().await;
    assert_eq!(beats.as_ref().map(Vec::len), Some(2));
    assert!(snap_desired.is_none());
    assert_eq!(
        counter.counts(),
        (0, 0, 0, 0),
        "known-absent desired doc must also avoid redundant GETs"
    );
}

#[tokio::test(crate = "crate::test_rt")]
async fn coordination_document_reads_revalidate_with_etag_and_seed_after_cas() {
    let counter = Arc::new(OpCounter::default());
    let store: Arc<dyn ObjectStore> = counter.clone();
    let repository = FleetRepository::new(Some(store.clone()));
    for (path, body) in [
        (
            DESIRED_DOC,
            r#"{"count":2,"epoch":1,"reason":"seed","computed_at_ms":10}"#,
        ),
        (
            OVERRIDES_DOC,
            r#"{"entries":{"00":{"to":"streams-1","ms":1}}}"#,
        ),
        (URLS_DOC, r#"{"streams-1":"https://s1.invalid"}"#),
        (DRAINS_DOC, r#"{"entries":[]}"#),
    ] {
        store
            .put(&ObjPath::from(path), PutPayload::from(body))
            .await
            .unwrap();
    }
    counter.reset();

    let (d1, v_d1) = repository.read_desired_state().await.unwrap();
    let (o1, v_o1) = repository.read_overrides().await.unwrap();
    let u1 = repository.read_published_urls().await.unwrap();
    let (_, v_dr1) = repository
        .read_doc(FleetDocument::Drains)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(counter.counts(), (0, 4, 0, 0));

    counter.reset();
    let (d2, v_d2) = repository.read_desired_state().await.unwrap();
    let (o2, v_o2) = repository.read_overrides().await.unwrap();
    let u2 = repository.read_published_urls().await.unwrap();
    let (_, v_dr2) = repository
        .read_doc(FleetDocument::Drains)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        counter.counts(),
        (0, 0, 4, 0),
        "unchanged docs must answer 304"
    );
    assert_eq!(d2.map(|d| d.count), d1.map(|d| d.count));
    assert_eq!(v_d2, v_d1);
    assert_eq!(o2.entries["00"].to, o1.entries["00"].to);
    assert_eq!(v_o2, v_o1);
    assert_eq!(u2, u1);
    assert_eq!(v_dr2, v_dr1);

    let next_body = br#"{"entries":{"00":{"to":"streams-2","ms":2}}}"#.to_vec();
    let written = repository
        .replaced_document(FleetDocument::Overrides, next_body, v_o2)
        .await
        .expect("CAS write commits");
    counter.reset();
    let (o3, v_o3) = repository.read_overrides().await.unwrap();
    assert_eq!(o3.entries["00"].to, "streams-2");
    assert_eq!(v_o3, Some(written));
    assert_eq!(
        counter.counts(),
        (0, 0, 1, 0),
        "read after own CAS write must revalidate with 304"
    );

    store.delete(&ObjPath::from(OVERRIDES_DOC)).await.unwrap();
    counter.reset();
    let (missing, v_none) = repository.read_overrides().await.unwrap();
    assert!(missing.entries.is_empty());
    assert!(v_none.is_none());
    assert_eq!(counter.counts(), (0, 0, 0, 1));
    // Evicted on 404: the next read sends an unconditional GET.
    counter.reset();
    assert!(repository.read_overrides().await.unwrap().1.is_none());
    assert_eq!(counter.conditional_gets.load(Ordering::SeqCst), 0);
}

#[tokio::test(crate = "crate::test_rt")]
async fn publish_heartbeat_seeds_own_etag_so_next_tick_gets_304() {
    let counter = Arc::new(OpCounter::default());
    let store: Arc<dyn ObjectStore> = counter.clone();
    let repository = FleetRepository::new(Some(store.clone()));
    repository.join("streams-1");
    let desired_v1 = br#"{"count":1,"epoch":1,"reason":"seed","computed_at_ms":10}"#.to_vec();
    let desired_ver = repository
        .replaced_document(FleetDocument::Desired, desired_v1, None)
        .await
        .expect("initial desired commits");
    repository.create_drain_marker().await;
    let hb1: Heartbeat = serde_json::from_str(
        r#"{"instance":"streams-1","ts_ms":1000,"rps":0.0,"owned_shards":[],"draining":false,"boot_id":"b1","seq":1}"#,
    )
    .unwrap();
    repository
        .publish_heartbeat("streams-1", &hb1)
        .await
        .unwrap();
    assert_eq!(repository.read_heartbeat_set().await.unwrap().len(), 1);

    let hb2: Heartbeat = serde_json::from_str(
        r#"{"instance":"streams-1","ts_ms":3000,"rps":1.5,"owned_shards":[],"draining":false,"boot_id":"b1","seq":2}"#,
    )
    .unwrap();
    repository
        .publish_heartbeat("streams-1", &hb2)
        .await
        .unwrap();
    let desired_v2 = br#"{"count":1,"epoch":2,"reason":"refresh","computed_at_ms":20}"#.to_vec();
    assert!(
        repository
            .replaced_document(FleetDocument::Desired, desired_v2, Some(desired_ver))
            .await
            .is_some()
    );
    assert!(repository.announce_drain("streams-2", "boot-2").await);
    counter.reset();

    let beats = repository.read_heartbeat_set().await.unwrap();
    assert_eq!(beats.len(), 1);
    assert_eq!(beats[0].seq, 2);
    let paths_200 = counter.paths_200.lock().unwrap().clone();
    let paths_304 = counter.paths_304.lock().unwrap().clone();
    for expected_304 in ["fleet/streams-1.json", DESIRED_DOC, DRAINS_DOC] {
        assert!(
            !paths_200.iter().any(|p| p == expected_304),
            "{expected_304} must not incur a billed 200 GET; got 200={paths_200:?}"
        );
        assert!(
            paths_304.iter().any(|p| p == expected_304),
            "{expected_304} must revalidate with 304; got 304={paths_304:?}"
        );
    }
}
