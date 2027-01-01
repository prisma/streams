//! The cell-wide reconciliation page against the project catalog it shares one
//! scan with, and the key parser that binds a descriptor to the identity its
//! own object key names.
#![cfg(test)]
use super::sref_of_key;
use crate::registry::tests::desc;
use crate::registry::{CONTAINERS_ROOT, PersistedDescriptor, Registry, desc_path};
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use proptest::prelude::{ProptestConfig, Strategy};
use std::sync::Arc;

const EPOCH: &str = "00000000000000000000000000000001";

pub(super) fn registry() -> (Arc<dyn ObjectStore>, Registry) {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let cell = crate::tenant::CellId::new("test-cell").unwrap();
    (store.clone(), Registry::new(store, &cell))
}

pub(super) fn filed(project: &str, name: &str, deleted: bool) -> PersistedDescriptor {
    let mut d = desc(name, EPOCH, deleted);
    d.project_id = crate::tenant::ProjectId::new(project).unwrap();
    d
}

/// Bug 5: the reconciler's page is CELL-wide and key-ordered. Every project's
/// descriptors, terminals included, come back exactly once, each bound to the
/// project in its OWN key, across a cursor that lands mid-project; the
/// customer catalog still sees one project's live streams only.
#[tokio::test(crate = "crate::test_rt")]
async fn reconciliation_page_reaches_terminals_of_every_project_in_key_order() {
    let (_store, reg) = registry();
    let mut expected = Vec::new();
    for project in ["proj-a", "proj-b", "proj-c"] {
        for (name, deleted) in [("gone", true), ("live", false)] {
            assert!(reg.create(filed(project, name, deleted)).await.unwrap().0);
            expected.push((project.to_string(), name.to_string(), deleted));
        }
    }
    assert!(reg.reconciliation_page(None, 0).await.is_err());
    let (mut after, mut seen) = (None, Vec::new());
    loop {
        let page = reg.reconciliation_page(after.as_deref(), 3).await.unwrap();
        for d in &page.streams {
            seen.push((d.project_id.to_string(), d.name.clone(), d.deleted));
        }
        if page.exhausted {
            break;
        }
        assert_ne!(page.next_after, after, "a page must make provider progress");
        after = page.next_after;
    }
    assert_eq!(
        seen, expected,
        "every project, terminals included, exactly once"
    );
    // §10.3 is untouched: a project's own catalog sees only its live streams.
    let b = crate::tenant::ProjectId::new("proj-b").unwrap();
    let visible = reg.list_page(&b, None, 10).await.unwrap();
    assert_eq!(visible.streams.len(), 1);
    assert_eq!(visible.streams[0].name, "live");
    assert_eq!(visible.streams[0].project_id, b);
}

#[tokio::test(crate = "crate::test_rt")]
async fn reconciliation_page_fails_closed_on_a_key_it_cannot_bind() {
    // A descriptor filed under ANOTHER project's key is corruption, not a row.
    let (store, reg) = registry();
    assert!(reg.create(filed("proj-a", "s", true)).await.unwrap().0);
    let from = desc_path("test-cell", &filed("proj-a", "s", true).sref());
    let to = desc_path("test-cell", &filed("proj-b", "s", true).sref());
    let raw = store.get(&from).await.unwrap().bytes().await.unwrap();
    store.put(&to, raw.into()).await.unwrap();
    assert!(reg.reconciliation_page(None, 10).await.is_err());
    // An object under the projects root that no descriptor key can name
    // stops the page instead of being skipped...
    let (store, reg) = registry();
    assert!(reg.create(filed("proj-a", "s", true)).await.unwrap().0);
    let stray = ObjPath::from(format!("{CONTAINERS_ROOT}zz/streams/00.json"));
    store.put(&stray, "{}".into()).await.unwrap();
    assert!(reg.reconciliation_page(None, 10).await.is_err());
    // ...and never reaches a project's own catalog.
    let a = crate::tenant::ProjectId::new("proj-a").unwrap();
    assert!(reg.list_page(&a, None, 10).await.is_ok());
}

/// Create `name`'s live descriptor in "proj-a" and store it again padded
/// with trailing JSON whitespace to exactly `len` bytes.
async fn stored_at(store: &Arc<dyn ObjectStore>, reg: &Registry, name: &str, len: usize) {
    let d = filed("proj-a", name, false);
    assert!(reg.create(d.clone()).await.unwrap().0);
    let path = desc_path("test-cell", &d.sref());
    let mut raw = store
        .get(&path)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    raw.resize(len, b' ');
    store.put(&path, raw.into()).await.unwrap();
}

/// C4 (c): a catalog page holds at most 4 MiB of descriptors, each counted
/// at its stored bytes plus its decoded size (`held_bytes`). Forty
/// descriptors with no variable parts, stored at 128 KiB less a decoded
/// descriptor's size (so each counts exactly 128 KiB), list as a page of
/// 32 (4 MiB to the byte) continued after the 32nd, then a final page of 8.
#[tokio::test(crate = "crate::test_rt")]
async fn a_catalog_page_holds_at_most_4_mib_of_descriptors() {
    let (store, reg) = registry();
    let stored = 128 * 1024 - std::mem::size_of::<crate::registry::StreamDesc>();
    for n in 0..40 {
        stored_at(&store, &reg, &format!("s{n:02}"), stored).await;
    }
    let a = crate::tenant::ProjectId::new("proj-a").unwrap();
    let first = reg.list_page(&a, None, 1000).await.unwrap();
    let shape = |page: &crate::registry::CatalogPage| {
        (page.streams.len(), page.next_after.clone(), page.exhausted)
    };
    assert_eq!(shape(&first), (32, Some("s31".to_string()), false));
    let rest = reg.list_page(&a, Some("s31"), 1000).await.unwrap();
    assert_eq!(rest.streams.first().map(|d| d.name.as_str()), Some("s32"));
    assert_eq!(shape(&rest), (8, Some("s39".to_string()), true));
}

/// A page scans at most eight listed descriptors for each stream it may
/// return, and 64 more: a page of one stream behind 72 tombstones ends
/// after the 72nd, empty and not exhausted, and the page continued after
/// it serves the live stream.
#[tokio::test(crate = "crate::test_rt")]
async fn a_catalog_page_scans_eight_descriptors_a_stream_and_64_more() {
    let (_store, reg) = registry();
    for n in 0..72 {
        let tombstone = filed("proj-a", &format!("s{n:02}"), true);
        assert!(reg.create(tombstone).await.unwrap().0);
    }
    assert!(reg.create(filed("proj-a", "s72", false)).await.unwrap().0);
    let a = crate::tenant::ProjectId::new("proj-a").unwrap();
    let shape = |page: crate::registry::CatalogPage| {
        let names: Vec<String> = page.streams.iter().map(|d| d.name.clone()).collect();
        (names, page.next_after, page.exhausted)
    };
    let first = shape(reg.list_page(&a, None, 1).await.unwrap());
    assert_eq!(first, (Vec::new(), Some("s71".to_string()), false));
    let next = shape(reg.list_page(&a, Some("s71"), 1).await.unwrap());
    assert_eq!(
        next,
        (vec!["s72".to_string()], Some("s72".to_string()), false)
    );
}

/// C8 (phase B item B6, the review of 2026-10-12): a page holds its
/// descriptors decoded, and a watch definition's pointers decode to far
/// more than they store (`"/",` is 4 bytes stored, a 24-byte header and an
/// 8-byte block decoded). A page counts each descriptor at its stored bytes
/// plus the decoded descriptor's own size plus what decoding its watch
/// definitions adds beyond their text, and stops at 4 MiB of that: 120
/// descriptors of 64 watches of 16 one-byte pointers (about 6 KB stored,
/// about 42 KB decoded each) list as a page of as many as fit, not 120.
#[tokio::test(crate = "crate::test_rt")]
async fn a_catalog_page_counts_its_descriptors_as_decoded() {
    let (store, reg) = registry();
    let watches: Vec<crate::registry::WatchDefinition> = (0..64)
        .map(|w| crate::registry::WatchDefinition {
            name: format!("{w:02}"),
            fields: vec!["/".to_string(); 16],
        })
        .collect();
    for n in 0..120 {
        let mut d = filed("proj-a", &format!("s{n:03}"), false);
        d.watch_definitions.clone_from(&watches);
        assert!(reg.create(d).await.unwrap().0);
    }
    let path = desc_path("test-cell", &filed("proj-a", "s000", false).sref());
    let stored = usize::try_from(store.head(&path).await.unwrap().size).unwrap();
    // 3,072 of watch vector, 64 x (8 name + 384 field vector + 16 x 8
    // pointers) of heap, less the 64 x (2 + 16) bytes of text it stores.
    let extra = 3_072 + 64 * (8 + 384 + 16 * 8) - 64 * (2 + 16);
    let held = stored + std::mem::size_of::<crate::registry::StreamDesc>() + extra;
    let a = crate::tenant::ProjectId::new("proj-a").unwrap();
    let page = reg.list_page(&a, None, 1000).await.unwrap();
    let fit = 4 * 1024 * 1024 / held;
    assert_eq!(
        (page.streams.len(), page.exhausted),
        (fit, false),
        "a page of descriptors of {stored} bytes stored, {held} decoded"
    );
}

/// C8 (phase B item B6): what the catalog reserves before it reads a page
/// of `limit` streams, its descriptors decoded: the page (at most 4 MiB)
/// and the 8 descriptors it fetches ahead, each counted at most 128 KiB
/// stored plus what decoding adds (`MAX_DECODED_EXTRA`: a decoded
/// descriptor's size and 35,264 bytes for 64 watches of 16 pointers).
#[test]
fn a_catalog_page_reserves_its_page_and_what_it_fetches_ahead() {
    let extra = super::MAX_DECODED_EXTRA;
    let inline = std::mem::size_of::<crate::registry::StreamDesc>();
    assert_eq!(extra, inline + 35_264, "what decoding adds, at most");
    let each = u64::try_from(128 * 1024 + extra).unwrap();
    let (page, ahead) = (4 * 1024 * 1024, 8 * each);
    let reserved = [1, 10, 25, 26, 100, 1000, usize::MAX].map(Registry::catalog_page_bytes);
    assert_eq!(
        reserved,
        [
            each + ahead,
            10 * each + ahead,
            25 * each + ahead,
            page + ahead,
            page + ahead,
            page + ahead,
            page + ahead,
        ]
    );
}

/// C4 (c): a descriptor over 128 KiB fails its page closed, the project's
/// catalog and the cell's reconciliation alike; one of exactly 128 KiB is
/// served.
#[tokio::test(crate = "crate::test_rt")]
async fn a_descriptor_over_128_kib_fails_its_catalog_page_closed() {
    let (store, reg) = registry();
    stored_at(&store, &reg, "at", 128 * 1024).await;
    let a = crate::tenant::ProjectId::new("proj-a").unwrap();
    assert_eq!(reg.list_page(&a, None, 10).await.unwrap().streams.len(), 1);
    stored_at(&store, &reg, "over", 128 * 1024 + 1).await;
    let listed = reg.list_page(&a, None, 10).await.map(|p| p.streams.len());
    let reconciled = reg
        .reconciliation_page(None, 10)
        .await
        .map(|p| p.streams.len());
    assert!(
        listed.is_err() && reconciled.is_err(),
        "pages over a descriptor of 131,073 bytes: catalog {listed:?}, reconciliation {reconciled:?}"
    );
}

fn identities() -> impl Strategy<Value = crate::tenant::TenantStreamRef> {
    (
        "[A-Za-z0-9_-]{1,24}",
        "[a-z0-9][a-z0-9-]{0,11}(/[a-z0-9][a-z0-9-]{0,11}){0,2}",
    )
        .prop_filter_map(
            "reserved ids and names are not customer identities",
            |(p, n)| {
                let project = crate::tenant::ProjectId::new(&p).ok()?;
                let name = crate::tenant::CanonicalStreamName::new(&n).ok()?;
                (!project.is_system()).then(|| crate::tenant::TenantStreamRef::new(project, name))
            },
        )
}

proptest::proptest! {
    #![proptest_config(ProptestConfig { cases: 1024, ..ProptestConfig::default() })]

    /// Every key `desc_path` mints binds back to exactly its identity.
    #[test]
    fn a_minted_key_binds_exactly_its_own_identity(sref in identities()) {
        let key = desc_path("cell", &sref);
        proptest::prop_assert_eq!(sref_of_key("cell", &key), Some(sref));
    }

    /// Nothing else binds: non-canonical hex, a truncated or re-rooted key,
    /// odd-length hex and arbitrary (non-ASCII) text neither bind nor panic.
    #[test]
    fn no_damaged_key_binds(sref in identities(), damage in 0usize..6, noise in "\\PC{0,48}") {
        let key = desc_path("cell", &sref).to_string();
        let project_hex = crate::crypto::hex(sref.project_id().as_bytes());
        let damaged = match damage {
            0 => key.replacen(&project_hex, &project_hex.to_uppercase(), 1),
            1 => key.replacen(".json", "0.json", 1),
            2 => key.replacen("/streams/", "/stream/", 1),
            3 => key.replacen(".json", "", 1),
            4 => key.replacen(CONTAINERS_ROOT, "registry/v3/projects/", 1),
            _ => noise,
        };
        proptest::prop_assume!(damaged != key);
        let damaged = ObjPath::from(damaged.as_str());
        let bound = sref_of_key("cell", &damaged);
        if damage < 5 {
            proptest::prop_assert_eq!(bound, None);
        } else if let Some(bound) = bound {
            proptest::prop_assert_eq!(desc_path("cell", &bound), damaged);
        }
    }
}

/// Addendum 2 of the forward-wedge ruling (2026-11-19): the stream count's
/// page holds every descriptor of the project that is not tombstoned,
/// soft-deleted and expired included, and no other project's; the customer
/// catalog of the same project still lists its active streams only.
#[tokio::test(crate = "crate::test_rt")]
async fn the_held_page_is_every_descriptor_not_tombstoned() {
    let (_store, reg) = registry();
    let mut retained = filed("proj-a", "retained", false);
    retained.soft_deleted = true;
    let mut expired = filed("proj-a", "expired", false);
    expired.expires_at_ms = Some(1);
    for d in [
        filed("proj-a", "gone", true),
        filed("proj-a", "live", false),
        retained,
        expired,
        filed("proj-b", "other", false),
    ] {
        assert!(reg.create(d).await.unwrap().0);
    }
    let a = crate::tenant::ProjectId::new("proj-a").unwrap();
    let names = |page: crate::registry::CatalogPage| {
        page.streams
            .into_iter()
            .map(|d| d.name.clone())
            .collect::<Vec<_>>()
    };
    let held = names(reg.project_held_page(&a, None, 10).await.unwrap());
    let listed = names(reg.list_page(&a, None, 10).await.unwrap());
    assert_eq!(
        (held, listed),
        (
            vec!["expired".to_string(), "live".into(), "retained".into()],
            vec!["live".to_string()]
        ),
        "the held page and the customer catalog of proj-a"
    );
}

/// S2 of the forward-wedge ruling (2026-11-19): a project's key count is
/// every descriptor key under its own prefix, tombstones included and no
/// other project's, read from the listing alone; a key under its prefix that
/// no descriptor has fails it closed.
#[tokio::test(crate = "crate::test_rt")]
async fn a_projects_key_count_is_its_own_keys_tombstones_included() {
    let (store, reg) = registry();
    for (project, name, deleted) in [
        ("proj-a", "x", false),
        ("proj-a", "y", true),
        ("proj-a", "z", false),
        ("proj-b", "x", false),
    ] {
        assert!(reg.create(filed(project, name, deleted)).await.unwrap().0);
    }
    let a = crate::tenant::ProjectId::new("proj-a").unwrap();
    let c = crate::tenant::ProjectId::new("proj-c").unwrap();
    let counts = (
        reg.project_key_count(&a).await.unwrap(),
        reg.project_key_count(&c).await.unwrap(),
    );
    assert_eq!(counts, (3, 0), "proj-a's keys and an empty project's");
    let hex: String = "proj-a".bytes().map(|b| format!("{b:02x}")).collect();
    let stray = ObjPath::from(format!("{CONTAINERS_ROOT}{hex}/streams/stray"));
    store.put(&stray, b"{}".to_vec().into()).await.unwrap();
    assert!(reg.project_key_count(&a).await.is_err(), "a stray key");
}

#[derive(Debug)]
struct UnderstatedSizeStore(Arc<dyn ObjectStore>);

impl std::fmt::Display for UnderstatedSizeStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UnderstatedSizeStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for UnderstatedSizeStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.0.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &ObjPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.0.get_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>> {
        self.0.delete_stream(locations)
    }
    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt;
        Box::pin(self.0.list(prefix).map(|item| {
            item.map(|mut meta| {
                meta.size = 16;
                meta
            })
        }))
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// Edge change #329: every catalog corruption guard (non-canonical key,
/// oversized metadata, oversized streamed body, and undecodable JSON) tags its
/// error with `CorruptDescriptor`, while caller/transient errors do not.
#[tokio::test(crate = "crate::test_rt")]
async fn corrupt_catalog_entries_are_tagged_as_corrupt_descriptors() {
    use crate::registry::cache::is_corrupt_descriptor;
    let a = crate::tenant::ProjectId::new("proj-a").unwrap();

    // 1. Non-canonical key under prefix.
    let (store, reg) = registry();
    let stray = ObjPath::from(format!("{CONTAINERS_ROOT}zz/streams/00.json"));
    store.put(&stray, "{}".into()).await.unwrap();
    let err = reg.reconciliation_page(None, 10).await.err().expect("err");
    assert!(is_corrupt_descriptor(&err), "non-canonical key: {err}");

    // 2. Oversized metadata (>128 KiB).
    let (store, reg) = registry();
    stored_at(&store, &reg, "over", 128 * 1024 + 1).await;
    let err = reg.list_page(&a, None, 10).await.err().expect("err");
    assert!(is_corrupt_descriptor(&err), "oversized meta: {err}");

    // 3. Oversized streamed body when listing metadata understated size.
    let wrapped: Arc<dyn ObjectStore> = Arc::new(UnderstatedSizeStore(store));
    let cell = crate::tenant::CellId::new("test-cell").unwrap();
    let reg_stream = Registry::new(wrapped, &cell);
    let err = reg_stream.list_page(&a, None, 10).await.err().expect("err");
    assert!(is_corrupt_descriptor(&err), "oversized stream: {err}");

    // 4. Undecodable JSON body.
    let (store, reg) = registry();
    let d = filed("proj-a", "badjson", false);
    let path = desc_path("test-cell", &d.sref());
    store.put(&path, "{not-json".into()).await.unwrap();
    let err = reg.list_page(&a, None, 10).await.err().expect("err");
    assert!(is_corrupt_descriptor(&err), "undecodable json: {err}");

    // 5. Non-corruption catalog error (limit == 0) is NOT tagged corrupt.
    let err = reg.reconciliation_page(None, 0).await.err().expect("err");
    assert!(!is_corrupt_descriptor(&err), "limit 0: {err}");
}
