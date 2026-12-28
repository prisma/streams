#![cfg(test)]
//! The disk tier behind the registry, over a store whose ETags are S3's, a
//! quoted MD5: what the RAM tier has no room for still revalidates with a 304.
use std::sync::Arc;

use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

use crate::registry::Registry;
use crate::registry::cache::retained_tests::{EPOCH, Reads, delta, names, one};
use crate::registry::tests::{CountingStore, desc, ts};

/// An in-memory store whose ETags, a counter in quotes, are padded to what S3
/// writes for an MD5: 32 hex digits in quotes.
#[derive(Debug)]
struct S3Etags(object_store::memory::InMemory);

fn padded(etag: Option<String>) -> Option<String> {
    etag.map(|etag| format!("\"{:0>32}\"", etag.trim_matches('"')))
}

fn counted(etag: Option<String>) -> Option<String> {
    etag.map(|etag| format!("\"{}\"", etag.trim_matches('"').parse::<u128>().unwrap()))
}

impl std::fmt::Display for S3Etags {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("S3Etags")
    }
}

#[async_trait::async_trait]
impl ObjectStore for S3Etags {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        mut opts: PutOptions,
    ) -> Result<PutResult> {
        if let PutMode::Update(version) = &mut opts.mode {
            version.e_tag = counted(version.e_tag.take());
        }
        let mut put = self.0.put_opts(location, payload, opts).await?;
        put.e_tag = padded(put.e_tag);
        Ok(put)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, mut options: GetOptions) -> Result<GetResult> {
        options.if_none_match = counted(options.if_none_match);
        let mut got = self.0.get_opts(location, options).await?;
        got.meta.e_tag = padded(got.meta.e_tag);
        Ok(got)
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, Result<Path>>,
    ) -> futures_util::stream::BoxStream<'static, Result<Path>> {
        self.0.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures_util::stream::BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

fn s3_rig() -> (Registry, Arc<CountingStore>) {
    let store = Arc::new(CountingStore {
        inner: Arc::new(S3Etags(object_store::memory::InMemory::new())),
        gets: Default::default(),
        conditional: Default::default(),
        not_modified: Default::default(),
        puts: Default::default(),
        omit_etag: Default::default(),
        lose_put_reply: Default::default(),
    });
    let cell = crate::tenant::CellId::new("test-cell").unwrap();
    (Registry::new(store.clone(), &cell), store)
}

/// Past its budget the tier spills the least recently kept entries to disk:
/// with room for 100 entries, of 400 swept out in order, half of them with a
/// TTL, the last 100 are in memory and every one still revalidates (a 304).
#[tokio::test(crate = "crate::test_rt")]
async fn past_its_budget_the_tier_spills_the_least_recently_kept_to_disk() {
    let (reg, store) = s3_rig();
    reg.retain_budget_for_tests(100 * one());
    let n = names("b", 400);
    let made = |name: &String, ttl: bool| {
        let mut d = desc(name, EPOCH, false);
        d.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
        d.ttl_secs = ttl.then_some(3600);
        d.expires_at_ms = ttl.then_some(i64::MAX);
        d
    };
    for (i, name) in n.iter().enumerate() {
        reg.create(made(name, i < 200)).await.unwrap();
    }
    for name in &n {
        reg.expire_cache_for_tests(&ts(name));
        reg.sweep_cache();
    }
    assert_eq!(reg.retained_for_tests(), (100, 100 * one()));
    for (i, name) in n.iter().enumerate() {
        let before = store.reads();
        let got = reg.get(&ts(name)).await.unwrap().expect("live");
        assert_eq!(
            delta(store.reads(), before),
            (1, 1, 1),
            "(GETs, conditional, 304s) of {name}"
        );
        assert_eq!(
            serde_json::to_value(got.to_persisted()).unwrap(),
            serde_json::to_value(made(name, i < 200)).unwrap()
        );
    }
}

/// A write drops what the disk holds of its stream too: the read after it
/// fetches the tombstone's body, with no 304.
#[tokio::test(crate = "crate::test_rt")]
async fn a_write_drops_the_descriptor_on_disk() {
    let (reg, store) = s3_rig();
    reg.retain_budget_for_tests(one());
    let n = names("wd", 2);
    for name in &n {
        let mut d = desc(name, EPOCH, false);
        d.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
        reg.create(d).await.unwrap();
    }
    for name in &n {
        reg.expire_cache_for_tests(&ts(name));
        reg.sweep_cache();
    }
    assert_eq!(reg.retained_for_tests().0, 1, "the other is on disk");
    let _ = reg
        .mutate_incarnation(&ts(&n[0]), EPOCH, |d| {
            let mut next = d.to_persisted();
            next.deleted = true;
            crate::registry::Mutation::Write(next, ())
        })
        .await
        .unwrap();
    let before = store.reads();
    let got = reg.get(&ts(&n[0])).await.unwrap().expect("tombstone");
    assert!(got.deleted, "the read sees the delete");
    assert_eq!(delta(store.reads(), before).2, 0, "no 304");
}
