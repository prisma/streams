#![cfg(test)]
//! The open-time detector's reads (GATE-DECISION-s22-join-2026-11-20 Addendum 137): the homes it
//! finds equal one seek per home over the live log (the detector before Addendum 137, kept here
//! as the oracle) for every log, a wrong one included; they come from one snapshot, so a batch
//! that moves a home from `'R'` to `'E'` during the check cannot hide it; one missing list among
//! many refuses; and its store rounds between the engine's placement and its service grow with
//! the homes over the fan-out, not one per home.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use object_store::path::Path as ObjPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
};
use rand::{Rng, SeedableRng, rngs::StdRng};
use slatedb::config::{ReadOptions, ScanOptions};
use slatedb::{ByteRangeBounds, DbIterator, DbReadOps, KeyValue, WriteBatch};

use super::super::lineage::{DETECT_FAN_OUT, read_tags};
use super::row;
use crate::shard::seal::gc_tests::{gc_rig, quiet};
use crate::shard::seal::tests::{Rig, manual, open, unique};
use crate::spill::directory::REFCOUNT_TAG;
use crate::spill::gc::RELEASE_TAG;
use crate::spill::lineage;
use crate::spill::runindex::POINTER_TAG;

const TAGS: [u8; 3] = [REFCOUNT_TAG, POINTER_TAG, RELEASE_TAG];

/// The detector before Addendum 137: one seek per distinct home, tag after tag, each seek on the
/// live log. The oracle the snapshot's whole-tag reads must equal. One guard is added: the old
/// form panicked (an empty range) on a home of `0xFEFF_FFFF`, whose next seek starts past its
/// range's end; no cell reaches that home (see [`BLIND`]).
async fn seek_homes(db: &slatedb::Db) -> BTreeSet<u32> {
    let mut homes = BTreeSet::new();
    for tag in TAGS {
        let prefix = crate::spill::runindex::sentinel_prefix(tag);
        let mut end = prefix.clone();
        end.push(0xFF);
        let mut from = prefix.clone();
        while from < end
            && let Some(home) = first_home(db, &prefix, from..end.clone()).await
        {
            homes.insert(home);
            let Some(next) = home.checked_add(1) else {
                break;
            };
            from = [&prefix[..], &next.to_be_bytes()].concat();
        }
    }
    homes
}

async fn first_home(
    db: &slatedb::Db,
    prefix: &[u8],
    range: std::ops::Range<Vec<u8>>,
) -> Option<u32> {
    let mut rows = db.scan(range).await.unwrap();
    let kv = rows.next().await.unwrap()?;
    let home = kv.key.strip_prefix(prefix)?.first_chunk::<4>()?;
    Some(u32::from_be_bytes(*home))
}

/// The distinct homes the detector reads from `view`'s three tags.
async fn homes_in<V: DbReadOps + Sync>(view: &V) -> BTreeSet<u32> {
    let tags = read_tags(view).await.unwrap();
    tags.into_iter().flat_map(|t| t.homes).collect()
}

/// The key of the sentinel row of `tag` naming home `home`'s object `seq`.
fn key(tag: u8, home: u32, seq: u64) -> Vec<u8> {
    let id = crate::spill::object::ObjectId {
        home,
        epoch: 1,
        seq,
    };
    if tag == RELEASE_TAG {
        crate::spill::gc::release_key(crate::spill::gc::ObjectKind::Segment, id)
    } else {
        crate::spill::directory::sentinel_key(tag, id)
    }
}

/// Move home `home`'s object `seq` from `'R'` to `'E'` in one batch, as the collector does when a
/// count reaches zero (`gc::stage_unreferenced`).
fn move_to_release(home: u32, seq: u64) -> WriteBatch {
    let mut batch = WriteBatch::new();
    batch.delete(key(REFCOUNT_TAG, home, seq));
    batch.put(key(RELEASE_TAG, home, seq), b"e");
    batch
}

/// The first home the seek oracle cannot see: its range ends at the tag's prefix ‖ `0xFF`, so a
/// key whose home starts with `0xFF` sorts after it (a named exception, tested on its own).
const BLIND: u32 = 0xFF00_0000;

/// A home from `pool`, or a random one below [`BLIND`].
fn pick_home(rng: &mut StdRng, pool: &[u32]) -> u32 {
    if rng.random_bool(0.3) {
        rng.random_range(0..BLIND)
    } else {
        pool[rng.random_range(0..pool.len())]
    }
}

/// **The homes the detector finds equal the seek oracle's on every log.** Generated logs over
/// twelve rounds: homes in no ancestry (0, 65,536, just under [`BLIND`] and random ones beside
/// the engine's own), a home only in `'I'`, a home only in `'E'`, homes moved from `'R'` to `'E'` (one
/// with rows of both tags left), rows in the memtable and in flushed tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_detectors_homes_equal_the_seek_oracles_on_generated_logs() {
    let rig = gc_rig("lineage-oracle").await;
    let db = &rig.engine.db;
    let own = rig.engine.home();
    let mut written = Written::default();
    for (tag, home, seq) in [
        (POINTER_TAG, 8, 1),
        (RELEASE_TAG, 9, 1),
        (REFCOUNT_TAG, 10, 1),
        (REFCOUNT_TAG, 11, 1),
        (REFCOUNT_TAG, 11, 2),
    ] {
        db.put(written.put(tag, home, seq), b"x").await.unwrap();
    }
    db.write(written.moved(10, 1)).await.unwrap();
    db.write(written.moved(11, 1)).await.unwrap();
    let mut rng = StdRng::seed_from_u64(0xA137);
    let pool = [0, 1, 2, 7, own, 500, 65_536, BLIND - 2, BLIND - 1];
    for round in 0..12u64 {
        for n in 0..rng.random_range(1..12u64) {
            let tag = TAGS[rng.random_range(0..TAGS.len())];
            let home = pick_home(&mut rng, &pool);
            db.put(written.put(tag, home, round * 100 + n), b"x")
                .await
                .unwrap();
        }
        let moved = rng.random_range(0..pool.len());
        db.put(written.put(REFCOUNT_TAG, pool[moved], 7_000 + round), b"x")
            .await
            .unwrap();
        db.write(written.moved(pool[moved], 7_000 + round))
            .await
            .unwrap();
        if round % 3 == 2 {
            db.flush().await.unwrap();
        }
        let view = db.snapshot().unwrap();
        let found = homes_in(&*view).await;
        assert_eq!(found, seek_homes(db).await, "round {round}");
        assert!(found.is_superset(&[8, 9, 10, 11].into()), "round {round}");
        written.check(&rig, own, round).await;
    }
    rig.engine.begin_close();
}

/// The rows a test wrote, per tag in [`TAGS`]' order (the check's), each key with the home it
/// names: the oracle for what the check reports it read (Addendum 137's figures).
#[derive(Default)]
struct Written([BTreeMap<Vec<u8>, u32>; 3]);

impl Written {
    /// `tag`'s row naming `home`'s object `seq`, written: its key.
    fn put(&mut self, tag: u8, home: u32, seq: u64) -> Vec<u8> {
        let row = key(tag, home, seq);
        let at = TAGS.iter().position(|t| *t == tag).expect("one of TAGS");
        self.0[at].insert(row.clone(), home);
        row
    }

    /// [`move_to_release`] of `home`'s object `seq`, its `'R'` row gone and its `'E'` row written.
    fn moved(&mut self, home: u32, seq: u64) -> WriteBatch {
        self.0[0].remove(&key(REFCOUNT_TAG, home, seq));
        self.put(RELEASE_TAG, home, seq);
        move_to_release(home, seq)
    }

    /// The check on `rig` reports the rows written per tag, the homes each tag's rows name, and
    /// one HEAD per home named besides `own`.
    async fn check(&self, rig: &Rig, own: u32, round: u64) {
        let check = rig.engine.lineage_refusal().await.unwrap();
        let homes = self
            .0
            .each_ref()
            .map(|t| t.values().copied().collect::<BTreeSet<u32>>());
        let mut ancestors: BTreeSet<u32> = homes.iter().flatten().copied().collect();
        ancestors.remove(&own);
        assert_eq!(
            check.rows,
            self.0.each_ref().map(BTreeMap::len),
            "round {round}: rows"
        );
        assert_eq!(
            check.homes,
            homes.each_ref().map(BTreeSet::len),
            "round {round}: homes"
        );
        assert_eq!(check.heads, ancestors.len(), "round {round}: lists HEADed");
        assert_eq!(check.unparsed, 0, "round {round}");
    }
}

/// A view of `inner` whose `'R'` scan starts only after its `'E'` scan has started and `batch` has
/// landed on `db`: the interleaving in which a check reading the live log loses a home the batch
/// moves from `'R'` to `'E'`.
struct Racing<'a, V> {
    inner: &'a V,
    db: &'a slatedb::Db,
    batch: std::sync::Mutex<Option<WriteBatch>>,
    landed: tokio::sync::watch::Sender<bool>,
}

impl<'a, V> Racing<'a, V> {
    fn new(inner: &'a V, db: &'a slatedb::Db, batch: WriteBatch) -> Self {
        Self {
            inner,
            db,
            batch: std::sync::Mutex::new(Some(batch)),
            landed: tokio::sync::watch::Sender::new(false),
        }
    }

    /// The tag a scan of `range` reads (the byte after the sentinel).
    fn tag_of<T: ByteRangeBounds>(range: &T) -> Option<u8> {
        match range.start_bound() {
            std::ops::Bound::Included(k) | std::ops::Bound::Excluded(k) => {
                k.get(crate::keyspace::SENTINEL.len()).copied()
            }
            std::ops::Bound::Unbounded => None,
        }
    }
}

#[async_trait::async_trait]
impl<V: DbReadOps + Sync> DbReadOps for Racing<'_, V> {
    async fn get_with_options<K: AsRef<[u8]> + Send>(
        &self,
        key: K,
        options: &ReadOptions,
    ) -> Result<Option<Bytes>, slatedb::Error> {
        self.inner.get_with_options(key, options).await
    }

    async fn get_key_value_with_options<K: AsRef<[u8]> + Send>(
        &self,
        key: K,
        options: &ReadOptions,
    ) -> Result<Option<KeyValue>, slatedb::Error> {
        self.inner.get_key_value_with_options(key, options).await
    }

    async fn scan_with_options<T>(
        &self,
        range: T,
        options: &ScanOptions,
    ) -> Result<DbIterator, slatedb::Error>
    where
        T: ByteRangeBounds + Send,
    {
        let tag = Self::tag_of(&range);
        if tag == Some(REFCOUNT_TAG) {
            let mut landed = self.landed.subscribe();
            landed
                .wait_for(|l| *l)
                .await
                .expect("the view owns its sender");
        }
        let rows = self.inner.scan_with_options(range, options).await?;
        if tag == Some(RELEASE_TAG) {
            let batch = self.batch.lock().unwrap().take().expect("one 'E' scan");
            self.db.write(batch).await?;
            self.landed.send_replace(true);
        }
        Ok(rows)
    }
}

/// Home 7's last `'R'` row and an `'R'` row of home 8 (whose list check is not the point), on a
/// log flushed to a table: the state a batch moving home 7 to `'E'` races.
async fn racing_rig(label: &str) -> Rig {
    let rig = gc_rig(label).await;
    for (home, seq) in [(7, 1), (8, 1)] {
        rig.engine
            .db
            .put(key(REFCOUNT_TAG, home, seq), b"x")
            .await
            .unwrap();
    }
    rig.engine.db.flush().await.unwrap();
    rig
}

/// **A batch moving a home from `'R'` to `'E'` during the check does not hide it** (Addendum 137
/// condition 2): the three tags are read at once from one snapshot, the `'E'` scan before the
/// batch and the `'R'` scan after it, and home 7 is still found. The control, the same reads on
/// the live log, loses it (the next test).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_home_moving_from_refcount_to_release_during_the_check_is_still_found() {
    let rig = racing_rig("lineage-race").await;
    let db = &rig.engine.db;
    let view = db.snapshot().unwrap();
    let racing = Racing::new(&*view, db, move_to_release(7, 1));
    let found = homes_in(&racing).await;
    assert!(*racing.landed.borrow(), "the batch landed during the check");
    assert_eq!(
        found,
        [7, 8].into(),
        "the snapshot still holds home 7's 'R' row"
    );
    rig.engine.begin_close();
}

/// The control of the test above: the same interleaving read from the live log, with no snapshot,
/// finds home 8 only. Without it, the test above could pass on an interleaving that never bites.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_same_race_read_from_the_live_log_loses_the_home() {
    let rig = racing_rig("lineage-race-live").await;
    let db = &rig.engine.db;
    let racing = Racing::new(&**db, db, move_to_release(7, 1));
    let found = homes_in(&racing).await;
    assert!(*racing.landed.borrow(), "the batch landed during the check");
    assert_eq!(
        found,
        [8].into(),
        "read live, home 7 is in neither tag's scan"
    );
    rig.engine.begin_close();
}

/// Plant one `'R'` row of each of `homes` and, for all but `missing`, the engine's reference list
/// under the home's root.
async fn holder(rig: &Rig, homes: impl Iterator<Item = u32>, missing: &[u32]) {
    let own = rig.engine.home();
    for home in homes {
        row(rig, REFCOUNT_TAG, home, 1).await;
        if missing.contains(&home) {
            continue;
        }
        let list = lineage::reference_list_path(&rig.engine.object_root(home), own);
        rig.store
            .put(&ObjPath::from(list), lineage::encode(&[]).into())
            .await
            .unwrap();
    }
}

/// **One missing list among many homes refuses** (Addendum 137 condition 3): forty ancestor
/// homes, every list present but home 23's; the open-path fence fails with
/// `lineage_list_missing` naming home 23. With two missing (5 and 31), it names the smaller.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn one_missing_list_among_many_homes_refuses_the_open() {
    for (label, missing, named) in [
        ("lineage-one-missing", &[23][..], 23),
        ("lineage-two-missing", &[5, 31][..], 5),
    ] {
        let rig = gc_rig(label).await;
        holder(&rig, 1..=40, missing).await;
        let held = crate::topology::fence::hold_until_served(&rig.engine, &empty(), None).await;
        let error = held.expect_err("refused").to_string();
        assert!(
            error.contains("lineage_list_missing") && error.contains(&format!("home {named} ")),
            "{error}"
        );
        rig.engine.begin_close();
    }
}

/// **The refusal names the smallest home without its list, whichever HEAD answers first**
/// (Addendum 137 condition 3): homes 5 and 9 of forty lack their lists, and home 5's HEAD is held
/// by the fault store until every other HEAD has been sent (the last of them waits on all but
/// fifteen answers, home 9's among them), so home 9's absence is seen first; the check still
/// names home 5.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_refusal_names_the_smallest_missing_home_whichever_head_answers_first() {
    use crate::dst::{ObjClass, StoreOp};
    let rig = gc_rig("lineage-late-smallest").await;
    let (smallest, larger, homes) = (5, 9, 40);
    holder(&rig, 1..=homes, &[smallest, larger]).await;
    let late = lineage::reference_list_path(&rig.engine.object_root(smallest), rig.engine.home());
    let class = ObjClass::of(&late);
    let sent_before = rig.fault.count(StoreOp::Get, class);
    let parked = rig.fault.hold_class_under(StoreOp::Get, class, &late, 1);
    // Bounded: a check that never parks home 5's HEAD or sends fewer than every HEAD fails here,
    // by its own message, rather than holding the test or passing without the order it exists for.
    let release = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let progress = || {
            let held = parked.load(Ordering::SeqCst) > 0;
            (held, rig.fault.count(StoreOp::Get, class) - sent_before)
        };
        let (mut held, mut sent) = progress();
        while !(held && sent >= u64::from(homes)) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(1)).await;
            (held, sent) = progress();
        }
        if !(held && sent >= u64::from(homes)) {
            rig.fault.release_hold();
        }
        assert!(
            held && sent >= u64::from(homes),
            "home {smallest}'s HEAD parked: {held}; {sent} of {homes} HEADs sent"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        rig.fault.release_hold();
    };
    let (check, ()) = tokio::join!(rig.engine.lineage_refusal(), release);
    let refusal = check.unwrap().refusal.expect("two lists are missing");
    assert!(
        refusal.contains(&format!("home {smallest} ")),
        "names the smallest missing home, not the first seen: {refusal}"
    );
    rig.engine.begin_close();
}

/// A topology snapshot with no shards: the fence's read finds no intent and serves.
fn empty() -> crate::topology::fence::SnapshotFn {
    use crate::topology::model::{ShardSet, Snapshot};
    Arc::new(|| {
        Some(Arc::new(Snapshot {
            shards: ShardSet {
                version: 1,
                shards: Vec::new(),
                homes: std::collections::BTreeMap::new(),
                leaves: std::collections::BTreeMap::new(),
                next_home: 0,
            },
            etag: None,
            installed_at: None,
        }))
    })
}

/// A store that numbers its requests by round while on: a request's round is one more than the
/// highest round answered before it started, so requests in flight together share a round and a
/// request that waited for another's answer takes the next. Each request takes [`LATENCY`] first
/// (or `slow_ms`, when set), so requests sent together start before any is answered. The deepest
/// round is the critical chain's length in requests; no clock measures it.
#[derive(Debug, Default)]
struct Rounds {
    on: AtomicBool,
    answered: AtomicU64,
    deepest: AtomicU64,
    requests: AtomicU64,
    bytes: AtomicU64,
    slow_ms: AtomicU64,
    heads_in_flight: AtomicU64,
    heads_peak: AtomicU64,
}

const LATENCY: Duration = Duration::from_millis(3);

impl Rounds {
    async fn around<F: std::future::Future>(&self, request: F) -> F::Output {
        if !self.on.load(Ordering::SeqCst) {
            return request.await;
        }
        self.requests.fetch_add(1, Ordering::SeqCst);
        let round = self.answered.load(Ordering::SeqCst) + 1;
        let slow = self.slow_ms.load(Ordering::SeqCst);
        let latency = if slow == 0 {
            LATENCY
        } else {
            Duration::from_millis(slow)
        };
        tokio::time::sleep(latency).await;
        let out = request.await;
        self.answered.fetch_max(round, Ordering::SeqCst);
        self.deepest.fetch_max(round, Ordering::SeqCst);
        out
    }
}

#[derive(Debug)]
struct RoundStore {
    inner: Arc<dyn ObjectStore>,
    rounds: Arc<Rounds>,
}

impl std::fmt::Display for RoundStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RoundStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for RoundStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OsResult<PutResult> {
        let put = self.inner.put_opts(location, payload, opts);
        self.rounds.around(put).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOptions,
    ) -> OsResult<Box<dyn MultipartUpload>> {
        let put = self.inner.put_multipart_opts(location, opts);
        self.rounds.around(put).await
    }

    async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
        let head = options.head && self.rounds.on.load(Ordering::SeqCst);
        if head {
            let now = self.rounds.heads_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.rounds.heads_peak.fetch_max(now, Ordering::SeqCst);
        }
        let got = self
            .rounds
            .around(self.inner.get_opts(location, options))
            .await;
        if head {
            self.rounds.heads_in_flight.fetch_sub(1, Ordering::SeqCst);
        }
        if let Ok(got) = &got
            && self.rounds.on.load(Ordering::SeqCst)
            && !head
        {
            let bytes = got.range.end - got.range.start;
            self.rounds.bytes.fetch_add(bytes, Ordering::SeqCst);
        }
        got
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> futures_util::stream::BoxStream<'static, OsResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> OsResult<ListResult> {
        self.rounds
            .around(self.inner.list_with_delimiter(prefix))
            .await
    }

    async fn copy_opts(&self, from: &ObjPath, to: &ObjPath, opts: CopyOptions) -> OsResult<()> {
        self.rounds
            .around(self.inner.copy_opts(from, to, opts))
            .await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, OsResult<ObjPath>>,
    ) -> futures_util::stream::BoxStream<'static, OsResult<ObjPath>> {
        self.inner.delete_stream(locations)
    }
}

/// A shard log on a [`RoundStore`] holding `rows` `'R'` rows spread over `homes` ancestor homes
/// (`rows / homes` objects each, with a refcount's value), every list present, flushed, and
/// reopened, so the measurement starts from a cold engine.
async fn holder_log(homes: u32, rows: u32) -> (Arc<crate::shard::ShardEngine>, Arc<Rounds>) {
    let rounds = Arc::new(Rounds::default());
    let store: Arc<dyn ObjectStore> = Arc::new(RoundStore {
        inner: Arc::new(object_store::memory::InMemory::new()),
        rounds: rounds.clone(),
    });
    let prefix = unique("lineage-rounds");
    let gap = Duration::from_millis(2);
    let engine = open(store.clone(), &prefix, manual(), 0, gap).await;
    quiet(&engine);
    let own = engine.home();
    let value = crate::spill::gc::encode_refcount(&crate::spill::gc::Refcount {
        live_bytes: 1 << 20,
        live_chunks: 64,
        created_ms: 1_764_000_000_000,
        object_len: 4 << 20,
    });
    let per_home = (rows / homes).max(1);
    let all: Vec<(u32, u64)> = (1..=homes)
        .flat_map(|h| (1..=u64::from(per_home)).map(move |q| (h, q)))
        .collect();
    for chunk in all.chunks(1_000) {
        let mut batch = WriteBatch::new();
        for (home, seq) in chunk {
            batch.put(key(REFCOUNT_TAG, *home, *seq), &value);
        }
        engine.db.write(batch).await.unwrap();
    }
    for home in 1..=homes {
        let list = lineage::reference_list_path(&engine.object_root(home), own);
        let body: PutPayload = lineage::encode(&[]).into();
        store.put(&ObjPath::from(list), body).await.unwrap();
    }
    engine.db.flush().await.unwrap();
    let closed = engine.await_terminated(Duration::from_secs(10)).await;
    assert_eq!(closed, Ok(()), "the holder log closes");
    let engine = open(store, &prefix, manual(), 0, gap).await;
    quiet(&engine);
    (engine, rounds)
}

/// What the open-path fence over [`holder_log`]'s log asked of the store.
#[derive(Debug)]
struct FenceFigures {
    rounds: u64,
    requests: u64,
    bytes: u64,
    heads_peak: u64,
}

/// The open-path fence over [`holder_log`]'s log, measured.
async fn fence_figures(homes: u32, rows: u32) -> FenceFigures {
    let (engine, rounds) = holder_log(homes, rows).await;
    rounds.on.store(true, Ordering::SeqCst);
    let held = crate::topology::fence::hold_until_served(&engine, &empty(), None).await;
    rounds.on.store(false, Ordering::SeqCst);
    assert!(
        matches!(held, Ok(crate::topology::fence::HoldEnd::Served)),
        "{held:?}"
    );
    engine.begin_close();
    FenceFigures {
        rounds: rounds.deepest.load(Ordering::SeqCst),
        requests: rounds.requests.load(Ordering::SeqCst),
        bytes: rounds.bytes.load(Ordering::SeqCst),
        heads_peak: rounds.heads_peak.load(Ordering::SeqCst),
    }
}

/// The rounds the fence may take besides the lists' HEADs and the rows' read-ahead: its `'T'`
/// and intent reads, the `'Y'` read and the three tags' first reads, each a round or two.
const FENCE_ROUNDS: u64 = 8;

/// The fence's store requests besides the lists' HEADs and the rows' GETs: its `'T'` and intent
/// reads, the `'Y'` read, the three tags' first reads (each a block or two), and, since every SST
/// has the filter a scan asks first (`keyspace::filter`), the filter of the SST they read and one
/// for the background read.
const FENCE_REQUESTS: u64 = 26;

/// The `'R'` rows one GET of the tags' read-ahead brings at the least (about 160 KiB at 39 bytes a
/// row; the read-ahead asks for up to 1 MiB at once).
const ROWS_PER_GET: u64 = 4_096;

/// The bytes the fence fetches besides the rows: the `'T'`, `'Y'` and intent reads and the tags'
/// first blocks.
const FENCE_BYTES: u64 = 512 << 10;

/// The bytes one `'R'` row costs at most, key, value and block overhead (the rows arm read 39).
const BYTES_PER_ROW: u64 = 48;

/// **The fence's store rounds grow with the homes over the fan-out, and its requests and bytes
/// with the rows** (Addenda 137, 138 and 146's speed pin), between the engine's placement and its
/// service. The homes axis, 20 and 80 ancestor homes with one `'R'` row each: the critical chain
/// is at most [`FENCE_ROUNDS`] plus one round per [`DETECT_FAN_OUT`] homes, and the lists' HEADs
/// in flight reach [`DETECT_FAN_OUT`] and never pass it. The rows axis, 80 homes with 1 to 100
/// rows each: at most [`FENCE_REQUESTS`] plus one HEAD per home plus one GET per
/// [`ROWS_PER_GET`] rows, and at most [`FENCE_BYTES`] plus [`BYTES_PER_ROW`] a row. Rounds are a
/// property of the code only where the code fixes the batches: the HEADs go out sixteen at a time
/// by the code, the rows' GETs as fast as a reader keeps up with the read-ahead, so on a loaded
/// machine the rows' rounds count CPU time, and the rows axis bounds what is fetched instead.
/// Neither is exact run to run: a background read of the log lands in the window or not (8 to 13
/// requests, about 500 bytes, at every size). The root's 80,000 rows on the leg diag-a114 are a
/// measurement, not an arm (`a138_rows_arm`; 26 rounds under three mutation baselines, 2 to 7
/// alone); the read-ahead that bounds their GETs is pinned with the sentinel scan options
/// (`open_index`'s `the_sentinel_scan_options_are_pinned`, which names this scan). The 8,000-row
/// arm is the one that catches a scan on SlateDB's default options (181 requests against 108); the
/// 800-row arm misses it by 2 or 3 and only when the background read lands, so it does not cover it. Before
/// Addendum 137 the fence grew by one round per home (its HEADs, and its seeks once their blocks
/// were cold).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_fences_rounds_grow_with_the_homes_over_the_fan_out() {
    let fan_out = u64::try_from(DETECT_FAN_OUT).unwrap();
    let mut measured = Vec::new();
    for (homes, rows) in [(20, 20), (80, 80), (80, 800), (80, 8_000)] {
        let figures = fence_figures(homes, rows).await;
        println!("A146 pin: {homes} homes, {rows} 'R' rows: {figures:?}");
        measured.push((homes, rows, figures));
    }
    for (homes, rows, figures) in measured {
        let (homes64, rows64) = (u64::from(homes), u64::from(rows));
        let peak = fan_out.min(homes64);
        assert_eq!(
            figures.heads_peak, peak,
            "{homes} homes: the lists' HEADs in flight at once"
        );
        if rows == homes {
            let bound = FENCE_ROUNDS + homes64.div_ceil(fan_out);
            assert!(
                figures.rounds <= bound,
                "{homes} homes: {} rounds on the critical chain, over {bound}",
                figures.rounds
            );
        }
        let requests = FENCE_REQUESTS + homes64 + rows64.div_ceil(ROWS_PER_GET);
        assert!(
            figures.requests <= requests,
            "{homes} homes, {rows} 'R' rows: {} requests, over {requests}",
            figures.requests
        );
        let bytes = FENCE_BYTES + rows64 * BYTES_PER_ROW;
        assert!(
            figures.bytes <= bytes,
            "{homes} homes, {rows} 'R' rows: {} bytes fetched, over {bytes}",
            figures.bytes
        );
    }
}

/// Addendum 138's rows arm (a measurement, run by name): the three tags' reads alone, cold, at 80
/// homes and 80 to 80,000 `'R'` rows: their rounds on the critical chain, requests, bytes and time
/// at the rig's 20 ms per request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
#[ignore = "a measurement: run by name"]
async fn a138_rows_arm() {
    for rows in [80, 800, 8_000, 80_000] {
        let (engine, rounds) = holder_log(80, rows).await;
        let view = engine.db.snapshot().unwrap();
        rounds.slow_ms.store(20, Ordering::SeqCst);
        rounds.on.store(true, Ordering::SeqCst);
        let started = std::time::Instant::now();
        let tags = read_tags(&*view).await.unwrap();
        let took = started.elapsed();
        rounds.on.store(false, Ordering::SeqCst);
        let read = tags.each_ref().map(|t| t.rows);
        println!(
            "A138 rows={rows} read={read:?} rounds={} requests={} bytes={} ms={:.1} (20 ms per request)",
            rounds.deepest.load(Ordering::SeqCst),
            rounds.requests.load(Ordering::SeqCst),
            rounds.bytes.load(Ordering::SeqCst),
            took.as_secs_f64() * 1e3
        );
        engine.begin_close();
    }
}

/// **A key under a tag too short to name a home hides nothing from the check** (Addendum 138
/// items 3 and 4): a 'R' key of one byte past the tag sorts before every 'R' row, so the seek
/// oracle stops at it and finds none of homes 7 and 8; the check reads past it, finds both,
/// counts the key, and does not refuse for it. This is the named exception to the oracle: no
/// writer makes such a key (`directory::sentinel_key` writes 37 bytes, `gc::release_key` 38).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_key_too_short_to_name_a_home_hides_nothing_and_refuses_nothing() {
    let rig = gc_rig("lineage-short-key").await;
    let db = &rig.engine.db;
    for home in [7, 8] {
        db.put(key(REFCOUNT_TAG, home, 1), b"x").await.unwrap();
        let list = lineage::reference_list_path(&rig.engine.object_root(home), rig.engine.home());
        let body: PutPayload = lineage::encode(&[]).into();
        rig.store.put(&ObjPath::from(list), body).await.unwrap();
    }
    let mut short = crate::spill::runindex::sentinel_prefix(REFCOUNT_TAG);
    short.push(0);
    db.put(&short, b"x").await.unwrap();
    let view = db.snapshot().unwrap();
    assert_eq!(homes_in(&*view).await, [7, 8].into());
    assert_eq!(
        seek_homes(db).await,
        BTreeSet::new(),
        "the oracle stops at it"
    );
    let check = rig.engine.lineage_refusal().await.unwrap();
    assert_eq!((check.refusal, check.unparsed), (None, 1));
    assert_eq!(check.homes, [2, 0, 0], "homes 7 and 8");
    assert_eq!(
        check.rows,
        [3, 0, 0],
        "the rows of homes 7 and 8, and the short key"
    );
    assert_eq!(check.heads, 2, "the lists of homes 7 and 8");
    rig.engine.begin_close();
}

/// **A home at or above `0xFF00_0000` is found where the seek oracle stops short** (a second named
/// exception to the oracle, beside the short key): the seek-per-home form bounded each tag's scan
/// at its prefix ‖ `0xFF`, and a key whose home starts with `0xFF` sorts after that bound. The
/// check reads the tag's whole prefix and finds it. Homes are birth-ordered from 0
/// (`ShardSet::next_home`), so no cell has reached one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_home_at_or_above_ff000000_is_found_where_the_seek_oracle_stops_short() {
    let rig = gc_rig("lineage-blind-home").await;
    let db = &rig.engine.db;
    for home in [7, BLIND, u32::MAX] {
        db.put(key(REFCOUNT_TAG, home, 1), b"x").await.unwrap();
    }
    let view = db.snapshot().unwrap();
    assert_eq!(homes_in(&*view).await, [7, BLIND, u32::MAX].into());
    assert_eq!(
        seek_homes(db).await,
        [7].into(),
        "the oracle's range ends before them"
    );
    rig.engine.begin_close();
}
