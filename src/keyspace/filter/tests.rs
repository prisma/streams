#![cfg(test)]
//! What the shard log's filter answers, key shape by key shape, and what a scan of an entity an
//! SST does not hold costs.

use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::TryStreamExt;
use object_store::ObjectStoreExt;
use slatedb::config::{FlushOptions, FlushType, Settings};
use slatedb::{
    BloomFilterPolicy, Filter, FilterPolicy, FilterQuery, PrefixExtractor, RowEntry, ValueDeletable,
};

use super::{BITS_PER_KEY, Head, NAME, ShardFilterPolicy, head_len};

use crate::config::validation::shard_settings;
use crate::config::{CliArgs, MapEnvironment, ServerConfig};
use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
use crate::keyspace::{QUEUE_TAG, SENTINEL, STREAM, db_builder};

/// Entity `i`'s hash: `i` leads, so the odd entities' keys sort between the even ones'.
fn entity(i: u8) -> [u8; 16] {
    let mut hash = [i ^ 0x5A; 16];
    hash[0] = i;
    hash
}

/// A row key: `head ‖ family ‖ sub ‖ n`.
fn row(head: &[u8; 16], family: u8, sub: u8, n: u8) -> Vec<u8> {
    [&head[..], &[family, sub, n]].concat()
}

/// The filter of an SST holding `keys`, as built and as a reader has it: encoded, decoded, and
/// clamped for the block cache.
fn filters_of(keys: &BTreeSet<Vec<u8>>) -> [Arc<dyn Filter>; 3] {
    let policy = ShardFilterPolicy::new(10);
    let mut builder = policy.builder();
    for key in keys {
        builder.add_entry(&RowEntry {
            key: Bytes::from(key.clone()),
            value: ValueDeletable::Tombstone,
            seq: 1,
            create_ts: None,
            expire_ts: None,
        });
    }
    let built = builder.build();
    let mut encoded = Vec::new();
    built.encode(&mut encoded);
    let decoded = policy.decode(&encoded);
    let clamped = decoded.clamp_allocated_size();
    [built, decoded, clamped]
}

fn point(key: &[u8]) -> FilterQuery {
    FilterQuery::point(Bytes::copy_from_slice(key))
}

fn prefix(bytes: &[u8]) -> FilterQuery {
    FilterQuery::prefix(Bytes::copy_from_slice(bytes))
}

fn range(lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> FilterQuery {
    FilterQuery::range(
        lower.map(Bytes::copy_from_slice),
        upper.map(Bytes::copy_from_slice),
    )
}

/// The tables stored under the log at `path`: how many, how many of them name this filter, and how
/// many SlateDB's default one. A table names each filter it holds after the name's length.
pub(crate) async fn tables_by_filter(
    store: &dyn object_store::ObjectStore,
    path: &str,
) -> (usize, usize, usize) {
    let own = object_store::path::Path::from(format!("{path}/compacted"));
    let listed: Vec<_> = store.list(Some(&own)).try_collect().await.unwrap();
    let default = BloomFilterPolicy::new(BITS_PER_KEY);
    let mut named = [0; 2];
    for table in &listed {
        let raw = store.get(&table.location).await.unwrap();
        let raw = raw.bytes().await.unwrap();
        for (count, name) in named.iter_mut().zip([NAME, default.name()]) {
            let length = u16::try_from(name.len()).unwrap().to_be_bytes();
            let entry = [&length[..], name.as_bytes()].concat();
            *count += usize::from(raw.windows(entry.len()).any(|at| at == entry));
        }
    }
    (listed.len(), named[0], named[1])
}

/// A row leads with its entity's hash, or with the sentinel and its tag; a key too short for
/// either has no head.
#[test]
fn a_key_is_filtered_by_its_entity_or_by_its_sentinel_tag() {
    assert_eq!(head_len(b""), None);
    assert_eq!(head_len(b"stream-0001/tail"), Some(16), "sixteen bytes");
    assert_eq!(head_len(b"stream-0001/tai"), None, "fifteen");
    assert_eq!(head_len(&row(&entity(7), STREAM, b'J', 0)), Some(16));
    assert_eq!(head_len(&SENTINEL[..15]), None);
    assert_eq!(head_len(&SENTINEL), None, "the bare sentinel has no tag");
    assert_eq!(head_len(&[0xFF; 17]), Some(17));
    assert_eq!(head_len(&row(&SENTINEL, b'K', 0, 0)), Some(17));
    let mut last = SENTINEL;
    last[15] = 0xFE;
    assert_eq!(head_len(&row(&last, b'K', 0, 0)), Some(16), "no sentinel");
}

/// Keys of every shape the log or its tests hold, at the edges where one shape meets the next.
fn shapes() -> Vec<Vec<u8>> {
    let (low, high) = ([0; 16], {
        let mut hash = SENTINEL;
        hash[15] = 0xFE;
        hash
    });
    let mut keys = vec![b"a".to_vec(), vec![0; 15], vec![0xFF; 15]];
    for head in [low, entity(7), entity(8), high, SENTINEL] {
        keys.push(head.to_vec());
        keys.push([&head[..], &[0]].concat());
        keys.push([&head[..], b"Q"].concat());
        keys.push(row(&head, QUEUE_TAG, b'a', 0));
        keys.push(row(&head, QUEUE_TAG, b'b', 0));
        keys.push([&head[..], &[0xFF; 3]].concat());
    }
    keys
}

/// **No false negative.** For a filter of any one key of `shapes`, every query the key answers is
/// answered `true`: the key itself, each of its prefixes, and each range of `shapes`' bounds,
/// included, excluded or absent, that holds it.
#[test]
fn a_filter_never_rules_out_a_key_it_holds() {
    let shapes = shapes();
    let bounds: Vec<Bound<&[u8]>> = shapes
        .iter()
        .flat_map(|key| [Bound::Included(&key[..]), Bound::Excluded(&key[..])])
        .chain([Bound::Unbounded])
        .collect();
    let mut asked = 0;
    for key in &shapes {
        let filters = filters_of(&BTreeSet::from([key.clone()]));
        let ranges = bounds
            .iter()
            .flat_map(|lower| bounds.iter().map(move |upper| (*lower, *upper)))
            .filter(|bounds| std::ops::RangeBounds::<[u8]>::contains(bounds, &key[..]))
            .map(|(lower, upper)| range(lower, upper));
        let prefixes = (0..=key.len()).map(|n| prefix(&key[..n]));
        for query in ranges.chain(prefixes).chain([point(key)]) {
            asked += 1;
            for filter in &filters {
                assert!(filter.might_match(&query), "{key:?} against {query:?}");
            }
        }
    }
    assert!(asked > 10_000, "{asked} queries");
}

/// Of a thousand entities an SST does not hold, a prefix scan and a range scan of each are ruled
/// out but for the bloom filter's false positives, about one in a hundred; so is a point read of
/// a key it does not hold of an entity it does.
#[test]
fn an_absent_entity_or_key_is_ruled_out() {
    let hash = |i: u16, side: u8| {
        let mut hash = [side; 16];
        hash[..2].copy_from_slice(&i.to_be_bytes());
        hash
    };
    let keys = (0..1_000)
        .flat_map(|i| (0..3).map(move |n| row(&hash(i, 1), QUEUE_TAG, b'a', n)))
        .collect();
    for filter in filters_of(&keys) {
        let passed = |query: &dyn Fn(u16) -> FilterQuery| {
            (0..1_000)
                .filter(|i| filter.might_match(&query(*i)))
                .count()
        };
        let by_prefix = passed(&|i| prefix(&hash(i, 2)));
        let by_family = passed(&|i| prefix(&row(&hash(i, 2), QUEUE_TAG, b'a', 0)));
        let by_range = passed(&|i| {
            let (from, to) = (hash(i, 2), row(&hash(i, 2), QUEUE_TAG, b'b', 0));
            range(Bound::Included(&from), Bound::Excluded(&to))
        });
        let by_point = passed(&|i| point(&row(&hash(i, 1), QUEUE_TAG, b'a', 9)));
        assert!(by_prefix < 30, "{by_prefix} of 1,000 prefixes");
        assert_eq!((by_family, by_range), (by_prefix, by_prefix), "one probe");
        assert!(by_point < 30, "{by_point} of 1,000 points");
    }
}

/// Every pair of bounds that names one entity twice rules out an absent one, and every other
/// range is read: its bounds name two entities, none, or a sentinel tag.
#[test]
fn only_a_range_within_one_entity_is_answered() {
    let filters = filters_of(&BTreeSet::from([row(&entity(1), STREAM, b't', 0)]));
    let (from, to) = (
        row(&entity(7), QUEUE_TAG, b'a', 0),
        row(&entity(7), QUEUE_TAG, b'b', 0),
    );
    let (from, to, bare) = (&from[..], &to[..], &entity(7)[..]);
    let next = entity(8);
    let (tag, tag_end) = (row(&SENTINEL, b'N', 0, 0), row(&SENTINEL, b'N', 9, 0));
    for filter in filters {
        let answer = |lower, upper| filter.might_match(&range(lower, upper));
        for lower in [
            Bound::Included(from),
            Bound::Excluded(from),
            Bound::Included(bare),
        ] {
            assert!(!answer(lower, Bound::Included(to)), "{lower:?}");
            assert!(!answer(lower, Bound::Excluded(to)), "{lower:?}");
            assert!(answer(lower, Bound::Unbounded), "{lower:?}..");
            assert!(answer(lower, Bound::Excluded(&next)), "{lower:?}..next");
        }
        assert!(answer(Bound::Unbounded, Bound::Included(to)));
        assert!(answer(Bound::Included(&bare[..15]), Bound::Included(to)));
        assert!(answer(Bound::Included(&tag), Bound::Excluded(&tag_end)));
        assert!(!filter.might_match(&prefix(bare)), "the entity is absent");
    }
}

/// A sentinel family's prefix scan is ruled out where the SST holds other families' rows only.
#[test]
fn an_absent_sentinel_family_is_ruled_out() {
    let held = *b"KRY";
    let keys = held.map(|tag| row(&SENTINEL, tag, 0, 1)).into();
    for filter in filters_of(&keys) {
        let passed: Vec<u8> = (b'A'..=b'Z')
            .filter(|tag| filter.might_match(&prefix(&[&SENTINEL[..], &[*tag]].concat())))
            .collect();
        assert!(held.iter().all(|tag| passed.contains(tag)));
        assert!(passed.len() < 8, "{passed:?} of twenty-six");
        assert!(filter.might_match(&prefix(&SENTINEL)), "every family");
    }
}

/// What SlateDB is told of the policy: its name, that it answers prefixes and ranges, and the
/// bloom filter's own size.
#[test]
fn the_policy_names_itself_and_answers_prefixes_and_ranges() {
    let policy = ShardFilterPolicy::new(10);
    let given: Vec<_> = super::policies()
        .iter()
        .map(|p| (p.name().to_owned(), p.estimate_size(1_000)))
        .collect();
    assert_eq!(given, [("streams_entity_bf_v1".to_owned(), 1_252)]);
    assert_eq!(policy.name(), "streams_entity_bf_v1");
    assert_eq!(NAME, "streams_entity_bf_v1");
    assert_eq!(Head.name(), "entity");
    assert!(policy.supports_prefix_queries());
    assert!(policy.supports_range_queries());
    let bloom = BloomFilterPolicy::new(10);
    assert_eq!(policy.estimate_size(1_000), bloom.estimate_size(1_000));
    assert_eq!(policy.estimate_size(1_000), 1_252);
    let keys = (0..99).map(|n| row(&entity(7), STREAM, 0, n)).collect();
    for filter in filters_of(&keys) {
        assert_eq!(filter.size(), 125, "a hundred hashes of ten bits");
    }
}

async fn rows(mut scan: slatedb::DbIterator) -> usize {
    let mut n = 0;
    while scan.next().await.unwrap().is_some() {
        n += 1;
    }
    n
}

/// **A scan of a stream or queue an SST does not hold reads no block of it.** The production
/// settings and builder write fifty entities, four hundred rows, to one L0 SST; the log is opened
/// again on an empty block cache. Once one scan has loaded the SST's filter, a prefix scan and a
/// range scan of each of the fifty entities between them ask the store for nothing, while every
/// entity the SST holds still answers all its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_scan_of_an_absent_entity_reads_no_block_of_a_small_sst() {
    let cli = <CliArgs as clap::Parser>::parse_from([
        "streams-slate",
        "--s3-endpoint",
        "http://127.0.0.1:1",
    ]);
    let config = ServerConfig::load(cli, &MapEnvironment::empty());
    let store = FaultStore::uniform(
        Arc::new(object_store::memory::InMemory::new()),
        0xF117E,
        FaultPlan::CLEAN,
    );
    let open = || {
        let settings = Settings {
            compactor_options: None,
            garbage_collector_options: None,
            ..shard_settings(&config.cli, &config.engine)
        };
        db_builder("filter/shard", store.clone())
            .with_settings(settings)
            .build()
    };
    let db = open().await.unwrap();
    let mut batch = slatedb::WriteBatch::new();
    for i in (0..100).step_by(2) {
        for n in 0..4 {
            batch.put(row(&entity(i), STREAM, b'J', n), [i; 200]);
            batch.put(row(&entity(i), QUEUE_TAG, b'a', n), [i; 200]);
        }
    }
    db.write(batch).await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    db.close().await.unwrap();

    let db = open().await.unwrap();
    assert_eq!(db.manifest().l0().len(), 1, "one SST");
    let worker = config.engine.compactor_options().worker.unwrap();
    assert_eq!(worker.min_filter_keys, 0, "a compacted SST has its filter");
    let options = crate::native_queue::scan_options();
    let scans = async |i: u8| {
        let family = [&entity(i)[..], &[STREAM, b'J']].concat();
        let by_prefix = db.scan_prefix_with_options(family, .., &options).await;
        let (from, to) = (
            [&entity(i)[..], &[QUEUE_TAG, b'a']].concat(),
            [&entity(i)[..], &[QUEUE_TAG, b'b']].concat(),
        );
        let by_range = db.scan_with_options(from..to, &options).await;
        (
            rows(by_prefix.unwrap()).await,
            rows(by_range.unwrap()).await,
        )
    };
    let gets = || store.count(StoreOp::Get, ObjClass::Sst);
    let opened = gets();
    assert_eq!(scans(0).await, (4, 4));
    assert!(gets() > opened, "the first scans read the store");
    let before = gets();
    for absent in (1..100).step_by(2) {
        assert_eq!(scans(absent).await, (0, 0), "entity {absent}");
    }
    assert_eq!(gets() - before, 0, "SST GETs of a hundred absent scans");
    for present in (0..100).step_by(2) {
        assert_eq!(scans(present).await, (4, 4), "entity {present}");
    }
    db.close().await.unwrap();
}
