//! The shard log's SST filter: a bloom filter that answers for an entity as well as for a key.
//!
//! Every per-entity key leads with its entity's hash, and most of what a shard reads of its log is
//! one stream's or queue's rows: a prefix scan of a family, or a range inside one. SlateDB's
//! default filter hashes whole keys, so it skips an SST for a point read only, and such a scan
//! reads the index and a block of every SST whose key span holds the hash. This filter also hashes
//! the head each key leads with, once per distinct head in an SST:
//!
//! - an entity's key: its sixteen-byte hash;
//! - a sentinel row: the sentinel and its tag, seventeen bytes;
//! - a shorter key, or the bare sentinel: no head, whole key alone.
//!
//! A scan is answered by its head when every key it can yield leads with that head. For a prefix
//! that is any prefix at least as long as its head. For a range it is two bounds with the same
//! entity hash, whichever are excluded: a key sorted between two keys that share their first
//! sixteen bytes shares them too. Every other scan is not answered, and reads the SST.

use std::ops::Bound;
use std::sync::Arc;

use bytes::{BufMut, Bytes};
use slatedb::{
    BloomFilterPolicy, Filter, FilterBuilder, FilterPolicy, FilterQuery, FilterTarget,
    PrefixExtractor, PrefixTarget, RowEntry,
};

use super::SENTINEL;

/// The policy's name in every SST it writes. It names what is hashed: a change to `head_len` or
/// to the hash is a new name, so a reader never probes a filter built by other rules.
pub(crate) const NAME: &str = "streams_entity_bf_v1";
/// The filter's bits per hash (SlateDB's default): about one false positive in a hundred.
pub(crate) const BITS_PER_KEY: u32 = 10;

/// The bytes of an entity's hash, or of the sentinel.
const HASH: usize = 16;

/// The length of the head `key` is filtered by (the module's rules); `None` when it has none.
/// It depends on the head's own bytes alone, so every key extending a head has that head.
fn head_len(key: &[u8]) -> Option<usize> {
    let hash = key.first_chunk::<HASH>()?;
    if *hash != SENTINEL {
        return Some(HASH);
    }
    (key.len() > HASH).then_some(HASH + 1)
}

/// `head_len` as the bloom filter's prefix extractor.
struct Head;

impl PrefixExtractor for Head {
    fn name(&self) -> &str {
        "entity"
    }

    fn prefix_len(&self, target: &PrefixTarget) -> Option<usize> {
        match target {
            PrefixTarget::Point(bytes) | PrefixTarget::Prefix(bytes) => head_len(bytes),
        }
    }
}

/// The entity hash `bound` leads with, if it is a key of one.
fn entity_of(bound: &Bound<Bytes>) -> Option<&[u8; HASH]> {
    match bound {
        Bound::Included(key) | Bound::Excluded(key) => {
            key.first_chunk().filter(|hash| **hash != SENTINEL)
        }
        Bound::Unbounded => None,
    }
}

/// The one entity a range can yield keys of, if its bounds prove one.
fn entity_between<'a>(lower: &'a Bound<Bytes>, upper: &'a Bound<Bytes>) -> Option<&'a [u8; HASH]> {
    entity_of(lower).filter(|entity| entity_of(upper) == Some(*entity))
}

/// The shard log's filter policy.
pub(crate) struct ShardFilterPolicy(BloomFilterPolicy);

impl ShardFilterPolicy {
    pub(crate) fn new(bits_per_key: u32) -> Self {
        Self(BloomFilterPolicy::new(bits_per_key).with_prefix_extractor(Arc::new(Head)))
    }
}

/// The policies a shard log's tables are written with: a clone's seed table takes them here, as
/// `db_builder` gives its log's the same one.
pub(crate) fn policies() -> Vec<Arc<dyn FilterPolicy>> {
    vec![Arc::new(ShardFilterPolicy::new(BITS_PER_KEY))]
}

impl FilterPolicy for ShardFilterPolicy {
    fn name(&self) -> &str {
        NAME
    }

    fn builder(&self) -> Box<dyn FilterBuilder> {
        Box::new(EntityFilterBuilder(self.0.builder()))
    }

    fn decode(&self, data: &[u8]) -> Arc<dyn Filter> {
        Arc::new(EntityFilter(self.0.decode(data)))
    }

    fn estimate_size(&self, num_keys: usize) -> usize {
        self.0.estimate_size(num_keys)
    }

    fn supports_range_queries(&self) -> bool {
        true
    }
}

struct EntityFilterBuilder(Box<dyn FilterBuilder>);

impl FilterBuilder for EntityFilterBuilder {
    fn add_entry(&mut self, entry: &RowEntry) {
        self.0.add_entry(entry);
    }

    fn build(&mut self) -> Arc<dyn Filter> {
        Arc::new(EntityFilter(self.0.build()))
    }
}

/// The bloom filter, which answers points and prefixes itself; a range is asked as the prefix of
/// the one entity it lies in.
struct EntityFilter(Arc<dyn Filter>);

impl Filter for EntityFilter {
    fn might_match(&self, query: &FilterQuery) -> bool {
        let FilterTarget::Range { lower, upper } = &query.target else {
            return self.0.might_match(query);
        };
        entity_between(lower, upper).is_none_or(|entity| {
            let entity = Bytes::copy_from_slice(entity);
            self.0.might_match(&FilterQuery::prefix(entity))
        })
    }

    fn encode(&self, writer: &mut dyn BufMut) {
        self.0.encode(writer);
    }

    fn size(&self) -> usize {
        self.0.size()
    }

    fn clamp_allocated_size(&self) -> Arc<dyn Filter> {
        Arc::new(Self(self.0.clamp_allocated_size()))
    }
}

#[cfg(test)]
pub(crate) mod tests;
