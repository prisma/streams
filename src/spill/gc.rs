//! Physical reclamation's rows and rules (layout 6, DESIGN-6A §2.5,
//! package 6): what the shard log records about each stored object's
//! references, and which of a stream's index entries are its live chunks.
//! The engine's side (the refcount lock, reader pins, the purge, the
//! garbage deletes and the orphan sweep) is `shard::seal::gc`.
//!
//! Rows, all under the sentinel (`0xFF×16 ‖ tag ‖ ...`):
//! - `'R' ‖ home BE ‖ epoch BE ‖ seq BE`, one per segment object with a live chunk →
//!   `ver:u8=1 live_bytes:varint live_chunks:varint created_ms:varint
//!   object_len:varint`. `live_bytes` sums the encoded lengths of the
//!   object's unreclaimed chunks (the unit a directory entry carries, so a
//!   decrement is exact).
//! - `'G' ‖ epoch BE ‖ seq BE`, one per object of this shard's own home
//!   awaiting its DELETE (no other home's object is ever this shard's
//!   garbage, so the key carries no home) → `ver:u8=1 kind:u8
//!   object_len:varint due_ms:varint`, written in the batch that removed the
//!   object's last reference.
//! - `'H' ‖ hash[16]`, one per dead stream → `ver:u8=1 state:u8
//!   not_before_ms:varint head:varint reclaimed:varint`: every chunk of the
//!   stream ending below `head` is dead; every dead chunk starting below
//!   `reclaimed` was decremented already.
//! - `'L' ‖ kind:u8` → the orphan sweep's LIST cursor for that prefix.
//! - `'E' ‖ home BE ‖ kind:u8 ‖ epoch BE ‖ seq BE`, one per object of another
//!   home (an ancestor's) whose last reference here is gone, until the
//!   collector logs its release under that home (S6-DESIGN §3.2) → `ver:u8=1
//!   object_len:varint zero_ms:varint due_ms:varint`. Never garbage: only the
//!   ancestor's lineage sweeper deletes it (L1).

// S6's merge is its caller (S6-DESIGN §7.3).
pub(crate) mod merge;
#[cfg(kani)]
mod proofs;
// S4's split is its caller (S6's merge sums the same type) (S3a §2.8).
pub(crate) mod recompute;

use crate::crypto_page::{get_varint, put_varint};
use crate::spill::directory::{DirEntry, REFCOUNT_TAG, sentinel_key};
use crate::spill::object::ObjectId;
use crate::spill::runindex::tiling::{Span, drop_covered, sort_for_drop};

pub(crate) const GARBAGE_TAG: u8 = crate::keyspace::tag::GARBAGE;
pub(crate) const HEAD_TAG: u8 = crate::keyspace::tag::HEAD;
pub(crate) const SWEEP_TAG: u8 = crate::keyspace::tag::CURSOR;
pub(crate) const RELEASE_TAG: u8 = crate::keyspace::tag::RELEASE;
const VERSION: u8 = 1;

/// A segment object's unreclaimed chunks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Refcount {
    pub(crate) live_bytes: u64,
    pub(crate) live_chunks: u64,
    pub(crate) created_ms: u64,
    pub(crate) object_len: u64,
}

pub(crate) fn refcount_key(id: ObjectId) -> Vec<u8> {
    sentinel_key(REFCOUNT_TAG, id)
}

/// One object's `'R'` rows of a merge's two sources as the merged leaf's (S6-DESIGN §7.3, L2):
/// the chunks and bytes summed, the earlier creation, the one length. `None` when the two name
/// the object with different lengths, or a sum would overflow (a wrapped count would release the
/// object early). KANI-108 proves it over every input.
pub(crate) fn merged_refcount(a: Refcount, b: Refcount) -> Option<Refcount> {
    if a.object_len != b.object_len {
        return None;
    }
    Some(Refcount {
        live_bytes: a.live_bytes.checked_add(b.live_bytes)?,
        live_chunks: a.live_chunks.checked_add(b.live_chunks)?,
        created_ms: a.created_ms.min(b.created_ms),
        object_len: a.object_len,
    })
}

pub(crate) fn encode_refcount(r: &Refcount) -> Vec<u8> {
    let mut v = vec![VERSION];
    for n in [r.live_bytes, r.live_chunks, r.created_ms, r.object_len] {
        put_varint(&mut v, n);
    }
    v
}

pub(crate) fn decode_refcount(raw: &[u8]) -> Option<Refcount> {
    let (&ver, mut input) = raw.split_first()?;
    let mut next = || get_varint(&mut input);
    let r = Refcount {
        live_bytes: next()?,
        live_chunks: next()?,
        created_ms: next()?,
        object_len: next()?,
    };
    let valid = ver == VERSION && r.live_chunks > 0 && r.live_bytes <= r.object_len;
    (valid && input.is_empty()).then_some(r)
}

/// Which store prefix an object lives under.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum ObjectKind {
    /// `hseg/`: a seal's or a consolidation's segment object.
    Segment,
    /// `ridx/`: a fold's or a merge's run-index object.
    RunIndex,
}

impl ObjectKind {
    pub(crate) const ALL: [Self; 2] = [Self::Segment, Self::RunIndex];

    pub(crate) fn byte(self) -> u8 {
        match self {
            Self::Segment => 0,
            Self::RunIndex => 1,
        }
    }

    pub(crate) fn of(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Segment),
            1 => Some(Self::RunIndex),
            _ => None,
        }
    }

    /// The store directory under the shard's path.
    pub(crate) fn dir(self) -> &'static str {
        match self {
            Self::Segment => "hseg",
            Self::RunIndex => "ridx",
        }
    }
}

/// An object whose last reference is gone, deleted once `due_ms` passed
/// and no read that may hold it is running.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Garbage {
    pub(crate) kind: ObjectKind,
    pub(crate) object_len: u64,
    pub(crate) due_ms: u64,
}

/// `'G'`'s key: an own object's epoch and seq, without its home.
pub(crate) fn garbage_key(id: ObjectId) -> Vec<u8> {
    let mut k = crate::spill::runindex::sentinel_prefix(GARBAGE_TAG);
    k.extend_from_slice(&id.epoch.to_be_bytes());
    k.extend_from_slice(&id.seq.to_be_bytes());
    k
}

/// The own object of `home` a `'G'` key names (`garbage_key`'s inverse).
pub(crate) fn parse_garbage_key(home: u32, key: &[u8]) -> Option<ObjectId> {
    let rest = key.strip_prefix(&crate::spill::runindex::sentinel_prefix(GARBAGE_TAG)[..])?;
    let (epoch, seq) = rest.split_first_chunk::<8>()?;
    Some(ObjectId {
        home,
        epoch: u64::from_be_bytes(*epoch),
        seq: u64::from_be_bytes(seq.try_into().ok()?),
    })
}

pub(crate) fn encode_garbage(g: &Garbage) -> Vec<u8> {
    let mut v = vec![VERSION, g.kind.byte()];
    put_varint(&mut v, g.object_len);
    put_varint(&mut v, g.due_ms);
    v
}

pub(crate) fn decode_garbage(raw: &[u8]) -> Option<Garbage> {
    let (&[ver, kind], mut input) = raw.split_first_chunk::<2>()?;
    let g = Garbage {
        kind: ObjectKind::of(kind)?,
        object_len: get_varint(&mut input)?,
        due_ms: get_varint(&mut input)?,
    };
    (ver == VERSION && input.is_empty()).then_some(g)
}

/// An ancestor object this shard no longer references, awaiting its logged
/// release once `due_ms` passed and no read that may hold it is running.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Release {
    pub(crate) object_len: u64,
    /// When the last reference went (wall clock, for the operator's age).
    pub(crate) zero_ms: u64,
    pub(crate) due_ms: u64,
}

/// `'E'`'s key: the object's home first, so one home's pending releases are
/// one prefix (`release_prefix`).
pub(crate) fn release_key(kind: ObjectKind, id: ObjectId) -> Vec<u8> {
    let mut k = release_prefix(id.home);
    k.push(kind.byte());
    k.extend_from_slice(&id.epoch.to_be_bytes());
    k.extend_from_slice(&id.seq.to_be_bytes());
    k
}

/// The prefix of every `'E'` row of `home`'s objects.
pub(crate) fn release_prefix(home: u32) -> Vec<u8> {
    let mut k = crate::spill::runindex::sentinel_prefix(RELEASE_TAG);
    k.extend_from_slice(&home.to_be_bytes());
    k
}

/// The object an `'E'` key names (`release_key`'s inverse).
pub(crate) fn parse_release_key(key: &[u8]) -> Option<(ObjectKind, ObjectId)> {
    let rest = key.strip_prefix(&crate::spill::runindex::sentinel_prefix(RELEASE_TAG)[..])?;
    let (home, rest) = rest.split_first_chunk::<4>()?;
    let (&kind, rest) = rest.split_first()?;
    let (epoch, seq) = rest.split_first_chunk::<8>()?;
    let id = ObjectId {
        home: u32::from_be_bytes(*home),
        epoch: u64::from_be_bytes(*epoch),
        seq: u64::from_be_bytes(seq.try_into().ok()?),
    };
    Some((ObjectKind::of(kind)?, id))
}

pub(crate) fn encode_release(r: &Release) -> Vec<u8> {
    let mut v = vec![VERSION];
    for n in [r.object_len, r.zero_ms, r.due_ms] {
        put_varint(&mut v, n);
    }
    v
}

pub(crate) fn decode_release(raw: &[u8]) -> Option<Release> {
    let (&ver, mut input) = raw.split_first()?;
    let mut next = || get_varint(&mut input);
    let r = Release {
        object_len: next()?,
        zero_ms: next()?,
        due_ms: next()?,
    };
    (ver == VERSION && input.is_empty()).then_some(r)
}

/// Where a dead stream's purge stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HeadState {
    /// The purge was asked for; it runs once `not_before_ms` passed.
    Requested,
    /// The stream's tail and pending rows are gone; `head` was its next
    /// offset then.
    Purged,
    /// A live queue's trim (S3b-DESIGN §7.3): `head` is the frontier the
    /// last trim pass read, and the chunks below `reclaimed` and inside the
    /// queue's released intervals are decremented. No purge acts on it
    /// until a purge is requested, which keeps `reclaimed`.
    Trimming,
}

/// A dead stream's reclamation state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Head {
    pub(crate) state: HeadState,
    pub(crate) not_before_ms: u64,
    /// Every chunk ending below it is dead.
    pub(crate) head: u64,
    /// Every dead chunk starting below it was decremented; at most `head`.
    pub(crate) reclaimed: u64,
}

impl Head {
    pub(crate) fn requested(not_before_ms: u64) -> Self {
        Self {
            state: HeadState::Requested,
            not_before_ms,
            head: 0,
            reclaimed: 0,
        }
    }

    /// A queue's trim state: what its last pass read and released.
    pub(crate) fn trimming(head: u64, reclaimed: u64) -> Self {
        Self {
            state: HeadState::Trimming,
            not_before_ms: 0,
            head,
            reclaimed,
        }
    }

    /// Whether dead chunks wait for their decrements.
    pub(crate) fn owes(&self) -> bool {
        self.reclaimed < self.head
    }
}

/// `0xFF×16 ‖ 'H' ‖ hash`.
pub(crate) fn head_key(hash: &[u8; 16]) -> Vec<u8> {
    let mut k = crate::keyspace::SENTINEL.to_vec();
    k.push(HEAD_TAG);
    k.extend_from_slice(hash);
    k
}

/// The stream a head key names.
pub(crate) fn parse_head_key(key: &[u8]) -> Option<[u8; 16]> {
    let rest = key.strip_prefix(&crate::keyspace::SENTINEL[..])?;
    let (&tag, hash) = rest.split_first()?;
    (tag == HEAD_TAG).then_some(())?;
    hash.try_into().ok()
}

pub(crate) fn encode_head(h: &Head) -> Vec<u8> {
    let state = match h.state {
        HeadState::Requested => 0,
        HeadState::Purged => 1,
        HeadState::Trimming => 2,
    };
    let mut v = vec![VERSION, state];
    for n in [h.not_before_ms, h.head, h.reclaimed] {
        put_varint(&mut v, n);
    }
    v
}

pub(crate) fn decode_head(raw: &[u8]) -> Option<Head> {
    let (&[ver, state], mut input) = raw.split_first_chunk::<2>()?;
    let state = match state {
        0 => HeadState::Requested,
        1 => HeadState::Purged,
        2 => HeadState::Trimming,
        _ => return None,
    };
    let mut next = || get_varint(&mut input);
    let h = Head {
        state,
        not_before_ms: next()?,
        head: next()?,
        reclaimed: next()?,
    };
    let valid = ver == VERSION && h.reclaimed <= h.head;
    (valid && input.is_empty()).then_some(h)
}

/// `0xFF×16 ‖ 'L' ‖ kind`: the orphan sweep's cursor for `kind`.
pub(crate) fn sweep_key(kind: ObjectKind) -> Vec<u8> {
    let mut k = crate::keyspace::SENTINEL.to_vec();
    k.push(SWEEP_TAG);
    k.push(kind.byte());
    k
}

/// The live chunks among a stream's index entries (the directory's and
/// every live run-index object's): equal entries counted once, every entry
/// another contains dropped (a consolidated chunk supersedes the chunks it
/// copied), and of two chunks of one span the newer object's kept (a
/// cleaner's copy supersedes its original, `seal::gc::clean`). Two chunks
/// of one span in one object are not a state any writer makes: an error.
pub(crate) fn live_entries<E: IndexChunk>(mut entries: Vec<E>) -> Result<Vec<E>, String> {
    sort_for_drop(&mut entries, span_of);
    let mut distinct: Vec<E> = Vec::with_capacity(entries.len());
    for e in entries {
        match distinct.last() {
            Some(prev) if (prev.first(), prev.last()) == (e.first(), e.last()) => {
                // Sorted newest first: `prev` is the copy, or `e` itself.
                if prev.object() == e.object() && prev.chunk_off() != e.chunk_off() {
                    return Err(format!(
                        "two chunks hold [{}, {}]: {:?} and {:?}",
                        e.first(),
                        e.last(),
                        prev.object(),
                        e.object()
                    ));
                }
            }
            _ => distinct.push(e),
        }
    }
    let spans: Vec<Span> = distinct.iter().map(span_of).collect();
    let keep = drop_covered(&spans);
    let mut keep = keep.into_iter().peekable();
    Ok(distinct
        .into_iter()
        .enumerate()
        .filter(|(i, _)| keep.next_if_eq(i).is_some())
        .map(|(_, e)| e)
        .collect())
}

fn span_of<E: IndexChunk>(e: &E) -> Span {
    Span {
        first: e.first(),
        last: e.last(),
        rank: crate::spill::runindex::tiling::rank_of(e.object()),
    }
}

/// What [`live_entries`] and `recompute` read of an index entry: the object its chunk is in, the
/// chunk's offset and length there, and the offsets it spans. A decoded [`DirEntry`] is one; a split's plan reads a slimmer
/// one (`topology::split::stream`, GATE-DECISION-s22-join-2026-11-20 Addendum 133), the same rule.
pub(crate) trait IndexChunk {
    fn object(&self) -> ObjectId;
    fn chunk_off(&self) -> u64;
    fn chunk_len(&self) -> u32;
    fn first(&self) -> u64;
    fn last(&self) -> u64;
}

impl IndexChunk for DirEntry {
    fn object(&self) -> ObjectId {
        self.object
    }
    fn chunk_off(&self) -> u64 {
        self.chunk_off
    }
    fn chunk_len(&self) -> u32 {
        self.chunk_len
    }
    fn first(&self) -> u64 {
        self.first
    }
    fn last(&self) -> u64 {
        self.last
    }
}

/// Decrements per object: (bytes, chunks).
pub(crate) type Decrements = std::collections::BTreeMap<ObjectId, (u64, u64)>;

/// Add one chunk's decrement.
pub(crate) fn decrement(d: &mut Decrements, e: &DirEntry) {
    let slot = d.entry(e.object).or_default();
    slot.0 += u64::from(e.chunk_len);
    slot.1 += 1;
}

/// `r` less `by`; `None` when it would go below zero (a decrement the
/// object never counted).
pub(crate) fn less(r: Refcount, by: (u64, u64)) -> Option<Refcount> {
    Some(Refcount {
        live_bytes: r.live_bytes.checked_sub(by.0)?,
        live_chunks: r.live_chunks.checked_sub(by.1)?,
        ..r
    })
}
