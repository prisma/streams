//! A stream's locator row (`hash ‖ 'S' ‖ 'J' ‖ last ‖ object`): one a run of
//! the stream in a run-index object, found independently of the shard's
//! pointer snapshot. It says where the run lies in the object, and holds the
//! run itself when it is small ([`inlined`]): a stream of a few chunks is then
//! read, trimmed and purged with no GET of the object, and nothing but a fold
//! and its merges ever reads an object's footer, which has an entry for every
//! stream of the shard. A mixed run's postings stay in the object.
//!
//! Its checksum covers the key as well as the value, so a copied value cannot
//! silently select another segment.
use crate::spill::crc32c::crc32c;
use crate::spill::directory::DirEntry;
use crate::spill::object::ObjectId;
use crate::spill::runindex::{
    Pointer,
    format::{self, FooterEntry, InlineBloom},
};
use std::sync::Arc;

#[cfg(test)]
mod tests;

/// The row's format: layout 10's, whose fourth byte counts the inline entries.
const VERSION: u8 = 10;
/// The most entries of a run its row holds.
pub(crate) const INLINE_ENTRIES: u32 = 4;
/// The most encoded bytes of a run its row holds: a merge puts one row a
/// stream of the shard in one batch.
pub(crate) const INLINE_BYTES: u32 = 512;

pub(crate) fn prefix(hash: &[u8; 16]) -> Vec<u8> {
    let mut key = crate::keyspace::stream_row(hash, 29);
    key.push(crate::keyspace::LOCATOR);
    key
}

pub(crate) fn key(f: &FooterEntry, id: ObjectId) -> Vec<u8> {
    let mut key = prefix(&f.hash);
    key.extend_from_slice(&f.last.to_be_bytes());
    key.extend_from_slice(&id.home.to_be_bytes());
    key.extend_from_slice(&id.epoch.to_be_bytes());
    key.extend_from_slice(&id.seq.to_be_bytes());
    key
}

pub(crate) struct Locator {
    pub(crate) id: ObjectId,
    pub(crate) entry: FooterEntry,
    pub(crate) base: u64,
    /// The run, when the row holds it.
    pub(crate) run: Option<Arc<Vec<DirEntry>>>,
}

/// Whether the row of the run `f` names holds it.
pub(crate) fn inlined(f: &FooterEntry) -> bool {
    f.entries <= INLINE_ENTRIES && f.run_len <= INLINE_BYTES
}

/// The run `f` names, from its stored bytes: `None` unless they are exactly
/// that run.
pub(crate) fn run_of(f: &FooterEntry, raw: &[u8]) -> Option<Vec<DirEntry>> {
    let run = format::decode_run(raw)?;
    let spans = (run.first()?.first, run.last()?.last);
    (run.len() == f.entries as usize && spans == (f.first, f.last)).then_some(run)
}

fn checksum(key: &[u8], value: &[u8]) -> u32 {
    crc32c(&[key, value].concat())
}

/// The row of the run `f` in the object `p`, whose postings start at `base`
/// and whose bytes are `run`.
pub(crate) fn encode(p: &Pointer, f: &FooterEntry, base: u64, run: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let key = key(f, p.id);
    let held = if inlined(f) { f.entries } else { 0 };
    let mut v = vec![VERSION, p.level, f.flags, held.to_le_bytes()[0]];
    for n in [
        f.first,
        p.len,
        f.run_off,
        base,
        format::posting_len(f.posting_count),
    ] {
        v.extend_from_slice(&n.to_be_bytes());
    }
    for n in [f.run_len, f.entries, f.posting_count] {
        v.extend_from_slice(&n.to_be_bytes());
    }
    v.extend_from_slice(&f.bloom);
    if held > 0 {
        v.extend_from_slice(run);
    }
    v.extend_from_slice(&checksum(&key, &v).to_be_bytes());
    (key, v)
}

fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = input.split_first_chunk::<N>()?;
    *input = rest;
    Some(*head)
}

pub(crate) fn decode(hash: [u8; 16], key: &[u8], raw: &[u8]) -> Option<Locator> {
    let (mut v, crc) = raw.split_last_chunk::<4>()?;
    if checksum(key, v) != u32::from_be_bytes(*crc) {
        return None;
    }
    let mut suffix = key.strip_prefix(prefix(&hash).as_slice())?;
    let last = u64::from_be_bytes(take(&mut suffix)?);
    let id = ObjectId {
        home: u32::from_be_bytes(take(&mut suffix)?),
        epoch: u64::from_be_bytes(take(&mut suffix)?),
        seq: u64::from_be_bytes(suffix.try_into().ok()?),
    };
    let [VERSION, level, flags, held] = take(&mut v)? else {
        return None;
    };
    let first = u64::from_be_bytes(take(&mut v)?);
    let len = u64::from_be_bytes(take(&mut v)?);
    let run_off = u64::from_be_bytes(take(&mut v)?);
    let base = u64::from_be_bytes(take(&mut v)?);
    let bytes = u64::from_be_bytes(take(&mut v)?);
    let run_len = u32::from_be_bytes(take(&mut v)?);
    let entries = u32::from_be_bytes(take(&mut v)?);
    let posting_count = u32::from_be_bytes(take(&mut v)?);
    let bloom_len = match held {
        0 => v.len(),
        _ => v.len().checked_sub(run_len as usize)?,
    };
    let (bloom, run) = v.split_at(bloom_len);
    if flags & !format::DENSE != 0
        || level > format::MAX_LEVEL
        || first > last
        || entries == 0
        || bloom.len() > 9
        || bytes != format::posting_len(posting_count)
        || base.checked_add(bytes)? > run_off
        || run_len <= 4
        || run_off
            .checked_add(u64::from(run_len))?
            .checked_add(format::TRAILER_LEN as u64)?
            > len
    {
        return None;
    }
    let entry = FooterEntry {
        hash,
        run_off,
        run_len,
        first,
        last,
        entries,
        flags,
        bloom: InlineBloom::new(bloom),
        posting_count,
    };
    let holds = if inlined(&entry) { entries } else { 0 };
    if u32::from(held) != holds {
        return None;
    }
    let run = match held {
        0 => None,
        _ => Some(Arc::new(run_of(&entry, run)?)),
    };
    Some(Locator {
        id,
        entry,
        base,
        run,
    })
}
