//! An entity row names a single immutable run independently of the
//! shard's pointer snapshot. Its checksum covers the key as well as the
//! value, so a copied value cannot silently select another segment.
use crate::spill::crc32c::crc32c;
use crate::spill::object::ObjectId;
use crate::spill::runindex::{
    Pointer,
    format::{self, FooterEntry, InlineBloom},
};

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
}

fn checksum(key: &[u8], value: &[u8]) -> u32 {
    crc32c(&[key, value].concat())
}

pub(crate) fn encode(p: &Pointer, f: &FooterEntry, base: u64) -> (Vec<u8>, Vec<u8>) {
    let key = key(f, p.id);
    let mut v = vec![9, p.level, f.flags, 0]; // no inline blocks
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
    let [9, level, flags, 0] = take(&mut v)? else {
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
    if flags & !format::DENSE != 0
        || level > format::MAX_LEVEL
        || first > last
        || entries == 0
        || v.len() > 9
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
        bloom: InlineBloom::new(v),
        posting_count,
    };
    Some(Locator { id, entry, base })
}
