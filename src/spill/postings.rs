//! Layout 9 directory envelope. The inner row remains the sole owner of
//! chronological metadata. Mixed chunks alone carry a length and a seed,
//! in object order. A CRC protects both the row and the seed boundaries.
pub(crate) mod block;
pub(crate) mod catalog;
pub(crate) mod seed;

use crate::crypto_page::{get_varint, put_varint};
use crate::spill::crc32c::crc32c;
use crate::spill::directory::{DirEntry, KeySummary, row};
use crate::spill::object::{ChunkInput, EncodedChunk, ObjectId};
use bytes::Bytes;
use seed::{Seed, mixed};

pub(crate) struct Summary {
    keys: KeySummary,
    seed: Seed,
}

impl Summary {
    pub(crate) fn of(input: &ChunkInput) -> Result<Self, String> {
        let keys = KeySummary::of(input)?;
        Ok(Self {
            seed: Seed::of(input, &keys)?,
            keys,
        })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Seeded {
    pub(crate) entry: DirEntry,
    pub(crate) seed: Seed,
}

impl std::ops::Deref for Seeded {
    type Target = DirEntry;
    fn deref(&self) -> &DirEntry {
        &self.entry
    }
}

impl Seeded {
    pub(crate) fn of(id: ObjectId, chunk: &EncodedChunk, summary: &Summary) -> Self {
        Self {
            entry: DirEntry::of(id, chunk, summary.keys.clone()),
            seed: summary.seed.clone(),
        }
    }
}

#[cfg(test)]
impl From<DirEntry> for Seeded {
    fn from(entry: DirEntry) -> Self {
        Self {
            entry,
            seed: Seed::default(),
        }
    }
}

pub(crate) fn encode(chunks: &[(&EncodedChunk, &Summary)]) -> Vec<u8> {
    let rows: Vec<_> = chunks.iter().map(|(c, s)| (*c, &s.keys)).collect();
    envelope(&rows, chunks.iter().map(|(_, s)| &s.seed))
}

pub(super) fn envelope<'a>(
    rows: &[(&EncodedChunk, &KeySummary)],
    seeds: impl Iterator<Item = &'a Seed>,
) -> Vec<u8> {
    let inner = row::encode_row(rows);
    let mut raw = vec![9];
    put_varint(&mut raw, inner.len() as u64);
    raw.extend_from_slice(&inner);
    for seed in seeds.filter(|s| !s.bytes().is_empty()) {
        put_varint(&mut raw, seed.bytes().len() as u64);
        raw.extend_from_slice(seed.bytes());
    }
    raw.extend_from_slice(&crc32c(&raw).to_le_bytes());
    raw
}

pub(crate) fn decode(id: ObjectId, raw: &Bytes) -> Option<Vec<([u8; 16], Seeded)>> {
    let (body, crc) = raw.split_last_chunk::<4>()?;
    if crc32c(body) != u32::from_le_bytes(*crc) {
        return None;
    }
    let mut input = body.strip_prefix(&[9])?;
    let n = usize::try_from(get_varint(&mut input)?).ok()?;
    let (inner, mut rest) = input.split_at_checked(n)?;
    let mut out = Vec::new();
    for (hash, entry) in row::decode_row(id, inner)? {
        let seed = if mixed(&entry.keys) {
            let n = usize::try_from(get_varint(&mut rest)?).ok()?;
            let (packed, tail) = rest.split_at_checked(n)?;
            rest = tail;
            Seed::checked(raw.slice_ref(packed), &entry)?
        } else {
            Seed::default()
        };
        out.push((hash, Seeded { entry, seed }));
    }
    rest.is_empty().then_some(out)
}
