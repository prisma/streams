//! A mixed chunk stores one fingerprint, record count and stored byte
//! length per page. Offsets and byte positions follow by prefix sum.
//! A homogeneous chunk needs only its existing summary.
use crate::crypto_page::{CheckedPage, get_varint, put_varint};
use crate::spill::directory::{DirEntry, KeySummary};
use crate::spill::object::{CHUNK_CRC_LEN, CHUNK_HEADER_LEN, ChunkInput, DIR_ENTRY_LEN};
use bytes::Bytes;
use sha2::{Digest, Sha256};

pub(crate) type Fingerprint = [u8; 5];

pub(crate) fn fingerprint(hash: &[u8; 16], key: &str) -> Fingerprint {
    let raw = crate::crypto::RoutingKeyHash::of(key).0;
    let mut digest = Sha256::new();
    digest.update(b"streams/posting/9");
    digest.update(hash);
    digest.update(raw.last_chunk::<8>().copied().unwrap_or_default());
    let bytes = digest.finalize();
    let mut fp = [0; 5];
    for (out, byte) in fp.iter_mut().zip(bytes) {
        *out = byte;
    }
    fp
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Seed(Bytes);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Page {
    pub(crate) fp: Fingerprint,
    pub(crate) first: u64,
    pub(crate) last: u64,
    pub(crate) byte: u32,
    pub(crate) len: u32,
}

pub(crate) fn mixed(keys: &KeySummary) -> bool {
    !matches!(keys, KeySummary::Keys(k) if k.len() == 1)
}

impl Seed {
    pub(crate) fn of(input: &ChunkInput, keys: &KeySummary) -> Result<Self, String> {
        if !mixed(keys) {
            return Ok(Self::default());
        }
        let mut raw = Vec::with_capacity(input.pages.len() * 7);
        for (last, bytes) in &input.pages {
            let page = CheckedPage::admit(bytes.clone(), *last)
                .map_err(|e| format!("seed page: {e:?}"))?;
            raw.extend_from_slice(&fingerprint(&input.hash, page.routing_key()));
            put_varint(&mut raw, last - page.first() + 1);
            put_varint(&mut raw, bytes.len() as u64);
        }
        Ok(Self(Bytes::from(raw.into_boxed_slice())))
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.0
    }

    pub(crate) fn checked(raw: Bytes, entry: &DirEntry) -> Option<Self> {
        let seed = Self(raw);
        let mut pages = seed.pages(entry);
        for _ in 0..entry.page_count {
            pages.next()?;
        }
        let end = entry
            .chunk_len
            .checked_sub(u32::try_from(CHUNK_CRC_LEN).ok()?)?;
        (pages.input.is_empty() && pages.byte == end && pages.first == entry.last.checked_add(1)?)
            .then_some(seed)
    }

    pub(crate) fn pages(&self, entry: &DirEntry) -> Pages<'_> {
        let start = CHUNK_HEADER_LEN + DIR_ENTRY_LEN * entry.page_count as usize;
        Pages {
            input: &self.0,
            first: entry.first,
            byte: u32::try_from(start).unwrap_or(u32::MAX),
        }
    }
}

pub(crate) struct Pages<'a> {
    input: &'a [u8],
    first: u64,
    byte: u32,
}

impl Iterator for Pages<'_> {
    type Item = Page;
    fn next(&mut self) -> Option<Page> {
        let (fp, mut rest) = self.input.split_first_chunk::<5>()?;
        let count = get_varint(&mut rest)?;
        let len = u32::try_from(get_varint(&mut rest)?).ok()?;
        if len == 0 || count == 0 {
            return None;
        }
        let first = self.first;
        let byte = self.byte;
        self.first = first.checked_add(count)?;
        self.byte = byte.checked_add(len)?;
        self.input = rest;
        Some(Page {
            fp: *fp,
            first,
            last: self.first - 1,
            byte,
            len,
        })
    }
}
