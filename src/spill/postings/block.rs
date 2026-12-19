//! A run's postings consist of fixed-stride blocks followed by a sparse
//! directory. Each block and each directory fence has its own CRC. A
//! directory entry contains inclusive first and last (fingerprint,offset)
//! fences. Seeking either way includes every block sharing the boundary.
use super::seed::{Fingerprint, Page};
use crate::spill::crc32c::crc32c;
use crate::spill::runindex::format::{BLOCK_PAGES, FENCE_BYTES, POSTING_BYTES};
use std::ops::Range;

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord)]
pub(crate) struct Posting {
    pub(crate) page: Page,
    pub(crate) chunk: u32,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Fence {
    pub(crate) first: (Fingerprint, u64),
    pub(crate) last: (Fingerprint, u64),
}
pub(crate) fn seek(
    index: &[Fence],
    fp: Fingerprint,
    offsets: Range<u64>,
) -> impl DoubleEndedIterator<Item = (u32, Fence)> + '_ {
    let first = index.partition_point(|f| f.last < (fp, offsets.start));
    let end = index.partition_point(|f| f.first < (fp, offsets.end));
    index
        .iter()
        .copied()
        .enumerate()
        .take(end)
        .skip(first)
        .filter_map(|(i, f)| Some((u32::try_from(i).ok()?, f)))
}

pub(crate) fn blocks(count: u32) -> u32 {
    count.div_ceil(BLOCK_PAGES)
}
pub(crate) fn block_range(count: u32, n: u32) -> Range<u64> {
    let start = u64::from(n) * (u64::from(BLOCK_PAGES) * POSTING_BYTES + 4);
    let records = count
        .saturating_sub(n.saturating_mul(BLOCK_PAGES))
        .min(BLOCK_PAGES);
    start..start + u64::from(records) * POSTING_BYTES + 4
}
pub(crate) fn directory_range(count: u32) -> Range<u64> {
    let start = u64::from(count) * POSTING_BYTES + u64::from(blocks(count)) * 4;
    start..start + u64::from(blocks(count)) * FENCE_BYTES
}

fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    let (v, rest) = input.split_first_chunk::<N>()?;
    *input = rest;
    Some(*v)
}
fn checked(raw: &[u8]) -> Option<&[u8]> {
    let (body, crc) = raw.split_last_chunk::<4>()?;
    (crc32c(body) == u32::from_le_bytes(*crc)).then_some(body)
}
fn bounds(rows: &[Posting]) -> Option<Fence> {
    let first = rows.first()?.page;
    let last = rows.last()?.page;
    Some(Fence {
        first: (first.fp, first.first),
        last: (last.fp, last.last),
    })
}
pub(crate) fn encode(rows: &[Posting], directory: &mut Vec<u8>) -> Option<Vec<u8>> {
    let f = bounds(rows)?;
    if rows.len() > BLOCK_PAGES as usize || !rows.is_sorted() {
        return None;
    }
    let mut out = Vec::with_capacity(rows.len() * 33 + 4);
    for Posting { page, chunk } in rows {
        out.extend_from_slice(&page.fp);
        out.extend_from_slice(&page.first.to_le_bytes());
        out.extend_from_slice(&page.last.to_le_bytes());
        out.extend_from_slice(&page.byte.to_le_bytes());
        out.extend_from_slice(&page.len.to_le_bytes());
        out.extend_from_slice(&chunk.to_le_bytes());
    }
    out.extend_from_slice(&crc32c(&out).to_le_bytes());
    let mut fence = Vec::with_capacity(30);
    for (fp, offset) in [f.first, f.last] {
        fence.extend_from_slice(&fp);
        fence.extend_from_slice(&offset.to_le_bytes());
    }
    directory.extend_from_slice(&fence);
    directory.extend_from_slice(&crc32c(&fence).to_le_bytes());
    Some(out)
}

pub(crate) fn decode(raw: &[u8], fence: Fence) -> Option<Vec<Posting>> {
    let mut input = checked(raw)?;
    if input.len() > BLOCK_PAGES as usize * 33 || !input.len().is_multiple_of(33) {
        return None;
    }
    let count = input.len() / 33;
    let mut rows = Vec::with_capacity(count);
    for _ in 0..count {
        let page = Page {
            fp: take(&mut input)?,
            first: u64::from_le_bytes(take(&mut input)?),
            last: u64::from_le_bytes(take(&mut input)?),
            byte: u32::from_le_bytes(take(&mut input)?),
            len: u32::from_le_bytes(take(&mut input)?),
        };
        if page.first > page.last || page.len == 0 || page.byte.checked_add(page.len).is_none() {
            return None;
        }
        rows.push(Posting {
            page,
            chunk: u32::from_le_bytes(take(&mut input)?),
        });
    }
    (bounds(&rows)? == fence && rows.is_sorted()).then_some(rows)
}
pub(crate) fn fences(raw: &[u8]) -> Option<Vec<Fence>> {
    let mut result = Vec::new();
    for bytes in raw.chunks(30) {
        let mut body = checked(bytes)?;
        let mut read = || Some((take(&mut body)?, u64::from_le_bytes(take(&mut body)?)));
        let f = Fence {
            first: read()?,
            last: read()?,
        };
        if f.first > f.last || result.last().is_some_and(|p: &Fence| p.last > f.first) {
            return None;
        }
        result.push(f);
    }
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::{BLOCK_PAGES, Page, Posting, decode, encode, fences};
    #[test]
    fn equal_fingerprints_seek_from_both_ends_and_reject_damaged_blocks() -> Result<(), String> {
        let mut dir = Vec::new();
        let fp = [4; 5];
        let rows: Vec<_> = (0..1000)
            .map(|i| Posting {
                page: Page {
                    fp,
                    first: i,
                    last: i,
                    byte: 1,
                    len: 4,
                },
                chunk: 0,
            })
            .collect();
        let mut blocks = Vec::new();
        for rows in rows.chunks(BLOCK_PAGES as usize) {
            blocks.push(encode(rows, &mut dir).ok_or("encode")?);
        }
        let index = fences(&dir).ok_or("dir")?;
        let matches = || super::seek(&index, fp, 380..800);
        assert_eq!(
            super::seek(&index, fp, 384..768)
                .map(|(i, _)| i)
                .collect::<Vec<_>>(),
            [1]
        );
        assert_eq!(matches().map(|(i, _)| i).collect::<Vec<_>>(), [0, 1, 2]);
        assert_eq!(
            matches().rev().map(|(i, _)| i).collect::<Vec<_>>(),
            [2, 1, 0]
        );
        assert_eq!(
            super::seek(&index, fp, 383..384)
                .map(|(i, _)| i)
                .collect::<Vec<_>>(),
            [0]
        );
        for (block, f) in blocks.iter_mut().zip(index) {
            assert!(decode(block, f).is_some());
            *block.first_mut().ok_or("empty")? ^= 1;
            assert_eq!(decode(block, f), None);
        }
        Ok(())
    }

    fn raw_block(rows: &[Posting]) -> Vec<u8> {
        let mut out = Vec::new();
        for Posting { page, chunk } in rows {
            out.extend_from_slice(&page.fp);
            out.extend_from_slice(&page.first.to_le_bytes());
            out.extend_from_slice(&page.last.to_le_bytes());
            out.extend_from_slice(&page.byte.to_le_bytes());
            out.extend_from_slice(&page.len.to_le_bytes());
            out.extend_from_slice(&chunk.to_le_bytes());
        }
        out.extend_from_slice(&super::crc32c(&out).to_le_bytes());
        out
    }

    fn raw_fence(first: ([u8; 5], u64), last: ([u8; 5], u64)) -> Vec<u8> {
        let mut f = Vec::new();
        for (fp, off) in [first, last] {
            f.extend_from_slice(&fp);
            f.extend_from_slice(&off.to_le_bytes());
        }
        f.extend_from_slice(&super::crc32c(&f).to_le_bytes());
        f
    }

    #[test]
    fn encode_decode_and_fences_enforce_every_guard() {
        let fp = [9; 5];
        let p = |first, last, byte, len| Posting {
            page: Page {
                fp,
                first,
                last,
                byte,
                len,
            },
            chunk: 0,
        };
        // encode rejects > BLOCK_PAGES sorted rows and <= BLOCK_PAGES unsorted rows.
        let mut dir = Vec::new();
        let too_many: Vec<_> = (0..=u64::from(BLOCK_PAGES))
            .map(|i| p(i, i, 1, 4))
            .collect();
        assert!(encode(&too_many, &mut dir).is_none());
        assert!(encode(&[p(5, 5, 1, 4), p(2, 2, 1, 4)], &mut dir).is_none());

        // decode accepts valid multi-offset page (first < last) and rejects
        // trailing junk, first > last, len == 0, byte + len overflow, wrong
        // fence, and unsorted interior rows with matching outer fence.
        let good = p(5, 8, 1, 4);
        let good_fence = super::Fence {
            first: (fp, 5),
            last: (fp, 8),
        };
        assert!(decode(&raw_block(&[good]), good_fence).is_some());
        let too_many_fence = super::Fence {
            first: (fp, 0),
            last: (fp, u64::from(BLOCK_PAGES)),
        };
        assert!(
            decode(&raw_block(&too_many), too_many_fence).is_none(),
            "> BLOCK_PAGES multiple-of-33 block must be refused"
        );
        let mut odd = raw_block(&[good]);
        odd.truncate(odd.len() - 4);
        odd.push(0);
        odd.extend_from_slice(&super::crc32c(&odd).to_le_bytes());
        assert!(decode(&odd, good_fence).is_none());
        assert!(
            decode(
                &raw_block(&[p(10, 5, 1, 4)]),
                super::Fence {
                    first: (fp, 10),
                    last: (fp, 5)
                }
            )
            .is_none()
        );
        assert!(decode(&raw_block(&[p(5, 8, 1, 0)]), good_fence).is_none());
        assert!(decode(&raw_block(&[p(5, 8, u32::MAX, 4)]), good_fence).is_none());
        let bad_fence = super::Fence {
            first: (fp, 5),
            last: (fp, 9),
        };
        assert!(decode(&raw_block(&[good]), bad_fence).is_none());
        let unsorted = [p(0, 0, 1, 4), p(5, 5, 1, 4), p(2, 2, 1, 4)];
        let outer = super::Fence {
            first: (fp, 0),
            last: (fp, 2),
        };
        assert!(decode(&raw_block(&unsorted), outer).is_none());

        // fences accepts equal first == last and adjacent f0.last == f1.first,
        // and rejects first > last and f0.last > f1.first.
        let eq = [raw_fence((fp, 5), (fp, 5)), raw_fence((fp, 5), (fp, 7))].concat();
        assert_eq!(fences(&eq).map(|v| v.len()), Some(2));
        assert!(fences(&raw_fence((fp, 6), (fp, 5))).is_none());
        let overlap = [raw_fence((fp, 1), (fp, 6)), raw_fence((fp, 5), (fp, 7))].concat();
        assert!(fences(&overlap).is_none());
    }
}
