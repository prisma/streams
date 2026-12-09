//! Sealing: cut a request into pages, build each body, compress it when that
//! pays, and encrypt it once under a fresh random nonce.

use std::cell::RefCell;

use aes_gcm_siv::Nonce;
use aes_gcm_siv::aead::{AeadInPlace, OsRng, rand_core::RngCore};

use super::body::{build_body, record_body_bytes, timestamp_delta};
use super::header::{HeaderFields, encode_header};
use super::{
    MAX_RECORD_PLAINTEXT, NONCE_LEN, PAGE_COMPRESS_MIN_BYTES, PAGE_MAX_RECORDS,
    PAGE_TARGET_PLAINTEXT, PAGE_VER, PAGE_VER_Z, PageCipher, PageLane, SealError, SealRecord,
    SealedPage, TAG_LEN, body_cap, last_offset,
};

thread_local! {
    /// Per-thread zstd level-1 context reused across sealed pages so each page
    /// does not allocate and immediately `madvise`-free a ~1.4 MiB `ZSTD_CCtx`.
    /// Every `compress_to_buffer` call writes one independent frame with no
    /// dictionary, so no caller's plaintext influences any later call.
    static ZSTD_COMPRESSOR: RefCell<Option<zstd::bulk::Compressor<'static>>> =
        const { RefCell::new(None) };
}

/// A request's records cut into pages, in order. A page takes records while
/// its body, each record's length and timestamp delta counted at its real
/// varint width, stays within PAGE_TARGET_PLAINTEXT and it holds at most
/// PAGE_MAX_RECORDS; a record whose body alone is larger is a page by itself.
/// Every page takes at least its first record, so each turn shortens what
/// is left and the cut always ends.
///
/// Order is checked only between records one turn reads: a record older
/// than the one before it is TimestampOrder inside a page and when it is
/// the record that did not fit, but after a record that is a page by itself
/// or after PAGE_MAX_RECORDS records the next page starts without comparing
/// it, and the cut is Ok. seal_request, its one production caller, refuses
/// any request whose timestamps go back before it cuts; a direct caller
/// must do the same.
pub(crate) fn split_pages<'r, 'a>(
    records: &'r [SealRecord<'a>],
) -> Result<Vec<&'r [SealRecord<'a>]>, SealError> {
    let mut pages = Vec::new();
    let mut rest = records;
    while let [_, ..] = rest {
        let (page, tail) = rest.split_at(page_len(rest)?.max(1));
        pages.push(page);
        rest = tail;
    }
    Ok(pages)
}

/// How many of the leading `records` fit the next page's target and record
/// cap: 0 when the first record's body alone is larger than the target.
fn page_len(records: &[SealRecord<'_>]) -> Result<usize, SealError> {
    let (mut body, mut taken, mut previous) = (0usize, 0usize, None);
    for record in records.iter().take(PAGE_MAX_RECORDS) {
        let len = record.payload.len();
        if len > MAX_RECORD_PLAINTEXT {
            return Err(SealError::RecordTooLarge);
        }
        let delta = timestamp_delta(previous, record.ts_ms).ok_or(SealError::TimestampOrder)?;
        let grown = body.saturating_add(record_body_bytes(len, delta));
        if grown > PAGE_TARGET_PLAINTEXT {
            break;
        }
        body = grown;
        taken = taken.saturating_add(1);
        previous = Some(record.ts_ms);
    }
    Ok(taken)
}

/// The message a page encrypts: its body zstd level 1 when the body is at
/// least PAGE_COMPRESS_MIN_BYTES and compression shrinks it, raw otherwise.
/// A compressor error only means compression did not pay.
fn compress(body: Vec<u8>) -> (u8, Vec<u8>) {
    if body.len() < PAGE_COMPRESS_MIN_BYTES {
        return (PAGE_VER, body);
    }
    let compressed = ZSTD_COMPRESSOR.with(|cell| {
        let mut guard = cell.borrow_mut();
        let comp = match guard.as_mut() {
            Some(c) => c,
            None => guard.insert(zstd::bulk::Compressor::new(1).ok()?),
        };
        comp.compress(&body)
            .ok()
            .filter(|out| out.len() < body.len())
    });
    match compressed {
        Some(out) => (PAGE_VER_Z, out),
        None => (PAGE_VER, body),
    }
}

impl PageCipher {
    /// Seal a whole request starting at offset `first`: one page per
    /// `split_pages` group, all or none. Each page is returned with the last
    /// offset its row is keyed by. Timestamps never go back, across pages
    /// too.
    pub(crate) fn seal_request(
        &self,
        lane: &PageLane<'_>,
        first: u64,
        records: &[SealRecord<'_>],
    ) -> Result<Vec<SealedPage>, SealError> {
        if records.windows(2).any(|pair| match pair {
            [before, after] => after.ts_ms < before.ts_ms,
            _ => false,
        }) {
            return Err(SealError::TimestampOrder);
        }
        let mut pages = Vec::new();
        let mut next = Some(first);
        for page in split_pages(records)? {
            let sealed = self.seal(lane, next.ok_or(SealError::OffsetOverflow)?, page)?;
            next = sealed.last.checked_add(1);
            pages.push(sealed);
        }
        Ok(pages)
    }

    /// Seal one page of `records` starting at offset `first`.
    pub(crate) fn seal(
        &self,
        lane: &PageLane<'_>,
        first: u64,
        records: &[SealRecord<'_>],
    ) -> Result<SealedPage, SealError> {
        let mut nonce = [0; NONCE_LEN];
        OsRng.fill_bytes(&mut nonce);
        self.seal_with_nonce(lane, first, records, nonce)
    }

    // Private: production reaches it only with a fresh random nonce. Fixed
    // nonces exist for the golden vectors.
    pub(super) fn seal_with_nonce(
        &self,
        lane: &PageLane<'_>,
        first: u64,
        records: &[SealRecord<'_>],
        nonce: [u8; NONCE_LEN],
    ) -> Result<SealedPage, SealError> {
        let count = records.len();
        let Some(head) = records.first() else {
            return Err(SealError::Empty);
        };
        if count > PAGE_MAX_RECORDS {
            return Err(SealError::TooManyRecords);
        }
        let last = last_offset(first, count).ok_or(SealError::OffsetOverflow)?;
        if records
            .iter()
            .any(|record| record.payload.len() > MAX_RECORD_PLAINTEXT)
        {
            return Err(SealError::RecordTooLarge);
        }
        let body = build_body(records).ok_or(SealError::TimestampOrder)?;
        if body.len() > body_cap(count) {
            return Err(SealError::PageTooLarge);
        }
        let (ver, message) = compress(body);
        let fields = HeaderFields {
            ver,
            first,
            count,
            ts_ms: head.ts_ms,
            lane,
            nonce,
        };
        let bytes = self.seal_message(&fields, &message)?;
        Ok(SealedPage { last, bytes })
    }

    /// Encrypt an already built (and possibly compressed) message under the
    /// header `fields`. The message is not checked against them.
    pub(super) fn seal_message(
        &self,
        fields: &HeaderFields<'_>,
        message: &[u8],
    ) -> Result<Vec<u8>, SealError> {
        let ct_len = message
            .len()
            .checked_add(TAG_LEN)
            .and_then(|n| u32::try_from(n).ok())
            .ok_or(SealError::PageTooLarge)?;
        let mut page = encode_header(fields)?;
        let aad = self.aad(&page);
        let tail_len = 4usize.saturating_add(message.len()).saturating_add(TAG_LEN);
        page.reserve_exact(tail_len);
        page.extend_from_slice(&ct_len.to_be_bytes());
        let body_start = page.len();
        page.extend_from_slice(message);
        let body = page.get_mut(body_start..).ok_or(SealError::PageTooLarge)?;
        let tag = self
            .cipher
            .encrypt_in_place_detached(Nonce::from_slice(&fields.nonce), &aad, body)
            .map_err(|_| SealError::Cipher)?;
        page.extend_from_slice(tag.as_slice());
        Ok(page)
    }
}
