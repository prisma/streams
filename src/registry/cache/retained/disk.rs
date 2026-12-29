//! The retained tier's victims on local disk: 3,080,192 records in at most
//! 256 MiB of a file with no name, for the streams the RAM tier has no room
//! for (a million streams touched hourly is past it).
//!
//! The file is made in the temp directory and unlinked before it is used, so
//! the kernel takes its blocks back whenever the process ends. It is sparse,
//! and read and written by offset (`pread`, `pwrite`), never mapped: a mapped
//! page counts as the process's resident memory, a cached one is the kernel's
//! to drop. (Where the temp directory is itself memory, a `tmpfs`, so is the
//! file.)
//!
//! A route's first two bytes are its bucket, 4 KiB: a header with a CRC-32C of
//! what follows it, and 47 records. A record holds what a slot does and a TTL;
//! an entry with a rare field, or a content type past `MAX_CONTENT_TYPES`, is
//! not kept. A bucket never written, torn or altered fails its check and reads
//! as empty. A read or a write the disk refuses keeps nothing and finds
//! nothing. What survives both is still only an ETag to revalidate with: the
//! store answers a stale one with the descriptor's bytes.
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::sync::{Mutex, MutexGuard, PoisonError};

use super::{Entry, Extra, HAS_EXTRA, Slot80, VACANT};
use crate::spill::crc32c::crc32c;

const BUCKETS: usize = 1 << 16;
const BUCKET_BYTES: usize = 4096;
/// Magic, CRC-32C of the rest of the bucket, the records held, the records
/// that came back, the clock's hand, and zeros.
const HEADER: usize = 54;
const RECORDS: usize = 47;
/// The route past its bucket (14), ETag, epoch and key fingerprint (16 each),
/// creation and expiry (8 each), TTL (4), content type and flags (2 each).
const RECORD: usize = 86;
const _: () = assert!(HEADER + RECORDS * RECORD == BUCKET_BYTES);

const MAGIC: [u8; 4] = *b"PSR1";
/// The locks the buckets share.
const STRIPES: usize = 64;

/// The most content types the file's records name, and the longest. An id is
/// never given to another type, so a record names its own while the file lives.
const MAX_CONTENT_TYPES: usize = 1024;
const MAX_CONTENT_TYPE_BYTES: usize = 128;

pub(super) struct DiskRetained {
    file: File,
    /// Held over a bucket's read, change and write.
    stripes: [Mutex<()>; STRIPES],
    content_types: Mutex<Vec<Box<str>>>,
}

impl DiskRetained {
    pub(super) fn open() -> io::Result<Self> {
        Self::open_in(&std::env::temp_dir())
    }

    fn open_in(dir: &Path) -> io::Result<Self> {
        let tag = crate::crypto::hex(&rand::random::<[u8; 12]>());
        let path = dir.join(format!("streams-registry-{tag}"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        std::fs::remove_file(&path)?;
        file.set_len((BUCKETS * BUCKET_BYTES) as u64)?;
        Ok(Self::over(file))
    }

    fn over(file: File) -> Self {
        Self {
            file,
            stripes: [const { Mutex::new(()) }; STRIPES],
            content_types: Mutex::new(Vec::new()),
        }
    }

    /// Keep `entry`, whose content type is `content_type`, in place of the
    /// record its bucket can best spare.
    pub(super) fn put(&self, entry: &Entry, content_type: &str) {
        if entry.rare().is_none()
            && let Some(id) = self.content_type_id(content_type)
            && let Some(mut bucket) = self.bucket(&entry.slot.route)
        {
            bucket.put_slot(&entry.slot, entry.extra.as_ref(), id);
            self.write(&bucket);
        }
    }

    /// Keep every live, non-rare slot in `slots` (with optional `extras` and
    /// `content_types` table), grouped by bucket so each touched 4 KiB page is
    /// read and written once.
    pub(super) fn put_batch(
        &self,
        slots: Vec<Slot80>,
        extras: &HashMap<[u8; 16], Extra>,
        content_types: &[Option<Box<str>>],
    ) {
        let slots = self.prepare_batch(slots, extras, content_types);
        for group in slots.chunk_by(|a, b| bucket_index(&a.route) == bucket_index(&b.route)) {
            self.put_bucket_group(group, extras);
        }
    }

    /// Cooperative async variant of [`Self::put_batch`]: yields to the runtime
    /// between written buckets so HTTP handlers stay responsive while spilling
    /// large arenas off-lock.
    pub(super) async fn put_batch_async(
        &self,
        slots: Vec<Slot80>,
        extras: &HashMap<[u8; 16], Extra>,
        content_types: &[Option<Box<str>>],
    ) {
        let slots = self.prepare_batch(slots, extras, content_types);
        for group in slots.chunk_by(|a, b| bucket_index(&a.route) == bucket_index(&b.route)) {
            self.put_bucket_group(group, extras);
            tokio::task::yield_now().await;
        }
    }

    fn prepare_batch(
        &self,
        mut slots: Vec<Slot80>,
        extras: &HashMap<[u8; 16], Extra>,
        content_types: &[Option<Box<str>>],
    ) -> Vec<Slot80> {
        let ct_ids: Vec<Option<u16>> = content_types
            .iter()
            .map(|text| text.as_deref().and_then(|t| self.content_type_id(t)))
            .collect();
        slots.retain_mut(|slot| {
            if slot.has(VACANT) {
                return false;
            }
            if extras.get(&slot.route).is_some_and(|e| e.rare.is_some()) {
                return false;
            }
            let Some(id) = ct_ids
                .get(usize::from(slot.content_type))
                .copied()
                .flatten()
            else {
                return false;
            };
            slot.content_type = id;
            true
        });
        slots.sort_unstable_by_key(|slot| bucket_index(&slot.route));
        slots
    }

    fn put_bucket_group(&self, group: &[Slot80], extras: &HashMap<[u8; 16], Extra>) {
        let Some(mut bucket) = self.bucket(&group[0].route) else {
            return;
        };
        for slot in group {
            let extra = slot
                .has(HAS_EXTRA)
                .then(|| extras.get(&slot.route))
                .flatten();
            bucket.put_slot(slot, extra, slot.content_type);
        }
        self.write(&bucket);
    }

    /// The entry of `route` and its content type, taken out; its record is
    /// marked, so an entry put back in it counts as one that came back.
    pub(super) fn take(&self, route: &[u8; 16]) -> Option<(Entry, Box<str>)> {
        let mut bucket = self.bucket(route)?;
        let at = bucket.holds(route)?;
        let entry = decode(*route, bucket.record(at))?;
        let content_type = self
            .content_types()
            .get(usize::from(entry.slot.content_type))?
            .clone();
        bucket.held &= !bit(at);
        bucket.returned |= bit(at);
        self.write(&bucket);
        Some((entry, content_type))
    }

    /// Drop the record of `route`.
    pub(super) fn forget(&self, route: &[u8; 16]) {
        if let Some(mut bucket) = self.bucket(route)
            && let Some(at) = bucket.holds(route)
        {
            bucket.held &= !bit(at);
            bucket.returned &= !bit(at);
            self.write(&bucket);
        }
    }

    /// The bucket of `route`, its lock held until it is written or dropped;
    /// `None` when the disk does not read.
    fn bucket(&self, route: &[u8; 16]) -> Option<Bucket<'_>> {
        let index = usize::from(bucket_index(route));
        // The lock guards no memory: whoever died with it left the file as a
        // crash would, which the CRC answers for.
        let stripe = self.stripes[index % STRIPES]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut page = [0; BUCKET_BYTES];
        let at = (index * BUCKET_BYTES) as u64;
        self.file.read_exact_at(&mut page, at).ok()?;
        Some(Bucket::of(page, at, stripe))
    }

    /// Write `bucket` back. A write the disk refuses leaves the bucket as it
    /// was, or torn and so empty.
    fn write(&self, bucket: &Bucket<'_>) {
        if let Err(error) = self.file.write_all_at(&bucket.sealed(), bucket.at) {
            tracing::debug!(%error, "a retained descriptor's bucket was not written");
        }
    }

    fn content_types(&self) -> MutexGuard<'_, Vec<Box<str>>> {
        self.content_types
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The id the file's records name `text` by; `None` for a type past what
    /// the file names.
    fn content_type_id(&self, text: &str) -> Option<u16> {
        let mut held = self.content_types();
        let known = held.iter().position(|held| **held == *text);
        let id = known.unwrap_or(held.len());
        if known.is_none() {
            if text.len() > MAX_CONTENT_TYPE_BYTES || held.len() == MAX_CONTENT_TYPES {
                return None;
            }
            held.push(text.into());
        }
        u16::try_from(id).ok()
    }
}

/// One bucket, read, with its stripe's lock.
struct Bucket<'a> {
    page: [u8; BUCKET_BYTES],
    /// The bucket's offset in the file.
    at: u64,
    /// The records that hold an entry, a bit each.
    held: u64,
    /// The records whose entry was taken and put back since the clock passed
    /// it, or was taken and may be.
    returned: u64,
    /// The record the clock looks at next.
    hand: usize,
    _stripe: MutexGuard<'a, ()>,
}

impl<'a> Bucket<'a> {
    fn of(mut page: [u8; BUCKET_BYTES], at: u64, stripe: MutexGuard<'a, ()>) -> Self {
        if page[..4] != MAGIC || page[4..8] != crc32c(&page[8..]).to_le_bytes() {
            page = [0; BUCKET_BYTES];
        }
        let map = |at: usize| page[at..].first_chunk().copied().unwrap_or_default();
        Self {
            page,
            at,
            held: u64::from_le_bytes(map(8)),
            returned: u64::from_le_bytes(map(16)),
            hand: usize::from(page[24]),
            _stripe: stripe,
        }
    }

    /// The bucket's bytes, its header and CRC written.
    fn sealed(&self) -> [u8; BUCKET_BYTES] {
        let mut page = self.page;
        page[8..16].copy_from_slice(&self.held.to_le_bytes());
        page[16..24].copy_from_slice(&self.returned.to_le_bytes());
        page[24] = self.hand.to_le_bytes()[0];
        let crc = crc32c(&page[8..]);
        page[..4].copy_from_slice(&MAGIC);
        page[4..8].copy_from_slice(&crc.to_le_bytes());
        page
    }

    fn record(&self, at: usize) -> &[u8] {
        &self.page[HEADER + at * RECORD..][..RECORD]
    }

    /// The record that names `route`, whether it still holds its entry or not:
    /// at most one does.
    fn named(&self, route: &[u8; 16]) -> Option<usize> {
        (0..RECORDS).find(|&at| self.record(at)[..14] == route[2..])
    }

    fn holds(&self, route: &[u8; 16]) -> Option<usize> {
        self.named(route).filter(|at| self.held & bit(*at) != 0)
    }

    /// Write `slot` (with optional `extra`) over the record that named it, with
    /// the mark that left there, or else over an empty one (one no entry may
    /// come back to, if there is one), or the one the clock gives up.
    fn put_slot(&mut self, slot: &Slot80, extra: Option<&Extra>, content_type: u16) {
        let at = self.named(&slot.route).unwrap_or_else(|| {
            let empty = !self.held;
            let at = first(empty & !self.returned)
                .or_else(|| first(empty))
                .unwrap_or_else(|| self.spare());
            self.returned &= !bit(at);
            at
        });
        self.held |= bit(at);
        self.page[HEADER + at * RECORD..][..RECORD].copy_from_slice(&encode_slot(
            slot,
            extra,
            content_type,
        ));
    }

    /// The first record from the hand on whose entry never came back; one that
    /// did loses its mark, and stays until the hand is there again.
    fn spare(&mut self) -> usize {
        // Once round clears every mark, and once more finds the first.
        for _ in 0..RECORDS {
            let at = self.hand;
            self.hand = (at + 1) % RECORDS;
            if self.returned & bit(at) == 0 {
                return at;
            }
            self.returned &= !bit(at);
        }
        let at = self.hand;
        self.hand = (at + 1) % RECORDS;
        at
    }
}

/// The bit of record `at` in a bitmap.
fn bit(at: usize) -> u64 {
    1 << at
}

/// The first record in a bitmap.
fn first(map: u64) -> Option<usize> {
    (0..RECORDS).find(|&at| map & bit(at) != 0)
}

fn bucket_index(route: &[u8; 16]) -> u16 {
    u16::from_be_bytes([route[0], route[1]])
}

/// `slot` (and its optional non-rare `extra`) as a record.
fn encode_slot(slot: &Slot80, extra: Option<&Extra>, content_type: u16) -> [u8; RECORD] {
    let (expires_at_ms, ttl_secs) =
        extra.map_or((0, 0), |extra| (extra.expires_at_ms, extra.ttl_secs));
    let mut record = [0; RECORD];
    let mut rest = &mut record[..];
    for field in [
        &slot.route[2..],
        &slot.etag,
        &slot.epoch,
        &slot.key_fingerprint,
        &slot.created_ms.to_le_bytes(),
        &expires_at_ms.to_le_bytes(),
        &ttl_secs.to_le_bytes(),
        &content_type.to_le_bytes(),
        &slot.flags.to_le_bytes(),
    ] {
        let (head, tail) = std::mem::take(&mut rest).split_at_mut(field.len());
        head.copy_from_slice(field);
        rest = tail;
    }
    record
}

fn decode(route: [u8; 16], record: &[u8]) -> Option<Entry> {
    let (_, rest) = record.split_first_chunk::<14>()?;
    let (&etag, rest) = rest.split_first_chunk()?;
    let (&epoch, rest) = rest.split_first_chunk()?;
    let (&key_fingerprint, rest) = rest.split_first_chunk()?;
    let (&created_ms, rest) = rest.split_first_chunk()?;
    let (&expires_at_ms, rest) = rest.split_first_chunk()?;
    let (&ttl_secs, rest) = rest.split_first_chunk()?;
    let (&content_type, rest) = rest.split_first_chunk()?;
    let slot = Slot80 {
        route,
        etag,
        epoch,
        key_fingerprint,
        created_ms: i64::from_le_bytes(created_ms),
        touched: 0,
        content_type: u16::from_le_bytes(content_type),
        flags: u16::from_le_bytes(*rest.first_chunk()?),
    };
    let extra = slot.has(HAS_EXTRA).then(|| Extra {
        expires_at_ms: i64::from_le_bytes(expires_at_ms),
        ttl_secs: u32::from_le_bytes(ttl_secs),
        rare: None,
    });
    Some(Entry { slot, extra })
}

#[cfg(test)]
mod registry_tests;
#[cfg(test)]
mod tests;
